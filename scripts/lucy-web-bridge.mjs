#!/usr/bin/env node
import fs from 'node:fs';
import os from 'node:os';
import path from 'node:path';
import http from 'node:http';
import { spawn } from 'node:child_process';
import { randomUUID } from 'node:crypto';

const PORT = Number(process.env.LUCY_WEB_BRIDGE_PORT || 8787);
const HOST = process.env.LUCY_WEB_BRIDGE_HOST || '0.0.0.0';
const POLL_MS = Number(process.env.LUCY_WEB_BRIDGE_POLL_MS || 1200);
const TIMEOUT_MS = Number(process.env.LUCY_WEB_BRIDGE_TIMEOUT_MS || 90000);
const OPENCLAW_BIN = process.env.OPENCLAW_BIN || '/opt/homebrew/bin/openclaw';
const GATEWAY_URL = process.env.LUCY_GATEWAY_URL || 'ws://127.0.0.1:18789';
const GATEWAY_TOKEN = process.env.OPENCLAW_GATEWAY_TOKEN || readGatewayToken();
const KEY_PREFIX = 'agent:main:webchat:';
const MEDIA_ROOT = path.join(os.homedir(), '.openclaw', 'media');
const WORKSPACE_ROOT = path.join(os.homedir(), '.openclaw', 'workspace');
const WEB_ROOT = path.join(WORKSPACE_ROOT, 'web');
const STATUS_CACHE_MS = Number(process.env.LUCY_STATUS_CACHE_MS || 30000);
const HISTORY_CACHE_MS = Number(process.env.LUCY_HISTORY_CACHE_MS || 15000);
const HISTORY_TIMEOUT_MS = Number(process.env.LUCY_HISTORY_TIMEOUT_MS || 60000);
const BODY_LIMIT_BYTES = Number(process.env.LUCY_WEB_BRIDGE_BODY_LIMIT_BYTES || 25 * 1024 * 1024);
const MAX_UPLOAD_ATTACHMENTS = Number(process.env.LUCY_MAX_UPLOAD_ATTACHMENTS || 4);
const MAX_ATTACHMENT_BYTES = Number(process.env.LUCY_MAX_ATTACHMENT_BYTES || 10 * 1024 * 1024);
const RATE_LIMIT_WINDOW_MS = Number(process.env.LUCY_RATE_LIMIT_WINDOW_MS || 60 * 1000);
const RATE_LIMIT_UPLOAD_MAX = Number(process.env.LUCY_RATE_LIMIT_UPLOAD_MAX || 20);
const RATE_LIMIT_CHAT_MAX = Number(process.env.LUCY_RATE_LIMIT_CHAT_MAX || 40);
const ATTACHMENT_MARKER_START = '[[web-attachments]]';
const ATTACHMENT_MARKER_END = '[[/web-attachments]]';
const UPLOAD_REF_DIR = path.join(MEDIA_ROOT, 'web-uploads', '_refs');
const statusCache = new Map();
const historyCache = new Map();
const rateLimitStore = new Map();
const USAGE_CACHE_MS = Number(process.env.LUCY_USAGE_CACHE_MS || 5 * 60 * 1000);
let usageSnapshotCache = null;
let usageRefreshPromise = null;

function pingLocalBridge(timeoutMs = 1500) {
  return new Promise((resolve) => {
    const req = http.get({
      host: '127.0.0.1',
      port: PORT,
      path: '/health',
      timeout: timeoutMs
    }, (res) => {
      let body = '';
      res.on('data', (chunk) => { body += chunk.toString(); });
      res.on('end', () => {
        try {
          resolve(JSON.parse(body || '{}'));
        } catch {
          resolve(null);
        }
      });
    });
    req.on('timeout', () => {
      req.destroy();
      resolve(null);
    });
    req.on('error', () => resolve(null));
  });
}

function readHistoryFallback(sessionId) {
  try {
    const fallbackPath = path.join(WORKSPACE_ROOT, 'web', 'history-fallback', `${sanitizeSessionId(sessionId)}.json`);
    if (!fs.existsSync(fallbackPath)) return [];
    const payload = JSON.parse(fs.readFileSync(fallbackPath, 'utf8'));
    return Array.isArray(payload?.items) ? payload.items : [];
  } catch {
    return [];
  }
}

function withTimeout(promise, timeoutMs, label = 'operation') {
  return new Promise((resolve, reject) => {
    const timer = setTimeout(() => reject(new Error(`${label}_timeout`)), timeoutMs);
    Promise.resolve(promise).then(
      (value) => {
        clearTimeout(timer);
        resolve(value);
      },
      (error) => {
        clearTimeout(timer);
        reject(error);
      }
    );
  });
}

function readGatewayToken() {
  try {
    const configPath = path.join(os.homedir(), '.openclaw', 'openclaw.json');
    const config = JSON.parse(fs.readFileSync(configPath, 'utf8'));
    return config?.gateway?.auth?.token || '';
  } catch {
    return '';
  }
}

function json(res, status, body) {
  res.writeHead(status, {
    'Content-Type': 'application/json; charset=utf-8',
    'Access-Control-Allow-Origin': '*',
    'Access-Control-Allow-Methods': 'POST, OPTIONS, GET',
    'Access-Control-Allow-Headers': 'Content-Type'
  });
  res.end(JSON.stringify(body));
}

function classifyBridgeError(error, fallbackCode = 'bridge_failed') {
  const detail = String(error?.message || error || fallbackCode);
  const lower = detail.toLowerCase();
  let code = fallbackCode;
  let retryable = true;

  if (lower.includes('payload_too_large')) {
    code = 'payload_too_large';
    retryable = false;
  } else if (lower.includes('attachment_media_id_required') || lower.includes('attachment_media_id_invalid') || lower.includes('attachment_invalid')) {
    code = 'attachment_invalid';
    retryable = false;
  } else if (lower.includes('attachment_session_mismatch')) {
    code = 'attachment_session_mismatch';
    retryable = false;
  } else if (lower.includes('attachment_media_id_not_found') || lower.includes('attachment_media_missing')) {
    code = 'attachment_missing';
  } else if (lower.includes('message_required')) {
    code = 'message_required';
    retryable = false;
  } else if (lower.includes('rate_limit_exceeded')) {
    code = 'rate_limit_exceeded';
  } else if (lower.includes('too_many_attachments')) {
    code = 'too_many_attachments';
    retryable = false;
  } else if (lower.includes('attachment_too_large')) {
    code = 'attachment_too_large';
    retryable = false;
  } else if (lower.includes('timeout') || lower.includes('timed out')) {
    code = `${fallbackCode}_timeout`;
  } else if (lower.includes('gateway_stream_closed_before_final')) {
    code = 'stream_interrupted';
  }

  return { code, detail, retryable };
}

function writeSseHeaders(res) {
  res.writeHead(200, {
    'Content-Type': 'text/event-stream; charset=utf-8',
    'Cache-Control': 'no-cache, no-transform',
    Connection: 'keep-alive',
    'Access-Control-Allow-Origin': '*',
    'Access-Control-Allow-Methods': 'POST, OPTIONS, GET',
    'Access-Control-Allow-Headers': 'Content-Type',
    'X-Accel-Buffering': 'no'
  });
}

function getMimeType(filePath) {
  try {
    const fd = fs.openSync(filePath, 'r');
    const header = Buffer.alloc(16);
    fs.readSync(fd, header, 0, 16, 0);
    fs.closeSync(fd);

    if (header[0] === 0xFF && header[1] === 0xD8 && header[2] === 0xFF) return 'image/jpeg';
    if (header[0] === 0x89 && header[1] === 0x50 && header[2] === 0x4E && header[3] === 0x47) return 'image/png';
    if (header.slice(0, 4).toString() === 'GIF8') return 'image/gif';
    if (header.slice(0, 4).toString() === 'RIFF' && header.slice(8, 12).toString() === 'WEBP') return 'image/webp';
    if (header.slice(4, 8).toString() === 'ftyp') return 'video/mp4';
  } catch {
    // fall through to extension fallback
  }

  const ext = path.extname(filePath).toLowerCase();
  if (ext === '.html') return 'text/html; charset=utf-8';
  if (ext === '.js' || ext === '.mjs') return 'text/javascript; charset=utf-8';
  if (ext === '.css') return 'text/css; charset=utf-8';
  if (ext === '.json') return 'application/json; charset=utf-8';
  if (ext === '.svg') return 'image/svg+xml';
  if (ext === '.txt') return 'text/plain; charset=utf-8';
  if (ext === '.png') return 'image/png';
  if (ext === '.jpg' || ext === '.jpeg') return 'image/jpeg';
  if (ext === '.gif') return 'image/gif';
  if (ext === '.webp') return 'image/webp';
  if (ext === '.mp4') return 'video/mp4';
  return 'application/octet-stream';
}

function resolveSafeWebPath(requestPath) {
  const raw = decodeURIComponent(String(requestPath || '/'));
  const relativePath = raw === '/' ? '/index.html' : raw;
  const normalized = path.posix.normalize(relativePath);
  const trimmed = normalized.replace(/^\/+/, '');
  const resolved = path.resolve(WEB_ROOT, trimmed);
  if (!resolved.startsWith(WEB_ROOT + path.sep) && resolved !== WEB_ROOT) return null;

  let finalPath = resolved;
  try {
    const stat = fs.existsSync(finalPath) ? fs.statSync(finalPath) : null;
    if (stat?.isDirectory()) finalPath = path.join(finalPath, 'index.html');
  } catch {
    return null;
  }

  if (!fs.existsSync(finalPath) || !fs.statSync(finalPath).isFile()) return null;
  return finalPath;
}

function serveStaticFile(res, filePath, cacheControl = 'public, max-age=300') {
  res.writeHead(200, {
    'Content-Type': getMimeType(filePath),
    'Cache-Control': cacheControl,
    'Access-Control-Allow-Origin': '*'
  });
  fs.createReadStream(filePath).pipe(res);
}

function resolveSafeMediaPath(rawPath) {
  const decoded = decodeURIComponent(String(rawPath || ''));
  if (!decoded) return null;
  const resolved = path.resolve(decoded);
  if (!resolved.startsWith(MEDIA_ROOT + path.sep) && resolved !== MEDIA_ROOT) return null;
  if (!fs.existsSync(resolved) || !fs.statSync(resolved).isFile()) return null;
  return resolved;
}

function sse(res, event, payload) {
  res.write(`event: ${event}\n`);
  res.write(`data: ${JSON.stringify(payload)}\n\n`);
}

function sanitizeSessionId(value) {
  const raw = String(value || '').trim().toLowerCase();
  const cleaned = raw.replace(/[^a-z0-9_-]/g, '-').replace(/-+/g, '-').replace(/^-|-$/g, '');
  if (!cleaned) return 'lucy-main';
  return cleaned.slice(0, 80);
}

function getRequesterKey(req, sessionId = 'lucy-main') {
  const forwarded = String(req?.headers?.['x-forwarded-for'] || '').split(',')[0].trim();
  const remote = forwarded || String(req?.socket?.remoteAddress || 'local');
  return `${remote}:${sanitizeSessionId(sessionId || 'lucy-main')}`;
}

function enforceRateLimit(req, scope, sessionId = 'lucy-main') {
  const key = `${scope}:${getRequesterKey(req, sessionId)}`;
  const max = scope === 'upload' ? RATE_LIMIT_UPLOAD_MAX : RATE_LIMIT_CHAT_MAX;
  const now = Date.now();
  const existing = rateLimitStore.get(key);
  const bucket = existing && (now - existing.startedAt < RATE_LIMIT_WINDOW_MS)
    ? existing
    : { startedAt: now, count: 0 };
  bucket.count += 1;
  rateLimitStore.set(key, bucket);
  if (bucket.count > max) {
    throw new Error(`rate_limit_exceeded:${scope}`);
  }
}

function validateIncomingUploadAttachments(attachments = []) {
  if (!Array.isArray(attachments) || !attachments.length) throw new Error('attachments_required');
  if (attachments.length > MAX_UPLOAD_ATTACHMENTS) throw new Error(`too_many_attachments:${attachments.length}`);

  attachments.forEach((attachment, index) => {
    const size = Number(attachment?.size || 0);
    if (size > MAX_ATTACHMENT_BYTES) throw new Error(`attachment_too_large:${index}`);
    const dataUrl = String(attachment?.dataUrl || attachment?.data || '').trim();
    if (!dataUrl.startsWith('data:')) throw new Error(`invalid_attachment_data:${index}`);
  });
}

function parseBody(req) {
  return new Promise((resolve, reject) => {
    let body = '';
    req.on('data', (chunk) => {
      body += chunk.toString();
      if (body.length > BODY_LIMIT_BYTES) {
        reject(new Error('payload_too_large'));
        req.destroy();
      }
    });
    req.on('error', reject);
    req.on('end', () => {
      try {
        resolve(JSON.parse(body || '{}'));
      } catch (error) {
        reject(error);
      }
    });
  });
}

function runOpenClaw(args, timeoutMs = 120000, label = 'OpenClaw command') {
  return new Promise((resolve, reject) => {
    const child = spawn(OPENCLAW_BIN, args, {
      env: {
        ...process.env,
        PATH: ['/opt/homebrew/opt/node/bin', '/opt/homebrew/bin', process.env.PATH || '/usr/bin:/bin:/usr/sbin:/sbin'].join(':')
      },
      stdio: ['ignore', 'pipe', 'pipe']
    });

    let stdout = '';
    let stderr = '';
    const timer = setTimeout(() => {
      child.kill('SIGTERM');
      reject(new Error(`${label} timed out`));
    }, timeoutMs + 2000);

    child.stdout.on('data', (chunk) => { stdout += chunk.toString(); });
    child.stderr.on('data', (chunk) => { stderr += chunk.toString(); });
    child.on('error', (error) => {
      clearTimeout(timer);
      reject(error);
    });
    child.on('close', (code) => {
      clearTimeout(timer);
      if (code !== 0) {
        reject(new Error(stderr.trim() || stdout.trim() || `${label} failed`));
        return;
      }
      resolve(stdout);
    });
  });
}

async function runGateway(method, params, timeoutMs = 120000) {
  const stdout = await runOpenClaw(['gateway', 'call', method, '--json', '--timeout', String(timeoutMs), '--params', JSON.stringify(params || {})], timeoutMs, `Gateway call ${method}`);
  try {
    return JSON.parse(stdout);
  } catch {
    throw new Error(`Invalid JSON from ${method}: ${stdout.slice(0, 400)}`);
  }
}

function normalizeUsageSnapshot(data) {
  const codexProvider = (Array.isArray(data?.usage?.providers) ? data.usage.providers : []).find((item) => item?.provider === 'openai-codex') || null;
  const windows = Array.isArray(codexProvider?.windows) ? codexProvider.windows : [];
  return {
    updatedAt: data?.usage?.updatedAt || Date.now(),
    provider: codexProvider ? {
      name: codexProvider.displayName || codexProvider.provider || 'Codex',
      plan: codexProvider.plan || ''
    } : null,
    windows: windows.map((item) => ({
      label: item.label,
      usedPercent: Number(item.usedPercent || 0),
      leftPercent: Math.max(0, 100 - Number(item.usedPercent || 0)),
      resetAt: item.resetAt || null
    }))
  };
}

function maybeRefreshUsageSnapshot() {
  if (usageRefreshPromise) return usageRefreshPromise;
  if (usageSnapshotCache && Date.now() - usageSnapshotCache.updatedAt < USAGE_CACHE_MS) return Promise.resolve(usageSnapshotCache);

  usageRefreshPromise = (async () => {
    try {
      const raw = await runOpenClaw(['status', '--json', '--usage'], 30000, 'openclaw status');
      usageSnapshotCache = normalizeUsageSnapshot(JSON.parse(raw));
      return usageSnapshotCache;
    } catch {
      return usageSnapshotCache;
    } finally {
      usageRefreshPromise = null;
    }
  })();

  return usageRefreshPromise;
}

async function getStatusSnapshot(sessionId = 'lucy-main') {
  const sessionKey = `${KEY_PREFIX}${sanitizeSessionId(sessionId)}`;
  const cached = statusCache.get(sessionKey);
  if (cached?.data && Date.now() < cached.expiresAt) return cached.data;

  maybeRefreshUsageSnapshot();

  let listing;
  try {
    listing = await runGateway('sessions.list', { limit: 200 }, 6000);
  } catch (error) {
    if (cached?.data) {
      return {
        ...cached.data,
        stale: true,
        staleReason: String(error.message || error)
      };
    }
    throw error;
  }

  const sessions = Array.isArray(listing?.sessions) ? listing.sessions : [];
  const activeSession = sessions.find((item) => item?.key === sessionKey) || null;
  const defaults = listing?.defaults || {};
  const usageSnapshot = usageSnapshotCache;

  const snapshot = {
    ok: true,
    updatedAt: usageSnapshot?.updatedAt || activeSession?.updatedAt || Date.now(),
    provider: usageSnapshot?.provider || (activeSession || defaults ? {
      name: activeSession?.modelProvider || defaults?.modelProvider || 'Codex',
      plan: ''
    } : null),
    windows: Array.isArray(usageSnapshot?.windows) ? usageSnapshot.windows : [],
    session: activeSession ? {
      key: activeSession.key,
      model: activeSession.model || defaults?.model || '',
      percentUsed: Number(activeSession.contextTokens ? ((activeSession.totalTokens || 0) / activeSession.contextTokens) * 100 : 0),
      remainingTokens: Number(activeSession.remainingTokens || 0),
      contextTokens: Number(activeSession.contextTokens || defaults?.contextTokens || 0),
      totalTokens: Number(activeSession.totalTokens || 0)
    } : null
  };

  statusCache.set(sessionKey, {
    data: snapshot,
    expiresAt: Date.now() + STATUS_CACHE_MS
  });

  return snapshot;
}

function getFallbackStatusSnapshot(sessionId = 'lucy-main', detail = '') {
  const sessionKey = `${KEY_PREFIX}${sanitizeSessionId(sessionId)}`;
  const cached = statusCache.get(sessionKey);
  if (cached?.data) {
    return {
      ...cached.data,
      stale: true,
      staleReason: detail || 'status_unavailable'
    };
  }

  return {
    ok: true,
    updatedAt: Date.now(),
    stale: true,
    staleReason: detail || 'status_unavailable',
    provider: null,
    windows: [],
    session: null
  };
}

async function ensureSession(key) {
  try {
    await runGateway('sessions.create', { key }, 30000);
  } catch (error) {
    if (!String(error.message || '').includes('already exists')) throw error;
  }
}

async function getPreview(key) {
  const data = await runGateway('sessions.preview', { keys: [key] }, 30000);
  const preview = (data.previews || []).find((item) => item.key === key);
  return preview || { key, status: 'missing', items: [] };
}

async function getHistory(key, limit = 50) {
  const sessionId = key.startsWith(KEY_PREFIX) ? key.slice(KEY_PREFIX.length) : key;
  const cached = historyCache.get(key);
  if (cached?.items && Date.now() < cached.expiresAt) return cached.items;

  const eagerFallbackItems = readHistoryFallback(sessionId);
  if (eagerFallbackItems.length) {
    historyCache.set(key, {
      items: eagerFallbackItems,
      expiresAt: Date.now() + HISTORY_CACHE_MS
    });
    return eagerFallbackItems;
  }

  try {
    const data = await runGateway('chat.history', { sessionKey: key, limit }, HISTORY_TIMEOUT_MS);
    const items = Array.isArray(data?.messages) ? data.messages : [];
    historyCache.set(key, {
      items,
      expiresAt: Date.now() + HISTORY_CACHE_MS
    });
    return items;
  } catch (error) {
    try {
      const preview = await runGateway('sessions.preview', { keys: [key] }, 15000);
      const items = Array.isArray(preview?.previews)
        ? (preview.previews.find((item) => item?.key === key)?.items || [])
        : [];
      if (Array.isArray(items) && items.length) {
        historyCache.set(key, {
          items,
          expiresAt: Date.now() + HISTORY_CACHE_MS
        });
        return items;
      }
    } catch {
      // fall through to cache / original error
    }

    const fallbackItems = readHistoryFallback(sessionId);
    if (fallbackItems.length) {
      historyCache.set(key, {
        items: fallbackItems,
        expiresAt: Date.now() + HISTORY_CACHE_MS
      });
      return fallbackItems;
    }

    if (cached?.items) return cached.items;
    throw error;
  }
}

function countAssistantMessages(preview) {
  return (preview.items || []).filter((item) => item.role === 'assistant' && item.text && item.text.trim().toUpperCase() !== 'NO_REPLY').length;
}

function latestAssistant(preview) {
  const items = (preview.items || []).filter((item) => item.role === 'assistant' && item.text && item.text.trim().toUpperCase() !== 'NO_REPLY');
  return items.at(-1)?.text || '';
}

async function waitForAssistantReply(key, previousCount) {
  const started = Date.now();
  while (Date.now() - started < TIMEOUT_MS) {
    await new Promise((resolve) => setTimeout(resolve, POLL_MS));
    const preview = await getPreview(key);
    const assistantCount = countAssistantMessages(preview);
    if (assistantCount > previousCount) {
      return {
        reply: latestAssistant(preview),
        preview
      };
    }
  }
  throw new Error('Timed out waiting for assistant reply');
}

class GatewayWsClient {
  constructor() {
    this.ws = null;
    this.ready = false;
    this.pending = new Map();
    this.nextId = 1;
    this.onEvent = null;
    this.closed = false;
  }

  async connect() {
    if (!GATEWAY_TOKEN) throw new Error('missing_gateway_token');
    await new Promise((resolve, reject) => {
      const ws = new WebSocket(GATEWAY_URL);
      this.ws = ws;
      const connectTimeout = setTimeout(() => reject(new Error('gateway_ws_connect_timeout')), 10000);

      ws.onmessage = (event) => {
        const message = JSON.parse(String(event.data));
        if (message.event === 'connect.challenge') {
          this.sendRaw({
            type: 'req',
            id: 'connect-1',
            method: 'connect',
            params: {
              minProtocol: 3,
              maxProtocol: 3,
              client: { id: 'gateway-client', version: '0.1.0', platform: process.platform, mode: 'backend' },
              role: 'operator',
              scopes: ['operator.read', 'operator.write'],
              caps: [],
              commands: [],
              permissions: {},
              auth: { token: GATEWAY_TOKEN },
              locale: 'zh-TW',
              userAgent: 'lucy-web-bridge/0.1.0'
            }
          });
          return;
        }

        if (message.type === 'res') {
          if (message.id === 'connect-1') {
            clearTimeout(connectTimeout);
            if (!message.ok) {
              reject(new Error(message.error?.message || 'gateway_connect_failed'));
              return;
            }
            this.ready = true;
            resolve();
            return;
          }
          const pending = this.pending.get(message.id);
          if (pending) {
            this.pending.delete(message.id);
            if (message.ok) pending.resolve(message.payload);
            else pending.reject(new Error(message.error?.message || 'gateway_request_failed'));
          }
          return;
        }

        if (message.type === 'event' && this.onEvent) {
          this.onEvent(message);
        }
      };

      ws.onerror = () => reject(new Error('gateway_ws_error'));
      ws.onclose = () => {
        this.closed = true;
        for (const pending of this.pending.values()) pending.reject(new Error('gateway_ws_closed'));
        this.pending.clear();
      };
    });
  }

  sendRaw(frame) {
    if (!this.ws || this.ws.readyState !== WebSocket.OPEN) throw new Error('gateway_ws_not_open');
    this.ws.send(JSON.stringify(frame));
  }

  request(method, params = {}, timeoutMs = 15000) {
    if (!this.ready) throw new Error('gateway_ws_not_ready');
    const id = `req-${this.nextId++}`;
    return new Promise((resolve, reject) => {
      const timer = setTimeout(() => {
        this.pending.delete(id);
        reject(new Error(`gateway_ws_request_timeout:${method}`));
      }, timeoutMs);
      this.pending.set(id, {
        resolve: (value) => {
          clearTimeout(timer);
          resolve(value);
        },
        reject: (error) => {
          clearTimeout(timer);
          reject(error);
        }
      });
      this.sendRaw({ type: 'req', id, method, params });
    });
  }

  close() {
    this.closed = true;
    try { this.ws?.close(); } catch {}
  }
}

function extractTextFromMessage(message) {
  const content = Array.isArray(message?.content) ? message.content : [];
  return content.filter((item) => item?.type === 'text').map((item) => item.text || '').join('');
}

function splitMediaLines(text) {
  const raw = String(text || '');
  if (!raw) return { text: '', media: [] };

  const textLines = [];
  const media = [];
  for (const line of raw.split('\n')) {
    const trimmed = line.trim();
    if (!trimmed.startsWith('MEDIA:')) {
      textLines.push(line);
      continue;
    }

    const value = trimmed.slice('MEDIA:'.length).trim().replace(/^['"]|['"]$/g, '');
    if (value) media.push({ kind: 'image', url: value, source: 'media-line' });
  }

  return {
    text: textLines.join('\n').trim(),
    media
  };
}

function parseAttachmentEnvelope(text) {
  const raw = String(text || '');
  const start = raw.indexOf(ATTACHMENT_MARKER_START);
  const end = raw.indexOf(ATTACHMENT_MARKER_END);
  if (start === -1 || end === -1 || end < start) {
    return { text: raw.trim(), attachments: [], envelope: null };
  }

  const jsonBlock = raw.slice(start + ATTACHMENT_MARKER_START.length, end).trim();
  const nextText = `${raw.slice(0, start)}${raw.slice(end + ATTACHMENT_MARKER_END.length)}`.trim();

  try {
    const envelope = JSON.parse(jsonBlock || '{}');
    const attachments = Array.isArray(envelope?.attachments) ? envelope.attachments : [];
    return { text: nextText, attachments, envelope };
  } catch {
    return { text: raw.trim(), attachments: [], envelope: null };
  }
}

function sanitizeFilename(name, fallback = 'attachment') {
  const base = String(name || fallback)
    .replace(/[^a-zA-Z0-9._-]+/g, '-')
    .replace(/-+/g, '-')
    .replace(/^-|-$/g, '');
  return (base || fallback).slice(0, 120);
}

function writeAttachmentRef(mediaId, record) {
  fs.mkdirSync(UPLOAD_REF_DIR, { recursive: true });
  fs.writeFileSync(path.join(UPLOAD_REF_DIR, `${mediaId}.json`), JSON.stringify(record, null, 2));
}

function readAttachmentRef(mediaId) {
  const safeMediaId = String(mediaId || '').trim();
  if (!safeMediaId) throw new Error('attachment_media_id_required');
  if (!/^[a-zA-Z0-9_-]{8,120}$/.test(safeMediaId)) throw new Error(`attachment_media_id_invalid:${safeMediaId}`);

  const refPath = path.join(UPLOAD_REF_DIR, `${safeMediaId}.json`);
  if (!fs.existsSync(refPath)) throw new Error(`attachment_media_id_not_found:${safeMediaId}`);

  const record = JSON.parse(fs.readFileSync(refPath, 'utf8'));
  const filePath = path.resolve(String(record?.path || record?.filePath || ''));
  if (!filePath || (!filePath.startsWith(MEDIA_ROOT + path.sep) && filePath !== MEDIA_ROOT)) {
    throw new Error(`attachment_media_id_path_invalid:${safeMediaId}`);
  }
  if (!fs.existsSync(filePath) || !fs.statSync(filePath).isFile()) throw new Error(`attachment_media_missing:${safeMediaId}`);

  return {
    mediaId: safeMediaId,
    kind: record.kind === 'file' ? 'file' : (String(record?.mimeType || '').startsWith('image/') ? 'image' : 'file'),
    name: pickFirstString(record.name, record.filename) || safeMediaId,
    mimeType: pickFirstString(record.mimeType, record.contentType) || 'application/octet-stream',
    size: Number(record.size || 0),
    path: filePath,
    filePath,
    url: filePath,
    createdAt: record.createdAt || null,
    sessionId: sanitizeSessionId(record.sessionId || 'lucy-main')
  };
}

function saveIncomingAttachment(sessionId, attachment, index = 0) {
  const name = pickFirstString(attachment?.name, attachment?.filename) || `attachment-${index + 1}`;
  const mimeType = pickFirstString(attachment?.mimeType, attachment?.contentType) || 'application/octet-stream';
  const kind = String(attachment?.kind || '').toLowerCase() === 'file' ? 'file' : (mimeType.startsWith('image/') ? 'image' : 'file');
  const dataUrl = String(attachment?.dataUrl || attachment?.data || '').trim();
  const base64Match = dataUrl.match(/^data:([^;,]+)?;base64,(.+)$/s);
  if (!base64Match) throw new Error(`invalid_attachment_data:${name}`);

  const [, embeddedMimeType, base64Payload] = base64Match;
  const finalMimeType = embeddedMimeType || mimeType;
  const buffer = Buffer.from(base64Payload, 'base64');
  const uploadDir = path.join(MEDIA_ROOT, 'web-uploads', sanitizeSessionId(sessionId));
  fs.mkdirSync(uploadDir, { recursive: true });

  const safeName = sanitizeFilename(name);
  const mediaId = randomUUID().replace(/-/g, '');
  const finalPath = path.join(uploadDir, `${Date.now()}-${randomUUID()}-${safeName}`);
  fs.writeFileSync(finalPath, buffer);

  const refRecord = {
    mediaId,
    kind,
    name,
    mimeType: finalMimeType,
    size: Number(attachment?.size || buffer.length || 0),
    sessionId: sanitizeSessionId(sessionId),
    path: finalPath,
    filePath: finalPath,
    createdAt: new Date().toISOString()
  };
  writeAttachmentRef(mediaId, refRecord);

  return {
    mediaId,
    kind,
    name,
    mimeType: finalMimeType,
    size: Number(attachment?.size || buffer.length || 0),
    url: finalPath,
    path: finalPath,
    filePath: finalPath
  };
}

function resolveAttachmentRefs(sessionId, attachments = []) {
  const normalizedSessionId = sanitizeSessionId(sessionId || 'lucy-main');
  return attachments.map((attachment, index) => {
    if (!attachment || typeof attachment !== 'object') throw new Error(`attachment_ref_invalid:${index}`);
    const resolved = readAttachmentRef(attachment.mediaId);
    if (resolved.sessionId !== normalizedSessionId) {
      throw new Error(`attachment_session_mismatch:${attachment.mediaId}`);
    }
    return resolved;
  });
}

function buildGatewayMessage(message, attachments = []) {
  const cleanMessage = String(message || '').trim();
  if (!attachments.length) return cleanMessage;

  const envelope = {
    attachments: attachments.map((item) => ({
      kind: item.kind,
      name: item.name,
      mimeType: item.mimeType,
      size: item.size,
      url: item.url,
      path: item.path,
      filePath: item.filePath
    })),
    note: 'User attached local files. If they matter, inspect the local file paths with your available tools before answering.'
  };

  return `${cleanMessage || '請查看我附上的附件。'}\n\n${ATTACHMENT_MARKER_START}\n${JSON.stringify(envelope, null, 2)}\n${ATTACHMENT_MARKER_END}`;
}

function pickFirstString(...values) {
  for (const value of values) {
    if (typeof value === 'string' && value.trim()) return value.trim();
  }
  return '';
}

function resolveBlockUrl(block) {
  if (!block || typeof block !== 'object') return '';
  const image = block.image && typeof block.image === 'object' ? block.image : null;
  const file = block.file && typeof block.file === 'object' ? block.file : null;
  const source = block.source && typeof block.source === 'object' ? block.source : null;

  return pickFirstString(
    block.url,
    block.uri,
    block.src,
    block.path,
    block.filePath,
    block.mediaUrl,
    block.imageUrl,
    block.assetUrl,
    image?.url,
    image?.uri,
    image?.src,
    image?.path,
    image?.filePath,
    file?.url,
    file?.uri,
    file?.path,
    file?.filePath,
    source?.url,
    source?.uri,
    source?.path,
    source?.filePath
  );
}

function normalizeAttachmentBlock(block) {
  if (!block || typeof block !== 'object') return null;
  const type = String(block.type || '').toLowerCase();
  const url = resolveBlockUrl(block);
  const mimeType = pickFirstString(block.mimeType, block.contentType, block.file?.mimeType, block.image?.mimeType);
  const name = pickFirstString(block.name, block.filename, block.title, block.file?.name, block.file?.filename);
  const kind = type.includes('image') || mimeType.startsWith('image/') ? 'image' : 'file';

  if (!url && !name) return null;
  if (!['image', 'input_image', 'image_url', 'file', 'attachment', 'document', 'media'].includes(type) && !mimeType) {
    return null;
  }

  return {
    kind,
    type,
    url,
    name,
    mimeType,
    source: 'content-block'
  };
}

function normalizeMessage(message) {
  const content = Array.isArray(message?.content) ? message.content : [];
  const baseText = extractTextFromMessage(message) || String(message?.text || '').trim();
  const parsedEnvelope = parseAttachmentEnvelope(baseText);
  const split = splitMediaLines(parsedEnvelope.text);
  const attachments = content.map(normalizeAttachmentBlock).filter(Boolean);

  for (const attachment of parsedEnvelope.attachments) {
    const normalized = normalizeAttachmentBlock(attachment) || (attachment?.url ? {
      kind: attachment.kind === 'file' ? 'file' : 'image',
      type: attachment.kind === 'file' ? 'attachment' : 'input_image',
      url: attachment.url,
      name: attachment.name,
      mimeType: attachment.mimeType,
      source: 'web-envelope'
    } : null);
    if (normalized && !attachments.some((item) => item.url && item.url === normalized.url)) attachments.push(normalized);
  }

  for (const media of split.media) {
    if (!attachments.some((item) => item.url && item.url === media.url)) attachments.push(media);
  }

  return {
    role: message?.role,
    senderLabel: message?.senderLabel,
    text: split.text,
    attachments,
    content
  };
}

function isRenderableHistoryMessage(message) {
  const normalized = normalizeMessage(message);
  const role = String(normalized?.role || '').toLowerCase();
  const text = String(normalized?.text || '').trim();
  const senderLabel = String(normalized?.senderLabel || '').toLowerCase();
  const hasAttachments = Array.isArray(normalized?.attachments) && normalized.attachments.length > 0;

  if (!['user', 'assistant'].includes(role)) return false;
  if (senderLabel === 'cli') return false;
  if (text.toUpperCase() === 'NO_REPLY') return false;
  if (!text && !hasAttachments) return false;
  return true;
}

async function streamAssistantReply({ key, message, onDelta, onFinal, onReady }) {
  const client = new GatewayWsClient();
  let finished = false;
  let currentText = '';
  let runId = null;
  let timeout = null;

  const finish = async (finalText) => {
    if (finished) return;
    finished = true;
    clearTimeout(timeout);
    try { await onFinal(finalText || currentText); } finally { client.close(); }
  };

  const fail = async (error) => {
    if (finished) return;
    finished = true;
    clearTimeout(timeout);
    client.close();
    throw error;
  };

  timeout = setTimeout(() => {
    if (!finished) {
      client.close();
    }
  }, TIMEOUT_MS);

  await client.connect();
  client.onEvent = async (frame) => {
    try {
      const payload = frame.payload || {};
      if (payload.sessionKey !== key) return;

      if (frame.event === 'agent' && payload.stream === 'assistant') {
        const nextText = String(payload.data?.text || '');
        const delta = String(payload.data?.delta || '');
        if (!runId) runId = payload.runId || null;
        if (nextText && nextText !== currentText) {
          currentText = nextText;
          await onDelta({ text: currentText, delta, runId });
        }
        return;
      }

      if (frame.event === 'chat' && payload.state === 'final') {
        await finish(normalizeMessage(payload.message));
        return;
      }

      if (frame.event === 'session.message' && payload.message?.role === 'assistant') {
        const finalMessage = normalizeMessage(payload.message);
        if (finalMessage.text || finalMessage.attachments?.length) await finish(finalMessage);
      }
    } catch {
      // ignore event handler errors here; request path will close if needed
    }
  };

  await client.request('sessions.create', { key }, 30000).catch(() => null);
  await client.request('sessions.messages.subscribe', { key }, 30000);
  onReady?.();
  const sendPayload = await client.request('sessions.send', { key, message }, 120000);
  if (sendPayload?.runId) runId = sendPayload.runId;

  return await new Promise((resolve, reject) => {
    const guard = setInterval(() => {
      if (finished) {
        clearInterval(guard);
        resolve({ ok: true, text: currentText, runId });
      }
    }, 100);

    const originalClose = client.close.bind(client);
    client.close = () => {
      clearInterval(guard);
      originalClose();
      if (!finished) reject(new Error('gateway_stream_closed_before_final'));
    };
  });
}

const server = http.createServer(async (req, res) => {
  if (req.method === 'OPTIONS') {
    res.writeHead(204, {
      'Access-Control-Allow-Origin': '*',
      'Access-Control-Allow-Methods': 'POST, OPTIONS, GET',
      'Access-Control-Allow-Headers': 'Content-Type'
    });
    res.end();
    return;
  }

  const requestUrl = new URL(req.url, `http://${req.headers.host || '127.0.0.1'}`);

  if (req.method === 'GET' && requestUrl.pathname === '/health') {
    json(res, 200, { ok: true, service: 'lucy-web-bridge', streaming: true, pid: process.pid, port: PORT });
    return;
  }

  if (req.method === 'GET' && requestUrl.pathname === '/media/local') {
    const filePath = resolveSafeMediaPath(requestUrl.searchParams.get('path'));
    if (!filePath) {
      json(res, 404, { ok: false, error: 'media_not_found' });
      return;
    }
    serveStaticFile(res, filePath, 'public, max-age=86400');
    return;
  }

  if (req.method === 'GET' && !requestUrl.pathname.startsWith('/api/')) {
    const staticPath = resolveSafeWebPath(requestUrl.pathname);
    if (staticPath) {
      serveStaticFile(res, staticPath, staticPath.endsWith('index.html') ? 'no-cache' : 'public, max-age=3600');
      return;
    }

    if (requestUrl.pathname === '/' || requestUrl.pathname === '/index.html') {
      json(res, 404, { ok: false, error: 'web_not_found' });
      return;
    }

    json(res, 404, { ok: false, error: 'static_not_found' });
    return;
  }

  if (req.method === 'GET' && requestUrl.pathname === '/api/history') {
    const sessionId = sanitizeSessionId(requestUrl.searchParams.get('sessionId'));
    const key = `${KEY_PREFIX}${sessionId}`;
    try {
      const items = await withTimeout(getHistory(key, 80), HISTORY_TIMEOUT_MS + 1000, 'history');
      const normalizedItems = items
        .filter(isRenderableHistoryMessage)
        .map(normalizeMessage);
      json(res, 200, { ok: true, sessionId, key, items: normalizedItems });
    } catch (error) {
      json(res, 500, { ok: false, error: 'history_failed', detail: String(error.message || error) });
    }
    return;
  }

  if (req.method === 'GET' && requestUrl.pathname === '/api/status') {
    const sessionId = sanitizeSessionId(requestUrl.searchParams.get('sessionId') || 'lucy-main');
    try {
      const snapshot = await withTimeout(getStatusSnapshot(sessionId), 6500, 'status');
      json(res, 200, { ok: true, sessionId, ...snapshot });
    } catch (error) {
      json(res, 200, { ok: true, sessionId, ...getFallbackStatusSnapshot(sessionId, String(error.message || error)) });
    }
    return;
  }

  if (req.method === 'POST' && requestUrl.pathname === '/api/upload') {
    let payload;
    try {
      payload = await parseBody(req);
    } catch {
      json(res, 400, { ok: false, error: 'bad_request' });
      return;
    }

    const sessionId = sanitizeSessionId(payload.sessionId || 'lucy-main');
    const rawAttachments = Array.isArray(payload.attachments) ? payload.attachments : [];

    try {
      enforceRateLimit(req, 'upload', sessionId);
      validateIncomingUploadAttachments(rawAttachments);
      const uploaded = rawAttachments.map((attachment, index) => saveIncomingAttachment(sessionId, attachment, index)).map((item) => ({
        mediaId: item.mediaId,
        kind: item.kind,
        name: item.name,
        mimeType: item.mimeType,
        size: item.size,
        url: item.url,
        filePath: item.filePath,
        status: 'ready'
      }));
      json(res, 200, { ok: true, sessionId, attachments: uploaded });
    } catch (error) {
      const normalized = classifyBridgeError(error, 'upload_failed');
      const status = normalized.code === 'rate_limit_exceeded' ? 429 : (normalized.retryable ? 500 : 400);
      json(res, status, { ok: false, error: normalized.code, detail: normalized.detail, retryable: normalized.retryable });
    }
    return;
  }

  if (req.method !== 'POST' || !['/api/chat', '/api/chat/stream'].includes(requestUrl.pathname)) {
    json(res, 404, { ok: false, error: 'not_found' });
    return;
  }

  let payload;
  try {
    payload = await parseBody(req);
  } catch {
    json(res, 400, { ok: false, error: 'bad_request' });
    return;
  }

  const message = String(payload.message || '').trim();
  const rawAttachments = Array.isArray(payload.attachments) ? payload.attachments : [];
  let savedAttachments = [];
  const sessionId = sanitizeSessionId(payload.sessionId);

  try {
    enforceRateLimit(req, 'chat', sessionId);
  } catch (error) {
    const normalized = classifyBridgeError(error, 'bridge_failed');
    json(res, 429, { ok: false, error: normalized.code, detail: normalized.detail, retryable: normalized.retryable });
    return;
  }

  try {
    savedAttachments = resolveAttachmentRefs(sessionId, rawAttachments);
  } catch (error) {
    const normalized = classifyBridgeError(error, 'attachment_invalid');
    json(res, 400, { ok: false, error: normalized.code, detail: normalized.detail, retryable: normalized.retryable });
    return;
  }

  if (!message && !savedAttachments.length) {
    json(res, 400, { ok: false, error: 'message_required', detail: 'message_required', retryable: false });
    return;
  }

  const key = `${KEY_PREFIX}${sessionId}`;
  const gatewayMessage = buildGatewayMessage(message, savedAttachments);

  if (requestUrl.pathname === '/api/chat') {
    try {
      const result = await streamAssistantReply({
        key,
        message: gatewayMessage
      });
      json(res, 200, { ok: true, sessionId, reply: result?.text || '' });
    } catch (error) {
      const normalized = classifyBridgeError(error, 'bridge_failed');
      json(res, 500, { ok: false, error: normalized.code, detail: normalized.detail, retryable: normalized.retryable });
    }
    return;
  }

  writeSseHeaders(res);
  sse(res, 'ready', { ok: true, sessionId });

  const closeStream = () => {
    try { res.end(); } catch {}
  };
  req.on('close', closeStream);

  try {
    await streamAssistantReply({
      key,
      message: gatewayMessage,
      onReady: () => sse(res, 'ack', { sessionId }),
      onDelta: ({ text, delta, runId }) => sse(res, 'delta', { text, delta, runId, sessionId }),
      onFinal: async (messagePayload) => {
        sse(res, 'final', {
          text: messagePayload?.text || '',
          item: messagePayload,
          sessionId
        });
        closeStream();
      }
    });
  } catch (error) {
    const normalized = classifyBridgeError(error, 'stream_failed');
    sse(res, 'error', { error: normalized.code, detail: normalized.detail, retryable: normalized.retryable, sessionId });
    closeStream();
  }
});

server.on('error', (error) => {
  console.error(`[lucy-web-bridge] server error: ${error?.code || 'unknown'} ${error?.message || error}`);
  process.exit(error?.code === 'EADDRINUSE' ? 98 : 1);
});

async function startServer() {
  const existing = await pingLocalBridge();
  if (existing?.ok && existing?.service === 'lucy-web-bridge') {
    console.log(`Lucy web bridge already healthy on port ${PORT}; exiting duplicate starter (pid=${existing.pid || 'unknown'})`);
    process.exit(0);
  }

  server.listen(PORT, HOST, () => {
    console.log(`Lucy web bridge listening on http://${HOST}:${PORT}`);
  });
}

startServer().catch((error) => {
  console.error(`[lucy-web-bridge] failed to start: ${error?.message || error}`);
  process.exit(1);
});
