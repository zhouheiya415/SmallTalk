#!/usr/bin/env node
'use strict';

/**
 * 新建标签页 - 局域网协作小工具
 * 零依赖：只用 Node.js 内置模块。
 * 启动：node server.js [端口] [--open] [--no-save]
 */

const http = require('http');
const fs = require('fs');
const fsp = fs.promises;
const path = require('path');
const os = require('os');
const crypto = require('crypto');
const { Transform, Writable } = require('stream');
const { pipeline } = require('stream/promises');

const ARGS = process.argv.slice(2);
let portArg = '';
let passwordArg = '';
for (let i = 0; i < ARGS.length; i++) {
  const arg = ARGS[i];
  if (arg === '--password' || arg === '-p') {
    passwordArg = ARGS[++i] || '';
  } else if (arg.startsWith('--password=')) {
    passwordArg = arg.slice('--password='.length);
  } else if (arg === '--port') {
    portArg = ARGS[++i] || '';
  } else if (arg.startsWith('--port=')) {
    portArg = arg.slice('--port='.length);
  } else if (/^\d+$/.test(arg) && !portArg) {
    portArg = arg;
  }
}

const PORT = Number(process.env.PORT || portArg || 8787);
const MEMORY_ONLY =
  ARGS.includes('--no-save') ||
  ARGS.includes('--memory') ||
  /^(1|true|yes)$/i.test(process.env.NO_SAVE || '');
let AUTH_PASSWORD = process.env.CHAT_PASSWORD || passwordArg || '';
if (!AUTH_PASSWORD) {
  try {
    const line = fs
      .readFileSync(path.join(__dirname, 'password.local'), 'utf8')
      .replace(/^\uFEFF/, '')
      .split(/\r?\n/)[0]
      .trim();
    if (line) AUTH_PASSWORD = line;
  } catch {}
}
const AUTH_ENABLED = AUTH_PASSWORD.length > 0;
const SESSION_COOKIE = 'newtab_auth';
const SESSION_TTL = 12 * 60 * 60 * 1000;
const sessions = new Map();
const loginAttempts = new Map();
const LOGIN_WINDOW = 10 * 60 * 1000;
const LOGIN_MAX = 10;

const HOST = '0.0.0.0';
const ROOT = __dirname;
const DATA_DIR = path.join(ROOT, 'data');
const UPLOAD_DIR = path.join(DATA_DIR, 'uploads');
const DB_FILE = path.join(DATA_DIR, 'db.json');
const INDEX_FILE = path.join(ROOT, 'public', 'index.html');

const MAX_UPLOAD = MEMORY_ONLY ? 200 * 1024 * 1024 : 1024 * 1024 * 1024;
const UPLOAD_LIMIT_LABEL = MEMORY_ONLY ? '200MB' : '1GB';
const MAX_TEXT = 10000;
const HISTORY_LIMIT = 500;
const PREVIEW_MIMES = new Set([
  'image/png',
  'image/jpeg',
  'image/gif',
  'image/webp',
  'image/bmp',
  'image/avif',
]);

let db = { messages: [], files: {} };
if (!MEMORY_ONLY) {
  fs.mkdirSync(UPLOAD_DIR, { recursive: true });
  try {
    const parsed = JSON.parse(fs.readFileSync(DB_FILE, 'utf8'));
    if (Array.isArray(parsed.messages)) db.messages = parsed.messages;
    if (parsed.files && typeof parsed.files === 'object') db.files = parsed.files;
  } catch (err) {
    if (err.code !== 'ENOENT') console.error('历史记录读取失败：' + err.message);
  }
}

/* ---------------- 工具函数 ---------------- */

function httpError(status, message) {
  const err = new Error(message);
  err.status = status;
  return err;
}

function json(res, status, obj, extraHeaders) {
  if (res.headersSent || res.destroyed) return;
  const body = JSON.stringify(obj);
  res.writeHead(status, {
    'Content-Type': 'application/json; charset=utf-8',
    'Content-Length': Buffer.byteLength(body),
    'Cache-Control': 'no-store',
    ...(extraHeaders || {}),
  });
  res.end(body);
}

function notFound(res) {
  if (res.headersSent || res.destroyed) return;
  res.writeHead(404, { 'Content-Type': 'text/plain; charset=utf-8' });
  res.end('404 Not Found');
}

// 违禁昵称（不区分大小写，自动忽略首尾空格和不可见字符）
const FORBIDDEN_NAMES = ['frankie', 'shaw'];
const NICKNAME_REJECTED = '该昵称不可用，请换一个';
const NAME_TAKEN = '该名字已有人使用，请换一个';

function normalizeName(value) {
  return String(value || '')
    .normalize('NFKC')
    .replace(/[\u200b-\u200f\ufeff]/g, '')
    .trim()
    .replace(/\s+/g, ' ')
    .toLowerCase();
}

function isForbiddenName(value) {
  return FORBIDDEN_NAMES.includes(normalizeName(value));
}

function cleanUserName(value) {
  const s = String(value || '')
    .replace(/[\u0000-\u001f\u007f]/g, '')
    .trim()
    .replace(/\s+/g, ' ');
  return [...s].slice(0, 20).join('') || '匿名';
}

// 显示用的名字：历史数据或伪造请求里的违禁名统一显示为匿名
function safeDisplayName(value) {
  const name = cleanUserName(value);
  return isForbiddenName(name) ? '匿名' : name;
}

function withDisplayName(msg) {
  const copy = { ...msg, name: safeDisplayName(msg.name) };
  if (copy.replyTo) copy.replyTo = { ...copy.replyTo, name: safeDisplayName(copy.replyTo.name) };
  return copy;
}

// 每条消息记录「谁读了」：cid + 当时显示的名字
function readerEntry(cid, name) {
  return { cid, name: safeDisplayName(name) };
}

// 老数据里 readers 可能只是 cid 字符串，用他最近一条消息的名字补上
function nameForCid(cid) {
  for (let i = db.messages.length - 1; i >= 0; i--) {
    const m = db.messages[i];
    if (m.cid === cid && m.name) return safeDisplayName(m.name);
  }
  return '匿名';
}

function normalizeReader(reader) {
  if (typeof reader === 'string') return { cid: reader, name: nameForCid(reader) };
  if (reader && reader.cid) return { cid: reader.cid, name: safeDisplayName(reader.name || nameForCid(reader.cid)) };
  return null;
}

function messageReaders(msg) {
  if (!Array.isArray(msg.readers)) return [];
  return msg.readers
    .map(normalizeReader)
    .filter((reader) => reader && reader.cid && reader.cid !== msg.cid);
}

// 发送者本人看自己的消息时，才下发具体已读名单；其他人只拿到人数
function publicMessage(msg, viewerCid) {
  const copy = withDisplayName(msg);
  delete copy.readers;
  const readers = messageReaders(msg);
  copy.readBy = readers.length;
  copy.trackRead = Array.isArray(msg.readers);
  if (viewerCid && viewerCid === msg.cid) {
    copy.readers = readers.map((reader) => ({ name: reader.name }));
  }
  return copy;
}

function cleanFileName(value) {
  const s = String(value || '')
    .replace(/[\u0000-\u001f\u007f]/g, '')
    .trim();
  return [...s].slice(0, 120).join('');
}

function encodeRFC5987(value) {
  return encodeURIComponent(value).replace(/['()*]/g, (c) => '%' + c.charCodeAt(0).toString(16).toUpperCase());
}

function readBody(req, limit) {
  return new Promise((resolve, reject) => {
    let size = 0;
    const chunks = [];
    function onData(chunk) {
      size += chunk.length;
      if (size > limit) {
        req.removeListener('data', onData);
        req.resume();
        reject(httpError(413, '内容过大'));
        return;
      }
      chunks.push(chunk);
    }
    req.on('data', onData);
    req.on('end', () => resolve(Buffer.concat(chunks)));
    req.on('error', reject);
  });
}

async function readJson(req, limit) {
  const buf = await readBody(req, limit);
  try {
    return JSON.parse(buf.toString('utf8'));
  } catch {
    throw httpError(400, '请求格式错误');
  }
}

/* ---------------- 访问密码 ---------------- */

function getCookie(req, name) {
  const header = req.headers.cookie;
  if (!header) return '';
  for (const part of header.split(';')) {
    const idx = part.indexOf('=');
    if (idx < 0) continue;
    if (part.slice(0, idx).trim() === name) return part.slice(idx + 1).trim();
  }
  return '';
}

function isAuthenticated(req) {
  if (!AUTH_ENABLED) return true;
  const token = getCookie(req, SESSION_COOKIE);
  if (!token) return false;
  const expires = sessions.get(token);
  if (!expires) return false;
  if (Date.now() > expires) {
    sessions.delete(token);
    return false;
  }
  return true;
}

function passwordMatches(input) {
  const a = crypto.createHash('sha256').update(String(input)).digest();
  const b = crypto.createHash('sha256').update(AUTH_PASSWORD).digest();
  return crypto.timingSafeEqual(a, b);
}

function remoteIp(req) {
  return req.socket.remoteAddress || 'unknown';
}

function loginBlocked(ip) {
  const record = loginAttempts.get(ip);
  if (!record) return false;
  if (Date.now() > record.resetAt) {
    loginAttempts.delete(ip);
    return false;
  }
  return record.count >= LOGIN_MAX;
}

function recordLoginFailure(ip) {
  const now = Date.now();
  let record = loginAttempts.get(ip);
  if (!record || now > record.resetAt) {
    record = { count: 0, resetAt: now + LOGIN_WINDOW };
  }
  record.count++;
  loginAttempts.set(ip, record);
}

const authCleanup = setInterval(() => {
  const now = Date.now();
  for (const [token, expires] of sessions) {
    if (expires <= now) sessions.delete(token);
  }
  for (const [ip, record] of loginAttempts) {
    if (record.resetAt <= now) loginAttempts.delete(ip);
  }
}, 10 * 60 * 1000);
authCleanup.unref();

/* ---------------- 数据 ---------------- */

let saveTimer = null;
function persist() {
  if (MEMORY_ONLY) return;
  if (saveTimer) return;
  saveTimer = setTimeout(() => {
    saveTimer = null;
    const data = JSON.stringify(db);
    fsp.writeFile(DB_FILE, data).catch((err) => console.error('保存记录失败：' + err.message));
  }, 500);
}

function persistNow() {
  if (MEMORY_ONLY) return;
  if (saveTimer) {
    clearTimeout(saveTimer);
    saveTimer = null;
  }
  try {
    fs.writeFileSync(DB_FILE, JSON.stringify(db));
  } catch (err) {
    console.error('保存记录失败：' + err.message);
  }
}

const clients = new Set(); // res

function sseWrite(res, event, data) {
  const payload = 'event: ' + event + '\ndata: ' + JSON.stringify(data) + '\n\n';
  try {
    res.write(payload);
  } catch {
    clients.delete(res);
  }
}

function broadcast(event, data) {
  const payload = 'event: ' + event + '\ndata: ' + JSON.stringify(data) + '\n\n';
  for (const res of clients) {
    try {
      res.write(payload);
    } catch {
      clients.delete(res);
    }
  }
}

// 按接收人分别序列化：只有消息作者能拿到已读名单
function broadcastFor(event, items, toData) {
  for (const res of clients) {
    const cid = res.smalltalk && res.smalltalk.cid;
    const payload = 'event: ' + event + '\ndata: ' + JSON.stringify(toData(cid)) + '\n\n';
    try {
      res.write(payload);
    } catch {
      clients.delete(res);
    }
  }
}

function onlineList() {
  const map = new Map();
  for (const res of clients) {
    if (res.smalltalk) map.set(res.smalltalk.cid, res.smalltalk.name);
  }
  return [...map].map(([cid, name]) => ({ cid, name }));
}

function broadcastPresence() {
  broadcast('presence', onlineList());
}

// 同一个 cid 可能同时开着多个标签页，以最近一次连接上报的名字为准
function currentNameForCid(cid, fallback) {
  if (!cid) return fallback;
  let latest = '';
  for (const res of clients) {
    const session = res.smalltalk;
    if (session && session.cid === cid && session.name) latest = session.name;
  }
  return latest || fallback;
}

// 同一个名字只允许当前在线的一个 cid 使用；本人重连/改名不受影响
function nameTakenByOther(value, cid) {
  const key = normalizeName(value);
  if (!key || key === '匿名') return false;
  for (const res of clients) {
    const session = res.smalltalk;
    if (!session || !session.cid) continue;
    if (cid && session.cid === cid) continue;
    if (normalizeName(session.name) === key) return true;
  }
  return false;
}

function addMessage(msg) {
  db.messages.push(msg);
  if (db.messages.length > HISTORY_LIMIT) {
    const removed = db.messages.splice(0, db.messages.length - HISTORY_LIMIT);
    if (MEMORY_ONLY) {
      for (const old of removed) {
        if (old.fileId && !db.messages.some((m) => m.fileId === old.fileId)) {
          delete db.files[old.fileId];
        }
      }
    }
  }
  persist();
  broadcastFor('message', msg, (cid) => publicMessage(msg, cid));
}

/* ---------------- 路由处理 ---------------- */

async function serveIndex(res) {
  const html = await fsp.readFile(INDEX_FILE);
  res.writeHead(200, {
    'Content-Type': 'text/html; charset=utf-8',
    'Content-Length': html.length,
    'Cache-Control': 'no-cache',
  });
  res.end(html);
}

function handleAuth(req, res) {
  json(res, 200, { required: AUTH_ENABLED, authenticated: isAuthenticated(req) });
}

function handleInfo(req, res) {
  json(res, 200, {
    port: PORT,
    urls: lanAddresses().map((ip) => `http://${ip}:${PORT}`),
    localhost: `http://localhost:${PORT}`,
    authRequired: AUTH_ENABLED,
  });
}

async function handleLogin(req, res) {
  if (!AUTH_ENABLED) return json(res, 400, { error: '未启用访问密码' });

  const ip = remoteIp(req);
  if (loginBlocked(ip)) return json(res, 429, { error: '尝试次数过多，请稍后再试' });

  const data = await readJson(req, 8 * 1024);
  const input = String(data.password || '');
  if (!passwordMatches(input)) {
    recordLoginFailure(ip);
    await new Promise((resolve) => setTimeout(resolve, 250));
    return json(res, 401, { error: '密码错误' });
  }

  loginAttempts.delete(ip);
  const token = crypto.randomBytes(32).toString('hex');
  sessions.set(token, Date.now() + SESSION_TTL);
  json(res, 200, { ok: true }, {
    'Set-Cookie': `${SESSION_COOKIE}=${token}; HttpOnly; SameSite=Lax; Path=/`,
  });
}

function handleCheckName(req, res, url) {
  const rawName = url.searchParams.get('user');
  if (isForbiddenName(rawName)) {
    return json(res, 403, { ok: false, error: NICKNAME_REJECTED });
  }
  const name = cleanUserName(rawName);
  const cid = String(url.searchParams.get('cid') || '').slice(0, 64);
  if (nameTakenByOther(name, cid)) {
    return json(res, 409, { ok: false, error: NAME_TAKEN });
  }
  json(res, 200, { ok: true });
}

function handleEvents(req, res, url) {
  const rawName = url.searchParams.get('user');
  if (isForbiddenName(rawName)) {
    return json(res, 403, { error: NICKNAME_REJECTED });
  }
  const name = cleanUserName(rawName);
  const cid = String(url.searchParams.get('cid') || '').slice(0, 64) || crypto.randomUUID();
  if (nameTakenByOther(name, cid)) {
    return json(res, 409, { error: NAME_TAKEN });
  }

  res.writeHead(200, {
    'Content-Type': 'text/event-stream; charset=utf-8',
    'Cache-Control': 'no-cache, no-transform',
    Connection: 'keep-alive',
    'X-Accel-Buffering': 'no',
  });
  if (res.socket) res.socket.setNoDelay(true);
  res.write('retry: 2000\n\n');

  res.smalltalk = { name, cid };
  sseWrite(res, 'history', db.messages.map((m) => publicMessage(m, cid)));
  clients.add(res);
  broadcastPresence();

  let closed = false;
  const cleanup = () => {
    if (closed) return;
    closed = true;
    clients.delete(res);
    broadcastPresence();
  };
  res.on('close', cleanup);
  res.on('error', cleanup);
}

function quoteOf(target) {
  let text = '';
  if (target.recalled) text = '消息已撤回';
  else if (target.type === 'text') text = target.text || '';
  else if (target.type === 'image') text = '[图片] ' + (target.fileName || '');
  else text = '[文件] ' + (target.fileName || '');
  return {
    id: target.id,
    name: safeDisplayName(target.name),
    text: [...String(text)].slice(0, 200).join(''),
  };
}

async function handleSend(req, res) {
  const data = await readJson(req, 64 * 1024);
  const cid = String(data.cid || '').slice(0, 64);
  const rawUser = currentNameForCid(cid, data.user);
  if (isForbiddenName(rawUser)) return json(res, 403, { error: NICKNAME_REJECTED });
  const name = cleanUserName(rawUser);
  if (nameTakenByOther(name, cid)) return json(res, 409, { error: NAME_TAKEN });
  const text = String(data.text || '').trim();
  if (!text) return json(res, 400, { error: '消息不能为空' });

  let replyTo = null;
  const rawReply = data.replyTo;
  if (rawReply && typeof rawReply === 'object' && rawReply.id) {
    const replyId = String(rawReply.id).slice(0, 64);
    const target = db.messages.find((m) => m.id === replyId);
    if (target) {
      replyTo = quoteOf(target);
    } else if (rawReply.text) {
      replyTo = {
        id: replyId,
        name: safeDisplayName(rawReply.name),
        text: [...String(rawReply.text)].slice(0, 200).join(''),
      };
    }
  }

  const msg = {
    id: crypto.randomUUID(),
    type: 'text',
    name,
    cid,
    text: [...text].slice(0, MAX_TEXT).join(''),
    ts: Date.now(),
    readers: [],
    ...(replyTo ? { replyTo } : {}),
  };
  addMessage(msg);
  json(res, 200, { ok: true, id: msg.id });
}

async function handleRead(req, res) {
  const data = await readJson(req, 8 * 1024);
  const cid = String(data.cid || '').slice(0, 64);
  const readerName = safeDisplayName(data.user);
  const ids = Array.isArray(data.ids) ? data.ids.slice(0, 200).map((id) => String(id).slice(0, 64)) : [];
  if (!cid || !ids.length) return json(res, 200, { ok: true, updated: 0 });

  const updated = [];
  for (const id of ids) {
    const msg = db.messages.find((m) => m.id === id);
    if (!msg || msg.cid === cid) continue;
    if (!Array.isArray(msg.readers)) msg.readers = [];
    const exists = msg.readers.some((reader) => {
      const r = normalizeReader(reader);
      return r && r.cid === cid;
    });
    if (exists) continue;
    msg.readers.push(readerEntry(cid, readerName));
    updated.push(msg);
  }

  if (updated.length) {
    persist();
    broadcastFor('read', updated, (viewerCid) =>
      updated.map((msg) => ({
        id: msg.id,
        readBy: messageReaders(msg).length,
        ...(viewerCid && viewerCid === msg.cid
          ? { readers: messageReaders(msg).map((reader) => ({ name: reader.name })) }
          : {}),
      }))
    );
  }
  json(res, 200, { ok: true, updated: updated.length });
}

async function handleRecall(req, res) {
  const data = await readJson(req, 4 * 1024);
  const id = String(data.id || '').slice(0, 64);
  const cid = String(data.cid || '').slice(0, 64);
  const msg = db.messages.find((m) => m.id === id);
  if (!msg) return json(res, 404, { error: '消息不存在或已被清理' });
  if (!cid || msg.cid !== cid) return json(res, 403, { error: '只能撤回自己的消息' });
  if (msg.recalled) return json(res, 200, { ok: true });

  const fileId = msg.fileId;
  msg.recalled = true;
  msg.recalledAt = Date.now();
  delete msg.text;
  delete msg.fileId;
  delete msg.fileName;
  delete msg.fileSize;
  delete msg.mime;
  delete msg.preview;

  // 引用里保存的原文也一并清掉
  for (const m of db.messages) {
    if (m.replyTo && m.replyTo.id === id) m.replyTo.text = '消息已撤回';
  }

  if (fileId && !db.messages.some((m) => m.fileId === fileId)) {
    delete db.files[fileId];
    if (!MEMORY_ONLY) fsp.unlink(path.join(UPLOAD_DIR, fileId)).catch(() => {});
  }

  persist();
  broadcast('recall', { id, cid: msg.cid, name: safeDisplayName(msg.name) });
  json(res, 200, { ok: true });
}

async function handleUpload(req, res, url) {
  const cid = String(url.searchParams.get('cid') || '').slice(0, 64);
  const rawUser = currentNameForCid(cid, url.searchParams.get('user'));
  if (isForbiddenName(rawUser)) return json(res, 403, { error: NICKNAME_REJECTED });
  const name = cleanUserName(rawUser);
  if (nameTakenByOther(name, cid)) return json(res, 409, { error: NAME_TAKEN });
  const original = cleanFileName(url.searchParams.get('name')) || 'file';
  let mime = String(url.searchParams.get('type') || '').toLowerCase();
  if (!/^[a-z0-9.+-]+\/[a-z0-9.+-]+$/.test(mime)) mime = 'application/octet-stream';

  const lenHeader = req.headers['content-length'];
  if (lenHeader === undefined) return json(res, 411, { error: '缺少文件大小' });
  const declared = Number(lenHeader);
  if (!Number.isFinite(declared) || declared < 0) return json(res, 400, { error: '文件大小无效' });
  if (declared > MAX_UPLOAD) {
    return json(res, 413, { error: '单个文件不能超过 ' + UPLOAD_LIMIT_LABEL });
  }

  const id = crypto.randomUUID();
  let received = 0;
  let memBuffer = null;

  if (MEMORY_ONLY) {
    const chunks = [];
    const sink = new Writable({
      write(chunk, _enc, cb) {
        received += chunk.length;
        if (received > MAX_UPLOAD) {
          return cb(httpError(413, '单个文件不能超过 ' + UPLOAD_LIMIT_LABEL));
        }
        chunks.push(chunk);
        cb();
      },
    });
    await pipeline(req, sink);
    if (received !== declared) throw httpError(400, '上传中断，请重试');
    memBuffer = Buffer.concat(chunks);
  } else {
    const tmpPath = path.join(UPLOAD_DIR, id + '.part');
    const finalPath = path.join(UPLOAD_DIR, id);
    const counter = new Transform({
      transform(chunk, _enc, cb) {
        received += chunk.length;
        if (received > MAX_UPLOAD) {
          return cb(httpError(413, '单个文件不能超过 ' + UPLOAD_LIMIT_LABEL));
        }
        cb(null, chunk);
      },
    });

    try {
      await pipeline(req, counter, fs.createWriteStream(tmpPath));
      if (received !== declared) throw httpError(400, '上传中断，请重试');
      await fsp.rename(tmpPath, finalPath);
    } catch (err) {
      fsp.unlink(tmpPath).catch(() => {});
      throw err;
    }
  }

  const preview = PREVIEW_MIMES.has(mime);
  const fileMeta = { name: original, mime, size: received, preview, ts: Date.now() };
  if (MEMORY_ONLY) fileMeta.data = memBuffer;
  db.files[id] = fileMeta;

  const msg = {
    id: crypto.randomUUID(),
    type: preview ? 'image' : 'file',
    name,
    cid,
    fileId: id,
    fileName: original,
    fileSize: received,
    mime,
    preview,
    ts: Date.now(),
    readers: [],
  };
  addMessage(msg);
  json(res, 200, { ok: true, id: msg.id });
}

async function serveFile(res, id) {
  const meta = db.files[id];
  if (!meta) return notFound(res);

  const disposition = meta.preview ? 'inline' : 'attachment';
  const headers = {
    'Content-Type': meta.preview ? meta.mime : 'application/octet-stream',
    'Content-Disposition': disposition + "; filename*=UTF-8''" + encodeRFC5987(meta.name),
    'X-Content-Type-Options': 'nosniff',
    'Cache-Control': MEMORY_ONLY ? 'no-store' : 'private, max-age=86400',
  };

  if (meta.data) {
    headers['Content-Length'] = meta.data.length;
    res.writeHead(200, headers);
    if (res.req.method === 'HEAD') return res.end();
    return res.end(meta.data);
  }

  const filePath = path.join(UPLOAD_DIR, id);
  let stat;
  try {
    stat = await fsp.stat(filePath);
  } catch {
    return notFound(res);
  }

  headers['Content-Length'] = stat.size;
  res.writeHead(200, headers);
  if (res.req.method === 'HEAD') return res.end();
  const stream = fs.createReadStream(filePath);
  stream.on('error', () => res.destroy());
  stream.pipe(res);
}

async function handle(req, res) {
  const url = new URL(req.url, 'http://localhost');
  const pathname = url.pathname;

  if (req.method === 'GET' && (pathname === '/' || pathname === '/index.html')) {
    return serveIndex(res);
  }
  if (req.method === 'GET' && pathname === '/auth') {
    return handleAuth(req, res);
  }
  if (req.method === 'POST' && pathname === '/login') {
    return handleLogin(req, res);
  }
  if (pathname === '/favicon.ico') {
    res.writeHead(204).end();
    return;
  }
  if (!isAuthenticated(req)) {
    return json(res, 401, { error: '需要访问密码' });
  }
  if (req.method === 'GET' && pathname === '/info') {
    return handleInfo(req, res);
  }
  if (req.method === 'GET' && pathname === '/events') {
    return handleEvents(req, res, url);
  }
  if (req.method === 'GET' && pathname === '/check-name') {
    return handleCheckName(req, res, url);
  }
  if (req.method === 'POST' && pathname === '/send') {
    return handleSend(req, res);
  }
  if (req.method === 'POST' && pathname === '/upload') {
    return handleUpload(req, res, url);
  }
  if (req.method === 'POST' && pathname === '/recall') {
    return handleRecall(req, res);
  }
  if (req.method === 'POST' && pathname === '/read') {
    return handleRead(req, res);
  }
  if ((req.method === 'GET' || req.method === 'HEAD') && pathname.startsWith('/file/')) {
    let id;
    try {
      id = decodeURIComponent(pathname.slice('/file/'.length));
    } catch {
      return notFound(res);
    }
    if (!/^[a-f0-9-]{36}$/.test(id)) return notFound(res);
    return serveFile(res, id);
  }
  notFound(res);
}

/* ---------------- 服务器 ---------------- */

const server = http.createServer((req, res) => {
  handle(req, res).catch((err) => {
    const status = err.status || 500;
    if (status >= 500) console.error(err);
    if (!res.headersSent && !res.destroyed) {
      json(res, status, { error: status >= 500 ? '服务器错误' : err.message });
    } else if (!res.destroyed) {
      res.destroy();
    }
  });
});

server.requestTimeout = 0; // 允许长时间上传大文件
server.headersTimeout = 60 * 1000;

const heartbeat = setInterval(() => {
  for (const res of clients) {
    try {
      res.write(': ping\n\n');
    } catch {
      clients.delete(res);
    }
  }
}, 25000);
heartbeat.unref();

function lanAddresses() {
  const list = [];
  for (const addrs of Object.values(os.networkInterfaces())) {
    for (const a of addrs || []) {
      if (a.family !== 'IPv4' || a.internal) continue;
      if (a.address.startsWith('169.254.')) continue;
      list.push(a.address);
    }
  }
  return [...new Set(list)];
}

function openBrowser(url) {
  const { exec } = require('child_process');
  const cmd =
    process.platform === 'win32'
      ? 'start "" "' + url + '"'
      : process.platform === 'darwin'
        ? 'open "' + url + '"'
        : 'xdg-open "' + url + '"';
  exec(cmd, (err) => {
    if (err) console.error('无法自动打开浏览器，请手动访问 ' + url);
  });
}

server.on('error', (err) => {
  if (err.code === 'EADDRINUSE') {
    const extra = MEMORY_ONLY ? ' --no-save' : '';
    console.error(`\n端口 ${PORT} 已被占用。换一个端口再启动，例如：\n  node server.js 8788${extra}\n`);
    process.exit(1);
  }
  throw err;
});

server.listen(PORT, HOST, () => {
  const addrs = lanAddresses();
  const lines = [
    '',
    '  📄 新建标签页 已启动',
    '',
    `  本机访问   http://localhost:${PORT}`,
    ...addrs.map((a) => `  局域网     http://${a}:${PORT}`),
    '',
    '  同一局域网的朋友，用浏览器打开上面的「局域网」地址即可聊天。',
    '  首次运行如弹出防火墙提示，请允许访问（专用网络）。',
    MEMORY_ONLY
      ? '  记录模式   不保存（仅内存，停止服务即清空；旧 data 目录不读取也不删除）'
      : `  数据目录   ${DATA_DIR}`,
    MEMORY_ONLY ? '  文件上限   200MB（临时模式）' : '  文件上限   1GB',
    AUTH_ENABLED
      ? '  访问密码   已启用'
      : '  访问密码   未设置（同网段可直接访问）',
    '',
    '  按 Ctrl+C 停止服务。',
    '',
  ];
  console.log(lines.join('\n'));
  if (process.argv.includes('--open')) openBrowser(`http://localhost:${PORT}`);
});

function shutdown() {
  console.log('\n正在关闭…');
  persistNow();
  for (const res of clients) {
    try {
      res.end();
    } catch {}
  }
  server.close(() => process.exit(0));
  setTimeout(() => process.exit(0), 1500).unref();
}

process.on('SIGINT', shutdown);
process.on('SIGTERM', shutdown);
