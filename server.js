// واصل v16 — سيرفر المراسلة (Node.js + Socket.IO) — إدارة الجروبات، حالات مشفرة، مكالمات أقوى
// التشفير طرف-لطرف يحصل في المتصفح؛ السيرفر يخزّن ويمرّر نصوصًا مشفّرة فقط.
const http = require('http');
const fs = require('fs');
const path = require('path');
const crypto = require('crypto');
const { Server } = require('socket.io');

// ---------- الإشعارات (Web Push) ----------
// مفاتيح VAPID بتتولد أوتوماتيك أول مرة وتتخزن في قاعدة البيانات (مش لازم تعمل حاجة).
// لو حبيت تحط مفاتيحك: VAPID_PUBLIC_KEY و VAPID_PRIVATE_KEY في Railway Variables وهتتستخدم بدل الأوتوماتيك.
let webpush = null;
let VAPID_PUBLIC = '';
function initPush() {
  try {
    webpush = require('web-push');
    let pub = (process.env.VAPID_PUBLIC_KEY || '').trim(), priv = (process.env.VAPID_PRIVATE_KEY || '').trim();
    if (!pub || !priv) {
      if (!db.vapid) { db.vapid = webpush.generateVAPIDKeys(); saveDB(); console.log('اتولدت مفاتيح الإشعارات'); }
      pub = db.vapid.publicKey; priv = db.vapid.privateKey;
    }
    webpush.setVapidDetails(process.env.VAPID_SUBJECT || 'mailto:admin@example.com', pub, priv);
    VAPID_PUBLIC = pub;
    console.log('الإشعارات شغالة');
  } catch (e) { console.error('تعذر تشغيل الإشعارات:', e.message); webpush = null; }
}

const PORT = process.env.PORT || 3000;
const DATA_DIR = path.join(__dirname, 'data');
const DB_FILE = path.join(DATA_DIR, 'db.json');

// ---------- التخزين ----------
// لو DATABASE_URL موجود: بنخزن كل حاجة في Postgres (Neon) فتفضل بعد النوم/إعادة التشغيل.
// لو مش موجود: ملف JSON محلي (للتجربة على الجهاز بس).
const EMPTY = () => ({ users: [], sessions: {}, messages: [], statuses: [], calls: [], push: {}, groups: [] });
let db = EMPTY();
let pool = null;
if (process.env.DATABASE_URL) {
  const { Pool } = require('pg');
  pool = new Pool({ connectionString: process.env.DATABASE_URL, max: 3, idleTimeoutMillis: 10000, connectionTimeoutMillis: 15000,
    ssl: process.env.DATABASE_SSL === 'off' ? false : { rejectUnauthorized: true } });
  pool.on('error', (e) => console.error('pg idle error:', e.message));
}
async function withRetry(fn) {
  let last;
  for (let i = 0; i < 4; i++) {
    try { return await fn(); } catch (e) { last = e; await new Promise(r => setTimeout(r, 500 * (i + 1))); }
  }
  throw last;
}
async function loadDB() {
  if (pool) {
    await withRetry(() => pool.query('CREATE TABLE IF NOT EXISTS wasel_state (id INT PRIMARY KEY, data JSONB NOT NULL, updated_at TIMESTAMPTZ NOT NULL DEFAULT now())'));
    const r = await withRetry(() => pool.query('SELECT data FROM wasel_state WHERE id = 1'));
    if (r.rows.length) { db = Object.assign(EMPTY(), r.rows[0].data); console.log('تم تحميل البيانات من قاعدة البيانات'); }
    else console.log('قاعدة بيانات جديدة');
  } else {
    try { db = Object.assign(EMPTY(), JSON.parse(fs.readFileSync(DB_FILE, 'utf8'))); } catch (e) { db = EMPTY(); }
  }
}
// ---------- المرفقات (صور وملفات) ----------
// الملف بيتشفر في المتصفح قبل الرفع، فالسيرفر بيخزن بايتات مشفرة بس ومش بيقدر يفتحها.
const MAX_FILE = 8 * 1024 * 1024;        // أقصى حجم للملف الواحد: 8 ميجا
const MAX_TOTAL = 500 * 1024 * 1024;     // أقصى حجم لكل المرفقات: 500 ميجا (الخطة المجانية في Neon 1 جيجا)
const FILES_DIR = path.join(DATA_DIR, 'files');

async function initFiles() {
  if (pool) {
    await withRetry(() => pool.query(
      'CREATE TABLE IF NOT EXISTS wasel_files (id TEXT PRIMARY KEY, owner TEXT NOT NULL, recipient TEXT NOT NULL, name TEXT, mime TEXT, size INT NOT NULL, data BYTEA NOT NULL, ts BIGINT NOT NULL)'));
    await withRetry(() => pool.query('CREATE INDEX IF NOT EXISTS wasel_files_ts ON wasel_files (ts)'));
    console.log('جدول المرفقات جاهز');
  } else {
    fs.mkdirSync(FILES_DIR, { recursive: true });
  }
}
async function filesTotal() {
  if (pool) {
    const r = await withRetry(() => pool.query('SELECT COALESCE(SUM(size),0)::bigint AS t FROM wasel_files'));
    return Number(r.rows[0].t);
  }
  let t = 0;
  try { for (const f of fs.readdirSync(FILES_DIR)) { if (f.endsWith('.json')) continue; t += fs.statSync(path.join(FILES_DIR, f)).size; } } catch (e) {}
  return t;
}
async function saveFile(rec, buf) {
  if (pool) {
    await withRetry(() => pool.query(
      'INSERT INTO wasel_files (id, owner, recipient, name, mime, size, data, ts) VALUES ($1,$2,$3,$4,$5,$6,$7,$8)',
      [rec.id, rec.owner, rec.recipient, rec.name, rec.mime, rec.size, buf, rec.ts]));
    return;
  }
  fs.mkdirSync(FILES_DIR, { recursive: true });
  fs.writeFileSync(path.join(FILES_DIR, rec.id), buf);
  fs.writeFileSync(path.join(FILES_DIR, rec.id + '.json'), JSON.stringify(rec));
}
function toBuf(d) {
  if (Buffer.isBuffer(d)) return d;
  if (d instanceof Uint8Array) return Buffer.from(d);
  if (typeof d === 'string') return Buffer.from(d.replace(/^\\x/, ''), 'hex');
  return Buffer.from(d);
}
async function deleteFile(fid) {
  try {
    if (pool) await pool.query('DELETE FROM wasel_files WHERE id = $1', [fid]);
    else { fs.unlinkSync(path.join(FILES_DIR, fid)); fs.unlinkSync(path.join(FILES_DIR, fid + '.json')); }
  } catch (e) {}
}
async function loadFile(fid) {
  if (pool) {
    const r = await withRetry(() => pool.query('SELECT id, owner, recipient, name, mime, size, data FROM wasel_files WHERE id = $1', [fid]));
    if (!r.rows.length) return null;
    const row = r.rows[0];
    row.data = toBuf(row.data);
    return row;
  }
  try {
    const meta = JSON.parse(fs.readFileSync(path.join(FILES_DIR, fid + '.json'), 'utf8'));
    const data = fs.readFileSync(path.join(FILES_DIR, fid));
    return Object.assign(meta, { data });
  } catch (e) { return null; }
}
function readRaw(req, limit) {
  return new Promise((resolve, reject) => {
    const chunks = []; let n = 0, over = false;
    req.on('data', c => {
      n += c.length;
      if (n > limit) { over = true; chunks.length = 0; return; }  // بنكمل نقرا ونرمي، عشان نرد برسالة واضحة
      chunks.push(c);
    });
    req.on('end', () => over ? reject(new Error('big')) : resolve(Buffer.concat(chunks)));
    req.on('error', reject);
  });
}
function hdr(req, name) {
  const v = req.headers[name];
  if (!v) return '';
  try { return decodeURIComponent(String(v)); } catch (e) { return String(v); }
}

let saveTimer = null, saving = false, dirty = false;
async function flush() {
  if (saving) { dirty = true; return; }
  saving = true; dirty = false;
  try {
    if (pool) {
      await withRetry(() => pool.query(
        'INSERT INTO wasel_state (id, data) VALUES (1, $1::jsonb) ON CONFLICT (id) DO UPDATE SET data = EXCLUDED.data, updated_at = now()',
        [JSON.stringify(db)]));
    } else {
      fs.mkdirSync(DATA_DIR, { recursive: true });
      fs.writeFileSync(DB_FILE, JSON.stringify(db));
    }
  } catch (e) { console.error('فشل الحفظ:', e.message); dirty = true; }
  saving = false;
  if (dirty) { dirty = false; saveTimer = setTimeout(flush, 2000); }
}
function saveDB() {
  clearTimeout(saveTimer);
  saveTimer = setTimeout(flush, 300);
}
async function shutdown() {
  clearTimeout(saveTimer);
  try { await flush(); } catch (e) {}
  process.exit(0);
}
process.on('SIGTERM', shutdown);
process.on('SIGINT', shutdown);
const id = () => crypto.randomBytes(12).toString('hex');
const hashPass = (pass, salt) => crypto.scryptSync(pass, salt, 32).toString('hex');

// ---------- خادم HTTP: المصادقة + تقديم الواجهة ----------
function readBody(req) {
  return new Promise((res) => {
    let b = ''; req.on('data', c => { b += c; if (b.length > 2e6) req.destroy(); });
    req.on('end', () => { try { res(JSON.parse(b || '{}')); } catch { res({}); } });
  });
}
const server = http.createServer(async (req, res) => {
  const json = (code, obj) => { res.writeHead(code, { 'Content-Type': 'application/json; charset=utf-8' }); res.end(JSON.stringify(obj)); };
  if (req.method === 'GET' && req.url === '/sw.js') { res.writeHead(200, { 'Content-Type': 'text/javascript; charset=utf-8', 'Cache-Control': 'no-cache' }); return res.end(SW_JS); }
  if (req.method === 'GET' && req.url === '/manifest.json') { res.writeHead(200, { 'Content-Type': 'application/manifest+json; charset=utf-8' }); return res.end(MANIFEST); }
  if (req.method === 'GET' && req.url === '/icon.svg') { res.writeHead(200, { 'Content-Type': 'image/svg+xml' }); return res.end(ICON_SVG); }
  if (req.method === 'GET' && req.url === '/api/vapid') return json(200, { key: webpush ? VAPID_PUBLIC : null });
  if (req.method === 'POST' && (req.url === '/api/register' || req.url === '/api/login')) {
    const { username, password } = await readBody(req);
    if (!username || !password || username.length < 2 || password.length < 4)
      return json(400, { error: 'اسم المستخدم أو كلمة السر قصيرة' });
    const uname = String(username).trim();
    if (req.url === '/api/register') {
      if (db.users.find(u => u.username === uname)) return json(409, { error: 'اسم المستخدم مستخدم قبل كده' });
      const salt = crypto.randomBytes(16).toString('hex');
      const user = { id: id(), username: uname, salt, passHash: hashPass(password, salt), publicKey: null, createdAt: Date.now() };
      db.users.push(user);
      const token = id(); db.sessions[token] = user.id; saveDB();
      return json(200, { token, username: uname });
    }
    const user = db.users.find(u => u.username === uname);
    if (!user || user.passHash !== hashPass(password, user.salt)) return json(401, { error: 'بيانات الدخول غلط' });
    const token = id(); db.sessions[token] = user.id; saveDB();
    return json(200, { token, username: uname });
  }
  // ---------- رفع وتنزيل المرفقات ----------
  if (req.method === 'POST' && req.url === '/api/file') {
    const u = authUser(req.headers['x-token']);
    if (!u) return json(401, { error: 'جلسة غير صالحة' });
    const isStatus = hdr(req, 'x-recipient') === '*';   // فيديو حالة: متاح لكل المستخدمين المسجلين
    const to = isStatus ? { username: '*' } : db.users.find(x => x.username === hdr(req, 'x-recipient'));
    if (!to) return json(400, { error: 'المستلم غير موجود' });
    let buf;
    try { buf = await readRaw(req, MAX_FILE); }
    catch (e) { return json(413, { error: 'الملف أكبر من 8 ميجا' }); }
    if (!buf || !buf.length) return json(400, { error: 'ملف فاضي' });
    try {
      const total = await filesTotal();
      if (total + buf.length > MAX_TOTAL) return json(507, { error: 'مساحة المرفقات اتملت' });
      const rec = { id: id(), owner: u.username, recipient: to.username,
        name: hdr(req, 'x-name').slice(0, 120), mime: hdr(req, 'x-mime').slice(0, 100),
        size: buf.length, ts: Date.now() };
      await saveFile(rec, buf);
      return json(200, { ok: true, id: rec.id, size: rec.size });
    } catch (e) {
      console.error('فشل رفع الملف:', e.message);
      return json(500, { error: 'الرفع فشل، جرب تاني' });
    }
  }
  if (req.method === 'GET' && req.url.startsWith('/api/file/')) {
    const u = authUser(req.headers['x-token']);
    if (!u) return json(401, { error: 'جلسة غير صالحة' });
    const fid = req.url.split('?')[0].slice('/api/file/'.length);
    try {
      const f = await loadFile(fid);
      if (!f || (f.owner !== u.username && f.recipient !== u.username && f.recipient !== '*')) return json(404, { error: 'المرفق مش موجود' });
      res.writeHead(200, { 'Content-Type': 'application/octet-stream', 'Content-Length': f.data.length, 'Cache-Control': 'private, max-age=31536000, immutable' });
      return res.end(f.data);
    } catch (e) {
      console.error('فشل تنزيل الملف:', e.message);
      return json(500, { error: 'الملف مش متاح' });
    }
  }
  // تقديم الملفات الثابتة
  let p = req.url === '/' ? '/index.html' : req.url.split('?')[0];
  const file = path.join(__dirname, 'public', path.normalize(p).replace(/^(\.\.[/\\])+/, ''));
  fs.readFile(file, (err, data) => {
    if (err) { res.writeHead(404); return res.end('غير موجود'); }
    const ext = path.extname(file);
    const types = { '.html': 'text/html; charset=utf-8', '.js': 'text/javascript', '.css': 'text/css', '.png': 'image/png', '.json': 'application/json', '.svg': 'image/svg+xml' };
    const hh = { 'Content-Type': types[ext] || 'application/octet-stream' };
    if (file.endsWith('sw.js')) hh['Cache-Control'] = 'no-cache';
    res.writeHead(200, hh);
    res.end(data);
  });
});

const SW_JS = "self.addEventListener('install', () => self.skipWaiting());\nself.addEventListener('activate', e => e.waitUntil(self.clients.claim()));\nself.addEventListener('push', e => {\n  let d = {}; try { d = e.data.json(); } catch (x) {}\n  e.waitUntil((async () => {\n    const cs = await self.clients.matchAll({ type: 'window', includeUncontrolled: true });\n    if (cs.some(c => c.visibilityState === 'visible')) return; // التطبيق مفتوح قدامك\n    await self.registration.showNotification(d.title || 'واصل', { body: d.body || 'رسالة جديدة', tag: (d.kind === 'call' ? 'wasel-call-' : 'wasel-') + (d.from || ''), renotify: true, requireInteraction: d.kind === 'call', vibrate: d.kind === 'call' ? [300, 150, 300, 150, 300] : [100], lang: 'ar', dir: 'rtl', data: { from: d.from } });\n  })());\n});\nself.addEventListener('notificationclick', e => {\n  e.notification.close();\n  e.waitUntil((async () => {\n    const cs = await self.clients.matchAll({ type: 'window', includeUncontrolled: true });\n    if (cs.length) return cs[0].focus();\n    return self.clients.openWindow('/');\n  })());\n});\n";
const MANIFEST = "{\n  \"name\": \"واصل\",\n  \"short_name\": \"واصل\",\n  \"start_url\": \"/\",\n  \"display\": \"standalone\",\n  \"background_color\": \"#0b141a\",\n  \"theme_color\": \"#0b141a\",\n  \"lang\": \"ar\",\n  \"dir\": \"rtl\",\n  \"icons\": [\n    {\n      \"src\": \"/icon.svg\",\n      \"sizes\": \"any\",\n      \"type\": \"image/svg+xml\",\n      \"purpose\": \"any\"\n    }\n  ]\n}";
const ICON_SVG = "<svg xmlns=\"http://www.w3.org/2000/svg\" viewBox=\"0 0 512 512\"><rect width=\"512\" height=\"512\" rx=\"110\" fill=\"#00a884\"/><text x=\"256\" y=\"350\" font-size=\"300\" text-anchor=\"middle\" fill=\"#fff\" font-family=\"Arial\" font-weight=\"bold\">\u0648</text></svg>";
function sendPush(toName, fromName, kind, muteKey) {
  if (!webpush) return;
  if (kind === 'msg' && muteKey) { const tu = db.users.find(x => x.username === toName); if (tu && tu.prefs && (tu.prefs.mutes || []).indexOf(muteKey) >= 0) return; }
  const subs = (db.push && db.push[toName]) || [];
  if (!subs.length) return;
  // الرسايل مشفرة، فالإشعار مبيحتويش النص: اسم المرسل بس
  const body = kind === 'call' ? 'مكالمة واردة 📞' : kind === 'missed' ? 'مكالمة فائتة' : kind === 'test' ? 'الإشعارات شغالة ✅' : 'رسالة جديدة';
  const payload = JSON.stringify({ title: fromName, body, from: fromName, kind: kind || 'msg' });
  for (const sub of subs.slice()) {
    webpush.sendNotification(sub, payload, { TTL: kind === 'call' ? 30 : 86400, urgency: 'high' }).catch(e => {
      if (e && (e.statusCode === 404 || e.statusCode === 410)) {
        db.push[toName] = (db.push[toName] || []).filter(x => x.endpoint !== sub.endpoint);
        saveDB();
      } else console.error('فشل إرسال إشعار:', e && e.statusCode, e && e.message);
    });
  }
}

const io = new Server(server, { maxHttpBufferSize: 8e6 });
const online = new Map(); // userId -> socket.id

function authUser(token) {
  const uid = db.sessions[token];
  return uid ? db.users.find(u => u.id === uid) : null;
}
// آخر ظهور: حسب خصوصية صاحب الحساب (all = الكل، chats = اللي اتراسلوا معاه، none = مفيش حد)
function canSeeLS(owner, viewer) {
  if (viewer && viewer.id === owner.id) return true;
  const p = owner.lsPrivacy || 'all';
  if (p === 'all') return true;
  if (p === 'none' || !viewer) return false;
  return db.messages.some(m => !m.gid && ((m.from === owner.username && m.to === viewer.username) || (m.from === viewer.username && m.to === owner.username)));
}
function pubUser(u, viewer) {
  return { username: u.username, online: online.has(u.id), hasKey: !!u.publicKey,
    prof: (viewer && u.profKeys && u.profKeys[viewer.username]) || null, lastSeen: canSeeLS(u, viewer) ? (u.lastSeen || null) : null };
}
function usersFor(viewer) { return db.users.map(u => pubUser(u, viewer)); }
function broadcastPresence() {
  for (const [, sk] of io.sockets.sockets) {
    const v = sk.data && sk.data.uid ? db.users.find(x => x.id === sk.data.uid) : null;
    if (v) sk.emit('presence', usersFor(v));
  }
}
const gAdmins = (g) => {
  let a = (g.admins || []).filter(n => g.members.indexOf(n) >= 0);
  if (!a.length && !g.admins && g.members.indexOf(g.by) >= 0) a = [g.by];
  if (!a.length && g.members.length) a = [g.members[0]];
  return a;
};
const pubGroup = (g, viewer) => {
  const k = g.nameKeys && g.nameKeys[viewer];
  return { id: g.id, nameEnc: k ? { ciphertext: k.ciphertext, iv: k.iv, by: k.by || g.by } : null, members: g.members.slice(), admins: gAdmins(g), by: g.by, ts: g.ts };
};
const cleanKeys = (keys, g) => {
  const o = {};
  if (!keys || typeof keys !== 'object') return o;
  for (const n of g.members) { const k = keys[n]; if (k && typeof k.ciphertext === 'string' && typeof k.iv === 'string' && k.iv.length < 40) o[n] = { ciphertext: k.ciphertext, iv: k.iv }; }
  return o;
};
function emitGroup(g, ev) { for (const n of g.members) { const r = roomOf(n); if (r) io.to(r).emit(ev, pubGroup(g, n)); } }
// ردود الفعل مشفرة: كل متفاعل بيشفر لكل عضو لوحده، والسيرفر بيوزع النسخة الخاصة بكل واحد
function viewRx(m, viewer) {
  const o = {}; const rx = m.reactions || {};
  for (const who of Object.keys(rx)) { const k = rx[who] && rx[who][viewer]; if (k && typeof k.ciphertext === 'string') o[who] = k; }
  return o;
}
const okBlob = (k) => k && typeof k.ciphertext === 'string' && typeof k.iv === 'string' && k.ciphertext.length < 70000 && k.iv.length < 40;
function roomOf(name) { const u = db.users.find(x => x.username === name); return u ? 'user:' + u.id : null; }
function emitMembers(g, ev, payload) {
  for (const n of g.members) { const r = roomOf(n); if (r) io.to(r).emit(ev, payload); }
}
// تنظيف الحالات المنتهية (أقدم من 24 ساعة)
setInterval(() => {
  const before = db.statuses.length;
  db.statuses.filter(s => s.fid && Date.now() - s.ts >= 24 * 3600 * 1000).forEach(s => deleteFile(s.fid));
  db.statuses = db.statuses.filter(s => Date.now() - s.ts < 24 * 3600 * 1000);
  if (db.statuses.length !== before) saveDB();
}, 60000);

io.on('connection', (socket) => {
  let me = null;

  socket.on('auth', (token, cb) => {
    const u = authUser(token);
    if (!u) return cb && cb({ error: 'جلسة غير صالحة' });
    me = u; online.set(u.id, socket.id); socket.data.uid = u.id;
    socket.join('user:' + u.id);
    // علّم الرسايل المعلّقة كـ"اتسلمت"
    let changed = false;
    for (const m of db.messages) {
      if (m.to === u.username && !m.delivered) {
        m.delivered = true; changed = true;
        io.to('user:' + (db.users.find(x => x.username === m.from) || {}).id).emit('delivered', { ids: [m.id], by: m.to });
      }
    }
    if (changed) saveDB();
    cb && cb({ ok: true, username: u.username, blocked: (u.blocked || []).slice(),
      profile: { enc: (u.profKeys && u.profKeys[u.username]) || null, sentTo: Object.keys(u.profKeys || {}), lsPrivacy: u.lsPrivacy || 'all' },
      prefs: u.prefs || { pins: [], mutes: [] } });
    for (const c of db.calls) {
      if (c.to === u.username && c.status === 'ringing' && c.sdp && Date.now() - c.ts < 40000)
        socket.emit('call:incoming', { id: c.id, from: c.from, type: c.type, sdp: c.sdp, ice: (c.ice || []).slice() });
    }
    broadcastPresence();
  });

  const needAuth = (cb) => { if (!me) { cb && cb({ error: 'غير مسجل' }); return false; } return true; };

  socket.on('ice:get', (cb) => {
    const servers = [{ urls: 'stun:stun.l.google.com:19302' }, { urls: 'stun:stun1.l.google.com:19302' }];
    const turn = (process.env.TURN_URL || '').split(',').map(x => x.trim()).filter(Boolean);
    if (turn.length && process.env.TURN_USERNAME && process.env.TURN_CREDENTIAL)
      servers.push({ urls: turn, username: process.env.TURN_USERNAME, credential: process.env.TURN_CREDENTIAL });
    cb && cb({ iceServers: servers, turn: turn.length > 0 });
  });
  socket.on('push:sub', (sub, cb) => {
    if (!needAuth(cb)) return;
    if (!sub || typeof sub.endpoint !== 'string' || !sub.keys || sub.endpoint.length > 1000) return cb && cb({ error: 'اشتراك غير صالح' });
    db.push = db.push || {};
    const list = (db.push[me.username] = db.push[me.username] || []).filter(x => x.endpoint !== sub.endpoint);
    list.push({ endpoint: sub.endpoint, keys: { p256dh: String(sub.keys.p256dh), auth: String(sub.keys.auth) } });
    db.push[me.username] = list.slice(-5);
    saveDB(); cb && cb({ ok: true });
  });
  socket.on('push:test', (cb) => {
    if (!needAuth(cb)) return;
    const n = ((db.push && db.push[me.username]) || []).length;
    if (!webpush || !n) return cb && cb({ error: 'مفيش جهاز مشترك في الإشعارات' });
    sendPush(me.username, 'واصل', 'test');
    cb && cb({ ok: true, devices: n });
  });
  socket.on('pass:change', (d, cb) => {
    if (!needAuth(cb)) return;
    if (!d || typeof d.old !== 'string' || typeof d.new !== 'string') return cb && cb({ error: 'بيانات ناقصة' });
    if (me.passHash !== hashPass(d.old, me.salt)) return cb && cb({ error: 'كلمة السر الحالية غلط' });
    if (d.new.length < 4) return cb && cb({ error: 'كلمة السر الجديدة قصيرة' });
    me.salt = crypto.randomBytes(16).toString('hex'); me.passHash = hashPass(d.new, me.salt);
    saveDB(); cb && cb({ ok: true });
  });
  socket.on('push:unsub', (endpoint, cb) => {
    if (!needAuth(cb)) return;
    db.push = db.push || {};
    db.push[me.username] = (db.push[me.username] || []).filter(x => x.endpoint !== endpoint);
    saveDB(); cb && cb({ ok: true });
  });
  socket.on('users', (cb) => { if (needAuth(cb)) cb(usersFor(me)); });

  // رفع المفتاح العام للمستخدم (المفتاح الخاص لا يغادر جهازه أبدًا)
  socket.on('pubkey', (jwk, cb) => {
    if (!needAuth(cb)) return;
    me.publicKey = jwk; saveDB(); cb && cb({ ok: true });
  });
  // نسخة احتياطية مشفرة من المفتاح الخاص (مشفرة في المتصفح بكلمة سر الاسترجاع، السيرفر مبيعرفش الكلمة)
  socket.on('backup:get', (cb) => {
    if (!needAuth(cb)) return;
    cb && cb({ backup: me.keyBackup || null });
  });
  socket.on('backup:set', (b, cb) => {
    if (!needAuth(cb)) return;
    const ok = b && ['salt', 'iv', 'ct'].every(k => typeof b[k] === 'string' && b[k].length < 6000) && Number.isInteger(b.iter) && b.iter >= 100000 && b.iter <= 5000000;
    if (!ok) return cb && cb({ error: 'نسخة غير صالحة' });
    me.keyBackup = { salt: b.salt, iv: b.iv, ct: b.ct, iter: b.iter };
    saveDB(); cb && cb({ ok: true });
  });
  socket.on('get-pubkey', (username, cb) => {
    if (!needAuth(cb)) return;
    const u = db.users.find(x => x.username === username);
    cb && cb(u && u.publicKey ? { publicKey: u.publicKey } : { publicKey: null });
  });

  // الرسايل: ciphertext + iv فقط — السيرفر لا يستطيع قراءتها
  socket.on('msg', (data, cb) => {
    if (!needAuth(cb)) return;
    const to = db.users.find(x => x.username === data.to);
    if (!to || !data.ciphertext || !data.iv) return cb && cb({ error: 'رسالة غير صالحة' });
    if ((to.blocked || []).indexOf(me.username) >= 0) return cb && cb({ error: 'الرسالة مش هتوصل' });
    if ((me.blocked || []).indexOf(to.username) >= 0) return cb && cb({ error: 'انت حاظر الشخص ده — افتح الحظر الأول' });
    const m = { id: id(), from: me.username, to: to.username, ciphertext: data.ciphertext, iv: data.iv,
                ts: Date.now(), delivered: online.has(to.id), read: false };
    db.messages.push(m); saveDB();
    io.to('user:' + to.id).emit('msg', m);
    sendPush(to.username, me.username, 'msg', me.username);
    cb && cb({ ok: true, id: m.id, ts: m.ts, delivered: m.delivered });
  });
  socket.on('history', (peer, cb) => {
    if (!needAuth(cb)) return;
    const list = db.messages.filter(m => !m.gid &&
      ((m.from === me.username && m.to === peer) || (m.from === peer && m.to === me.username)));
    cb(list.map(m => m.reactions ? Object.assign({}, m, { reactions: viewRx(m, me.username) }) : m));
  });
  socket.on('read', (peer, cb) => {
    if (!needAuth(cb)) return;
    const ids = [];
    for (const m of db.messages) if (m.from === peer && m.to === me.username && !m.read && !m.deleted) { m.read = true; m.delivered = true; ids.push(m.id); }
    if (ids.length) {
      saveDB();
      const p = db.users.find(x => x.username === peer);
      if (p) io.to('user:' + p.id).emit('read', { ids, by: me.username });
    }
    cb && cb({ ok: true });
  });
  socket.on('typing', (to) => {
    if (!me) return;
    const t = db.users.find(x => x.username === to);
    if (t) io.to('user:' + t.id).emit('typing', { from: me.username });
  });

  // ---------- الحظر ----------
  socket.on('block', (data, cb) => {
    if (!needAuth(cb)) return;
    const target = db.users.find(x => x.username === (data && data.username));
    if (!target || target.username === me.username) return cb && cb({ error: 'مش موجود' });
    me.blocked = me.blocked || [];
    if (data.on) { if (me.blocked.indexOf(target.username) < 0) me.blocked.push(target.username); }
    else me.blocked = me.blocked.filter(n => n !== target.username);
    saveDB();
    cb && cb({ ok: true, blocked: me.blocked.slice() });
  });

  // ---------- حذف الحساب ----------
  socket.on('account:del', (pass, cb) => {
    if (!needAuth(cb)) return;
    if (typeof pass !== 'string' || me.passHash !== hashPass(pass, me.salt)) return cb && cb({ error: 'كلمة السر غلط' });
    const uname = me.username, uid = me.id;
    db.users = db.users.filter(u => u.id !== uid);
    Object.keys(db.sessions).forEach(t => { if (db.sessions[t] === uid) delete db.sessions[t]; });
    db.messages = db.messages.filter(m => {
      if (m.gid) { if (m.keys) delete m.keys[uname]; return true; }
      return m.from !== uname && m.to !== uname;
    });
    db.statuses.filter(x => x.user === uname).forEach(x => { if (x.fid) deleteFile(x.fid); });
    db.statuses = db.statuses.filter(x => x.user !== uname);
    if (db.push) delete db.push[uname];
    db.groups.forEach(g => { g.members = g.members.filter(n => n !== uname); });
    db.groups = db.groups.filter(g => g.members.length > 1);
    saveDB();
    online.delete(uid);
    cb && cb({ ok: true });
    try { socket.disconnect(true); } catch (e) {}
  });

  // ---------- بروفايل وخصوصية آخر ظهور ----------
  socket.on('profile:set', (d, cb) => {
    if (!needAuth(cb)) return;
    d = d || {};
    if (d.profKeys && typeof d.profKeys === 'object') {
      const pk = {}; let n = 0;
      for (const name of Object.keys(d.profKeys)) {
        if (n++ >= 300) break;
        if (!db.users.some(u => u.username === name) || !okBlob(d.profKeys[name])) continue;
        pk[name] = { ciphertext: d.profKeys[name].ciphertext, iv: d.profKeys[name].iv };
      }
      me.profKeys = pk; delete me.bio; delete me.avatar;
    }
    if (['all', 'chats', 'none'].indexOf(d.lsPrivacy) >= 0) me.lsPrivacy = d.lsPrivacy;
    saveDB(); broadcastPresence();
    cb && cb({ ok: true, profile: { enc: (me.profKeys && me.profKeys[me.username]) || null, sentTo: Object.keys(me.profKeys || {}), lsPrivacy: me.lsPrivacy || 'all' } });
  });
  // ---------- تثبيت وكتم المحادثات (محفوظ على حسابك، يمشي مع كل أجهزتك) ----------
  socket.on('prefs:set', (d, cb) => {
    if (!needAuth(cb)) return;
    const clean = (a) => Array.isArray(a) ? a.filter(x => typeof x === 'string' && x.length < 80).slice(0, 200) : [];
    me.prefs = { pins: clean(d && d.pins), mutes: clean(d && d.mutes) };
    saveDB(); cb && cb({ ok: true });
  });
  // ---------- المشاركين في رسالة ----------
  const msgRooms = (m) => {
    if (m.gid) { const g = db.groups.find(x => x.id === m.gid); return g ? g.members : []; }
    return [m.from, m.to];
  };
  // ---------- تعديل رسالة (النص الجديد بيتشفر في المتصفح زي أي رسالة) ----------
  socket.on('msg:edit', (data, cb) => {
    if (!needAuth(cb)) return;
    const m = db.messages.find(x => x.id === (data && data.id));
    if (!m || m.deleted) return cb && cb({ error: 'الرسالة مش موجودة' });
    if (m.from !== me.username) return cb && cb({ error: 'تقدر تعدل رسايلك بس' });
    if (m.gid) {
      const g0 = db.groups.find(x => x.id === m.gid);
      const keys = g0 ? cleanKeys(data.keys, g0) : null;
      if (!keys || !Object.keys(keys).length) return cb && cb({ error: 'تعديل غير صالح' });
      m.keys = keys;
    } else {
      if (typeof data.ciphertext !== 'string' || typeof data.iv !== 'string') return cb && cb({ error: 'تعديل غير صالح' });
      m.ciphertext = data.ciphertext; m.iv = data.iv;
    }
    m.edited = true; saveDB();
    for (const n of msgRooms(m)) {
      const r = roomOf(n); if (!r) continue;
      if (m.gid) { const k = m.keys[n]; if (!k || !k.ciphertext) continue; io.to(r).emit('msg:edit', { id: m.id, gid: m.gid, from: m.from, ciphertext: k.ciphertext, iv: k.iv }); }
      else io.to(r).emit('msg:edit', { id: m.id, from: m.from, to: m.to, ciphertext: m.ciphertext, iv: m.iv });
    }
    cb && cb({ ok: true });
  });
  // ---------- ردود الفعل (مشفرة طرف-لطرف: السيرفر مش بيشوف الإيموجي) ----------
  socket.on('react', (data, cb) => {
    if (!needAuth(cb)) return;
    const m = db.messages.find(x => x.id === (data && data.id));
    const rooms = m ? msgRooms(m) : [];
    if (!m || m.deleted || rooms.indexOf(me.username) < 0) return cb && cb({ error: 'الرسالة مش موجودة' });
    m.reactions = m.reactions || {};
    const keys = data.keys;
    if (keys && typeof keys === 'object') {
      const clean = {};
      for (const n of rooms) if (okBlob(keys[n])) clean[n] = { ciphertext: keys[n].ciphertext, iv: keys[n].iv };
      if (!Object.keys(clean).length) return cb && cb({ error: 'رد غير صالح' });
      m.reactions[me.username] = clean;
    } else delete m.reactions[me.username];
    saveDB();
    for (const n of rooms) { const r = roomOf(n); if (r) io.to(r).emit('react', { id: m.id, gid: m.gid || null, reactions: viewRx(m, n) }); }
    cb && cb({ ok: true });
  });

  // ---------- حذف رسالة (عند الطرفين) ----------
  socket.on('msg:del', (data, cb) => {
    if (!needAuth(cb)) return;
    const m = db.messages.find(x => x.id === (data && data.id));
    if (!m) return cb && cb({ error: 'الرسالة مش موجودة' });
    if (m.from !== me.username) return cb && cb({ error: 'تقدر تحذف رسايلك بس' });
    m.deleted = true; delete m.ciphertext; delete m.iv; delete m.keys; delete m.sdp;
    saveDB();
    if (m.gid) {
      const g = db.groups.find(x => x.id === m.gid);
      if (g) emitMembers(g, 'msg:del', { id: m.id, gid: m.gid });
    } else {
      for (const n of [m.from, m.to]) { const r = roomOf(n); if (r) io.to(r).emit('msg:del', { id: m.id }); }
    }
    cb && cb({ ok: true });
  });

  // ---------- الجروبات: كل رسالة بتتشفر لكل عضو لوحده ----------
  socket.on('group:create', (data, cb) => {
    if (!needAuth(cb)) return;
    const nk = (data && data.nameKeys) || {};
    const wanted = Array.isArray(data && data.members) ? data.members : [];
    const members = Array.from(new Set([me.username].concat(wanted.filter(n => db.users.some(u => u.username === n)))));
    if (members.length < 2) return cb && cb({ error: 'اختار عضو واحد على الأقل' });
    if (members.length > 30) return cb && cb({ error: 'أقصى عدد 30 عضو' });
    const nameKeys = {};
    for (const n of members) if (okBlob(nk[n])) nameKeys[n] = { ciphertext: nk[n].ciphertext, iv: nk[n].iv, by: me.username };
    if (!nameKeys[me.username]) return cb && cb({ error: 'اكتب اسم للجروب' });
    const now0 = Date.now(), joined = {}; members.forEach(n => { joined[n] = now0; });
    const g = { id: id(), name: '', nameKeys, members, admins: [me.username], joined, by: me.username, ts: now0 };
    db.groups.push(g); saveDB();
    for (const n of g.members) { if (n === me.username) continue; const r = roomOf(n); if (r) io.to(r).emit('group:new', pubGroup(g, n)); }
    cb && cb({ ok: true, group: pubGroup(g, me.username) });
  });
  socket.on('group:list', (cb) => {
    if (!needAuth(cb)) return;
    cb(db.groups.filter(g => g.members.indexOf(me.username) >= 0).map(g => pubGroup(g, me.username)));
  });
  // إخراج عضو من الجروب (خروج أو طرد): بنمسح مفاتيحه من الرسايل القديمة وبيتشال من اللي بيستلموا الجديد
  const dropMember = (g, n) => {
    g.members = g.members.filter(x => x !== n);
    if (g.nameKeys) delete g.nameKeys[n];
    if (g.joined) delete g.joined[n];
    g.admins = gAdmins(g).filter(x => x !== n);
    if (!g.admins.length && g.members.length) g.admins = [g.members[0]];
    for (const m of db.messages) if (m.gid === g.id && m.keys) delete m.keys[n];
    const u = db.users.find(x => x.username === n);
    if (u) io.to('user:' + u.id).emit('group:removed', { id: g.id });
    if (!g.members.length) { db.groups = db.groups.filter(x => x.id !== g.id); db.messages = db.messages.filter(m => m.gid !== g.id); }
  };
  socket.on('group:leave', (gid, cb) => {
    if (!needAuth(cb)) return;
    const g = db.groups.find(x => x.id === gid);
    if (!g || g.members.indexOf(me.username) < 0) return cb && cb({ error: 'الجروب مش موجود' });
    dropMember(g, me.username); saveDB();
    emitGroup(g, 'group:update');
    cb && cb({ ok: true });
  });
  const adminOf = (gid, cb) => {
    const g = db.groups.find(x => x.id === gid);
    if (!g || g.members.indexOf(me.username) < 0) { cb && cb({ error: 'الجروب مش موجود' }); return null; }
    if (gAdmins(g).indexOf(me.username) < 0) { cb && cb({ error: 'الأدمن بس يقدر يعمل كده' }); return null; }
    return g;
  };
  socket.on('group:add', (d, cb) => {
    if (!needAuth(cb)) return;
    const g = adminOf(d && d.gid, cb); if (!g) return;
    const wanted = Array.from(new Set(Array.isArray(d.members) ? d.members : [])).filter(n => typeof n === 'string' && db.users.some(u => u.username === n) && g.members.indexOf(n) < 0);
    if (!wanted.length) return cb && cb({ error: 'اختار عضو جديد' });
    if (g.members.length + wanted.length > 30) return cb && cb({ error: 'أقصى عدد 30 عضو' });
    const nk = d.nameKeys || {};
    for (const n of wanted) if (!okBlob(nk[n])) return cb && cb({ error: 'التشفير مش جاهز لـ ' + n });
    g.nameKeys = g.nameKeys || {}; g.joined = g.joined || {}; g.admins = gAdmins(g);
    const now0 = Date.now();
    for (const n of wanted) { g.members.push(n); g.nameKeys[n] = { ciphertext: nk[n].ciphertext, iv: nk[n].iv, by: me.username }; g.joined[n] = now0; }
    saveDB();
    for (const n of g.members) { const r = roomOf(n); if (r) io.to(r).emit(wanted.indexOf(n) >= 0 ? 'group:new' : 'group:update', pubGroup(g, n)); }
    cb && cb({ ok: true, group: pubGroup(g, me.username) });
  });
  socket.on('group:remove', (d, cb) => {
    if (!needAuth(cb)) return;
    const g = adminOf(d && d.gid, cb); if (!g) return;
    const n = d.username;
    if (n === me.username) return cb && cb({ error: 'للخروج استخدم زر مغادرة الجروب' });
    if (g.members.indexOf(n) < 0) return cb && cb({ error: 'مش عضو في الجروب' });
    dropMember(g, n); saveDB();
    emitGroup(g, 'group:update');
    cb && cb({ ok: true, group: pubGroup(g, me.username) });
  });
  socket.on('group:admin', (d, cb) => {
    if (!needAuth(cb)) return;
    const g = adminOf(d && d.gid, cb); if (!g) return;
    const n = d.username;
    if (g.members.indexOf(n) < 0) return cb && cb({ error: 'مش عضو في الجروب' });
    let a = gAdmins(g);
    if (d.on) { if (a.indexOf(n) < 0) a.push(n); }
    else { a = a.filter(x => x !== n); if (!a.length) return cb && cb({ error: 'لازم يفضل أدمن واحد على الأقل' }); }
    g.admins = a; saveDB();
    emitGroup(g, 'group:update');
    cb && cb({ ok: true, group: pubGroup(g, me.username) });
  });
  socket.on('group:rename', (d, cb) => {
    if (!needAuth(cb)) return;
    const g = adminOf(d && d.gid, cb); if (!g) return;
    const nk = d.nameKeys || {};
    for (const n of g.members) if (!okBlob(nk[n])) return cb && cb({ error: 'التشفير مش جاهز لـ ' + n });
    g.nameKeys = {};
    for (const n of g.members) g.nameKeys[n] = { ciphertext: nk[n].ciphertext, iv: nk[n].iv, by: me.username };
    saveDB();
    emitGroup(g, 'group:update');
    cb && cb({ ok: true, group: pubGroup(g, me.username) });
  });
  socket.on('gmsg', (data, cb) => {
    if (!needAuth(cb)) return;
    const g = db.groups.find(x => x.id === (data && data.gid));
    if (!g || g.members.indexOf(me.username) < 0) return cb && cb({ error: 'الجروب مش موجود' });
    const keys = cleanKeys(data && data.keys, g);
    if (!Object.keys(keys).length) return cb && cb({ error: 'رسالة غير صالحة' });
    const m = { id: id(), gid: g.id, from: me.username, keys, ts: Date.now(), deleted: false };
    db.messages.push(m); saveDB();
    for (const n of g.members) {
      if (n === me.username) continue;
      const k = keys[n]; if (!k || !k.ciphertext || !k.iv) continue;
      const tu = db.users.find(x => x.username === n);
      if (tu && (tu.blocked || []).indexOf(me.username) >= 0) continue;
      const r = roomOf(n); if (!r) continue;
      io.to(r).emit('gmsg', { id: m.id, gid: g.id, from: me.username, ts: m.ts, ciphertext: k.ciphertext, iv: k.iv });
      sendPush(n, me.username, 'msg', 'g:' + g.id);
    }
    cb && cb({ ok: true, id: m.id, ts: m.ts });
  });
  socket.on('ghistory', (gid, cb) => {
    if (!needAuth(cb)) return;
    const g = db.groups.find(x => x.id === gid);
    if (!g || g.members.indexOf(me.username) < 0) return cb && cb([]);
    const jt = (g.joined && g.joined[me.username]) || 0;
    // العضو الجديد مبيشوفش الرسايل القديمة (ما اتشفرتلوش)
    cb(db.messages.filter(m => m.gid === gid && ((m.keys && m.keys[me.username]) || (m.deleted && m.ts >= jt))).map(m => {
      const k = m.keys && m.keys[me.username];
      return { id: m.id, gid: m.gid, from: m.from, ts: m.ts, deleted: !!m.deleted, edited: !!m.edited, reactions: viewRx(m, me.username),
               ciphertext: k ? k.ciphertext : null, iv: k ? k.iv : null };
    }));
  });

  // الحالات: مشفرة طرف-لطرف. المحتوى بيتشفر بمفتاح عشوائي، والمفتاح بيتشفر لكل مستخدم لوحده (زي الرسايل)
  socket.on('status:add', (data, cb) => {
    if (!needAuth(cb)) return;
    data = data || {};
    const body = data.body, keys = data.keys;
    if (!body || typeof body.ciphertext !== 'string' || typeof body.iv !== 'string' || body.ciphertext.length > 3e6 || body.iv.length > 40 || !keys || typeof keys !== 'object')
      return cb && cb({ error: 'حالة غير صالحة. حدّث الصفحة وجرب تاني' });
    const clean = {}; let n = 0;
    for (const name of Object.keys(keys)) {
      if (n >= 300) break;
      if (!db.users.some(u => u.username === name) || !okBlob(keys[name])) continue;
      clean[name] = { ciphertext: keys[name].ciphertext, iv: keys[name].iv }; n++;
    }
    if (!clean[me.username]) return cb && cb({ error: 'التشفير مش جاهز' });
    const fid = (typeof data.fid === 'string' && /^[a-f0-9]{8,40}$/.test(data.fid)) ? data.fid : null;
    const s = { id: id(), user: me.username, enc: { ciphertext: body.ciphertext, iv: body.iv }, keys: clean, fid, ts: Date.now(), views: [] };
    db.statuses.push(s); saveDB();
    cb && cb({ ok: true, id: s.id });
    io.emit('status:new');
  });
  socket.on('status:list', (cb) => {
    if (!needAuth(cb)) return;
    const out = [];
    for (const s of db.statuses) {
      if (Date.now() - s.ts >= 24 * 3600 * 1000) continue;
      const mine = s.user === me.username;
      if (s.enc) {
        const k = s.keys && s.keys[me.username];
        if (!k) continue;
        out.push({ id: s.id, user: s.user, ts: s.ts, mine, enc: s.enc, key: k, by: s.user, views: mine ? s.views : [], seen: s.views.indexOf(me.username) >= 0 });
      } else out.push(Object.assign({}, s, { mine, seen: s.views.indexOf(me.username) >= 0 }));  // حالات قديمة (v15) غير مشفرة، بتختفي خلال 24 ساعة
    }
    cb(out);
  });
  socket.on('status:view', (sid) => {
    if (!me) return;
    const s = db.statuses.find(x => x.id === sid);
    if (s && s.user !== me.username && (!s.enc || (s.keys && s.keys[me.username])) && !s.views.includes(me.username)) { s.views.push(me.username); saveDB(); }
  });
  socket.on('status:delete', (sid, cb) => {
    if (!needAuth(cb)) return;
    const i = db.statuses.findIndex(x => x.id === sid && x.user === me.username);
    if (i >= 0) { if (db.statuses[i].fid) deleteFile(db.statuses[i].fid); db.statuses.splice(i, 1); saveDB(); io.emit('status:new'); }
    cb && cb({ ok: i >= 0 });
  });

  // المكالمات: السيرفر يمرّر الإشارات فقط؛ الصوت والفيديو يمشيان مباشرة بين الطرفين (WebRTC)
  socket.on('call:offer', (data) => {
    if (!me) return;
    const t = db.users.find(x => x.username === data.to);
    if (!t) return;
    const call = { id: id(), from: me.username, to: t.username, type: data.type === 'video' ? 'video' : 'audio', status: 'ringing', ts: Date.now(), duration: 0, sdp: data.sdp, ice: [] };
    db.calls.push(call); saveDB();
    io.to('user:' + t.id).emit('call:incoming', { id: call.id, from: me.username, type: call.type, sdp: data.sdp });
    socket.emit('call:ringing', { id: call.id });
    sendPush(t.username, me.username, 'call');
    // لو محدش رد خلال 45 ثانية: فايتة
    setTimeout(() => {
      if (call.status !== 'ringing') return;
      call.status = 'missed'; delete call.sdp; delete call.ice; saveDB();
      io.to('user:' + me.id).emit('call:end', { id: call.id, reason: 'missed' });
      io.to('user:' + t.id).emit('call:end', { id: call.id, reason: 'missed' });
      sendPush(t.username, me.username, 'missed');
    }, 45000);
  });
  const findCall = (cid) => db.calls.find(c => c.id === cid);
  socket.on('call:answer', (data) => {
    const c = findCall(data.id); if (!me || !c) return;
    if (c.to !== me.username) return;
    c.status = 'active'; c.startedAt = Date.now(); delete c.sdp; delete c.ice; saveDB();
    const o = db.users.find(x => x.username === c.from);
    if (o) io.to('user:' + o.id).emit('call:answer', { id: c.id, sdp: data.sdp });
  });
  socket.on('call:ice', (data) => {
    const c = findCall(data && data.id); if (!me || !c) return;
    if (c.from !== me.username && c.to !== me.username) return;
    // لو المستلم لسه مفتحش التطبيق (إشعار)، بنحتفظ بمرشحات الاتصال ونديها له أول ما يدخل
    if (c.status === 'ringing' && c.from === me.username && data.candidate && (c.ice = c.ice || []).length < 60) c.ice.push(data.candidate);
    const other = db.users.find(x => x.username === (c.from === me.username ? c.to : c.from));
    if (other) io.to('user:' + other.id).emit('call:ice', { id: c.id, candidate: data.candidate });
  });
  socket.on('call:end', (data) => {
    const c = findCall(data && data.id); if (!me || !c) return;
    if (c.from !== me.username && c.to !== me.username) return;
    delete c.sdp; delete c.ice;
    if (c.status === 'active' && c.startedAt) c.duration = Math.round((Date.now() - c.startedAt) / 1000);
    c.status = data.reason === 'rejected' ? 'rejected' : (c.status === 'ringing' ? 'missed' : 'ended');
    saveDB();
    const other = db.users.find(x => x.username === (c.from === me.username ? c.to : c.from));
    if (other) io.to('user:' + other.id).emit('call:end', { id: c.id, reason: data.reason || 'ended' });
  });
  socket.on('call:log', (cb) => {
    if (!needAuth(cb)) return;
    cb(db.calls.filter(c => c.from === me.username || c.to === me.username).slice(-100).reverse());
  });

  socket.on('disconnect', () => {
    if (me && online.get(me.id) === socket.id) {
      online.delete(me.id);
      me.lastSeen = Date.now(); saveDB();
      broadcastPresence();
    }
  });
});

loadDB().then(initFiles).then(initPush).then(() => server.listen(PORT, () => console.log('واصل شغال على http://localhost:' + PORT)))
  .catch(e => { console.error('تعذر الاتصال بقاعدة البيانات:', e.message); process.exit(1); });
