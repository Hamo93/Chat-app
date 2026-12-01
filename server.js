// واصل v6 — سيرفر المراسلة (Node.js + Socket.IO) — مرفقات: صور وملفات
// التشفير طرف-لطرف يحصل في المتصفح؛ السيرفر يخزّن ويمرّر نصوصًا مشفّرة فقط.
const http = require('http');
const fs = require('fs');
const path = require('path');
const crypto = require('crypto');
const { Server } = require('socket.io');

const PORT = process.env.PORT || 3000;
const DATA_DIR = path.join(__dirname, 'data');
const DB_FILE = path.join(DATA_DIR, 'db.json');

// ---------- التخزين ----------
// لو DATABASE_URL موجود: بنخزن كل حاجة في Postgres (Neon) فتفضل بعد النوم/إعادة التشغيل.
// لو مش موجود: ملف JSON محلي (للتجربة على الجهاز بس).
const EMPTY = () => ({ users: [], sessions: {}, messages: [], statuses: [], calls: [] });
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
    const to = db.users.find(x => x.username === hdr(req, 'x-recipient'));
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
      if (!f || (f.owner !== u.username && f.recipient !== u.username)) return json(404, { error: 'المرفق مش موجود' });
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
    const types = { '.html': 'text/html; charset=utf-8', '.js': 'text/javascript', '.css': 'text/css', '.png': 'image/png' };
    res.writeHead(200, { 'Content-Type': types[ext] || 'application/octet-stream' });
    res.end(data);
  });
});

const io = new Server(server, { maxHttpBufferSize: 8e6 });
const online = new Map(); // userId -> socket.id

function authUser(token) {
  const uid = db.sessions[token];
  return uid ? db.users.find(u => u.id === uid) : null;
}
function pubUser(u) {
  return { username: u.username, online: online.has(u.id), hasKey: !!u.publicKey };
}
// تنظيف الحالات المنتهية (أقدم من 24 ساعة)
setInterval(() => {
  const before = db.statuses.length;
  db.statuses = db.statuses.filter(s => Date.now() - s.ts < 24 * 3600 * 1000);
  if (db.statuses.length !== before) saveDB();
}, 60000);

io.on('connection', (socket) => {
  let me = null;

  socket.on('auth', (token, cb) => {
    const u = authUser(token);
    if (!u) return cb && cb({ error: 'جلسة غير صالحة' });
    me = u; online.set(u.id, socket.id);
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
    cb && cb({ ok: true, username: u.username });
    io.emit('presence', db.users.map(pubUser));
  });

  const needAuth = (cb) => { if (!me) { cb && cb({ error: 'غير مسجل' }); return false; } return true; };

  socket.on('users', (cb) => { if (needAuth(cb)) cb(db.users.map(pubUser)); });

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
    const m = { id: id(), from: me.username, to: to.username, ciphertext: data.ciphertext, iv: data.iv,
                ts: Date.now(), delivered: online.has(to.id), read: false };
    db.messages.push(m); saveDB();
    io.to('user:' + to.id).emit('msg', m);
    cb && cb({ ok: true, id: m.id, ts: m.ts, delivered: m.delivered });
  });
  socket.on('history', (peer, cb) => {
    if (!needAuth(cb)) return;
    const list = db.messages.filter(m =>
      (m.from === me.username && m.to === peer) || (m.from === peer && m.to === me.username));
    cb(list);
  });
  socket.on('read', (peer, cb) => {
    if (!needAuth(cb)) return;
    const ids = [];
    for (const m of db.messages) if (m.from === peer && m.to === me.username && !m.read) { m.read = true; m.delivered = true; ids.push(m.id); }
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

  // الحالات (نص أو صورة، تختفي بعد 24 ساعة)
  socket.on('status:add', (data, cb) => {
    if (!needAuth(cb)) return;
    const s = { id: id(), user: me.username, kind: data.kind === 'image' ? 'image' : 'text',
                text: data.text || '', bg: data.bg || '#075e54', image: data.image || null,
                ts: Date.now(), views: [] };
    db.statuses.push(s); saveDB();
    cb && cb({ ok: true, id: s.id });
    io.emit('status:new');
  });
  socket.on('status:list', (cb) => {
    if (!needAuth(cb)) return;
    const fresh = db.statuses.filter(s => Date.now() - s.ts < 24 * 3600 * 1000);
    cb(fresh.map(s => ({ ...s, mine: s.user === me.username })));
  });
  socket.on('status:view', (sid) => {
    if (!me) return;
    const s = db.statuses.find(x => x.id === sid);
    if (s && s.user !== me.username && !s.views.includes(me.username)) { s.views.push(me.username); saveDB(); }
  });
  socket.on('status:delete', (sid, cb) => {
    if (!needAuth(cb)) return;
    const i = db.statuses.findIndex(x => x.id === sid && x.user === me.username);
    if (i >= 0) { db.statuses.splice(i, 1); saveDB(); io.emit('status:new'); }
    cb && cb({ ok: i >= 0 });
  });

  // المكالمات: السيرفر يمرّر الإشارات فقط؛ الصوت والفيديو يمشيان مباشرة بين الطرفين (WebRTC)
  socket.on('call:offer', (data) => {
    if (!me) return;
    const t = db.users.find(x => x.username === data.to);
    if (!t) return;
    const call = { id: id(), from: me.username, to: t.username, type: data.type === 'video' ? 'video' : 'audio', status: 'ringing', ts: Date.now(), duration: 0 };
    db.calls.push(call); saveDB();
    io.to('user:' + t.id).emit('call:incoming', { id: call.id, from: me.username, type: call.type, sdp: data.sdp });
    socket.emit('call:ringing', { id: call.id });
  });
  const findCall = (cid) => db.calls.find(c => c.id === cid);
  socket.on('call:answer', (data) => {
    const c = findCall(data.id); if (!me || !c) return;
    c.status = 'active'; c.startedAt = Date.now(); saveDB();
    const o = db.users.find(x => x.username === c.from);
    if (o) io.to('user:' + o.id).emit('call:answer', { id: c.id, sdp: data.sdp });
  });
  socket.on('call:ice', (data) => {
    const c = findCall(data.id); if (!me || !c) return;
    const other = db.users.find(x => x.username === (c.from === me.username ? c.to : c.from));
    if (other) io.to('user:' + other.id).emit('call:ice', { id: c.id, candidate: data.candidate });
  });
  socket.on('call:end', (data) => {
    const c = findCall(data.id); if (!me || !c) return;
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
      io.emit('presence', db.users.map(pubUser));
    }
  });
});

loadDB().then(initFiles).then(() => server.listen(PORT, () => console.log('واصل شغال على http://localhost:' + PORT)))
  .catch(e => { console.error('تعذر الاتصال بقاعدة البيانات:', e.message); process.exit(1); });
