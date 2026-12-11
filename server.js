// واصل v20 — سيرفر المراسلة (Node.js + Socket.IO) — جروبات، حالات مشفرة، مكالمات، استرجاع حساب، رسايل بتختفي، مكالمات جماعية
// التشفير طرف-لطرف يحصل في المتصفح؛ السيرفر يخزّن ويمرّر نصوصًا مشفّرة فقط.
const http = require('http');
const fs = require('fs');
const path = require('path');
const crypto = require('crypto');
const { Server } = require('socket.io');
// v21: توكن LiveKit (HS256 JWT) — بيتولد على السيرفر بمفتاح الـAPI، والتطبيق بيستخدمه للاتصال بالـSFU
function lkB64u(x) { return Buffer.from(x).toString('base64').replace(/\+/g, '-').replace(/\//g, '_').replace(/=+$/, ''); }
function livekitToken(key, secret, identity, room, name) {
  const now = Math.floor(Date.now() / 1000);
  const head = lkB64u(JSON.stringify({ alg: 'HS256', typ: 'JWT' }));
  const body = lkB64u(JSON.stringify({
    iss: key, sub: identity, name: name || identity, nbf: now - 5, exp: now + 3600,
    video: { room: room, roomJoin: true, canPublish: true, canSubscribe: true, canPublishData: true }
  }));
  const sig = crypto.createHmac('sha256', secret).update(head + '.' + body).digest('base64').replace(/\+/g, '-').replace(/\//g, '_').replace(/=+$/, '');
  return head + '.' + body + '.' + sig;
}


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
const EMPTY = () => ({ users: [], sessions: {}, messages: [], statuses: [], calls: [], push: {}, groups: [], sessMeta: {}, communities: [], callLinks: {} });
let db = EMPTY();
// ---------- v19: رقم المستخدم (8 أرقام، فريد، بيتولّد عند التسجيل وبيتضاف للحسابات القديمة) ----------
function newNum() {
  const used = new Set(db.users.map(u => u.num).filter(Boolean));
  for (let i = 0; i < 1000; i++) { const n = String(crypto.randomInt(10000000, 100000000)); if (!used.has(n)) return n; }
  for (let n = 10000000; n < 100000000; n++) { if (!used.has(String(n))) return String(n); }
  return null;
}
// ---------- v20: الأجهزة المتصلة (الجلسات) ----------
function devName(ua) {
  ua = String(ua || '');
  const os = /iPhone/.test(ua) ? 'iPhone' : /iPad/.test(ua) ? 'iPad' : /Android/.test(ua) ? 'Android' : /Windows/.test(ua) ? 'Windows' : /Mac OS X|Macintosh/.test(ua) ? 'Mac' : /Linux/.test(ua) ? 'Linux' : 'جهاز';
  const br = /Edg\//.test(ua) ? 'Edge' : /OPR\/|Opera/.test(ua) ? 'Opera' : /Firefox\//.test(ua) ? 'Firefox' : /CriOS|Chrome\//.test(ua) ? 'Chrome' : /Safari\//.test(ua) ? 'Safari' : 'متصفح';
  return os + ' · ' + br;
}
const sessId = (t) => crypto.createHash('sha256').update(String(t)).digest('hex').slice(0, 16);
function newSession(user, req) {
  const token = id();
  db.sessions[token] = user.id;
  db.sessMeta = db.sessMeta || {};
  for (const t of Object.keys(db.sessMeta)) if (!db.sessions[t]) delete db.sessMeta[t];
  db.sessMeta[token] = { ua: String((req && req.headers && req.headers['user-agent']) || '').slice(0, 300), at: Date.now(), last: Date.now() };
  return token;
}
function backfillNums() {
  let changed = false;
  const seen = new Set();
  for (const u of db.users) {
    if (u.num && /^[1-9][0-9]{7}$/.test(u.num) && !seen.has(u.num)) { seen.add(u.num); continue; }
    u.num = null;
  }
  for (const u of db.users) { if (!u.num) { u.num = newNum(); seen.add(u.num); changed = true; } }
  return changed;
}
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
  if (backfillNums()) { try { await saveDB(); } catch (e) {} }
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
// MAILER:BEGIN — إرسال إيميل من غير أي مكتبة: SMTP خام (TLS) أو HTTP API، كله من متغيرات البيئة
const Mailer = (() => {
  const net = require('net'), tls = require('tls');
  const from = () => process.env.MAIL_FROM || process.env.SMTP_FROM || process.env.EMAIL_FROM || '';
  // Brevo (Sendinblue) HTTPS API: بيشتغل على خطط Railway المجانية اللي بتقفل SMTP الصادر.
  const brevoKey = () => process.env.BREVO_API_KEY || process.env.SENDINBLUE_API_KEY || '';
  const configured = () => !!(from() && (brevoKey() || (process.env.SMTP_HOST && process.env.SMTP_USER) || process.env.MAIL_HTTP_URL));

  function smtpSend(o) {
    return new Promise((resolve) => {
      let sock = null, buf = '', waiter = null, done = false;
      const finish = (err) => {
        if (done) return; done = true;
        try { sock && sock.write('QUIT\r\n'); } catch (e) {}
        setTimeout(() => { try { sock && sock.destroy(); } catch (e) {} }, 200);
        resolve(err ? { ok: false, error: String(err) } : { ok: true });
      };
      const onData = (d) => { buf += d.toString('utf8'); pump(); };
      function pump() {
        const idx = buf.lastIndexOf('\r\n');
        if (idx < 0) return;
        const complete = buf.slice(0, idx).split('\r\n');
        const last = complete[complete.length - 1] || '';
        if (/^\d{3}-/.test(last)) return;          // رد متعدد السطور لسه مكمل
        const code = last.slice(0, 3);
        buf = buf.slice(idx + 2);
        if (waiter) { const w = waiter; waiter = null; w(code); }
      }
      const read = () => new Promise((res) => { waiter = res; pump(); });
      const write = (x) => sock.write(x + '\r\n');
      const secure = String(process.env.SMTP_SECURE || '') === '1' || Number(o.port) === 465;
      const startTls = !secure && String(process.env.SMTP_STARTTLS || '1') === '1' && Number(o.port) !== 25;
      const onConnect = async () => {
        try {
          let c = await read();
          if (c[0] !== '2') return finish('greet ' + c);
          write('EHLO wasel'); c = await read();
          if (c[0] !== '2') return finish('ehlo ' + c);
          if (startTls) {
            write('STARTTLS'); c = await read();
            if (c !== '220') return finish('starttls ' + c);
            sock.removeListener('data', onData);
            const t = tls.connect({ socket: sock, servername: o.host });
            sock = t; t.on('data', onData); t.on('error', (e) => finish(e.message || 'tls'));
            t.setTimeout(15000, () => finish('timeout'));
            await new Promise((r) => t.once('secureConnect', r));
            write('EHLO wasel'); c = await read();
            if (c[0] !== '2') return finish('ehlo2 ' + c);
          }
          if (o.user) {
            write('AUTH LOGIN'); c = await read(); if (c !== '334') return finish('auth ' + c);
            write(Buffer.from(o.user).toString('base64')); c = await read(); if (c !== '334') return finish('auth-user ' + c);
            write(Buffer.from(o.pass).toString('base64')); c = await read(); if (c !== '235') return finish('auth-pass ' + c);
          }
          write('MAIL FROM:<' + o.from + '>'); c = await read(); if (c[0] !== '2') return finish('mail ' + c);
          write('RCPT TO:<' + o.to + '>'); c = await read(); if (c[0] !== '2') return finish('rcpt ' + c);
          write('DATA'); c = await read(); if (c[0] !== '3') return finish('data ' + c);
          const b64 = Buffer.from(o.text, 'utf8').toString('base64').replace(/(.{76})/g, '$1\r\n');
          const msg = ['From: ' + o.from, 'To: ' + o.to,
            'Subject: =?UTF-8?B?' + Buffer.from(o.subject, 'utf8').toString('base64') + '?=',
            'MIME-Version: 1.0', 'Content-Type: text/plain; charset=UTF-8', 'Content-Transfer-Encoding: base64',
            'Date: ' + new Date().toUTCString(), '', b64].join('\r\n');
          sock.write(msg + '\r\n.\r\n');
          c = await read(); if (c[0] !== '2') return finish('end ' + c);
          return finish(null);
        } catch (e) { finish(e.message || 'err'); }
      };
      sock = secure ? tls.connect({ host: o.host, port: o.port, servername: o.host }, onConnect) : net.connect({ host: o.host, port: o.port }, onConnect);
      sock.setTimeout(15000, () => finish('timeout'));
      sock.on('error', (e) => finish(e.message || 'socket'));
      sock.on('data', onData);
    });
  }

  async function httpSend(o) {
    try {
      const r = await fetch(process.env.MAIL_HTTP_URL, {
        method: 'POST',
        headers: { 'content-type': 'application/json', authorization: 'Bearer ' + (process.env.MAIL_HTTP_KEY || '') },
        body: JSON.stringify({ from: o.from, to: [o.to], subject: o.subject, text: o.text })
      });
      if (!r.ok) return { ok: false, error: 'http ' + r.status };
      return { ok: true };
    } catch (e) { return { ok: false, error: e.message || 'http' }; }
  }

  /** Brevo v3: POST https://api.brevo.com/v3/smtp/email بمفتاح في هيدر api-key (مش Bearer). */
  async function brevoSend(o) {
    try {
      const r = await fetch('https://api.brevo.com/v3/smtp/email', {
        method: 'POST',
        headers: { 'content-type': 'application/json', accept: 'application/json', 'api-key': brevoKey() },
        body: JSON.stringify({
          sender: { email: o.from, name: process.env.MAIL_FROM_NAME || 'Wasel' },
          to: [{ email: o.to }],
          subject: o.subject,
          textContent: o.text
        })
      });
      if (!r.ok) {
        let d = '';
        try { d = (await r.text()).slice(0, 200); } catch (e) {}
        return { ok: false, error: 'brevo ' + r.status + (d ? ' ' + d : '') };
      }
      return { ok: true };
    } catch (e) { return { ok: false, error: e.message || 'brevo' }; }
  }

  async function send(to, subject, text) {
    const f = from();
    if (!f) return { ok: false, error: 'MAIL_FROM مش متظبط' };
    const o = { host: process.env.SMTP_HOST || '', port: Number(process.env.SMTP_PORT || 465), user: process.env.SMTP_USER || '',
      pass: process.env.SMTP_PASS || process.env.SMTP_PASSWORD || '', from: f, to, subject, text };
    if (brevoKey()) return brevoSend(o);          // HTTPS أولًا: SMTP الصادر مقفول على الخطط المجانية في Railway
    if (o.host && o.user) return smtpSend(o);
    if (process.env.MAIL_HTTP_URL) return httpSend(o);
    return { ok: false, error: 'مفيش إعدادات إرسال' };
  }
  return { configured, send };
})();
// MAILER:END

function readBody(req) {
  return new Promise((res) => {
    let b = ''; req.on('data', c => { b += c; if (b.length > 2e6) req.destroy(); });
    req.on('end', () => { try { res(JSON.parse(b || '{}')); } catch { res({}); } });
  });
}
const gifHits = {};
const pinTries = {};   // v22: حد محاولات كود التحقق بخطوتين
const loginFails = {}; // v25: حد محاولات الدخول لكل حساب
const loginIpHits = {}; // v25: حد محاولات الدخول لكل IP

/* ---- معاينة الروابط: السيرفر بيجيب الصفحة، والعاينة بتتشفر جوه الرسالة ---- */
const netMod = require('net');
const dnsP = require('dns').promises;
const prevHits = {};
function privIP(ip) {
  if (netMod.isIPv4(ip)) {
    const p = ip.split('.').map(Number);
    if (p[0] === 10 || p[0] === 127 || p[0] === 0) return true;
    if (p[0] === 169 && p[1] === 254) return true;
    if (p[0] === 172 && p[1] >= 16 && p[1] <= 31) return true;
    if (p[0] === 192 && p[1] === 168) return true;
    if (p[0] >= 224) return true;
    return false;
  }
  const q = String(ip).toLowerCase();
  if (q === '::1' || q === '::') return true;
  if (q.startsWith('fc') || q.startsWith('fd') || q.startsWith('fe80')) return true;
  if (q.startsWith('::ffff:')) return privIP(q.slice(7));
  return false;
}
async function safeUrl(u) {
  let t; try { t = new URL(u); } catch (e) { return null; }
  if (t.protocol !== 'https:' && t.protocol !== 'http:') return null;
  if (t.username || t.password) return null;
  if (process.env.PREVIEW_TEST === '1' && (t.hostname === '127.0.0.1' || t.hostname === 'localhost')) return t;
  if (t.port && t.port !== '80' && t.port !== '443') return null;
  let addrs; try { addrs = await dnsP.lookup(t.hostname, { all: true }); } catch (e) { return null; }
  if (!addrs.length) return null;
  for (const a of addrs) if (privIP(a.address)) return null;
  return t;
}
function metaOf(html) {
  const get = (re) => { const m = html.match(re); return m ? m[1] : ''; };
  const dec = (x) => String(x || '').replace(/&amp;/g, '&').replace(/&lt;/g, '<').replace(/&gt;/g, '>').replace(/&quot;/g, '"').replace(/&#0?39;/g, "'").replace(/&nbsp;/g, ' ').trim();
  const title = dec(get(/<meta[^>]+property=["']og:title["'][^>]+content=["']([^"']*)["']/i) || get(/<meta[^>]+content=["']([^"']*)["'][^>]+property=["']og:title["']/i) || get(/<title[^>]*>([^<]*)<\/title>/i));
  const desc = dec(get(/<meta[^>]+property=["']og:description["'][^>]+content=["']([^"']*)["']/i) || get(/<meta[^>]+name=["']description["'][^>]+content=["']([^"']*)["']/i));
  const site = dec(get(/<meta[^>]+property=["']og:site_name["'][^>]+content=["']([^"']*)["']/i));
  const img = dec(get(/<meta[^>]+property=["']og:image["'][^>]+content=["']([^"']*)["']/i) || get(/<meta[^>]+name=["']twitter:image["'][^>]+content=["']([^"']*)["']/i));
  return { title: title.slice(0, 160), desc: desc.slice(0, 240), site: site.slice(0, 60), img };
}
async function linkPreview(raw) {
  let t = await safeUrl(raw); if (!t) return null;
  for (let hop = 0; hop < 3; hop++) {
    let r;
    try { r = await fetch(t.href, { redirect: 'manual', signal: AbortSignal.timeout(7000), headers: { 'user-agent': 'Mozilla/5.0 (compatible; WaselBot/1.0)', accept: 'text/html,application/xhtml+xml' } }); }
    catch (e) { return null; }
    if (r.status >= 300 && r.status < 400) {
      const loc = r.headers.get('location'); if (!loc) return null;
      try { t = await safeUrl(new URL(loc, t).href); } catch (e) { return null; }
      if (!t) return null; continue;
    }
    if (!r.ok) return null;
    const ct = String(r.headers.get('content-type') || '');
    if (!/text\/html|application\/xhtml/i.test(ct)) return null;
    const buf = Buffer.from(await r.arrayBuffer());
    const m = metaOf(buf.slice(0, 300000).toString('utf8'));
    let image = '';
    if (m.img) {
      let iu = null; try { iu = await safeUrl(new URL(m.img, t).href); } catch (e) { iu = null; }
      if (iu) {
        try {
          const ir = await fetch(iu.href, { redirect: 'follow', signal: AbortSignal.timeout(6000) });
          const ict = String(ir.headers.get('content-type') || '');
          if (ir.ok && /^image\//i.test(ict)) {
            const ib = Buffer.from(await ir.arrayBuffer());
            if (ib.length <= 90000) image = 'data:' + ict.split(';')[0] + ';base64,' + ib.toString('base64');
          }
        } catch (e) {}
      }
    }
    return { url: t.href, site: m.site || t.hostname, title: m.title, desc: m.desc, image };
  }
  return null;
}
const GIF_HOSTS = /^(media[0-9]*\.giphy\.com|i\.giphy\.com|media[0-9]*\.tenor\.com|c\.tenor\.com)$/;
const server = http.createServer(async (req, res) => {
  const json = (code, obj) => { res.writeHead(code, { 'Content-Type': 'application/json; charset=utf-8' }); res.end(JSON.stringify(obj)); };
  if (req.method === 'GET' && req.url === '/sw.js') { res.writeHead(200, { 'Content-Type': 'text/javascript; charset=utf-8', 'Cache-Control': 'no-cache' }); return res.end(SW_JS); }
  if (req.method === 'GET' && req.url === '/manifest.json') { res.writeHead(200, { 'Content-Type': 'application/manifest+json; charset=utf-8' }); return res.end(MANIFEST); }
  { const _ip={'/icon-192.png':'i192','/icon-512.png':'i512','/icon-maskable.png':'imask','/apple-touch-icon.png':'iapple'}[req.url]; if (req.method === 'GET' && _ip) { res.writeHead(200, { 'Content-Type': 'image/png', 'Cache-Control': 'public, max-age=86400' }); return res.end(Buffer.from(PNG_ICONS[_ip], 'base64')); } }
  if (req.method === 'GET' && req.url === '/icon.svg') { res.writeHead(200, { 'Content-Type': 'image/svg+xml' }); return res.end(ICON_SVG); }
  if (req.method === 'GET' && req.url === '/api/vapid') return json(200, { key: webpush ? VAPID_PUBLIC : null });
  if (req.method === 'GET' && req.url === '/.well-known/assetlinks.json') { res.writeHead(200, { 'Content-Type': 'application/json' }); return res.end('[{"relation":["delegate_permission/common.handle_all_urls"],"target":{"namespace":"android_app","package_name":"app.railway.up.wasel","sha256_cert_fingerprints":["61:F6:C9:0A:5C:9B:E8:76:3B:94:B2:9F:EE:75:CA:9F:12:98:99:2C:2D:BF:FF:CE:A4:ED:8E:1B:B7:8B:7B:20"]}}]'); }
  if (req.method === 'POST' && (req.url === '/api/register' || req.url === '/api/login')) {
    const { username, password, recHash, pin, email } = await readBody(req);
    if (!username || !password || username.length < 2)
      return json(400, { error: 'اسم المستخدم أو كلمة السر قصيرة' });
    const uname = String(username).trim();
    if (req.url === '/api/register') {
      if (db.users.find(u => u.username === uname)) return json(409, { error: 'اسم المستخدم مستخدم قبل كده' });
      const salt = crypto.randomBytes(16).toString('hex');
      const user = { id: id(), username: uname, salt, passHash: hashPass(password, salt), publicKey: null, createdAt: Date.now(), num: newNum() };
      // إيميل اختياري وقت التسجيل — بيتحفظ غير متأكد لحد ما الكود يتأكد
      const em0 = String(email || '').trim().toLowerCase();
      if (/^[^\s@]+@[^\s@]+\.[^\s@]{2,}$/.test(em0) && em0.length <= 160) { user.email = em0; user.emailVerified = false; }
      // كود استرجاع الحساب: السيرفر بيخزن بصمته (hash) بس، مش الكود نفسه
      if (typeof recHash === 'string' && /^[0-9a-f]{64}$/.test(recHash)) user.recHash = recHash;
      db.users.push(user);
      const token = newSession(user, req); saveDB();
      return json(200, { token, username: uname, num: user.num, hasRecovery: !!user.recHash, email: user.email || '', emailVerified: !!user.emailVerified, mail: Mailer.configured() });
    }
    const user = db.users.find(u => u.username === uname);
    // v25: حد لمحاولات الدخول، لكل حساب ولكل IP، بقفل مؤقت ورسالة واضحة
    const now0 = Date.now();
    const ip0 = String((req.headers['x-forwarded-for'] || '').split(',')[0]).trim() || String(req.socket.remoteAddress || '?');
    // round 57: no hard lock for everyone. Failed attempts back off per (account, IP) and per IP, so a stranger only slows himself down.
    // The same answer comes back for a name that does not exist. Successful logins are not counted.
    loginIpHits[ip0] = (loginIpHits[ip0] || []).filter(t => now0 - t < 600000);
    if (loginIpHits[ip0].length >= 40) return json(429, { error: 'محاولات دخول غلط كتير من الشبكة دي. جرّب تاني بعد شوية' });
    if (Object.keys(loginFails).length > 5000) {
      for (const k in loginFails) { const e = loginFails[k]; if (!e || !e.until || e.until < now0 - 3600000) delete loginFails[k]; }
    }
    const lkey = uname + '|' + ip0;
    const lf = loginFails[lkey] || (loginFails[lkey] = { n: 0, until: 0 });
    if (lf.until > now0) return json(429, { error: 'محاولات غلط كتير من الجهاز ده. جرّب بعد ' + Math.max(1, Math.ceil((lf.until - now0) / 1000)) + ' ثانية' });
    if (!user || user.passHash !== hashPass(password, user.salt)) {
      loginIpHits[ip0].push(now0);
      lf.n = (lf.n || 0) + 1;
      if (lf.n >= 5) lf.until = now0 + Math.min(900000, 15000 * Math.pow(2, lf.n - 5));
      return json(401, { error: 'بيانات الدخول غلط' });
    }
    delete loginFails[lkey];
    // v22: التحقق بخطوتين — لو مفعّل، الكود مطلوب بعد كلمة السر
    if (user.pinHash) {
      const now = Date.now(); pinTries[uname] = (pinTries[uname] || []).filter(t => now - t < 600000);
      if (pinTries[uname].length >= 10) return json(429, { error: 'محاولات كتير. جرّب بعد شوية' });
      if (typeof pin !== 'string' || !pin) return json(200, { needPin: true });
      pinTries[uname].push(now);
      if (user.pinHash !== hashPass(pin, user.pinSalt)) return json(401, { error: 'كود التحقق غلط', needPin: true });
    }
    const token = newSession(user, req); saveDB();
    return json(200, { token, username: uname, num: user.num, email: user.email || '', emailVerified: !!user.emailVerified, mail: Mailer.configured() });
  }
  // ---------- استرجاع الحساب بكود الاسترجاع ----------
  // بيرجّع الدخول للحساب بس. الرسايل القديمة المشفرة محتاجة نسخة المفتاح الاحتياطية وكلمة سرها.
  if (req.method === 'POST' && req.url === '/api/recover') {
    const { username, code, newPassword } = await readBody(req);
    const uname = String(username || '').trim();
    const user = db.users.find(u => u.username === uname);
    if (!user) return json(404, { error: 'مفيش حساب بالاسم ده' });
    if (!user.recHash) return json(400, { error: 'الحساب ده معندوش كود استرجاع متسجل. مفيش طريقة تانية لاسترجاعه.' });
    if (typeof code !== 'string' || typeof newPassword !== 'string')
      return json(400, { error: 'اكتب كود الاسترجاع وكلمة سر جديدة' });
    const norm = code.toUpperCase().replace(/[^A-Z0-9]/g, '');
    const h = crypto.createHash('sha256').update(norm).digest('hex');
    const a = Buffer.from(h, 'utf8'), b = Buffer.from(user.recHash, 'utf8');
    if (a.length !== b.length || !crypto.timingSafeEqual(a, b))
      return json(401, { error: 'كود الاسترجاع غلط' });
    user.salt = crypto.randomBytes(16).toString('hex');
    user.passHash = hashPass(newPassword, user.salt);
    delete user.pinHash; delete user.pinSalt;   // v22: الاسترجاع بيلغي التحقق بخطوتين عشان الحساب ميتقفلش
    delete user.keyWrap;                        // v24: النسخة الملفوفة بكلمة السر القديمة بقت بايظة — تتمسح
    for (const t of Object.keys(db.sessions)) if (db.sessions[t] === user.id) delete db.sessions[t];
    saveDB();
    return json(200, { ok: true });
  }
  // ---------- تأكيد الإيميل: كود ٦ أرقام بصلاحية ١٠ دقايق ومحدودية محاولات ----------
  if (req.method === 'POST' && req.url === '/api/email/start') {
    const u = authUser(req.headers['x-token']);
    if (!u) return json(401, { error: 'جلسة غير صالحة' });
    const { email } = await readBody(req);
    const em = String(email || '').trim().toLowerCase();
    if (!/^[^\s@]+@[^\s@]+\.[^\s@]{2,}$/.test(em) || em.length > 160) return json(400, { error: 'الإيميل مش صحيح' });
    if (!Mailer.configured()) return json(503, { error: 'إرسال الإيميل مش متظبط على السيرفر', mail: false });
    const now = Date.now();
    u.emailSends = (u.emailSends || []).filter(t => now - t < 3600000);
    if (u.emailSends.length >= 5) return json(429, { error: 'طلبت كود كتير. جرّب بعد ساعة' });
    if (u.emailLast && now - u.emailLast < 60000) return json(429, { error: 'استنى دقيقة قبل ما تطلب كود تاني' });
    const code = String(crypto.randomInt(100000, 1000000));
    u.email = em; u.emailVerified = false;
    u.emailCodeHash = crypto.createHash('sha256').update(code).digest('hex');
    u.emailCodeExp = now + 600000; u.emailTries = [];
    u.emailSends.push(now); u.emailLast = now; saveDB();
    const r = await Mailer.send(em, 'كود تأكيد إيميلك في واصل', 'كود التأكيد بتاعك في واصل: ' + code + '\n\nالكود صالح ١٠ دقايق. لو مش انت اللي طلبته، اتجاهل الرسالة دي.');
    if (!r.ok) return json(502, { error: 'الإيميل مبعوتش. جرّب تاني', detail: String(r.error || '').slice(0, 80) });
    return json(200, { ok: true, sent: true, email: em, expires: 600 });
  }
  if (req.method === 'POST' && req.url === '/api/email/verify') {
    const u = authUser(req.headers['x-token']);
    if (!u) return json(401, { error: 'جلسة غير صالحة' });
    const { code } = await readBody(req);
    if (!u.email || !u.emailCodeHash) return json(400, { error: 'مفيش كود مطلوب. اطلب كود الأول' });
    const now = Date.now();
    u.emailTries = (u.emailTries || []).filter(t => now - t < 900000);
    if (u.emailTries.length >= 10) return json(429, { error: 'محاولات كتير. اطلب كود جديد' });
    u.emailTries.push(now);
    if (now > (u.emailCodeExp || 0)) { saveDB(); return json(400, { error: 'الكود انتهت صلاحيته، اطلب كود جديد' }); }
    const h = crypto.createHash('sha256').update(String(code || '').replace(/\D/g, '')).digest('hex');
    const a = Buffer.from(h, 'utf8'), b = Buffer.from(u.emailCodeHash, 'utf8');
    if (a.length !== b.length || !crypto.timingSafeEqual(a, b)) { saveDB(); return json(401, { error: 'الكود غلط' }); }
    u.emailVerified = true; delete u.emailCodeHash; delete u.emailCodeExp; delete u.emailTries; saveDB();
    return json(200, { ok: true, email: u.email, verified: true });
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
  if (req.method === 'GET' && req.url.startsWith('/api/gif?')) {
    const u = authUser(req.headers['x-token']);
    if (!u) return json(401, { error: 'جلسة غير صالحة' });
    const gkey = process.env.GIPHY_API_KEY;
    if (!gkey) return json(200, { enabled: false, results: [] });
    const q = (new URL(req.url, 'http://x').searchParams.get('q') || '').slice(0, 60).trim();
    const gb = process.env.GIPHY_API_BASE || 'https://api.giphy.com';
    const gu = q ? gb + '/v1/gifs/search?api_key=' + encodeURIComponent(gkey) + '&q=' + encodeURIComponent(q) + '&limit=24&rating=pg-13' : gb + '/v1/gifs/trending?api_key=' + encodeURIComponent(gkey) + '&limit=24&rating=pg-13';
    try {
      const gr = await fetch(gu); const gj = await gr.json();
      const results = (gj.data || []).map(d => { const im = d.images || {}; const f = im.fixed_width || {}; const sm = im.fixed_width_small || f; return { id: d.id, prev: sm.url, url: f.url, w: +f.width || 200, h: +f.height || 200 }; }).filter(x => x.url && x.prev);
      return json(200, { enabled: true, results });
    } catch (e) { return json(200, { enabled: true, results: [] }); }
  }
  if (req.method === 'GET' && req.url.startsWith('/api/stickers/packs')) {
    const u = authUser(req.headers['x-token']);
    if (!u) return json(401, { error: 'جلسة غير صالحة' });
    return json(200, { ver: STICKER_VER, packs: STICKER_PACKS, imgPacks: STICKER_IMG });
  }
  // تنزيل باك مصوّر كـzip، بطول معروف عشان التطبيق يوري نسبة التحميل
  if (req.method === 'GET' && req.url.startsWith('/api/stickers/pack/')) {
    const u = authUser(req.headers['x-token']);
    if (!u) return json(401, { error: 'جلسة غير صالحة' });
    const id = req.url.split('?')[0].slice('/api/stickers/pack/'.length).replace(/[^a-z0-9-]/gi, '');
    const meta = STICKER_IMG.find(x => x.id === id);
    const zf = path.join(STICKER_DIR, id + '.zip');
    if (!meta || !fs.existsSync(zf)) return json(404, { error: 'الباك مش موجود' });
    const st = fs.statSync(zf);
    res.writeHead(200, { 'Content-Type': 'application/zip', 'Content-Length': st.size, 'Cache-Control': 'public, max-age=604800', 'X-Pack-Count': String(meta.count || 0) });
    return fs.createReadStream(zf).pipe(res);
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
  // ---------- v20: GIF (بحث عن طريق Giphy أو Tenor لو فيه مفتاح، والتحميل عن طريق السيرفر) ----------
  if (req.method === 'POST' && req.url === '/api/preview') {
    const pu = authUser(req.headers['x-token']);
    if (!pu) return json(401, { error: 'جلسة غير صالحة' });
    const now0 = Date.now(); prevHits[pu.id] = (prevHits[pu.id] || []).filter(t => now0 - t < 60000);
    if (prevHits[pu.id].length >= 30) return json(429, { error: 'طلبات كتير. استنى شوية' });
    prevHits[pu.id].push(now0);
    const pb = await readBody(req).catch(() => ({}));
    const u0 = pb && pb.url;
    if (typeof u0 !== 'string' || u0.length > 800) return json(400, { error: 'رابط غلط' });
    const out = await linkPreview(u0);
    if (!out) return json(200, { ok: false });
    return json(200, Object.assign({ ok: true }, out));
  }
  if (req.method === 'GET' && req.url.startsWith('/api/gif/')) {
    const gu = authUser(req.headers['x-token']);
    if (!gu) return json(401, { error: 'جلسة غير صالحة' });
    const U = new URL(req.url, 'http://x');
    const now = Date.now(); gifHits[gu.id] = (gifHits[gu.id] || []).filter(t => now - t < 60000);
    if (gifHits[gu.id].length >= 60) return json(429, { error: 'طلبات كتير. استنى شوية' });
    gifHits[gu.id].push(now);
    if (U.pathname === '/api/gif/search') {
      const q = (U.searchParams.get('q') || '').slice(0, 60).trim();
      const gk = process.env.GIPHY_API_KEY, tk = process.env.TENOR_API_KEY;
      if (!gk && !tk) return json(200, { configured: false, items: [] });
      try {
        let items = [];
        if (gk) {
          const base = process.env.GIPHY_API_BASE || 'https://api.giphy.com';
          const r = await fetch(base + '/v1/gifs/' + (q ? 'search' : 'trending') + '?api_key=' + encodeURIComponent(gk) + '&limit=24&rating=pg-13&q=' + encodeURIComponent(q), { signal: AbortSignal.timeout(8000) });
          const j = await r.json();
          items = (j.data || []).map(x => ({ id: x.id, p: x.images && x.images.fixed_height_small && x.images.fixed_height_small.url, u: x.images && (x.images.downsized && x.images.downsized.url || x.images.fixed_height && x.images.fixed_height.url) })).filter(x => x.p && x.u);
        } else {
          const r = await fetch('https://tenor.googleapis.com/v2/' + (q ? 'search' : 'featured') + '?key=' + encodeURIComponent(tk) + '&client_key=wasel&limit=24&contentfilter=medium&media_filter=tinygif,gif&q=' + encodeURIComponent(q), { signal: AbortSignal.timeout(8000) });
          const j = await r.json();
          items = (j.results || []).map(x => ({ id: x.id, p: x.media_formats && x.media_formats.tinygif && x.media_formats.tinygif.url, u: x.media_formats && x.media_formats.gif && x.media_formats.gif.url })).filter(x => x.p && x.u);
        }
        return json(200, { configured: true, items });
      } catch (e) { return json(502, { error: 'خدمة الـ GIF مش متاحة دلوقتي' }); }
    }
    if (U.pathname === '/api/gif/fetch') {
      let t; try { t = new URL(U.searchParams.get('u') || ''); } catch (e) { return json(400, { error: 'رابط غلط' }); }
      const testOk = process.env.GIF_TEST === '1' && (t.hostname === '127.0.0.1' || t.hostname === 'localhost');
      if (!testOk && (t.protocol !== 'https:' || !GIF_HOSTS.test(t.hostname))) return json(400, { error: 'المصدر ده مش مسموح' });
      try {
        const r = await fetch(t.href, { signal: AbortSignal.timeout(10000), redirect: 'error' });
        const ct = String(r.headers.get('content-type') || '');
        if (!r.ok || ct.indexOf('image/gif') !== 0) return json(502, { error: 'الملف مش GIF' });
        const buf = Buffer.from(await r.arrayBuffer());
        if (buf.length > MAX_FILE) return json(413, { error: 'الـ GIF كبير' });
        res.writeHead(200, { 'Content-Type': 'image/gif', 'Content-Length': buf.length, 'Cache-Control': 'private, max-age=86400' });
        return res.end(buf);
      } catch (e) { return json(502, { error: 'التحميل فشل' }); }
    }
    return json(404, { error: 'مش موجود' });
  }
  // تقديم الملفات الثابتة
  let p = req.url === '/' ? '/index.html' : req.url.split('?')[0];
  const file = path.join(__dirname, 'public', path.normalize(p).replace(/^(\.\.[/\\])+/, ''));
  fs.readFile(file, (err, data) => {
    if (err) { res.writeHead(404); return res.end('غير موجود'); }
    const ext = path.extname(file);
    const types = { '.html': 'text/html; charset=utf-8', '.js': 'text/javascript', '.css': 'text/css', '.png': 'image/png', '.json': 'application/json', '.svg': 'image/svg+xml', '.webp': 'image/webp', '.zip': 'application/zip' };
    const hh = { 'Content-Type': types[ext] || 'application/octet-stream' };
    if (file.endsWith('sw.js')) hh['Cache-Control'] = 'no-cache';
    if (p.startsWith('/stickers/')) hh['Cache-Control'] = 'public, max-age=604800';
    res.writeHead(200, hh);
    res.end(data);
  });
});

const SW_JS = "self.addEventListener('install', () => self.skipWaiting());\nself.addEventListener('activate', e => e.waitUntil(self.clients.claim()));\nself.addEventListener('push', e => {\n  let d = {}; try { d = e.data.json(); } catch (x) {}\n  e.waitUntil((async () => {\n    const cs = await self.clients.matchAll({ type: 'window', includeUncontrolled: true });\n    if (cs.some(c => c.visibilityState === 'visible')) return; // التطبيق مفتوح قدامك\n    await self.registration.showNotification(d.title || 'واصل', { body: d.body || 'رسالة جديدة', tag: (d.kind === 'call' ? 'wasel-call-' : 'wasel-') + (d.from || ''), renotify: true, requireInteraction: d.kind === 'call', vibrate: d.kind === 'call' ? [300, 150, 300, 150, 300] : [100], lang: 'ar', dir: 'rtl', data: { from: d.from } });\n  })());\n});\nself.addEventListener('notificationclick', e => {\n  e.notification.close();\n  e.waitUntil((async () => {\n    const cs = await self.clients.matchAll({ type: 'window', includeUncontrolled: true });\n    if (cs.length) return cs[0].focus();\n    return self.clients.openWindow('/');\n  })());\n});\n";
const MANIFEST = JSON.stringify({ name:'واصل', short_name:'واصل', start_url:'/', scope:'/', display:'standalone', background_color:'#0b141a', theme_color:'#6d28d9', lang:'ar', dir:'rtl', icons:[ {src:'/icon-192.png',sizes:'192x192',type:'image/png',purpose:'any'}, {src:'/icon-512.png',sizes:'512x512',type:'image/png',purpose:'any'}, {src:'/icon-maskable.png',sizes:'512x512',type:'image/png',purpose:'maskable'}, {src:'/icon.svg',sizes:'any',type:'image/svg+xml',purpose:'any'} ] });
const PNG_ICONS = {
  i192: ''+
    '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',
  i512: ''+
    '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',
  imask: ''+
    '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',
  iapple: ''+
    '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',
};
function isMutedSrv(u, key) {
  const a = (u && u.prefs && u.prefs.mutes) || [], now = Date.now();
  for (const e of a) { if (e === key) return true; if (e && e.k === key && (!e.until || e.until > now)) return true; }
  return false;
}
const ICON_SVG = "<svg xmlns=\"http://www.w3.org/2000/svg\" viewBox=\"0 0 512 512\"><defs><linearGradient id=\"g\" x1=\"0\" y1=\"0\" x2=\"1\" y2=\"1\"><stop offset=\"0\" stop-color=\"#7c3aed\"/><stop offset=\"1\" stop-color=\"#e232a0\"/></linearGradient></defs><rect width=\"512\" height=\"512\" rx=\"112\" fill=\"url(#g)\"/><polygon points=\"78,236 442,76 318,436 250,306\" fill=\"#fff\"/><polygon points=\"250,306 442,76 290,330 318,436\" fill=\"#ecdeff\"/><polygon points=\"250,306 318,436 290,330\" fill=\"#c4a4fa\"/></svg>";
// ---- FCM (Android native app). Active only when env FCM_SERVICE_ACCOUNT holds the service-account JSON ----
let fcmSA = null; try { if (process.env.FCM_SERVICE_ACCOUNT) fcmSA = JSON.parse(process.env.FCM_SERVICE_ACCOUNT); } catch (e) { console.error('FCM_SERVICE_ACCOUNT غير صالح'); }
let fcmTok = null, fcmTokExp = 0;
const b64u = b => Buffer.from(b).toString('base64').replace(/=/g, '').replace(/\+/g, '-').replace(/\//g, '_');
async function fcmAccessToken() {
  if (fcmTok && Date.now() < fcmTokExp - 60000) return fcmTok;
  const now = Math.floor(Date.now() / 1000), tokUrl = process.env.FCM_TOKEN_URL || fcmSA.token_uri || 'https://oauth2.googleapis.com/token';
  const head = b64u(JSON.stringify({ alg: 'RS256', typ: 'JWT' }));
  const claim = b64u(JSON.stringify({ iss: fcmSA.client_email, scope: 'https://www.googleapis.com/auth/firebase.messaging', aud: tokUrl, iat: now, exp: now + 3600 }));
  const sig = crypto.createSign('RSA-SHA256').update(head + '.' + claim).sign(fcmSA.private_key);
  const r = await fetch(tokUrl, { method: 'POST', headers: { 'content-type': 'application/x-www-form-urlencoded' }, body: 'grant_type=' + encodeURIComponent('urn:ietf:params:oauth:grant-type:jwt-bearer') + '&assertion=' + head + '.' + claim + '.' + b64u(sig) });
  const j = await r.json(); if (!j.access_token) throw new Error('fcm token ' + r.status);
  fcmTok = j.access_token; fcmTokExp = Date.now() + (j.expires_in || 3600) * 1000; return fcmTok;
}
async function sendFcm(toName, fromName, kind, key, id) {
  if (!fcmSA) return;
  const toks = (db.fcm && db.fcm[toName]) || []; if (!toks.length) return;
  let at; try { at = await fcmAccessToken(); } catch (e) { return console.error('FCM auth:', e.message); }
  const base = process.env.FCM_API_URL || ('https://fcm.googleapis.com/v1/projects/' + fcmSA.project_id + '/messages:send');
  for (const t of toks.slice()) {
    try {
      const r = await fetch(base, { method: 'POST', headers: { authorization: 'Bearer ' + at, 'content-type': 'application/json' },
        body: JSON.stringify({ message: { token: t, data: { kind: String(kind || 'msg'), from: String(fromName || ''), key: String(key || fromName || ''), id: String(id || '') }, android: { priority: 'HIGH', ttl: kind === 'call' ? '30s' : '86400s' } } }) });
      // بنمسح التوكن بس لما جوجل تقول إنه اتشال (UNREGISTERED). خطأ 400 ممكن يكون في شكل الرسالة نفسها
      // وساعتها مسح التوكن بيضيّع جهاز شغال.
      if (r.status === 404) { db.fcm[toName] = (db.fcm[toName] || []).filter(x => x !== t); saveDB(); }
      else if (!r.ok) { const j = await r.json().catch(() => null); const code = j && j.error && (j.error.details || []).map(d => d && d.errorCode).find(Boolean);
        if (code === 'UNREGISTERED') { db.fcm[toName] = (db.fcm[toName] || []).filter(x => x !== t); saveDB(); }
        else console.error('FCM send:', r.status, code || ''); }
    } catch (e) { console.error('FCM send:', e.message); }
  }
}
function sendPush(toName, fromName, kind, muteKey, key, id) {
  { const tu0 = db.users.find(x => x.username === toName); const nf = tu0 && tu0.prefs && tu0.prefs.notif;
    if (nf && kind !== 'test') {
          if (nf.all === false) return;
      if ((kind === 'call' || kind === 'missed') && nf.calls === false) return;
      if (kind === 'msg' && String(muteKey || '').indexOf('g:') === 0 && nf.groups === false) return;
    } }
  if (kind === 'msg' && muteKey) { const tu = db.users.find(x => x.username === toName); if (isMutedSrv(tu, muteKey)) return; }
  // لو صاحب الحساب متصل دلوقتي، الحدث نفسه وصل جهازه، فمفيش داعي لبوش يكرر نفس الإشعار
  const onlineTo = db.users.find(x => x.username === toName);
  if (kind !== 'test' && onlineTo && online.has(onlineTo.id)) return;
  sendFcm(toName, fromName, kind, key, id).catch(() => {});
  if (!webpush) return;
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
  return db.messages.some(m => !m.gid && !m.undel && ((m.from === owner.username && m.to === viewer.username) || (m.from === viewer.username && m.to === owner.username)));
}
function sharedChat(a, b) {
  return db.messages.some(m => !m.gid && !m.undel && ((m.from === a.username && m.to === b.username) || (m.from === b.username && m.to === a.username)));
}
// v22: «متصل الآن» — حسب خصوصية صاحب الحساب (all = الكل، chats = اللي اتراسلوا معاه، none = مفيش حد)
function canSeeOnline(owner, viewer) {
  if (viewer && viewer.id === owner.id) return true;
  const p = (owner.priv && owner.priv.online) || 'all';
  if (p === 'all') return true;
  if (p === 'none' || !viewer) return false;
  return sharedChat(owner, viewer);
}
function canSeeProf(owner, viewer) {
  if (viewer && viewer.id === owner.id) return true;
  const p = (owner.priv && owner.priv.profile) || 'all';
  if (p === 'all') return true;
  if (p === 'none') return false;
  return !!viewer && sharedChat(owner, viewer);
}
function groupAddBlock(adder, name) {
  const t = db.users.find(x => x.username === name); if (!t || t.id === adder.id) return null;
  const p = (t.priv && t.priv.groupAdd) || 'all';
  if (p === 'none') return name;
  if (p === 'chats' && !sharedChat(adder, t)) return name;
  return null;
}
function pubUser(u, viewer) {
  return { username: u.username, online: canSeeOnline(u, viewer) && online.has(u.id), hasKey: !!u.publicKey,
    prof: (viewer && u.profKeys && canSeeProf(u, viewer) && u.profKeys[viewer.username]) || null, lastSeen: canSeeLS(u, viewer) ? (u.lastSeen || null) : null };
}
// v20: كل مستخدم يشوف بس اللي يعرفهم: اللي بينه وبينهم رسايل، أو معاه في مجموعة.
// مفيش قائمة بكل الحسابات لأي حد — البحث بالاسم عبر users:search وبالرقم عبر user:byNum.
function knownSet(viewer) {
  const s = new Set();
  for (const m of db.messages) {
    if (m.gid) continue;
    if (m.from === viewer.username) s.add(m.to);
    else if (m.to === viewer.username && !m.undel) s.add(m.from);
  }
  for (const g of db.groups) if (g.members.indexOf(viewer.username) >= 0) g.members.forEach(n => s.add(n));
  s.delete(viewer.username);
  return s;
}
function usersFor(viewer) { const ks = knownSet(viewer); return db.users.filter(u => ks.has(u.username)).map(u => pubUser(u, viewer)); }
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
  const dk = g.descKeys && g.descKeys[viewer];
  return { id: g.id, nameEnc: k ? { ciphertext: k.ciphertext, iv: k.iv, by: k.by || g.by } : null,
    descEnc: dk ? { ciphertext: dk.ciphertext, iv: dk.iv, by: dk.by || g.by } : null,
    members: g.members.slice(), admins: gAdmins(g), by: g.by, ts: g.ts,
    avatar: g.avatar || null, onlyAdmins: !!g.onlyAdmins, invite: g.invite || null, approve: !!g.approve, ro: (g.ro || []).slice(),
    noKey: g.members.filter(n => !(g.nameKeys && g.nameKeys[n])) };
};
const cleanKeys = (keys, g) => {
  const o = {};
  if (!keys || typeof keys !== 'object') return o;
  for (const n of g.members) {
    const k = keys[n]; if (!k || typeof k.ciphertext !== 'string' || typeof k.iv !== 'string' || k.iv.length >= 40) continue;
    const e = { ciphertext: k.ciphertext, iv: k.iv };
    if (k.dev && typeof k.dev === 'object') {           // v23: ظرف لكل جهاز من أجهزة العضو
      const dv = {}; let c = 0;
      for (const did of Object.keys(k.dev)) {
        if (c >= 20) break;
        const x = k.dev[did];
        if (!x || typeof x.ciphertext !== 'string' || typeof x.iv !== 'string') continue;
        dv[String(did).slice(0, 40)] = { ciphertext: x.ciphertext, iv: x.iv }; c++;
      }
      if (c) e.dev = dv;
    }
    o[n] = e;
  }
  return o;
};
// v23: كل مستلم بياخد ظروف أجهزته هو بس، مش قائمة أجهزة الطرف التاني
function pickDevKeys(m, u) {
  if (!m || !m.devKeys) return m;
  const out = {};
  for (const k of Object.keys((u && u.devices) || {})) if (m.devKeys[k]) out[k] = m.devKeys[k];
  const c = Object.assign({}, m);
  if (Object.keys(out).length) c.devKeys = out; else delete c.devKeys;
  return c;
}
function emitGroup(g, ev) { for (const n of g.members) { const r = roomOf(n); if (r) io.to(r).emit(ev, pubGroup(g, n)); } }
// ردود الفعل مشفرة: كل متفاعل بيشفر لكل عضو لوحده، والسيرفر بيوزع النسخة الخاصة بكل واحد
function viewRx(m, viewer) {
  const o = {}; const rx = m.reactions || {};
  for (const who of Object.keys(rx)) { const k = rx[who] && rx[who][viewer]; if (k && typeof k.ciphertext === 'string') o[who] = k; }
  return o;
}
// round 56: الحظر بيأثر في الاتجاهين (مكالمات، حالات، تايبنج، رسايل جروبات)
function blockedEither(u1, u2) {
  if (!u1 || !u2) return false;
  return !!(((u1.blocked || []).indexOf(u2.username) >= 0) || ((u2.blocked || []).indexOf(u1.username) >= 0));
}
// إيصالات القراءة المخفية: صاحبها بس يشوفها، الباقي مايشوفهاش
function hideRcpt(m, viewer) {
  if (!m.readBy) return null;
  if (!m.readHid) return m.readBy;
  const o = {};
  for (const k of Object.keys(m.readBy)) { if (k === viewer || !m.readHid[k]) o[k] = m.readBy[k]; }
  return o;
}
const okBlob = (k) => k && typeof k.ciphertext === 'string' && typeof k.iv === 'string' && k.ciphertext.length < 70000 && k.iv.length < 40;
db.seq = db.seq || 0;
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

// ---------- الرسايل اللي بتختفي ----------
const TTL_OK = [10, 60, 3600, 86400, 604800];   // دقيقة (للتجربة)، ساعة، يوم، أسبوع
function sweepExpired() {
  const now = Date.now(); let changed = false;
  for (const m of db.messages) {
    if (!m.exp || m.exp > now || m.deleted) continue;
    m.deleted = true; delete m.ciphertext; delete m.iv; delete m.keys; delete m.sdp; changed = true;
    if (m.gid) { const g = db.groups.find(x => x.id === m.gid); if (g) emitMembers(g, 'msg:del', { id: m.id, gid: m.gid }); }
    else for (const n of [m.from, m.to]) { const r = roomOf(n); if (r && !(m.undel && n === m.to)) io.to(r).emit('msg:del', { id: m.id }); }
  }
  if (changed) saveDB();
}
setInterval(sweepExpired, +process.env.SWEEP_MS || 30000);

// ---------- المكالمات الجماعية (إشارات بس؛ الصوت والفيديو بين الأعضاء مباشرة، حد أقصى 4) ----------
const links = new Map();   // pid -> { pid, uid, exp, blob } (ربط جهاز جديد)
const gcalls = new Map();   // id -> { id, gid, type, parts: [username], ts }
// ---------- باكات الملصقات المصوّرة: الكتالوج في public/stickers/manifest.json، والملف نفسه zip ----------
const STICKER_DIR = path.join(__dirname, 'public', 'stickers');
let STICKER_IMG = [];
try { STICKER_IMG = JSON.parse(fs.readFileSync(path.join(STICKER_DIR, 'manifest.json'), 'utf8')).packs || []; } catch (e) { STICKER_IMG = []; }

const GCALL_MAX = 8;
const LINK_MAX = 6;   // رابط المكالمة على المسار المباشر: ٦ أفراد كحد أقصى (أكتر من كده محتاج LiveKit)
// ---------- متجر الملصقات: كتالوج بيتنزّل على الجهاز، والملصقات نفسها بتترسم محليًا ----------
const STICKER_VER = 1;
const STICKER_PACKS = [
  { id: 'wasel-classic', name: 'كلاسيك واصل', nameEn: 'Wasel classic', author: 'Wasel', stickers: [
    { t: 'تمام', e: 0, c1: 0xFF7C3AED, c2: 0xFFDB2777 }, { t: 'ماشي', e: 0, c1: 0xFF0EA5E9, c2: 0xFF6366F1 },
    { t: 'حبيبي', e: 0, c1: 0xFF10B981, c2: 0xFF0EA5E9 }, { t: 'شكراً', e: 0, c1: 0xFFF59E0B, c2: 0xFFEF4444 },
    { t: 'صباح الفل', e: 0, c1: 0xFFEC4899, c2: 0xFFF97316 }, { t: 'مساء الخير', e: 0, c1: 0xFF6366F1, c2: 0xFF7C3AED },
    { t: 'إيه ده!', e: 0, c1: 0xFF14B8A6, c2: 0xFF22C55E }, { t: 'ألف مبروك', e: 0, c1: 0xFFDB2777, c2: 0xFF7C3AED } ] },
  { id: 'faces-2', name: 'وشوش تانية', nameEn: 'More faces', author: 'Wasel', stickers: [
    { t: '😇', e: 1 }, { t: '🥳', e: 1 }, { t: '🤓', e: 1 }, { t: '😴', e: 1 }, { t: '🤒', e: 1 }, { t: '🫡', e: 1 },
    { t: '🤝', e: 1 }, { t: '🙈', e: 1 }, { t: '🫠', e: 1 }, { t: '🥹', e: 1 }, { t: '😮‍💨', e: 1 }, { t: '🤌', e: 1 } ] },
  { id: 'reactions-2', name: 'تفاعل زيادة', nameEn: 'More reactions', author: 'Wasel', stickers: [
    { t: '🔥🔥', e: 1 }, { t: '💯', e: 1 }, { t: '👏👏', e: 1 }, { t: '🙏', e: 1 }, { t: '💪', e: 1 }, { t: '🎉', e: 1 },
    { t: '❤️‍🔥', e: 1 }, { t: '👑', e: 1 }, { t: '🌟', e: 1 }, { t: '🍀', e: 1 }, { t: '☕', e: 1 }, { t: '🍽️', e: 1 } ] },
  { id: 'masry-2', name: 'مصري زيادة', nameEn: 'More Egyptian', author: 'Wasel', stickers: [
    { t: 'يا جدع', e: 0, c1: 0xFFF97316, c2: 0xFFDB2777 }, { t: 'كله تمام', e: 0, c1: 0xFF22C55E, c2: 0xFF14B8A6 },
    { t: 'معلش بقى', e: 0, c1: 0xFF6366F1, c2: 0xFF0EA5E9 }, { t: 'ولا يهمك', e: 0, c1: 0xFF7C3AED, c2: 0xFFEC4899 },
    { t: 'الله ينور', e: 0, c1: 0xFFF59E0B, c2: 0xFF10B981 }, { t: 'أنا مش فاهم', e: 0, c1: 0xFFEF4444, c2: 0xFF7C3AED },
    { t: 'استنى شوية', e: 0, c1: 0xFF0EA5E9, c2: 0xFF22C55E }, { t: 'خد بالك', e: 0, c1: 0xFFDB2777, c2: 0xFFF59E0B } ] }
];

io.on('connection', (socket) => {
  let me = null;

  socket.on('auth', (token, cb) => {
    const u = authUser(token);
    if (!u) return cb && cb({ error: 'جلسة غير صالحة' });
    me = u; online.set(u.id, socket.id); socket.data.uid = u.id; socket.data.token = token;
    if (db.sessMeta && db.sessMeta[token]) db.sessMeta[token].last = Date.now();
    socket.join('user:' + u.id);
    // رسايل وصلت والتطبيق مقفول: البوش بيوقّظ الجهاز، والسطور دي هي اللي بتخلي الرسالة تظهر
    // وتتنبّه زي أي رسالة حيّة. بتيجي قبل التعليم بـ"اتسلمت" عشان ماتضيعش لو الاتصال قطع.
    const missedMsgs = [];
    for (const m of db.messages) if (m.to === u.username && !m.delivered && !m.deleted && !m.undel) missedMsgs.push(m);
    missedMsgs.sort((a, b) => a.ts - b.ts);
    for (const m of missedMsgs.slice(-20)) socket.emit('msg', pickDevKeys(m, u));
    // علّم الرسايل المعلّقة كـ"اتسلمت"
    let changed = false;
    for (const m of db.messages) {
      if (m.to === u.username && !m.delivered && !m.undel) {
        m.delivered = true; if (!m.deliveredAt) m.deliveredAt = Date.now(); changed = true;
        io.to('user:' + (db.users.find(x => x.username === m.from) || {}).id).emit('delivered', { ids: [m.id], by: m.to });
      }
    }
    if (changed) saveDB();
    if (!u.num) { u.num = newNum(); saveDB(); }
    cb && cb({ ok: true, username: u.username, num: u.num, hasRecovery: !!u.recHash, blocked: (u.blocked || []).slice(),
      profile: { enc: (u.profKeys && u.profKeys[u.username]) || null, sentTo: Object.keys(u.profKeys || {}), lsPrivacy: u.lsPrivacy || 'all' },
      priv: u.priv || {}, prefs: u.prefs || { pins: [], mutes: [] }, hasPin: !!u.pinHash, devices: Object.keys(u.devices || {}) });
    for (const c of db.calls) {
      if (c.to === u.username && c.status === 'ringing' && c.sdp && Date.now() - c.ts < 40000)
        socket.emit('call:incoming', { id: c.id, from: c.from, type: c.type, sdp: c.sdp, ice: (c.ice || []).slice(), app: !!c.app });
    }
    broadcastPresence();
  });

  const needAuth = (cb) => { if (!me) { cb && cb({ error: 'غير مسجل' }); return false; } return true; };

  function killToken(t) {
    for (const [, s2] of io.sockets.sockets) if (s2.data && s2.data.token === t) { s2.emit('sess:revoked'); s2.disconnect(true); }
  }
  socket.on('sess:list', (cb) => {
    if (!needAuth(cb)) return;
    const items = Object.keys(db.sessions).filter(t => db.sessions[t] === me.id).map(t => {
      const m = (db.sessMeta || {})[t] || {};
      return { id: sessId(t), device: m.dev || (m.ua ? devName(m.ua) : 'جهاز قديم'), dev: m.dev || '', at: m.at || null, last: m.last || null, current: t === socket.data.token };
    }).sort((a, b) => (b.last || 0) - (a.last || 0));
    cb && cb({ ok: true, items });
  });
  socket.on('sess:revoke', (sid, cb) => {
    if (!needAuth(cb)) return;
    const t = Object.keys(db.sessions).find(x => db.sessions[x] === me.id && sessId(x) === String(sid));
    if (!t) return cb && cb({ error: 'الجهاز ده مش موجود' });
    if (t === socket.data.token) return cb && cb({ error: 'ده الجهاز الحالي. استخدم تسجيل الخروج' });
    delete db.sessions[t]; if (db.sessMeta) delete db.sessMeta[t]; saveDB(); killToken(t);
    cb && cb({ ok: true });
  });
  socket.on('sess:revokeOthers', (cb) => {
    if (!needAuth(cb)) return;
    let n = 0;
    for (const t of Object.keys(db.sessions)) if (db.sessions[t] === me.id && t !== socket.data.token) { delete db.sessions[t]; if (db.sessMeta) delete db.sessMeta[t]; killToken(t); n++; }
    saveDB(); cb && cb({ ok: true, count: n });
  });
  // v21: توكن مكالمات جماعية عبر SFU (LiveKit) — بيتفعّل بس لما متغيرات البيئة تتظبط
  socket.on('sfu:token', (d, cb) => {
    if (!needAuth(cb)) return;
    // طبقات SFU: الأولى LiveKit Cloud، والتانية سيرفر LiveKit خاص (زي Oracle Always Free) لو متظبط
    const cfg = [
      { u: process.env.LIVEKIT_URL, k: process.env.LIVEKIT_API_KEY, s: process.env.LIVEKIT_API_SECRET },
      { u: process.env.LIVEKIT_URL_2, k: process.env.LIVEKIT_API_KEY_2, s: process.env.LIVEKIT_API_SECRET_2 }
    ].map(x => ({ u: String(x.u || '').trim(), k: String(x.k || '').trim(), s: String(x.s || '').trim() })).filter(x => x.u && x.k && x.s);
    if (!cfg.length) return cb && cb({ enabled: false, reason: 'SFU مش متظبط على السيرفر' });
    const room = String((d && d.room) || '').replace(/[^A-Za-z0-9_:-]/g, '').slice(0, 64) || ('wasel-' + (me.num || me.username));
    const name = String((d && d.name) || me.username).slice(0, 60);
    const endpoints = cfg.map(x => ({ url: x.u, token: livekitToken(x.k, x.s, me.username, room, name) }));
    cb && cb({ enabled: true, room: room, url: endpoints[0].url, token: endpoints[0].token, endpoints: endpoints });
  });
  // مكالمة جماعية على SFU: بنرنّ للأعضاء التانيين بنفس حلقة gcall:ring مع علم sfu
  socket.on('sfu:ring', (d, cb) => {
    if (!needAuth(cb)) return;
    const gid = String((d && d.gid) || '');
    const g = db.groups.find(x => x.id === gid);
    if (!g || g.members.indexOf(me.username) < 0) return cb && cb({ error: 'الجروب مش موجود' });
    for (const n of g.members) { if (n === me.username) continue; const r = roomOf(n); if (r) io.to(r).emit('gcall:ring', { id: 'sfu:' + gid, gid, from: me.username, type: (d && d.type) === 'video' ? 'video' : 'audio', sfu: true }); }
    cb && cb({ ok: true });
  });
  // v21: اسم/معرّف الجهاز لكل جلسة (بيتعرض في الأجهزة المسجلة)
  // v23: سجل الأجهزة لكل حساب (تشفير لكل جهاز) — كل جهاز ليه مفتاحه
  socket.on('dev:register', (d, cb) => {
    if (!needAuth(cb)) return;
    d = d || {};
    const id = String(d.id || '').replace(/[^A-Za-z0-9_-]/g, '').slice(0, 40);
    const jwk = d.jwk;
    if (!id || !jwk || typeof jwk !== 'object') return cb && cb({ error: 'جهاز غير صالح' });
    me.devices = me.devices || {};
    const prev = me.devices[id];
    const changed = !prev || JSON.stringify(prev.jwk) !== JSON.stringify(jwk);
    me.devices[id] = { jwk: jwk, name: String(d.name || '').slice(0, 60),
                       addedAt: prev ? prev.addedAt : Date.now(), lastSeen: Date.now() };
    saveDB();
    if (changed) socket.broadcast.emit('devkey:changed', { username: me.username, device: id });
    cb && cb({ ok: true, devices: Object.keys(me.devices).length });
  });
  socket.on('dev:list', (username, cb) => {
    if (!needAuth(cb)) return;
    const u = db.users.find(x => x.username === username);
    if (!u) return cb && cb({ devices: {}, publicKey: null });
    const out = {};
    for (const k of Object.keys(u.devices || {})) out[k] = { jwk: u.devices[k].jwk, name: u.devices[k].name || '' };
    cb && cb({ devices: out, publicKey: u.publicKey || null });
  });

  socket.on('dev:set', (dev, cb) => {
    if (!needAuth(cb)) return;
    db.sessMeta = db.sessMeta || {};
    const t = socket.data.token; const m = db.sessMeta[t] || (db.sessMeta[t] = {});
    m.dev = String(dev || '').slice(0, 64); m.last = Date.now(); saveDB();
    cb && cb({ ok: true });
  });
  // v21: استرجاع نسخة احتياطية — العميل بيعيد التشفير لكل مستلم، والسيرفر بيخزّن بس ويمنع التكرار
  socket.on('restore:import', (d, cb) => {
    if (!needAuth(cb)) return;
    const items = (d && Array.isArray(d.items)) ? d.items : [];
    if (!items.length) return cb && cb({ error: 'مفيش رسايل' });
    if (items.length > 400) return cb && cb({ error: 'الدفعة كبيرة، هاتها على دفعات' });
    const have = new Set(db.messages.map(m => m.id));
    let imported = 0, skipped = 0, bad = 0;
    for (const it of items) {
      if (!it || typeof it.id !== 'string' || !it.id || it.id.length > 64) { bad++; continue; }
      if (have.has(it.id)) { skipped++; continue; }
      const ts = Number(it.ts) || 0;
      if (!ts || ts > Date.now() + 60000 || ts < 1262304000000) { bad++; continue; }
      if (it.gid) {
        const g = db.groups.find(x => x.id === it.gid);
        if (!g || g.members.indexOf(me.username) < 0) { bad++; continue; }
        const keys = cleanKeys(it.keys, g);
        if (!Object.keys(keys).length) { bad++; continue; }
        db.messages.push({ id: it.id, gid: g.id, from: (it.from === me.username ? me.username : me.username), keys, ts, deleted: false, restored: true });
        have.add(it.id); imported++;
      } else {
        const peer = db.users.find(x => x.username === String(it.to || ''));
        if (!peer || typeof it.ciphertext !== 'string' || typeof it.iv !== 'string' || !it.ciphertext || !it.iv || it.ciphertext.length > 200000) { bad++; continue; }
        const sender = it.from === me.username ? me.username : peer.username;
        const rcpt = sender === me.username ? peer.username : me.username;
        db.messages.push({ id: it.id, from: sender, to: rcpt, ciphertext: it.ciphertext, iv: it.iv, ts, delivered: true, read: false, restored: true });
        have.add(it.id); imported++;
      }
    }
    if (imported) saveDB();
    cb && cb({ ok: true, imported, skipped, bad });
  });
  // v20: إعدادات الخصوصية (بتتطبق عند السيرفر)
  socket.on('priv:set', (d, cb) => {
    if (!needAuth(cb)) return;
    d = d || {}; const p = Object.assign({}, me.priv || {});
    const three = ['all', 'chats', 'none'];
    if (three.indexOf(d.profile) >= 0) p.profile = d.profile;
    if (three.indexOf(d.groupAdd) >= 0) p.groupAdd = d.groupAdd;
    if (three.indexOf(d.online) >= 0) p.online = d.online;
    if (['all', 'except', 'only'].indexOf(d.stAudMode) >= 0) p.stAudMode = d.stAudMode;
    if (Array.isArray(d.stAudList)) p.stAudList = d.stAudList.filter(x => typeof x === 'string' && x.length < 40).slice(0, 300);
    if (typeof d.receipts === 'boolean') p.receipts = d.receipts;
    if (typeof d.typing === 'boolean') p.typing = d.typing;
    me.priv = p; saveDB(); broadcastPresence();
    cb && cb({ ok: true, priv: p });
  });
  // v19: دوّر على مستخدم برقمه. بيرجّع اسمه بس. فيه حد للمحاولات عشان محدش يخمّن الأرقام.
  let numTries = [];
  socket.on('user:byNum', (num, cb) => {
    if (!needAuth(cb)) return;
    const now = Date.now(); numTries = numTries.filter(t => now - t < 60000);
    if (numTries.length >= 20) return cb && cb({ error: 'محاولات كتير. جرّب بعد دقيقة' });
    numTries.push(now);
    const n = String(num || '').replace(/\D/g, '');
    const u = /^[1-9][0-9]{7}$/.test(n) ? db.users.find(x => x.num === n) : null;
    if (!u || u.id === me.id) return cb && cb({ error: 'مفيش حد بالرقم ده' });
    cb && cb({ ok: true, username: u.username });
  });

  // v20: بحث بالاسم — جزء من الاسم (حرفين على الأقل)، بحد أقصى 20 نتيجة، وفيه حد للمحاولات زي البحث بالرقم.
  let searchTries = [];
  socket.on('users:search', (q, cb) => {
    if (!needAuth(cb)) return;
    const now = Date.now(); searchTries = searchTries.filter(t => now - t < 60000);
    if (searchTries.length >= 20) return cb && cb({ error: 'محاولات كتير. جرّب بعد دقيقة' });
    searchTries.push(now);
    const ql = String(q || '').trim().toLowerCase();
    if (ql.length < 2) return cb && cb({ error: 'اكتب حرفين على الأقل' });
    const res = db.users.filter(u => u.id !== me.id && u.username.toLowerCase().indexOf(ql) >= 0)
      .slice(0, 20).map(u => pubUser(u, me));
    cb && cb(res);
  });

  socket.on('ice:get', (cb) => {
    const servers = [{ urls: 'stun:stun.l.google.com:19302' }, { urls: 'stun:stun1.l.google.com:19302' }];
    // نفس المتغيرات بأكتر من اسم شائع، عشان اللي بيتظبط على Railway يشتغل من غير تخمين
    const turnUrl = process.env.TURN_URL || process.env.TURN_URLS || '';
    const turnUser = process.env.TURN_USER || process.env.TURN_USERNAME || '';
    const turnCred = process.env.TURN_CRED || process.env.TURN_CREDENTIAL || process.env.TURN_PASS || process.env.TURN_PASSWORD || '';
    const turn = String(turnUrl).split(',').map(x => x.trim()).filter(Boolean);
    // بيانات TURN بتتسلم للحسابات المسجّلة بس، عشان محدش يستهلك رصيد السيرفر من غير حساب
    if (me && turn.length && turnUser && turnCred)
      servers.push({ urls: turn, username: turnUser, credential: turnCred });
    cb && cb({ iceServers: servers, turn: !!(me && turn.length && turnUser && turnCred) });
  });
  socket.on('fcm:reg', (tok) => {
    if (!me || typeof tok !== 'string' || tok.length > 400) return;
    db.fcm = db.fcm || {}; const l = (db.fcm[me.username] || []).filter(x => x !== tok); l.push(tok); db.fcm[me.username] = l.slice(-5); saveDB();
  });
  socket.on('fcm:unreg', (tok) => { if (!me || !db.fcm) return; db.fcm[me.username] = (db.fcm[me.username] || []).filter(x => x !== tok); saveDB(); });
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
    me.salt = crypto.randomBytes(16).toString('hex'); me.passHash = hashPass(d.new, me.salt);
    delete me.keyWrap;   // v24: الملفوف بكلمة السر القديمة يتمسح، والمتصفح بيرفع ملفوف جديد بعد التغيير
    for (const t of Object.keys(db.sessions)) if (db.sessions[t] === me.id && t !== socket.data.token) { delete db.sessions[t]; killToken(t); }
    saveDB(); cb && cb({ ok: true });
  });
  // تسجيل/تغيير كود الاسترجاع من الإعدادات (لازم كلمة السر الحالية)
  socket.on('rec:set', (d, cb) => {
    if (!needAuth(cb)) return;
    if (!d || typeof d.pass !== 'string' || typeof d.recHash !== 'string' || !/^[0-9a-f]{64}$/.test(d.recHash))
      return cb && cb({ error: 'بيانات ناقصة' });
    if (me.passHash !== hashPass(d.pass, me.salt)) return cb && cb({ error: 'كلمة السر الحالية غلط' });
    me.recHash = d.recHash; saveDB(); cb && cb({ ok: true });
  });
  // v22: التحقق بخطوتين — تفعيل/تغيير/إيقاف كود الـ 6 أرقام (لازم كلمة السر الحالية)
  socket.on('pin:set', (d, cb) => {
    if (!needAuth(cb)) return;
    if (!d || typeof d.pass !== 'string') return cb && cb({ error: 'اكتب كلمة السر الحالية' });
    if (me.passHash !== hashPass(d.pass, me.salt)) return cb && cb({ error: 'كلمة السر الحالية غلط' });
    if (d.pin === null) { delete me.pinHash; delete me.pinSalt; saveDB(); return cb && cb({ ok: true, hasPin: false }); }
    if (typeof d.pin !== 'string' || !/^[0-9]{6}$/.test(d.pin)) return cb && cb({ error: 'الكود لازم يكون 6 أرقام' });
    me.pinSalt = crypto.randomBytes(16).toString('hex'); me.pinHash = hashPass(d.pin, me.pinSalt);
    saveDB(); cb && cb({ ok: true, hasPin: true });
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
    me.publicKey = jwk; saveDB(); socket.broadcast.emit('pubkey:changed', { username: me.username }); cb && cb({ ok: true });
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
  // v24: نسخة المفتاح ملفوفة بكلمة سر الحساب — المتصفح بيعمل اللف، السيرفر بياخد blob مقفول بس
  // (السيرفر مبيشوفش المفتاح ولا مفتاح اللف المشتق من كلمة السر)
  socket.on('keywrap:get', (cb) => {
    if (!needAuth(cb)) return;
    cb && cb({ wrap: me.keyWrap || null });
  });
  socket.on('keywrap:set', (w, cb) => {
    if (!needAuth(cb)) return;
    const ok = w && ['salt', 'iv', 'ct'].every(k => typeof w[k] === 'string' && w[k].length < 6000) && Number.isInteger(w.iter) && w.iter >= 100000 && w.iter <= 5000000;
    if (!ok) return cb && cb({ error: 'نسخة غير صالحة' });
    me.keyWrap = { salt: w.salt, iv: w.iv, ct: w.ct, iter: w.iter, v: 2 };
    saveDB(); cb && cb({ ok: true });
  });
  // فحص كلمة السر الحالية (بيستخدمه تفعيل الاسترجاع التلقائي من الإعدادات)
  socket.on('pass:check', (pass, cb) => {
    if (!needAuth(cb)) return;
    if (typeof pass !== 'string' || !pass) return cb && cb({ error: 'اكتب كلمة السر' });
    if (me.passHash !== hashPass(pass, me.salt)) return cb && cb({ error: 'كلمة السر غلط' });
    cb && cb({ ok: true });
  });
  socket.on('get-pubkey', (username, cb) => {
    if (!needAuth(cb)) return;
    const u = db.users.find(x => x.username === username);
    cb && cb(u && u.publicKey ? { publicKey: u.publicKey } : { publicKey: null });
  });

  // الرسايل: ciphertext + iv فقط — السيرفر لا يستطيع قراءتها
  socket.on('msg', (data, cb) => {
    if (!needAuth(cb)) return;
    // v22: رسالة لنفسك (chat with yourself) مسموحة — to = me
    const to = (data.to === me.username) ? me : db.users.find(x => x.username === data.to);
    if (!to || !data.ciphertext || !data.iv) return cb && cb({ error: 'رسالة غير صالحة' });
    const silent = (to.blocked || []).indexOf(me.username) >= 0;   // الحظر صامت: المرسل مايتقالوش حاجة
    if ((me.blocked || []).indexOf(to.username) >= 0) return cb && cb({ error: 'انت حاظر الشخص ده — افتح الحظر الأول' });
    // نفس الرسالة بوصلها نفس المعرّف من العميل: لو اتبعتت مرتين (قطع في نص الإرسال) بنرجّع الأولى
    const cid = String((data && data.cid) || '').slice(0, 64);
    if (cid) {
      const ex = db.messages.find(x => x.from === me.username && x.to === to.username && !x.gid && x.cid === cid);
      if (ex) return cb && cb({ ok: true, id: ex.id, ts: ex.ts, delivered: ex.delivered, deliveredAt: ex.deliveredAt, dup: true });
    }
    const m = { id: id(), from: me.username, to: to.username, ciphertext: data.ciphertext, iv: data.iv,
                ts: Date.now(), seq: (db.seq = (db.seq || 0) + 1), delivered: !silent && ((to.username === me.username) || online.has(to.id)),
                deliveredAt: (!silent && ((to.username === me.username) || online.has(to.id))) ? Date.now() : 0, read: false, readAt: 0 };
    if (data.fromDev) m.fromDev = String(data.fromDev).slice(0, 40);
    if (cid) m.cid = cid;
    if (data.devKeys && typeof data.devKeys === 'object') {
      const clean = {}; let n = 0;
      for (const k of Object.keys(data.devKeys)) {
        if (n >= 40) break;
        const e = data.devKeys[k];
        if (!e || typeof e.ciphertext !== 'string' || typeof e.iv !== 'string') continue;
        clean[String(k).slice(0, 40)] = { ciphertext: e.ciphertext, iv: e.iv }; n++;
      }
      if (n) m.devKeys = clean;
    }
    if (TTL_OK.indexOf(data.ttl) >= 0) m.exp = m.ts + data.ttl * 1000;   // رسالة بتختفي: السيرفر بيمسحها بعد المدة
    db.messages.push(m); saveDB();
    if (silent) { m.undel = true; saveDB(); return cb && cb({ ok: true, id: m.id, ts: m.ts, seq: m.seq, delivered: false, deliveredAt: 0 }); }
    io.to('user:' + to.id).emit('msg', pickDevKeys(m, to));
    socket.to('user:' + me.id).emit('msg', pickDevKeys(m, me));   // v23: أجهزتي التانية بتشوف اللي بعتّه
    if (to.username !== me.username) sendPush(to.username, me.username, 'msg', me.username, me.username, m.id);
    cb && cb({ ok: true, id: m.id, ts: m.ts, seq: m.seq, delivered: m.delivered, deliveredAt: m.deliveredAt });
  });
  socket.on('history', (peer, cb) => {
    if (!needAuth(cb)) return;
    const list = db.messages.filter(m => !m.gid &&
      ((m.from === me.username && m.to === peer) || (m.from === peer && m.to === me.username)));
    cb(list.filter(m => !(m.undel && m.to === me.username)).map(m => {
      let o = m.reactions ? Object.assign({}, m, { reactions: viewRx(m, me.username) }) : Object.assign({}, m);
      if (m.readHid && m.from === me.username) { o.read = false; o.readAt = 0; delete o.readHid; }
      return pickDevKeys(o, me);
    }));
  });
  socket.on('read', (peer, cb) => {
    if (!needAuth(cb)) return;
    const ids = []; const noRcpt = !!(me.priv && me.priv.receipts === false);
    for (const m of db.messages) if (m.from === peer && m.to === me.username && !m.read && !m.deleted && !m.undel) { m.delivered = true; if (!m.deliveredAt) m.deliveredAt = Date.now(); m.read = true; if (noRcpt) m.readHid = true; else m.readAt = Date.now(); ids.push(m.id); }
    if (ids.length) {
      saveDB();
      const p = db.users.find(x => x.username === peer);
      if (p && !noRcpt) io.to('user:' + p.id).emit('read', { ids, by: me.username, at: Date.now() });
    }
    cb && cb({ ok: true });
  });
  socket.on('report', (d, cb) => {
    if (!needAuth(cb)) return;
    const u = db.users.find(x => x.username === (d && d.username));
    if (!u) return cb && cb({ error: 'مش موجود' });
    db.reports = db.reports || [];
    if (db.reports.length > 5000) db.reports.shift();
    db.reports.push({ id: id(), by: me.username, username: u.username, reason: String((d && d.reason) || '').slice(0, 200), ts: Date.now() });
    saveDB();
    cb && cb({ ok: true });
  });
  socket.on('chat:clear', (peer, cb) => {
    if (!needAuth(cb)) return;
    const before = db.messages.length;
    db.messages = db.messages.filter(m => !(!m.gid && ((m.from === me.username && m.to === peer) || (m.from === peer && m.to === me.username))));
    saveDB();
    cb && cb({ ok: true, removed: before - db.messages.length });
  });
  socket.on('typing', (to) => {
    if (!me) return;
    if (me.priv && me.priv.typing === false) return;
    const t = db.users.find(x => x.username === to);
    if (t && !blockedEither(me, t)) io.to('user:' + t.id).emit('typing', { from: me.username });
  });

  // ---------- الحظر ----------
  socket.on('block', (data, cb) => {
    if (!needAuth(cb)) return;
    const target = db.users.find(x => x.username === (data && data.username));
    if (!target || target.username === me.username) return cb && cb({ error: 'مش موجود' });
    me.blocked = me.blocked || [];
    me.blockedAt = me.blockedAt || {};
    if (data.on) { if (me.blocked.indexOf(target.username) < 0) me.blocked.push(target.username); me.blockedAt[target.username] = Date.now(); }
    else { me.blocked = me.blocked.filter(n => n !== target.username); delete me.blockedAt[target.username]; }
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
    // v22: الكتم ممكن يبقى دائم (نص) أو بمدة {k, until}
    const cleanMute = (a) => Array.isArray(a) ? a.map(x => {
      if (typeof x === 'string') return x.length < 80 ? x : null;
      if (x && typeof x.k === 'string' && x.k.length < 80) { const u = +x.until; return { k: x.k, until: Number.isFinite(u) && u > 0 ? Math.min(u, Date.now() + 370 * 864e5) : 0 }; }
      return null;
    }).filter(Boolean).slice(0, 200) : [];
    me.prefs = { pins: clean(d && d.pins), mutes: cleanMute(d && d.mutes), arch: clean(d && d.arch) };
    const nf = d && d.notif;
    if (nf && typeof nf === 'object') {
      me.prefs.notif = {};
      for (const k of ['all', 'preview', 'sound', 'vibrate', 'groups', 'calls']) if (typeof nf[k] === 'boolean') me.prefs.notif[k] = nf[k];
    }
    saveDB(); cb && cb({ ok: true });
  });
  // ---------- v22: التخزين والبيانات ----------
  // بيعدّ المرفقات المتخزنة لكل محادثة. الرسايل مشفرة فالسيرفر ميعرفش محتواها، لكن يعرف حجم كل مرفق ومالكه ومستلمته.
  async function filesFor(uname) {
    if (pool) {
      const r = await withRetry(() => pool.query('SELECT id, owner, recipient, size, ts FROM wasel_files WHERE owner = $1 OR recipient = $1', [uname]));
      return r.rows;
    }
    const out = [];
    try {
      for (const f of fs.readdirSync(FILES_DIR)) {
        if (!f.endsWith('.json')) continue;
        try { const m = JSON.parse(fs.readFileSync(path.join(FILES_DIR, f), 'utf8')); if (m.owner === uname || m.recipient === uname) out.push(m); } catch (e) {}
      }
    } catch (e) {}
    return out;
  }
  const chatKeyOf = (f, uname) => f.recipient === '*' ? 'status:mine' : (f.owner === uname ? f.recipient : f.owner);
  socket.on('storage:usage', async (cb) => {
    if (!needAuth(cb)) return;
    try {
      const files = await filesFor(me.username);
      const byChat = {};
      for (const f of files) {
        const key = chatKeyOf(f, me.username);
        const c = byChat[key] = byChat[key] || { key, count: 0, bytes: 0 };
        c.count++; c.bytes += f.size || 0;
      }
      cb && cb({ ok: true, chats: Object.values(byChat).sort((a, b) => b.bytes - a.bytes), total: files.reduce((t, f) => t + (f.size || 0), 0) });
    } catch (e) { cb && cb({ error: 'معرفتش أحسب التخزين' }); }
  });
  // مسح المرفقات: peer = محادثة معينة أو الكل، olderThan = الأقدم من كذا ميلي ثانية
  socket.on('storage:clear', async (d, cb) => {
    if (!needAuth(cb)) return;
    d = d || {};
    const peer = typeof d.peer === 'string' && d.peer.length < 40 ? d.peer : null;
    const cut = Number.isFinite(+d.olderThan) && +d.olderThan > 0 ? Date.now() - (+d.olderThan) : 0;
    try {
      const files = await filesFor(me.username);
      let freed = 0, count = 0;
      for (const f of files) {
        if (peer && chatKeyOf(f, me.username) !== peer) continue;
        if (cut && (+f.ts || 0) > cut) continue;
        freed += f.size || 0; count++;
        await deleteFile(f.id);
      }
      cb && cb({ ok: true, freed, count });
    } catch (e) { cb && cb({ error: 'المسح فشل، جرب تاني' }); }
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
      else if (!(m.undel && n === m.to)) io.to(r).emit('msg:edit', { id: m.id, from: m.from, to: m.to, ciphertext: m.ciphertext, iv: m.iv });
    }
    cb && cb({ ok: true });
  });
  // ---------- القنوات: بث لمالك واحد ومتابعين كتير (زي واتساب: مش مشفرة طرف-لطرف) ----------
  db.channels = db.channels || [];
  function chPub(c, uname) {
    const posts = c.posts || [];
    const last = posts.length ? posts[posts.length - 1] : null;
    return { id: c.id, name: c.name, desc: c.desc || '', owner: c.owner, ts: c.ts, subs: (c.subs || []).length,
      mine: c.owner === uname, joined: (c.subs || []).indexOf(uname) >= 0,
      last: last ? String(last.text || '').slice(0, 90) : '', lastTs: last ? last.ts : c.ts };
  }
  socket.on('ch:list', (data, cb) => {
    if (!needAuth(cb)) return;
    cb && cb({ ok: true, channels: db.channels.map(c => chPub(c, me.username)) });
  });
  socket.on('ch:create', (data, cb) => {
    if (!needAuth(cb)) return;
    const name = String((data && data.name) || '').trim().slice(0, 60);
    if (!name) return cb && cb({ error: 'اسم القناة مطلوب' });
    const c = { id: id(), name, desc: String((data && data.desc) || '').slice(0, 300), owner: me.username, ts: Date.now(), subs: [me.username], posts: [] };
    db.channels.push(c); saveDB();
    cb && cb({ ok: true, id: c.id });
  });
  socket.on('ch:sub', (data, cb) => {
    if (!needAuth(cb)) return;
    const c = db.channels.find(x => x.id === (data && data.id));
    if (!c) return cb && cb({ error: 'القناة مش موجودة' });
    c.subs = c.subs || [];
    const on = !!(data && data.on);
    const i = c.subs.indexOf(me.username);
    if (on && i < 0) c.subs.push(me.username);
    if (!on && i >= 0 && c.owner !== me.username) c.subs.splice(i, 1);
    saveDB();
    cb && cb({ ok: true, subs: c.subs.length });
  });
  socket.on('ch:post', (data, cb) => {
    if (!needAuth(cb)) return;
    const c = db.channels.find(x => x.id === (data && data.id));
    if (!c) return cb && cb({ error: 'القناة مش موجودة' });
    if (c.owner !== me.username) return cb && cb({ error: 'البوست في القنوات لصاحبها بس' });
    const text = String((data && data.text) || '').trim().slice(0, 4000);
    if (!text) return cb && cb({ error: 'اكتب حاجة الاول' });
    const post = { id: id(), from: me.username, ts: Date.now(), text };
    c.posts = c.posts || []; c.posts.push(post); saveDB();
    for (const n of (c.subs || [])) {
      if (n === me.username) continue;
      const r = roomOf(n);
      if (r) io.to(r).emit('ch:new', { id: c.id, name: c.name, post });
    }
    cb && cb({ ok: true, post });
  });
  socket.on('ch:get', (data, cb) => {
    if (!needAuth(cb)) return;
    const c = db.channels.find(x => x.id === (data && data.id));
    if (!c) return cb && cb({ error: 'القناة مش موجودة' });
    cb && cb({ ok: true, channel: chPub(c, me.username), posts: (c.posts || []).slice(-200) });
  });

  socket.on('ch:explore', (data, cb) => {
    if (!needAuth(cb)) return;
    const q = String((data && data.q) || '').trim().toLowerCase();
    const out = db.channels.filter(c => c.owner !== me.username && (c.subs || []).indexOf(me.username) < 0)
      .filter(c => !q || String(c.name || '').toLowerCase().includes(q) || String(c.desc || '').toLowerCase().includes(q))
      .sort((a, b) => (b.subs || []).length - (a.subs || []).length).slice(0, 40).map(c => chPub(c, me.username));
    cb && cb({ ok: true, channels: out });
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
    for (const n of rooms) { const r = roomOf(n); if (r && !(m.undel && n === m.to)) io.to(r).emit('react', { id: m.id, gid: m.gid || null, reactions: viewRx(m, n) }); }
    cb && cb({ ok: true });
  });

  // ---------- حذف رسالة (عند الطرفين) ----------
  socket.on('msg:del', (data, cb) => {
    if (!needAuth(cb)) return;
    const m = db.messages.find(x => x.id === (data && data.id));
    if (!m) return cb && cb({ error: 'الرسالة مش موجودة' });
    let byAdmin = false;
    if (m.from !== me.username) {
      if (m.gid) { const gg = db.groups.find(x => x.id === m.gid); if (gg && gg.members.indexOf(me.username) >= 0 && gAdmins(gg).indexOf(me.username) >= 0) byAdmin = true; }
      if (!byAdmin) return cb && cb({ error: 'تقدر تحذف رسايلك بس' });
    }
    m.deleted = true; if (byAdmin) m.delBy = me.username; delete m.ciphertext; delete m.iv; delete m.keys; delete m.sdp;
    saveDB();
    if (m.gid) {
      const g = db.groups.find(x => x.id === m.gid);
      if (g) emitMembers(g, 'msg:del', { id: m.id, gid: m.gid, delBy: m.delBy || null });
    } else {
      for (const n of [m.from, m.to]) { const r = roomOf(n); if (r && !(m.undel && n === m.to)) io.to(r).emit('msg:del', { id: m.id, delBy: m.delBy || null }); }
    }
    cb && cb({ ok: true });
  });

  // ---------- الجروبات: كل رسالة بتتشفر لكل عضو لوحده ----------
  socket.on('group:create', (data, cb) => {
    if (!needAuth(cb)) return;
    const nk = (data && data.nameKeys) || {};
    const wanted = Array.isArray(data && data.members) ? data.members : [];
    const notFound = wanted.filter(n => typeof n === 'string' && !db.users.some(u => u.username === n));
    const members = Array.from(new Set([me.username].concat(wanted.filter(n => db.users.some(u => u.username === n)))));
    if (members.length < 2) return cb && cb({ error: 'اختار عضو واحد على الأقل' });
    for (const n of members) { const bn = n !== me.username && groupAddBlock(me, n); if (bn) return cb && cb({ error: '«' + bn + '» مش بيقبل إضافته لمجموعات' }); }
    if (members.length > 30) return cb && cb({ error: 'أقصى عدد 30 عضو' });
    const nameKeys = {};
    for (const n of members) if (okBlob(nk[n])) nameKeys[n] = { ciphertext: nk[n].ciphertext, iv: nk[n].iv, by: me.username };
    if (!nameKeys[me.username]) return cb && cb({ error: 'اكتب اسم للجروب' });
    const now0 = Date.now(), joined = {}; members.forEach(n => { joined[n] = now0; });
    const g = { id: id(), name: '', nameKeys, members, admins: [me.username], joined, by: me.username, ts: now0 };
    db.groups.push(g); saveDB();
    for (const n of g.members) { if (n === me.username) continue; const r = roomOf(n); if (r) io.to(r).emit('group:new', pubGroup(g, n)); }
    cb && cb({ ok: true, group: pubGroup(g, me.username), notFound });
  });
  socket.on('group:list', (cb) => {
    if (!needAuth(cb)) return;
    cb(db.groups.filter(g => g.members.indexOf(me.username) >= 0).map(g => pubGroup(g, me.username)));
  });

  // ---------- v24: المجتمعات (مجموعة جوه مجموعة + قناة إعلانات) ----------
  // المجتمع = قناة إعلانات (جروب الأدمن بس اللي بيبعت فيه) + أي عدد من الجروبات المربوطة بيه.
  // الرسايل نفسها بتفضل في الجروبات المشفّرة زي ما هي؛ السيرفر بيشيل الاسم والوصف والربط بس.
  db.communities = db.communities || [];
  const commGroup = (c) => db.groups.find(x => x.id === c.announce);
  const commIsAdmin = (c) => {
    if (c.by === me.username) return true;
    const g = commGroup(c);
    return !!(g && gAdmins(g).indexOf(me.username) >= 0);
  };
  const commMine = (c) => {
    const g = commGroup(c);
    if (g && g.members.indexOf(me.username) >= 0) return true;
    return (c.groups || []).some(gid => { const gg = db.groups.find(x => x.id === gid); return !!(gg && gg.members.indexOf(me.username) >= 0); });
  };
  const pubCommunity = (c) => ({
    id: c.id, name: c.name, desc: c.desc || '', by: c.by, ts: c.ts, announce: c.announce || '', admin: commIsAdmin(c),
    groups: (c.groups || []).map(gid => db.groups.find(x => x.id === gid)).filter(g => g && g.members.indexOf(me.username) >= 0).map(g => pubGroup(g, me.username))
  });
  const emitComm = (c, ev) => {
    const seen = new Set();
    const push = (n) => { if (!n || seen.has(n)) return; seen.add(n); const r = roomOf(n); if (r) io.to(r).emit(ev, { id: c.id }); };
    const g = commGroup(c); if (g) g.members.forEach(push);
    (c.groups || []).forEach(gid => { const gg = db.groups.find(x => x.id === gid); if (gg) gg.members.forEach(push); });
  };
  socket.on('community:create', (d, cb) => {
    if (!needAuth(cb)) return;
    const gid = String((d && d.gid) || '');
    const g = db.groups.find(x => x.id === gid);
    if (!g || g.members.indexOf(me.username) < 0) return cb && cb({ error: 'قناة الإعلانات مش موجودة' });
    if (gAdmins(g).indexOf(me.username) < 0) return cb && cb({ error: 'لازم تكون أدمن في قناة الإعلانات' });
    const name = String((d && d.name) || '').trim().slice(0, 60);
    if (!name) return cb && cb({ error: 'اكتب اسم المجتمع' });
    g.onlyAdmins = true;
    const c = { id: id(), name, desc: String((d && d.desc) || '').trim().slice(0, 300), by: me.username, ts: Date.now(), announce: gid, groups: [gid] };
    db.communities.push(c); saveDB();
    emitComm(c, 'community:update');
    cb && cb({ ok: true, id: c.id });
  });
  socket.on('community:list', (cb) => {
    if (!needAuth(cb)) return;
    cb(db.communities.filter(commMine).map(pubCommunity));
  });
  socket.on('community:get', (cid, cb) => {
    if (!needAuth(cb)) return;
    const c = db.communities.find(x => x.id === String(cid || ''));
    if (!c || !commMine(c)) return cb && cb({ error: 'المجتمع مش موجود' });
    cb(pubCommunity(c));
  });
  socket.on('community:add', (d, cb) => {
    if (!needAuth(cb)) return;
    const c = db.communities.find(x => x.id === String((d && d.cid) || ''));
    if (!c || !commMine(c)) return cb && cb({ error: 'المجتمع مش موجود' });
    if (!commIsAdmin(c)) return cb && cb({ error: 'أدمن المجتمع بس' });
    const gid = String((d && d.gid) || '');
    const g = db.groups.find(x => x.id === gid);
    if (!g || g.members.indexOf(me.username) < 0) return cb && cb({ error: 'المجموعة مش موجودة' });
    if (gAdmins(g).indexOf(me.username) < 0) return cb && cb({ error: 'لازم تكون أدمن في المجموعة دي' });
    if ((c.groups || []).indexOf(gid) < 0) c.groups.push(gid);
    saveDB(); emitComm(c, 'community:update');
    cb && cb({ ok: true });
  });
  socket.on('community:remove', (d, cb) => {
    if (!needAuth(cb)) return;
    const c = db.communities.find(x => x.id === String((d && d.cid) || ''));
    if (!c || !commMine(c)) return cb && cb({ error: 'المجتمع مش موجود' });
    if (!commIsAdmin(c)) return cb && cb({ error: 'أدمن المجتمع بس' });
    const gid = String((d && d.gid) || '');
    if (gid === c.announce) return cb && cb({ error: 'قناة الإعلانات مالهاش تشيل' });
    c.groups = (c.groups || []).filter(x => x !== gid);
    saveDB(); emitComm(c, 'community:update');
    cb && cb({ ok: true });
  });
  socket.on('community:leave', (cid, cb) => {
    if (!needAuth(cb)) return;
    const c = db.communities.find(x => x.id === String(cid || ''));
    if (!c || !commMine(c)) return cb && cb({ error: 'المجتمع مش موجود' });
    if (c.by === me.username) return cb && cb({ error: 'الأدمن ميقدرش يخرج قبل ما يمسح المجتمع' });
    const g = commGroup(c);
    if (g && g.members.indexOf(me.username) >= 0) { dropMember(g, me.username); emitGroup(g, 'group:update'); }
    saveDB(); emitComm(c, 'community:update');
    cb && cb({ ok: true });
  });
  socket.on('community:del', (cid, cb) => {
    if (!needAuth(cb)) return;
    const c = db.communities.find(x => x.id === String(cid || ''));
    if (!c || c.by !== me.username) return cb && cb({ error: 'اللي عمل المجتمع بس يمسحه' });
    db.communities = db.communities.filter(x => x.id !== c.id);
    saveDB(); emitComm(c, 'community:update');
    cb && cb({ ok: true });
  });
  socket.on('community:invite', (cid, cb) => {
    if (!needAuth(cb)) return;
    const c = db.communities.find(x => x.id === String(cid || ''));
    if (!c || !commMine(c)) return cb && cb({ error: 'المجتمع مش موجود' });
    if (!commIsAdmin(c)) return cb && cb({ error: 'أدمن المجتمع بس' });
    if (!c.invite) { c.invite = id() + id(); saveDB(); }
    cb && cb({ ok: true, token: c.invite });
  });
  socket.on('community:join', (token, cb) => {
    if (!needAuth(cb)) return;
    const c = db.communities.find(x => x.invite && x.invite === String(token || ''));
    if (!c) return cb && cb({ error: 'رابط المجتمع مش شغال أو اتلغى' });
    if (commMine(c)) return cb && cb({ ok: true, id: c.id });
    const g = commGroup(c);
    if (!g) return cb && cb({ error: 'قناة الإعلانات مش موجودة' });
    if (g.members.length >= 200) return cb && cb({ error: 'المجتمع وصل للحد الأقصى' });
    g.members.push(me.username); g.joined = g.joined || {}; g.joined[me.username] = Date.now();
    saveDB();
    for (const n of g.members) { const r = roomOf(n); if (r) io.to(r).emit(n === me.username ? 'group:new' : 'group:update', pubGroup(g, n)); }
    emitComm(c, 'community:update');
    cb && cb({ ok: true, id: c.id });
  });
  // ---------- v24: روابط المكالمات (أي حد عنده الرابط يدخل المكالمة) ----------
  db.callLinks = db.callLinks || {};
  socket.on('call:link', (d, cb) => {
    if (!needAuth(cb)) return;
    const type = (d && d.type) === 'video' ? 'video' : 'audio';
    const token = crypto.randomBytes(9).toString('hex');
    db.callLinks[token] = { id: token, type, title: String((d && d.title) || '').slice(0, 60), by: me.username, ts: Date.now(), members: [me.username] };
    saveDB();
    cb && cb({ ok: true, token, room: 'wasel-link-' + token, type, url: 'https://wasel.up.railway.app/#c=' + token });
  });
  socket.on('call:join', (d, cb) => {
    if (!needAuth(cb)) return;
    const l = db.callLinks[String((d && d.token) || '')];
    if (!l) return cb && cb({ error: 'الرابط مش صالح أو المكالمة خلصت' });
    if ((l.members || []).indexOf(me.username) < 0) { l.members = l.members || []; l.members.push(me.username); saveDB(); }
    const host = db.users.find(u => u.username === l.by);
    // لو SFU متظبط، الرنّة بتبقى SFU؛ ولو مش متظبط بتبقى مكالمة مباشرة على غرفة إشارات السيرفر بنفس التوكن
    const sfuOn = !!((process.env.LIVEKIT_URL && process.env.LIVEKIT_API_KEY && process.env.LIVEKIT_API_SECRET) || (process.env.LIVEKIT_URL_2 && process.env.LIVEKIT_API_KEY_2 && process.env.LIVEKIT_API_SECRET_2));
    if (host && l.by !== me.username) io.to('user:' + host.id).emit('gcall:ring', { id: (sfuOn ? 'sfu:' : '') + 'link-' + l.id, gid: 'link-' + l.id, from: me.username, type: l.type, sfu: sfuOn, title: l.title || '', link: l.id });
    cb && cb({ ok: true, token: l.id, room: 'wasel-link-' + l.id, type: l.type, title: l.title || '', by: l.by });
  });
  socket.on('call:end', (d, cb) => {
    if (!needAuth(cb)) return;
    const t = String((d && d.token) || '');
    if (db.callLinks[t] && db.callLinks[t].by === me.username) { delete db.callLinks[t]; saveDB(); }
    cb && cb({ ok: true });
  });
  // إخراج عضو من الجروب (خروج أو طرد): بنمسح مفاتيحه من الرسايل القديمة وبيتشال من اللي بيستلموا الجديد
  const dropMember = (g, n) => {
    g.members = g.members.filter(x => x !== n);
    if (g.nameKeys) delete g.nameKeys[n];
    if (g.joined) delete g.joined[n];
    g.ro = (g.ro || []).filter(x => x !== n);
    g.reqs = (g.reqs || []).filter(x => x.user !== n);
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
    for (const n of wanted) { const bn = groupAddBlock(me, n); if (bn) return cb && cb({ error: '«' + bn + '» مش بيقبل إضافته لمجموعات' }); }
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
  socket.on('group:set', (d, cb) => {
    if (!needAuth(cb)) return;
    const g = adminOf(d && d.gid, cb); if (!g) return;
    if (typeof (d && d.onlyAdmins) === 'boolean') g.onlyAdmins = d.onlyAdmins;
    if (typeof (d && d.approve) === 'boolean') g.approve = d.approve;
    if (Array.isArray(d && d.ro)) g.ro = d.ro.filter(n => g.members.indexOf(n) >= 0);
    if (Array.isArray(d && d.reqOk) || Array.isArray(d && d.reqNo)) {
      const ok = d.reqOk || [], no = d.reqNo || [];
      for (const n of ok) {
        if (g.members.indexOf(n) < 0 && g.members.length < 30) { g.members.push(n); g.joined = g.joined || {}; g.joined[n] = Date.now(); }
        g.reqs = (g.reqs || []).filter(x => x.user !== n);
      }
      for (const n of no) g.reqs = (g.reqs || []).filter(x => x.user !== n);
      saveDB();
      for (const n of g.members) { const r = roomOf(n); if (r) io.to(r).emit('group:update', pubGroup(g, n)); }
    }
    if (d && d.descKeys) {
      const dk = d.descKeys;
      for (const n of g.members) if (!okBlob(dk[n])) return cb && cb({ error: 'التشفير مش جاهز لـ ' + n });
      g.descKeys = {};
      for (const n of g.members) g.descKeys[n] = { ciphertext: dk[n].ciphertext, iv: dk[n].iv, by: me.username };
    }
    if (d && d.avatar === null) delete g.avatar;
    else if (d && d.avatar && typeof d.avatar.fid === 'string' && d.avatar.fid.length < 80 && typeof d.avatar.k === 'string' && d.avatar.k.length < 120 && typeof d.avatar.iv === 'string' && d.avatar.iv.length < 40) g.avatar = { fid: d.avatar.fid, k: d.avatar.k, iv: d.avatar.iv, mime: String(d.avatar.mime || 'image/jpeg').slice(0, 60) };
    saveDB();
    emitGroup(g, 'group:update');
    cb && cb({ ok: true, group: pubGroup(g, me.username) });
  });
  socket.on('group:fixkeys', (d, cb) => {
    if (!needAuth(cb)) return;
    const g = adminOf(d && d.gid, cb); if (!g) return;
    let changed = false;
    const nk = (d && d.nameKeys) || {};
    g.nameKeys = g.nameKeys || {};
    for (const n of g.members) if (!g.nameKeys[n] && okBlob(nk[n])) { g.nameKeys[n] = { ciphertext: nk[n].ciphertext, iv: nk[n].iv, by: me.username }; changed = true; }
    if (g.descKeys) { const dk = (d && d.descKeys) || {}; for (const n of g.members) if (!g.descKeys[n] && okBlob(dk[n])) { g.descKeys[n] = { ciphertext: dk[n].ciphertext, iv: dk[n].iv, by: me.username }; changed = true; } }
    if (changed) { saveDB(); emitGroup(g, 'group:update'); }
    cb && cb({ ok: true });
  });
  socket.on('group:invite', (d, cb) => {
    if (!needAuth(cb)) return;
    const g = db.groups.find(x => x.id === (d && d.gid));
    if (!g || g.members.indexOf(me.username) < 0) return cb && cb({ error: 'الجروب مش موجود' });
    if (d && d.reset) {
      if (gAdmins(g).indexOf(me.username) < 0) return cb && cb({ error: 'الأدمن بس يقدر يعمل كده' });
      g.invite = id() + id(); saveDB(); emitGroup(g, 'group:update');
    } else if (!g.invite) { g.invite = id() + id(); saveDB(); }
    cb && cb({ ok: true, token: g.invite });
  });
  socket.on('group:join', (d, cb) => {
    if (!needAuth(cb)) return;
    const g = db.groups.find(x => x.invite && x.invite === (d && d.token));
    if (!g) return cb && cb({ error: 'الرابط مش شغال أو اتلغى' });
    if (g.members.indexOf(me.username) >= 0) return cb && cb({ ok: true, group: pubGroup(g, me.username) });
    if (g.members.length >= 30) return cb && cb({ error: 'المجموعة وصلت للحد الأقصى (30 عضو)' });
    if (g.approve) {
      g.reqs = g.reqs || [];
      if (!g.reqs.some(x => x.user === me.username)) g.reqs.push({ user: me.username, ts: Date.now() });
      saveDB();
      for (const n of gAdmins(g)) { const r = roomOf(n); if (r) io.to(r).emit('group:req', { gid: g.id }); }
      return cb && cb({ error: 'الطلب اتبعت، مستني موافقة الأدمن' });
    }
    g.members.push(me.username); g.joined = g.joined || {}; g.joined[me.username] = Date.now();
    saveDB();
    for (const n of g.members) { const r = roomOf(n); if (r) io.to(r).emit(n === me.username ? 'group:new' : 'group:update', pubGroup(g, n)); }
    cb && cb({ ok: true, group: pubGroup(g, me.username) });
  });
  // ---------- مناسبات المجموعة (زي واتساب: مناسبة + تأكيد حضور) ----------
  socket.on('gev:list', (gid, cb) => {
    if (!needAuth(cb)) return;
    const g = db.groups.find(x => x.id === String(gid || ''));
    if (!g || g.members.indexOf(me.username) < 0) return cb && cb({ error: 'المجموعة مش موجودة' });
    const now = Date.now() - 3600 * 1000;
    cb && cb({ ok: true, events: (g.events || []).filter(e => e.ts >= now).sort((a, b) => a.ts - b.ts).map(e => ({ id: e.id, title: e.title, desc: e.desc || '', ts: e.ts, by: e.by, going: (e.going || []).slice() })) });
  });
  socket.on('gev:add', (d, cb) => {
    if (!needAuth(cb)) return;
    const g = db.groups.find(x => x.id === String((d && d.gid) || ''));
    if (!g || g.members.indexOf(me.username) < 0) return cb && cb({ error: 'المجموعة مش موجودة' });
    const title = String((d && d.title) || '').trim().slice(0, 120);
    const ts = Number(d && d.ts) || 0;
    if (!title) return cb && cb({ error: 'اكتب اسم المناسبة' });
    if (ts < Date.now() - 3600 * 1000) return cb && cb({ error: 'اختار وقت جاي' });
    g.events = g.events || [];
    if (g.events.length >= 50) return cb && cb({ error: 'المناسبات كتير' });
    const e = { id: id(), title, desc: String((d && d.desc) || '').slice(0, 300), ts, by: me.username, going: [me.username] };
    g.events.push(e); saveDB();
    for (const n of g.members) { const r = roomOf(n); if (r) io.to(r).emit('gev:update', { gid: g.id }); }
    cb && cb({ ok: true, id: e.id });
  });
  socket.on('gev:rsvp', (d, cb) => {
    if (!needAuth(cb)) return;
    const g = db.groups.find(x => x.id === String((d && d.gid) || ''));
    if (!g || g.members.indexOf(me.username) < 0) return cb && cb({ error: 'المجموعة مش موجودة' });
    const e = (g.events || []).find(x => x.id === String((d && d.id) || ''));
    if (!e) return cb && cb({ error: 'المناسبة مش موجودة' });
    e.going = e.going || [];
    const i = e.going.indexOf(me.username);
    if (d && d.on && i < 0) e.going.push(me.username);
    if (!(d && d.on) && i >= 0) e.going.splice(i, 1);
    saveDB();
    for (const n of g.members) { const r = roomOf(n); if (r) io.to(r).emit('gev:update', { gid: g.id }); }
    cb && cb({ ok: true, going: e.going.slice() });
  });
  socket.on('gev:del', (d, cb) => {
    if (!needAuth(cb)) return;
    const g = db.groups.find(x => x.id === String((d && d.gid) || ''));
    if (!g || g.members.indexOf(me.username) < 0) return cb && cb({ error: 'المجموعة مش موجودة' });
    const e = (g.events || []).find(x => x.id === String((d && d.id) || ''));
    if (!e) return cb && cb({ error: 'المناسبة مش موجودة' });
    if (e.by !== me.username && gAdmins(g).indexOf(me.username) < 0) return cb && cb({ error: 'اللي عملها أو الأدمن بس' });
    g.events = (g.events || []).filter(x => x.id !== e.id); saveDB();
    for (const n of g.members) { const r = roomOf(n); if (r) io.to(r).emit('gev:update', { gid: g.id }); }
    cb && cb({ ok: true });
  });
  socket.on('group:reqs', (gid, cb) => {
    if (!needAuth(cb)) return;
    const g = db.groups.find(x => x.id === String(gid || ''));
    if (!g || g.members.indexOf(me.username) < 0) return cb && cb({ error: 'المجموعة مش موجودة' });
    if (gAdmins(g).indexOf(me.username) < 0) return cb && cb({ error: 'الأدمن بس' });
    cb && cb({ ok: true, reqs: (g.reqs || []).map(x => x.user) });
  });
  socket.on('gmsg', (data, cb) => {
    if (!needAuth(cb)) return;
    const g = db.groups.find(x => x.id === (data && data.gid));
    if (!g || g.members.indexOf(me.username) < 0) return cb && cb({ error: 'الجروب مش موجود' });
    if ((g.ro || []).indexOf(me.username) >= 0) return cb && cb({ error: 'أنت عضو للقراءة بس في المجموعة دي' });
    if (g.onlyAdmins && gAdmins(g).indexOf(me.username) < 0) return cb && cb({ error: 'الأدمن بس يقدر يبعت في المجموعة دي' });
    const keys = cleanKeys(data && data.keys, g);
    if (!Object.keys(keys).length) return cb && cb({ error: 'رسالة غير صالحة' });
    const cidG = String((data && data.cid) || '').slice(0, 64);
    if (cidG) {
      const ex = db.messages.find(x => x.from === me.username && x.gid === g.id && x.cid === cidG);
      if (ex) return cb && cb({ ok: true, id: ex.id, ts: ex.ts, dup: true });
    }
    const m = { id: id(), gid: g.id, from: me.username, keys, ts: Date.now(), seq: (db.seq = (db.seq || 0) + 1), deleted: false };
    if (cidG) m.cid = cidG;
    if (data.fromDev) m.fromDev = String(data.fromDev).slice(0, 40);
    if (TTL_OK.indexOf(data.ttl) >= 0) m.exp = m.ts + data.ttl * 1000;
    db.messages.push(m); saveDB();
    for (const n of g.members) {
      if (n === me.username) continue;
      const k = keys[n]; if (!k || !k.ciphertext || !k.iv) continue;
      const tu = db.users.find(x => x.username === n);
      if (tu && (tu.blocked || []).indexOf(me.username) >= 0) continue;
      const r = roomOf(n); if (!r) continue;
      m.deliveredBy = m.deliveredBy || {}; m.deliveredBy[n] = Date.now();
      io.to(r).emit('gmsg', { id: m.id, gid: g.id, from: me.username, ts: m.ts, seq: m.seq, exp: m.exp || null, ciphertext: k.ciphertext, iv: k.iv, fromDev: m.fromDev || null, dev: k.dev || null });
      io.to('user:' + me.id).emit('gdeliver', { gid: g.id, ids: [m.id], by: n, at: m.deliveredBy[n] });
      sendPush(n, me.username, 'msg', 'g:' + g.id, 'g:' + g.id, m.id);
    }
    const km = keys[me.username];
    if (km && km.ciphertext) socket.to('user:' + me.id).emit('gmsg', { id: m.id, gid: g.id, from: me.username, ts: m.ts, seq: m.seq, exp: m.exp || null, ciphertext: km.ciphertext, iv: km.iv, fromDev: m.fromDev || null, dev: km.dev || null });
    cb && cb({ ok: true, id: m.id, ts: m.ts, seq: m.seq });
  });
  // v24: إيصالات القراءة في المجموعات لكل عضو لوحده (معلومات الرسالة زي واتساب)
  socket.on('gread', (gid, cb) => {
    if (!needAuth(cb)) return;
    const g = db.groups.find(x => x.id === gid);
    if (!g || g.members.indexOf(me.username) < 0) return cb && cb({ ok: false });
    // إيصالات القراءة: لو قافلها، بنعلّم "اتسلمت" بس ومش بنبعت "قرأ" لحد في المجموعة.
    const noRcpt = !!(me.priv && me.priv.receipts === false);
    const now = Date.now(); const bySender = {}; let changed = false;
    for (const m of db.messages) {
      if (m.gid !== gid || m.from === me.username || m.deleted) continue;
      m.deliveredBy = m.deliveredBy || {};
      if (!m.deliveredBy[me.username]) { m.deliveredBy[me.username] = now; changed = true; }
      m.readBy = m.readBy || {};
      if (!m.readBy[me.username]) { m.readBy[me.username] = now; changed = true; }
      if (noRcpt) { m.readHid = m.readHid || {}; if (!m.readHid[me.username]) { m.readHid[me.username] = 1; changed = true; } continue; }
      (bySender[m.from] = bySender[m.from] || []).push(m.id);
    }
    if (changed) saveDB();
    if (Object.keys(bySender).length) {
      for (const sender of Object.keys(bySender)) {
        const su = db.users.find(x => x.username === sender);
        if (su) io.to('user:' + su.id).emit('gread', { gid: gid, ids: bySender[sender], by: me.username, at: now });
      }
    }
    cb && cb({ ok: true });
  });
  socket.on('ghistory', (gid, cb) => {
    if (!needAuth(cb)) return;
    const g = db.groups.find(x => x.id === gid);
    if (!g || g.members.indexOf(me.username) < 0) return cb && cb([]);
    const jt = (g.joined && g.joined[me.username]) || 0;
    // العضو الجديد مبيشوفش الرسايل القديمة (ما اتشفرتلوش)
    // نفس فلتر البث المباشر بالظبط: بنخفي اللي اتبعت بعد الحظر بس، والتاريخ القديم بيفضل زي ما هو
    const gBlocked = (m) => {
      if (m.from === me.username) return false;
      const f = db.users.find(u => u.username === m.from); if (!f) return false;
      const s1 = (me.blockedAt || {})[m.from] || 0, s2 = (f.blockedAt || {})[me.username] || 0;
      return (s1 > 0 && m.ts >= s1) || (s2 > 0 && m.ts >= s2);
    };
    cb(db.messages.filter(m => m.gid === gid && ((m.keys && m.keys[me.username]) || (m.deleted && m.ts >= jt)) && !gBlocked(m)).map(m => {
      const k = m.keys && m.keys[me.username];
      return { id: m.id, gid: m.gid, from: m.from, ts: m.ts, seq: m.seq || 0, exp: m.exp || null, deleted: !!m.deleted, delBy: m.delBy || null, edited: !!m.edited, reactions: viewRx(m, me.username), readBy: hideRcpt(m, me.username), deliveredBy: m.deliveredBy || null,
               ciphertext: k ? k.ciphertext : null, iv: k ? k.iv : null, fromDev: m.fromDev || null, dev: (k && k.dev) || null };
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
      const tu = db.users.find(u => u.username === name);
      if (!tu || !okBlob(keys[name])) continue;
      if (name !== me.username && blockedEither(me, tu)) continue;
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
      if (!mine) { const own = db.users.find(u => u.username === s.user); if (!own || blockedEither(me, own)) continue; }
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
    if (!s || s.user === me.username) return;
    const own = db.users.find(x => x.username === s.user);
    if (own && blockedEither(me, own)) return;
    if ((!s.enc || (s.keys && s.keys[me.username])) && !s.views.includes(me.username)) {
      s.views.push(me.username); saveDB();
      if (own) io.to('user:' + own.id).emit('status:views', { id: s.id, by: me.username, at: Date.now(), count: s.views.length });
    }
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
    if (blockedEither(me, t)) return;   // محظور: مفيش رن ولا إشعار
    const call = { id: id(), from: me.username, to: t.username, type: data.type === 'video' ? 'video' : 'audio', status: 'ringing', ts: Date.now(), duration: 0, sdp: data.sdp, ice: [], app: !!data.app };
    db.calls.push(call); saveDB();
    io.to('user:' + t.id).emit('call:incoming', { id: call.id, from: me.username, type: call.type, sdp: data.sdp, app: !!data.app });
    socket.emit('call:ringing', { id: call.id });
    sendPush(t.username, me.username, 'call', null, me.username, call.id);
    // لو محدش رد خلال 45 ثانية: فايتة
    setTimeout(() => {
      if (call.status !== 'ringing') return;
      call.status = 'missed'; delete call.sdp; delete call.ice; saveDB();
      io.to('user:' + me.id).emit('call:end', { id: call.id, reason: 'missed' });
      io.to('user:' + t.id).emit('call:end', { id: call.id, reason: 'missed' });
      sendPush(t.username, me.username, 'missed', null, me.username, call.id);
    }, 45000);
  });
  const findCall = (cid) => db.calls.find(c => c.id === cid);
  socket.on('call:answer', (data) => {
    const c = findCall(data.id); if (!me || !c) return;
    if (c.to !== me.username) return;
    c.status = 'active'; c.startedAt = Date.now(); delete c.sdp; delete c.ice; saveDB();
    const o = db.users.find(x => x.username === c.from);
    if (o) io.to('user:' + o.id).emit('call:answer', { id: c.id, sdp: data.sdp, app: !!data.app });
  });
  socket.on('call:reneg', (data) => {
    const c = findCall(data && data.id); if (!me || !c || !data.sdp) return;
    if (c.status !== 'active') return;
    if (c.from !== me.username && c.to !== me.username) return;
    const other = db.users.find(x => x.username === (c.from === me.username ? c.to : c.from));
    if (other) io.to('user:' + other.id).emit('call:reneg', { id: c.id, sdp: data.sdp });
  });
  socket.on('call:reneg:answer', (data) => {
    const c = findCall(data && data.id); if (!me || !c || !data.sdp) return;
    if (c.from !== me.username && c.to !== me.username) return;
    const other = db.users.find(x => x.username === (c.from === me.username ? c.to : c.from));
    if (other) io.to('user:' + other.id).emit('call:reneg:answer', { id: c.id, sdp: data.sdp });
  });
  socket.on('call:ice', (data) => {
    const c = findCall(data && data.id); if (!me || !c) return;
    if (c.from !== me.username && c.to !== me.username) return;
    // لو المستلم لسه مفتحش التطبيق (إشعار)، بنحتفظ بمرشحات الاتصال ونديها له أول ما يدخل
    if (c.status === 'ringing' && c.from === me.username && data.candidate && (c.ice = c.ice || []).length < 60) c.ice.push(data.candidate);
    const other = db.users.find(x => x.username === (c.from === me.username ? c.to : c.from));
    if (other) io.to('user:' + other.id).emit('call:ice', { id: c.id, candidate: data.candidate });
  });
  // ---------- الانتظار: الطرف اللي حط التاني على hold بيبلّغه ----------
  socket.on('call:hold', (data) => {
    const c = findCall(data && data.id); if (!me || !c) return;
    if (c.from !== me.username && c.to !== me.username) return;
    const other = c.from === me.username ? c.to : c.from;
    const o = db.users.find(x => x.username === other);
    if (o) io.to('user:' + o.id).emit('call:held', { id: c.id, on: !!(data && data.on) });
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

  // بدء مكالمة جماعية في جروب
  // ---------- ربط جهاز جديد: نقل مفتاح التشفير مشفّر بمفتاح من الـ QR، والسيرفر مبيشوفش المفتاح ----------
  socket.on('link:new', (cb) => {
    if (!needAuth(cb)) return;
    const pid = id();
    links.set(pid, { pid, uid: me.id, exp: Date.now() + 180000, blob: null });
    cb && cb({ ok: true, pid, ttl: 180 });
  });
  socket.on('link:join', (d, cb) => {
    if (!needAuth(cb)) return;
    const L = links.get(d && d.pid);
    if (!L || L.exp < Date.now()) return cb && cb({ error: 'الكود انتهى، اعمل واحد جديد' });
    if (L.uid !== me.id) return cb && cb({ error: 'الكود مش لحسابك' });
    io.to('user:' + L.uid).emit('link:claim', { pid: L.pid, device: String((d && d.device) || '').slice(0, 40), pub: String((d && d.pub) || '').slice(0, 200) });
    cb && cb({ ok: true });
  });
  socket.on('link:push', (d, cb) => {
    if (!needAuth(cb)) return;
    const L = links.get(d && d.pid);
    if (!L || L.exp < Date.now()) return cb && cb({ error: 'الكود انتهى' });
    if (L.uid !== me.id) return cb && cb({ error: 'الكود مش لحسابك' });
    const blob = String((d && d.blob) || '');
    if (!blob || blob.length > 200000) return cb && cb({ error: 'حجم البيانات كبير' });
    L.blob = blob;
    io.to('user:' + L.uid).emit('link:blob', { pid: L.pid });
    cb && cb({ ok: true });
  });
  socket.on('link:pull', (d, cb) => {
    if (!needAuth(cb)) return;
    const L = links.get(d && d.pid);
    if (!L || L.exp < Date.now() || !L.blob) return cb && cb({ error: 'مفيش بيانات للربط' });
    if (L.uid !== me.id) return cb && cb({ error: 'الكود مش لحسابك' });
    const blob = L.blob; links.delete(L.pid);
    cb && cb({ ok: true, blob });
  });
  socket.on('link:cancel', (d, cb) => {
    if (!needAuth(cb)) return;
    const L = links.get(d && d.pid);
    if (L && L.uid === me.id) links.delete(d.pid);
    cb && cb({ ok: true });
  });
  socket.on('gcall:start', (data, cb) => {
    if (!needAuth(cb)) return;
    const g = db.groups.find(x => x.id === (data && data.gid));
    if (!g || g.members.indexOf(me.username) < 0) return cb && cb({ error: 'الجروب مش موجود' });
    if (g.members.length > 8) return cb && cb({ error: 'المكالمة الجماعية للجروبات الصغيرة (8 أعضاء كحد أقصى)' });
    const c = { id: id(), gid: g.id, type: (data && data.type) === 'video' ? 'video' : 'audio', parts: [me.username], ts: Date.now() };
    gcalls.set(c.id, c);
    for (const n of g.members) { if (n === me.username) continue; const r = roomOf(n); if (r) io.to(r).emit('gcall:ring', { id: c.id, gid: g.id, from: me.username, type: c.type }); }
    cb && cb({ ok: true, id: c.id });
  });
  socket.on('gcall:join', (cid, cb) => {
    if (!needAuth(cb)) return;
    const id0 = String(cid || '');
    const linkTok = id0.indexOf('link-') === 0 ? id0.slice(5) : '';
    let c = gcalls.get(id0);
    if (!c) {
      // رابط مكالمة: أول واحد يدخل بيعمل الغرفة، والباقي بينضم عليها (مفيش جروب ولا SFU)
      const l0 = linkTok && db.callLinks ? db.callLinks[linkTok] : null;
      if (!l0) return cb && cb({ error: 'المكالمة خلصت' });
      c = { id: id0, gid: id0, type: l0.type, parts: [me.username], ts: Date.now() };
      gcalls.set(id0, c);
      return cb && cb({ ok: true, id: c.id, type: c.type, peers: [] });
    }
    if (linkTok) {
      const l = db.callLinks ? db.callLinks[linkTok] : null;
      if (!l) return cb && cb({ error: 'الرابط مش صالح أو المكالمة خلصت' });
    } else {
      const g = db.groups.find(x => x.id === c.gid);
      if (!g || g.members.indexOf(me.username) < 0) return cb && cb({ error: 'مش عضو في الجروب' });
    }
    if (c.parts.indexOf(me.username) < 0) {
      if (c.parts.length >= LINK_MAX) return cb && cb({ error: 'المكالمة مليانة (٦ أفراد كحد أقصى على المكالمة المباشرة) — الأعداد الأكبر محتاجة LiveKit' });
      c.parts.push(me.username);
      for (const n of c.parts) { if (n === me.username) continue; const r = roomOf(n); if (r) io.to(r).emit('gcall:peer-joined', { id: c.id, user: me.username }); }
    }
    cb && cb({ ok: true, id: c.id, type: c.type, peers: c.parts.filter(n => n !== me.username) });
  });
  // الانضمام لرابط مكالمة على المسار المباشر (من غير SFU): الغرفة مفتاحية بالتوكن
  socket.on('gcall:linkjoin', (d, cb) => {
    if (!needAuth(cb)) return;
    const tok = String((d && d.token) || '');
    const l = db.callLinks ? db.callLinks[tok] : null;
    if (!l) return cb && cb({ error: 'الرابط مش صالح أو المكالمة خلصت' });
    const cid = 'link-' + tok;
    let c = gcalls.get(cid);
    if (!c) { c = { id: cid, gid: cid, type: l.type, parts: [me.username], ts: Date.now() }; gcalls.set(cid, c); }
    else if (c.parts.indexOf(me.username) < 0) {
      if (c.parts.length >= LINK_MAX) return cb && cb({ error: 'المكالمة مليانة (٦ أفراد كحد أقصى على المكالمة المباشرة) — الأعداد الأكبر محتاجة LiveKit' });
      c.parts.push(me.username);
      for (const n of c.parts) { if (n === me.username) continue; const r = roomOf(n); if (r) io.to(r).emit('gcall:peer-joined', { id: cid, user: me.username }); }
    }
    cb && cb({ ok: true, id: cid, type: c.type, peers: c.parts.filter(n => n !== me.username) });
  });
  // تمرير إشارات WebRTC بين عضوين في المكالمة
  socket.on('gcall:signal', (data) => {
    if (!me || !data) return;
    const c = gcalls.get(data.id);
    if (!c || c.parts.indexOf(me.username) < 0 || c.parts.indexOf(data.to) < 0) return;
    const r = roomOf(data.to); if (r) io.to(r).emit('gcall:signal', { id: data.id, from: me.username, data: data.data });
  });
  socket.on('gcall:leave', (cid) => {
    if (!me) return;
    const c = gcalls.get(cid); if (!c) return;
    const i = c.parts.indexOf(me.username);
    if (i < 0) return;
    c.parts.splice(i, 1);
    for (const n of c.parts) { const r = roomOf(n); if (r) io.to(r).emit('gcall:peer-left', { id: c.id, user: me.username }); }
    if (!c.parts.length) gcalls.delete(cid);
  });
  socket.on('gcall:decline', (cid) => {
    if (!me) return;
    const c = gcalls.get(cid); if (!c) return;
    for (const n of c.parts) { const r = roomOf(n); if (r) io.to(r).emit('gcall:declined', { id: c.id, user: me.username }); }
  });

  socket.on('disconnect', () => {
    if (me && online.get(me.id) === socket.id) {
      online.delete(me.id);
      me.lastSeen = Date.now(); saveDB();
      // خروج من أي مكالمة جماعية لسه فيها
      for (const c of Array.from(gcalls.values())) {
        const i = c.parts.indexOf(me.username);
        if (i >= 0) {
          c.parts.splice(i, 1);
          for (const n of c.parts) { const r = roomOf(n); if (r) io.to(r).emit('gcall:peer-left', { id: c.id, user: me.username }); }
          if (!c.parts.length) gcalls.delete(c.id);
        }
      }
      broadcastPresence();
    }
  });
});

loadDB().then(initFiles).then(initPush).then(() => server.listen(PORT, () => console.log('واصل شغال على http://localhost:' + PORT)))
  .catch(e => { console.error('تعذر الاتصال بقاعدة البيانات:', e.message); process.exit(1); });
