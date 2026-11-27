// =====================================================================
//  Trade Copier Server
//
//  Plain Node, zero npm dependencies. Sits behind Caddy, which handles
//  HTTPS and renews the certificate on its own.
//
//  Trading endpoints (used by NinjaTrader)
//    POST /v1/enroll   code + machineId        -> issues a token
//    POST /v1/state    Bearer <leader token>   -> publish a snapshot
//    GET  /v1/stream   Bearer <follower token> -> long-poll for snapshots
//
//  Admin panel (used by a browser)
//    GET  /admin                 the control panel
//    POST /admin/api/setup       set the password on first run
//    POST /admin/api/login       sign in
//    GET  /admin/api/state       everything the panel renders
//    POST /admin/api/invite      mint a one-time code
//    POST /admin/api/revoke      cut someone off
//    POST /admin/api/halt        stop everyone / resume
//
//  Everything published is a FULL position snapshot, so a missed poll
//  costs nothing: the next one puts the follower right again.
//
//  Stream frame:  seq|stamped|payload|leaderAgeMs
//    seq        - clock-based, so it keeps rising across server restarts
//    leaderAge  - ms since the leader last reported; followers hold when
//                 this is large instead of acting on a stale snapshot
// =====================================================================

const http   = require('http');
const fs     = require('fs');
const path   = require('path');
const crypto = require('crypto');

const DIR        = __dirname;
const DATA_DIR   = process.env.DATA_DIR || DIR;   // a mounted volume in production
const DATA_FILE  = path.join(DATA_DIR, 'data.json');
const ADMIN_HTML = path.join(DIR, 'admin.html');
const PORT       = process.env.PORT || 8080;
const POLL_MS    = parseInt(process.env.POLL_MS || '20000', 10);  // poll hold time

let db = { invites: {}, members: {}, admin: null };
if (fs.existsSync(DATA_FILE)) db = { ...db, ...JSON.parse(fs.readFileSync(DATA_FILE, 'utf8')) };

fs.mkdirSync(DATA_DIR, { recursive: true });
const save = () => fs.writeFileSync(DATA_FILE, JSON.stringify(db, null, 2));
const log  = (...a) => console.log(new Date().toISOString(), ...a);

// ---------------------------------------------------------------- state

// seq must keep rising ACROSS RESTARTS. It used to start at 0 on every boot,
// so a follower that had seen seq 57 before a restart would never be answered
// again (the server only speaks when seq > since) and would silently miss
// every change, including "leader went flat". A millisecond clock is always
// larger than anything handed out before it.
let seq           = 0;      // bumped only when what followers should see changes
let leaderPayload = '';     // what the active leader holds (what followers copy)
let broadcast     = '';     // what followers are actually told (empty while halted)
let stamped       = Date.now();
let halted        = false;
let waiters       = [];     // parked follower responses
const live        = {};     // what each follower last reported about itself (not saved)

// Several leaders may be connected; one leads at a time. The first leader to
// open a position (or place a pending order) is the active one until they are
// flat again. Another leader's trades are not copied meanwhile, and a leader
// who was already in a trade when the active one finished is not joined late.
const leaders  = {};        // name -> { payload, seen, since, noted }
let   owner    = null;      // the active leader's name
let   released = 0;         // when the last active leader went flat

// Leader liveness. The leader posts every 5s whether or not anything changed.
// If that stops, whatever we last heard is stale: a follower that connects
// later must NOT act on it, or it opens a trade nobody is watching.
const LEADER_STALE_MS = parseInt(process.env.LEADER_STALE_MS || '45000', 10);
let leaderStale = true;

// Age of the active leader's last report; with nobody active, of the most
// recent report from any leader. -1 until a leader has ever reported.
function leaderAge() {
  const now = Date.now();
  if (owner && leaders[owner]) return now - leaders[owner].seen;
  let best = -1;
  for (const L of Object.values(leaders))
    if (L.seen && (best < 0 || now - L.seen < best)) best = now - L.seen;
  return best;
}

// Works out who leads and returns what followers should copy.
function effective() {
  const now = Date.now();
  if (owner && (!leaders[owner] || leaders[owner].payload === '')) {
    log('LEADER', owner, 'is flat - no active leader');
    owner = null;
    released = now;
  }
  if (!owner) {
    const cand = Object.keys(leaders)
      .filter((n) => leaders[n].payload !== '' && now - leaders[n].seen <= LEADER_STALE_MS && leaders[n].since >= released)
      .sort((a, b) => leaders[a].since - leaders[b].since)[0];
    if (cand) { owner = cand; log('LEADER', cand, 'is now the active leader'); }
  }
  return owner ? leaders[owner].payload : '';
}
const nextSeq   = () => { seq = Math.max(seq + 1, Date.now()); return seq; };

// Wire format, one line:  seq|stamped|payload|leaderAgeMs
// Followers older than 2.2 read only the first three fields and ignore the rest.
const frame = () => `${seq}|${stamped}|${broadcast}|${leaderAge()}`;

function publish(next, force) {
  if (next === broadcast && !force) { stamped = Date.now(); return; }

  if (next !== broadcast) log('STATE', next || '(flat)');
  nextSeq();
  broadcast = next;
  stamped = Date.now();

  const body = frame();
  const flush = waiters;
  waiters = [];
  for (const w of flush) { try { send(w.res, 200, body); } catch (e) {} }
}

// Watchdog: when the leader goes quiet, wake every parked follower with the
// same payload but a large leaderAge so they switch to "hold".
setInterval(() => {
  if (!leaderStale && leaderAge() > LEADER_STALE_MS) {
    leaderStale = true;
    log('LEADER offline - followers told to hold');
    publish(broadcast, true);
  }
}, 5000).unref();

// ---------------------------------------------------------------- utils

function send(res, code, body, type) {
  res.writeHead(code, { 'Content-Type': type || 'text/plain; charset=utf-8', 'Cache-Control': 'no-store' });
  res.end(body);
}

const json = (res, code, obj) => send(res, code, JSON.stringify(obj), 'application/json');

function safeEqual(a, b) {
  if (typeof a !== 'string' || typeof b !== 'string') return false;
  const A = Buffer.from(a), B = Buffer.from(b);
  return A.length === B.length && crypto.timingSafeEqual(A, B);
}

function bearer(req) {
  const h = req.headers['authorization'] || '';
  return h.startsWith('Bearer ') ? h.slice(7).trim() : null;
}

function memberFor(token) {
  if (!token) return null;
  for (const name of Object.keys(db.members))
    if (safeEqual(db.members[name].token, token)) return { name, ...db.members[name] };
  return null;
}

function readBody(req) {
  return new Promise((resolve, reject) => {
    let b = '';
    req.on('data', (c) => { b += c; if (b.length > 32768) { reject(new Error('too large')); req.destroy(); } });
    req.on('end', () => resolve(b));
    req.on('error', reject);
  });
}

// Human-friendly codes. No O/0/I/1, because these get read out loud.
function makeCode() {
  const A = 'ABCDEFGHJKLMNPQRSTUVWXYZ23456789';
  let out = '';
  for (let i = 0; i < 12; i++) { if (i && i % 4 === 0) out += '-'; out += A[crypto.randomInt(A.length)]; }
  return out;
}

// ---------------------------------------------------------------- admin auth

const sessions = new Map();               // token -> expiry
const SESSION_MS = 12 * 60 * 60 * 1000;
let failures = 0, lockedUntil = 0;

const hash  = (pw, salt) => crypto.scryptSync(pw, salt, 64).toString('hex');
const cookieOf = (req) => (req.headers.cookie || '').split(';')
  .map(s => s.trim().split('=')).find(p => p[0] === 'sid')?.[1] || null;

function signedIn(req) {
  const sid = cookieOf(req);
  if (!sid) return false;
  const exp = sessions.get(sid);
  if (!exp) return false;
  if (exp < Date.now()) { sessions.delete(sid); return false; }
  return true;
}

function startSession(res) {
  const sid = crypto.randomBytes(32).toString('hex');
  sessions.set(sid, Date.now() + SESSION_MS);
  res.setHeader('Set-Cookie', `sid=${sid}; HttpOnly; Secure; SameSite=Strict; Path=/; Max-Age=${SESSION_MS / 1000}`);
  return sid;
}

// ---------------------------------------------------------------- routes

const server = http.createServer(async (req, res) => {
  const url = new URL(req.url, 'http://localhost');
  const p   = url.pathname;

  try {
    if (p === '/v1/health') return send(res, 200, 'ok');

    // ======================= NinjaTrader =======================

    if (p === '/v1/enroll' && req.method === 'POST') {
      const body = new URLSearchParams(await readBody(req));
      const code = (body.get('code') || '').trim().toUpperCase();
      const mid  = (body.get('machineId') || '').trim();

      const inv = db.invites[code];
      if (!inv) return send(res, 403, 'error|Invite code not recognised.');
      if (!mid) return send(res, 400, 'error|Missing machine id.');

      if (inv.used && inv.machineId !== mid)
        return send(res, 403, 'error|This code was already used on another computer.');

      if (!inv.used) {
        inv.used = true; inv.machineId = mid; inv.enrolled = Date.now();
        db.members[inv.name] = { token: inv.token, machineId: mid, role: inv.role, enrolled: Date.now() };
        save();
        log('ENROLLED', inv.name, inv.role);
      }
      return send(res, 200, `ok|${inv.token}|${inv.name}|${inv.role}`);
    }

    if (p === '/v1/state' && req.method === 'POST') {
      const m = memberFor(bearer(req));
      if (!m || m.role !== 'leader') return send(res, 401, 'error|Not authorised.');

      const next = new URLSearchParams(await readBody(req)).get('payload') || '';
      const L = leaders[m.name] || (leaders[m.name] = { payload: '', seen: 0, since: 0, noted: false });
      if (next !== '' && L.payload === '') L.since = Date.now();
      if (next === '') L.noted = false;
      L.payload = next;
      L.seen = Date.now();
      db.members[m.name].lastSeen = Date.now();

      const eff = effective();
      leaderPayload = eff;

      if (owner && owner !== m.name && next !== '' && !L.noted) {
        L.noted = true;
        log('LEADER', m.name, 'is trading but', owner, 'is the active leader - not copied');
      }

      const age = leaderAge();
      if (leaderStale && age >= 0 && age <= LEADER_STALE_MS) {
        // Back from a gap. Force a frame so followers that were holding
        // get a fresh leaderAge and resume.
        leaderStale = false;
        log('LEADER online');
        publish(halted ? '' : eff, true);
      } else if (!leaderStale && !halted) {
        publish(eff);
      }
      return send(res, 200, `ok|${seq}`);
    }

    if (p === '/v1/stream' && req.method === 'GET') {
      const m = memberFor(bearer(req));
      if (!m || m.role !== 'follower') return send(res, 401, 'error|Not authorised.');

      // Followers report their own sizing so the panel can show it.
      const mult = url.searchParams.get('mult');
      const cap  = url.searchParams.get('cap');
      db.members[m.name].lastSeen = Date.now();
      if (mult && cap) db.members[m.name].size = `${mult}x, max ${cap}`;

      // Add-on 2.3+ also reports its account, balance and what it is doing,
      // so the panel can show it per follower. Kept in memory only.
      if (url.searchParams.get('v') !== null) {
        const info = live[m.name] || (live[m.name] = {});
        const before = `${info.v}|${info.acct}|${info.conn}|${info.why}`;
        for (const [k, max] of [['v', 12], ['acct', 48], ['conn', 24], ['pos', 160], ['st', 160], ['why', 240],
                                ['bal', 20], ['net', 20], ['day', 20], ['open', 20]])
          info[k] = (url.searchParams.get(k) || '').slice(0, max);
        const after = `${info.v}|${info.acct}|${info.conn}|${info.why}`;
        if (after !== before)
          log('FOLLOWER', m.name, `v${info.v}`, `account=${info.acct}`, `broker=${info.conn}`, info.why ? `PROBLEM: ${info.why}` : 'ok');
      }

      const since = parseInt(url.searchParams.get('since') || '-1', 10);

      // seq 0 means nothing has ever been published. Park rather than send an
      // empty snapshot, which a follower would read as "go flat".
      if (seq > 0 && seq > since) return send(res, 200, frame());

      const waiter = { res };
      waiters.push(waiter);
      const timer = setTimeout(() => {
        waiters = waiters.filter(w => w !== waiter);
        try { send(res, 204, ''); } catch (e) {}
      }, POLL_MS);
      res.on('close', () => { clearTimeout(timer); waiters = waiters.filter(w => w !== waiter); });
      return;
    }

    // ========================= admin ==========================

    if (p === '/admin' || p === '/admin/')
      return send(res, 200, fs.readFileSync(ADMIN_HTML, 'utf8'), 'text/html; charset=utf-8');

    if (p === '/admin/api/hello')
      return json(res, 200, { needsSetup: !db.admin, signedIn: signedIn(req) });

    if (p === '/admin/api/setup' && req.method === 'POST') {
      if (db.admin) return json(res, 403, { error: 'A password is already set.' });

      const { password } = JSON.parse(await readBody(req) || '{}');
      if (!password || password.length < 10)
        return json(res, 400, { error: 'Use at least 10 characters.' });

      const salt = crypto.randomBytes(16).toString('hex');
      db.admin = { salt, hash: hash(password, salt) };
      save();
      startSession(res);
      log('ADMIN password set');
      return json(res, 200, { ok: true });
    }

    if (p === '/admin/api/login' && req.method === 'POST') {
      if (Date.now() < lockedUntil)
        return json(res, 429, { error: 'Too many attempts. Wait a minute.' });
      if (!db.admin) return json(res, 400, { error: 'No password set yet.' });

      const { password } = JSON.parse(await readBody(req) || '{}');
      if (!password || !safeEqual(hash(password, db.admin.salt), db.admin.hash)) {
        if (++failures >= 5) { lockedUntil = Date.now() + 60000; failures = 0; }
        return json(res, 401, { error: 'Wrong password.' });
      }

      failures = 0;
      startSession(res);
      return json(res, 200, { ok: true });
    }

    if (p.startsWith('/admin/api/')) {
      if (p === '/admin/api/logout') {
        const sid = cookieOf(req);
        if (sid) sessions.delete(sid);
        return json(res, 200, { ok: true });
      }

      if (!signedIn(req)) return json(res, 401, { error: 'Sign in again.' });
      const now = Date.now();

      if (p === '/admin/api/state') {
        const members = Object.keys(db.members).map((name) => {
          const m = db.members[name];
          return {
            name, role: m.role, size: m.size || null, enrolled: !!m.enrolled,
            info: m.role === 'leader' ? null : (live[name] || null),
            lead: m.role !== 'leader' ? null : {
              active: owner === name,
              payload: leaders[name] ? leaders[name].payload : '',
            },
            seen: m.lastSeen ? Math.round((now - m.lastSeen) / 1000) : -1,
          };
        });

        // Invites that nobody has redeemed yet still belong in the roster.
        for (const inv of Object.values(db.invites))
          if (!inv.used && !db.members[inv.name])
            members.push({ name: inv.name, role: inv.role, size: null, enrolled: false, seen: -1 });

        return json(res, 200, { payload: leaderPayload, halted, seq, members, leaderAge: leaderAge(), leaderStale });
      }

      if (p === '/admin/api/invite' && req.method === 'POST') {
        const { name, role } = JSON.parse(await readBody(req) || '{}');
        const clean = String(name || '').trim().slice(0, 20);
        if (!clean) return json(res, 400, { error: 'Give them a name.' });
        if (db.members[clean]) return json(res, 400, { error: 'That name is already taken.' });

        const code = makeCode();
        db.invites[code] = {
          name: clean,
          role: role === 'leader' ? 'leader' : 'follower',
          token: crypto.randomBytes(32).toString('hex'),
          used: false, created: now,
        };
        save();
        log('INVITE', clean, db.invites[code].role);
        return json(res, 200, { code, name: clean });
      }

      if (p === '/admin/api/revoke' && req.method === 'POST') {
        const { name } = JSON.parse(await readBody(req) || '{}');
        delete db.members[name];
        delete leaders[name];
        delete live[name];
        for (const [c, i] of Object.entries(db.invites)) if (i.name === name) delete db.invites[c];
        save();
        log('REVOKED', name);
        leaderPayload = effective();
        if (!halted) publish(leaderPayload);
        return json(res, 200, { ok: true });
      }

      if (p === '/admin/api/halt' && req.method === 'POST') {
        const { halt } = JSON.parse(await readBody(req) || '{}');
        halted = !!halt;
        log(halted ? 'HALT - flattening everyone' : 'RESUME');

        // Halting publishes an empty snapshot, which every follower reads as
        // "go flat". Resuming publishes whatever the leader holds right now.
        publish(halted ? '' : leaderPayload);
        return json(res, 200, { ok: true, halted });
      }

      return json(res, 404, { error: 'Not found.' });
    }

    send(res, 404, 'error|Not found.');
  } catch (err) {
    log('ERR', err.message);
    try { send(res, 500, 'error|Server error.'); } catch (e) {}
  }
});

// Long polls must outlive the default socket timeouts.
server.headersTimeout = 0;
server.requestTimeout = 0;
server.setTimeout(0);

server.listen(PORT, '0.0.0.0', () => log('Copier server listening on ' + PORT + '  data=' + DATA_DIR));
