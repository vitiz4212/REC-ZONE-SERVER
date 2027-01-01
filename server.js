'use strict';
// REC / ZONE unified server: account API + WebSocket matchmaking + admin API.
const http = require('http');
const fs = require('fs');
const path = require('path');
const crypto = require('crypto');
const WebSocket = require('ws');
const jwt = require('jsonwebtoken');
const bcrypt = require('bcryptjs');
const { Pool } = require('pg');

const PORT = Number(process.env.PORT || 10000);
const JWT_SECRET = process.env.JWT_SECRET;
const ADMIN_USERNAME = process.env.ADMIN_USERNAME || 'admin';
const ADMIN_PASSWORD = process.env.ADMIN_PASSWORD;
const DATABASE_URL = process.env.DATABASE_URL;
if (!JWT_SECRET || JWT_SECRET.length < 32) throw new Error('Set JWT_SECRET to a random secret of at least 32 characters');
if (!DATABASE_URL) throw new Error('DATABASE_URL is required (PostgreSQL)');
if (!ADMIN_PASSWORD || ADMIN_PASSWORD.length < 6) throw new Error('Set ADMIN_PASSWORD (at least 6 characters) in Render Environment');

const adminLoginAttempts = new Map(); // per-IP login throttling
const pool = new Pool({ connectionString: DATABASE_URL, ssl: process.env.PGSSLMODE === 'disable' ? false : { rejectUnauthorized: false }, max: 8, idleTimeoutMillis: 10000, connectionTimeoutMillis: 8000 });
const send = (res, status, data, extra = {}) => { res.writeHead(status, { 'content-type': 'application/json; charset=utf-8', 'cache-control': 'no-store', ...extra }); res.end(JSON.stringify(data)); };
const readBody = req => new Promise((resolve, reject) => { let raw = ''; req.on('data', c => { raw += c; if (raw.length > 160000) { reject(new Error('BODY_TOO_LARGE')); req.destroy(); } }); req.on('end', () => { try { resolve(JSON.parse(raw || '{}')); } catch { reject(new Error('BAD_JSON')); } }); });
const userToken = u => jwt.sign({ nickname: u.nickname }, JWT_SECRET, { subject: String(u.id), issuer: 'rec-zone-auth', audience: 'rec-zone-game', expiresIn: '30d' });
const adminToken = (id, role, permissions = []) => jwt.sign({ role, permissions }, JWT_SECRET, { subject: String(id), issuer: 'rec-zone-admin', audience: 'rec-zone-admin-api', expiresIn: '2h' });
const bearer = req => String(req.headers.authorization || '').startsWith('Bearer ') ? String(req.headers.authorization).slice(7) : '';
async function requireAdmin(req, res) {
  try {
    const d = jwt.verify(bearer(req), JWT_SECRET, { issuer: 'rec-zone-admin', audience: 'rec-zone-admin-api' });
    if (!['owner', 'admin'].includes(d.role)) throw new Error('role');
    if (d.role === 'admin') {
      const q = await pool.query('SELECT id, username, permissions, active FROM admin_users WHERE id=$1', [d.sub]);
      if (!q.rowCount || !q.rows[0].active) throw new Error('disabled');
      d.permissions = q.rows[0].permissions || [];
      d.username = q.rows[0].username;
    } else { d.username = ADMIN_USERNAME; d.permissions = ['*']; }
    req.admin = d;
    return true;
  } catch {
    send(res, 401, { error: 'ADMIN_AUTH_REQUIRED' });
    return false;
  }
}
function canAdmin(req, permission) {
  return req.admin?.role === 'owner' || (req.admin?.permissions || []).includes('*') || (req.admin?.permissions || []).includes(permission) || (permission === 'players.read' && (req.admin?.permissions || []).includes('players.manage'));
}
async function auditAdmin(req, action, target = null, details = {}) {
  try { await pool.query('INSERT INTO admin_audit(admin_id, admin_name, action, target, details) VALUES($1,$2,$3,$4,$5::jsonb)', [req.admin?.sub || 'owner', req.admin?.username || 'owner', action, target, JSON.stringify(details)]); } catch (e) { console.error('[ADMIN AUDIT]', e.message); }
}
async function initDb() {
  await pool.query(`CREATE TABLE IF NOT EXISTS accounts (
    id UUID PRIMARY KEY, nickname VARCHAR(20) NOT NULL, nickname_lower VARCHAR(20) NOT NULL UNIQUE,
    password_hash TEXT NOT NULL, created_at TIMESTAMPTZ NOT NULL DEFAULT NOW()
  )`);
  await pool.query('ALTER TABLE accounts ADD COLUMN IF NOT EXISTS balance BIGINT NOT NULL DEFAULT 0');
  await pool.query(`CREATE TABLE IF NOT EXISTS player_stashes (
    account_id UUID PRIMARY KEY REFERENCES accounts(id) ON DELETE CASCADE,
    payload JSONB NOT NULL DEFAULT '{}'::jsonb,
    updated_at TIMESTAMPTZ NOT NULL DEFAULT NOW()
  )`);
  await pool.query('ALTER TABLE accounts ADD COLUMN IF NOT EXISTS banned_until TIMESTAMPTZ NULL');
  await pool.query('ALTER TABLE accounts ADD COLUMN IF NOT EXISTS ban_reason TEXT NULL');
  await pool.query('ALTER TABLE accounts ADD COLUMN IF NOT EXISTS level INTEGER NOT NULL DEFAULT 1');
  await pool.query('ALTER TABLE accounts ADD COLUMN IF NOT EXISTS xp BIGINT NOT NULL DEFAULT 0');
  await pool.query('ALTER TABLE accounts ADD COLUMN IF NOT EXISTS verified BOOLEAN NOT NULL DEFAULT FALSE');
  await pool.query("ALTER TABLE accounts ADD COLUMN IF NOT EXISTS medals JSONB NOT NULL DEFAULT '[]'::jsonb");
  await pool.query('CREATE INDEX IF NOT EXISTS accounts_created_at_idx ON accounts(created_at DESC)');
  await pool.query(`CREATE TABLE IF NOT EXISTS admin_users (
    id UUID PRIMARY KEY, username VARCHAR(32) NOT NULL UNIQUE,
    password_hash TEXT NOT NULL, permissions JSONB NOT NULL DEFAULT '[]'::jsonb,
    active BOOLEAN NOT NULL DEFAULT TRUE, created_at TIMESTAMPTZ NOT NULL DEFAULT NOW()
  )`);
  await pool.query(`CREATE TABLE IF NOT EXISTS admin_audit (
    id BIGSERIAL PRIMARY KEY, admin_id TEXT NOT NULL, admin_name TEXT NOT NULL,
    action TEXT NOT NULL, target TEXT NULL, details JSONB NOT NULL DEFAULT '{}'::jsonb,
    created_at TIMESTAMPTZ NOT NULL DEFAULT NOW()
  )`);
}

// Matchmaking and WebSocket state.
const MAX_PLAYERS = 4, SEARCH_TIME_MS = 10000, TICK_MS = 100;
const queues = { forest: [], port: [] }, rooms = new Map(), socketsByAccount = new Map(), disconnectedSessions = new Map();
let nextPlayerId = 1, nextRoomId = 1;
function wsSend(ws, obj) { if (ws.readyState === WebSocket.OPEN) ws.send(JSON.stringify(obj)); }
function broadcast(room, obj, except = null) { const s = JSON.stringify(obj); for (const m of room.members) if (m !== except && m.readyState === WebSocket.OPEN) m.send(s); }
function queueUpdate(map) { const q = queues[map], wait = q.length ? Math.max(0, SEARCH_TIME_MS - (Date.now() - q[0].joinedAt)) : SEARCH_TIME_MS; for (const p of q) wsSend(p.ws, { type: 'queue_update', count: q.length, max: MAX_PLAYERS, map, wait_ms: wait }); }
function leave(ws) { if (ws.room) { const r = ws.room; ws.room = null; r.members.delete(ws); broadcast(r, { type: 'player_left', from: ws.playerId }); if (!r.members.size && ![...disconnectedSessions.values()].some(s => s.room === r)) rooms.delete(r.id); } if (ws.queueMap) { const m = ws.queueMap; queues[m] = queues[m].filter(p => p.ws !== ws); ws.queueMap = null; queueUpdate(m); } }
const rand = (a, b) => a + Math.random() * (b - a);
function createBots(room, count) {
  const bounds = room.map === 'port'
    ? { minX: -112, maxX: 345, minZ: -230, maxZ: 235 }
    : { minX: -450, maxX: 450, minZ: -450, maxZ: 450 };
  for (let i = 0; i < count; i++) {
    const id = -(i + 1), x = rand(bounds.minX, bounds.maxX), z = rand(bounds.minZ, bounds.maxZ);
    room.bots.set(id, {
      id, nick: `Бот_${i + 1}`, faction: i % 3 === 0 ? 'raider' : 'scav',
      x, z, yaw: 0, hp: i % 3 === 0 ? 145 : 100, fire: rand(.8, 2),
      wanderX: rand(bounds.minX, bounds.maxX), wanderZ: rand(bounds.minZ, bounds.maxZ),
      targetLoot: null, lootThink: rand(.2, 1.2), weapon: 'ak74m', alive: true, bounds
    });
  }
}
function startMatch(map) {
  const q = queues[map]; if (!q.length) return;
  const players = q.splice(0, MAX_PLAYERS);
  const matchId = `${Date.now().toString(36)}-${nextRoomId}`;
  const seed = Math.floor(Math.random() * 2e9) + 1;
  const weatherSet = ['sunset', 'clear', 'overcast', 'rain'];
  const weather = weatherSet[seed % weatherSet.length];
  const room = { id: String(nextRoomId++), matchId, map, seed, weather, members: new Set(), bots: new Map(), lootTaken: new Set(), lootItems: new Map(), lootRegistered: false, botsRegistered: false, lastTick: Date.now() };
  rooms.set(room.id, room);
  const squadBots = Math.max(0, MAX_PLAYERS - players.length);
  createBots(room, map === 'port' ? 16 : 12);
  const roster = players.map((p, i) => ({ id: p.id, nick: p.nickname, slot: i + 1 }));
  players.forEach((p, i) => {
    p.ws.queueMap = null; p.ws.room = room; p.ws.playerId = p.id; p.ws.slot = i + 1; room.members.add(p.ws);
    wsSend(p.ws, {
      type: 'match_start', matchId, roomId: room.id,
      composition: [...roster, ...[...room.bots.values()].slice(0, squadBots).map((b, j) => ({ id: b.id, nickname: b.nick, slot: players.length + j + 1, type: 'bot' }))],
      bots: squadBots, map, weather, you: p.id, slot: i + 1, seed,
      players: [...roster, ...[...room.bots.values()].map(b => ({ id: b.id, nick: b.nick, slot: -b.id, type: 'bot' }))]
    });
  });
  console.log(`[MATCH] ${matchId} map=${map} weather=${weather} real=${players.length} bots=${room.bots.size}`);
}
function tickRoom(room, dt) {
  const live = [...room.members].filter(w => w.readyState === WebSocket.OPEN && w.position);
  for (const b of room.bots.values()) {
    if (!b.alive) continue;
    b.px = b.x; b.pz = b.z;
    let target = null, best = 36;
    // Игрок обнаруживается только в пределах радиуса; дальние координаты не ведут бота.
    for (const w of live) {
      const p = w.position, d = Math.hypot(p.x - b.x, p.z - b.z);
      if (d < best) { best = d; target = w; }
    }
    if (target) {
      const dx = target.position.x - b.x, dz = target.position.z - b.z;
      b.yaw = Math.atan2(-dx, -dz);
      if (best > 8) { b.x += dx / best * 2.7 * dt; b.z += dz / best * 2.7 * dt; }
      else {
        b.fire -= dt;
        if (b.fire <= 0) { b.fire = rand(1.2, 2.1);
          const oy = 1.4, ty = (target.position.y || 0) + 1.2;
          const len = Math.hypot(dx, ty - oy, dz) || 1;
          broadcast(room, { type: 'bot_shot', id: b.id, o: [b.x, oy, b.z], d: [dx / len, (ty - oy) / len, dz / len], w: b.weapon });
          // не каждый выстрел попадает
          if (Math.random() < 0.65) wsSend(target, { type: 'damage', from: b.id, dmg: rand(5, 9), bot: true }); }
      }
      b.targetLoot = null;
    } else {
      b.lootThink -= dt;
      if (b.targetLoot == null || !room.lootItems.has(b.targetLoot) || b.lootThink <= 0) {
        b.lootThink = rand(1.0, 2.5);
        let nearest = null, nearestD = 95;
        for (const [idx, item] of room.lootItems) {
          if (room.lootTaken.has(idx)) continue;
          const d = Math.hypot(item.x - b.x, item.z - b.z);
          if (d < nearestD) { nearestD = d; nearest = idx; }
        }
        b.targetLoot = nearest;
      }
      const loot = b.targetLoot == null ? null : room.lootItems.get(b.targetLoot);
      if (loot) {
        const dx = loot.x - b.x, dz = loot.z - b.z, d = Math.hypot(dx, dz);
        if (d < 1.7) {
          room.lootTaken.add(b.targetLoot);
          room.lootItems.delete(b.targetLoot);
          broadcast(room, { type: 'loot_taken', i: b.targetLoot, bot: true });
          b.targetLoot = null;
        } else if (d > 0.01) {
          b.x += dx / d * 1.8 * dt; b.z += dz / d * 1.8 * dt;
          b.yaw = Math.atan2(-dx, -dz);
        }
      } else {
        const dx = b.wanderX - b.x, dz = b.wanderZ - b.z, d = Math.hypot(dx, dz);
        if (d < 2) { b.wanderX = rand(b.bounds.minX, b.bounds.maxX); b.wanderZ = rand(b.bounds.minZ, b.bounds.maxZ); }
        else { b.x += dx / d * 1.9 * dt; b.z += dz / d * 1.9 * dt; b.yaw = Math.atan2(-dx, -dz); }
      }
    }
  }
  const bots = [...room.bots.values()].filter(b => b.alive).map(b => ({ id: b.id, nick: b.nick, p: [b.x, 0, b.z], y: b.yaw, w: b.weapon, hp: b.hp, faction: b.faction, v: Math.round(Math.hypot(b.x - (b.px ?? b.x), b.z - (b.pz ?? b.z)) / Math.max(dt, 0.001) * 10) / 10 }));
  if (bots.length) broadcast(room, { type: 'bot_state', bots });
}

const server = http.createServer(async (req, res) => {
  const url = new URL(req.url, `http://${req.headers.host || 'localhost'}`);
  if (req.method === 'GET' && url.pathname === '/admin') { res.writeHead(200, { 'content-type': 'text/html; charset=utf-8', 'cache-control': 'no-store' }); return fs.createReadStream(path.join(__dirname, 'admin.html')).pipe(res); }
  if (req.method === 'GET' && url.pathname === '/manifest.webmanifest') { res.writeHead(200, { 'content-type': 'application/manifest+json' }); return res.end(fs.readFileSync(path.join(__dirname, 'manifest.webmanifest'))); }
  if (req.method === 'GET' && url.pathname === '/sw.js') { res.writeHead(200, { 'content-type': 'application/javascript', 'service-worker-allowed': '/' }); return fs.createReadStream(path.join(__dirname, 'sw.js')).pipe(res); }
  if (req.method === 'GET' && url.pathname === '/health') { try { await pool.query('SELECT 1'); return send(res, 200, { ok: true, database: true, rooms: rooms.size, online: socketsByAccount.size, queues: { forest: queues.forest.length, port: queues.port.length } }); } catch { return send(res, 503, { ok: false, database: false }); } }
  try {
    if (req.method === 'POST' && url.pathname === '/register') { const b = await readBody(req), nickname = String(b.nickname || '').trim(), password = String(b.password || ''); if (!/^[A-Za-zА-Яа-яЁё0-9_]{3,20}$/.test(nickname)) return send(res, 400, { error: 'BAD_NICKNAME', message: 'Ник: 3–20 букв, цифр или _' }); if (password.length < 8 || password.length > 72) return send(res, 400, { error: 'BAD_PASSWORD', message: 'Пароль: от 8 до 72 символов' }); const id = crypto.randomUUID(), hash = await bcrypt.hash(password, 12); try { await pool.query('INSERT INTO accounts(id,nickname,nickname_lower,password_hash) VALUES($1,$2,$3,$4)', [id, nickname, nickname.toLowerCase(), hash]); } catch (e) { if (e.code === '23505') return send(res, 409, { error: 'NICKNAME_TAKEN' }); throw e; } const user = { id, nickname, balance: 0, level: 1, xp: 0, verified: false, medals: [] }; return send(res, 201, { user, token: userToken(user) }); }
    if (req.method === 'POST' && url.pathname === '/login') { const b = await readBody(req), nickname = String(b.nickname || '').trim(), password = String(b.password || ''); const q = await pool.query('SELECT id,nickname,password_hash,banned_until,ban_reason,balance,level,xp,verified,medals FROM accounts WHERE nickname_lower=$1', [nickname.toLowerCase()]); const u = q.rows[0]; if (!u || !(await bcrypt.compare(password, u.password_hash))) return send(res, 401, { error: 'INVALID_CREDENTIALS' }); if (u.banned_until && new Date(u.banned_until) > new Date()) return send(res, 403, { error: 'ACCOUNT_BANNED', message: u.ban_reason || 'Аккаунт заблокирован', banned_until: u.banned_until }); const user = { id: u.id, nickname: u.nickname, balance: Number(u.balance), level: Number(u.level || 1), xp: Number(u.xp || 0), verified: !!u.verified, medals: u.medals || [] }; return send(res, 200, { user, token: userToken(user) }); }
    if (req.method === 'POST' && url.pathname === '/me') { const d = jwt.verify(bearer(req), JWT_SECRET, { issuer: 'rec-zone-auth', audience: 'rec-zone-game' }); const q = await pool.query('SELECT id,nickname,created_at,balance,banned_until,level,xp,verified,medals FROM accounts WHERE id=$1', [d.sub]); if (!q.rowCount) return send(res, 404, { error: 'ACCOUNT_NOT_FOUND' }); if (q.rows[0].banned_until && new Date(q.rows[0].banned_until) > new Date()) return send(res, 403, { error: 'ACCOUNT_BANNED' }); return send(res, 200, { user: q.rows[0] }); }
    if (req.method === 'GET' && url.pathname === '/inventory') {
      const d = jwt.verify(bearer(req), JWT_SECRET, { issuer: 'rec-zone-auth', audience: 'rec-zone-game' });
      const q = await pool.query('SELECT payload FROM player_stashes WHERE account_id=$1', [d.sub]);
      return send(res, 200, { inventory: q.rows[0]?.payload || null });
    }
    if (req.method === 'POST' && url.pathname === '/inventory') {
      const d = jwt.verify(bearer(req), JWT_SECRET, { issuer: 'rec-zone-auth', audience: 'rec-zone-game' });
      const b = await readBody(req);
      const payload = b.inventory;
      if (!payload || typeof payload !== 'object' || Array.isArray(payload) || JSON.stringify(payload).length > 120000) return send(res, 400, { error: 'BAD_INVENTORY' });
      if (Number(payload.version) !== 1 || !Array.isArray(payload.grid_items) || !Array.isArray(payload.backpack_items) || !Array.isArray(payload.vest_mags)) return send(res, 400, { error: 'BAD_INVENTORY' });
      await pool.query(`INSERT INTO player_stashes(account_id,payload,updated_at) VALUES($1,$2::jsonb,NOW()) ON CONFLICT(account_id) DO UPDATE SET payload=EXCLUDED.payload,updated_at=NOW()`, [d.sub, JSON.stringify(payload)]);
      return send(res, 200, { ok: true });
    }
    if (req.method === 'POST' && url.pathname === '/balance') { const d = jwt.verify(bearer(req), JWT_SECRET, { issuer: 'rec-zone-auth', audience: 'rec-zone-game' }); const b = await readBody(req); const balance = Number(b.balance); if (!Number.isSafeInteger(balance) || balance < 0 || balance > 1000000000000) return send(res, 400, { error: 'BAD_BALANCE' }); const q = await pool.query('UPDATE accounts SET balance=$2 WHERE id=$1 RETURNING id,nickname,balance', [d.sub, balance]); if (!q.rowCount) return send(res, 404, { error: 'ACCOUNT_NOT_FOUND' }); return send(res, 200, { user: { ...q.rows[0], balance: Number(q.rows[0].balance) } }); }
    if (req.method === 'POST' && url.pathname === '/admin/login') {
      const ip = req.socket.remoteAddress || 'unknown';
      const now = Date.now();
      let attempt = adminLoginAttempts.get(ip);
      if (attempt && attempt.until <= now) { adminLoginAttempts.delete(ip); attempt = null; }
      if (attempt && attempt.count >= 5) return send(res, 429, { error: 'TOO_MANY_ATTEMPTS', message: 'Слишком много попыток. Подождите 15 минут.' });
      const b = await readBody(req);
      const username = String(b.username || '').trim();
      const password = String(b.password || '');
      const supplied = Buffer.from(password);
      const expected = Buffer.from(ADMIN_PASSWORD);
      const passwordOk = supplied.length === expected.length && crypto.timingSafeEqual(supplied, expected);
      // Owner credentials live only in Render environment variables.
      if (username === ADMIN_USERNAME && passwordOk) {
        adminLoginAttempts.delete(ip);
        return send(res, 200, { token: adminToken('rec-zone-owner', 'owner', ['*']), role: 'owner', username: ADMIN_USERNAME });
      }
      const aq = await pool.query('SELECT id,username,password_hash,permissions,active FROM admin_users WHERE username=$1', [username]);
      const au = aq.rows[0];
      if (au && au.active && await bcrypt.compare(password, au.password_hash)) {
        adminLoginAttempts.delete(ip);
        return send(res, 200, { token: adminToken(au.id, 'admin', au.permissions || []), role: 'admin', username: au.username, permissions: au.permissions || [] });
      }
      if (!attempt) attempt = { count: 0, until: now + 15 * 60 * 1000 };
      attempt.count += 1; adminLoginAttempts.set(ip, attempt);
      return send(res, 401, { error: 'INVALID_ADMIN_CREDENTIALS' });
    }
    if (url.pathname.startsWith('/admin/api/')) {
      if (!(await requireAdmin(req, res))) return;
      if (req.method === 'GET' && url.pathname === '/admin/api/me') return send(res, 200, { role: req.admin.role, username: req.admin.username, permissions: req.admin.permissions || [] });
      if (url.pathname.startsWith('/admin/api/admins')) {
        if (req.admin.role !== 'owner') return send(res, 403, { error: 'OWNER_ONLY' });
        if (req.method === 'GET' && url.pathname === '/admin/api/admins') {
          const q = await pool.query('SELECT id,username,permissions,active,created_at FROM admin_users ORDER BY created_at DESC');
          return send(res, 200, { admins: q.rows });
        }
        if (req.method === 'POST' && url.pathname === '/admin/api/admins') {
          const b = await readBody(req), username = String(b.username || '').trim();
          const password = String(b.password || '');
          const allowed = ['players.read','players.manage','admins.read','server.view'];
          const permissions = Array.isArray(b.permissions) ? [...new Set(b.permissions.filter(x => allowed.includes(x)))] : [];
          if (permissions.includes('players.manage') && !permissions.includes('players.read')) permissions.push('players.read');
          if (!/^[A-Za-z0-9_]{3,32}$/.test(username) || password.length < 10 || password.length > 72) return send(res, 400, { error: 'BAD_ADMIN_DATA', message: 'Логин 3–32 символа, пароль 10–72 символа.' });
          if (!permissions.length) return send(res, 400, { error: 'NO_PERMISSIONS' });
          const id = crypto.randomUUID(), hash = await bcrypt.hash(password, 12);
          try { await pool.query('INSERT INTO admin_users(id,username,password_hash,permissions) VALUES($1,$2,$3,$4::jsonb)', [id,username,hash,JSON.stringify(permissions)]); }
          catch (e) { if (e.code === '23505') return send(res, 409, { error: 'ADMIN_EXISTS' }); throw e; }
          await auditAdmin(req, 'admin.create', username, { permissions });
          return send(res, 201, { ok: true, admin: { id, username, permissions, active: true } });
        }
        const adminMatch = url.pathname.match(/^\/admin\/api\/admins\/([0-9a-f-]+)$/i);
        if (adminMatch && req.method === 'DELETE') {
          if (adminMatch[1] === req.admin.sub) return send(res, 400, { error: 'CANNOT_DELETE_SELF' });
          await pool.query('DELETE FROM admin_users WHERE id=$1', [adminMatch[1]]);
          await auditAdmin(req, 'admin.delete', adminMatch[1]);
          return send(res, 200, { ok: true });
        }
        return send(res, 404, { error: 'ADMIN_ROUTE_NOT_FOUND' });
      }
      if (req.method === 'GET' && url.pathname === '/admin/api/stats') { if (!canAdmin(req, 'server.view')) return send(res, 403, { error: 'PERMISSION_DENIED' }); const [count, recent] = await Promise.all([pool.query('SELECT COUNT(*)::int AS total FROM accounts'), pool.query('SELECT COUNT(*)::int AS banned FROM accounts WHERE banned_until > NOW()')]); return send(res, 200, { total: count.rows[0].total, banned: count.rows[0].banned, online: socketsByAccount.size, rooms: rooms.size, queues: { forest: queues.forest.length, port: queues.port.length } }); }
      if (req.method === 'GET' && url.pathname === '/admin/api/players') { if (!canAdmin(req, 'players.read') && req.admin.role !== 'owner') return send(res, 403, { error: 'PERMISSION_DENIED' }); const q = await pool.query(`SELECT id,nickname,created_at,balance,banned_until,ban_reason,level,xp,verified,medals FROM accounts ORDER BY created_at DESC LIMIT 300`); return send(res, 200, { players: q.rows.map(u => ({ ...u, balance: Number(u.balance), online: socketsByAccount.has(u.id) })) }); }
      const match = url.pathname.match(/^\/admin\/api\/players\/([0-9a-f-]+)\/(money|ban|unban|level|verified|medals)$/i);
      if (match && req.method === 'POST') { if (!canAdmin(req, 'players.manage')) return send(res, 403, { error: 'PERMISSION_DENIED' }); const id = match[1], action = match[2], b = await readBody(req); if (action === 'money') { const amount = Number(b.amount); if (!Number.isSafeInteger(amount) || amount < 1 || amount > 1000000000) return send(res, 400, { error: 'BAD_AMOUNT' }); const q = await pool.query('UPDATE accounts SET balance=balance+$2 WHERE id=$1 RETURNING id,nickname,balance', [id, amount]); if (!q.rowCount) return send(res, 404, { error: 'ACCOUNT_NOT_FOUND' }); await auditAdmin(req, 'player.money', id, { amount }); return send(res, 200, { ok: true, player: { ...q.rows[0], balance: Number(q.rows[0].balance) } }); }
        if (action === 'level') { const level = Number(b.level); if (!Number.isInteger(level) || level < 1 || level > 10000) return send(res, 400, { error: 'BAD_LEVEL' }); const q = await pool.query('UPDATE accounts SET level=$2 WHERE id=$1 RETURNING id,nickname,level', [id, level]); if (!q.rowCount) return send(res, 404, { error: 'ACCOUNT_NOT_FOUND' }); await auditAdmin(req, 'player.level', id, { level }); return send(res, 200, { ok: true, player: q.rows[0] }); }
        if (action === 'verified') { const verified = !!b.verified; const q = await pool.query('UPDATE accounts SET verified=$2 WHERE id=$1 RETURNING id,nickname,verified', [id, verified]); if (!q.rowCount) return send(res, 404, { error: 'ACCOUNT_NOT_FOUND' }); await auditAdmin(req, 'player.verified', id, { verified }); return send(res, 200, { ok: true, player: q.rows[0] }); }
        if (action === 'medals') { const medals = Array.isArray(b.medals) ? b.medals.map(v => String(v).trim()).filter(Boolean).slice(0, 50) : null; if (!medals || medals.some(v => v.length > 80)) return send(res, 400, { error: 'BAD_MEDALS' }); const q = await pool.query('UPDATE accounts SET medals=$2::jsonb WHERE id=$1 RETURNING id,nickname,medals', [id, JSON.stringify(medals)]); if (!q.rowCount) return send(res, 404, { error: 'ACCOUNT_NOT_FOUND' }); await auditAdmin(req, 'player.medals', id, { medals }); return send(res, 200, { ok: true, player: q.rows[0] }); }
        if (action === 'ban') { const hours = Math.max(1, Math.min(87600, Number(b.hours) || 24)); const reason = String(b.reason || 'Нарушение правил').slice(0, 300); const q = await pool.query('UPDATE accounts SET banned_until=NOW()+($2 * INTERVAL \'1 hour\'),ban_reason=$3 WHERE id=$1 RETURNING id,nickname,banned_until', [id, hours, reason]); if (!q.rowCount) return send(res, 404, { error: 'ACCOUNT_NOT_FOUND' }); for (const ws of socketsByAccount.get(id) || []) { wsSend(ws, { type: 'account_banned' }); ws.close(4003, 'ACCOUNT_BANNED'); } await auditAdmin(req, 'player.ban', id, { hours, reason }); return send(res, 200, { ok: true, player: q.rows[0] }); }
        await pool.query('UPDATE accounts SET banned_until=NULL,ban_reason=NULL WHERE id=$1', [id]); await auditAdmin(req, 'player.unban', id); return send(res, 200, { ok: true }); }
      const del = url.pathname.match(/^\/admin\/api\/players\/([0-9a-f-]+)$/i); if (del && req.method === 'DELETE') { if (!canAdmin(req, 'players.manage')) return send(res, 403, { error: 'PERMISSION_DENIED' }); const id = del[1]; for (const ws of socketsByAccount.get(id) || []) ws.close(4004, 'ACCOUNT_DELETED'); const q = await pool.query('DELETE FROM accounts WHERE id=$1 RETURNING id', [id]); if (!q.rowCount) return send(res, 404, { error: 'ACCOUNT_NOT_FOUND' }); await auditAdmin(req, 'player.delete', id); return send(res, 200, { ok: true }); }
      return send(res, 404, { error: 'ADMIN_ROUTE_NOT_FOUND' });
    }
    return send(res, 404, { error: 'NOT_FOUND' });
  } catch (e) { if (e.message === 'BODY_TOO_LARGE') return send(res, 413, { error: 'BODY_TOO_LARGE' }); if (e.name === 'JsonWebTokenError' || e.name === 'TokenExpiredError') return send(res, 401, { error: 'INVALID_TOKEN' }); console.error('[HTTP]', e); return send(res, 500, { error: 'INTERNAL_ERROR' }); }
});

const wss = new WebSocket.Server({ server, maxPayload: 64 * 1024 });
wss.on('connection', ws => { ws.isAlive = true; ws.on('pong', () => ws.isAlive = true); ws.on('message', async raw => { let m; try { m = JSON.parse(raw.toString()); } catch { return wsSend(ws, { type: 'error', code: 'BAD_JSON' }); } try {
  if (m.type === 'auth') { const d = jwt.verify(String(m.token || ''), JWT_SECRET, { issuer: 'rec-zone-auth', audience: 'rec-zone-game' }); const q = await pool.query('SELECT id,nickname,banned_until FROM accounts WHERE id=$1', [d.sub]); if (!q.rowCount) return wsSend(ws, { type: 'error', code: 'ACCOUNT_NOT_FOUND' }); if (q.rows[0].banned_until && new Date(q.rows[0].banned_until) > new Date()) return wsSend(ws, { type: 'error', code: 'ACCOUNT_BANNED' }); ws.accountId = q.rows[0].id; ws.nickname = q.rows[0].nickname;
    const saved = disconnectedSessions.get(ws.accountId);
    if (m.resume && !(saved && saved.expiresAt > Date.now() && saved.room)) return wsSend(ws, { type: 'error', code: 'RESUME_EXPIRED' });
    if (saved && saved.expiresAt > Date.now() && saved.room) {
      ws.playerId = saved.playerId; ws.room = saved.room; ws.position = saved.position; ws.yaw = saved.yaw; ws.weapon = saved.weapon; ws.slot = saved.slot;
      saved.room.members.add(ws); disconnectedSessions.delete(ws.accountId);
      if (!socketsByAccount.has(ws.accountId)) socketsByAccount.set(ws.accountId, new Set());
      socketsByAccount.get(ws.accountId).add(ws);
      wsSend(ws, { type: 'auth_ok', accountId: ws.accountId, playerId: ws.playerId, nickname: ws.nickname });
      wsSend(ws, { type: 'match_resume', matchId: saved.room.matchId, roomId: saved.room.id, map: saved.room.map, seed: saved.room.seed, weather: saved.room.weather, you: ws.playerId, slot: ws.slot || 1, players: [...saved.room.members].filter(peer => peer !== ws).map(peer => ({ id: peer.playerId, nick: peer.nickname, p: peer.position ? [peer.position.x, peer.position.y, peer.position.z] : null, y: peer.yaw || 0 })), bots: [...saved.room.bots.values()].filter(b => b.alive).map(b => ({ id: b.id, nick: b.nick, p: [b.x, 0, b.z], y: b.yaw, hp: b.hp, faction: b.faction })), lootTaken: [...saved.room.lootTaken] });
      console.log(`[RESUME] account=${ws.accountId} room=${saved.room.id}`);
      return;
    }
    ws.playerId = nextPlayerId++; if (!socketsByAccount.has(ws.accountId)) socketsByAccount.set(ws.accountId, new Set()); socketsByAccount.get(ws.accountId).add(ws); return wsSend(ws, { type: 'auth_ok', accountId: ws.accountId, playerId: ws.playerId, nickname: ws.nickname }); }
  if (m.type === 'join_queue') { if (!ws.accountId) return wsSend(ws, { type: 'error', code: 'AUTH_REQUIRED' }); if (ws.room || ws.queueMap) return wsSend(ws, { type: 'error', code: 'ALREADY_IN_SESSION' }); const map = m.map === 'port' ? 'port' : 'forest', q = queues[map], p = { ws, id: ws.playerId, accountId: ws.accountId, nickname: ws.nickname, joinedAt: Date.now() }; q.push(p); ws.queueMap = map; wsSend(ws, { type: 'queued', position: q.length, id: p.id, wait_ms: Math.max(0, SEARCH_TIME_MS - (Date.now() - q[0].joinedAt)) }); queueUpdate(map); return; }
  if (m.type === 'cancel') { if (ws.queueMap) { const map = ws.queueMap; queues[map] = queues[map].filter(p => p.ws !== ws); ws.queueMap = null; queueUpdate(map); } return wsSend(ws, { type: 'cancelled' }); }
  const room = ws.room; if (!room) return wsSend(ws, { type: 'error', code: 'NOT_IN_MATCH' });
  if (m.type === 'state') { if (!Array.isArray(m.p) || m.p.length !== 3 || !m.p.every(n => Number.isFinite(Number(n)))) return; ws.position = { x: Number(m.p[0]), y: Number(m.p[1]), z: Number(m.p[2]) }; ws.yaw = Number(m.y) || 0; ws.weapon = String(m.w || ''); broadcast(room, { type: 'state', from: ws.playerId, p: m.p, y: ws.yaw, w: ws.weapon }, ws); return; }
  if (m.type === 'bot_register') {
    if (!room.botsRegistered && Array.isArray(m.bots)) {
      const bounds = room.map === 'port' ? { minX: -300, maxX: 400, minZ: -280, maxZ: 280 } : { minX: -500, maxX: 500, minZ: -500, maxZ: 500 };
      for (const item of m.bots.slice(0, 32)) {
        const id = Number(item.id), x = Number(item.x), z = Number(item.z), yaw = Number(item.yaw) || 0;
        const bot = room.bots.get(id);
        if (bot && Number.isFinite(x) && Number.isFinite(z) && x >= bounds.minX && x <= bounds.maxX && z >= bounds.minZ && z <= bounds.maxZ) {
          bot.x = x; bot.z = z; bot.yaw = yaw;
        }
      }
      room.botsRegistered = true;
    }
    return;
  }
  if (m.type === 'loot_register') {
    if (!room.lootRegistered && Array.isArray(m.items)) {
      const bounds = room.map === 'port' ? { minX: -300, maxX: 400, minZ: -280, maxZ: 280 } : { minX: -500, maxX: 500, minZ: -500, maxZ: 500 };
      for (const item of m.items.slice(0, 1200)) {
        const i = Number(item.i), x = Number(item.x), z = Number(item.z);
        if (Number.isInteger(i) && i >= 0 && Number.isFinite(x) && Number.isFinite(z) && x >= bounds.minX && x <= bounds.maxX && z >= bounds.minZ && z <= bounds.maxZ) room.lootItems.set(i, { x, z });
      }
      room.lootRegistered = true;
    }
    return;
  }
  if (m.type === 'loot_sync_request') { wsSend(ws, { type: 'loot_snapshot', taken: [...room.lootTaken] }); return; }
  if (m.type === 'shot') { if (!Array.isArray(m.o) || !Array.isArray(m.d)) return; broadcast(room, { type: 'shot', from: ws.playerId, o: m.o, d: m.d, w: String(m.w || '') }, ws); return; }
  if (m.type === 'hit') { const targetId = Number(m.target), dmg = Math.max(0, Math.min(Number(m.dmg) || 0, 35)); if (room.bots.has(targetId)) { const bot = room.bots.get(targetId); if (bot.alive) { bot.hp -= dmg; if (bot.hp <= 0) { bot.hp = 0; bot.alive = false; broadcast(room, { type: 'bot_dead', id: bot.id, from: ws.playerId }); } else broadcast(room, { type: 'bot_hit', id: bot.id, hp: bot.hp }); } return; } for (const peer of room.members) if (peer.playerId === targetId) { wsSend(peer, { type: 'damage', from: ws.playerId, dmg }); break; } return; }
  if (m.type === 'loot_taken') { const index = Number(m.i); if (!Number.isInteger(index) || index < 0 || room.lootTaken.has(index)) return; room.lootTaken.add(index); room.lootItems.delete(index); broadcast(room, { type: 'loot_taken', from: ws.playerId, i: index }); return; }
  if (m.type === 'left') { leave(ws); return; }
 } catch (e) { wsSend(ws, { type: 'error', code: e.name === 'TokenExpiredError' || e.name === 'JsonWebTokenError' ? 'INVALID_TOKEN' : 'INVALID_MESSAGE' }); } });
 ws.on('close', () => {
  if (ws.room && ws.accountId) {
    const room = ws.room;
    room.members.delete(ws);
    ws.room = null;
    disconnectedSessions.set(ws.accountId, { room, playerId: ws.playerId, nickname: ws.nickname, position: ws.position || null, yaw: ws.yaw || 0, weapon: ws.weapon || '', slot: ws.slot || 1, expiresAt: Date.now() + 20000 });
  } else {
    leave(ws);
  }
  if (ws.accountId && socketsByAccount.has(ws.accountId)) {
    const set = socketsByAccount.get(ws.accountId); set.delete(ws); if (!set.size) socketsByAccount.delete(ws.accountId);
  }
}); ws.on('error', e => console.error('[WS]', e.message)); });
setInterval(() => {
  for (const map of ['forest', 'port']) if (queues[map].length && (queues[map].length >= MAX_PLAYERS || Date.now() - queues[map][0].joinedAt >= SEARCH_TIME_MS)) startMatch(map);
  const now = Date.now();
  for (const [accountId, session] of disconnectedSessions) {
    if (session.expiresAt <= now) {
      disconnectedSessions.delete(accountId);
      broadcast(session.room, { type: 'player_left', from: session.playerId });
      if (!session.room.members.size && ![...disconnectedSessions.values()].some(s => s.room === session.room)) rooms.delete(session.room.id);
    }
  }
  for (const room of rooms.values()) { const dt = Math.min(.25, (now - room.lastTick) / 1000); room.lastTick = now; tickRoom(room, dt); }
}, TICK_MS);
setInterval(() => { for (const c of wss.clients) { if (!c.isAlive) { c.terminate(); continue; } c.isAlive = false; c.ping(); } }, 25000);
initDb().then(() => server.listen(PORT, () => console.log(`REC / ZONE unified server listening on ${PORT}`))).catch(e => { console.error('[DB INIT]', e); process.exit(1); });
