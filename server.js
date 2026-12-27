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
const readBody = req => new Promise((resolve, reject) => { let raw = ''; req.on('data', c => { raw += c; if (raw.length > 16384) { reject(new Error('BODY_TOO_LARGE')); req.destroy(); } }); req.on('end', () => { try { resolve(JSON.parse(raw || '{}')); } catch { reject(new Error('BAD_JSON')); } }); });
const userToken = u => jwt.sign({ nickname: u.nickname }, JWT_SECRET, { subject: String(u.id), issuer: 'rec-zone-auth', audience: 'rec-zone-game', expiresIn: '30d' });
const adminToken = () => jwt.sign({ role: 'admin' }, JWT_SECRET, { subject: 'rec-zone-admin', issuer: 'rec-zone-admin', audience: 'rec-zone-admin-api', expiresIn: '12h' });
const bearer = req => String(req.headers.authorization || '').startsWith('Bearer ') ? String(req.headers.authorization).slice(7) : '';
function requireAdmin(req, res) { try { const d = jwt.verify(bearer(req), JWT_SECRET, { issuer: 'rec-zone-admin', audience: 'rec-zone-admin-api' }); if (d.role !== 'admin') throw new Error('role'); return true; } catch { send(res, 401, { error: 'ADMIN_AUTH_REQUIRED' }); return false; } }
async function initDb() {
  await pool.query(`CREATE TABLE IF NOT EXISTS accounts (
    id UUID PRIMARY KEY, nickname VARCHAR(20) NOT NULL, nickname_lower VARCHAR(20) NOT NULL UNIQUE,
    password_hash TEXT NOT NULL, created_at TIMESTAMPTZ NOT NULL DEFAULT NOW()
  )`);
  await pool.query('ALTER TABLE accounts ADD COLUMN IF NOT EXISTS balance BIGINT NOT NULL DEFAULT 0');
  await pool.query('ALTER TABLE accounts ADD COLUMN IF NOT EXISTS banned_until TIMESTAMPTZ NULL');
  await pool.query('ALTER TABLE accounts ADD COLUMN IF NOT EXISTS ban_reason TEXT NULL');
  await pool.query('CREATE INDEX IF NOT EXISTS accounts_created_at_idx ON accounts(created_at DESC)');
}

// Matchmaking and WebSocket state.
const MAX_PLAYERS = 4, SEARCH_TIME_MS = 10000, TICK_MS = 100;
const queues = { forest: [], port: [] }, rooms = new Map(), socketsByAccount = new Map();
let nextPlayerId = 1, nextRoomId = 1;
function wsSend(ws, obj) { if (ws.readyState === WebSocket.OPEN) ws.send(JSON.stringify(obj)); }
function broadcast(room, obj, except = null) { const s = JSON.stringify(obj); for (const m of room.members) if (m !== except && m.readyState === WebSocket.OPEN) m.send(s); }
function queueUpdate(map) { const q = queues[map], wait = q.length ? Math.max(0, SEARCH_TIME_MS - (Date.now() - q[0].joinedAt)) : SEARCH_TIME_MS; for (const p of q) wsSend(p.ws, { type: 'queue_update', count: q.length, max: MAX_PLAYERS, map, wait_ms: wait }); }
function leave(ws) { if (ws.room) { const r = ws.room; ws.room = null; r.members.delete(ws); broadcast(r, { type: 'player_left', from: ws.playerId }); if (!r.members.size) rooms.delete(r.id); } if (ws.queueMap) { const m = ws.queueMap; queues[m] = queues[m].filter(p => p.ws !== ws); ws.queueMap = null; queueUpdate(m); } }
const rand = (a, b) => a + Math.random() * (b - a);
function createBots(room, count) { const bounds = room.map === 'port' ? { minX: -112, maxX: 345, minZ: -230, maxZ: 235 } : { minX: -450, maxX: 450, minZ: -450, maxZ: 450 }; for (let i = 0; i < count; i++) { const id = -(i + 1), x = rand(bounds.minX, bounds.maxX), z = rand(bounds.minZ, bounds.maxZ); room.bots.set(id, { id, nick: `Бот_${i + 1}`, faction: i % 3 === 0 ? 'raider' : 'scav', x, z, yaw: 0, hp: 100, fire: rand(.8, 2), wanderX: rand(bounds.minX, bounds.maxX), wanderZ: rand(bounds.minZ, bounds.maxZ), weapon: 'ak74m', alive: true, bounds }); } }
function startMatch(map) { const q = queues[map]; if (!q.length) return; const players = q.splice(0, MAX_PLAYERS); const matchId = `${Date.now().toString(36)}-${nextRoomId}`; const room = { id: String(nextRoomId++), matchId, map, seed: Math.floor(Math.random() * 2e9) + 1, members: new Set(), bots: new Map(), lootTaken: new Set(), lastTick: Date.now() }; rooms.set(room.id, room); const squadBots = Math.max(0, MAX_PLAYERS - players.length); createBots(room, map === 'port' ? 16 : 12); const roster = players.map((p, i) => ({ id: p.id, nick: p.nickname, slot: i + 1 })); players.forEach((p, i) => { p.ws.queueMap = null; p.ws.room = room; p.ws.playerId = p.id; room.members.add(p.ws); wsSend(p.ws, { type: 'match_start', matchId, roomId: room.id, composition: [...roster, ...[...room.bots.values()].slice(0, squadBots).map((b, j) => ({ id: b.id, nickname: b.nick, slot: players.length + j + 1, type: 'bot' }))], bots: squadBots, map, you: p.id, slot: i + 1, seed: room.seed, players: [...roster, ...[...room.bots.values()].map(b => ({ id: b.id, nick: b.nick, slot: -b.id, type: 'bot' }))] }); }); console.log(`[MATCH] ${matchId} map=${map} real=${players.length} bots=${squadBots}`); }
function tickRoom(room, dt) { const live = [...room.members].filter(w => w.readyState === WebSocket.OPEN && w.position); for (const b of room.bots.values()) { if (!b.alive) continue; let target = null, best = 36; for (const w of live) { const p = w.position, d = Math.hypot(p.x - b.x, p.z - b.z); if (d < best) { best = d; target = w; } } if (target) { const dx = target.position.x - b.x, dz = target.position.z - b.z; b.yaw = Math.atan2(-dx, -dz); if (best > 8) { b.x += dx / best * 2.7 * dt; b.z += dz / best * 2.7 * dt; } else { b.fire -= dt; if (b.fire <= 0) { b.fire = rand(1.2, 2.1); wsSend(target, { type: 'damage', from: b.id, dmg: rand(5, 9), bot: true }); } } } else { const dx = b.wanderX - b.x, dz = b.wanderZ - b.z, d = Math.hypot(dx, dz); if (d < 2) { b.wanderX = rand(b.bounds.minX, b.bounds.maxX); b.wanderZ = rand(b.bounds.minZ, b.bounds.maxZ); } else { b.x += dx / d * 1.9 * dt; b.z += dz / d * 1.9 * dt; b.yaw = Math.atan2(-dx, -dz); } } } const bots = [...room.bots.values()].filter(b => b.alive).map(b => ({ id: b.id, nick: b.nick, p: [b.x, 0, b.z], y: b.yaw, w: b.weapon, hp: b.hp, faction: b.faction })); if (bots.length) broadcast(room, { type: 'bot_state', bots }); }

const server = http.createServer(async (req, res) => {
  const url = new URL(req.url, `http://${req.headers.host || 'localhost'}`);
  if (req.method === 'GET' && url.pathname === '/admin') { res.writeHead(200, { 'content-type': 'text/html; charset=utf-8', 'cache-control': 'no-store' }); return fs.createReadStream(path.join(__dirname, 'admin.html')).pipe(res); }
  if (req.method === 'GET' && url.pathname === '/manifest.webmanifest') { res.writeHead(200, { 'content-type': 'application/manifest+json' }); return res.end(fs.readFileSync(path.join(__dirname, 'manifest.webmanifest'))); }
  if (req.method === 'GET' && url.pathname === '/sw.js') { res.writeHead(200, { 'content-type': 'application/javascript', 'service-worker-allowed': '/' }); return fs.createReadStream(path.join(__dirname, 'sw.js')).pipe(res); }
  if (req.method === 'GET' && url.pathname === '/health') { try { await pool.query('SELECT 1'); return send(res, 200, { ok: true, database: true, rooms: rooms.size, online: socketsByAccount.size, queues: { forest: queues.forest.length, port: queues.port.length } }); } catch { return send(res, 503, { ok: false, database: false }); } }
  try {
    if (req.method === 'POST' && url.pathname === '/register') { const b = await readBody(req), nickname = String(b.nickname || '').trim(), password = String(b.password || ''); if (!/^[A-Za-zА-Яа-яЁё0-9_]{3,20}$/.test(nickname)) return send(res, 400, { error: 'BAD_NICKNAME', message: 'Ник: 3–20 букв, цифр или _' }); if (password.length < 8 || password.length > 72) return send(res, 400, { error: 'BAD_PASSWORD', message: 'Пароль: от 8 до 72 символов' }); const id = crypto.randomUUID(), hash = await bcrypt.hash(password, 12); try { await pool.query('INSERT INTO accounts(id,nickname,nickname_lower,password_hash) VALUES($1,$2,$3,$4)', [id, nickname, nickname.toLowerCase(), hash]); } catch (e) { if (e.code === '23505') return send(res, 409, { error: 'NICKNAME_TAKEN' }); throw e; } const user = { id, nickname, balance: 0 }; return send(res, 201, { user, token: userToken(user) }); }
    if (req.method === 'POST' && url.pathname === '/login') { const b = await readBody(req), nickname = String(b.nickname || '').trim(), password = String(b.password || ''); const q = await pool.query('SELECT id,nickname,password_hash,banned_until,ban_reason,balance FROM accounts WHERE nickname_lower=$1', [nickname.toLowerCase()]); const u = q.rows[0]; if (!u || !(await bcrypt.compare(password, u.password_hash))) return send(res, 401, { error: 'INVALID_CREDENTIALS' }); if (u.banned_until && new Date(u.banned_until) > new Date()) return send(res, 403, { error: 'ACCOUNT_BANNED', message: u.ban_reason || 'Аккаунт заблокирован', banned_until: u.banned_until }); const user = { id: u.id, nickname: u.nickname, balance: Number(u.balance) }; return send(res, 200, { user, token: userToken(user) }); }
    if (req.method === 'POST' && url.pathname === '/me') { const d = jwt.verify(bearer(req), JWT_SECRET, { issuer: 'rec-zone-auth', audience: 'rec-zone-game' }); const q = await pool.query('SELECT id,nickname,created_at,balance,banned_until FROM accounts WHERE id=$1', [d.sub]); if (!q.rowCount) return send(res, 404, { error: 'ACCOUNT_NOT_FOUND' }); if (q.rows[0].banned_until && new Date(q.rows[0].banned_until) > new Date()) return send(res, 403, { error: 'ACCOUNT_BANNED' }); return send(res, 200, { user: q.rows[0] }); }
    if (req.method === 'POST' && url.pathname === '/admin/login') {
      const ip = req.socket.remoteAddress || 'unknown';
      const now = Date.now();
      let attempt = adminLoginAttempts.get(ip);
      if (attempt && attempt.until <= now) { adminLoginAttempts.delete(ip); attempt = null; }
      if (attempt && attempt.count >= 5) return send(res, 429, { error: 'TOO_MANY_ATTEMPTS', message: 'Слишком много попыток. Подождите 15 минут.' });
      const b = await readBody(req);
      const supplied = Buffer.from(String(b.password || ''));
      const expected = Buffer.from(ADMIN_PASSWORD);
      const passwordOk = supplied.length === expected.length && crypto.timingSafeEqual(supplied, expected);
      if (String(b.username || '') !== ADMIN_USERNAME || !passwordOk) {
        if (!attempt) attempt = { count: 0, until: now + 15 * 60 * 1000 };
        attempt.count += 1; adminLoginAttempts.set(ip, attempt);
        return send(res, 401, { error: 'INVALID_ADMIN_CREDENTIALS' });
      }
      adminLoginAttempts.delete(ip);
      return send(res, 200, { token: adminToken() });
    }
    if (url.pathname.startsWith('/admin/api/')) { if (!requireAdmin(req, res)) return; if (req.method === 'GET' && url.pathname === '/admin/api/stats') { const [count, recent] = await Promise.all([pool.query('SELECT COUNT(*)::int AS total FROM accounts'), pool.query('SELECT COUNT(*)::int AS banned FROM accounts WHERE banned_until > NOW()')]); return send(res, 200, { total: count.rows[0].total, banned: count.rows[0].banned, online: socketsByAccount.size, rooms: rooms.size, queues: { forest: queues.forest.length, port: queues.port.length } }); }
      if (req.method === 'GET' && url.pathname === '/admin/api/players') { const q = await pool.query(`SELECT id,nickname,created_at,balance,banned_until,ban_reason FROM accounts ORDER BY created_at DESC LIMIT 300`); return send(res, 200, { players: q.rows.map(u => ({ ...u, balance: Number(u.balance), online: socketsByAccount.has(u.id) })) }); }
      const match = url.pathname.match(/^\/admin\/api\/players\/([0-9a-f-]+)\/(money|ban|unban)$/i);
      if (match && req.method === 'POST') { const id = match[1], action = match[2], b = await readBody(req); if (action === 'money') { const amount = Number(b.amount); if (!Number.isSafeInteger(amount) || amount < 1 || amount > 1000000000) return send(res, 400, { error: 'BAD_AMOUNT' }); const q = await pool.query('UPDATE accounts SET balance=balance+$2 WHERE id=$1 RETURNING id,nickname,balance', [id, amount]); if (!q.rowCount) return send(res, 404, { error: 'ACCOUNT_NOT_FOUND' }); return send(res, 200, { ok: true, player: { ...q.rows[0], balance: Number(q.rows[0].balance) } }); }
        if (action === 'ban') { const hours = Math.max(1, Math.min(87600, Number(b.hours) || 24)); const reason = String(b.reason || 'Нарушение правил').slice(0, 300); const q = await pool.query('UPDATE accounts SET banned_until=NOW()+($2 * INTERVAL \'1 hour\'),ban_reason=$3 WHERE id=$1 RETURNING id,nickname,banned_until', [id, hours, reason]); if (!q.rowCount) return send(res, 404, { error: 'ACCOUNT_NOT_FOUND' }); for (const ws of socketsByAccount.get(id) || []) { wsSend(ws, { type: 'account_banned' }); ws.close(4003, 'ACCOUNT_BANNED'); } return send(res, 200, { ok: true, player: q.rows[0] }); }
        await pool.query('UPDATE accounts SET banned_until=NULL,ban_reason=NULL WHERE id=$1', [id]); return send(res, 200, { ok: true }); }
      const del = url.pathname.match(/^\/admin\/api\/players\/([0-9a-f-]+)$/i); if (del && req.method === 'DELETE') { const id = del[1]; for (const ws of socketsByAccount.get(id) || []) ws.close(4004, 'ACCOUNT_DELETED'); const q = await pool.query('DELETE FROM accounts WHERE id=$1 RETURNING id', [id]); if (!q.rowCount) return send(res, 404, { error: 'ACCOUNT_NOT_FOUND' }); return send(res, 200, { ok: true }); }
      return send(res, 404, { error: 'ADMIN_ROUTE_NOT_FOUND' });
    }
    return send(res, 404, { error: 'NOT_FOUND' });
  } catch (e) { if (e.message === 'BODY_TOO_LARGE') return send(res, 413, { error: 'BODY_TOO_LARGE' }); if (e.name === 'JsonWebTokenError' || e.name === 'TokenExpiredError') return send(res, 401, { error: 'INVALID_TOKEN' }); console.error('[HTTP]', e); return send(res, 500, { error: 'INTERNAL_ERROR' }); }
});

const wss = new WebSocket.Server({ server, maxPayload: 64 * 1024 });
wss.on('connection', ws => { ws.isAlive = true; ws.on('pong', () => ws.isAlive = true); ws.on('message', async raw => { let m; try { m = JSON.parse(raw.toString()); } catch { return wsSend(ws, { type: 'error', code: 'BAD_JSON' }); } try {
  if (m.type === 'auth') { const d = jwt.verify(String(m.token || ''), JWT_SECRET, { issuer: 'rec-zone-auth', audience: 'rec-zone-game' }); const q = await pool.query('SELECT id,nickname,banned_until FROM accounts WHERE id=$1', [d.sub]); if (!q.rowCount) return wsSend(ws, { type: 'error', code: 'ACCOUNT_NOT_FOUND' }); if (q.rows[0].banned_until && new Date(q.rows[0].banned_until) > new Date()) return wsSend(ws, { type: 'error', code: 'ACCOUNT_BANNED' }); ws.accountId = q.rows[0].id; ws.playerId = nextPlayerId++; ws.nickname = q.rows[0].nickname; if (!socketsByAccount.has(ws.accountId)) socketsByAccount.set(ws.accountId, new Set()); socketsByAccount.get(ws.accountId).add(ws); return wsSend(ws, { type: 'auth_ok', accountId: ws.accountId, playerId: ws.playerId, nickname: ws.nickname }); }
  if (m.type === 'join_queue') { if (!ws.accountId) return wsSend(ws, { type: 'error', code: 'AUTH_REQUIRED' }); if (ws.room || ws.queueMap) return wsSend(ws, { type: 'error', code: 'ALREADY_IN_SESSION' }); const map = m.map === 'port' ? 'port' : 'forest', q = queues[map], p = { ws, id: ws.playerId, accountId: ws.accountId, nickname: ws.nickname, joinedAt: Date.now() }; q.push(p); ws.queueMap = map; wsSend(ws, { type: 'queued', position: q.length, id: p.id, wait_ms: Math.max(0, SEARCH_TIME_MS - (Date.now() - q[0].joinedAt)) }); queueUpdate(map); return; }
  if (m.type === 'cancel') { if (ws.queueMap) { const map = ws.queueMap; queues[map] = queues[map].filter(p => p.ws !== ws); ws.queueMap = null; queueUpdate(map); } return wsSend(ws, { type: 'cancelled' }); }
  const room = ws.room; if (!room) return wsSend(ws, { type: 'error', code: 'NOT_IN_MATCH' });
  if (m.type === 'state') { if (!Array.isArray(m.p) || m.p.length !== 3 || !m.p.every(n => Number.isFinite(Number(n)))) return; ws.position = { x: Number(m.p[0]), y: Number(m.p[1]), z: Number(m.p[2]) }; ws.yaw = Number(m.y) || 0; ws.weapon = String(m.w || ''); broadcast(room, { type: 'state', from: ws.playerId, p: m.p, y: ws.yaw, w: ws.weapon }, ws); return; }
  if (m.type === 'shot') { if (!Array.isArray(m.o) || !Array.isArray(m.d)) return; broadcast(room, { type: 'shot', from: ws.playerId, o: m.o, d: m.d, w: String(m.w || '') }, ws); return; }
  if (m.type === 'hit') { const targetId = Number(m.target), dmg = Math.max(0, Math.min(Number(m.dmg) || 0, 35)); if (room.bots.has(targetId)) { const bot = room.bots.get(targetId); if (bot.alive) { bot.hp -= dmg; if (bot.hp <= 0) { bot.hp = 0; bot.alive = false; broadcast(room, { type: 'bot_dead', id: bot.id, from: ws.playerId }); } else broadcast(room, { type: 'bot_hit', id: bot.id, hp: bot.hp }); } return; } for (const peer of room.members) if (peer.playerId === targetId) { wsSend(peer, { type: 'damage', from: ws.playerId, dmg }); break; } return; }
  if (m.type === 'loot_taken') { const index = Number(m.i); if (!Number.isInteger(index) || index < 0 || room.lootTaken.has(index)) return; room.lootTaken.add(index); broadcast(room, { type: 'loot_taken', from: ws.playerId, i: index }); return; }
  if (m.type === 'left') { leave(ws); return; }
 } catch (e) { wsSend(ws, { type: 'error', code: e.name === 'TokenExpiredError' || e.name === 'JsonWebTokenError' ? 'INVALID_TOKEN' : 'INVALID_MESSAGE' }); } });
 ws.on('close', () => { leave(ws); if (ws.accountId && socketsByAccount.has(ws.accountId)) { const s = socketsByAccount.get(ws.accountId); s.delete(ws); if (!s.size) socketsByAccount.delete(ws.accountId); } }); ws.on('error', e => console.error('[WS]', e.message)); });
setInterval(() => { for (const map of ['forest', 'port']) if (queues[map].length && (queues[map].length >= MAX_PLAYERS || Date.now() - queues[map][0].joinedAt >= SEARCH_TIME_MS)) startMatch(map); const now = Date.now(); for (const room of rooms.values()) { const dt = Math.min(.25, (now - room.lastTick) / 1000); room.lastTick = now; tickRoom(room, dt); } }, TICK_MS);
setInterval(() => { for (const c of wss.clients) { if (!c.isAlive) { c.terminate(); continue; } c.isAlive = false; c.ping(); } }, 25000);
initDb().then(() => server.listen(PORT, () => console.log(`REC / ZONE unified server listening on ${PORT}`))).catch(e => { console.error('[DB INIT]', e); process.exit(1); });
