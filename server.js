
'use strict';

// REC / ZONE UNIFIED SERVER
// Accounts + PostgreSQL + Admin + Matchmaking + WebSocket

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

if (!JWT_SECRET || JWT_SECRET.length < 32) {
    throw new Error('JWT_SECRET must be at least 32 characters');
}
if (!DATABASE_URL) {
    throw new Error('DATABASE_URL is required');
}
if (!ADMIN_PASSWORD || ADMIN_PASSWORD.length < 6) {
    throw new Error('ADMIN_PASSWORD is required');
}

const pool = new Pool({
    connectionString: DATABASE_URL,
    ssl: process.env.PGSSLMODE === 'disable'
        ? false
        : { rejectUnauthorized: false },
    max: 8,
    idleTimeoutMillis: 10000,
    connectionTimeoutMillis: 8000
});

const adminLoginAttempts = new Map();

function send(res, status, data, extra = {}) {
    res.writeHead(status, {
        'content-type': 'application/json; charset=utf-8',
        'cache-control': 'no-store',
        ...extra
    });
    res.end(JSON.stringify(data));
}

function readBody(req) {
    return new Promise((resolve, reject) => {
        let raw = '';

        req.on('data', chunk => {
            raw += chunk;

            if (raw.length > 16384) {
                reject(new Error('BODY_TOO_LARGE'));
                req.destroy();
            }
        });

        req.on('end', () => {
            try {
                resolve(JSON.parse(raw || '{}'));
            } catch {
                reject(new Error('BAD_JSON'));
            }
        });

        req.on('error', reject);
    });
}

const bearer = req =>
    String(req.headers.authorization || '').startsWith('Bearer ')
        ? String(req.headers.authorization).slice(7)
        : '';

function userToken(user) {
    return jwt.sign(
        { nickname: user.nickname },
        JWT_SECRET,
        {
            subject: String(user.id),
            issuer: 'rec-zone-auth',
            audience: 'rec-zone-game',
            expiresIn: '30d'
        }
    );
}

function adminToken() {
    return jwt.sign(
        { role: 'admin' },
        JWT_SECRET,
        {
            subject: 'rec-zone-admin',
            issuer: 'rec-zone-admin',
            audience: 'rec-zone-admin-api',
            expiresIn: '12h'
        }
    );
}

function requireAdmin(req, res) {
    try {
        const data = jwt.verify(
            bearer(req),
            JWT_SECRET,
            {
                issuer: 'rec-zone-admin',
                audience: 'rec-zone-admin-api'
            }
        );

        if (data.role !== 'admin') {
            throw new Error('Invalid role');
        }

        return true;
    } catch {
        send(res, 401, { error: 'ADMIN_AUTH_REQUIRED' });
        return false;
    }
}

// DATABASE

async function initDb() {
    await pool.query(`
        CREATE TABLE IF NOT EXISTS accounts (
            id UUID PRIMARY KEY,
            nickname VARCHAR(20) NOT NULL,
            nickname_lower VARCHAR(20) NOT NULL UNIQUE,
            password_hash TEXT NOT NULL,
            created_at TIMESTAMPTZ NOT NULL DEFAULT NOW()
        )
    `);

    await pool.query(`
        ALTER TABLE accounts
        ADD COLUMN IF NOT EXISTS balance BIGINT NOT NULL DEFAULT 0
    `);

    await pool.query(`
        ALTER TABLE accounts
        ADD COLUMN IF NOT EXISTS banned_until TIMESTAMPTZ NULL
    `);

    await pool.query(`
        ALTER TABLE accounts
        ADD COLUMN IF NOT EXISTS ban_reason TEXT NULL
    `);

    await pool.query(`
        CREATE INDEX IF NOT EXISTS accounts_created_at_idx
        ON accounts(created_at DESC)
    `);

    console.log('[DB] PostgreSQL connected and initialized');
}

// MATCHMAKING

const MAX_PLAYERS = 4;
const SEARCH_TIME_MS = 10000;
const TICK_MS = 100;

const queues = {
    forest: [],
    port: []
};

const rooms = new Map();
const socketsByAccount = new Map();

let nextPlayerId = 1;
let nextRoomId = 1;

function wsSend(ws, data) {
    if (ws.readyState === WebSocket.OPEN) {
        ws.send(JSON.stringify(data));
    }
}

function broadcast(room, data, except = null) {
    const message = JSON.stringify(data);

    for (const ws of room.members) {
        if (ws !== except && ws.readyState === WebSocket.OPEN) {
            ws.send(message);
        }
    }
}

function queueUpdate(map) {
    const queue = queues[map];

    const wait = queue.length
        ? Math.max(0, SEARCH_TIME_MS - (Date.now() - queue[0].joinedAt))
        : SEARCH_TIME_MS;

    for (const player of queue) {
        wsSend(player.ws, {
            type: 'queue_update',
            count: queue.length,
            max: MAX_PLAYERS,
            map,
            wait_ms: wait
        });
    }
}

function leave(ws) {
    if (ws.room) {
        const room = ws.room;
        ws.room = null;

        room.members.delete(ws);

        broadcast(room, {
            type: 'player_left',
            from: ws.playerId
        });

        if (!room.members.size) {
            rooms.delete(room.id);
        }
    }

    if (ws.queueMap) {
        const map = ws.queueMap;

        queues[map] = queues[map].filter(
            player => player.ws !== ws
        );

        ws.queueMap = null;
        queueUpdate(map);
    }
}

const rand = (a, b) => a + Math.random() * (b - a);

function createBots(room, count) {
    const bounds = room.map === 'port'
        ? {
            minX: -112,
            maxX: 345,
            minZ: -230,
            maxZ: 235
        }
        : {
            minX: -450,
            maxX: 450,
            minZ: -450,
            maxZ: 450
        };

    for (let i = 0; i < count; i++) {
        const id = -(i + 1);

        const x = rand(bounds.minX, bounds.maxX);
        const z = rand(bounds.minZ, bounds.maxZ);

        room.bots.set(id, {
            id,
            nick: `Бот_${i + 1}`,
            faction: i % 3 === 0 ? 'raider' : 'scav',
            x,
            z,
            yaw: 0,
            hp: 100,
            fire: rand(0.8, 2),
            wanderX: rand(bounds.minX, bounds.maxX),
            wanderZ: rand(bounds.minZ, bounds.maxZ),
            weapon: 'ak74m',
            alive: true,
            bounds
        });
    }
}

function startMatch(map) {
    const queue = queues[map];

    if (!queue.length) return;

    const players = queue.splice(0, MAX_PLAYERS);

    const matchId =
        `${Date.now().toString(36)}-${nextRoomId}`;

    const room = {
        id: String(nextRoomId++),
        matchId,
        map,
        seed: Math.floor(Math.random() * 2e9) + 1,
        members: new Set(),
        bots: new Map(),
        lootTaken: new Set(),
        lastTick: Date.now()
    };

    rooms.set(room.id, room);

    const squadBots = MAX_PLAYERS - players.length;

    createBots(room, map === 'port' ? 16 : 12);

    const roster = players.map((player, index) => ({
        id: player.id,
        nick: player.nickname,
        slot: index + 1
    }));

    players.forEach((player, index) => {
        player.ws.queueMap = null;
        player.ws.room = room;
        player.ws.playerId = player.id;

        room.members.add(player.ws);

        wsSend(player.ws, {
            type: 'match_start',
            matchId,
            roomId: room.id,

            composition: [
                ...roster,
                ...[...room.bots.values()]
                    .slice(0, squadBots)
                    .map((bot, index) => ({
                        id: bot.id,
                        nickname: bot.nick,
                        slot: players.length + index + 1,
                        type: 'bot'
                    }))
            ],

            bots: squadBots,
            map,
            you: player.id,
            slot: index + 1,
            seed: room.seed,

            players: [
                ...roster,
                ...[...room.bots.values()].map(bot => ({
                    id: bot.id,
                    nick: bot.nick,
                    slot: -bot.id,
                    type: 'bot'
                }))
            ]
        });
    });

    console.log(
        `[MATCH] ${matchId} map=${map} real=${players.length} bots=${squadBots}`
    );

    queueUpdate(map);
}

// BOT AI

function tickRoom(room, dt) {
    const live = [...room.members].filter(
        ws => ws.readyState === WebSocket.OPEN && ws.position
    );

    for (const bot of room.bots.values()) {
        if (!bot.alive) continue;

        let target = null;
        let best = 36;

        for (const ws of live) {
            const position = ws.position;

            const distance = Math.hypot(
                position.x - bot.x,
                position.z - bot.z
            );

            if (distance < best) {
                best = distance;
                target = ws;
            }
        }

        if (target) {
            const dx = target.position.x - bot.x;
            const dz = target.position.z - bot.z;

            bot.yaw = Math.atan2(-dx, -dz);

            if (best > 8) {
                bot.x += dx / best * 2.7 * dt;
                bot.z += dz / best * 2.7 * dt;
            } else {
                bot.fire -= dt;

                if (bot.fire <= 0) {
                    bot.fire = rand(1.2, 2.1);

                    wsSend(target, {
                        type: 'damage',
                        from: bot.id,
                        dmg: rand(5, 9),
                        bot: true
                    });
                }
            }
        } else {
            const dx = bot.wanderX - bot.x;
            const dz = bot.wanderZ - bot.z;
            const distance = Math.hypot(dx, dz);

            if (distance < 2) {
                bot.wanderX = rand(
                    bot.bounds.minX,
                    bot.bounds.maxX
                );

                bot.wanderZ = rand(
                    bot.bounds.minZ,
                    bot.bounds.maxZ
                );
            } else {
                bot.x += dx / distance * 1.9 * dt;
                bot.z += dz / distance * 1.9 * dt;

                bot.yaw = Math.atan2(-dx, -dz);
            }
        }
    }

    const bots = [...room.bots.values()]
        .filter(bot => bot.alive)
        .map(bot => ({
            id: bot.id,
            nick: bot.nick,
            p: [bot.x, 0, bot.z],
            y: bot.yaw,
            w: bot.weapon,
            hp: bot.hp,
            faction: bot.faction
        }));

    if (bots.length) {
        broadcast(room, {
            type: 'bot_state',
            bots
        });
    }
}

// HTTP SERVER

const server = http.createServer(async (req, res) => {
    const url = new URL(
        req.url,
        `http://${req.headers.host || 'localhost'}`
    );

    if (req.method === 'GET' && url.pathname === '/') {
        res.writeHead(200, {
            'content-type': 'text/plain; charset=utf-8'
        });

        return res.end(
            'Сервер подбора игроков REC // ZONE запущен.'
        );
    }

    if (req.method === 'GET' && url.pathname === '/health') {
        try {
            await pool.query('SELECT 1');

            return send(res, 200, {
                ok: true,
                database: true,
                rooms: rooms.size,
                online: socketsByAccount.size,
                queues: {
                    forest: queues.forest.length,
                    port: queues.port.length
                }
            });
        } catch (error) {
            console.error('[HEALTH]', error.message);

            return send(res, 503, {
                ok: false,
                database: false
            });
        }
    }

    if (req.method === 'GET' && url.pathname === '/admin') {
        const adminPath = path.join(__dirname, 'admin.html');

        if (!fs.existsSync(adminPath)) {
            return send(res, 404, {
                error: 'ADMIN_HTML_NOT_FOUND'
            });
        }

        res.writeHead(200, {
            'content-type': 'text/html; charset=utf-8',
            'cache-control': 'no-store'
        });

        return fs.createReadStream(adminPath).pipe(res);
    }

    if (req.method === 'GET' &&
        url.pathname === '/manifest.webmanifest') {
        const file = path.join(__dirname, 'manifest.webmanifest');

        if (!fs.existsSync(file)) {
            return send(res, 404, { error: 'FILE_NOT_FOUND' });
        }

        res.writeHead(200, {
            'content-type': 'application/manifest+json'
        });

        return res.end(fs.readFileSync(file));
    }

    if (req.method === 'GET' && url.pathname === '/sw.js') {
        const file = path.join(__dirname, 'sw.js');

        if (!fs.existsSync(file)) {
            return send(res, 404, { error: 'FILE_NOT_FOUND' });
        }

        res.writeHead(200, {
            'content-type': 'application/javascript',
            'service-worker-allowed': '/'
        });

        return fs.createReadStream(file).pipe(res);
    }

    try {
        // REGISTER

        if (req.method === 'POST' &&
            url.pathname === '/register') {

            const body = await readBody(req);

            const nickname = String(body.nickname || '').trim();
            const password = String(body.password || '');

            if (!/^[A-Za-zА-Яа-яЁё0-9_]{3,20}$/.test(nickname)) {
                return send(res, 400, {
                    error: 'BAD_NICKNAME',
                    message: 'Ник: 3–20 букв, цифр или _'
                });
            }

            if (password.length < 8 || password.length > 72) {
                return send(res, 400, {
                    error: 'BAD_PASSWORD',
                    message: 'Пароль: от 8 до 72 символов'
                });
            }

            const id = crypto.randomUUID();
            const hash = await bcrypt.hash(password, 12);

            try {
                await pool.query(
                    `INSERT INTO accounts
                    (id, nickname, nickname_lower, password_hash)
                    VALUES ($1, $2, $3, $4)`,
                    [id, nickname, nickname.toLowerCase(), hash]
                );
            } catch (error) {
                if (error.code === '23505') {
                    return send(res, 409, {
                        error: 'NICKNAME_TAKEN'
                    });
                }

                throw error;
            }

            const user = {
                id,
                nickname,
                balance: 0
            };

            return send(res, 201, {
                user,
                token: userToken(user)
            });
        }

        // LOGIN

        if (req.method === 'POST' &&
            url.pathname === '/login') {

            const body = await readBody(req);

            const nickname = String(body.nickname || '').trim();
            const password = String(body.password || '');

            const result = await pool.query(
                `SELECT id, nickname, password_hash,
                banned_until, ban_reason, balance
                FROM accounts
                WHERE nickname_lower = $1`,
                [nickname.toLowerCase()]
            );

            const userRow = result.rows[0];

            if (!userRow ||
                !(await bcrypt.compare(password, userRow.password_hash))) {
                return send(res, 401, {
                    error: 'INVALID_CREDENTIALS'
                });
            }

            if (userRow.banned_until &&
                new Date(userRow.banned_until) > new Date()) {
                return send(res, 403, {
                    error: 'ACCOUNT_BANNED',
                    message: userRow.ban_reason || 'Аккаунт заблокирован',
                    banned_until: userRow.banned_until
                });
            }

            const user = {
                id: userRow.id,
                nickname: userRow.nickname,
                balance: Number(userRow.balance)
            };

            return send(res, 200, {
                user,
                token: userToken(user)
            });
        }

        // CURRENT ACCOUNT

        if (req.method === 'POST' &&
            url.pathname === '/me') {

            const data = jwt.verify(
                bearer(req),
                JWT_SECRET,
                {
                    issuer: 'rec-zone-auth',
                    audience: 'rec-zone-game'
                }
            );

            const result = await pool.query(
                `SELECT id, nickname, created_at,
                balance, banned_until
                FROM accounts WHERE id = $1`,
                [data.sub]
            );

            if (!result.rowCount) {
                return send(res, 404, {
                    error: 'ACCOUNT_NOT_FOUND'
                });
            }

            const user = result.rows[0];

            if (user.banned_until &&
                new Date(user.banned_until) > new Date()) {
                return send(res, 403, {
                    error: 'ACCOUNT_BANNED'
                });
            }

            user.balance = Number(user.balance);

            return send(res, 200, { user });
        }

        // ADMIN LOGIN

        if (req.method === 'POST' &&
            url.pathname === '/admin/login') {

            const ip = req.socket.remoteAddress || 'unknown';
            const now = Date.now();

            let attempt = adminLoginAttempts.get(ip);

            if (attempt && attempt.until <= now) {
                adminLoginAttempts.delete(ip);
                attempt = null;
            }

            if (attempt && attempt.count >= 5) {
                return send(res, 429, {
                    error: 'TOO_MANY_ATTEMPTS',
                    message: 'Слишком много попыток. Подождите 15 минут.'
                });
            }

            const body = await readBody(req);

            const supplied = Buffer.from(
                String(body.password || '')
            );

            const expected = Buffer.from(ADMIN_PASSWORD);

            const passwordOk =
                supplied.length === expected.length &&
                crypto.timingSafeEqual(supplied, expected);

            if (
                String(body.username || '') !== ADMIN_USERNAME ||
                !passwordOk
            ) {
                if (!attempt) {
                    attempt = {
                        count: 0,
                        until: now + 15 * 60 * 1000
                    };
                }

                attempt.count++;
                adminLoginAttempts.set(ip, attempt);

                return send(res, 401, {
                    error: 'INVALID_ADMIN_CREDENTIALS'
                });
            }

            adminLoginAttempts.delete(ip);

            return send(res, 200, {
                token: adminToken()
            });
        }

        // ADMIN API

        if (url.pathname.startsWith('/admin/api/')) {
            if (!requireAdmin(req, res)) return;

            if (req.method === 'GET' &&
                url.pathname === '/admin/api/stats') {

                const [count, banned] = await Promise.all([
                    pool.query(
                        'SELECT COUNT(*)::int AS total FROM accounts'
                    ),
                    pool.query(
                        `SELECT COUNT(*)::int AS banned
                        FROM accounts WHERE banned_until > NOW()`
                    )
                ]);

                return send(res, 200, {
                    total: count.rows[0].total,
                    banned: banned.rows[0].banned,
                    online: socketsByAccount.size,
                    rooms: rooms.size,
                    queues: {
                        forest: queues.forest.length,
                        port: queues.port.length
                    }
                });
            }

            if (req.method === 'GET' &&
                url.pathname === '/admin/api/players') {

                const result = await pool.query(`
                    SELECT id, nickname, created_at,
                    balance, banned_until, ban_reason
                    FROM accounts
                    ORDER BY created_at DESC
                    LIMIT 300
                `);

                return send(res, 200, {
                    players: result.rows.map(user => ({
                        ...user,
                        balance: Number(user.balance),
                        online: socketsByAccount.has(user.id)
                    }))
                });
            }

            const match = url.pathname.match(
                /^\/admin\/api\/players\/([0-9a-f-]+)\/(money|ban|unban)$/i
            );

            if (match && req.method === 'POST') {
                const id = match[1];
                const action = match[2];
                const body = await readBody(req);

                // ADD MONEY

                if (action === 'money') {
                    const amount = Number(body.amount);

                    if (
                        !Number.isSafeInteger(amount) ||
                        amount < 1 ||
                        amount > 1000000000
                    ) {
                        return send(res, 400, {
                            error: 'BAD_AMOUNT'
                        });
                    }

                    const result = await pool.query(
                        `UPDATE accounts
                        SET balance = balance + $2
                        WHERE id = $1
                        RETURNING id, nickname, balance`,
                        [id, amount]
                    );

                    if (!result.rowCount) {
                        return send(res, 404, {
                            error: 'ACCOUNT_NOT_FOUND'
                        });
                    }

                    return send(res, 200, {
                        ok: true,
                        player: {
                            ...result.rows[0],
                            balance: Number(result.rows[0].balance)
                        }
                    });
                }

                // BAN

                if (action === 'ban') {
                    const hours = Math.max(
                        1,
                        Math.min(87600, Number(body.hours) || 24)
                    );

                    const reason = String(
                        body.reason || 'Нарушение правил'
                    ).slice(0, 300);

                    const result = await pool.query(
                        `UPDATE accounts
                        SET banned_until = NOW() + ($2 * INTERVAL '1 hour'),
                        ban_reason = $3
                        WHERE id = $1
                        RETURNING id, nickname, banned_until`,
                        [id, hours, reason]
                    );

                    if (!result.rowCount) {
                        return send(res, 404, {
                            error: 'ACCOUNT_NOT_FOUND'
                        });
                    }

                    for (const ws of socketsByAccount.get(id) || []) {
                        wsSend(ws, { type: 'account_banned' });
                        ws.close(4003, 'ACCOUNT_BANNED');
                    }

                    return send(res, 200, {
                        ok: true,
                        player: result.rows[0]
                    });
                }

                // UNBAN

                await pool.query(
                    `UPDATE accounts
                    SET banned_until = NULL, ban_reason = NULL
                    WHERE id = $1`,
                    [id]
                );

                return send(res, 200, { ok: true });
            }

            // DELETE ACCOUNT

            const deletion = url.pathname.match(
                /^\/admin\/api\/players\/([0-9a-f-]+)$/i
            );

            if (deletion && req.method === 'DELETE') {
                const id = deletion[1];

                for (const ws of socketsByAccount.get(id) || []) {
                    ws.close(4004, 'ACCOUNT_DELETED');
                }

                const result = await pool.query(
                    'DELETE FROM accounts WHERE id = $1 RETURNING id',
                    [id]
                );

                if (!result.rowCount) {
                    return send(res, 404, {
                        error: 'ACCOUNT_NOT_FOUND'
                    });
                }

                return send(res, 200, { ok: true });
            }

            return send(res, 404, {
                error: 'ADMIN_ROUTE_NOT_FOUND'
            });
        }

        return send(res, 404, {
            error: 'NOT_FOUND'
        });

    } catch (error) {
        if (error.message === 'BODY_TOO_LARGE') {
            return send(res, 413, {
                error: 'BODY_TOO_LARGE'
            });
        }

        if (
            error.name === 'JsonWebTokenError' ||
            error.name === 'TokenExpiredError'
        ) {
            return send(res, 401, {
                error: 'INVALID_TOKEN'
            });
        }

        console.error('[HTTP]', error);

        return send(res, 500, {
            error: 'INTERNAL_ERROR'
        });
    }
});

// WEBSOCKET SERVER

const wss = new WebSocket.Server({
    server,
    maxPayload: 64 * 1024
});

wss.on('connection', ws => {
    ws.isAlive = true;

    ws.on('pong', () => {
        ws.isAlive = true;
    });

    ws.on('message', async raw => {
        let message;

        try {
            message = JSON.parse(raw.toString());
        } catch {
            return wsSend(ws, {
                type: 'error',
                code: 'BAD_JSON'
            });
        }

        try {
            // AUTHENTICATION

            if (message.type === 'auth') {
                const data = jwt.verify(
                    String(message.token || ''),
                    JWT_SECRET,
                    {
                        issuer: 'rec-zone-auth',
                        audience: 'rec-zone-game'
                    }
                );

                const result = await pool.query(
                    `SELECT id, nickname, banned_until
                    FROM accounts WHERE id = $1`,
                    [data.sub]
                );

                if (!result.rowCount) {
                    return wsSend(ws, {
                        type: 'error',
                        code: 'ACCOUNT_NOT_FOUND'
                    });
                }

                const user = result.rows[0];

                if (
                    user.banned_until &&
                    new Date(user.banned_until) > new Date()
                ) {
                    return wsSend(ws, {
                        type: 'error',
                        code: 'ACCOUNT_BANNED'
                    });
                }

                ws.accountId = user.id;
                ws.playerId = nextPlayerId++;
                ws.nickname = user.nickname;

                if (!socketsByAccount.has(ws.accountId)) {
                    socketsByAccount.set(
                        ws.accountId,
                        new Set()
                    );
                }

                socketsByAccount.get(ws.accountId).add(ws);

                return wsSend(ws, {
                    type: 'auth_ok',
                    accountId: ws.accountId,
                    playerId: ws.playerId,
                    nickname: ws.nickname
                });
            }

            // JOIN MATCHMAKING

            if (message.type === 'join_queue') {
                if (!ws.accountId) {
                    return wsSend(ws, {
                        type: 'error',
                        code: 'AUTH_REQUIRED'
                    });
                }

                if (ws.room || ws.queueMap) {
                    return wsSend(ws, {
                        type: 'error',
                        code: 'ALREADY_IN_SESSION'
                    });
                }

                const map = message.map === 'port'
                    ? 'port'
                    : 'forest';

                const queue = queues[map];

                const player = {
                    ws,
                    id: ws.playerId,
                    accountId: ws.accountId,
                    nickname: ws.nickname,
                    joinedAt: Date.now()
                };

                queue.push(player);
                ws.queueMap = map;

                wsSend(ws, {
                    type: 'queued',
                    position: queue.length,
                    id: player.id,
                    wait_ms: Math.max(
                        0,
                        SEARCH_TIME_MS -
                        (Date.now() - queue[0].joinedAt)
                    )
                });

                queueUpdate(map);
                return;
            }

            // CANCEL QUEUE

            if (message.type === 'cancel') {
                if (ws.queueMap) {
                    const map = ws.queueMap;

                    queues[map] = queues[map].filter(
                        player => player.ws !== ws
                    );

                    ws.queueMap = null;
                    queueUpdate(map);
                }

                return wsSend(ws, {
                    type: 'cancelled'
                });
            }

            const room = ws.room;

            if (!room) {
                return wsSend(ws, {
                    type: 'error',
                    code: 'NOT_IN_MATCH'
                });
            }

            // PLAYER STATE

            if (message.type === 'state') {
                if (
                    !Array.isArray(message.p) ||
                    message.p.length !== 3 ||
                    !message.p.every(
                        value => Number.isFinite(Number(value))
                    )
                ) {
                    return;
                }

                ws.position = {
                    x: Number(message.p[0]),
                    y: Number(message.p[1]),
                    z: Number(message.p[2])
                };

                ws.yaw = Number(message.y) || 0;
                ws.weapon = String(message.w || '');

                broadcast(room, {
                    type: 'state',
                    from: ws.playerId,
                    p: message.p,
                    y: ws.yaw,
                    w: ws.weapon
                }, ws);

                return;
            }

            // SHOOTING

            if (message.type === 'shot') {
                if (
                    !Array.isArray(message.o) ||
                    !Array.isArray(message.d)
                ) {
                    return;
                }

                broadcast(room, {
                    type: 'shot',
                    from: ws.playerId,
                    o: message.o,
                    d: message.d,
                    w: String(message.w || '')
                }, ws);

                return;
            }

            // HIT

            if (message.type === 'hit') {
                const targetId = Number(message.target);

                const damage = Math.max(
                    0,
                    Math.min(Number(message.dmg) || 0, 35)
                );

                if (room.bots.has(targetId)) {
                    const bot = room.bots.get(targetId);

                    if (bot.alive) {
                        bot.hp -= damage;

                        if (bot.hp <= 0) {
                            bot.hp = 0;
                            bot.alive = false;

                            broadcast(room, {
                                type: 'bot_dead',
                                id: bot.id,
                                from: ws.playerId
                            });
                        } else {
                            broadcast(room, {
                                type: 'bot_hit',
                                id: bot.id,
                                hp: bot.hp
                            });
                        }
                    }

                    return;
                }

                for (const peer of room.members) {
                    if (peer.playerId === targetId) {
                        wsSend(peer, {
                            type: 'damage',
                            from: ws.playerId,
                            dmg: damage
                        });

                        break;
                    }
                }

                return;
            }

            // LOOT

            if (message.type === 'loot_taken') {
                const index = Number(message.i);

                if (
                    !Number.isInteger(index) ||
                    index < 0 ||
                    room.lootTaken.has(index)
                ) {
                    return;
                }

                room.lootTaken.add(index);

                broadcast(room, {
                    type: 'loot_taken',
                    from: ws.playerId,
                    i: index
                });

                return;
            }

            // LEAVE MATCH

            if (message.type === 'left') {
                leave(ws);
                return;
            }

        } catch (error) {
            wsSend(ws, {
                type: 'error',
                code:
                    error.name === 'TokenExpiredError' ||
                    error.name === 'JsonWebTokenError'
                        ? 'INVALID_TOKEN'
                        : 'INVALID_MESSAGE'
            });
        }
    });

    ws.on('close', () => {
        leave(ws);

        if (
            ws.accountId &&
            socketsByAccount.has(ws.accountId)
        ) {
            const sockets = socketsByAccount.get(ws.accountId);

            sockets.delete(ws);

            if (!sockets.size) {
                socketsByAccount.delete(ws.accountId);
            }
        }
    });

    ws.on('error', error => {
        console.error('[WS]', error.message);
    });
});

// GAME LOOP

setInterval(() => {
    for (const map of ['forest', 'port']) {
        const queue = queues[map];

        if (
            queue.length &&
            (
                queue.length >= MAX_PLAYERS ||
                Date.now() - queue[0].joinedAt >= SEARCH_TIME_MS
            )
        ) {
            startMatch(map);
        }
    }

    const now = Date.now();

    for (const room of rooms.values()) {
        const dt = Math.min(
            0.25,
            (now - room.lastTick) / 1000
        );

        room.lastTick = now;

        tickRoom(room, dt);
    }
}, TICK_MS);

// CONNECTION CHECK

setInterval(() => {
    for (const client of wss.clients) {
        if (!client.isAlive) {
            client.terminate();
            continue;
        }

        client.isAlive = false;
        client.ping();
    }
}, 25000);

// START SERVER

initDb()
    .then(() => {
        server.listen(PORT, () => {
            console.log(
                `REC / ZONE unified server listening on ${PORT}`
            );
        });
    })
    .catch(error => {
        console.error('[DB INIT]', error);
        process.exit(1);
    });
