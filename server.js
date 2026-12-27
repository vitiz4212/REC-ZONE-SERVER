const WebSocket = require('ws');
const http = require('http');

const PORT = process.env.PORT || 10000;
const MAX_PLAYERS = 4;
const SEARCH_TIME_MS = 10000;

const server = http.createServer((req, res) => {
  console.log(`[HTTP] ${req.method} ${req.url}`);
  if (req.url === '/health') {
    res.writeHead(200, { 'Content-Type': 'application/json' });
    res.end(JSON.stringify({ ok: true, rooms: rooms.size, queues: { forest: queues.forest.length, port: queues.port.length } }));
    return;
  }
  res.writeHead(200, { 'Content-Type': 'text/plain' });
  res.end('REC // ZONE Matchmaking Server is running');
});

const wss = new WebSocket.Server({ server });

let queues = { forest: [], port: [] };
let nextId = 1;

// Сколько миллисекунд осталось до старта матча (считается по самому давнему игроку в очереди).
function waitMs(map) {
  const queue = queues[map];
  if (queue.length === 0) return SEARCH_TIME_MS;
  return Math.max(0, SEARCH_TIME_MS - (Date.now() - queue[0].joinedAt));
}

function broadcastToQueue(map, msg) {
  const data = JSON.stringify(msg);
  queues[map].forEach((p) => {
    if (p.ws.readyState === WebSocket.OPEN) p.ws.send(data);
  });
}

const rooms = new Map();   // roomId -> { id, map, seed, members: Set<ws> }
let nextRoomId = 1;

// Отправить всем в комнате, кроме отправителя.
function relay(room, from, msg) {
  const data = JSON.stringify(msg);
  room.members.forEach((m) => {
    if (m !== from && m.readyState === WebSocket.OPEN) m.send(data);
  });
}

function leaveRoom(ws) {
  const room = ws.room;
  if (!room) return;
  ws.room = null;
  room.members.delete(ws);
  relay(room, ws, { type: 'player_left', from: ws.playerId });
  if (room.members.size === 0) {
    rooms.delete(room.id);
    console.log(`[ROOM] ${room.id} закрыта`);
  }
}

function startMatch(map) {
  const queue = queues[map];
  if (queue.length === 0) return;

  const players = queue.splice(0, Math.min(queue.length, MAX_PLAYERS));
  const realCount = players.length;
  const botsNeeded = MAX_PLAYERS - realCount;
  const matchId = Date.now().toString(36);

  const composition = [];
  players.forEach((p, i) => {
    composition.push({
      slot: i + 1,
      type: 'player',
      nickname: p.nickname || `Игрок ${i + 1}`,
      id: p.id
    });
  });

  for (let i = 0; i < botsNeeded; i++) {
    const slot = realCount + i + 1;
    composition.push({
      slot,
      type: 'bot',
      nickname: `Бот_${slot}`,
      id: `bot_${slot}`
    });
  }

  const room = { id: nextRoomId++, map, seed: Math.floor(Math.random() * 2000000000) + 1, members: new Set() };
  rooms.set(room.id, room);
  const roster = players.map((p, i) => ({ id: p.id, nick: p.nickname || `Игрок ${i + 1}`, slot: i + 1 }));

  players.forEach((p, i) => {
    p.queued = false;
    p.ws.room = room;
    p.ws.playerId = p.id;
    room.members.add(p.ws);
    if (p.ws.readyState === WebSocket.OPEN) {
      p.ws.send(JSON.stringify({
        type: 'match_start',
        matchId,
        composition,
        bots: botsNeeded,
        map,
        you: p.id,
        slot: i + 1,
        seed: room.seed,
        players: roster
      }));
    }
  });

  console.log(`[MATCH] ${matchId} | map=${map} | players=${realCount} | bots=${botsNeeded}`);
}

setInterval(() => {
  for (const map of ['forest', 'port']) {
    const queue = queues[map];
    if (queue.length === 0) continue;

    const oldest = queue[0].joinedAt;
    if (Date.now() - oldest >= SEARCH_TIME_MS || queue.length >= MAX_PLAYERS) {
      startMatch(map);
    }
  }
}, 500);

wss.on('connection', (ws, req) => {
  const playerId = nextId++;
  let player = null;
  let currentMap = null;
  ws.isAlive = true;
  ws.on('pong', () => { ws.isAlive = true; });

  console.log(`[WS] CONNECT id=${playerId} ip=${req.socket.remoteAddress} url=${req.url}`);

  ws.on('message', (raw) => {
    const text = raw.toString();
    try {
      const msg = JSON.parse(text);
      if (!['state', 'shot'].includes(msg.type)) {
        console.log(`[WS] MESSAGE id=${playerId} data=${text}`);
      }

      // Сообщения внутри матча: передаём остальным игрокам комнаты.
      if (ws.room) {
        const room = ws.room;
        if (msg.type === 'state') {
          relay(room, ws, { type: 'state', from: playerId, p: msg.p, y: msg.y, w: msg.w });
          return;
        }
        if (msg.type === 'shot') {
          relay(room, ws, { type: 'shot', from: playerId, o: msg.o, d: msg.d, w: msg.w });
          return;
        }
        if (msg.type === 'hit') {
          const dmg = Math.max(0, Math.min(Number(msg.dmg) || 0, 120));
          room.members.forEach((m) => {
            if (m.playerId === msg.target && m.readyState === WebSocket.OPEN) {
              m.send(JSON.stringify({ type: 'damage', from: playerId, dmg }));
            }
          });
          return;
        }
        if (msg.type === 'dead') { relay(room, ws, { type: 'player_dead', from: playerId }); return; }
        if (msg.type === 'left') { leaveRoom(ws); return; }
        if (msg.type === 'loot_taken') { relay(room, ws, { type: 'loot_taken', from: playerId, i: msg.i }); return; }
      }

      if (msg.type === 'join_queue') {
        const map = msg.map === 'port' ? 'port' : 'forest';

        // Не допускаем повторного добавления одного соединения в очередь.
        if (player && player.queued && currentMap) {
          ws.send(JSON.stringify({ type: 'queued', position: queues[currentMap].findIndex(p => p.id === playerId) + 1, id: playerId, wait_ms: waitMs(currentMap) }));
          return;
        }

        if (queues[map].length >= MAX_PLAYERS) {
          ws.send(JSON.stringify({ type: 'queue_full' }));
          return;
        }

        player = {
          ws,
          id: playerId,
          nickname: msg.nickname || `Игрок${playerId}`,
          joinedAt: Date.now(),
          queued: true
        };
        currentMap = map;
        queues[map].push(player);

        ws.send(JSON.stringify({ type: 'queued', position: queues[map].length, id: playerId, wait_ms: waitMs(map) }));
        broadcastToQueue(map, {
          type: 'queue_update',
          count: queues[map].length,
          max: MAX_PLAYERS,
          map,
          wait_ms: waitMs(map)
        });
        console.log(`[QUEUE] id=${playerId} nickname=${player.nickname} map=${map} count=${queues[map].length}`);
      } else if (msg.type === 'cancel' && currentMap) {
        queues[currentMap] = queues[currentMap].filter(p => p.id !== playerId);
        broadcastToQueue(currentMap, {
          type: 'queue_update',
          count: queues[currentMap].length,
          max: MAX_PLAYERS,
          map: currentMap,
          wait_ms: waitMs(currentMap)
        });
        if (player) player.queued = false;
        ws.send(JSON.stringify({ type: 'cancelled' }));
        console.log(`[QUEUE] CANCEL id=${playerId} map=${currentMap}`);
        currentMap = null;
        player = null;
      } else {
        console.log(`[WS] UNKNOWN_MESSAGE id=${playerId} type=${msg.type}`);
      }
    } catch (error) {
      console.error(`[WS] BAD_MESSAGE id=${playerId}:`, error);
    }
  });

  ws.on('close', (code, reason) => {
    console.log(`[WS] CLOSE id=${playerId} code=${code} reason=${reason.toString()}`);
    leaveRoom(ws);
    if (player && player.queued && currentMap) {
      queues[currentMap] = queues[currentMap].filter(p => p.id !== playerId);
      broadcastToQueue(currentMap, {
        type: 'queue_update',
        count: queues[currentMap].length,
        max: MAX_PLAYERS,
        map: currentMap,
        wait_ms: waitMs(currentMap)
      });
    }
  });

  ws.on('error', (error) => {
    console.error(`[WS] ERROR id=${playerId}:`, error.message);
  });
});

// Пинг каждые 25 секунд: прокси Render не рвёт «тихие» соединения, а мёртвые закрываются.
setInterval(() => {
  wss.clients.forEach((client) => {
    if (client.isAlive === false) return client.terminate();
    client.isAlive = false;
    try { client.ping(); } catch (e) { /* соединение уже закрыто */ }
  });
}, 25000);

server.on('error', (error) => {
  console.error('[HTTP] SERVER ERROR:', error);
});

server.listen(PORT, () => {
  console.log(`REC ZONE server listening on port ${PORT}`);
});