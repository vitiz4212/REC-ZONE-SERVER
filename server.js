const WebSocket = require('ws');
const http = require('http');

const PORT = process.env.PORT || 10000;
const MAX_PLAYERS = 4;
const SEARCH_TIME_MS = 10000;

const server = http.createServer((req, res) => {
  res.writeHead(200, { 'Content-Type': 'text/plain' });
  res.end('REC // ZONE Matchmaking Server is running');
});

const wss = new WebSocket.Server({ server });

let queues = { forest: [], port: [] };
let nextId = 1;

function broadcastToQueue(map, msg) {
  const data = JSON.stringify(msg);
  queues[map].forEach(p => {
    if (p.ws.readyState === WebSocket.OPEN) p.ws.send(data);
  });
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
    composition.push({ slot: i + 1, type: 'player', nickname: p.nickname || `Игрок ${i+1}`, id: p.id });
  });
  for (let i = 0; i < botsNeeded; i++) {
    const slot = realCount + i + 1;
    composition.push({ slot, type: 'bot', nickname: `Бот_${slot}`, id: `bot_${slot}` });
  }

  const startMsg = {
    type: 'match_start',
    matchId,
    composition,
    bots: botsNeeded,
    map: map
  };

  players.forEach(p => {
    if (p.ws.readyState === WebSocket.OPEN) {
      p.ws.send(JSON.stringify(startMsg));
    }
  });

  console.log(`Match ${matchId} | map: ${map} | players: ${realCount} | bots: ${botsNeeded}`);
}

setInterval(() => {
  for (const map of ['forest', 'port']) {
    const q = queues[map];
    if (q.length === 0) continue;
    const oldest = q[0].joinedAt;
    if (Date.now() - oldest >= SEARCH_TIME_MS || q.length >= MAX_PLAYERS) {
      startMatch(map);
    }
  }
}, 500);

wss.on('connection', (ws) => {
  const playerId = nextId++;
  let player = null;
  let currentMap = null;

  ws.on('message', (raw) => {
    try {
      const msg = JSON.parse(raw.toString());
      if (msg.type === 'join_queue') {
        const map = msg.map === 'port' ? 'port' : 'forest';
        if (queues[map].length >= MAX_PLAYERS) {
          ws.send(JSON.stringify({ type: 'queue_full' }));
          return;
        }
        player = { ws, id: playerId, nickname: msg.nickname || `Игрок${playerId}`, joinedAt: Date.now() };
        currentMap = map;
        queues[map].push(player);
        ws.send(JSON.stringify({ type: 'queued', position: queues[map].length, id: playerId }));
        broadcastToQueue(map, { type: 'queue_update', count: queues[map].length, max: MAX_PLAYERS, map: map });
      } else if (msg.type === 'cancel' && currentMap) {
        queues[currentMap] = queues[currentMap].filter(p => p.id !== playerId);
        broadcastToQueue(currentMap, { type: 'queue_update', count: queues[currentMap].length, max: MAX_PLAYERS, map: currentMap });
        ws.send(JSON.stringify({ type: 'cancelled' }));
        currentMap = null;
      }
    } catch (e) {}
  });

  ws.on('close', () => {
    if (player && currentMap) {
      queues[currentMap] = queues[currentMap].filter(p => p.id !== playerId);
      broadcastToQueue(currentMap, { type: 'queue_update', count: queues[currentMap].length, max: MAX_PLAYERS, map: currentMap });
    }
  });
});

server.listen(PORT, () => {
  console.log(`REC ZONE server listening on port ${PORT}`);
});