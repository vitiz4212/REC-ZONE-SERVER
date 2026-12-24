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

let queue = [];
let nextId = 1;

function broadcastToQueue(msg) {
  const data = JSON.stringify(msg);
  queue.forEach(p => {
    if (p.ws.readyState === WebSocket.OPEN) p.ws.send(data);
  });
}

function startMatch() {
  if (queue.length === 0) return;

  // Берём строго не больше MAX_PLAYERS
  const players = queue.splice(0, Math.min(queue.length, MAX_PLAYERS));
  const realCount = players.length;
  const botsNeeded = MAX_PLAYERS - realCount;
  const matchId = Date.now().toString(36);

  // Сервер сам выбирает карту
  const maps = ['forest', 'port'];
  const chosenMap = maps[Math.floor(Math.random() * maps.length)];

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
    map: chosenMap
  };

  players.forEach(p => {
    if (p.ws.readyState === WebSocket.OPEN) {
      p.ws.send(JSON.stringify(startMsg));
    }
  });

  console.log(`Match ${matchId} started | players: ${realCount} | bots: ${botsNeeded} | map: ${chosenMap}`);
}

setInterval(() => {
  if (queue.length === 0) return;
  const oldest = queue[0].joinedAt;
  if (Date.now() - oldest >= SEARCH_TIME_MS || queue.length >= MAX_PLAYERS) {
    startMatch();
  }
}, 500);

wss.on('connection', (ws) => {
  const playerId = nextId++;
  let player = null;

  ws.on('message', (raw) => {
    try {
      const msg = JSON.parse(raw.toString());
      if (msg.type === 'join_queue') {
        // Не пускаем больше MAX_PLAYERS в очередь
        if (queue.length >= MAX_PLAYERS) {
          ws.send(JSON.stringify({ type: 'queue_full' }));
          return;
        }
        player = { ws, id: playerId, nickname: msg.nickname || `Игрок${playerId}`, joinedAt: Date.now() };
        queue.push(player);
        ws.send(JSON.stringify({ type: 'queued', position: queue.length, id: playerId }));
        broadcastToQueue({ type: 'queue_update', count: Math.min(queue.length, MAX_PLAYERS), max: MAX_PLAYERS });
        console.log(`Player ${playerId} joined. Queue: ${queue.length}`);
      } else if (msg.type === 'cancel') {
        queue = queue.filter(p => p.id !== playerId);
        broadcastToQueue({ type: 'queue_update', count: Math.min(queue.length, MAX_PLAYERS), max: MAX_PLAYERS });
        ws.send(JSON.stringify({ type: 'cancelled' }));
      }
    } catch (e) {
      console.error('Bad message', e);
    }
  });

  ws.on('close', () => {
    if (player) {
      queue = queue.filter(p => p.id !== playerId);
      broadcastToQueue({ type: 'queue_update', count: Math.min(queue.length, MAX_PLAYERS), max: MAX_PLAYERS });
    }
  });
});

server.listen(PORT, () => {
  console.log(`REC ZONE server listening on port ${PORT}`);
});