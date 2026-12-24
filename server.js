
const WebSocket = require('ws');
const http = require('http');

const PORT = process.env.PORT || 10000;
const MAX_PLAYERS = 4;
const SEARCH_TIME_MS = 10000;

const server = http.createServer((req, res) => {
  console.log(`[HTTP] ${req.method} ${req.url}`);
  res.writeHead(200, { 'Content-Type': 'text/plain' });
  res.end('REC // ZONE Matchmaking Server is running');
});

const wss = new WebSocket.Server({ server });

let queues = {
  forest: [],
  port: []
};

let nextId = 1;

function broadcastToQueue(map, msg) {
  const data = JSON.stringify(msg);

  queues[map].forEach((player) => {
    if (player.ws.readyState === WebSocket.OPEN) {
      player.ws.send(data);
    }
  });
}

function startMatch(map) {
  const queue = queues[map];

  if (queue.length === 0) return;

  const players = queue.splice(
    0,
    Math.min(queue.length, MAX_PLAYERS)
  );

  const realCount = players.length;
  const botsNeeded = MAX_PLAYERS - realCount;
  const matchId = Date.now().toString(36);

  const composition = [];

  players.forEach((player, index) => {
    composition.push({
      slot: index + 1,
      type: 'player',
      nickname: player.nickname || `Игрок ${index + 1}`,
      id: player.id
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

  const startMsg = {
    type: 'match_start',
    matchId,
    composition,
    bots: botsNeeded,
    map
  };

  players.forEach((player) => {
    if (player.ws.readyState === WebSocket.OPEN) {
      player.ws.send(JSON.stringify(startMsg));
    }
  });

  console.log(
    `[MATCH] ${matchId} | map=${map} | players=${realCount} | bots=${botsNeeded}`
  );
}

setInterval(() => {
  for (const map of ['forest', 'port']) {
    const queue = queues[map];

    if (queue.length === 0) continue;

    const oldest = queue[0].joinedAt;

    if (
      Date.now() - oldest >= SEARCH_TIME_MS ||
      queue.length >= MAX_PLAYERS
    ) {
      startMatch(map);
    }
  }
}, 500);

wss.on('connection', (ws, req) => {
  const playerId = nextId++;
  let player = null;
  let currentMap = null;

  console.log(
    `[WS] CONNECT id=${playerId} ip=${req.socket.remoteAddress} url=${req.url}`
  );

  ws.on('message', (raw) => {
    const text = raw.toString();

    console.log(`[WS] MESSAGE id=${playerId} data=${text}`);

    try {
      const msg = JSON.parse(text);

      if (msg.type === 'join_queue') {
        const map = msg.map === 'port' ? 'port' : 'forest';

        if (player && currentMap) {
          const position = queues[currentMap]
            .findIndex(p => p.id === playerId) + 1;

          ws.send(JSON.stringify({
            type: 'queued',
            position,
            id: playerId
          }));

          return;
        }

        if (queues[map].length >= MAX_PLAYERS) {
          ws.send(JSON.stringify({
            type: 'queue_full'
          }));

          return;
        }

        player = {
          ws,
          id: playerId,
          nickname: msg.nickname || `Игрок${playerId}`,
          joinedAt: Date.now()
        };

        currentMap = map;
        queues[map].push(player);

        ws.send(JSON.stringify({
          type: 'queued',
          position: queues[map].length,
          id: playerId
        }));

        broadcastToQueue(map, {
          type: 'queue_update',
          count: queues[map].length,
          max: MAX_PLAYERS,
          map
        });

        console.log(
          `[QUEUE] id=${playerId} nickname=${player.nickname} map=${map} count=${queues[map].length}`
        );

      } else if (msg.type === 'cancel' && currentMap) {

        queues[currentMap] = queues[currentMap].filter(
          p => p.id !== playerId
        );

        broadcastToQueue(currentMap, {
          type: 'queue_update',
          count: queues[currentMap].length,
          max: MAX_PLAYERS,
          map: currentMap
        });

        ws.send(JSON.stringify({
          type: 'cancelled'
        }));

        console.log(
          `[QUEUE] CANCEL id=${playerId} map=${currentMap}`
        );

        currentMap = null;
        player = null;

      } else {
        console.log(
          `[WS] UNKNOWN_MESSAGE id=${playerId} type=${msg.type}`
        );
      }

    } catch (error) {
      console.error(
        `[WS] BAD_MESSAGE id=${playerId}:`,
        error
      );
    }
  });

  ws.on('close', (code, reason) => {
    console.log(
      `[WS] CLOSE id=${playerId} code=${code} reason=${reason.toString()}`
    );

    if (player && currentMap) {
      queues[currentMap] = queues[currentMap].filter(
        p => p.id !== playerId
      );

      broadcastToQueue(currentMap, {
        type: 'queue_update',
        count: queues[currentMap].length,
        max: MAX_PLAYERS,
        map: currentMap
      });
    }
  });

  ws.on('error', (error) => {
    console.error(
      `[WS] ERROR id=${playerId}:`,
      error.message
    );
  });
});

server.on('error', (error) => {
  console.error('[HTTP] SERVER ERROR:', error);
});

server.listen(PORT, () => {
  console.log(
    `REC ZONE server listening on port ${PORT}`
  );
});
