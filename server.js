'use strict';
// REC // ZONE authoritative matchmaking + lightweight server-side bot simulation.
const http = require('http');
const WebSocket = require('ws');
const jwt = require('jsonwebtoken');
const PORT = Number(process.env.PORT || 10000);
const MAX_PLAYERS = 4, SEARCH_TIME_MS = 10000, TICK_MS = 100;
const JWT_SECRET = process.env.JWT_SECRET;
if (!JWT_SECRET) throw new Error('JWT_SECRET is required (same value as account service)');
const queues = { forest: [], port: [] };
const rooms = new Map();
let nextConnectionId = 1, nextPlayerId = 1, nextRoomId = 1;
const server = http.createServer((req,res)=>{
  if (req.url === '/health') { res.writeHead(200,{'content-type':'application/json'}); return res.end(JSON.stringify({ok:true,rooms:rooms.size,queues:{forest:queues.forest.length,port:queues.port.length}})); }
  res.writeHead(200,{'content-type':'text/plain'}); res.end('REC // ZONE game server');
});
const wss = new WebSocket.Server({server, maxPayload: 64*1024});
function send(ws,obj){ if(ws.readyState===WebSocket.OPEN) ws.send(JSON.stringify(obj)); }
function broadcast(room,obj,except=null){ const s=JSON.stringify(obj); for(const m of room.members) if(m!==except&&m.readyState===WebSocket.OPEN)m.send(s); }
function queueUpdate(map){const q=queues[map], wait=q.length?Math.max(0,SEARCH_TIME_MS-(Date.now()-q[0].joinedAt)):SEARCH_TIME_MS; for(const p of q)send(p.ws,{type:'queue_update',count:q.length,max:MAX_PLAYERS,map,wait_ms:wait});}
function leave(ws){ if(ws.room){const r=ws.room;ws.room=null;r.members.delete(ws);broadcast(r,{type:'player_left',from:ws.playerId});if(!r.members.size)rooms.delete(r.id);} if(ws.queueMap){const m=ws.queueMap;queues[m]=queues[m].filter(p=>p.ws!==ws);ws.queueMap=null;queueUpdate(m);} }
function createBots(room,count){const bounds=room.map==='port'?{minX:-112,maxX:345,minZ:-230,maxZ:235}:{minX:-450,maxX:450,minZ:-450,maxZ:450};for(let i=0;i<count;i++){const id=-(i+1);const x=rand(bounds.minX,bounds.maxX),z=rand(bounds.minZ,bounds.maxZ);room.bots.set(id,{id,nick:`Бот_${i+1}`,faction:i%3===0?'raider':'scav',x,z,yaw:0,hp:100,think:0,fire:rand(.8,2),wanderX:rand(bounds.minX,bounds.maxX),wanderZ:rand(bounds.minZ,bounds.maxZ),weapon:'ak74m',alive:true,bounds});}}
function rand(a,b){return a+Math.random()*(b-a);}
function startMatch(map){const q=queues[map];if(!q.length)return;const players=q.splice(0,MAX_PLAYERS);const id=`${Date.now().toString(36)}-${nextRoomId}`;const room={id:String(nextRoomId++),matchId:id,map,seed:Math.floor(Math.random()*2e9)+1,members:new Set(),bots:new Map(),lootTaken:new Set(),lastTick:Date.now()};rooms.set(room.id,room);const squadBots=Math.max(0,MAX_PLAYERS-players.length);createBots(room,map==='port'?16:12);const roster=players.map((p,i)=>({id:p.id,nick:p.nickname,slot:i+1}));players.forEach((p,i)=>{p.ws.queueMap=null;p.ws.room=room;p.ws.playerId=p.id;room.members.add(p.ws);send(p.ws,{type:'match_start',matchId:id,roomId:room.id,composition:[...roster,...[...room.bots.values()].slice(0,squadBots).map((b,i)=>({id:b.id,nickname:b.nick,slot:players.length+i+1,type:'bot'}))],bots:squadBots,map,you:p.id,slot:i+1,seed:room.seed,players:[...roster,...[...room.bots.values()].map(b=>({id:b.id,nick:b.nick,slot:-b.id,type:'bot'}))]});});console.log(`[MATCH] ${id} map=${map} real=${players.length} squadBots=${squadBots} worldBots=${room.bots.size}`);}
function finiteVec(v){return Array.isArray(v)&&v.length===3&&v.every(n=>Number.isFinite(Number(n)));}
function tickRoom(room,dt){const live=[...room.members].filter(w=>w.readyState===WebSocket.OPEN&&w.position);for(const b of room.bots.values()){if(!b.alive)continue;let target=null,best=36;for(const w of live){const p=w.position,d=Math.hypot(p.x-b.x,p.z-b.z);if(d<best){best=d;target=w;}} if(target){const dx=target.position.x-b.x,dz=target.position.z-b.z;b.yaw=Math.atan2(-dx,-dz);if(best>8){b.x+=dx/best*2.7*dt;b.z+=dz/best*2.7*dt;}else{b.fire-=dt;if(b.fire<=0){b.fire=rand(1.2,2.1);send(target,{type:'damage',from:b.id,dmg:rand(5,9),bot:true});broadcast(room,{type:'bot_shot',id:b.id,o:[b.x,1.3,b.z],d:[dx/best,0,dz/best],w:b.weapon},target);}}}else{const dx=b.wanderX-b.x,dz=b.wanderZ-b.z,d=Math.hypot(dx,dz);if(d<2){b.wanderX=rand(b.bounds.minX,b.bounds.maxX);b.wanderZ=rand(b.bounds.minZ,b.bounds.maxZ);}else{b.x+=dx/d*1.9*dt;b.z+=dz/d*1.9*dt;b.yaw=Math.atan2(-dx,-dz);}}}
  const botStates=[...room.bots.values()].filter(b=>b.alive).map(b=>({id:b.id,nick:b.nick,p:[b.x,0,b.z],y:b.yaw,w:b.weapon,hp:b.hp,faction:b.faction}));if(botStates.length)broadcast(room,{type:'bot_state',bots:botStates});}
setInterval(()=>{for(const map of ['forest','port'])if(queues[map].length&&(queues[map].length>=MAX_PLAYERS||Date.now()-queues[map][0].joinedAt>=SEARCH_TIME_MS))startMatch(map);const now=Date.now();for(const room of rooms.values()){const dt=Math.min(.25,(now-room.lastTick)/1000);room.lastTick=now;tickRoom(room,dt);}},TICK_MS);
wss.on('connection',(ws)=>{const cid=nextConnectionId++;ws.isAlive=true;ws.on('pong',()=>ws.isAlive=true);ws.on('message',raw=>{let m;try{m=JSON.parse(raw.toString());}catch{return send(ws,{type:'error',code:'BAD_JSON'});}try{
  if(m.type==='auth'){const token=String(m.token||'');const decoded=jwt.verify(token,JWT_SECRET,{issuer:'rec-zone-auth',audience:'rec-zone-game'});ws.accountId=decoded.sub;ws.playerId=nextPlayerId++;ws.nickname=decoded.nickname;return send(ws,{type:'auth_ok',accountId:ws.accountId,playerId:ws.playerId,nickname:ws.nickname});}
  if(m.type==='join_queue'){if(!ws.accountId)return send(ws,{type:'error',code:'AUTH_REQUIRED'});if(ws.room||ws.queueMap)return send(ws,{type:'error',code:'ALREADY_IN_SESSION'});const map=m.map==='port'?'port':'forest';const q=queues[map];const p={ws,id:ws.playerId,accountId:ws.accountId,nickname:ws.nickname,joinedAt:Date.now()};q.push(p);ws.queueMap=map;send(ws,{type:'queued',position:q.length,id:p.id,wait_ms:Math.max(0,SEARCH_TIME_MS-(Date.now()-q[0].joinedAt))});queueUpdate(map);return;}
  if(m.type==='cancel'){if(ws.queueMap){const map=ws.queueMap;queues[map]=queues[map].filter(p=>p.ws!==ws);ws.queueMap=null;queueUpdate(map);}return send(ws,{type:'cancelled'});}
  const room=ws.room;if(!room)return send(ws,{type:'error',code:'NOT_IN_MATCH'});
  if(m.type==='state'){if(!finiteVec(m.p))return;ws.position={x:Number(m.p[0]),y:Number(m.p[1]),z:Number(m.p[2])};ws.yaw=Number(m.y)||0;ws.weapon=String(m.w||'');broadcast(room,{type:'state',from:ws.playerId,p:m.p,y:ws.yaw,w:ws.weapon},ws);return;}
  if(m.type==='shot'){if(!finiteVec(m.o)||!finiteVec(m.d))return;broadcast(room,{type:'shot',from:ws.playerId,o:m.o,d:m.d,w:String(m.w||'')},ws);return;}
  if(m.type==='hit'){// Server owns bot HP; player-vs-player still awaits server-side raycast validation.
    const targetId=Number(m.target),dmg=Math.max(0,Math.min(Number(m.dmg)||0,35));
    if(room.bots.has(targetId)){const bot=room.bots.get(targetId);if(bot.alive){bot.hp-=dmg;if(bot.hp<=0){bot.hp=0;bot.alive=false;broadcast(room,{type:'bot_dead',id:bot.id,from:ws.playerId});}else broadcast(room,{type:'bot_hit',id:bot.id,hp:bot.hp});}return;}
    for(const peer of room.members)if(peer.playerId===targetId){send(peer,{type:'damage',from:ws.playerId,dmg});break;}return;}
  if(m.type==='loot_taken'){const index=Number(m.i);if(!Number.isInteger(index)||index<0||room.lootTaken.has(index))return;room.lootTaken.add(index);broadcast(room,{type:'loot_taken',from:ws.playerId,i:index});return;}
  if(m.type==='left'){leave(ws);return;}
 }catch(e){send(ws,{type:'error',code:'INVALID_TOKEN_OR_MESSAGE'});}});
 ws.on('close',()=>leave(ws));ws.on('error',e=>console.error('[WS]',cid,e.message));});
setInterval(()=>{for(const c of wss.clients){if(!c.isAlive){c.terminate();continue;}c.isAlive=false;c.ping();}},25000);
server.listen(PORT,()=>console.log(`REC ZONE game server listening ${PORT}`));
