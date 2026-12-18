// Angry Birds 2 - Gerçek Zamanlı Oyun Sunucusu (Node.js + WebSocket)
const http = require('http');
const fs = require('fs');
const path = require('path');
const { WebSocketServer } = require('ws');

const PORT = Number(process.env.PORT || 3000);
const DATA_FILE = path.join(__dirname, 'data.json');

let db = {
  clans: {},
  leaderboard: {}
};

function loadDB() {
  try {
    if (fs.existsSync(DATA_FILE)) {
      const parsed = JSON.parse(fs.readFileSync(DATA_FILE, 'utf8'));
      if (parsed && typeof parsed === 'object') {
        db.clans = parsed.clans || {};
        db.leaderboard = parsed.leaderboard || {};
      }
    }
  } catch (err) {
    console.warn('data.json okunamadı, temiz başlatılıyor:', err.message);
  }
}

let saveTimer = null;
function scheduleSave() {
  if (saveTimer) return;
  saveTimer = setTimeout(() => {
    saveTimer = null;
    try {
      fs.writeFileSync(DATA_FILE, JSON.stringify(db, null, 2), 'utf8');
    } catch (err) {
      console.warn('data.json yazılamadı:', err.message);
    }
  }, 600);
}

loadDB();

const clients = new Map();
const mpRooms = new Map();

function safeSend(ws, obj) {
  if (ws && ws.readyState === 1) {
    try { ws.send(JSON.stringify(obj)); } catch (_) {}
  }
}

function getClanSummaryList() {
  return Object.values(db.clans).map(c => ({
    code: c.code,
    name: c.name,
    tag: c.tag || 'AB2',
    emblem: c.emblem || '🦅',
    bannerCol: c.bannerCol || '#2563eb',
    memberCount: Object.keys(c.members || {}).length,
    eventScore: c.eventScore || 0,
    leagueIdx: c.leagueIdx || 0,
    leaguePts: c.leaguePts || 0
  }));
}

function broadcastAll(obj, excludeWs = null) {
  const raw = JSON.stringify(obj);
  for (const ws of clients.keys()) {
    if (ws !== excludeWs && ws.readyState === 1) {
      try { ws.send(raw); } catch (_) {}
    }
  }
}

function broadcastClan(clanCode, obj, excludeWs = null) {
  const raw = JSON.stringify(obj);
  for (const [ws, info] of clients.entries()) {
    if (ws !== excludeWs && info.clanCode === clanCode && ws.readyState === 1) {
      try { ws.send(raw); } catch (_) {}
    }
  }
}

function broadcastRoom(roomCode, obj, excludeWs = null) {
  const room = mpRooms.get(roomCode);
  if (!room) return;
  const raw = JSON.stringify(obj);
  for (const ws of room) {
    if (ws !== excludeWs && ws.readyState === 1) {
      try { ws.send(raw); } catch (_) {}
    }
  }
}

const server = http.createServer((req, res) => {
  res.setHeader('Access-Control-Allow-Origin', '*');
  res.setHeader('Content-Type', 'application/json; charset=utf-8');
  if (req.url === '/clans') {
    res.end(JSON.stringify({ clans: getClanSummaryList() }));
    return;
  }
  if (req.url === '/leaderboard') {
    const list = Object.values(db.leaderboard)
      .sort((a, b) => (b.score || 0) - (a.score || 0))
      .slice(0, 50);
    res.end(JSON.stringify({ leaderboard: list }));
    return;
  }
  res.end(JSON.stringify({
    status: 'ok',
    game: 'Angry Birds 2 Server',
    onlinePlayers: clients.size,
    totalClans: Object.keys(db.clans).length,
    activeRooms: mpRooms.size
  }));
});

const wss = new WebSocketServer({ server, maxPayload: 2 * 1024 * 1024 });

wss.on('connection', (ws) => {
  clients.set(ws, { id: 'p_' + Math.random().toString(36).slice(2, 10), name: 'Oyuncu', clanCode: null, mpRoom: null });
  safeSend(ws, { type: 'server_welcome', onlinePlayers: clients.size, clans: getClanSummaryList() });

  ws.on('message', (buf) => {
    let d;
    try { d = JSON.parse(String(buf)); } catch (_) { return; }
    if (!d || !d.type) return;
    const info = clients.get(ws);
    if (!info) return;

    if (d.type === 'register') {
      if (d.senderId) info.id = String(d.senderId);
      if (d.senderName) info.name = String(d.senderName).slice(0, 24);
      if (typeof d.score === 'number') {
        db.leaderboard[info.id] = {
          name: info.name,
          score: d.score,
          league: d.league || 'Vanilya I',
          updatedAt: Date.now()
        };
        scheduleSave();
      }
      safeSend(ws, { type: 'clan_list', clans: getClanSummaryList() });
      return;
    }

    if (d.type === 'clan_list_req') {
      safeSend(ws, { type: 'clan_list', clans: getClanSummaryList() });
      return;
    }

    if (d.type === 'clan_create' || d.type === 'clan_announce') {
      const code = String(d.clanCode || '').trim().slice(0, 8);
      if (!code) return;
      info.clanCode = code;
      if (!db.clans[code]) {
        db.clans[code] = {
          code,
          name: String(d.name || d.clanName || (info.name + ' Klanı')).slice(0, 24),
          tag: String(d.tag || 'AB2').slice(0, 4).toUpperCase(),
          emblem: String(d.emblem || '🦅').slice(0, 4),
          bannerCol: String(d.bannerCol || '#2563eb'),
          leagueIdx: Number(d.leagueIdx || 0),
          leaguePts: Number(d.leaguePts || 0),
          eventScore: Number(d.eventScore || 0),
          members: {},
          chat: []
        };
      }
      db.clans[code].members[info.id] = { id: info.id, name: info.name, role: d.role || 'Üye', pts: Number(d.pts || 0) };
      scheduleSave();
      broadcastAll({ type: 'clan_list', clans: getClanSummaryList() });
      return;
    }

    if (d.type === 'clan_join') {
      const code = String(d.clanCode || '').trim().slice(0, 8);
      if (!code || !db.clans[code]) return;
      info.clanCode = code;
      const cl = db.clans[code];
      cl.members[info.id] = { id: info.id, name: info.name, role: 'Üye', pts: Number(d.pts || 0) };
      scheduleSave();
      safeSend(ws, {
        type: 'clan_welcome',
        clanCode: code,
        clanName: cl.name,
        tag: cl.tag,
        emblem: cl.emblem,
        bannerCol: cl.bannerCol,
        eventScore: cl.eventScore,
        leaguePts: cl.leaguePts,
        leagueIdx: cl.leagueIdx,
        members: Object.values(cl.members),
        chat: cl.chat.slice(-40)
      });
      broadcastClan(code, Object.assign({}, d, { senderId: info.id, senderName: info.name }), ws);
      broadcastAll({ type: 'clan_list', clans: getClanSummaryList() });
      return;
    }

    if (d.type === 'clan_customize') {
      const code = String(d.clanCode || info.clanCode || '');
      const cl = db.clans[code];
      if (cl) {
        if (d.name) cl.name = String(d.name).slice(0, 24);
        if (d.tag) cl.tag = String(d.tag).slice(0, 4).toUpperCase();
        if (d.emblem) cl.emblem = String(d.emblem).slice(0, 4);
        if (d.bannerCol) cl.bannerCol = String(d.bannerCol);
        scheduleSave();
        broadcastClan(code, d, ws);
        broadcastAll({ type: 'clan_list', clans: getClanSummaryList() });
      }
      return;
    }

    if (d.type === 'clan_chat') {
      const code = String(d.clanCode || info.clanCode || '');
      const cl = db.clans[code];
      if (cl) {
        cl.chat.push({
          who: d.senderName || info.name,
          txt: String(d.txt || '').slice(0, 200),
          voice: d.voice || null,
          ts: d.ts || Date.now()
        });
        if (cl.chat.length > 50) cl.chat.shift();
        scheduleSave();
        broadcastClan(code, d, ws);
      }
      return;
    }

    if (d.type === 'clan_event_pts' || d.type === 'clan_league_pts') {
      const code = String(d.clanCode || info.clanCode || '');
      const cl = db.clans[code];
      if (cl) {
        const pts = Number(d.pts || 0);
        if (d.type === 'clan_event_pts') cl.eventScore = (cl.eventScore || 0) + pts;
        else cl.leaguePts = (cl.leaguePts || 0) + pts;
        if (cl.members[info.id]) cl.members[info.id].pts += pts;
        scheduleSave();
        broadcastClan(code, d, ws);
        broadcastAll({ type: 'clan_list', clans: getClanSummaryList() });
      }
      return;
    }

    if (d.type === 'war_challenge' || d.type === 'war_sync') {
      const target = String(d.warTarget || '');
      if (target) broadcastClan(target, d, ws);
      return;
    }

    if (d.type === 'mp_join' || d.roomCode) {
      const rCode = String(d.roomCode || '');
      if (rCode) {
        if (info.mpRoom && info.mpRoom !== rCode) {
          const old = mpRooms.get(info.mpRoom);
          if (old) { old.delete(ws); if (old.size === 0) mpRooms.delete(info.mpRoom); }
        }
        info.mpRoom = rCode;
        if (!mpRooms.has(rCode)) mpRooms.set(rCode, new Set());
        mpRooms.get(rCode).add(ws);
        if (d.type !== 'mp_join') {
          broadcastRoom(rCode, d, ws);
        }
      }
      return;
    }
  });

  ws.on('close', () => {
    const info = clients.get(ws);
    if (info && info.mpRoom) {
      const room = mpRooms.get(info.mpRoom);
      if (room) { room.delete(ws); if (room.size === 0) mpRooms.delete(info.mpRoom); }
    }
    clients.delete(ws);
  });
});

server.listen(PORT, () => {
  console.log(`Angry Birds 2 Oyun Sunucusu çalışıyor: http://localhost:${PORT}`);
});
