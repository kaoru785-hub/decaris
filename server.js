const http = require('http');
const fs = require('fs');
const path = require('path');
const { WebSocketServer } = require('ws');

const PORT = process.env.PORT || 3000;

// 1. HTTPサーバー（index.html や BGMファイルを配信）
const server = http.createServer((req, res) => {
  let reqPath = req.url === '/' ? '/index.html' : req.url.split('?')[0];
  const filePath = path.join(__dirname, reqPath);
  const ext = path.extname(filePath).toLowerCase();

  const mimeTypes = {
    '.html': 'text/html; charset=utf-8',
    '.js': 'application/javascript; charset=utf-8',
    '.css': 'text/css; charset=utf-8',
    '.png': 'image/png',
    '.jpg': 'image/jpeg',
    '.ico': 'image/x-icon',
    '.mp3': 'audio/mpeg',
    '.wav': 'audio/wav',
    '.ogg': 'audio/ogg'
  };

  fs.readFile(filePath, (err, content) => {
    if (err) {
      res.writeHead(404, { 'Content-Type': 'text/plain; charset=utf-8' });
      res.end('404 Not Found');
      return;
    }
    res.writeHead(200, { 'Content-Type': mimeTypes[ext] || 'application/octet-stream' });
    res.end(content);
  });
});

// 2. WebSocketサーバー（マッチング ＆ 対戦パケット中継）
const wss = new WebSocketServer({ server });

let waitingRecommendPlayer = null; // おすすめルーム待機中の1人
const privateRooms = new Map();    // roomId -> { hostWs, hostRule, hostSpecial }
const activePairs = new Map();     // ws -> opponentWs

function sendJson(ws, type, payload, roomId = '') {
  if (ws && ws.readyState === 1) {
    ws.send(JSON.stringify({ type, payload, roomId }));
  }
}

function cleanupPlayer(ws) {
  if (waitingRecommendPlayer && waitingRecommendPlayer.ws === ws) {
    waitingRecommendPlayer = null;
  }
  for (const [roomId, room] of privateRooms.entries()) {
    if (room.hostWs === ws) {
      privateRooms.delete(roomId);
    }
  }
  const opp = activePairs.get(ws);
  if (opp) {
    activePairs.delete(ws);
    activePairs.delete(opp);
    sendJson(opp, 'NET_OPPONENT_LEFT', {});
  }
}

wss.on('connection', (ws) => {
  ws.on('message', (raw) => {
    let msg;
    try { msg = JSON.parse(raw.toString()); } catch (e) { return; }
    const { type, payload, roomId } = msg;

    // A. おすすめルームの自動マッチング
    if (type === 'REC_SEEK') {
      cleanupPlayer(ws);
      if (waitingRecommendPlayer && waitingRecommendPlayer.ws.readyState === 1) {
        const host = waitingRecommendPlayer;
        waitingRecommendPlayer = null;

        const newRoomId = 'REC_' + Math.random().toString(36).slice(2, 7);
        const adoptedRule = (host.preferOpponent && !payload.preferOpponent) ? payload.rule : host.rule;

        activePairs.set(host.ws, ws);
        activePairs.set(ws, host.ws);

        sendJson(host.ws, 'REC_MATCHED', {
          isHost: true,
          adoptedRule,
          opponentSpecial: payload.special
        }, newRoomId);

        sendJson(ws, 'REC_MATCHED', {
          isHost: false,
          adoptedRule,
          opponentSpecial: host.special
        }, newRoomId);
      } else {
        waitingRecommendPlayer = {
          ws,
          preferOpponent: !!payload.preferOpponent,
          rule: payload.rule,
          special: payload.special
        };
      }
      return;
    }

    // B. プライベートルームの作成（ホスト）
    if (type === 'PRIV_CREATE') {
      cleanupPlayer(ws);
      let code;
      do {
        code = String(Math.floor(1000 + Math.random() * 9000));
      } while (privateRooms.has(code));

      privateRooms.set(code, {
        hostWs: ws,
        hostRule: payload.rule,
        hostSpecial: payload.special
      });
      sendJson(ws, 'PRIV_CREATED', { roomId: code }, code);
      return;
    }

    // C. プライベートルームへの参加（ゲスト）
    if (type === 'PRIV_JOIN') {
      const room = privateRooms.get(roomId);
      if (!room || room.hostWs.readyState !== 1) {
        sendJson(ws, 'PRIV_ERROR', { message: '指定されたルームIDが見つかりません。' });
        return;
      }
      privateRooms.delete(roomId);
      activePairs.set(room.hostWs, ws);
      activePairs.set(ws, room.hostWs);

      sendJson(room.hostWs, 'PRIV_START', {
        isHost: true,
        adoptedRule: room.hostRule,
        opponentSpecial: payload.special
      }, roomId);

      sendJson(ws, 'PRIV_START', {
        isHost: false,
        adoptedRule: room.hostRule,
        opponentSpecial: room.hostSpecial
      }, roomId);
      return;
    }

    // D. 対戦中のパケット（盤面同期・攻撃・スペシャル・エフェクト）を相手へそのまま転送
    const opp = activePairs.get(ws);
    if (opp && opp.readyState === 1) {
      sendJson(opp, type, payload, roomId);
    }
  });

  ws.on('close', () => cleanupPlayer(ws));
  ws.on('error', () => cleanupPlayer(ws));
});

server.listen(PORT, '0.0.0.0', () => {
  console.log(`DECARIS Server running at http://localhost:${PORT}`);
});
