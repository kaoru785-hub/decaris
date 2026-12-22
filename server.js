const http = require('http');
const fs = require('fs');
const path = require('path');
const { WebSocketServer } = require('ws');

const PORT = process.env.PORT || 3000;
const MAX_ONLINE_PLAYERS = 100; // ★ サーバーの最大同時接続人数（100人上限）

const server = http.createServer((req, res) => {
  // ★ %20（半角スペース）や日本語ファイル名を正しく元のファイル名に戻す
  let rawPath = req.url === '/' ? '/index.html' : req.url.split('?')[0];
  let reqPath;
  try {
    reqPath = decodeURIComponent(rawPath);
  } catch (e) {
    reqPath = rawPath;
  }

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
    '.ogg': 'audio/ogg',
    '.mp4': 'video/mp4',
    '.webm': 'video/webm'
  };

  fs.stat(filePath, (err, stat) => {
    if (err || !stat.isFile()) {
      res.writeHead(404, { 'Content-Type': 'text/plain; charset=utf-8' });
      res.end('404 Not Found');
      return;
    }

    const contentType = mimeTypes[ext] || 'application/octet-stream';
    const range = req.headers.range;

    // ブラウザからのシーク・ループ再読み込み（Rangeヘッダー）に対応
    if (range) {
      const parts = range.replace(/bytes=/, '').split('-');
      const start = parseInt(parts[0], 10);
      const end = parts[1] ? parseInt(parts[1], 10) : stat.size - 1;
      const chunkSize = (end - start) + 1;

      res.writeHead(206, {
        'Content-Range': `bytes ${start}-${end}/${stat.size}`,
        'Accept-Ranges': 'bytes',
        'Content-Length': chunkSize,
        'Content-Type': contentType
      });
      fs.createReadStream(filePath, { start, end }).pipe(res);
    } else {
      res.writeHead(200, {
        'Content-Length': stat.size,
        'Accept-Ranges': 'bytes',
        'Content-Type': contentType
      });
      fs.createReadStream(filePath).pipe(res);
    }
  });
});

const wss = new WebSocketServer({ server });

const recommendQueue = [];      // { ws, rating, name, preferOpponent, rule, special }
const privateRooms = new Map(); // roomId -> { hostWs, hostRating, hostName, hostRule, hostSpecial }
const activePairs = new Map();  // ws -> opponentWs

function sendJson(ws, type, payload, roomId = '') {
  if (ws && ws.readyState === 1) {
    ws.send(JSON.stringify({ type, payload, roomId }));
  }
}

// ★ 全プレイヤーに「現在のオンライン人数 / 最大人数」を配信する
function broadcastServerStats() {
  let count = 0;
  wss.clients.forEach(client => {
    if (client.readyState === 1) count++;
  });
  wss.clients.forEach(client => {
    sendJson(client, 'SERVER_STATS', { onlineCount: count, maxCount: MAX_ONLINE_PLAYERS });
  });
}

function cleanupPlayer(ws) {
  for (let i = recommendQueue.length - 1; i >= 0; i--) {
    if (recommendQueue[i].ws === ws || recommendQueue[i].ws.readyState !== 1) {
      recommendQueue.splice(i, 1);
    }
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
  // 最大人数オーバー時は満員通知を送って切断
  if (wss.clients.size > MAX_ONLINE_PLAYERS) {
    sendJson(ws, 'SERVER_FULL', { maxCount: MAX_ONLINE_PLAYERS });
    ws.close();
    return;
  }

  // 新規接続時に全員の人数表示を更新
  broadcastServerStats();

  ws.on('message', (raw) => {
    let msg;
    try { msg = JSON.parse(raw.toString()); } catch (e) { return; }
    const { type, payload, roomId } = msg;

    // 統計リクエスト（ロビーを開いた時）
    if (type === 'PING_STATS') {
      broadcastServerStats();
      return;
    }

    // A. おすすめルーム（レート近接マッチング ＋ プレイヤー名交換）
    if (type === 'REC_SEEK') {
      cleanupPlayer(ws);
      const myRating = Number(payload.rating || 2000);
      const myName = String(payload.name || 'PLAYER').slice(0, 12);

      let bestIdx = -1;
      let minDiff = Infinity;
      for (let i = 0; i < recommendQueue.length; i++) {
        const cand = recommendQueue[i];
        if (cand.ws === ws || cand.ws.readyState !== 1) continue;
        const diff = Math.abs(cand.rating - myRating);
        if (diff < minDiff) {
          minDiff = diff;
          bestIdx = i;
        }
      }

      if (bestIdx !== -1) {
        const host = recommendQueue.splice(bestIdx, 1)[0];
        const newRoomId = 'REC_' + Math.random().toString(36).slice(2, 7);
        const adoptedRule = (host.preferOpponent && !payload.preferOpponent) ? payload.rule : host.rule;

        activePairs.set(host.ws, ws);
        activePairs.set(ws, host.ws);

        sendJson(host.ws, 'REC_MATCHED', {
          isHost: true,
          isRated: true,
          adoptedRule,
          opponentSpecial: payload.special,
          opponentRating: myRating,
          opponentName: myName
        }, newRoomId);

        sendJson(ws, 'REC_MATCHED', {
          isHost: false,
          isRated: true,
          adoptedRule,
          opponentSpecial: host.special,
          opponentRating: host.rating,
          opponentName: host.name
        }, newRoomId);
      } else {
        recommendQueue.push({
          ws,
          rating: myRating,
          name: myName,
          preferOpponent: !!payload.preferOpponent,
          rule: payload.rule,
          special: payload.special
        });
      }
      return;
    }

    // B. プライベートルーム作成（ホスト名保存）
    if (type === 'PRIV_CREATE') {
      cleanupPlayer(ws);
      let code;
      do {
        code = String(Math.floor(1000 + Math.random() * 9000));
      } while (privateRooms.has(code));

      privateRooms.set(code, {
        hostWs: ws,
        hostRating: Number(payload.rating || 2000),
        hostName: String(payload.name || 'PLAYER').slice(0, 12),
        hostRule: payload.rule,
        hostSpecial: payload.special
      });
      sendJson(ws, 'PRIV_CREATED', { roomId: code }, code);
      return;
    }

    // C. プライベートルーム参加（お互いの名前交換）
    if (type === 'PRIV_JOIN') {
      const room = privateRooms.get(roomId);
      if (!room || room.hostWs.readyState !== 1) {
        sendJson(ws, 'PRIV_ERROR', { message: '指定されたルームIDが見つかりません。' });
        return;
      }
      privateRooms.delete(roomId);
      activePairs.set(room.hostWs, ws);
      activePairs.set(ws, room.hostWs);

      const guestName = String(payload.name || 'PLAYER').slice(0, 12);

      sendJson(room.hostWs, 'PRIV_START', {
        isHost: true,
        isRated: false,
        adoptedRule: room.hostRule,
        opponentSpecial: payload.special,
        opponentRating: Number(payload.rating || 2000),
        opponentName: guestName
      }, roomId);

      sendJson(ws, 'PRIV_START', {
        isHost: false,
        isRated: false,
        adoptedRule: room.hostRule,
        opponentSpecial: room.hostSpecial,
        opponentRating: room.hostRating,
        opponentName: room.hostName
      }, roomId);
      return;
    }

    // D. 対戦中パケット転送
    const opp = activePairs.get(ws);
    if (opp && opp.readyState === 1) {
      sendJson(opp, type, payload, roomId);
    }
  });

  ws.on('close', () => {
    cleanupPlayer(ws);
    broadcastServerStats();
  });
  ws.on('error', () => {
    cleanupPlayer(ws);
    broadcastServerStats();
  });
});

server.listen(PORT, '0.0.0.0', () => {
  console.log(`DECARIS Server running at http://localhost:${PORT}`);
});
