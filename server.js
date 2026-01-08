const http = require('node:http');
const fs = require('node:fs');
const path = require('node:path');

const hostname = '127.0.0.1';
const port = 3000;

// Map of connected SSE clients: res -> { user }
const clients = new Map();

// Persistent message store (in-memory mirror + disk)
const dataDir = path.join(__dirname, 'data');
const messagesFile = path.join(dataDir, 'messages.json');
const usersFile = path.join(dataDir, 'users.json');
let messages = [];
let users = {}; // id -> { name, created, lastSeen }
const MAX_MESSAGES = 1000;

// Ensure data directory exists and load messages
try {
  if (!fs.existsSync(dataDir)) fs.mkdirSync(dataDir, { recursive: true });
  if (fs.existsSync(messagesFile)) {
    const raw = fs.readFileSync(messagesFile, 'utf8');
    messages = JSON.parse(raw) || [];
  }
  if (fs.existsSync(usersFile)) {
    const rawu = fs.readFileSync(usersFile, 'utf8');
    users = JSON.parse(rawu) || {};
  }
} catch (err) {
  console.error('Failed to load messages:', err.message);
  messages = [];
}

function persistMessages() {
  try {
    fs.writeFile(messagesFile, JSON.stringify(messages, null, 2), (err) => {
      if (err) console.error('Failed to persist messages:', err.message);
    });
  } catch (err) {
    console.error('Persist messages error:', err.message);
  }
}

function persistUsers() {
  try {
    fs.writeFile(usersFile, JSON.stringify(users, null, 2), (err) => {
      if (err) console.error('Failed to persist users:', err.message);
    });
  } catch (err) {
    console.error('Persist users error:', err.message);
  }
}

const crypto = require('node:crypto');

function generateId() {
  if (crypto && typeof crypto.randomUUID === 'function') return crypto.randomUUID();
  return (Date.now().toString(36) + Math.random().toString(36).slice(2));
}

function sendEvent(res, data, event = 'message') {
  const payload = `event: ${event}\n` + `data: ${JSON.stringify(data)}\n\n`;
  try {
    res.write(payload);
  } catch (err) {
    // ignore write errors; 'close' will cleanup
  }
}

function sendEventToAll(data, event = 'message') {
  for (const res of clients.keys()) {
    sendEvent(res, data, event);
  }
}

function getClientIp(req) {
  // respect X-Forwarded-For for proxied requests, else use remoteAddress
  const xff = req.headers && (req.headers['x-forwarded-for'] || req.headers['X-Forwarded-For']);
  let ip = null;
  if (xff) {
    ip = String(xff).split(',')[0].trim();
  } else if (req.socket && req.socket.remoteAddress) {
    ip = req.socket.remoteAddress;
  }
  if (!ip) return 'unknown';
  // normalize IPv4-mapped IPv6 addresses like ::ffff:127.0.0.1
  if (ip.startsWith('::ffff:')) ip = ip.slice(7);
  return ip.replace(/[:]/g, '_'); // replace colons for file/key safety
}

const server = http.createServer((req, res) => {
  // CORS preflight handling for convenience when testing from other hosts
  if (req.method === 'OPTIONS') {
    res.writeHead(204, {
      'Access-Control-Allow-Origin': '*',
      'Access-Control-Allow-Methods': 'GET,POST,OPTIONS',
      'Access-Control-Allow-Headers': 'Content-Type',
    });
    return res.end();
  }

  // parse URL and query easily
  const urlObj = new URL(req.url, `http://${hostname}:${port}`);

  if (urlObj.pathname === '/events' && req.method === 'GET') {
    // Establish SSE connection
    res.writeHead(200, {
      'Content-Type': 'text/event-stream; charset=utf-8',
      'Cache-Control': 'no-cache, no-transform',
      Connection: 'keep-alive',
      'Access-Control-Allow-Origin': '*',
    });

    // Send a comment to ensure some proxies don't buffer
    res.write(':ok\n\n');

    const nameParam = urlObj.searchParams.get('name') || 'anonymous';
    // Determine user identity based on client IP/address
    const clientIp = getClientIp(req);
    const assignedId = clientIp;

    if (!users[assignedId]) {
      users[assignedId] = { name: nameParam, created: new Date().toISOString(), lastSeen: new Date().toISOString() };
      // Tell client its assigned id (for debugging/compat)
      sendEvent(res, { id: assignedId }, 'assign');
      persistUsers();
    } else {
      users[assignedId].name = nameParam || users[assignedId].name;
      users[assignedId].lastSeen = new Date().toISOString();
      persistUsers();
    }

    clients.set(res, { id: assignedId });

    // Send history to the new client only
    sendEvent(res, messages, 'history');

    // Announce join to all (include id and name)
    sendEventToAll({ id: assignedId, user: users[assignedId].name, time: new Date().toISOString() }, 'join');

    req.on('close', () => {
      const info = clients.get(res) || {};
      clients.delete(res);
      // If no other connections exist for this id, announce leave
      const stillConnected = Array.from(clients.values()).some((v) => v.id === info.id);
      if (!stillConnected) {
        const name = (users[info.id] && users[info.id].name) || 'anonymous';
        sendEventToAll({ id: info.id, user: name, time: new Date().toISOString() }, 'leave');
      }
    });

    return; // keep connection open
  }

  if (req.url === '/message' && req.method === 'POST') {
    // Collect body
    let body = '';
    req.setEncoding('utf8');
    req.on('data', (chunk) => (body += chunk));
    req.on('end', () => {
      let payload;
      try {
        const parsed = JSON.parse(body);
        if (parsed && typeof parsed === 'object') {
          // Preserve any provided fields, ensure id/time/text exist
          payload = Object.assign({ id: Date.now(), time: new Date().toISOString(), text: '' }, parsed);
          payload.id = payload.id || Date.now();
          payload.time = payload.time || new Date().toISOString();
          payload.text = payload.text != null ? String(payload.text) : '';
        } else {
          payload = { id: Date.now(), text: String(parsed), time: new Date().toISOString() };
        }
      } catch (err) {
        // treat body as plain text
        payload = { id: Date.now(), text: body, time: new Date().toISOString() };
      }

      // Determine sender identity from request IP (preferred) or payload
      const senderIp = getClientIp(req);
      if (!payload.userId) payload.userId = senderIp;
      if (users[senderIp]) {
        payload.user = users[senderIp].name;
      } else if (payload.user && typeof payload.user === 'string') {
        // keep supplied name
      } else if (payload.id && users[payload.id]) {
        payload.user = users[payload.id].name;
      }

      // Broadcast to all connected SSE clients
      sendEventToAll(payload, 'message');

      // Persist message
      messages.push(payload);
      if (messages.length > MAX_MESSAGES) messages = messages.slice(-MAX_MESSAGES);
      persistMessages();

      // Respond to sender
      res.writeHead(204, { 'Access-Control-Allow-Origin': '*' });
      res.end();
    });

    return;
  }

  // Serve a simple browser client at root
  if (req.url === '/' && req.method === 'GET') {
    const indexPath = path.join(__dirname, 'public', 'index.html');
    fs.readFile(indexPath, 'utf8', (err, data) => {
      if (err) {
        res.writeHead(200, { 'Content-Type': 'text/plain; charset=utf-8' });
        return res.end('SSE message server running\n');
      }
      res.writeHead(200, { 'Content-Type': 'text/html; charset=utf-8' });
      res.end(data);
    });
    return;
  }

  // Not found
  res.writeHead(404, { 'Content-Type': 'text/plain' });
  res.end('Not found');
});

server.listen(port, hostname, () => {
  console.log(`Server running at http://${hostname}:${port}/`);
});