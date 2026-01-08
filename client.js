#!/usr/bin/env node
const http = require('node:http');
const readline = require('node:readline');

const host = '127.0.0.1';
const port = 3000;
const fs = require('node:fs');
const path = require('node:path');
const idStoreFile = path.join(process.cwd(), '.sse_client_id');

// Parse optional --name or -n argument
const argv = process.argv.slice(2);
let providedName = null;
let providedId = null;
for (let i = 0; i < argv.length; i++) {
  const a = argv[i];
  if (a === '--name' || a === '-n') {
    providedName = argv[i + 1];
    break;
  } else if (a.startsWith('--name=')) {
    providedName = a.split('=')[1];
    break;
  }
  if (a === '--id') {
    providedId = argv[i + 1];
  } else if (a.startsWith('--id=')) {
    providedId = a.split('=')[1];
  }
}

function loadStoredId() {
  try {
    if (fs.existsSync(idStoreFile)) return fs.readFileSync(idStoreFile, 'utf8').trim();
  } catch (err) {}
  return null;
}

function saveStoredId(id) {
  try { fs.writeFileSync(idStoreFile, String(id), 'utf8'); } catch (err) {}
}

function connectSSE(onEvent) {
  const name = providedName || 'anonymous';
  const qs = `?name=${encodeURIComponent(name)}`;
  const options = {
    hostname: host,
    port,
    path: '/events' + qs,
    method: 'GET',
    headers: { Accept: 'text/event-stream' },
  };

  const req = http.request(options, (res) => {
    res.setEncoding('utf8');
    let buffer = '';

    res.on('data', (chunk) => {
      buffer += chunk;
      // events are separated by a blank line
      let parts = buffer.split('\n\n');
      buffer = parts.pop();
      for (const part of parts) {
        handleEventChunk(part, onEvent);
      }
    });

    res.on('end', () => {
      console.log('SSE connection closed by server');
      setTimeout(() => connectSSE(onEvent), 1000); // reconnect after delay
    });
  });

  req.on('error', (err) => {
    console.error('SSE connection error:', err.message);
    setTimeout(() => connectSSE(onEvent), 1000);
  });

  req.end();
}

function handleEventChunk(chunk, onEvent) {
  const lines = chunk.split('\n').map((l) => l.trimRight());
  const dataLines = [];
  let eventName = null;
  for (const line of lines) {
    if (!line) continue;
    if (line.startsWith('event:')) {
      eventName = line.slice('event:'.length).trim();
    } else if (line.startsWith('data:')) {
      dataLines.push(line.slice('data:'.length).trim());
    }
  }
  if (dataLines.length) {
    const dataRaw = dataLines.join('\n');
    try {
      const obj = JSON.parse(dataRaw);
      onEvent(eventName || 'message', obj);
      // persist assigned id from server
      if ((eventName === 'assign' || eventName === 'assign') && obj && obj.id) saveStoredId(obj.id);
    } catch (err) {
      onEvent(eventName || 'message', { text: dataRaw });
    }
  }
}

function postMessage(text) {
  const body = JSON.stringify({ text, time: new Date().toISOString() });
  const options = {
    hostname: host,
    port,
    path: '/message',
    method: 'POST',
    headers: {
      'Content-Type': 'application/json',
      'Content-Length': Buffer.byteLength(body),
    },
  };
  const req = http.request(options, (res) => {
    if (res.statusCode && res.statusCode >= 400) {
      console.error('Failed to send message, status', res.statusCode);
    }
  });
  req.on('error', (err) => console.error('Send error:', err.message));
  req.write(body);
  req.end();
}

// Start SSE connection
function startClient(name) {
  const username = name || 'anonymous';

  connectSSE((event, data) => {
    if (event === 'message') {
      const time = data.time ? `(${data.time})` : '';
      const id = data.id ? `[${data.id}] ` : '';
      const userPrefix = data.user ? `${data.user}: ` : '';
      console.log(`\n${id}${time} ${userPrefix}${data.text}`);
      process.stdout.write('> ');
    }
  });

  // Read user input and send messages
  const rl = readline.createInterface({ input: process.stdin, output: process.stdout });
  process.stdout.write('> ');
  rl.on('line', (line) => {
    const trimmed = line.trim();
    if (!trimmed) {
      process.stdout.write('> ');
      return;
    }
    postMessageWithUser(trimmed, username);
    process.stdout.write('> ');
  });

  rl.on('SIGINT', () => {
    console.log('\nExiting.');
    process.exit(0);
  });
}

function postMessageWithUser(text, user) {
  const msg = { text, time: new Date().toISOString(), user };
  const body = JSON.stringify(msg);
  const options = {
    hostname: host,
    port,
    path: '/message',
    method: 'POST',
    headers: {
      'Content-Type': 'application/json',
      'Content-Length': Buffer.byteLength(body),
    },
  };
  const req = http.request(options, (res) => {
    if (res.statusCode && res.statusCode >= 400) {
      console.error('Failed to send message, status', res.statusCode);
    }
  });
  req.on('error', (err) => console.error('Send error:', err.message));
  req.write(body);
  req.end();
}

// Start the client: use provided name or prompt for one
if (providedName) {
  startClient(providedName);
} else {
  const nameRl = readline.createInterface({ input: process.stdin, output: process.stdout });
  nameRl.question('Display name (leave empty for anonymous): ', (ans) => {
    nameRl.close();
    const chosen = ans && ans.trim() ? ans.trim() : 'anonymous';
    startClient(chosen);
  });
}
