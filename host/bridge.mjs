import process from 'node:process';
import WebSocket from 'ws';

const ALLOWED_HOSTS = new Set(['api.deepgram.com', 'agent.deepgram.com']);

const sockets = new Map();

function emit(frame) {
  process.stdout.write(JSON.stringify(frame) + '\n');
}

function checkUrl(raw, schemes) {
  let url;
  try {
    url = new URL(raw);
  } catch {
    fatal('bad_url');
  }
  if (!schemes.includes(url.protocol) || !ALLOWED_HOSTS.has(url.hostname)) {
    fatal('bad_host');
  }
  return url;
}

function fatal(code) {
  emit({ kind: 'fatal', code, message: '' });
  process.exit(1);
}

function sendOrQueue(id, what) {
  const entry = sockets.get(id);
  if (!entry) return;
  if (entry.ws.readyState !== entry.ws.OPEN) {
    entry.pending.push(what);
    return;
  }
  try {
    entry.ws.send(what);
  } catch (err) {
    emit({ stream: id, kind: 'error', code: 'send_failed', message: brief(err) });
  }
}

function openStream(id, urlText, authorization, settings) {
  const url = checkUrl(urlText, ['wss:']);
  const ws = new WebSocket(url, { headers: { Authorization: authorization } });
  const entry = { ws, sentFirst: false, settings, pending: [] };
  sockets.set(id, entry);
  ws.on('open', () => {
    for (const what of entry.pending.splice(0)) sendOrQueue(id, what);
  });
  ws.on('message', (data, isBinary) => {
    if (isBinary) {
      emit({ stream: id, kind: 'bytes', data: data.toString('base64') });
    } else {
      const text = data.toString('utf8');
      emit({ stream: id, kind: 'text', data: text });
      if (!entry.sentFirst) {
        entry.sentFirst = true;
        if (entry.settings) sendOrQueue(id, entry.settings);
      }
    }
  });
  ws.on('close', () => {
    sockets.delete(id);
    emit({ stream: id, kind: 'closed' });
  });
  ws.on('error', (err) => {
    // An error after the caller asked to close is the handshake teardown
    // ("closed before established"), not a stream failure.
    if (entry.userClosing) return;
    emit({ stream: id, kind: 'error', code: err.code ?? 'socket_error', message: brief(err) });
  });
}

function brief(err) {
  return String(err?.message ?? '').slice(0, 300);
}

async function doHttp(ref, method, urlText, authorization, contentType, bodyB64) {
  const url = checkUrl(urlText, ['https:']);
  const headers = {};
  if (authorization) headers['Authorization'] = authorization;
  if (contentType) headers['Content-Type'] = contentType;
  const body = bodyB64 ? Buffer.from(bodyB64, 'base64') : undefined;
  try {
    const res = await fetch(url, {
      method,
      headers,
      body,
      signal: AbortSignal.timeout(120000),
    });
    const bytes = Buffer.from(await res.arrayBuffer());
    emit({ ref, kind: 'reply', status: res.status, body_b64: bytes.toString('base64') });
  } catch (err) {
    emit({ ref, kind: 'http_error', code: err?.code ?? 'fetch_failed' });
  }
}

function handle(rawLine) {
  let msg;
  try {
    msg = JSON.parse(rawLine);
  } catch {
    fatal('bad_json');
    return;
  }
  switch (msg.op) {
    case 'open':
      openStream(msg.stream, msg.url, msg.authorization, msg.settings);
      break;
    case 'text':
      sendOrQueue(msg.stream, msg.data);
      break;
    case 'bytes':
      sendOrQueue(msg.stream, Buffer.from(msg.data, 'base64'));
      break;
    case 'interrupt': {
      let what = '{"type":"Interrupt"}';
      if (typeof msg.offset_ms === 'number') {
        what = `{"type":"Interrupt","playback_offset":{"type":"time_ms","value":${msg.offset_ms}}}`;
      }
      sendOrQueue(msg.stream, what);
      break;
    }
    case 'clear':
      sendOrQueue(msg.stream, '{"type":"Clear"}');
      break;
    case 'close': {
      const entry = sockets.get(msg.stream);
      if (entry) {
        entry.userClosing = true;
        entry.pending.length = 0;
        entry.ws.close();
      }
      break;
    }
    case 'abort': {
      const entry = sockets.get(msg.stream);
      if (entry) {
        entry.userClosing = true;
        entry.pending.length = 0;
        entry.ws.terminate();
      }
      break;
    }
    case 'http':
      doHttp(msg.ref, msg.method, msg.url, msg.authorization, msg.content_type, msg.body_b64);
      break;
    case 'shutdown':
      shutdown(0);
      break;
    default:
      fatal('bad_op');
  }
}

let buffer = '';
process.stdin.setEncoding('utf8');
process.stdin.on('data', (chunk) => {
  buffer += chunk;
  let nl;
  while ((nl = buffer.indexOf('\n')) >= 0) {
    const line = buffer.slice(0, nl);
    buffer = buffer.slice(nl + 1);
    if (line.trim()) handle(line);
  }
  if (buffer.length > 64 * 1024 * 1024) fatal('input_too_large');
});
process.stdin.on('end', () => shutdown(0));
process.stdin.on('error', () => shutdown(0));
process.on('uncaughtException', () => fatal('bridge_crash'));

function shutdown(code) {
  for (const entry of sockets.values()) {
    try {
      entry.ws.terminate();
    } catch {}
  }
  process.exit(code);
}
