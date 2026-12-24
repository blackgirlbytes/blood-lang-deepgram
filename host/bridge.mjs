// Deepgram bridge for the Blood SDK.
//
// One process, multiplexing every Deepgram stream and REST call the Blood side
// makes. Speaks newline-delimited JSON on stdio; see docs/sdk-blood-api.md for
// the line protocol. Security rules enforced here:
//   * only api.deepgram.com and agent.deepgram.com, over wss:// or https:// only
//   * certificate verification always on (Node defaults; never disabled)
//   * the credential arrives on stdin and is never logged or echoed
//   * nothing is written to stderr in normal operation

import process from 'node:process';
import WebSocket from 'ws';

const ALLOWED_HOSTS = new Set(['api.deepgram.com', 'agent.deepgram.com']);

const sockets = new Map(); // stream id -> { ws, sentFirst, settings, closed }

function emit(frame) {
  process.stdout.write(JSON.stringify(frame) + '\n');
}

function checkUrl(raw, schemes) {
  let url;
  try {
    url = new URL(raw);
  } catch {
    fatal('bad_url');
    return null;
  }
  if (!schemes.includes(url.protocol) || !ALLOWED_HOSTS.has(url.hostname)) {
    fatal('bad_host');
    return null;
  }
  return url;
}

function fatal(code) {
  emit({ kind: 'fatal', code, message: '' });
  process.exit(1);
}

function sendOn(id, what) {
  const entry = sockets.get(id);
  if (!entry || entry.closed) return;
  // Sends that arrive before the socket finishes its handshake are queued
  // and flushed on open; Deepgram rejects nothing and the caller never has
  // to race the connect.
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
  if (!url) return;
  const ws = new WebSocket(url, { headers: { Authorization: authorization } });
  const entry = { ws, sentFirst: false, settings: settings ?? '', closed: false, pending: [] };
  sockets.set(id, entry);
  ws.on('open', () => {
    for (const what of entry.pending.splice(0)) {
      try {
        ws.send(what);
      } catch (err) {
        emit({ stream: id, kind: 'error', code: 'send_failed', message: brief(err) });
      }
    }
  });
  ws.on('message', (data, isBinary) => {
    if (isBinary) {
      emit({ stream: id, kind: 'bytes', data: data.toString('base64') });
    } else {
      const text = data.toString('utf8');
      emit({ stream: id, kind: 'text', data: text });
      if (!entry.sentFirst) {
        entry.sentFirst = true;
        if (entry.settings) sendOn(id, entry.settings);
      }
    }
  });
  ws.on('close', () => {
    if (!entry.closed) {
      entry.closed = true;
      sockets.delete(id);
      emit({ stream: id, kind: 'closed' });
    }
  });
  ws.on('error', (err) => {
    // An error after the caller asked to close is the handshake teardown
    // ("closed before established"), not a stream failure.
    if (entry.userClosing) return;
    emit({ stream: id, kind: 'error', code: err.code ?? 'socket_error', message: brief(err) });
  });
}

function brief(err) {
  return String(err && err.message ? err.message : '').slice(0, 300);
}

async function doHttp(ref, method, urlText, authorization, contentType, bodyB64) {
  const url = checkUrl(urlText, ['https:']);
  if (!url) return;
  const headers = {};
  if (authorization) headers['Authorization'] = authorization;
  if (contentType) headers['Content-Type'] = contentType;
  let body;
  if (bodyB64) {
    body = Buffer.from(bodyB64, 'base64');
  }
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
    emit({ ref, kind: 'http_error', code: (err && err.code) ?? 'fetch_failed' });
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
      sendOn(msg.stream, msg.data);
      break;
    case 'bytes':
      sendOn(msg.stream, Buffer.from(msg.data, 'base64'));
      break;
    case 'interrupt': {
      let what = '{"type":"Interrupt"}';
      if (typeof msg.offset_ms === 'number') {
        what = `{"type":"Interrupt","playback_offset":{"type":"time_ms","value":${msg.offset_ms}}}`;
      }
      sendOn(msg.stream, what);
      break;
    }
    case 'clear':
      sendOn(msg.stream, '{"type":"Clear"}');
      break;
    case 'close': {
      const entry = sockets.get(msg.stream);
      if (entry && !entry.closed) {
        entry.userClosing = true;
        entry.pending.length = 0;
        // A close that races the handshake cancels the connect instead of
        // waiting for (or erroring on) an established socket.
        if (entry.ws.readyState === entry.ws.OPEN) entry.ws.close();
        else entry.ws.terminate();
      }
      break;
    }
    case 'abort': {
      const entry = sockets.get(msg.stream);
      if (entry && !entry.closed) {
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
  for (const [, entry] of sockets) {
    try {
      if (!entry.closed) entry.ws.terminate();
    } catch {}
  }
  process.exit(code);
}
