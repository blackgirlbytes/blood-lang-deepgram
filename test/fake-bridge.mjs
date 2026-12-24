// Fake Deepgram bridge for the SDK's automated tests: same line protocol and
// host rules as host/bridge.mjs, but canned Deepgram behavior instead of
// sockets. No network, synthetic data only.
import process from 'node:process';

const ALLOWED_HOSTS = new Set(['api.deepgram.com', 'agent.deepgram.com']);
const streams = new Map();

function emit(frame) {
  process.stdout.write(JSON.stringify(frame) + '\n');
}

function textFrame(id, obj) {
  emit({ stream: id, kind: 'text', data: JSON.stringify(obj) });
}

function bytesFrame(id, arr) {
  emit({ stream: id, kind: 'bytes', data: Buffer.from(arr).toString('base64') });
}

function checkHost(url, schemes) {
  let u;
  try {
    u = new URL(url);
  } catch {
    process.exit(1);
    return null;
  }
  if (!schemes.includes(u.protocol) || !ALLOWED_HOSTS.has(u.hostname)) {
    emit({ kind: 'fatal', code: 'bad_host', message: '' });
    process.exit(1);
    return null;
  }
  return u;
}

function classify(pathname) {
  if (pathname === '/v2/listen') return 'stt2';
  if (pathname === '/v1/listen') return 'stt1';
  if (pathname === '/v2/speak') return 'tts2';
  if (pathname === '/v1/speak') return 'tts1';
  if (pathname === '/v1/agent/converse') return 'agent';
  return 'generic';
}

function handleText(id, entry, text) {
  let msg;
  try {
    msg = JSON.parse(text);
  } catch {
    emit({ stream: id, kind: 'error', code: 'bad_json', message: '' });
    return;
  }
  switch (msg.type) {
    case 'Speak':
      if (!entry.spoke) {
        entry.spoke = true;
        if (entry.kind === 'tts2') {
          textFrame(id, { type: 'SpeechStarted', speech_id: 'dg_sp_deadbeef01' });
          bytesFrame(id, [1, 2, 3, 4]);
          bytesFrame(id, [5, 6, 7, 8]);
        } else {
          bytesFrame(id, [9, 9]);
        }
      } else {
        bytesFrame(id, [2, 2]);
      }
      break;
    case 'Flush':
      if (entry.kind === 'tts2') {
        textFrame(id, { type: 'Flushed' });
        textFrame(id, {
          type: 'SpeechMetadata',
          speech_id: 'dg_sp_deadbeef01',
          audio_duration_ms: 1200,
          input_character_count: 13,
          billable_character_count: 13,
        });
      } else {
        textFrame(id, { type: 'Flushed' });
      }
      break;
    case 'Clear':
      // Stale audio that must be dropped by the SDK until Cleared arrives.
      bytesFrame(id, [7, 7]);
      textFrame(id, { type: 'Cleared' });
      break;
    case 'Settings':
      textFrame(id, { type: 'SettingsApplied' });
      textFrame(id, { type: 'UserStartedSpeaking' });
      bytesFrame(id, [0, 1, 0, 1]);
      textFrame(id, { type: 'AgentStartedSpeaking' });
      textFrame(id, { type: 'ConversationText', role: 'assistant', content: 'A synthetic greeting.' });
      textFrame(id, { type: 'AgentAudioDone' });
      break;
    case 'CloseStream':
    case 'Close':
      emit({ stream: id, kind: 'closed' });
      streams.delete(id);
      break;
    default:
      break;
  }
}

function handle(msg) {
  switch (msg.op) {
    case 'open': {
      const u = checkHost(msg.url, ['wss:']);
      if (!u) return;
      const entry = { kind: classify(u.pathname), bytes: 0, spoke: false, settings: msg.settings ?? '' };
      streams.set(msg.stream, entry);
      if (entry.kind === 'stt2') {
        textFrame(msg.stream, { type: 'Connected', request_id: 'fake' });
      }
      if (entry.kind === 'agent') {
        textFrame(msg.stream, { type: 'Welcome', request_id: 'fake' });
        // The real bridge forwards the open-time settings right after the
        // server's first message; mirror that here.
        if (entry.settings) handleText(msg.stream, entry, entry.settings);
      }
      break;
    }
    case 'text': {
      const entry = streams.get(msg.stream);
      if (entry) handleText(msg.stream, entry, msg.data);
      break;
    }
    case 'bytes': {
      const entry = streams.get(msg.stream);
      if (!entry) break;
      entry.bytes += 1;
      if (entry.kind === 'stt2' && entry.bytes === 3) {
        textFrame(msg.stream, {
          type: 'TurnInfo',
          event: 'EndOfTurn',
          turn_index: 0,
          sequence_id: 7,
          transcript: 'sample',
          end_of_turn_confidence: 0.9,
        });
      }
      if (entry.kind === 'stt1') {
        textFrame(msg.stream, {
          type: 'Results',
          channel: { alternatives: [{ transcript: 'hello', confidence: 0.98 }] },
          is_final: true,
        });
      }
      break;
    }
    case 'interrupt': {
      // Stale in-flight audio first, then the reconciliation report.
      bytesFrame(msg.stream, [4, 4]);
      const hadOffset = typeof msg.offset_ms === 'number';
      const report = {
        type: 'SpeechInterrupted',
        audio_played_ms: hadOffset ? msg.offset_ms : 0,
        metadata: {
          speech_id: 'dg_sp_deadbeef01',
          audio_duration_ms: 1200,
          input_character_count: 13,
          billable_character_count: 13,
        },
      };
      if (hadOffset) {
        report.text_spoken = 'one two';
        report.text_remaining = 'three';
      }
      textFrame(msg.stream, report);
      break;
    }
    case 'clear': {
      const entry = streams.get(msg.stream);
      if (entry) handleText(msg.stream, entry, '{"type":"Clear"}');
      break;
    }
    case 'close':
    case 'abort':
      if (streams.has(msg.stream)) {
        emit({ stream: msg.stream, kind: 'closed' });
        streams.delete(msg.stream);
      }
      break;
    case 'http': {
      const u = checkHost(msg.url, ['https:']);
      if (!u) return;
      const forced = /[?&]status=(\d+)/.exec(u.search);
      if (forced) {
        emit({ ref: msg.ref, kind: 'reply', status: Number(forced[1]), body_b64: '' });
        return;
      }
      if (u.pathname === '/v1/listen') {
        const body = JSON.stringify({
          metadata: { request_id: 'fake', duration: 1.5 },
          results: { channels: [{ alternatives: [{ transcript: 'hello', confidence: 0.98 }] }] },
        });
        emit({ ref: msg.ref, kind: 'reply', status: 200, body_b64: Buffer.from(body).toString('base64') });
        return;
      }
      if (u.pathname === '/v1/speak' || u.pathname === '/v2/speak') {
        emit({ ref: msg.ref, kind: 'reply', status: 200, body_b64: Buffer.from([1, 2, 3, 4]).toString('base64') });
        return;
      }
      emit({ ref: msg.ref, kind: 'reply', status: 404, body_b64: '' });
      break;
    }
    case 'shutdown':
      process.exit(0);
      break;
    default:
      process.exit(1);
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
    if (line.trim()) handle(JSON.parse(line));
  }
});
process.stdin.on('end', () => process.exit(0));
