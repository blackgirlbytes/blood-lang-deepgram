# Deepgram SDK for Blood

An idiomatic [Blood](https://github.com/anomalyco/blood) package for the
Deepgram API. The Blood API is the product: a Blood program imports the
`deepgram` package, provides the transport layer, and calls typed functions.
There is no JavaScript API; Node appears only as a small internal TLS bridge
process (`host/bridge.mjs`) that multiplexes every stream and REST call over
one child process, with certificate verification always on.

## What it covers

- **Prerecorded STT** — `Client.transcribe` (REST, `/v1/listen`, WAV/MP3/FLAC or raw linear16).
- **Streaming STT** — `Client.listen` (v1 websocket) and `Client.flux` (v2 websocket with turn detection, including eager end-of-turn).
- **TTS** — `Client.speak` / `Client.flux_speak` (REST batch) and `Client.speak_stream` / `Client.flux_speak_stream` (websocket, preferred for replies).
- **Voice Agent** — `Client.agent` (`agent.deepgram.com/v1/agent/converse`, Settings sent automatically after Welcome).

## Install

The SDK is a path dependency. In the app's `package.blood`:

```blood
Package {
    name: "app"
    deps: [
        Dep { name: "deepgram", source: .Path { path: "../sdk" }, caps: [.Process, .Env] }
    ]
}
```

Requirements: `blood pkg lock`, Node 22+ on `PATH`, and one run of
`npm ci --ignore-scripts` inside `sdk/` (the pinned `ws` package).

## Use

Provide the transport at the root of `main`; one bridge process multiplexes
everything:

```blood
provide { std.sys.SystemProcess, deepgram.Node(deepgram.Node.from_env()?), std.tasks.PoolTasks } {
    let client = deepgram.Client.new(.ApiKey(key))?

    // full duplex: feed audio in one task, read events in another
    let stream = client.flux(deepgram.FluxOptions {})?
    let (tx, rx) = deepgram.Stream.split(move stream)
    ...
}
```

`deepgram.Node(script)` takes the bridge script path (`host/bridge.mjs`);
`deepgram.Node.from_env()` reads `DEEPGRAM_BRIDGE` instead. Streams split into
a `Copy` `Sender` (audio, control messages, `close`/`abort`) and a `Copy`
`Receiver` (`next() -> Option<Event>`), so feeding and reading tasks never
block each other. Cancelling a reply must `abort()` its stream promptly.

See `examples/` for complete programs: `stt` (file transcription), `tts`
(synthesis), `interview` (streams a recording in real time while reading turns), and `live` (an opt-in live
smoke test gated on `DEEPGRAM_API_KEY`).

Run one from this directory:

```sh
export DEEPGRAM_API_KEY=... DEEPGRAM_BRIDGE=$PWD/host/bridge.mjs
blood run deepgram.examples.tts -- 'We planted a small garden.' out.pcm
blood run deepgram.examples.interview.main -- out.pcm    # streams it back and prints the turn
blood run deepgram.examples.stt -- recording.wav
blood run deepgram.examples.live.main                    # every API once, the Voice Agent included
```

## Speaking a reply (Flux TTS)

Send `tx.control(.Speak(text))`, then `tx.control(.Flush)`. `Speak` only
buffers: without the `Flush`, Deepgram returns no audio and no error.

## Interruption (Flux TTS)

Stop local playback first, then `tx.control(.Interrupt(.Some(heard_ms)))`.
The offset is a cumulative session-wide playback position in whole
milliseconds, strictly increasing across interrupts on that stream; the SDK
rejects non-advancing offsets. Audio the SDK has already queued, and any that
arrives before the `SpeechInterrupted` report, is dropped by the SDK. Send no more text
until `SpeechInterrupted` arrives.

## Tests

```sh
./check.sh test     # runs the suite in an isolated copy of the package
./check.sh check    # finish gate: blood check
./check.sh lint     # finish gate: blood lint
```

`blood test` runs protocol and lifecycle tests against `test/fake-bridge.mjs`,
a canned Deepgram over the same line protocol (no network, synthetic data
only). Covered: sends proceed while a read is pending; two streams multiplex
on one bridge; cancelling mid-speech tears down promptly; interrupt/clear
discard rules; agent handshake ordering; REST shape and error mapping.
`api_tests.blood` / `streams_tests.blood` additionally drive a scripted
in-memory bridge (`fixtures.blood`) to assert exact URLs and control gating.

## Security notes

- The API key goes to the bridge over stdin only, never in argv or
  environment, and the bridge never logs.
- The bridge connects only to `api.deepgram.com` / `agent.deepgram.com` over
  `wss://`/`https://` with certificate verification; the Blood side enforces
  the same host allowlist before anything is written to the bridge.
- Blood's own TLS stack is still marked unaudited (pre-alpha), which is why
  verified TLS lives in the Node bridge.

## Layout

- `bridge.blood` — the `Bridge` service, the multiplexing core, and the `Node`
  layer that spawns the bridge process.
- `api.blood` — `Client`, auth, REST calls (transcribe, speak, flux_speak).
- `streams.blood` — stream options, `Stream.split`, sender/receiver halves,
  control messages, typed events.
- `host/bridge.mjs` — the Node TLS bridge (ws + fetch, NDJSON stdio).
- `test/fake-bridge.mjs` — canned Deepgram for the automated tests.
- `fixtures.blood` — the scripted in-memory bridge for unit tests.
- `docs/sdk-blood-api.md` — the full API contract, including the bridge line
  protocol for fake bridges and QA.
