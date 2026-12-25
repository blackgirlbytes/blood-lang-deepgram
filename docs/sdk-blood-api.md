# Deepgram SDK for Blood — Blood API

The SDK is a Blood package named `deepgram`. The product is the Blood API: a Blood program imports the package, provides the `deepgram.Node` transport layer, and calls typed functions. There is no JavaScript API. Node is an internal TLS bridge process only (`host/bridge.mjs` inside the SDK); Blood owns the protocol, validation, and lifecycle.

## Importing the package

In the app's `package.blood`, add a path dependency and grant the caps the bridge needs (process spawn, environment):

```blood
Package {
    name: "app"
    deps: [
        Dep { name: "deepgram", source: .Path { path: "../sdk" }, caps: [.Process, .Env] }
    ]
}
```

Then run `blood pkg lock`. The app also needs Node 22+ on `PATH` at runtime, and `npm ci --ignore-scripts` run once inside `sdk/` (the bridge uses the pinned `ws` package). Tests and examples cover everything else.

Provide the transport at the root of `main` (and in tests). One bridge process multiplexes every stream the program opens:

```blood
provide { std.sys.SystemProcess, deepgram.Node("host/bridge.mjs"), std.tasks.PoolTasks } {
    // everything below runs in here
}
```

`deepgram.Node(script)` takes the path to the bridge script (`host/bridge.mjs` in the SDK checkout). `deepgram.Node.from_env()` reads `DEEPGRAM_BRIDGE` instead, for apps that do not want a hard-coded path.

## Public signatures

```blood
pub enum Error { Authentication, Invalid, Protocol, Transport, Timeout, Closed, State, RateLimited, Http(u16), Provider(str) }
pub enum Auth { ApiKey(str), AccessToken(str) }

pub struct Client
pub fn Client.new(auth: Auth) -> Client fails { Error }

// --- prerecorded STT (REST) ---
pub struct ListenOptions { model: str = "nova-3", smart_format: bool = true, sample_rate: u32 = 16000 }
pub enum Format { Wav, Mp3, Flac, Linear16 }
pub struct Transcript            // metadata.request_id, results.channels[0].alternatives[0].transcript / .confidence
pub fn Client.transcribe(client: Client, audio: [u8], format: Format, opts: ListenOptions) -> Transcript needs { Bridge } fails { Error }

// --- streaming STT ---
pub struct FluxOptions { model: str = "flux-general-en", sample_rate: u32 = 16000,
                          eager_eot_threshold: Option<f64> = .Some(0.5), eot_threshold: f64 = 0.7, eot_timeout_ms: u32 = 1500 }
pub fn Client.flux(client: Client, opts: FluxOptions) -> Stream needs { Bridge } fails { Error }        // /v2/listen, turn detection incl. eager
pub fn Client.listen(client: Client, opts: ListenOptions) -> Stream needs { Bridge } fails { Error }    // /v1/listen

// --- TTS ---
pub struct SpeakOptions { model: str = "aura-2-thalia-en", sample_rate: u32 = 24000 }    // Aura, /v1/speak
pub struct FluxSpeakOptions { model: str = "flux-haley-en", sample_rate: u32 = 24000 }   // Flux, /v2/speak
pub struct Audio { pcm: Vec<u8>, sample_rate: u32 }                                      // raw s16le mono
pub fn Client.speak(client: Client, text: str, opts: SpeakOptions) -> Audio needs { Bridge } fails { Error }          // Aura REST
pub fn Client.flux_speak(client: Client, text: str, opts: FluxSpeakOptions) -> Audio needs { Bridge } fails { Error } // Flux REST batch
pub fn Client.speak_stream(client: Client, opts: SpeakOptions) -> Stream needs { Bridge } fails { Error }            // Aura WS
pub fn Client.flux_speak_stream(client: Client, opts: FluxSpeakOptions) -> Stream needs { Bridge } fails { Error }   // Flux WS, preferred

// --- Voice Agent (agent.deepgram.com/v1/agent/converse) ---
pub struct AgentOptions { prompt: str, greeting: str = "Hello!", listen_model: str = "nova-3",
                          think_model: str = "gpt-4o-mini", speak_model: str = "aura-2-thalia-en" }
pub fn Client.agent(client: Client, opts: AgentOptions) -> Stream needs { Bridge } fails { Error }
```

### Streams: sender and receiver

`Stream` is a freshly opened connection. Split it before using it from two tasks; both halves are `Copy` handles, so any task can hold one, and the close state is shared inside the bridge core:

```blood
pub struct Stream
pub fn Stream.split(move s: Stream) -> (Sender, Receiver)

@derive(Copy) pub struct Sender
@derive(Copy) pub struct Receiver

pub fn Sender.audio(tx: Sender, pcm: [u8]) needs { Bridge } fails { Error }   // mono s16le bytes, even length
pub enum Control { KeepAlive, Finalize, ForceEndTurn, Speak(str), Flush, Clear,
                   Interrupt(Option<u64>), ConfigureSpeed(f64), InjectUser(str), InjectAgent(str) }
pub fn Sender.control(tx: Sender, control: Control) needs { Bridge } fails { Error }
pub fn Sender.close(tx: Sender) needs { Bridge } fails { Error }   // protocol close, drain, then socket close; idempotent
pub fn Sender.abort(tx: Sender) needs { Bridge } fails { Error }   // immediate teardown; idempotent; use for cancellation

pub fn Receiver.next(rx: Receiver) -> Option<Event> needs { Bridge } fails { Error }   // .None = closed and drained

pub enum Event {
    Connected, Recognition(Recognition), Turn(TurnInfo),
    Audio(Vec<u8>), Flushed, Cleared,
    SpeechStarted(str), SpeechMetadata(SpeechMetadata), SpeechInterrupted(SpeechInterrupted), Warning(str),
    Welcome, SettingsApplied, Conversation(Conversation),
    UserStartedSpeaking, AgentStartedSpeaking, AgentAudioDone, Notice(str),
}
```

`TurnInfo` keeps provider field names: `event` (`StartOfTurn`/`Update`/`EagerEndOfTurn`/`TurnResumed`/`EndOfTurn`), `turn_index`, `sequence_id`, `transcript`, `end_of_turn_confidence`. Treat `EagerEndOfTurn` as provisional, discard on `TurnResumed`, commit only `EndOfTurn`. `SpeechStarted` … `SpeechMetadata` delimit one Flux TTS turn. `SpeechInterrupted` carries `text_spoken`/`text_remaining` (present when the interrupt carried a playback offset) plus per-turn `metadata`.

## Full-duplex example

Microphone audio flows in one task while turn events are read concurrently in another; neither blocks the other:

```blood
fn interview(client: deepgram.Client) fails { deepgram.Error } needs { deepgram.Bridge, std.tasks.Tasks } {
    let stream = client.flux(deepgram.FluxOptions {})?
    let (tx, rx) = stream.split()
    defer tx.close()
    let feeding = fork {
        loop {
            let chunk = mic_next()?
            tx.audio(chunk)?
        }
    }
    loop {
        let .Some(event) = rx.next()? else { break }
        if event is deepgram.Event.Turn(info) && info.event == .EndOfTurn {
            submit(info.transcript)
        }
    }
}
```

Notes: read and write are independent down to the bridge protocol, so a blocked read never stalls a send (worst case one ~15 ms poll window). Use `tx.control(.ForceEndTurn)` only while a turn is still active and you want to submit it mid-speech, then wait for the `EndOfTurn` event. A pending `Receiver.next` is woken by scope cancellation and fails `Error.Closed`. Open Flux listening and Flux TTS at the same time on the one bridge; each reply can open its own TTS stream. Cancelling a reply task must also `tx.abort()` that stream (defer it) so its socket closes promptly.

### Interruption (Flux TTS)

Stop local playback first, then `tx.control(.Interrupt(.Some(heard_ms)))`. The offset is a cumulative session-wide playback position in whole milliseconds, strictly increasing across interrupts on that stream; the SDK rejects non-advancing offsets (`Error.Invalid`). Omit it if unknown (`None`), and the server will not report a text split. Audio already queued in the SDK, and any that arrives before `SpeechInterrupted`, is dropped and never surfaced. Do not send more text until `SpeechInterrupted` arrives.

## Bridge line protocol (for fake bridges and QA)

One JSON object per line, UTF-8, `\n`-terminated. Binary audio travels base64-encoded inside the JSON. The bridge never logs anything. There is no init or credential-handshake op: every `open` line and every `http` line carries its own `authorization` field over stdin (`"Token <api-key>"` from `Auth.ApiKey`, or `"Bearer <token>"` from `Auth.AccessToken`), so different streams and REST calls may use different `Client` credentials. Credentials never appear in argv, environment variables, or logs.

Blood → bridge (stdin):

```json
{"op":"open","stream":1,"url":"wss://api.deepgram.com/v2/listen?...","authorization":"Token ..."}
{"op":"text","stream":1,"data":"{\"type\":\"Flush\"}"}
{"op":"bytes","stream":1,"data":"<base64>"}
{"op":"interrupt","stream":1,"offset_ms":2340}
{"op":"clear","stream":1}
{"op":"close","stream":1}
{"op":"abort","stream":1}
{"op":"http","ref":"r1","method":"POST","url":"https://api.deepgram.com/v2/speak?...","authorization":"Token ...","content_type":"application/json","body_b64":"<base64>"}
{"op":"shutdown"}
```

Bridge → Blood (stdout):

```json
{"stream":1,"kind":"text","data":"{\"type\":\"TurnInfo\",...}"}
{"stream":1,"kind":"bytes","data":"<base64>"}
{"stream":1,"kind":"closed"}
{"stream":1,"kind":"error","code":"...","message":"..."}
{"ref":"r1","kind":"reply","status":200,"body_b64":"<base64>"}
{"ref":"r1","kind":"http_error","code":"..."}
{"kind":"fatal","code":"...","message":"..."}
```

Rules a bridge must follow:

- Only `api.deepgram.com` and `agent.deepgram.com` over `wss://`/`https://`, with certificate verification on; any other host is refused (`fatal`).
- `kind:"text"` frames are forwarded verbatim (the raw Deepgram JSON). `kind:"bytes"` only for websocket binary frames.
- `kind:"closed"` is emitted exactly once per stream after its final frame; `kind:"error"` (socket-level failure) is followed by `kind:"closed"`.
- `body_b64` is the raw HTTP body bytes, base64-encoded; omitted when empty. `http_error` covers fetch-level failures with no status.
- `fatal` is bridge-level (bad host, spawn failure); after it the bridge exits.
- stdin EOF means `shutdown`.

## Provider notes kept by the SDK

- Flux STT: 80 ms / 2560-byte mono s16le chunks recommended; no `channels` param; no v2 KeepAlive/Finalize; `CloseStream` yields remaining `Update`s but no `EndOfTurn` — send `ForceEndTurn` first when submitting mid-turn. During silence it keeps sending `Update` events with an empty transcript: don't treat those as speech.
- Aura WS: `Flush` limit 20/60 s; on `Clear`, discard audio until `Cleared`; stop local sources immediately.
- Flux TTS: `Speak` only buffers text. Nothing is synthesized until `Flush`, so send `.Flush` at the end of every reply; without it the stream stays silent with no error.
- Flux TTS: turn audio is complete at `SpeechMetadata`, not `Flushed`; voice context persists across turns, so keep reading one stream across replies.
- Voice Agent: Settings are sent automatically after `Welcome`; audio only after `SettingsApplied`; KeepAlive every ~8 s idle is the caller's job; speculative tool calls need `defer_until_eot` (set by the caller in the agent config; not synthesized by the SDK).

## Tests

`blood test` in `sdk/` runs protocol and lifecycle tests against `test/fake-bridge.mjs`, a Node script implementing this line protocol with canned Deepgram behavior (no network, synthetic data). Covered: sending proceeds while a read is pending; two streams multiplex on one bridge; cancelling mid-speech closes promptly; interrupt/clear discard rules; agent handshake ordering; failure paths (bad host, non-2xx, malformed frames). Live smoke tests against real Deepgram are opt-in via `examples/live.blood` + `DEEPGRAM_API_KEY`.
