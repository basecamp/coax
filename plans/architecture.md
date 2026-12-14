# Coax: Native Accelerator for Rails ActionCable

**Coax** is a drop-in Ruby gem with a native C11 extension that makes Rails' ActionCable dramatically faster, slashes per-connection memory by 1–2 orders of magnitude, multiplies single-server client capacity, and absorbs connection stampedes—while keeping 100% standard ActionCable semantics and wire protocol.

---

## 1. Goals & Targets

| Goal | What It Means | Target |
|---|---|---|
| **1. Same Ruby** | Add `gem "coax"` to a Rails app and existing `ApplicationCable::Connection`, channels, broadcasts, and Turbo Streams automatically get faster with zero code changes. | 100% compatibility with standard ActionCable APIs & tests |
| **2. Minimal Memory / Client** | Push idle per-connection RSS as low as reasonably possible by moving I/O, framing, subscriptions, and idle channels out of the Ruby GC heap. | **~1.5–3 KB/connection** (vs. ~150–400 KB in stock ActionCable) |
| **3. Massive Single-Server Scale** | Let a single Rails/Puma process comfortably hold tens of thousands of concurrent WebSocket clients and fan out broadcasts with near-zero Ruby overhead. | **50,000–100,000+ concurrent clients** per server; sub-10ms 10k-client broadcast fan-out |
| **4. Bog-Standard ActionCable & Broad Browser Support** | Speak strict RFC 6455 WebSockets and `actioncable-v1-json` with full tolerance for old and new browser/proxy quirks. | Zero client-side changes (`@rails/actioncable`, `turbo-rails`) across old & modern browsers |
| **5. Stampede Survival** | Prevent reconnect thundering herds (deploys, network blips) from saturating Puma threads, exhausting ActiveRecord DB pools, or OOM-killing the process. | Survive 10,000+ simultaneous reconnects without dropping HTTP traffic or crashing |
| **6. Portable Across OSes & Architectures** | Compile and run cleanly on Linux, macOS, BSDs, and Windows (x86_64, ARM64, etc.) with zero external runtime or build dependencies. | Native `epoll` / `kqueue` / `WSAPoll`+`poll` backends; strict C11 |

---

## 2. Why Stock ActionCable Hits a Wall

In stock ActionCable (`actioncable` + `nio4r` + `websocket-driver`):

1. **Bloated per-connection Ruby object graph (~150–400 KB/client):**
   Every idle client pins a live Ruby object tree on the GC heap: `ApplicationCable::Connection`, the full Rack `env` hash (request headers, cookies, `ActionDispatch::Request`, `CookieJar`), `ClientSocket`, `WebSocket::Driver::Hybi`, `Stream`, `MessageBuffer`, `TaggedLoggerProxy`, `Subscriptions`, every `Channel` instance, and a Ruby `Proc` closure per subscription in `SubscriberMap`. Major GC mark pauses grow linearly with `O(connections + subscriptions)`.
2. **O(N) Ruby work on every broadcast and heartbeat:**
   Broadcasting to 10,000 subscribers invokes 10,000 Ruby `Proc`s, encodes `{identifier, message}` to JSON 10,000 times, builds 10,000 WebSocket frames in pure Ruby, and copies them into 10,000 per-socket write arrays. Even idle 3-second heartbeats (`{"type":"ping",...}`) iterate over every connection in Ruby.
3. **Pure-Ruby WebSocket framing under the GVL:**
   `websocket-driver` performs RFC 6455 frame parsing, XOR unmasking, and framing in Ruby under the GVL.
4. **No stampede shock absorber:**
   During a reconnect storm, Rack hijack + `Connection#connect` + `Channel#subscribed` run concurrently on Puma's small thread pool and immediately hammer the ActiveRecord DB pool, causing timeouts, unbounded worker queues, memory spikes, and OOM death spirals.

---

## 3. High-Level Architecture

`coax` is a single self-contained Ruby gem with a **C11 native extension** (no external daemon, no Rust/Go runtime required, compiles in <1s via standard `mkmf`).

```text
                        ┌──────────────────────────────────────────────┐
                        │           Rails / Puma Process               │
                        │                                              │
  Browser Clients ──TCP─┼─► Puma HTTP Upgrade (rack.hijack, <50µs)     │
  (actioncable-v1-json) │         │                                    │
                        │         ▼  raw fd handoff                    │
                        │  ┌────────────────────────────────────────┐  │
                        │  │      Coax Native Engine (C11)          │  │
                        │  │        (runs OFF the Ruby GVL)         │  │
                        │  │                                        │  │
                        │  │ • epoll (Linux) / kqueue (macOS) loops │  │
                        │  │ • RFC 6455 parser, 64-bit XOR, UTF-8   │  │
                        │  │ • Slab-allocated coax_conn_t (~256 B)  │  │
                        │  │ • Native 3s ping broadcast (1 frame)   │  │
                        │  │ • C Pub/Sub table + interned idents    │  │
                        │  │ • Zero-copy refcounted broadcast ring  │  │
                        │  │ • Stampede gate (token bucket + queue) │  │
                        │  └──────────┬──────────────────▲──────────┘  │
                        │             │                  │             │
                        │    bounded  │ connect /        │ broadcast / │
                        │    work Q   │ subscribe /      │ subscribe / │
                        │             │ perform          │ transmit    │
                        │             ▼                  │             │
                        │  ┌────────────────────────────────────────┐  │
                        │  │       Ruby ActionCable Layer           │  │
                        │  │ • ApplicationCable::Connection         │  │
                        │  │ • ApplicationCable::Channel            │  │
                        │  │ • Dehydrated / Hibernated channels     │  │
                        │  │ • Existing Adapters (Async/Redis/Solid)│  │
                        │  └────────────────────────────────────────┘  │
                        └──────────────────────────────────────────────┘
```

### Why C11?
- Zero external build dependencies beyond a standard C compiler (`gcc`/`clang`) already required by native Ruby gems.
- Direct, zero-overhead access to the Ruby C API (`rb_thread_call_without_gvl`, `TypedData`, `rb_io_descriptor`).
- Full control over memory layout (cache-aligned structs, slab allocators, zero-copy refcounted buffers, `writev`).
- Small, auditable codebase (~3,000–4,000 LOC C11) verifiable with ASan, UBSan, Valgrind, and libFuzzer.

---

## 4. The Five Pillars

### Pillar 1: Native C11 Reactor & WebSocket Engine (Off-GVL)

- **Event Loop & OS Portability Layer (`platform.h`):**
  Dedicated native I/O thread(s) completely off the Ruby GVL behind a thin OS abstraction:
  - **Linux:** `epoll` (`reactor_epoll.c`) + `eventfd` wakeup
  - **macOS / FreeBSD / OpenBSD / NetBSD:** `kqueue` (`reactor_kqueue.c`) + self-pipe/`EVFILT_USER` wakeup
  - **Windows & universal POSIX fallback:** `WSAPoll` / `poll` (`reactor_poll.c`) with Win32 `SRWLOCK`/threads/`WSASend` (or optional IOCP/`wepoll` later)
  - Strict C11 with no GNU-only extensions, alignment-safe `memcpy`-based 64-bit XOR unmasking, and explicit endian-neutral helpers so it works across x86_64, ARM64, and big-endian CPUs.
- **Compact Connection Struct (`coax_conn_t`, ~192–256 bytes):**
  Allocated from a contiguous slab allocator (zero `malloc` churn, tiny cache footprint):
  - `coax_sock_t fd`, `uint64_t conn_id`, state flags (connecting, open, closing, hibernated)
  - Small inline header/state for RFC 6455 frame parsing
  - Pointer to on-demand partial read buffer (**NULL while idle — 0 bytes idle read buffer!**)
  - Intrusive singly-linked write queue of refcounted frame slices (`coax_buf_t*`) + current write offset + `queued_bytes`
  - Pointer to compact list of active subscription entries for O(subscriptions) cleanup on disconnect
- **RFC 6455 Protocol Engine & Browser Compatibility in C:**
  - HTTP 101 Switching Protocols handshake (SHA-1 + Base64 `Sec-WebSocket-Accept`, case-insensitive header parsing, comma-separated `Connection: keep-alive, Upgrade` token lists for older Firefox/proxies, and `Sec-WebSocket-Protocol` negotiation for `actioncable-v1-json`).
  - Declines `Sec-WebSocket-Extensions` (`permessage-deflate`) cleanly by omitting the header, ensuring both old and new browsers speak uncompressed RFC 6455 frames (matching stock ActionCable and enabling zero-copy fan-out).
  - Full RFC 6455 framing: fragmented continuation frames (`FIN=0` -> `FIN=1`), interleaved control frames (`PING`/`PONG`/`CLOSE`) mid-message, 16-bit and 64-bit extended lengths, alignment-safe 64-bit XOR payload unmasking, and strict incremental DFA UTF-8 validation.
  - Uses universally supported RFC 6455 close codes (`1000`, `1001 Going Away`, `1008`) paired with ActionCable's JSON `{"type":"disconnect","reason":...,"reconnect":...}` envelope so old browsers (which can mishandle newer codes like `1012`/`1013`) reconnect cleanly.
  - Automatic native handling of WebSocket `PING` -> `PONG` and `CLOSE` handshakes without ever waking Ruby.
- **Zero-Cost Heartbeats:**
  Every 3 seconds, the C reactor formats `{"type":"ping","message":<unix_ts>}` **once** into a single pre-framed WebSocket buffer (~35 bytes) and queues a refcounted pointer onto all active connections. Zero Ruby code runs; zero Ruby objects are allocated.
- **Zero-Copy Broadcast Fan-Out:**
  When a broadcast arrives for stream `S` with JSON payload `P`:
  1. C looks up `S` in its native hash table (`stream_name -> list of (ident_id, [conn_id...])`).
  2. For each distinct `identifier` subscribed to `S` (typically just **1** for all clients in a room or Turbo Stream!), C constructs `{"identifier":"<escaped_ident>","message":<P>}` and wraps it in a single RFC 6455 WebSocket frame **once** into a refcounted `coax_buf_t`.
  3. C appends a refcounted pointer to that single `coax_buf_t` onto every subscribed `coax_conn_t`'s write queue and flushes via `writev()` from the reactor threads.
  - Result: **1 frame allocation, 0 Ruby iterations, 0 GC allocations** for 10,000+ subscribers.

---

### Pillar 2: Radical Memory Reduction (Connection & Channel Hibernation)

Moving I/O to C eliminates ~100 KB/connection immediately, but Ruby `Connection`, Rack `env`, and `Channel` objects still cost ~50–200 KB/connection if left alive. `coax` attacks this in three transparent tiers—all automatic OOTB:

#### Tier 0: Native I/O & Pub/Sub (Always On)
Eliminates `ActionCable::Connection::Stream`, `ClientSocket`, `WebSocket::Driver`, `MessageBuffer`, `TaggedLoggerProxy`, and all per-subscription Ruby `Proc` closures in `SubscriberMap`.

#### Tier 1: Post-`connect` Rack `env` Stripping (Automatic)
- During `ApplicationCable::Connection#connect`, the full Rack `env`, `request`, and `cookies` are available as normal.
- Once `connect` finishes, `coax` retains only the `identified_by` values (e.g., `current_user_id` or `current_user`) and releases the Rack `env`, `ActionDispatch::Request`, and `CookieJar` for immediate GC.
- Minimal connection metadata (remote IP, path, protocol) is kept in C / a tiny struct. If a subclass explicitly opts in to retaining `env` (or overrides a hook requiring it), it can pin `env` cleanly.

#### Tier 2: Stateless Channel Hibernation & Identifier Interning (Automatic)
Most ActionCable channels (including `Turbo::StreamsChannel`, notifications, presence feeds, chat rooms) simply authorize in `subscribed` and call `stream_from` / `stream_for`:

```ruby
class RoomChannel < ApplicationCable::Channel
  def subscribed
    stream_from "room_#{params[:id]}"
  end
end
```

Once `subscribed` returns:
1. `coax` checks whether the channel is **hibernatable**:
   - No custom Ruby callback block passed to `stream_from` (i.e. standard JSON pass-through).
   - No custom coder (or standard JSON coder).
   - No custom user-defined instance variables set on the channel beyond ActionCable's internal ivars (`@connection`, `@identifier`, `@params`, `@streams`, etc.).
   - No `periodically` timers registered on the channel.
2. If hibernatable, `coax` **dehydrates** the Ruby `Channel` instance immediately:
   - The channel's identifier JSON string (e.g. `{"channel":"RoomChannel","id":42}`) is **interned** in C (stored once even if 10,000 clients subscribe to the same room).
   - Each subscription in C is a tiny **24-byte** record linking `(conn_id, stream_id, ident_id)`.
   - The Ruby `Channel` object, `@params` Hash, and `@identifier` String are immediately eligible for GC.
3. If **all** channels on a connection are hibernated (and the connection has no custom non-`identified_by` instance state), the Ruby `Connection` wrapper can itself be reduced to a tiny compact record (holding only `conn_id` + `identified_by` values, or even dehydrated when `identified_by` are primitives/ActiveRecord GlobalIDs).
4. **Transparent Lazy Rehydration:**
   - **Broadcasts** never wake Ruby at all—C fans them out directly.
   - **Incoming `message` (RPC action like `speak`)**: C pushes `(conn_id, ident_id, data)` to the Ruby worker pool -> `coax` instantiates the `Channel` with `@connection`, `@identifier`, `@params`, runs the action, and dehydrates it again if still stateless.
   - **Incoming `unsubscribe` or socket close**: If the channel overrides `unsubscribed` (or connection overrides `disconnect`), `coax` rehydrates and invokes it; if neither is overridden (the default no-op in `ActionCable::Channel::Base`), C tears down the subscription completely off-GVL without waking Ruby at all!
5. **Automatic Pinning (100% Compatibility Escape Hatch):**
   Any channel that sets custom ivars (`@state = ...`), uses `stream_from("x") { |msg| ... }`, uses `periodically`, or declares `pin_channel!` stays alive in Ruby as a pinned channel and still benefits from Tier 0 & Tier 1.

#### Estimated Per-Connection Memory Budget

| Component | Stock ActionCable | Coax (Tier 0+1, Pinned) | Coax (Tier 2, Hibernated) |
|---|---:|---:|---:|
| Socket / I/O / WebSocket parser | ~40–80 KB | ~256 B (C slab) | ~256 B (C slab) |
| Rack `env` / Request / Cookies | ~40–100 KB | ~0 B (stripped) | ~0 B (stripped) |
| Connection Ruby object | ~10–20 KB | ~1–2 KB | ~0–200 B |
| 2 Channels + Subscriptions + Procs | ~40–150 KB | ~4–8 KB | ~64 B (C interned) |
| Idle Read/Write Buffers | ~16–32 KB | 0 B (pooled) | 0 B (pooled) |
| **Total per idle connection** | **~150–400 KB** | **~6–12 KB** | **~1–3 KB** |
| **10,000 idle connections** | **~1.5–4.0 GB** | **~60–120 MB** | **~15–30 MB** |
| **100,000 idle connections** | *(infeasible)* | ~600 MB–1.2 GB | **~150–300 MB** |

---

### Pillar 3: Drop-In "Same Ruby" Rails Integration

Adding `gem "coax"` to a Rails `Gemfile` automatically loads `Coax::Railtie`:

1. **Rack Hijack Interception:**
   Hooks into `ActionCable::Server::Base#call` so WebSocket upgrade requests are hijacked and handed immediately to `Coax::Engine` instead of creating `ActionCable::Connection::ClientSocket` / `Stream`.
2. **Pub/Sub Adapter Bridge:**
   Wraps or integrates with whichever `ActionCable::SubscriptionAdapter` the app already configured (`async`, `redis`, `solid_cable`, `postgresql`):
   - `async`: replaced directly by `coax`'s native C local fan-out (zero extra serialization/threads).
   - `redis` / `solid_cable` / `postgresql`: `coax` registers **one** upstream subscription per unique stream name in the adapter; when a message arrives from Redis/DB, it hands the raw JSON payload straight into `coax`'s C fan-out engine!
3. **Full ActionCable API & Protocol Compatibility:**
   - Supports `identified_by`, `connect`, `disconnect`, `reject_unauthorized_connection`, `cookies`, `request`.
   - Supports `subscribed`, `unsubscribed`, `stream_from`, `stream_for`, `stop_stream_from`, `stop_stream_for`, `stop_all_streams`, `transmit`, `reject`, `periodically`, custom channel actions, and `ActionCable::Channel::Callbacks`.
   - Speaks `actioncable-v1-json` (`welcome`, `ping`, `confirm_subscription`, `reject_subscription`, `disconnect` with `reason` & `reconnect` flags).
   - Leaves `ActionCable::TestCase` / `ActionCable::Channel::TestCase` untouched so existing test suites keep passing.

---

### Pillar 4: Surviving Connection Stampedes

Stampedes kill Rails servers in four places: (1) Puma thread exhaustion during HTTP upgrade, (2) DB pool exhaustion during `connect`/`subscribe`, (3) unbounded write queues on slow clients, and (4) synchronized reconnect storms after deploys. `coax` addresses all four natively in C:

1. **Microsecond Rack Hijack (Puma Isolation):**
   `ActionCable::Server::Base#call` validates the upgrade header, performs `env["rack.hijack"].call`, passes the fd + minimal request snapshot to `Coax::Engine`, and **returns immediately**—freeing the Puma thread in microseconds without waiting for `Connection#connect` or DB queries.
2. **Bounded Admission Gate & Token Bucket (DB Pool Protection):**
   - The C reactor accepts and holds thousands of WebSocket sockets effortlessly (~256 bytes each) and immediately sends native C heartbeats so clients don't time out.
   - `connect` and `subscribe` callbacks are dispatched into Ruby through a **bounded worker pool** (defaulting to a safe fraction of the ActiveRecord DB pool size) gated by a **configurable token-bucket rate limiter** (e.g., `max_connects_per_sec`, `max_subscribes_per_sec`, burst allowance).
   - Work is drained smoothly at the exact rate the DB can handle—no `ActiveRecord::ConnectionTimeoutError`, no CPU death spiral.
3. **Overload Shedding with Jitter:**
   If the pending handshake queue exceeds `max_pending_handshakes` (configurable, e.g., 10,000), `coax` sheds excess upgrades immediately in C with `503 Service Unavailable` + randomized `Retry-After` (or an ActionCable `{"type":"disconnect","reason":"server_overloaded","reconnect":true}` + universal WebSocket close `1001`), spreading reconnects out over time.
4. **Per-Connection Slow-Consumer Cap (OOM Protection):**
   Every `coax_conn_t` enforces `max_write_queue_bytes` (default 512 KB). A stalled client whose TCP send buffer fills up is cleanly disconnected (`1008`) rather than accumulating megabytes of queued broadcasts.
5. **Graceful Staggered Drain on Shutdown (`SIGTERM`):**
   On server shutdown/deploy, `coax` drains active connections over a configurable window (`drain_timeout`, e.g., 5–15s) by sending `{"type":"disconnect","reason":"server_restart","reconnect":true}` + WebSocket Close `1001` in jittered batches, breaking synchronized reconnect herds before they even start.

---

### Pillar 5: Optional Power Features (Opt-In Ruby API)

Everything above works out of the box with zero code changes. For apps that want extra control or visibility:

- **`Coax.stats`**: Snapshot of native engine health (active connections, hibernated vs. pinned channels, C slab bytes, pending stampede queue depth, broadcasts/sec, dropped slow consumers) — ready for Prometheus/Yabeda/StatsD.
- **`Coax.broadcast_raw(stream, pre_encoded_json)`**: Skip Ruby JSON encoding completely when broadcasting pre-serialized payloads.
- **Explicit Hibernation Control**: `hibernatable true/false` or `pin_channel!` on channel classes, and `retain_env!` on connection classes.
- **Configuration (`config.coax`)**:
  ```ruby
  config.coax.io_threads = 2
  config.coax.worker_threads = 4
  config.coax.max_connects_per_sec = 500
  config.coax.max_pending_handshakes = 10_000
  config.coax.max_write_queue_bytes = 512 * 1024
  config.coax.drain_timeout = 10 # seconds
  config.coax.hibernation = true
  ```

---

## 5. Repository & Gem Layout

```text
coax/
├── coax.gemspec
├── Gemfile
├── Rakefile
├── README.md
├── plans/
│   └── architecture.md
├── ext/
│   └── coax/
│       ├── extconf.rb
│       ├── coax_ext.c            # Ruby C-API bindings (Coax::Engine)
│       ├── platform.h / .c       # OS abstraction: sockets, threads, mutexes, wakeups, writev/WSASend
│       ├── reactor.h / .c        # Platform-abstracted reactor interface
│       ├── reactor_epoll.c       # Linux epoll backend
│       ├── reactor_kqueue.c      # macOS/BSD kqueue backend
│       ├── reactor_poll.c        # Windows (WSAPoll) & universal POSIX poll fallback
│       ├── ws.h / .c             # RFC 6455 handshake, frame parser, 64-bit XOR, UTF-8
│       ├── conn.h / .c           # coax_conn_t slab allocator & write queue
│       ├── pubsub.h / .c         # C hash table, interned identifiers, zero-copy fan-out
│       ├── stampede.h / .c       # Token bucket, bounded work queue, staggered drain
│       └── buf.h / .c            # Refcounted zero-copy buffer & scratch pool
├── lib/
│   ├── coax.rb
│   └── coax/
│       ├── version.rb
│       ├── configuration.rb
│       ├── railtie.rb
│       ├── engine.rb             # Ruby wrapper around C Coax::Engine
│       ├── server_ext.rb         # ActionCable::Server::Base hijack hook
│       ├── connection_proxy.rb   # Stripped/hibernated Connection bridge
│       ├── channel_proxy.rb      # Hibernation detector & lazy rehydrator
│       └── adapter_bridge.rb     # Async / Redis / SolidCable / PG bridge
├── test/
│   ├── c/                        # Standalone C unit & ASan/UBSan tests
│   ├── unit/                     # Ruby unit tests (WS protocol, hibernation, stampede)
│   └── integration/              # Real Rails + Puma + ActionCable end-to-end tests
└── bench/
    ├── memory_per_conn.rb        # RSS measurement: stock ActionCable vs coax (1k..50k)
    ├── broadcast_fanout.rb       # Fan-out latency & throughput benchmark
    └── stampede_sim.rb           # 10k simultaneous reconnects + HTTP latency probe
```

---

## 6. Phased Implementation Roadmap

### Phase 1: Native C11 Engine & RFC 6455 Foundation
- Scaffold gem (`coax.gemspec`, `Rakefile`, `ext/coax/extconf.rb`).
- Implement `buf.c` (refcounted zero-copy buffers), `ws.c` (RFC 6455 handshake, frame parser/encoder, 64-bit XOR unmasking, incremental UTF-8 validator), and `conn.c` (slab-allocated `coax_conn_t` + bounded write queue).
- Implement `reactor_epoll.c` (Linux) and `reactor_kqueue.c` (macOS) running off-GVL with native 3-second ActionCable `ping` heartbeats.
- Wire minimal Ruby C-API (`coax_ext.c`) + standalone C test suite under ASan/UBSan.
- **Exit criteria:** Standalone C + Ruby echo/ActionCable server passing RFC 6455 edge-case tests with zero leaks under ASan/UBSan.

### Phase 2: C Pub/Sub Fan-Out & Drop-In Rails Integration
- Implement `pubsub.c` (stream hash table, interned identifier strings, single-frame zero-copy fan-out across subscribers).
- Implement `Coax::Railtie`, Rack hijack interception (`server_ext.rb`), and `adapter_bridge.rb` (Async direct C path + Redis/SolidCable/PostgreSQL upstream bridge).
- Implement full ActionCable wire protocol (`welcome`, `subscribe`/`confirm_subscription`/`reject_subscription`, `unsubscribe`, `message`, `disconnect`).
- Build an integration test suite with a real Rails app + Puma + standard ActionCable client.
- **Exit criteria:** Existing Rails app with `gem "coax"` passes all ActionCable & Turbo Streams flows with zero code changes.

### Phase 3: Radical Memory Reduction (Env Stripping & Channel Hibernation)
- Implement Tier 1 post-`connect` Rack `env` stripping while preserving `identified_by` and opt-in `retain_env!`.
- Implement Tier 2 automatic stateless channel detection, dehydration into C `(conn_id, stream_id, ident_id)`, and transparent lazy rehydration on `message` / `unsubscribe` / `disconnect`.
- Handle edge cases cleanly: custom ivars, custom `stream_from` Ruby blocks, `periodically`, `stop_stream_from`, `reject`, `transmit`, `identified_by` with ActiveRecord models.
- **Exit criteria:** Benchmark proves **< 3 KB/connection** for hibernated connections at 10,000+ clients, with 100% compatibility tests green.

### Phase 4: Stampede Shield & Production Hardening
- Implement `stampede.c`: bounded admission queue, token-bucket rate limiting for `connect`/`subscribe`, overload shedding (`503`/`1013` + jitter), and graceful staggered `SIGTERM` drain.
- Enforce `max_write_queue_bytes` slow-consumer eviction and connection idle/zombie timeouts.
- Expose `Coax.stats` and `config.coax` tuning knobs.
- **Exit criteria:** Stampede benchmark (10,000 simultaneous reconnects against a Rails app with a 5-connection DB pool) completes cleanly with 0 OOMs, 0 DB pool timeouts, and healthy concurrent HTTP latency.

### Phase 5: Benchmarking, Fuzzing & Release Polish
- Run side-by-side benchmarks (`bench/memory_per_conn.rb`, `bench/broadcast_fanout.rb`, `bench/stampede_sim.rb`) comparing stock ActionCable vs. `coax` and document real numbers in `README.md`.
- Fuzz `ws.c` frame parser and ActionCable JSON envelope parser with libFuzzer / AFL.
- Verify precompiled native gem packaging (`rake-compiler-dock` for `x86_64-linux`, `aarch64-linux`, `arm64-darwin`).

---

## 7. Key Risks & Mitigations

| Risk | Mitigation |
|---|---|
| **Subtle ActionCable edge cases with hibernation** (e.g., channels mutating ivars or expecting `@connection` object identity) | Conservative auto-detection: only hibernate when zero custom ivars, no custom `stream_from` callback block, and no `periodically` timers; auto-pin otherwise; provide `hibernatable false` / `pin_channel!` escape hatches. |
| **GVL deadlocks / thread safety between C reactor and Ruby workers** | Strict unidirectional rule: C reactor threads **never** touch Ruby `VALUE`s or call Ruby C-API functions. Communication with Ruby happens exclusively through lock-free / mutex-protected C queues + an eventfd/pipe wakeup. |
| **File descriptor limits (`ulimit -n`) at 50k+ clients** | Log a clear startup warning if `RLIMIT_NOFILE` is low (e.g., `< 10,000`) and expose current fd usage in `Coax.stats`. |
| **TLS / HTTP/2 frontends (Thruster, Nginx, Cloudflare)** | Because `coax` hooks Rack hijack inside Puma (HTTP/1.1 Upgrade from Thruster/Nginx), TLS termination stays with Thruster/Nginx seamlessly while `coax` owns the hijacked plaintext socket. |
| **Memory safety in C** | Keep C code small and modular, use bounded buffers everywhere, run CI with `-fsanitize=address,undefined`, and fuzz the WebSocket/HTTP parser. |
