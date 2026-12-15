# Coax

**Coax** is a drop-in native C11 accelerator for Rails' ActionCable.

Add `gem "coax"` to your `Gemfile` and your existing `ApplicationCable::Connection`, channels, broadcasts, and Turbo Streams automatically get faster, use a fraction of the memory, support far more concurrent clients per server, and survive connection stampedes—while speaking bog-standard ActionCable (`actioncable-v1-json` over RFC 6455).

## Goals & What Coax Does

1. **Same Ruby (Zero Code Changes OOTB):** `Coax::Railtie` hooks `ActionCable::Server::Base`, `ActionCable::Connection::Base`, and `ActionCable::Channel::Base` automatically. Works with **any** ActionCable subscription adapter (`async`, `redis`, `solid_cable`, `postgresql`, or custom).
2. **Radical Memory Reduction:**
   - **Native C11 I/O & Framing (`coax_conn_t` = 256 bytes):** Moves sockets, RFC 6455 framing, 64-bit XOR unmasking, UTF-8 validation, and 3-second `ping` heartbeats off the Ruby GVL and off the Ruby GC heap, with **0 bytes of idle read buffer** per connection.
   - **Tier 1 Env Stripping:** Automatically drops Rack `env`, `ActionDispatch::Request`, and `CookieJar` after `Connection#connect` finishes, preserving `identified_by` (opt out with `retain_env!`).
   - **Tier 2 Stateless Channel Hibernation:** Automatically detects stateless `stream_from`/`stream_for` channels (like `Turbo::StreamsChannel` and most chat/notification channels), dehydrates the Ruby `Channel` instance into a compact C subscription record with **interned channel identifiers**, bypasses Ruby completely on broadcasts, and transparently rehydrates on incoming RPC `message` actions or custom `unsubscribed` hooks. Stateful channels or custom stream callbacks auto-pin in Ruby for 100% compatibility.
3. **Zero-Copy Broadcast Fan-Out:** Builds **one** RFC 6455 WebSocket frame per distinct channel identifier group in C and fans out refcounted pointers via `writev`/`WSASend` off-GVL. For external adapters (`redis`, `solid_cable`, `postgresql`), Coax registers **1** upstream subscription per active stream regardless of how many thousands of local clients are subscribed.
4. **Stampede Survival:**
   - Microsecond Rack hijack frees Puma threads immediately before `Connection#connect` runs.
   - Bounded worker pool + token-bucket rate limiter (`max_connects_per_sec`, `max_subscribes_per_sec`) protects your ActiveRecord DB pool.
   - Overload shedding returns `503 Service Unavailable` with jittered `Retry-After` when `max_pending_handshakes` is reached.
   - Per-connection `max_write_queue_bytes` cap evicts stalled slow consumers before OOM.
   - Graceful staggered `drain!` sends `{"type":"disconnect","reason":"server_restart","reconnect":true}` + universal WebSocket Close `1001` in waves on shutdown.
5. **Portable Across OSes & Browsers:**
   - Pure C11 with zero external dependencies (`epoll` on Linux, `kqueue` on macOS/BSDs, `WSAPoll`/`poll` on Windows & POSIX fallback).
   - Handles old and modern browser quirks (comma-separated `Connection: keep-alive, Upgrade`, fragmented continuation frames, interleaved control frames, cleanly declining `permessage-deflate`, universal close codes).

## Installation

Add to your `Gemfile`:

```ruby
gem "coax"
```

That's it—ActionCable automatically uses Coax on Rails boot.

## Configuration (Optional)

Out of the box, `Coax::Railtie` automatically tunes Coax on boot to match your machine (`Etc.nprocessors`, `RLIMIT_NOFILE`, available RAM) and your Rails/ActionCable settings (`ActiveRecord` DB pool size, `ActionCable.server.config.worker_pool_size`, `allowed_request_origins`, `disable_request_forgery_protection`, `logger`). Any option you set explicitly always overrides the auto-tuned default:

```ruby
# config/initializers/coax.rb
Coax.configure do |config|
  config.worker_threads = 4
  config.heartbeat_interval_ms = 3_000
  config.max_write_queue_bytes = 512 * 1024
  config.max_connects_per_sec = 500.0      # 0.0 = unlimited
  config.max_subscribes_per_sec = 2_000.0  # 0.0 = unlimited
  config.max_pending_handshakes = 10_000
  config.drain_timeout = 10                # seconds
  config.hibernation = true
  config.strip_env = true
end
```

### Opt-In Power Features

- **`Coax.stats`**: Live engine metrics (`:active_connections`, `:hibernated_channels`, `:pinned_channels`, `:ractor_workers`, `:interned_identifiers`, `:total_broadcasts`, `:total_fanout_deliveries`, `:slow_consumer_drops`, `:shed_count`, `:native_pool_bytes`, etc.).
- **`Coax.broadcast_raw(stream, pre_encoded_json)`**: Fan out pre-serialized JSON directly in C.
- **`Coax.drain!(timeout: 10)`**: Trigger a staggered graceful drain with reconnect jitter.
- **Per-class escape hatches:** `retain_env!` on a `Connection` class; `pin_channel!` or `hibernatable false` on a `Channel` class.

### Opt-In Parallel Ractor Workers (Experimental)

Coax's C11 extension is `rb_ext_ractor_safe(true)` and `RUBY_TYPED_FROZEN_SHAREABLE`, allowing multiple Ruby Ractors to share a single frozen `Coax::Native::Reactor` handle and call `send_text`, `subscribe`, and `broadcast` in parallel without GVL contention.

Normal Rails/ActiveRecord channels stay on the main Ractor's thread pool. Opt individual channels into parallel Ractor execution with `ractor_safe!`:

```ruby
# 1. Enable the Ractor pool in config/initializers/coax.rb
Coax.configure do |config|
  config.ractor_workers = Etc.nprocessors # default: 0 (disabled)
end

# 2. Mark individual Ractor-safe channels
class CryptoChannel < ApplicationCable::Channel
  ractor_safe!

  def subscribed
    stream_from "room_#{params['id']}"
  end

  def sign_payload(data)
    # Executes in parallel on a sharded Ractor worker (`conn_id % ractor_workers`)
    sig = Digest::SHA256.hexdigest(data["blob"])
    transmit(sig: sig, user: connection.user_id)
  end
end
```

**Ractor RPC Benchmark (`WORKERS=8 ruby bench/ractor_vs_threads.rb` on Ruby 4.0.10, 32 clients, 512 SHA-256 signing RPCs):**

| Mode | Total Time | RPC Throughput | Speedup |
|---|---:|---:|---:|
| Coax Threads (8 threads, 1 GVL) | 1,149.3 ms | 445 RPC/s | 1.00x |
| **Coax Ractors (8 parallel Ractors via `Ractor::Port`)** | **171.9 ms** | **2,978 RPC/s** | **6.68x faster** |

*(Pure-Ruby compute like recursive `fib(33)` across 8 Ractors also scales **5.74x faster** on Ruby 4.0.10.)*

## Benchmark: Real ONCE Campfire (`once-campfire-verification` Rust `loadgen cable`)

Measured against unmodified [basecamp/once-campfire](https://github.com/basecamp/once-campfire) (Rails 8.2.0.alpha, Ruby 4.0.10 +YJIT, Puma 8.0.5, Redis, SQLite) using `once-campfire-verification`'s compiled Rust `loadgen cable` binary and methodology (CPUs `8-11` for server, CPUs `12-15` for `loadgen`, `/tmp` fixture DB, validated by `bench/check_sample.rb cable`): **250 concurrent clients × 6 real Campfire channels = 1,500 live subscriptions**, 20 paced latency messages + 5s saturated 4-poster burst:

| Metric (`once-campfire`, 250 clients × 6 channels) | Stock ActionCable | **Coax** | Improvement |
|---|---:|---:|---:|
| **Ready / Failed clients** | 250 / 0 | **250 / 0** | **100% parity** |
| **Connect + subscribe time** | 0.83 s | **0.69 s** | **1.20x faster** |
| **Server RSS delta** | 198.8 MB | **74.4 MB** | **2.67x less RAM** |
| **Server Peak RSS** | 404.8 MB | **281.1 MB** | **123.7 MB saved** |
| **Paced fan-out latency p50 (all 250 clients)** | 22.98 ms | **13.27 ms** | **1.73x faster** |
| **Paced fan-out latency p90 (all 250 clients)** | 41.09 ms | **18.61 ms** | **2.21x faster** |
| **Saturated HTTP `POST /messages`** | 49.9 posts/s | **168.2 posts/s** | **3.37x higher** |
| **Saturated WebSocket fan-out** | 12,440 frames/s | **42,034 frames/s** | **3.38x higher** |
| **Saturated delivery latency p50 (all clients)** | 87.04 ms | **24.78 ms** | **3.51x faster** |
| **Saturated delivery latency p99 (all clients)** | 425.47 ms | **156.67 ms** | **2.72x faster** |

## Benchmark: Real Rails 8.1 + Puma 8.1 (`async` / `redis` / `solid_cable`)

Measured on Ruby 4.0.10, Rails 8.1.4.1, Puma 8.1.4, Redis 6.1, and SolidCable 4.1 (`CLIENTS=1000 BROADCASTS=10 ruby bench/rails_adapters_bench.rb`) against the dummy Rails app in [test/dummy/app.rb](test/dummy/app.rb) with 1,000 concurrent HTTP/1.1 WebSocket clients subscribed to `ChatChannel`:

| Adapter | Mode | RSS / conn | Total RSS (1,000 conns) | GC objs / conn | Broadcast latency | Throughput |
|---|---|---:|---:|---:|---:|---:|
| `async` | Stock ActionCable | 34.3 KB | 33.5 MB | 194 | 31.64 ms | 31,609 msg/s |
| `async` | **Coax** | **27.2 KB** (1.3x) | **26.6 MB** | **9** (21.5x) | **3.11 ms** (10.2x) | **321,630 msg/s** |
| `redis` | Stock ActionCable | 37.6 KB | 36.7 MB | 194 | 31.13 ms | 32,126 msg/s |
| `redis` | **Coax** | **32.3 KB** (1.2x) | **31.6 MB** | **9** (21.5x) | **3.15 ms** (9.9x) | **317,857 msg/s** |
| `solid_cable` | Stock ActionCable | 32.9 KB | 32.2 MB | 198 | 62.13 ms | 16,094 msg/s |
| `solid_cable` | **Coax** | **20.1 KB** (1.6x) | **19.7 MB** | **9** (21.4x) | **11.66 ms** (5.3x) | **85,779 msg/s** |

*(At 2,000 clients on `async`, Stock ActionCable grows linearly to **78.1 MB** (`40.0 KB/conn`, `73.19 ms`), while Coax stays at **21.2 MB** (`10.8 KB/conn`, **3.7x less RAM**, `7.30 ms`, **10.0x faster**) as Puma's one-time connect-burst heap pages amortize.)*

## Benchmark: Isolated Server Memory & Fan-Out (10,000 Clients)

Measured on Ruby 4.0.10 (x86_64 Linux) via `CLIENTS=10000 BROADCASTS=20 IO_THREADS=4 ruby bench/compare_ruby_vs_coax.rb` — **10,000 concurrent loopback TCP WebSocket clients** subscribed to a shared room, 20 broadcasts (**200,000 end-to-end WebSocket deliveries**), with server and client driver in isolated processes so `VmRSS` reflects server-side memory only:

| Metric | Plain Ruby (minimal) | Coax (4 C11 Shards + Hibernation) | Improvement |
|---|---:|---:|---:|
| **Server RSS / connection** | 8.39 KB | **2.18 KB** | **3.9x less RAM** |
| **Total server RSS (10,000 conns)** | 81.98 MB | **21.27 MB** | **3.9x smaller** |
| **Live Ruby GC objects / connection** | 21 objs | **6 objs** | **3.5x fewer GC objects** |
| **Broadcast latency (10,000 clients)** | 59.92 ms | **11.97 ms** | **5.0x faster** |
| **End-to-end broadcast throughput** | 166,899 msg/s | **835,117 msg/s** | **5.0x higher** |

*Notes:*
- *`sizeof(coax_conn_t)` in C is **256 bytes** with **0 bytes** of idle read buffer and **1** interned identifier shared across all 10,000 clients.*
- *The Plain Ruby baseline above is a stripped-down, minimal pure-Ruby harness (~21 objects/conn). Full stock Rails ActionCable holds `ActionDispatch::Request`, `CookieJar`, `WebSocket::Driver::Hybi`, `Stream`, `MessageBuffer`, and `TaggedLoggerProxy` (~150–400 KB and 300–600+ Ruby objects per connection, or ~1.5–4.0 GB for 10,000 clients).*
- *End-to-end broadcast throughput above includes the single-threaded Ruby client driver sequentially reading all 200,000 frames over loopback TCP.*

## Development & Testing

```bash
ruby -S rake compile     # Build ext/coax/coax_ext.so
ruby -S rake test_c      # Run C11 unit tests with ASan + UBSan (-Wall -Wextra -Werror)
ruby -S rake test_ruby   # Run Ruby protocol, hibernation, and stampede tests
ruby -S rake test        # Run everything
CLIENTS=10000 BROADCASTS=20 ruby bench/compare_ruby_vs_coax.rb
```

See [plans/architecture.md](plans/architecture.md) for the full design document.
