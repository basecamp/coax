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

**Ractor RPC Benchmark (`WORKERS=8 ruby bench/ractor_vs_threads.rb`, 32 clients, 512 SHA-256 signing RPCs):**

| Mode | Total Time | RPC Throughput | Speedup |
|---|---:|---:|---:|
| Coax Threads (8 threads, 1 GVL) | 1,206.2 ms | 424 RPC/s | 1.00x |
| **Coax Ractors (8 parallel Ractors)** | **324.4 ms** | **1,578 RPC/s** | **3.72x faster** |

*Note on Ruby 3.4: C-backed Ractor-safe work (`Digest`, `OpenSSL`, `Zlib`, Coax C reactor calls) scales across cores today. Pure Ruby bytecode loops still hit Ruby 3.4's internal VM lock across Ractors and will gain additional speedup as Ruby 3.5/4.0 removes Ractor VM-lock contention.*

## Benchmark: Plain Ruby vs. Coax

Measured on Ruby 3.4 (x86_64 Linux) via `CLIENTS=10000 BROADCASTS=20 ruby bench/compare_ruby_vs_coax.rb` — **10,000 concurrent loopback TCP WebSocket clients** subscribed to a shared room, 20 broadcasts (**200,000 end-to-end WebSocket deliveries**), with server and client driver in isolated processes so `VmRSS` reflects server-side memory only:

| Metric | Plain Ruby (minimal) | Coax (C11 + Hibernation) | Improvement |
|---|---:|---:|---:|
| **Server RSS / connection** | 8.49 KB | **1.83 KB** | **4.6x less RAM** |
| **Total server RSS (10,000 conns)** | 82.89 MB | **17.92 MB** | **4.6x smaller** |
| **Live Ruby GC objects / connection** | 21 objs | **6 objs** | **3.5x fewer GC objects** |
| **Broadcast latency (10,000 clients)** | 67.78 ms | **38.02 ms** | **1.8x faster** |
| **End-to-end broadcast throughput** | 147,530 msg/s | **263,036 msg/s** | **1.8x higher** |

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
