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

- **`Coax.stats`**: Live engine metrics (`:active_connections`, `:hibernated_channels`, `:pinned_channels`, `:interned_identifiers`, `:total_broadcasts`, `:total_fanout_deliveries`, `:slow_consumer_drops`, `:shed_count`, `:native_pool_bytes`, etc.).
- **`Coax.broadcast_raw(stream, pre_encoded_json)`**: Fan out pre-serialized JSON directly in C.
- **`Coax.drain!(timeout: 10)`**: Trigger a staggered graceful drain with reconnect jitter.
- **Per-class escape hatches:** `retain_env!` on a `Connection` class; `pin_channel!` or `hibernatable false` on a `Channel` class.

## Benchmark Snapshot

Measured via `ruby bench/memory_and_fanout.rb` (400 concurrent clients in a shared room, Ruby 3.4, x86_64 Linux):

- **Connection struct size in C:** `256 bytes` (`sizeof(coax_conn_t)`)
- **Connect + subscribe throughput:** `6,639 conns/sec`
- **Channel hibernation:** `400 hibernated / 0 pinned / 1 interned identifier`
- **Broadcast fan-out (20 broadcasts x 400 clients = 8,000 deliveries):** `0.64 ms/broadcast` (`622,266 deliveries/sec` end-to-end)

## Development & Testing

```bash
ruby -S rake compile     # Build ext/coax/coax_ext.so
ruby -S rake test_c      # Run C11 unit tests with ASan + UBSan (-Wall -Wextra -Werror)
ruby -S rake test_ruby   # Run Ruby protocol, hibernation, and stampede tests
ruby -S rake test        # Run everything
ruby bench/memory_and_fanout.rb
```

See [plans/architecture.md](plans/architecture.md) for the full design document.
