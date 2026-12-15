# Configuration

Coax auto-configures itself at boot from the host machine (CPU count, `RLIMIT_NOFILE`, RAM), ActiveRecord's database pool, ActionCable's configuration, and Rails' `config.ractorize` setting.

Any option set explicitly in `Coax.configure` always takes precedence over auto-tuned values.

```ruby
# config/initializers/coax.rb
Coax.configure do |config|
  config.io_threads = 2
  config.worker_threads = 4
  config.heartbeat_interval = 3.seconds
  config.max_write_queue_bytes = 512.kilobytes
  config.max_frame_size = 1.megabyte
  config.max_connects_per_sec = 500.0      # 0.0 or Float::INFINITY = unlimited
  config.max_subscribes_per_sec = 2_000.0  # 0.0 or Float::INFINITY = unlimited
  config.max_pending_handshakes = 10_000
  config.max_subscriptions_per_connection = 1_024
  config.max_pending_events = 65_536
  config.max_pending_messages_per_connection = 128
  config.max_pending_bytes_per_connection = 4.megabytes
  config.max_pre_auth_messages = 64
  config.drain_timeout = 10.seconds
  config.hibernation = true
  config.strip_env = true
  config.ractor_workers = 0                # > 0 enables Ruby 4.0 Ractor pool
  config.ractor_default_channels = false
end
```

## Options Reference

| Option | Default / Auto-Tuned Value | Description |
|:-------|:---------------------------|:------------|
| `enabled` | `true` | Set to `false` to bypass Coax and fall back to stock ActionCable. |
| `io_threads` | `[[cpus / 2, 1].max, 4].min` | Number of off-GVL C11 reactor shard threads. |
| `worker_threads` | `ActionCable` `worker_pool_size` (capped at `60%` of AR DB pool, min `1`) | Ruby worker threads handling `connect`, `subscribe`, actions, and `disconnect`. Capped below the DB pool so ActionCable never starves HTTP requests. |
| `heartbeat_interval` | `3.seconds` (`heartbeat_interval_ms`: `3_000`) | Interval for native C11 ActionCable `{"type":"ping",...}` heartbeats. Accepts durations (`3.seconds`, `500.milliseconds`) or numeric seconds. |
| `max_write_queue_bytes` | `512.kilobytes` (`256.kilobytes` if RAM < 1 GiB) | Per-connection slow-consumer write buffer cap; connections exceeding this are evicted with close code `1008`. Set to `Float::INFINITY` for unlimited. |
| `max_frame_size` | `1.megabyte` | Maximum inbound WebSocket message size; oversized frames are rejected with `1009`. Set to `Float::INFINITY` for unlimited. |
| `max_connects_per_sec` | `max(db_pool * 40, 100)` (or `max(cpus * 250, 500)` without AR) | Token-bucket rate limit for `Connection#connect`. Set to `0.0` or `Float::INFINITY` for unlimited. |
| `max_subscribes_per_sec` | `max(db_pool * 120, 300)` (or `max(cpus * 750, 1500)` without AR) | Token-bucket rate limit for validated `subscribe` commands; excess subscribes receive `reject_subscription`. Set to `0.0` or `Float::INFINITY` for unlimited. |
| `max_pending_handshakes` | `min(nofile - reserve, 10_000)` | Maximum concurrent in-flight WebSocket handshakes before shedding with `503 Retry-After`. Set to `Float::INFINITY` for unlimited. |
| `max_subscriptions_per_connection` | `1_024` (`256` if RAM < 1 GiB) | Maximum active subscriptions per WebSocket connection. Set to `Float::INFINITY` for unlimited. |
| `max_pending_events` | `clamp(cpus * 16_384, 32_768..131_072)` (`16_384` if RAM < 1 GiB) | Maximum queued inbound message events in the C-to-Ruby event queue (`:close` and stream lifecycle events are never dropped). Set to `Float::INFINITY` for unlimited. |
| `max_pending_messages_per_connection` | `128` | Maximum unprocessed inbound messages queued in Ruby per connection before evicting with `1008`. Set to `Float::INFINITY` for unlimited. |
| `max_pending_bytes_per_connection` | `4.megabytes` | Maximum unprocessed inbound message bytes queued in Ruby per connection before evicting with `1008`. Set to `Float::INFINITY` for unlimited. |
| `max_pre_auth_messages` | `64` | Maximum frames buffered per connection between HTTP `101` and `Connection#connect` completion. Set to `Float::INFINITY` for unlimited. |
| `drain_timeout` | `10.seconds` | Default duration for `Coax.drain!`. Accepts durations (`10.seconds`, `5.minutes`) or numeric seconds. |
| `hibernation` | `true` | Enable Tier 2 automatic stateless channel hibernation. |
| `strip_env` | `true` | Enable Tier 1 automatic Rack `env` stripping after `connect`. |
| `ractor_workers` | `0` (or `clamp(cpus, 1..16)` when Rails `config.ractorize = true`) | Number of parallel Ruby 4.0 `Ractor` workers for `ractor_safe!` channels. |
| `ractor_default_channels` | `false` (`true` when Rails `config.ractorize = true`) | When `true`, hibernated stateless channels run on Ractors by default unless they opt out with `ractor_safe! false`. |
| `logger` | `ActionCable.server.config.logger` or `Rails.logger` | Logger used for Coax warnings. |

## Rails `config.ractorize` Integration

In Rails applications with `config.ractorize = true`, Coax automatically detects it during boot (via its `:before_ractorize` Railtie hook), sets `ractor_workers = clamp(cpus, 1..16)`, and sets `ractor_default_channels = true` unless explicitly overridden.
