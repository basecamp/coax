# Coax

ActionCable, just faster.

## Installation

Add it to your `Gemfile`:

```bash
bundle add coax
```

## Usage

ActionCable automatically uses Coax. There's nothing to change or configure. All existing channels and connections will become faster, or more efficient, or both.

Details about how exactly Coax achieves that can be found in the [architecture guide](./docs/architecture.md).

### Additional features

Coax also comes with its own additional functionality

#### Stats

**`Coax.stats`** gives live engine metrics.

#### Broadcast raw

**`Coax.broadcast_raw(stream, pre_encoded_json)`** fans out pre-serialized JSON as fast as possible.

#### Drain

**`Coax.drain!(timeout: 10)`** triggers a staggered graceful drain with reconnect jitter.

#### Opt-ins and outs

##### `retain_env!`

Keep the full Rack `env` hash on a connection class if your app accesses headers or request metadata after `connect`:

```ruby
class ApplicationCable::Connection < ActionCable::Connection::Base
  retain_env!
end
```

##### `pin_channel!`

Force a channel class to remain pinned in Ruby (note that channels with custom instance variables, `stream_from` blocks/coders, `periodically` timers, or `on_unsubscribe` callbacks are already auto-pinned):

```ruby
class LiveEditorChannel < ApplicationCable::Channel
  pin_channel!
end
```

Pass `pin_channel! false` in a subclass to opt back into hibernation if a parent class called `pin_channel!`.

#### Parallel execution

In ractorized Rails applications, Coax can run ActionCable channels in parallel. This yields a huge
performance boost but changes semantics (for instance, the Channel object becomes immutable) therefore
Channels have to explicitly opt-in by calling `ractor_safe!`.

```ruby
class CryptoChannel < ApplicationCable::Channel
  ractor_safe!

  def subscribed
    stream_from "room_#{params['id']}"
  end

  def sign_payload(data)
    # Each call executes in parallel
    sig = Digest::SHA256.hexdigest(data["blob"])
    transmit(sig: sig, user: connection.user_id)
  end
end
```

### Configuration

Coax will auto-tune its config for whatever machine your app runs on, and it will respect Rails' ActionCable configs.
But the config can be manually tuned too if needed:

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
  config.ractor_workers = Etc.nprocessors # default: 0 (disabled)
end
```

For details, [read the configuration guide](./docs/configuration.md).

## Benchmark

**Memory (RSS)** is the steady resident set size (`VmRSS`) of the server process once all 1,000 clients are connected and subscribed.  
**Peak memory (RSS)** is the maximum resident set size (`VmHWM`) reached by the server process during the benchmark.  
**Fan-Out latency** is the time until all 1,000 clients receive a broadcast.  
**Delivery latency** is per-client delivery time.

### 1,000 clients, 1 CPU core, 1GB RAM

Command: `bin/benchmark --cpu 1 --mem 1G --clients 1000 --channels 6 --subscriptions 1`

In a synthetic test

|                   | Memory (RSS) | Peak Memory (RSS) | Fan-Out latency p50 | p90 | p99 | Delivery latency p50 | p90 | p99 |
|:------------------|-------------:|------------------:|--------------------:|----:|----:|---------------------:|----:|----:|
| Stock ActionCable | 138.7 MB | 147.7 MB | 23.7 ms | 31.1 ms | 60.3 ms | 15.0 ms | 24.8 ms | 55.7 ms |
| Coax              | 73.3 MB | 73.6 MB | 3.8 ms | 5.6 ms | 7.3 ms | 2.0 ms | 3.4 ms | 6.9 ms |
| Coax (Ractor)     | 98.8 MB | 98.8 MB | 4.4 ms | 5.1 ms | 9.2 ms | 2.1 ms | 3.7 ms | 8.5 ms |

In Campfire (commit [`6ce17df`](https://github.com/basecamp/once-campfire/commit/6ce17df), 6 channels per client)

|                   | Memory (RSS) | Peak Memory (RSS) | Fan-Out latency p50 | p90 | p99 | Delivery latency p50 | p90 | p99 |
|:------------------|-------------:|------------------:|--------------------:|----:|----:|---------------------:|----:|----:|
| Stock ActionCable | 547.5 MB | 548.2 MB | 56.4 ms | 110.8 ms | 180.7 ms | 37.5 ms | 82.4 ms | 145.8 ms |
| Coax              | 332.6 MB | 332.6 MB | 20.1 ms | 28.9 ms | 142.2 ms | 17.4 ms | 28.9 ms | 140.9 ms |
| Coax (Ractor)     | 401.6 MB | 401.6 MB | 19.5 ms | 24.8 ms | 174.1 ms | 16.6 ms | 24.5 ms | 172.8 ms |

### 1,000 clients, 4 CPU cores, 2GB RAM

Command: `bin/benchmark --cpu 4 --mem 2G --clients 1000 --channels 6 --subscriptions 1`

In a synthetic test

|                   | Memory (RSS) | Peak Memory (RSS) | Fan-Out latency p50 | p90 | p99 | Delivery latency p50 | p90 | p99 |
|:------------------|-------------:|------------------:|--------------------:|----:|----:|---------------------:|----:|----:|
| Stock ActionCable | 131.5 MB | 148.6 MB | 23.7 ms | 30.1 ms | 37.4 ms | 14.2 ms | 23.0 ms | 32.9 ms |
| Coax              | 80.5 MB | 80.5 MB | 2.5 ms | 4.8 ms | 6.4 ms | 1.0 ms | 2.4 ms | 4.7 ms |
| Coax (Ractor)     | 98.4 MB | 98.9 MB | 2.7 ms | 3.7 ms | 7.4 ms | 1.1 ms | 2.3 ms | 6.4 ms |

In Campfire (commit [`6ce17df`](https://github.com/basecamp/once-campfire/commit/6ce17df), 6 channels per client)

|                   | Memory (RSS) | Peak Memory (RSS) | Fan-Out latency p50 | p90 | p99 | Delivery latency p50 | p90 | p99 |
|:------------------|-------------:|------------------:|--------------------:|----:|----:|---------------------:|----:|----:|
| Stock ActionCable | 537.8 MB | 543.6 MB | 59.5 ms | 108.2 ms | 199.7 ms | 41.5 ms | 89.1 ms | 162.3 ms |
| Coax              | 325.7 MB | 325.7 MB | 18.4 ms | 24.8 ms | 132.2 ms | 16.3 ms | 24.8 ms | 130.6 ms |
| Coax (Ractor)     | 411.8 MB | 411.8 MB | 19.8 ms | 25.3 ms | 174.8 ms | 17.0 ms | 23.4 ms | 173.3 ms |

## Development & Testing

```bash
ruby -S rake compile     # Build ext/coax/coax_ext.so
ruby -S rake test_c      # Run C11 unit tests with ASan + UBSan (-Wall -Wextra -Werror)
ruby -S rake test_ruby   # Run Ruby protocol, hibernation, and stampede tests
ruby -S rake test        # Run everything
CLIENTS=10000 BROADCASTS=20 ruby bench/compare_ruby_vs_coax.rb
```

## License

Coax is licensed under the MIT License. See [the full license text](./LICENSE) for details.
