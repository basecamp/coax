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
**Throughput** is sustained frames delivered per second (`frames/s`) for broadcast tests, or channel actions completed per second (`req/s`) for CPU-heavy tests.  
**Fan-Out latency** is the time until all 1,000 clients receive a broadcast (or a concurrent batch of actions completes).  
**Delivery latency** is per-client delivery time.

### 1,000 clients, 1 CPU core, 1GB RAM

Command: `bin/benchmark --cpu 1 --mem 1G --clients 1000 --channels 6 --subscriptions 1`

In a synthetic test

|                   | Memory (RSS) | Peak Memory (RSS) | Throughput | Fan-Out latency p50 | p90 | p99 | Delivery latency p50 | p90 | p99 |
|:------------------|-------------:|------------------:|-----------:|--------------------:|----:|----:|---------------------:|----:|----:|
| Stock ActionCable | 136.2 MB | 151.8 MB | 30,370 frames/s | 30.4 ms | 40.4 ms | 51.5 ms | 18.4 ms | 30.9 ms | 47.1 ms |
| Coax              | 77.3 MB (**1.8×**) | 77.3 MB (**2.0×**) | 207,227 frames/s (6.8×) | 4.4 ms (6.9×) | 5.9 ms (**6.8×**) | 9.6 ms (**5.4×**) | 2.4 ms (7.7×) | 4.2 ms (**7.4×**) | 8.8 ms (**5.4×**) |
| Coax (Ractor)     | 108.7 MB (1.3×) | 108.7 MB (1.4×) | 211,883 frames/s (**7.0×**) | 4.1 ms (**7.4×**) | 6.4 ms (6.3×) | 11.6 ms (4.4×) | 2.3 ms (**8.0×**) | 4.2 ms (**7.4×**) | 10.8 ms (4.4×) |

In a CPU-heavy synthetic test

|                   | Memory (RSS) | Peak Memory (RSS) | Throughput | Fan-Out latency p50 | p90 | p99 | Delivery latency p50 | p90 | p99 |
|:------------------|-------------:|------------------:|-----------:|--------------------:|----:|----:|---------------------:|----:|----:|
| Stock ActionCable | 136.6 MB | 154.7 MB | 3,989 req/s | 8.1 ms | 10.5 ms | 27.9 ms | 5.2 ms | 9.6 ms | 27.0 ms |
| Coax              | 78.3 MB (**1.7×**) | 78.3 MB (**2.0×**) | 5,094 req/s (**1.3×**) | 7.7 ms (**1.1×**) | 8.2 ms (**1.3×**) | 10.4 ms (**2.7×**) | 4.5 ms (**1.2×**) | 7.3 ms (1.3×) | 9.4 ms (**2.9×**) |
| Coax (Ractor)     | 100.6 MB (1.4×) | 100.6 MB (1.5×) | 4,890 req/s (1.2×) | 7.4 ms (**1.1×**) | 8.4 ms (1.2×) | 17.1 ms (1.6×) | 4.3 ms (**1.2×**) | 7.0 ms (**1.4×**) | 11.6 ms (2.3×) |

In Campfire (commit [`6ce17df`](https://github.com/basecamp/once-campfire/commit/6ce17df))

|                   | Memory (RSS) | Peak Memory (RSS) | Throughput | Fan-Out latency p50 | p90 | p99 | Delivery latency p50 | p90 | p99 |
|:------------------|-------------:|------------------:|-----------:|--------------------:|----:|----:|---------------------:|----:|----:|
| Stock ActionCable | 534.0 MB | 534.0 MB | 14,799 frames/s | 53.9 ms | 113.4 ms | 208.5 ms | 38.9 ms | 88.4 ms | 195.1 ms |
| Coax              | 318.5 MB (**1.7×**) | 318.5 MB (**1.7×**) | 69,159 frames/s (**4.7×**) | 18.3 ms (**2.9×**) | 25.9 ms (4.4×) | 139.4 ms (**1.5×**) | 15.6 ms (**2.5×**) | 23.2 ms (**3.8×**) | 138.1 ms (**1.4×**) |
| Coax (Ractor)     | 378.5 MB (1.4×) | 378.9 MB (1.4×) | 65,152 frames/s (4.4×) | 20.4 ms (2.6×) | 25.0 ms (**4.5×**) | 164.0 ms (1.3×) | 17.5 ms (2.2×) | 23.6 ms (3.7×) | 160.8 ms (1.2×) |

### 1,000 clients, 4 CPU cores, 2GB RAM

Command: `bin/benchmark --cpu 4 --mem 2G --clients 1000 --channels 6 --subscriptions 1`

In a synthetic test

|                   | Memory (RSS) | Peak Memory (RSS) | Throughput | Fan-Out latency p50 | p90 | p99 | Delivery latency p50 | p90 | p99 |
|:------------------|-------------:|------------------:|-----------:|--------------------:|----:|----:|---------------------:|----:|----:|
| Stock ActionCable | 138.8 MB | 153.5 MB | 32,433 frames/s | 27.8 ms | 41.4 ms | 53.4 ms | 17.9 ms | 31.5 ms | 48.3 ms |
| Coax              | 78.6 MB (**1.8×**) | 78.7 MB (**2.0×**) | 316,819 frames/s (**9.8×**) | 2.6 ms (**10.7×**) | 4.1 ms (**10.1×**) | 7.3 ms (**7.3×**) | 1.1 ms (**16.3×**) | 2.7 ms (**11.7×**) | 6.7 ms (**7.2×**) |
| Coax (Ractor)     | 101.6 MB (1.4×) | 101.6 MB (1.5×) | 299,937 frames/s (9.2×) | 3.1 ms (9.0×) | 4.6 ms (9.0×) | 9.8 ms (5.4×) | 1.2 ms (14.9×) | 3.0 ms (10.5×) | 8.9 ms (5.4×) |

In a CPU-heavy synthetic test

|                   | Memory (RSS) | Peak Memory (RSS) | Throughput | Fan-Out latency p50 | p90 | p99 | Delivery latency p50 | p90 | p99 |
|:------------------|-------------:|------------------:|-----------:|--------------------:|----:|----:|---------------------:|----:|----:|
| Stock ActionCable | 138.2 MB | 167.0 MB | 4,344 req/s | 7.1 ms | 10.5 ms | 24.9 ms | 4.2 ms | 10.3 ms | 24.2 ms |
| Coax              | 82.3 MB (**1.7×**) | 82.3 MB (**2.0×**) | 6,418 req/s (1.5×) | 5.8 ms (1.2×) | 6.3 ms (1.7×) | 10.3 ms (**2.4×**) | 3.2 ms (1.3×) | 5.5 ms (1.9×) | 9.8 ms (**2.5×**) |
| Coax (Ractor)     | 98.8 MB (1.4×) | 98.8 MB (1.7×) | 10,110 req/s (**2.3×**) | 3.0 ms (**2.4×**) | 3.8 ms (**2.8×**) | 12.8 ms (1.9×) | 1.8 ms (**2.3×**) | 3.4 ms (**3.0×**) | 11.7 ms (2.1×) |

In Campfire (commit [`6ce17df`](https://github.com/basecamp/once-campfire/commit/6ce17df))

|                   | Memory (RSS) | Peak Memory (RSS) | Throughput | Fan-Out latency p50 | p90 | p99 | Delivery latency p50 | p90 | p99 |
|:------------------|-------------:|------------------:|-----------:|--------------------:|----:|----:|---------------------:|----:|----:|
| Stock ActionCable | 542.7 MB | 552.7 MB | 15,326 frames/s | 52.9 ms | 108.7 ms | 156.0 ms | 35.8 ms | 79.0 ms | 147.8 ms |
| Coax              | 325.3 MB (**1.7×**) | 325.3 MB (**1.7×**) | 117,883 frames/s (**7.7×**) | 18.2 ms (**2.9×**) | 20.9 ms (**5.2×**) | 128.3 ms (**1.2×**) | 15.0 ms (**2.4×**) | 20.9 ms (**3.8×**) | 127.0 ms (**1.2×**) |
| Coax (Ractor)     | 411.9 MB (1.3×) | 411.9 MB (1.3×) | 87,122 frames/s (5.7×) | 20.1 ms (2.6×) | 26.6 ms (4.1×) | 158.5 ms (1.0×) | 17.8 ms (2.0×) | 26.6 ms (3.0×) | 156.5 ms (0.9×) |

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
