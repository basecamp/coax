# Coax

ActionCable, just faster and more efficient.

## Installation

Add it:

```bash
bundle add coax
```

## Usage

ActionCable automatically uses Coax. There's nothing to change or configure. All existing channels and connections will become faster, or more efficient, or both.

In our 1,000-client Campfire benchmarks on 4 cores, Coax delivers **10× higher broadcast throughput**, **4–6× lower latency**, for **1.7× less memory**. On CPU-heavy channel actions it delivers **2.9× higher throughput**.

See the [benchmarks](./docs/benchmark.md) for a detailed breakdown of the improvements Coax can bring.
Check out the [architecture doc](./docs/architecture.md) to learn how it works.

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

Keep the full Rack `env` hash on a connection class if your app accesses headers or request metadata after `connect`

```ruby
class ApplicationCable::Connection < ActionCable::Connection::Base
  retain_env!
end
```

##### `pin_channel!`

By default, Coax hibernates stateless channels after `subscribed` finishes — letting Ruby GC the `Channel` object while keeping only the subscription in C, and lazily rehydrating it if an action arrives later. Call `pin_channel!` to opt out of hibernation and keep the live Ruby `Channel` instance in memory for the lifetime of the subscription. For example, if it holds external object references or relies on object identity.

```ruby
class LiveEditorChannel < ApplicationCable::Channel
  pin_channel!
end
```

Channels with custom instance variables, `stream_from` blocks/coders, `periodically` timers, or `on_unsubscribe` callbacks already get auto-pinned.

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
  config.heartbeat_interval = 3.seconds
  config.max_write_queue_bytes = 512.kilobytes
  config.max_connects_per_sec = 500.0      # 0.0 or Float::INFINITY = unlimited
  config.max_subscribes_per_sec = 2_000.0  # 0.0 or Float::INFINITY = unlimited
  config.max_pending_handshakes = 10_000
  config.drain_timeout = 10.seconds
  config.hibernation = true
  config.strip_env = true
  config.ractor_workers = Etc.nprocessors  # default: 0 (disabled)
end
```

For details, [read the configuration guide](./docs/configuration.md).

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
