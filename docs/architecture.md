# Architecture

Coax accelerates Rails' ActionCable without changing its wire protocol or requiring a separate proxy process. It keeps your Ruby `Connection` and `Channel` classes intact while moving WebSocket I/O, framing, heartbeats, and broadcast fan-out into a multi-shard C11 engine running off the Ruby GVL. This allows it to run much faster than any Ruby program could while also
using less memory.

## Overview

```
Browser / Mobile Client (standard ActionCable JS)
        │  HTTP/1.1 Upgrade (WebSocket)
        ▼
   Puma / Rack thread
        │  rack.hijack + HTTP 101 queued in microseconds
        ▼
┌──────────────────────────────────────────────────────────┐
│  Coax C11 Native Reactor (1–4 OS threads, off-GVL)       │
│  • epoll (Linux) / kqueue (macOS, BSD) / poll (Windows)  │
│  • Slab-allocated coax_conn_t (256 bytes/conn)           │
│  • 0-byte idle read buffers (shared 64 KiB scratch/shard)│
│  • Incremental RFC 6455 parser + 64-bit XOR unmask       │
│  • Native 3s ActionCable ping heartbeats                 │
│  • Zero-copy refcounted pub/sub fan-out                  │
│  • Stampede admission gate + staggered 1001 drain        │
└─────────────────────────┬────────────────────────────────┘
                          │  Control events only (connect / subscribe / message / close)
                          ▼
┌──────────────────────────────────────────────────────────┐
│  Coax Ruby Engine                                        │
│  • Dispatcher + bounded per-connection message queues    │
│  • Worker thread pool (auth, subscribe, actions)         │
│  • Tier 1: automatic Rack env stripping after connect    │
│  • Tier 2: stateless Channel hibernation & rehydration   │
│  • AdapterBridge: 1 upstream sub per active stream       │
│  • Optional Ruby 4.0 RactorPool for ractor_safe! channels│
└──────────────────────────────────────────────────────────┘
```

## How It Saves Memory

Stock ActionCable holds onto a full Rack `env` hash, `ActionDispatch::Request`, cookies, Ruby `Connection` object, WebSocket driver, read/write buffers, and a live Ruby `Channel` instance per subscription for the entire lifetime of every socket.

Coax reduces this in three layers:

1. **Compact C11 connection slabs**
    Sockets live in fixed-size slabs with generation-tagged IDs. Idle connections allocate **0 bytes** of read buffer - each shard thread reuses a single scratch buffer, and incoming message buffers grow lazily as payload bytes arrive and are freed immediately once a frame completes.
2. **Tier 1: Rack `env` stripping**
    Once `Connection#connect` completes and `identified_by` attributes are captured, Coax discards the Rack `env`, request, and cookies (retaining only `PATH_INFO`, `REMOTE_ADDR`, and `HTTP_SEC_WEBSOCKET_PROTOCOL`). Connections that need the original `env` later can opt out with `retain_env!`.
3. **Tier 2: Stateless channel hibernation**
    After `Channel#subscribed` returns, Coax inspects the channel's instance variables and callbacks:
      - If the channel has no custom instance state, no `stream_from` Ruby callback/custom coder, and no `periodically` timers, Coax **dehydrates** it: the Ruby `Channel` object is eligible for GC, and only its `(conn_id, stream, identifier)` binding remains in C.
      - If the client sends an action later, Coax transparently rehydrates the channel, runs the action, and hibernates it again (or promotes it to pinned if the action adds instance state).
      - Channels with custom instance variables, `stream_from` blocks/coders, `periodically` timers, or `on_unsubscribe` callbacks are **automatically pinned** in Ruby with zero configuration.

## How It Scales Throughput

- **Off-GVL sharded I/O**
    Connections are round-robin assigned to `io_threads` C11 reactor threads. Each shard owns its own poller, connection pool, and pub/sub table with zero cross-shard lock contention.
- **Zero-copy single-frame fan-out**
    Identifiers are interned and pre-JSON-escaped once. When a broadcast arrives for a stream, Coax builds **one** RFC 6455 WebSocket frame per unique identifier group (`{"identifier":"...","message":...}`) and writes it directly to each subscriber's socket via a zero-allocation fast path, only allocating a write-queue node on `EAGAIN`/partial write.
- **O(1) pub/sub & hash-flooding resistance**
    Stream and identifier tables use SipHash-2-4 keyed from the OS CSPRNG with automatic 2× rehashing. Duplicate subscribe checks and unsubscribe/disconnect removals are O(1) via per-connection subscription indices.
- **AdapterBridge**
    Works with every ActionCable adapter (`async`, `redis`, `solid_cable`, `postgresql`, or custom). For external adapters, Coax maintains exactly **one** upstream subscription per active stream name (regardless of how many thousands of local clients are subscribed) and fans out incoming payloads in C.

## Stampede & DoS Protection

- **Admission gate (`503 Retry-After`)**
    Caps concurrent in-flight handshakes below `RLIMIT_NOFILE` and sheds overload immediately with jittered `Retry-After` headers before hijacking.
- **Pre-auth frame buffering**
    Frames pipelined between HTTP `101` and `Connection#connect` completion are buffered behind striped mutexes and replayed only after authentication succeeds.
- **Per-connection queue & slow-consumer caps**
    Abusive clients exceeding `max_pending_messages_per_connection` / `max_pending_bytes_per_connection` or `max_write_queue_bytes` are evicted with WebSocket `1008` without affecting healthy clients.
- **Bounded per-wakeup reads**
    Each shard reads at most 256 KiB per socket per poll wakeup so no single noisy client can starve other connections or heartbeats.
- **Staggered graceful drain**
    `Coax.drain!(timeout: 10)` spreads `disconnect` + WebSocket `1001` closes evenly across the drain window so clients reconnect smoothly instead of all at once.

## Parallel Execution with Ractors (Ruby 4.0+)

When `ractor_workers > 0` (or when Rails' `config.ractorize = true` is enabled), Coax spawns a pool of Ruby 4.0 `Ractor` workers communicating over `Ractor::Port`. Channels that opt in with `ractor_safe!` execute inbound actions in true parallel across CPU cores and write responses directly through the shareable C11 `Coax::Native::Reactor`.
