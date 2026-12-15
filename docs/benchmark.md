# Benchmarks

Measured on Ruby 4.0.10 with server and client processes pinned to separate CPU cores via `taskset` and warmed up before sampling.

- **Memory (RSS)** is the steady resident set size (`VmRSS`) of the server process once all 1,000 clients are connected and subscribed.
- **Peak memory (RSS)** is the maximum resident set size (`VmHWM`) reached by the server process during the benchmark.
- **Throughput** is sustained frames delivered per second (`frames/s`) for broadcast tests, or channel actions completed per second (`req/s`) for CPU-heavy tests.
- **Fan-Out latency** is the time until all 1,000 clients receive a broadcast (or a concurrent batch of actions completes).
- **Delivery latency** is per-client delivery time.

## 1,000 clients, 1 CPU core, 1GB RAM

Command: `bin/benchmark --cpu 1 --mem 1G --clients 1000 --channels 6 --subscriptions 1`

### Synthetic test

| Metric | Stock ActionCable | Coax | Coax (Ractor) |
|:---|---:|---:|---:|
| Memory (RSS) | 143.1 MB | 77.4 MB (**1.8× less**) | 106.3 MB (1.3× less) |
| Peak Memory (RSS) | 148.3 MB | 79.5 MB (**1.9× less**) | 108.4 MB (1.4× less) |
| Throughput | 42,588 frames/s | 200,601 frames/s (4.7× more) | 205,820 frames/s (**4.8× more**) |
| Fan-Out latency p50 | 23.4 ms | 5.0 ms (4.7× faster) | 4.8 ms (**4.8× faster**) |
| Fan-Out latency p90 | 24.9 ms | 5.9 ms (4.2× faster) | 5.7 ms (**4.3× faster**) |
| Fan-Out latency p99 | 28.0 ms | 6.9 ms (**4.0× faster**) | 7.4 ms (3.8× faster) |
| Delivery latency p50 | 13.4 ms | 1.9 ms (**6.9× faster**) | 2.1 ms (6.5× faster) |
| Delivery latency p90 | 21.3 ms | 3.7 ms (5.7× faster) | 3.5 ms (**6.0× faster**) |
| Delivery latency p99 | 24.3 ms | 4.8 ms (**5.1× faster**) | 4.8 ms (**5.1× faster**) |

### CPU-heavy synthetic test

| Metric | Stock ActionCable | Coax | Coax (Ractor) |
|:---|---:|---:|---:|
| Memory (RSS) | 142.3 MB | 82.0 MB (**1.7× less**) | 108.1 MB (1.3× less) |
| Peak Memory (RSS) | 145.6 MB | 82.0 MB (**1.8× less**) | 108.1 MB (1.3× less) |
| Throughput | 5,288 req/s | 6,489 req/s (**1.2× more**) | 6,483 req/s (**1.2× more**) |
| Fan-Out latency p50 | 7.2 ms | 6.2 ms (**1.2× faster**) | 6.2 ms (**1.2× faster**) |
| Fan-Out latency p90 | 8.8 ms | 6.3 ms (**1.4× faster**) | 6.3 ms (**1.4× faster**) |
| Fan-Out latency p99 | 11.6 ms | 6.4 ms (**1.8× faster**) | 6.8 ms (1.7× faster) |
| Delivery latency p50 | 4.0 ms | 6.0 ms (1.4× slower) | 3.4 ms (**1.2× faster**) |
| Delivery latency p90 | 6.9 ms | 6.2 ms (1.1× faster) | 5.7 ms (**1.2× faster**) |
| Delivery latency p99 | 9.9 ms | 6.4 ms (1.5× faster) | 6.2 ms (**1.6× faster**) |

### Campfire (commit [`6ce17df`](https://github.com/basecamp/once-campfire/commit/6ce17df))

| Metric | Stock ActionCable | Coax | Coax (Ractor) |
|:---|---:|---:|---:|
| Memory (RSS) | 558.2 MB | 325.0 MB (**1.7× less**) | 395.2 MB (1.4× less) |
| Peak Memory (RSS) | 566.4 MB | 325.0 MB (**1.7× less**) | 395.4 MB (1.4× less) |
| Throughput | 20,344 frames/s | 91,232 frames/s (**4.5× more**) | 80,040 frames/s (3.9× more) |
| Fan-Out latency p50 | 40.7 ms | 8.9 ms (**4.6× faster**) | 10.7 ms (3.8× faster) |
| Fan-Out latency p90 | 82.0 ms | 10.7 ms (**7.7× faster**) | 18.5 ms (4.4× faster) |
| Fan-Out latency p99 | 119.1 ms | 22.7 ms (**5.2× faster**) | 40.6 ms (2.9× faster) |
| Delivery latency p50 | 24.6 ms | 6.5 ms (**3.8× faster**) | 8.0 ms (3.1× faster) |
| Delivery latency p90 | 44.4 ms | 8.9 ms (**5.0× faster**) | 16.9 ms (2.6× faster) |
| Delivery latency p99 | 77.3 ms | 20.9 ms (**3.7× faster**) | 38.7 ms (2.0× faster) |

## 1,000 clients, 4 CPU cores, 2GB RAM

Command: `bin/benchmark --cpu 4 --mem 2G --clients 1000 --channels 6 --subscriptions 1`

### Synthetic test

| Metric | Stock ActionCable | Coax | Coax (Ractor) |
|:---|---:|---:|---:|
| Memory (RSS) | 144.3 MB | 81.8 MB (**1.8× less**) | 105.2 MB (1.4× less) |
| Peak Memory (RSS) | 151.0 MB | 83.9 MB (**1.8× less**) | 107.5 MB (1.4× less) |
| Throughput | 40,448 frames/s | 217,557 frames/s (5.4× more) | 232,101 frames/s (**5.7× more**) |
| Fan-Out latency p50 | 23.4 ms | 4.7 ms (4.9× faster) | 4.5 ms (**5.2× faster**) |
| Fan-Out latency p90 | 26.7 ms | 5.3 ms (5.1× faster) | 4.8 ms (**5.6× faster**) |
| Fan-Out latency p99 | 45.0 ms | 6.4 ms (7.1× faster) | 6.1 ms (**7.4× faster**) |
| Delivery latency p50 | 13.8 ms | 1.1 ms (**12.2× faster**) | 1.6 ms (8.9× faster) |
| Delivery latency p90 | 22.1 ms | 3.0 ms (7.4× faster) | 2.5 ms (**8.9× faster**) |
| Delivery latency p99 | 34.2 ms | 4.3 ms (7.9× faster) | 3.4 ms (**10.0× faster**) |

### CPU-heavy synthetic test

| Metric | Stock ActionCable | Coax | Coax (Ractor) |
|:---|---:|---:|---:|
| Memory (RSS) | 149.2 MB | 82.0 MB (**1.8× less**) | 102.6 MB (1.5× less) |
| Peak Memory (RSS) | 152.8 MB | 82.0 MB (**1.9× less**) | 102.6 MB (1.5× less) |
| Throughput | 5,115 req/s | 6,947 req/s (1.4× more) | 14,711 req/s (**2.9× more**) |
| Fan-Out latency p50 | 7.3 ms | 5.7 ms (1.3× faster) | 2.7 ms (**2.7× faster**) |
| Fan-Out latency p90 | 10.1 ms | 5.9 ms (1.7× faster) | 2.8 ms (**3.5× faster**) |
| Fan-Out latency p99 | 13.3 ms | 6.4 ms (2.1× faster) | 3.2 ms (**4.2× faster**) |
| Delivery latency p50 | 4.0 ms | 3.0 ms (1.4× faster) | 1.5 ms (**2.7× faster**) |
| Delivery latency p90 | 7.2 ms | 5.3 ms (1.4× faster) | 2.5 ms (**2.9× faster**) |
| Delivery latency p99 | 11.5 ms | 5.8 ms (2.0× faster) | 3.1 ms (**3.8× faster**) |

### Campfire (commit [`6ce17df`](https://github.com/basecamp/once-campfire/commit/6ce17df))

| Metric | Stock ActionCable | Coax | Coax (Ractor) |
|:---|---:|---:|---:|
| Memory (RSS) | 556.6 MB | 323.7 MB (**1.7× less**) | 424.7 MB (1.3× less) |
| Peak Memory (RSS) | 564.9 MB | 323.7 MB (**1.7× less**) | 424.7 MB (1.3× less) |
| Throughput | 20,422 frames/s | 204,958 frames/s (**10.0× more**) | 162,298 frames/s (7.9× more) |
| Fan-Out latency p50 | 42.5 ms | 10.7 ms (**4.0× faster**) | 10.5 ms (**4.0× faster**) |
| Fan-Out latency p90 | 72.4 ms | 12.8 ms (**5.7× faster**) | 14.5 ms (5.0× faster) |
| Fan-Out latency p99 | 109.8 ms | 18.6 ms (**5.9× faster**) | 20.1 ms (5.5× faster) |
| Delivery latency p50 | 25.4 ms | 7.1 ms (**3.6× faster**) | 7.6 ms (3.3× faster) |
| Delivery latency p90 | 45.1 ms | 10.3 ms (**4.4× faster**) | 11.8 ms (3.8× faster) |
| Delivery latency p99 | 99.6 ms | 18.0 ms (5.5× faster) | 16.6 ms (**6.0× faster**) |

## Comparing against AnyCable

To run an apples-to-apples benchmark against `anycable-go` on your own machine (requires Redis and `anycable-go` in `PATH`):

```bash
bin/benchmark anycable --cpu 1 --mem 1G --clients 1000 --channels 6 --subscriptions 1
bin/benchmark anycable --cpu 4 --mem 2G --clients 1000 --channels 6 --subscriptions 1
```
