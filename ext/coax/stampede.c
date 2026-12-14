#include "stampede.h"

#include <string.h>

static void bucket_init(coax_token_bucket_t *b, double rate_per_sec) {
    b->rate_per_sec = rate_per_sec;
    b->burst = rate_per_sec > 0.0 ? (rate_per_sec < 10.0 ? 10.0 : rate_per_sec * 0.25) : 0.0;
    if (b->burst < 1.0 && rate_per_sec > 0.0) b->burst = 1.0;
    b->tokens = b->burst;
    b->last_ms = coax_monotonic_ms();
}

static bool bucket_take(coax_token_bucket_t *b, uint64_t now_ms) {
    if (b->rate_per_sec <= 0.0) return true; /* Unlimited */
    if (now_ms > b->last_ms) {
        double elapsed_sec = (double)(now_ms - b->last_ms) / 1000.0;
        b->tokens += elapsed_sec * b->rate_per_sec;
        if (b->tokens > b->burst) b->tokens = b->burst;
        b->last_ms = now_ms;
    }
    if (b->tokens >= 1.0) {
        b->tokens -= 1.0;
        return true;
    }
    return false;
}

void coax_stampede_init(coax_stampede_guard_t *g,
                        double max_connects_per_sec,
                        double max_subscribes_per_sec,
                        uint32_t max_pending_handshakes) {
    memset(g, 0, sizeof(*g));
    bucket_init(&g->connect_bucket, max_connects_per_sec);
    bucket_init(&g->subscribe_bucket, max_subscribes_per_sec);
    g->max_pending_handshakes = max_pending_handshakes > 0 ? max_pending_handshakes : 10000U;
}

bool coax_stampede_try_admit(coax_stampede_guard_t *g) {
    if (g->draining || g->pending_handshakes >= g->max_pending_handshakes) {
        g->shed_count++;
        return false;
    }
    g->pending_handshakes++;
    return true;
}

void coax_stampede_handshake_done(coax_stampede_guard_t *g) {
    if (g->pending_handshakes > 0) {
        g->pending_handshakes--;
    }
}

bool coax_stampede_take_connect_token(coax_stampede_guard_t *g, uint64_t now_ms) {
    if (bucket_take(&g->connect_bucket, now_ms)) return true;
    g->rate_limited_count++;
    return false;
}

bool coax_stampede_take_subscribe_token(coax_stampede_guard_t *g, uint64_t now_ms) {
    if (bucket_take(&g->subscribe_bucket, now_ms)) return true;
    g->rate_limited_count++;
    return false;
}

void coax_stampede_start_drain(coax_stampede_guard_t *g, uint32_t duration_ms, uint64_t now_ms) {
    g->draining = true;
    g->drain_start_ms = now_ms;
    g->drain_duration_ms = duration_ms > 0 ? duration_ms : 5000U;
    g->drain_cursor = 0;
}

uint32_t coax_stampede_retry_after_sec(uint64_t seed) {
    /* Fast xorshift64 jitter in [1, 15] seconds */
    uint64_t x = seed ^ 0x9E3779B97F4A7C15ULL;
    x ^= x >> 12;
    x ^= x << 25;
    x ^= x >> 27;
    return (uint32_t)((x * 2685821657736338717ULL) % 15ULL) + 1U;
}
