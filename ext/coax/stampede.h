#ifndef COAX_STAMPEDE_H
#define COAX_STAMPEDE_H

#include "platform.h"

/* Token-bucket rate limiter + bounded admission gate for surviving reconnect stampedes */
typedef struct coax_token_bucket {
    double rate_per_sec;
    double burst;
    double tokens;
    uint64_t last_ms;
} coax_token_bucket_t;

typedef struct coax_stampede_guard {
    coax_token_bucket_t connect_bucket;
    coax_token_bucket_t subscribe_bucket;

    uint32_t max_pending_handshakes;
    uint32_t pending_handshakes;

    /* Staggered drain state */
    bool draining;
    uint64_t drain_start_ms;
    uint32_t drain_duration_ms;
    uint32_t drain_cursor;

    /* Stats */
    uint64_t shed_count;
    uint64_t rate_limited_count;
} coax_stampede_guard_t;

void coax_stampede_init(coax_stampede_guard_t *g,
                        double max_connects_per_sec,
                        double max_subscribes_per_sec,
                        uint32_t max_pending_handshakes);

/* Check if a new connection upgrade should be admitted or shed (503 / 1001) */
bool coax_stampede_try_admit(coax_stampede_guard_t *g);
void coax_stampede_handshake_done(coax_stampede_guard_t *g);

/* Token bucket check for dispatching connect/subscribe work to Ruby */
bool coax_stampede_take_connect_token(coax_stampede_guard_t *g, uint64_t now_ms);
bool coax_stampede_take_subscribe_token(coax_stampede_guard_t *g, uint64_t now_ms);

/* Begin staggered drain over duration_ms */
void coax_stampede_start_drain(coax_stampede_guard_t *g, uint32_t duration_ms, uint64_t now_ms);

/* Compute jittered Retry-After seconds (1..15) for 503 overload shedding */
uint32_t coax_stampede_retry_after_sec(uint64_t seed);

#endif /* COAX_STAMPEDE_H */
