#ifndef COAX_CONN_H
#define COAX_CONN_H

#include "platform.h"
#include "buf.h"
#include "ws.h"

#define COAX_CONN_STATE_FREE    0
#define COAX_CONN_STATE_OPEN    1
#define COAX_CONN_STATE_CLOSING 2

#define COAX_DEFAULT_MAX_WRITE_QUEUE (512U * 1024U) /* 512 KiB slow-consumer cap */

typedef struct coax_wq_node {
    struct coax_wq_node *next;
    coax_buf_t *buf;
    uint32_t offset;
} coax_wq_node_t;

typedef struct {
    uint32_t stream_id;
    uint32_t ident_id;
    uint32_t group_idx;
} coax_conn_sub_t;

/* Compact per-connection state (~288 bytes) allocated in slabs */
typedef struct coax_conn {
    coax_sock_t fd;
    uint32_t slot;
    uint32_t generation;
    uint8_t state;
    uint8_t poll_mask;
    uint8_t close_sent;
    uint8_t hibernated;
    uint64_t closing_since_ms;

    coax_wq_node_t *wq_head;
    coax_wq_node_t *wq_tail;
    uint32_t wq_bytes;

    /* Compact subscription list for fast teardown on disconnect */
    coax_conn_sub_t *subs;
    uint16_t sub_count;
    uint16_t sub_cap;

    coax_ws_parser_t parser;
} coax_conn_t;

static inline uint64_t coax_conn_id_with_shard(uint8_t shard, const coax_conn_t *c) {
    return ((uint64_t)shard << 56) | (((uint64_t)(c->generation & 0xFFFFFFU)) << 32) | (uint64_t)c->slot;
}
static inline uint64_t coax_conn_id(const coax_conn_t *c) {
    return coax_conn_id_with_shard(0, c);
}
static inline uint8_t coax_conn_id_shard(uint64_t id) {
    return (uint8_t)(id >> 56);
}
static inline uint32_t coax_conn_id_slot(uint64_t id) {
    return (uint32_t)(id & 0xFFFFFFFFULL);
}
static inline uint32_t coax_conn_id_gen(uint64_t id) {
    return (uint32_t)((id >> 32) & 0xFFFFFFULL);
}

/* Slab pool for coax_conn_t with O(1) slot+generation lookup */
#define COAX_SLAB_SIZE 1024U

typedef struct coax_conn_pool {
    coax_conn_t **slabs;
    uint32_t slab_count;
    uint32_t slab_cap;

    uint32_t *free_slots;
    uint32_t free_count;
    uint32_t free_cap;

    uint32_t active_count;
    uint32_t closing_count;
    uint32_t next_slot;
    uint32_t max_write_queue_bytes;
    uint32_t max_frame_size;

    /* Stats */
    uint64_t slow_consumer_drops;
} coax_conn_pool_t;

int coax_conn_pool_init(coax_conn_pool_t *pool, uint32_t max_write_queue_bytes, uint32_t max_frame_size);
void coax_conn_pool_destroy(coax_conn_pool_t *pool);

coax_conn_t *coax_conn_alloc(coax_conn_pool_t *pool, coax_sock_t fd);
coax_conn_t *coax_conn_get(coax_conn_pool_t *pool, uint64_t id);
void coax_conn_free(coax_conn_pool_t *pool, coax_conn_t *c);

/* Write queue operations */
bool coax_conn_enqueue(coax_conn_pool_t *pool, coax_conn_t *c, coax_buf_t *buf);
bool coax_conn_enqueue_offset(coax_conn_pool_t *pool, coax_conn_t *c, coax_buf_t *buf, uint32_t offset);
/* Zero-alloc fast path: writes directly when wq is empty; queues remainder on EAGAIN.
 * Returns: 0 = fully written (no alloc!), 1 = queued/partial, -1 = error, -2 = slow-consumer cap */
int coax_conn_send_fast(coax_conn_pool_t *pool, coax_conn_t *c, coax_buf_t *buf);
void coax_conn_clear_wq(coax_conn_t *c);

/* Flush write queue using writev/WSASend. Returns: 0 = drained, 1 = would_block, -1 = error */
int coax_conn_flush(coax_conn_t *c);

/* Subscription tracking on connection */
coax_conn_sub_t *coax_conn_find_sub(coax_conn_t *c, uint32_t stream_id, uint32_t ident_id);
bool coax_conn_add_sub(coax_conn_t *c, uint32_t stream_id, uint32_t ident_id, uint32_t max_subs);
bool coax_conn_remove_sub(coax_conn_t *c, uint32_t stream_id, uint32_t ident_id);

/* Iterate all active (OPEN) connections */
typedef void (*coax_conn_iter_fn)(coax_conn_t *c, void *ctx);
void coax_conn_pool_each(coax_conn_pool_t *pool, coax_conn_iter_fn fn, void *ctx);
void coax_conn_pool_each_closing(coax_conn_pool_t *pool, coax_conn_iter_fn fn, void *ctx);
void coax_conn_pool_each_non_free(coax_conn_pool_t *pool, coax_conn_iter_fn fn, void *ctx);

/* Approximate native memory used by the pool in bytes */
size_t coax_conn_pool_mem_bytes(const coax_conn_pool_t *pool);

#endif /* COAX_CONN_H */
