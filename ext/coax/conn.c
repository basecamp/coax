#include "conn.h"

#include <stdlib.h>
#include <string.h>

int coax_conn_pool_init(coax_conn_pool_t *pool, uint32_t max_write_queue_bytes, uint32_t max_frame_size) {
    memset(pool, 0, sizeof(*pool));
    pool->max_write_queue_bytes = max_write_queue_bytes > 0 ? max_write_queue_bytes : COAX_DEFAULT_MAX_WRITE_QUEUE;
    pool->max_frame_size = max_frame_size > 0 ? max_frame_size : COAX_WS_DEFAULT_MAX_FRAME;
    return 0;
}

void coax_conn_pool_destroy(coax_conn_pool_t *pool) {
    for (uint32_t s = 0; s < pool->slab_count; s++) {
        coax_conn_t *slab = pool->slabs[s];
        for (uint32_t i = 0; i < COAX_SLAB_SIZE; i++) {
            coax_conn_t *c = &slab[i];
            if (c->state != COAX_CONN_STATE_FREE) {
                coax_conn_clear_wq(c);
                coax_ws_parser_destroy(&c->parser);
                free(c->subs);
                if (c->fd != COAX_INVALID_SOCK) {
                    coax_sock_close(c->fd);
                    c->fd = COAX_INVALID_SOCK;
                }
                            if (c->state == COAX_CONN_STATE_CLOSING && pool->closing_count > 0) {
                    pool->closing_count--;
                }
                c->state = COAX_CONN_STATE_FREE;
                c->closing_since_ms = 0;
            }
        }
        free(slab);
    }
    free(pool->slabs);
    free(pool->free_slots);
    memset(pool, 0, sizeof(*pool));
}

static bool pool_grow_slab(coax_conn_pool_t *pool) {
    if (pool->slab_count == pool->slab_cap) {
        uint32_t new_cap = pool->slab_cap ? pool->slab_cap * 2 : 8;
        coax_conn_t **ns = (coax_conn_t **)realloc(pool->slabs, (size_t)new_cap * sizeof(coax_conn_t *));
        if (!ns) return false;
        pool->slabs = ns;
        pool->slab_cap = new_cap;
    }
    coax_conn_t *slab = (coax_conn_t *)calloc(COAX_SLAB_SIZE, sizeof(coax_conn_t));
    if (!slab) return false;
    uint32_t base_slot = pool->slab_count * COAX_SLAB_SIZE;
    for (uint32_t i = 0; i < COAX_SLAB_SIZE; i++) {
        slab[i].fd = COAX_INVALID_SOCK;
        slab[i].slot = base_slot + i;
        slab[i].generation = 1;
        slab[i].state = COAX_CONN_STATE_FREE;
    }
    pool->slabs[pool->slab_count++] = slab;
    return true;
}

coax_conn_t *coax_conn_alloc(coax_conn_pool_t *pool, coax_sock_t fd) {
    uint32_t slot;
    if (pool->free_count > 0) {
        slot = pool->free_slots[--pool->free_count];
    } else {
        uint32_t slab_idx = pool->next_slot / COAX_SLAB_SIZE;
        if (slab_idx >= pool->slab_count) {
            if (!pool_grow_slab(pool)) return NULL;
        }
        slot = pool->next_slot++;
    }

    coax_conn_t *c = &pool->slabs[slot / COAX_SLAB_SIZE][slot % COAX_SLAB_SIZE];
    uint32_t gen = c->generation;
    memset(c, 0, sizeof(*c));
    c->fd = fd;
    c->slot = slot;
    c->generation = gen;
    c->state = COAX_CONN_STATE_OPEN;
    coax_ws_parser_init(&c->parser, pool->max_frame_size);
    pool->active_count++;
    return c;
}

coax_conn_t *coax_conn_get(coax_conn_pool_t *pool, uint64_t id) {
    uint32_t slot = coax_conn_id_slot(id);
    uint32_t gen = coax_conn_id_gen(id);
    if (slot >= pool->next_slot) return NULL;
    coax_conn_t *c = &pool->slabs[slot / COAX_SLAB_SIZE][slot % COAX_SLAB_SIZE];
    if (c->state == COAX_CONN_STATE_FREE || c->generation != gen) return NULL;
    return c;
}

void coax_conn_clear_wq(coax_conn_t *c) {
    coax_wq_node_t *n = c->wq_head;
    while (n) {
        coax_wq_node_t *next = n->next;
        coax_buf_unref(n->buf);
        free(n);
        n = next;
    }
    c->wq_head = NULL;
    c->wq_tail = NULL;
    c->wq_bytes = 0;
}

void coax_conn_free(coax_conn_pool_t *pool, coax_conn_t *c) {
    if (!c || c->state == COAX_CONN_STATE_FREE) return;

    coax_conn_clear_wq(c);
    coax_ws_parser_destroy(&c->parser);
    free(c->subs);
    c->subs = NULL;
    c->sub_count = 0;
    c->sub_cap = 0;

    if (c->fd != COAX_INVALID_SOCK) {
        coax_sock_close(c->fd);
        c->fd = COAX_INVALID_SOCK;
    }

    if (c->state == COAX_CONN_STATE_CLOSING && pool->closing_count > 0) {
        pool->closing_count--;
    }
    c->state = COAX_CONN_STATE_FREE;
    c->closing_since_ms = 0;
    c->generation = (c->generation + 1U) & 0xFFFFFFU;
    if (c->generation == 0) c->generation = 1;

    if (pool->free_count == pool->free_cap) {
        uint32_t new_cap = pool->free_cap ? pool->free_cap * 2 : 256;
        uint32_t *nf = (uint32_t *)realloc(pool->free_slots, (size_t)new_cap * sizeof(uint32_t));
        if (nf) {
            pool->free_slots = nf;
            pool->free_cap = new_cap;
        }
    }
    if (pool->free_count < pool->free_cap) {
        pool->free_slots[pool->free_count++] = c->slot;
    }
    if (pool->active_count > 0) pool->active_count--;
}

bool coax_conn_enqueue_offset(coax_conn_pool_t *pool, coax_conn_t *c, coax_buf_t *buf, uint32_t offset) {
    if (!c || !buf || c->state == COAX_CONN_STATE_FREE || offset >= buf->len) return false;
    uint32_t rem = buf->len - offset;
    /* Allow a single large frame up to max_frame_size + envelope when queue is empty;
     * enforce max_write_queue_bytes strictly once any bytes are already queued. */
    uint32_t single_cap = pool->max_write_queue_bytes;
    uint32_t frame_cap = (pool->max_frame_size <= UINT32_MAX - 8192U)
                             ? (pool->max_frame_size + 8192U)
                             : UINT32_MAX;
    if (frame_cap > single_cap) single_cap = frame_cap;
    if (c->wq_bytes == 0) {
        if (rem > single_cap) {
            pool->slow_consumer_drops++;
            return false;
        }
    } else if (rem > pool->max_write_queue_bytes ||
               c->wq_bytes > pool->max_write_queue_bytes - rem) {
        pool->slow_consumer_drops++;
        return false;
    }
    coax_wq_node_t *node = (coax_wq_node_t *)malloc(sizeof(coax_wq_node_t));
    if (!node) return false;
    node->next = NULL;
    node->buf = coax_buf_ref(buf);
    node->offset = offset;
    if (c->wq_tail) {
        c->wq_tail->next = node;
    } else {
        c->wq_head = node;
    }
    c->wq_tail = node;
    c->wq_bytes += rem;
    return true;
}

bool coax_conn_enqueue(coax_conn_pool_t *pool, coax_conn_t *c, coax_buf_t *buf) {
    return coax_conn_enqueue_offset(pool, c, buf, 0);
}

int coax_conn_send_fast(coax_conn_pool_t *pool, coax_conn_t *c, coax_buf_t *buf) {
    if (!c || !buf || c->state == COAX_CONN_STATE_FREE) return -1;
    if (c->wq_head == NULL) {
        /* Fast path: 0 malloc, 0 free, 0 atomic refcnt ops when socket accepts the frame! */
        coax_ssize_t sent = coax_sock_write(c->fd, buf->data, buf->len);
        if (sent == (coax_ssize_t)buf->len) {
            return 0;
        }
        if (sent < 0) {
            if (!coax_sock_would_block()) return -1;
            sent = 0;
        }
        return coax_conn_enqueue_offset(pool, c, buf, (uint32_t)sent) ? 1 : -2;
    }
    if (!coax_conn_enqueue_offset(pool, c, buf, 0)) return -2;
    int res = coax_conn_flush(c);
    return res;
}

int coax_conn_flush(coax_conn_t *c) {
    while (c->wq_head) {
        coax_iov_t iovs[16];
        int count = 0;
        for (coax_wq_node_t *n = c->wq_head; n && count < 16; n = n->next) {
            iovs[count].base = n->buf->data + n->offset;
            iovs[count].len = n->buf->len - n->offset;
            count++;
        }

        coax_ssize_t sent = coax_sock_writev(c->fd, iovs, count);
        if (sent < 0) {
            if (coax_sock_would_block()) {
                return 1; /* More to write when writable */
            }
            return -1; /* Socket error */
        }
        if (sent == 0) {
            return 1;
        }

        size_t rem = (size_t)sent;
        while (rem > 0 && c->wq_head) {
            coax_wq_node_t *n = c->wq_head;
            size_t avail = n->buf->len - n->offset;
            if (rem >= avail) {
                rem -= avail;
                c->wq_bytes -= (uint32_t)avail;
                c->wq_head = n->next;
                if (!c->wq_head) c->wq_tail = NULL;
                coax_buf_unref(n->buf);
                free(n);
            } else {
                n->offset += (uint32_t)rem;
                c->wq_bytes -= (uint32_t)rem;
                rem = 0;
            }
        }
    }
    return 0; /* Fully drained */
}

#define COAX_DEFAULT_MAX_SUBS_PER_CONN 1024U

coax_conn_sub_t *coax_conn_find_sub(coax_conn_t *c, uint32_t stream_id, uint32_t ident_id) {
    for (uint16_t i = 0; i < c->sub_count; i++) {
        if (c->subs[i].stream_id == stream_id && c->subs[i].ident_id == ident_id) {
            return &c->subs[i];
        }
    }
    return NULL;
}

bool coax_conn_add_sub(coax_conn_t *c, uint32_t stream_id, uint32_t ident_id, uint32_t max_subs) {
    if (coax_conn_find_sub(c, stream_id, ident_id) != NULL) {
        return true; /* Already subscribed */
    }
    uint32_t limit = max_subs > 0 ? max_subs : COAX_DEFAULT_MAX_SUBS_PER_CONN;
    if (limit > 65535U) limit = 65535U;
    if (c->sub_count >= limit) return false;
    if (c->sub_count == c->sub_cap) {
        uint32_t next_cap = c->sub_cap ? (uint32_t)c->sub_cap * 2U : 4U;
        if (next_cap > 65535U) next_cap = 65535U;
        uint16_t new_cap = (uint16_t)next_cap;
        coax_conn_sub_t *ns = (coax_conn_sub_t *)realloc(c->subs, (size_t)new_cap * sizeof(coax_conn_sub_t));
        if (!ns) return false;
        c->subs = ns;
        c->sub_cap = new_cap;
    }
    c->subs[c->sub_count].stream_id = stream_id;
    c->subs[c->sub_count].ident_id = ident_id;
    c->subs[c->sub_count].group_idx = 0;
    c->sub_count++;
    return true;
}

bool coax_conn_remove_sub(coax_conn_t *c, uint32_t stream_id, uint32_t ident_id) {
    for (uint16_t i = 0; i < c->sub_count; i++) {
        if (c->subs[i].stream_id == stream_id && c->subs[i].ident_id == ident_id) {
            c->subs[i] = c->subs[c->sub_count - 1];
            c->sub_count--;
            return true;
        }
    }
    return false;
}

void coax_conn_pool_each(coax_conn_pool_t *pool, coax_conn_iter_fn fn, void *ctx) {
    for (uint32_t s = 0; s < pool->slab_count; s++) {
        coax_conn_t *slab = pool->slabs[s];
        uint32_t limit = COAX_SLAB_SIZE;
        uint32_t base = s * COAX_SLAB_SIZE;
        if (base + limit > pool->next_slot) {
            limit = pool->next_slot - base;
        }
        for (uint32_t i = 0; i < limit; i++) {
            if (slab[i].state == COAX_CONN_STATE_OPEN) {
                fn(&slab[i], ctx);
            }
        }
    }
}

void coax_conn_pool_each_closing(coax_conn_pool_t *pool, coax_conn_iter_fn fn, void *ctx) {
    for (uint32_t s = 0; s < pool->slab_count; s++) {
        coax_conn_t *slab = pool->slabs[s];
        uint32_t limit = COAX_SLAB_SIZE;
        uint32_t base = s * COAX_SLAB_SIZE;
        if (base + limit > pool->next_slot) {
            limit = pool->next_slot - base;
        }
        for (uint32_t i = 0; i < limit; i++) {
            if (slab[i].state == COAX_CONN_STATE_CLOSING) {
                fn(&slab[i], ctx);
            }
        }
    }
}

void coax_conn_pool_each_non_free(coax_conn_pool_t *pool, coax_conn_iter_fn fn, void *ctx) {
    for (uint32_t s = 0; s < pool->slab_count; s++) {
        coax_conn_t *slab = pool->slabs[s];
        uint32_t limit = COAX_SLAB_SIZE;
        uint32_t base = s * COAX_SLAB_SIZE;
        if (base + limit > pool->next_slot) {
            limit = pool->next_slot - base;
        }
        for (uint32_t i = 0; i < limit; i++) {
            if (slab[i].state != COAX_CONN_STATE_FREE) {
                fn(&slab[i], ctx);
            }
        }
    }
}

size_t coax_conn_pool_mem_bytes(const coax_conn_pool_t *pool) {
    size_t total = (size_t)pool->slab_count * COAX_SLAB_SIZE * sizeof(coax_conn_t);
    total += (size_t)pool->free_cap * sizeof(uint32_t);
    return total;
}
