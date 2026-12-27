#include "reactor.h"

#include <stdio.h>
#include <stdlib.h>
#include <string.h>

#define COAX_WAKEUP_UDATA 0ULL
#define COAX_DEFAULT_MAX_PENDING_EVENTS 65536U
#define COAX_DEFAULT_MAX_PENDING_EVENT_BYTES (32ULL * 1024ULL * 1024ULL)
#define COAX_DEFAULT_CLOSE_TIMEOUT_MS 5000U
#define COAX_MAX_IO_THREADS 16U
#define COAX_MAX_PENDING_CMD_COUNT 65536U
#define COAX_MAX_PENDING_CMD_BYTES (64ULL * 1024ULL * 1024ULL)
#define COAX_MAX_CMDS_PER_TICK 1024U
#define COAX_MAX_PINGS_PER_WAKEUP 16

typedef enum {
    CMD_ADD_CONN = 1,
    CMD_SEND_BUF,
    CMD_CLOSE_CONN,
    CMD_SUBSCRIBE,
    CMD_UNSUBSCRIBE,
    CMD_UNSUBSCRIBE_IDENT,
    CMD_BROADCAST,
    CMD_DRAIN,
    CMD_STOP
} coax_cmd_type_t;

typedef struct coax_cmd {
    struct coax_cmd *next;
    coax_cmd_type_t type;

    /* For CMD_ADD_CONN */
    coax_sock_t fd;
    coax_buf_t *buf;
    coax_buf_t *buf2;
    uint64_t *out_conn_id;
    coax_mutex_t *sync_mu;
    coax_cond_t *sync_cv;
    bool *sync_done;

    /* For CMD_SEND_BUF / CMD_CLOSE_CONN / CMD_SUB / CMD_UNSUB */
    uint64_t conn_id;
    uint16_t close_code;
    uint32_t duration_ms;

    char *str1;
    size_t len1;
    char *str2;
    size_t len2;
    size_t bytes;
} coax_cmd_t;

typedef struct coax_shard {
    uint8_t idx;
    coax_reactor_t *parent;
    coax_poller_t *poller;
    coax_wakeup_t wakeup;
    coax_thread_t thread;
    bool initialized;
    bool wakeup_ready;
    bool thread_started;
    coax_atomic_u32_t running;
    bool accepting;

    /* Owned exclusively by this shard's I/O thread (zero cross-shard contention!) */
    coax_conn_pool_t pool;
    coax_pubsub_t pubsub;
    uint64_t last_heartbeat_ms;
    uint64_t last_drain_tick_ms;
    uint64_t last_close_sweep_ms;

    /* Command queue (Ruby -> Shard) */
    coax_mutex_t cmd_mu;
    coax_cmd_t *cmd_head;
    coax_cmd_t *cmd_tail;
    size_t cmd_count;
    size_t cmd_bytes;

    /* Per-shard stats snapshot */
    coax_mutex_t stats_mu;
    coax_stats_t stats;
} coax_shard_t;

typedef struct coax_evt_conn_stats {
    uint64_t conn_id;
    uint32_t count;
    size_t bytes;
    struct coax_evt_conn_stats *next;
} coax_evt_conn_stats_t;

#define COAX_EVT_CONN_BUCKETS 256U

struct coax_reactor {
    coax_reactor_config_t cfg;
    coax_shard_t *shards;
    uint32_t shard_count;
    coax_atomic_u32_t next_shard;
    coax_atomic_u32_t started;

    /* Stampede guard (shared across shards) */
    coax_mutex_t stampede_mu;
    coax_stampede_guard_t stampede;

    /* Event queue (Shards -> Ruby dispatcher) */
    coax_mutex_t evt_mu;
    coax_cond_t evt_cv;
    coax_event_t *evt_head;
    coax_event_t *evt_tail;
    uint32_t evt_count;
    size_t evt_bytes;
    coax_evt_conn_stats_t *evt_conn_buckets[COAX_EVT_CONN_BUCKETS];
    uint64_t dropped_events;
    bool evt_shutdown;
};

static void evt_conn_stats_get(const coax_reactor_t *r, uint64_t conn_id, uint32_t *out_count, size_t *out_bytes) {
    uint32_t b = (uint32_t)((conn_id ^ (conn_id >> 32)) & (COAX_EVT_CONN_BUCKETS - 1));
    for (coax_evt_conn_stats_t *n = r->evt_conn_buckets[b]; n; n = n->next) {
        if (n->conn_id == conn_id) {
            *out_count = n->count;
            *out_bytes = n->bytes;
            return;
        }
    }
    *out_count = 0;
    *out_bytes = 0;
}

static void evt_conn_stats_add(coax_reactor_t *r, uint64_t conn_id, size_t len) {
    uint32_t b = (uint32_t)((conn_id ^ (conn_id >> 32)) & (COAX_EVT_CONN_BUCKETS - 1));
    for (coax_evt_conn_stats_t *n = r->evt_conn_buckets[b]; n; n = n->next) {
        if (n->conn_id == conn_id) {
            n->count++;
            n->bytes += len;
            return;
        }
    }
    coax_evt_conn_stats_t *n = (coax_evt_conn_stats_t *)malloc(sizeof(*n));
    if (!n) return;
    n->conn_id = conn_id;
    n->count = 1;
    n->bytes = len;
    n->next = r->evt_conn_buckets[b];
    r->evt_conn_buckets[b] = n;
}

static void evt_conn_stats_sub(coax_reactor_t *r, uint64_t conn_id, size_t len) {
    uint32_t b = (uint32_t)((conn_id ^ (conn_id >> 32)) & (COAX_EVT_CONN_BUCKETS - 1));
    coax_evt_conn_stats_t **pp = &r->evt_conn_buckets[b];
    while (*pp) {
        coax_evt_conn_stats_t *n = *pp;
        if (n->conn_id == conn_id) {
            if (n->count > 0) n->count--;
            if (n->bytes > len) n->bytes -= len; else n->bytes = 0;
            if (n->count == 0) {
                *pp = n->next;
                free(n);
            }
            return;
        }
        pp = &n->next;
    }
}

static void evt_conn_stats_clear(coax_reactor_t *r) {
    for (uint32_t i = 0; i < COAX_EVT_CONN_BUCKETS; i++) {
        coax_evt_conn_stats_t *n = r->evt_conn_buckets[i];
        while (n) {
            coax_evt_conn_stats_t *next = n->next;
            free(n);
            n = next;
        }
        r->evt_conn_buckets[i] = NULL;
    }
}

/* Returns: 1 = pushed, 0 = global overload (caller should close with 1013 Try Again Later),
 *         -1 = per-connection flood (caller should evict with 1008 Policy Violation). */
static int reactor_push_event(coax_reactor_t *r, coax_event_type_t type,
                              uint64_t conn_id, uint16_t close_code,
                              const void *data, uint32_t len) {
    size_t per_conn_byte_cap = r->cfg.max_pending_event_bytes / 4;
    if (per_conn_byte_cap < 1024) per_conn_byte_cap = 1024;
    uint32_t per_conn_count_cap = r->cfg.max_pending_events / 4;
    if (per_conn_count_cap < 16) per_conn_count_cap = 16;

    size_t offender_bytes = r->cfg.max_pending_event_bytes / 8;
    if (offender_bytes < 1024) offender_bytes = 1024;
    uint32_t offender_count = r->cfg.max_pending_events / 8;
    if (offender_count < 8) offender_count = 8;

    if (type == COAX_EVT_MESSAGE) {
        coax_mutex_lock(&r->evt_mu);
        uint32_t ccount = 0;
        size_t cbytes = 0;
        evt_conn_stats_get(r, conn_id, &ccount, &cbytes);
        bool conn_over = (ccount >= per_conn_count_cap) ||
                         (r->cfg.max_pending_event_bytes > 0 &&
                          ((size_t)len > per_conn_byte_cap || cbytes > per_conn_byte_cap - (size_t)len));
        bool full = (r->evt_count >= r->cfg.max_pending_events) ||
                    (r->cfg.max_pending_event_bytes > 0 &&
                     ((size_t)len > r->cfg.max_pending_event_bytes ||
                      r->evt_bytes > r->cfg.max_pending_event_bytes - (size_t)len));
        if (conn_over || full) {
            r->dropped_events++;
            bool is_offender = conn_over || (ccount + 1 >= offender_count) || (cbytes + (size_t)len >= offender_bytes);
            coax_mutex_unlock(&r->evt_mu);
            return is_offender ? -1 : 0;
        }
        coax_mutex_unlock(&r->evt_mu);
    }

    coax_event_t *e = (coax_event_t *)calloc(1, sizeof(*e));
    if (!e) return 0;
    e->type = type;
    e->conn_id = conn_id;
    e->close_code = close_code;
    e->len = len;
    if (data && len > 0) {
        e->data = (uint8_t *)malloc((size_t)len + 1);
        if (!e->data) { free(e); return 0; }
        memcpy(e->data, data, len);
        e->data[len] = '\0';
    }

    coax_mutex_lock(&r->evt_mu);
    if (type == COAX_EVT_MESSAGE) {
        uint32_t ccount = 0;
        size_t cbytes = 0;
        evt_conn_stats_get(r, conn_id, &ccount, &cbytes);
        bool conn_over = (ccount >= per_conn_count_cap) ||
                         (r->cfg.max_pending_event_bytes > 0 &&
                          ((size_t)len > per_conn_byte_cap || cbytes > per_conn_byte_cap - (size_t)len));
        bool full = (r->evt_count >= r->cfg.max_pending_events) ||
                    (r->cfg.max_pending_event_bytes > 0 &&
                     ((size_t)len > r->cfg.max_pending_event_bytes ||
                      r->evt_bytes > r->cfg.max_pending_event_bytes - (size_t)len));
        if (conn_over || full) {
            r->dropped_events++;
            bool is_offender = conn_over || (ccount + 1 >= offender_count) || (cbytes + (size_t)len >= offender_bytes);
            coax_mutex_unlock(&r->evt_mu);
            free(e->data);
            free(e);
            return is_offender ? -1 : 0;
        }
        r->evt_bytes += (size_t)len;
        evt_conn_stats_add(r, conn_id, (size_t)len);
    }
    if (r->evt_tail) {
        r->evt_tail->next = e;
    } else {
        r->evt_head = e;
    }
    r->evt_tail = e;
    r->evt_count++;
    coax_cond_signal(&r->evt_cv);
    coax_mutex_unlock(&r->evt_mu);
    return 1;
}

static void on_stream_empty_cb(const char *stream, size_t stream_len, void *ctx) {
    coax_shard_t *s = (coax_shard_t *)ctx;
    reactor_push_event(s->parent, COAX_EVT_STREAM_DEACTIVATED, 0, 0, stream, (uint32_t)stream_len);
}

static void shard_update_poll_mask(coax_shard_t *s, coax_conn_t *c) {
    /* Disarm READ interest once CLOSING so unread data or FIN cannot spin level-triggered pollers. */
    uint8_t want_r = (c->state == COAX_CONN_STATE_CLOSING) ? 0 : COAX_EV_READ;
    uint8_t want_w = (c->wq_head != NULL) ? COAX_EV_WRITE : 0;
    uint8_t mask = want_r | want_w;
    if (mask == c->poll_mask) return;
    c->poll_mask = mask;
    coax_poller_mod(s->poller, c->fd, coax_conn_id_with_shard(s->idx, c), mask);
}

static void shard_begin_closing(coax_shard_t *s, coax_conn_t *c) {
    if (c->state != COAX_CONN_STATE_CLOSING) {
        if (c->state == COAX_CONN_STATE_OPEN) {
            s->pool.closing_count++;
        }
        c->state = COAX_CONN_STATE_CLOSING;
    }
    if (c->closing_since_ms == 0) {
        c->closing_since_ms = coax_monotonic_ms();
    }
}

static void shard_teardown_conn(coax_shard_t *s, coax_conn_t *c, uint16_t code) {
    if (!c || c->state == COAX_CONN_STATE_FREE) return;
    uint64_t cid = coax_conn_id_with_shard(s->idx, c);

    coax_poller_del(s->poller, c->fd);
    coax_pubsub_unsubscribe_conn(&s->pubsub, c, on_stream_empty_cb, s);
    coax_conn_free(&s->pool, c);

    reactor_push_event(s->parent, COAX_EVT_CLOSE, cid, code, NULL, 0);
}

static void shard_send_and_flush(coax_shard_t *s, coax_conn_t *c, coax_buf_t *buf) {
    if (!c || c->state == COAX_CONN_STATE_FREE) return;
    int res = coax_conn_send_fast(&s->pool, c, buf);
    if (res == 0) {
        if (c->state == COAX_CONN_STATE_CLOSING) {
            shard_teardown_conn(s, c, 1000);
        } else if (c->poll_mask & COAX_EV_WRITE) {
            shard_update_poll_mask(s, c);
        }
        return;
    }
    if (res == -2) {
        /* Slow-consumer cap exceeded -> evict to prevent OOM */
        shard_teardown_conn(s, c, 1008);
        return;
    }
    if (res < 0) {
        shard_teardown_conn(s, c, 1006);
        return;
    }
    shard_update_poll_mask(s, c);
}

/* ---- WebSocket callbacks (invoked on shard I/O thread) ---- */

typedef struct {
    coax_shard_t *s;
    coax_conn_t *c;
    bool closed;
    int ping_count;
} ws_cb_ctx_t;

static void ws_on_message(void *ctx, uint8_t opcode, const uint8_t *data, size_t len) {
    ws_cb_ctx_t *w = (ws_cb_ctx_t *)ctx;
    if (w->closed) return;
    if (opcode != COAX_WS_OP_TEXT) {
        /* ActionCable is a text/JSON protocol; reject binary frames (RFC 6455 1003). */
        coax_buf_t *cf = coax_ws_frame_close_buf(1003, NULL, 0);
        if (cf) {
            coax_conn_send_fast(&w->s->pool, w->c, cf);
            coax_buf_unref(cf);
        }
        shard_teardown_conn(w->s, w->c, 1003);
        w->closed = true;
        return;
    }
    int push_res = reactor_push_event(w->s->parent, COAX_EVT_MESSAGE,
                                      coax_conn_id_with_shard(w->s->idx, w->c), 0, data, (uint32_t)len);
    if (push_res <= 0) {
        /* Never silently lose commands: 1008 for flooding offenders, 1013 (Try Again Later) on global overload. */
        uint16_t close_code = (push_res < 0) ? 1008 : 1013;
        coax_buf_t *cf = coax_ws_frame_close_buf(close_code, NULL, 0);
        if (cf) {
            coax_conn_send_fast(&w->s->pool, w->c, cf);
            coax_buf_unref(cf);
        }
        shard_teardown_conn(w->s, w->c, close_code);
        w->closed = true;
    }
}

static void ws_on_ping(void *ctx, const uint8_t *data, size_t len) {
    ws_cb_ctx_t *w = (ws_cb_ctx_t *)ctx;
    if (w->closed) return;
    if (w->ping_count >= COAX_MAX_PINGS_PER_WAKEUP) return;
    w->ping_count++;
    coax_buf_t *pong = coax_ws_frame_pong_buf(data, (uint32_t)len);
    if (pong) {
        shard_send_and_flush(w->s, w->c, pong);
        coax_buf_unref(pong);
        if (w->c->state == COAX_CONN_STATE_FREE) w->closed = true;
    }
}

static void ws_on_pong(void *ctx, const uint8_t *data, size_t len) {
    (void)ctx; (void)data; (void)len;
}

static void ws_on_close(void *ctx, uint16_t code, const uint8_t *reason, size_t len) {
    (void)reason; (void)len;
    ws_cb_ctx_t *w = (ws_cb_ctx_t *)ctx;
    if (w->closed) return;
    if (!w->c->close_sent) {
        w->c->close_sent = 1;
        coax_buf_t *cf = coax_ws_frame_close_buf(code == 1005 ? 1000 : code, NULL, 0);
        if (cf) {
            coax_conn_send_fast(&w->s->pool, w->c, cf);
            coax_buf_unref(cf);
        }
    }
    shard_teardown_conn(w->s, w->c, code);
    w->closed = true;
}

static const coax_ws_callbacks_t g_ws_cbs = {
    .on_message = ws_on_message,
    .on_ping = ws_on_ping,
    .on_pong = ws_on_pong,
    .on_close = ws_on_close
};

/* ---- Broadcast delivery callback ---- */

typedef struct {
    uint64_t conn_id;
    uint16_t code;
} deferred_close_t;

typedef struct {
    coax_shard_t *s;
    deferred_close_t stack_buf[64];
    deferred_close_t *items;
    uint32_t count;
    uint32_t cap;
} broadcast_ctx_t;

static void broadcast_defer_close(broadcast_ctx_t *bc, uint64_t conn_id, uint16_t code) {
    if (bc->count == bc->cap) {
        uint32_t new_cap = bc->cap * 2;
        deferred_close_t *ni;
        if (bc->items == bc->stack_buf) {
            ni = (deferred_close_t *)malloc((size_t)new_cap * sizeof(deferred_close_t));
            if (!ni) return;
            memcpy(ni, bc->stack_buf, (size_t)bc->count * sizeof(deferred_close_t));
        } else {
            ni = (deferred_close_t *)realloc(bc->items, (size_t)new_cap * sizeof(deferred_close_t));
            if (!ni) return;
        }
        bc->items = ni;
        bc->cap = new_cap;
    }
    bc->items[bc->count].conn_id = conn_id;
    bc->items[bc->count].code = code;
    bc->count++;
}

static void deliver_frame_cb(uint64_t conn_id, coax_buf_t *frame, void *ctx) {
    broadcast_ctx_t *bc = (broadcast_ctx_t *)ctx;
    coax_shard_t *s = bc->s;
    coax_conn_t *c = coax_conn_get(&s->pool, conn_id);
    if (!c || c->state != COAX_CONN_STATE_OPEN) return;

    int res = coax_conn_send_fast(&s->pool, c, frame);
    if (res == 0) {
        if (c->poll_mask & COAX_EV_WRITE) shard_update_poll_mask(s, c);
        return;
    }
    if (res == 1) {
        shard_update_poll_mask(s, c);
        return;
    }
    /* Defer teardown until coax_pubsub_broadcast finishes iterating stream groups. */
    shard_begin_closing(s, c);
    broadcast_defer_close(bc, coax_conn_id_with_shard(s->idx, c), (res == -2) ? 1008 : 1006);
}

/* ---- Heartbeat & Staggered Drain ---- */

typedef struct {
    coax_shard_t *s;
    coax_buf_t *frame;
} hb_ctx_t;

static void heartbeat_each_cb(coax_conn_t *c, void *ctx) {
    hb_ctx_t *hb = (hb_ctx_t *)ctx;
    shard_send_and_flush(hb->s, c, hb->frame);
}

typedef struct {
    coax_shard_t *s;
    coax_buf_t *disconnect_frame;
    coax_buf_t *close_frame;
    uint32_t budget;
} drain_ctx_t;

static void drain_each_cb(coax_conn_t *c, void *ctx) {
    drain_ctx_t *dc = (drain_ctx_t *)ctx;
    if (dc->budget == 0) return;
    dc->budget--;
    shard_begin_closing(dc->s, c);
    c->close_sent = 1;
    if (dc->disconnect_frame) coax_conn_enqueue(&dc->s->pool, c, dc->disconnect_frame);
    if (dc->close_frame) coax_conn_enqueue(&dc->s->pool, c, dc->close_frame);
    int res = coax_conn_flush(c);
    if (res <= 0) {
        shard_teardown_conn(dc->s, c, 1001);
    } else {
        shard_update_poll_mask(dc->s, c);
    }
}

typedef struct {
    coax_shard_t *s;
    uint64_t now_ms;
    uint32_t timeout_ms;
} closing_timeout_ctx_t;

static void closing_timeout_cb(coax_conn_t *c, void *ctx) {
    closing_timeout_ctx_t *ct = (closing_timeout_ctx_t *)ctx;
    if (c->wq_head == NULL ||
        (ct->now_ms >= c->closing_since_ms &&
         ct->now_ms - c->closing_since_ms >= ct->timeout_ms)) {
        shard_teardown_conn(ct->s, c, 1001);
    }
}

static void shard_tick_timers(coax_shard_t *s, uint64_t now_ms) {
    coax_reactor_t *r = s->parent;

    /* Enforce hard deadline on backpressured CLOSING connections (O(0) when none are closing) */
    if (s->pool.closing_count > 0 && now_ms - s->last_close_sweep_ms >= 250) {
        s->last_close_sweep_ms = now_ms;
        closing_timeout_ctx_t ct = {
            .s = s,
            .now_ms = now_ms,
            .timeout_ms = r->cfg.close_timeout_ms
        };
        coax_conn_pool_each_closing(&s->pool, closing_timeout_cb, &ct);
    }

    /* Native ActionCable 3s ping heartbeat — 1 frame shared across all connections on this shard */
    if (r->cfg.heartbeat_interval_ms > 0 &&
        s->pool.active_count > 0 &&
        now_ms - s->last_heartbeat_ms >= r->cfg.heartbeat_interval_ms) {
        s->last_heartbeat_ms = now_ms;
        coax_buf_t *ping = coax_ws_frame_ac_ping_buf(coax_unix_time_sec());
        if (ping) {
            hb_ctx_t hb = { .s = s, .frame = ping };
            coax_conn_pool_each(&s->pool, heartbeat_each_cb, &hb);
            coax_buf_unref(ping);
        }
    }

    /* Staggered drain */
    bool draining = false;
    uint64_t drain_start = 0;
    uint32_t drain_dur = 0;
    coax_mutex_lock(&r->stampede_mu);
    draining = r->stampede.draining;
    drain_start = r->stampede.drain_start_ms;
    drain_dur = r->stampede.drain_duration_ms;
    coax_mutex_unlock(&r->stampede_mu);

    if (draining && s->pool.active_count > 0 && now_ms - s->last_drain_tick_ms >= 50) {
        s->last_drain_tick_ms = now_ms;
        uint64_t elapsed = now_ms > drain_start ? (now_ms - drain_start) : 0;
        uint32_t budget;
        if (elapsed >= drain_dur) {
            budget = s->pool.active_count;
        } else {
            uint64_t rem_ticks = (drain_dur - elapsed) / 50;
            if (rem_ticks < 1) rem_ticks = 1;
            budget = (uint32_t)((s->pool.active_count + rem_ticks - 1) / rem_ticks);
            if (budget < 1) budget = 1;
        }

        static const char disc_json[] = "{\"type\":\"disconnect\",\"reason\":\"server_restart\",\"reconnect\":true}";
        coax_buf_t *df = coax_ws_frame_buf(COAX_WS_OP_TEXT, disc_json, (uint32_t)(sizeof(disc_json) - 1));
        coax_buf_t *cf = coax_ws_frame_close_buf(1001, "server_restart", 14);
        drain_ctx_t dc = { .s = s, .disconnect_frame = df, .close_frame = cf, .budget = budget };
        coax_conn_pool_each(&s->pool, drain_each_cb, &dc);
        coax_buf_unref(df);
        coax_buf_unref(cf);
    }
}

static void shard_update_stats(coax_shard_t *s) {
    coax_mutex_lock(&s->stats_mu);
    s->stats.active_connections = s->pool.active_count;
    s->stats.active_streams = s->pubsub.stream_count;
    s->stats.interned_identifiers = s->pubsub.ident_count;
    s->stats.total_subscriptions = s->pubsub.total_subscriptions;
    s->stats.total_broadcasts = s->pubsub.total_broadcasts;
    s->stats.total_fanout_deliveries = s->pubsub.total_fanout_deliveries;
    s->stats.slow_consumer_drops = s->pool.slow_consumer_drops;
    s->stats.native_pool_bytes = coax_conn_pool_mem_bytes(&s->pool);
    coax_mutex_unlock(&s->stats_mu);
}

static void shard_process_commands(coax_shard_t *s) {
    coax_cmd_t *head = NULL;
    coax_cmd_t *tail = NULL;
    size_t taken = 0;
    size_t taken_bytes = 0;
    bool more = false;

    coax_mutex_lock(&s->cmd_mu);
    while (s->cmd_head && taken < COAX_MAX_CMDS_PER_TICK) {
        coax_cmd_t *cmd = s->cmd_head;
        s->cmd_head = cmd->next;
        if (!s->cmd_head) s->cmd_tail = NULL;
        cmd->next = NULL;
        if (tail) {
            tail->next = cmd;
        } else {
            head = cmd;
        }
        tail = cmd;
        taken++;
        taken_bytes += cmd->bytes;
    }
    if (s->cmd_count >= taken) s->cmd_count -= taken; else s->cmd_count = 0;
    if (s->cmd_bytes >= taken_bytes) s->cmd_bytes -= taken_bytes; else s->cmd_bytes = 0;
    more = (s->cmd_head != NULL);
    coax_mutex_unlock(&s->cmd_mu);

    while (head) {
        coax_cmd_t *cmd = head;
        head = cmd->next;

        switch (cmd->type) {
        case CMD_ADD_CONN: {
            uint64_t cid = 0;
            coax_sock_set_nonblock(cmd->fd);
            coax_sock_set_nodelay(cmd->fd);
            coax_conn_t *c = coax_conn_alloc(&s->pool, cmd->fd);
            if (c) {
                cid = coax_conn_id_with_shard(s->idx, c);
                uint8_t mask = COAX_EV_READ;
                if (cmd->buf) {
                    int res = coax_conn_send_fast(&s->pool, c, cmd->buf);
                    if (res < 0) {
                        coax_conn_free(&s->pool, c);
                        cid = 0;
                    } else if (res == 1) {
                        mask |= COAX_EV_WRITE;
                    }
                }
                if (cid != 0) {
                    c->poll_mask = mask;
                    if (coax_poller_add(s->poller, c->fd, cid, mask) != 0) {
                        coax_conn_free(&s->pool, c);
                        cid = 0;
                    }
                }
            } else {
                coax_sock_close(cmd->fd);
            }
            coax_buf_unref(cmd->buf);
            if (cmd->sync_mu && cmd->sync_cv && cmd->sync_done && cmd->out_conn_id) {
                coax_mutex_lock(cmd->sync_mu);
                *cmd->out_conn_id = cid;
                *cmd->sync_done = true;
                coax_cond_signal(cmd->sync_cv);
                coax_mutex_unlock(cmd->sync_mu);
            }
            break;
        }
        case CMD_SEND_BUF: {
            coax_conn_t *c = coax_conn_get(&s->pool, cmd->conn_id);
            if (c && c->state == COAX_CONN_STATE_OPEN && cmd->buf) {
                shard_send_and_flush(s, c, cmd->buf);
            }
            coax_buf_unref(cmd->buf);
            break;
        }
        case CMD_CLOSE_CONN: {
            coax_conn_t *c = coax_conn_get(&s->pool, cmd->conn_id);
            if (c && c->state == COAX_CONN_STATE_OPEN) {
                shard_begin_closing(s, c);
                if (!c->close_sent) {
                    c->close_sent = 1;
                    coax_buf_t *cf = coax_ws_frame_close_buf(
                        cmd->close_code ? cmd->close_code : 1000,
                        cmd->str1, (uint32_t)cmd->len1);
                    if (cf) {
                        int res = coax_conn_send_fast(&s->pool, c, cf);
                        coax_buf_unref(cf);
                        if (res <= 0) {
                            shard_teardown_conn(s, c, cmd->close_code ? cmd->close_code : 1000);
                            free(cmd->str1);
                            free(cmd);
                            continue;
                        }
                        shard_update_poll_mask(s, c);
                        free(cmd->str1);
                        free(cmd);
                        continue;
                    }
                }
                int res = coax_conn_flush(c);
                if (res <= 0) {
                    shard_teardown_conn(s, c, cmd->close_code ? cmd->close_code : 1000);
                } else {
                    shard_update_poll_mask(s, c);
                }
            }
            free(cmd->str1);
            break;
        }
        case CMD_SUBSCRIBE: {
            coax_conn_t *c = coax_conn_get(&s->pool, cmd->conn_id);
            if (c && c->state == COAX_CONN_STATE_OPEN) {
                bool activated = false;
                coax_pubsub_subscribe(&s->pubsub, c, cmd->str1, cmd->len1,
                                      cmd->str2, cmd->len2, &activated);
                if (activated) {
                    reactor_push_event(s->parent, COAX_EVT_STREAM_ACTIVATED, 0, 0,
                                       cmd->str1, (uint32_t)cmd->len1);
                }
            }
            free(cmd->str1);
            free(cmd->str2);
            break;
        }
        case CMD_UNSUBSCRIBE: {
            coax_conn_t *c = coax_conn_get(&s->pool, cmd->conn_id);
            if (c && c->state != COAX_CONN_STATE_FREE) {
                bool deactivated = false;
                coax_pubsub_unsubscribe(&s->pubsub, c, cmd->str1, cmd->len1,
                                        cmd->str2, cmd->len2, &deactivated);
                if (deactivated) {
                    reactor_push_event(s->parent, COAX_EVT_STREAM_DEACTIVATED, 0, 0,
                                       cmd->str1, (uint32_t)cmd->len1);
                }
            }
            free(cmd->str1);
            free(cmd->str2);
            break;
        }
        case CMD_UNSUBSCRIBE_IDENT: {
            coax_conn_t *c = coax_conn_get(&s->pool, cmd->conn_id);
            if (c && c->state != COAX_CONN_STATE_FREE) {
                coax_pubsub_unsubscribe_ident(&s->pubsub, c, cmd->str1, cmd->len1,
                                              on_stream_empty_cb, s);
            }
            free(cmd->str1);
            break;
        }
        case CMD_BROADCAST: {
            if (cmd->buf && cmd->buf2) {
                broadcast_ctx_t bc;
                bc.s = s;
                bc.items = bc.stack_buf;
                bc.count = 0;
                bc.cap = 64;
                coax_pubsub_broadcast(&s->pubsub,
                                      (const char *)cmd->buf->data, cmd->buf->len,
                                      (const char *)cmd->buf2->data, cmd->buf2->len,
                                      deliver_frame_cb, &bc);
                for (uint32_t i = 0; i < bc.count; i++) {
                    coax_conn_t *dc = coax_conn_get(&s->pool, bc.items[i].conn_id);
                    if (dc && dc->state != COAX_CONN_STATE_FREE) {
                        shard_teardown_conn(s, dc, bc.items[i].code);
                    }
                }
                if (bc.items != bc.stack_buf) free(bc.items);
            }
            coax_buf_unref(cmd->buf);
            coax_buf_unref(cmd->buf2);
            break;
        }
        case CMD_DRAIN: {
            /* Drain flag is shared on parent->stampede; next timer tick drains this shard */
            break;
        }
        case CMD_STOP: {
            coax_atomic_store(&s->running, 0);
            break;
        }
        }
        free(cmd);
    }

    if (more && coax_atomic_load(&s->running)) {
        coax_wakeup_signal(&s->wakeup);
    }
}

static void shard_abort_pending_commands(coax_shard_t *s) {
    coax_mutex_lock(&s->cmd_mu);
    coax_cmd_t *head = s->cmd_head;
    s->cmd_head = NULL;
    s->cmd_tail = NULL;
    s->cmd_count = 0;
    s->cmd_bytes = 0;
    coax_mutex_unlock(&s->cmd_mu);

    while (head) {
        coax_cmd_t *cmd = head;
        head = cmd->next;
        if (cmd->type == CMD_ADD_CONN) {
            if (cmd->fd != COAX_INVALID_SOCK) coax_sock_close(cmd->fd);
            if (cmd->sync_mu && cmd->sync_cv && cmd->sync_done && cmd->out_conn_id) {
                coax_mutex_lock(cmd->sync_mu);
                *cmd->out_conn_id = 0;
                *cmd->sync_done = true;
                coax_cond_signal(cmd->sync_cv);
                coax_mutex_unlock(cmd->sync_mu);
            }
        }
        coax_buf_unref(cmd->buf);
        coax_buf_unref(cmd->buf2);
        free(cmd->str1);
        free(cmd->str2);
        free(cmd);
    }
}

static void *shard_thread_main(void *arg) {
    coax_shard_t *s = (coax_shard_t *)arg;
    /* Single shared 64 KiB read scratch buffer per shard thread (0 idle read RAM/conn!) */
    uint8_t stack_scratch[4096];
    uint8_t *heap_scratch = (uint8_t *)malloc(65536);
    uint8_t *scratch = heap_scratch ? heap_scratch : stack_scratch;
    size_t scratch_len = heap_scratch ? 65536 : sizeof(stack_scratch);
    coax_poll_event_t evs[128];

    s->last_heartbeat_ms = coax_monotonic_ms();
    s->last_drain_tick_ms = s->last_heartbeat_ms;
    s->last_close_sweep_ms = s->last_heartbeat_ms;

    while (coax_atomic_load(&s->running)) {
        int n = coax_poller_wait(s->poller, evs, 128, 50);
        if (n > 0) {
            for (int i = 0; i < n; i++) {
                if (evs[i].udata == COAX_WAKEUP_UDATA) {
                    coax_wakeup_drain(&s->wakeup);
                    shard_process_commands(s);
                    continue;
                }

                coax_conn_t *c = coax_conn_get(&s->pool, evs[i].udata);
                if (!c || c->state == COAX_CONN_STATE_FREE) continue;

                if (evs[i].events & COAX_EV_ERR) {
                    shard_teardown_conn(s, c, 1006);
                    continue;
                }

                if (evs[i].events & COAX_EV_WRITE) {
                    int res = coax_conn_flush(c);
                    if (res < 0) {
                        shard_teardown_conn(s, c, 1006);
                        continue;
                    }
                    if (res == 0 && c->state == COAX_CONN_STATE_CLOSING) {
                        shard_teardown_conn(s, c, 1000);
                        continue;
                    }
                    shard_update_poll_mask(s, c);
                }

                if ((evs[i].events & COAX_EV_READ) && c->state == COAX_CONN_STATE_OPEN) {
                    /* Bounded per-wakeup read budget (4 x 64 KiB = 256 KiB) so one noisy
                     * client cannot monopolize its shard thread (epoll/kqueue/poll are LT). */
                    ws_cb_ctx_t wctx = { .s = s, .c = c, .closed = false, .ping_count = 0 };
                    for (int read_iter = 0; read_iter < 4; read_iter++) {
                        coax_ssize_t nr = coax_sock_read(c->fd, scratch, scratch_len);
                        if (nr > 0) {
                            coax_ws_err_t err = coax_ws_parser_feed(&c->parser, scratch, (size_t)nr,
                                                                    &g_ws_cbs, &wctx);
                            if (wctx.closed) break;
                            if (err != COAX_WS_OK) {
                                coax_buf_t *cf = coax_ws_frame_close_buf((uint16_t)err, NULL, 0);
                                if (cf) {
                                    coax_conn_send_fast(&s->pool, c, cf);
                                    coax_buf_unref(cf);
                                }
                                shard_teardown_conn(s, c, (uint16_t)err);
                                break;
                            }
                        } else if (nr == 0) {
                            shard_teardown_conn(s, c, 1006);
                            break;
                        } else {
                            if (!coax_sock_would_block()) {
                                shard_teardown_conn(s, c, 1006);
                            }
                            break;
                        }
                    }
                }
            }
        }

        shard_process_commands(s);
        if (!coax_atomic_load(&s->running)) break;
        shard_tick_timers(s, coax_monotonic_ms());
        shard_update_stats(s);
    }

    shard_abort_pending_commands(s);
    free(heap_scratch);
    return NULL;
}

/* ---- Public API ---- */

static bool shard_push_cmd_bounded(coax_shard_t *s, coax_cmd_t *cmd, size_t cmd_bytes, bool enforce_limit) {
    coax_mutex_lock(&s->cmd_mu);
    if (!s->accepting) {
        coax_mutex_unlock(&s->cmd_mu);
        return false;
    }
    if (enforce_limit &&
        (s->cmd_count >= COAX_MAX_PENDING_CMD_COUNT ||
         cmd_bytes > COAX_MAX_PENDING_CMD_BYTES ||
         s->cmd_bytes > COAX_MAX_PENDING_CMD_BYTES - cmd_bytes)) {
        coax_mutex_unlock(&s->cmd_mu);
        return false;
    }
    cmd->bytes = cmd_bytes;
    cmd->next = NULL;
    if (s->cmd_tail) {
        s->cmd_tail->next = cmd;
    } else {
        s->cmd_head = cmd;
    }
    s->cmd_tail = cmd;
    s->cmd_count++;
    s->cmd_bytes += cmd_bytes;
    coax_mutex_unlock(&s->cmd_mu);
    coax_wakeup_signal(&s->wakeup);
    return true;
}

static bool shard_push_cmd_if_accepting(coax_shard_t *s, coax_cmd_t *cmd) {
    return shard_push_cmd_bounded(s, cmd, 0, false);
}

static coax_shard_t *shard_for_conn(coax_reactor_t *r, uint64_t conn_id) {
    uint8_t idx = coax_conn_id_shard(conn_id);
    if (idx >= r->shard_count) return NULL;
    return &r->shards[idx];
}

coax_reactor_t *coax_reactor_create(const coax_reactor_config_t *cfg) {
    coax_platform_init();
    coax_reactor_t *r = (coax_reactor_t *)calloc(1, sizeof(*r));
    if (!r) return NULL;

    if (cfg) {
        r->cfg = *cfg;
    }
    if (r->cfg.io_threads == 0) r->cfg.io_threads = 1;
    if (r->cfg.io_threads > COAX_MAX_IO_THREADS) r->cfg.io_threads = COAX_MAX_IO_THREADS;
    if (r->cfg.max_write_queue_bytes == 0) r->cfg.max_write_queue_bytes = COAX_DEFAULT_MAX_WRITE_QUEUE;
    if (r->cfg.max_frame_size == 0) r->cfg.max_frame_size = COAX_WS_DEFAULT_MAX_FRAME;
    if (r->cfg.heartbeat_interval_ms == 0) r->cfg.heartbeat_interval_ms = 3000;
    if (r->cfg.max_pending_events == 0) r->cfg.max_pending_events = COAX_DEFAULT_MAX_PENDING_EVENTS;
    if (r->cfg.max_pending_event_bytes == 0) r->cfg.max_pending_event_bytes = COAX_DEFAULT_MAX_PENDING_EVENT_BYTES;
    if (r->cfg.close_timeout_ms == 0) r->cfg.close_timeout_ms = COAX_DEFAULT_CLOSE_TIMEOUT_MS;

    r->shard_count = r->cfg.io_threads;
    r->shards = (coax_shard_t *)calloc(r->shard_count, sizeof(coax_shard_t));
    if (!r->shards) { free(r); return NULL; }

    coax_atomic_store(&r->next_shard, 0);
    coax_stampede_init(&r->stampede, r->cfg.max_connects_per_sec,
                       r->cfg.max_subscribes_per_sec, r->cfg.max_pending_handshakes);

    coax_mutex_init(&r->stampede_mu);
    coax_mutex_init(&r->evt_mu);
    coax_cond_init(&r->evt_cv);

    for (uint32_t i = 0; i < r->shard_count; i++) {
        coax_shard_t *s = &r->shards[i];
        s->idx = (uint8_t)i;
        s->parent = r;
        s->poller = coax_poller_create();
        if (!s->poller) {
            coax_reactor_destroy(r);
            return NULL;
        }
        if (coax_wakeup_init(&s->wakeup) != 0) {
            coax_reactor_destroy(r);
            return NULL;
        }
        s->wakeup_ready = true;
        coax_conn_pool_init(&s->pool, r->cfg.max_write_queue_bytes, r->cfg.max_frame_size);
        if (coax_pubsub_init(&s->pubsub) != 0) {
            coax_conn_pool_destroy(&s->pool);
            coax_reactor_destroy(r);
            return NULL;
        }
        s->pubsub.max_subs_per_conn = r->cfg.max_subscriptions_per_connection;
        coax_mutex_init(&s->cmd_mu);
        coax_mutex_init(&s->stats_mu);
        s->initialized = true;
        coax_poller_add(s->poller, s->wakeup.read_fd, COAX_WAKEUP_UDATA, COAX_EV_READ);
    }
    return r;
}

int coax_reactor_start(coax_reactor_t *r) {
    if (!r || coax_atomic_load(&r->started)) return -1;
    coax_mutex_lock(&r->evt_mu);
    r->evt_shutdown = false;
    coax_mutex_unlock(&r->evt_mu);
    for (uint32_t i = 0; i < r->shard_count; i++) {
        coax_mutex_lock(&r->shards[i].cmd_mu);
        r->shards[i].accepting = true;
        coax_mutex_unlock(&r->shards[i].cmd_mu);
    }
    coax_atomic_store(&r->started, 1);
    for (uint32_t i = 0; i < r->shard_count; i++) {
        coax_atomic_store(&r->shards[i].running, 1);
        if (coax_thread_create(&r->shards[i].thread, shard_thread_main, &r->shards[i]) != 0) {
            coax_atomic_store(&r->shards[i].running, 0);
            coax_reactor_stop(r);
            return -1;
        }
        r->shards[i].thread_started = true;
    }
    return 0;
}

static void shard_force_close_cb(coax_conn_t *c, void *ctx) {
    coax_shard_t *s = (coax_shard_t *)ctx;
    coax_poller_del(s->poller, c->fd);
    coax_pubsub_unsubscribe_conn(&s->pubsub, c, NULL, NULL);
    coax_conn_free(&s->pool, c);
}

void coax_reactor_stop(coax_reactor_t *r) {
    if (!r || !coax_atomic_load(&r->started)) return;
    coax_atomic_store(&r->started, 0);
    for (uint32_t i = 0; i < r->shard_count; i++) {
        coax_shard_t *s = &r->shards[i];
        coax_mutex_lock(&s->cmd_mu);
        s->accepting = false;
        coax_mutex_unlock(&s->cmd_mu);
        coax_atomic_store(&s->running, 0);
        if (s->thread_started) {
            coax_wakeup_signal(&s->wakeup);
        }
    }
    for (uint32_t i = 0; i < r->shard_count; i++) {
        if (r->shards[i].thread_started) {
            coax_thread_join(r->shards[i].thread);
            r->shards[i].thread_started = false;
            coax_atomic_store(&r->shards[i].running, 0);
        }
        shard_abort_pending_commands(&r->shards[i]);
        /* Fully tear down remaining native sockets & subscriptions so restart is clean */
        coax_conn_pool_each_non_free(&r->shards[i].pool, shard_force_close_cb, &r->shards[i]);
        shard_update_stats(&r->shards[i]);
    }

    coax_mutex_lock(&r->stampede_mu);
    r->stampede.draining = false;
    r->stampede.pending_handshakes = 0;
    coax_mutex_unlock(&r->stampede_mu);

    coax_mutex_lock(&r->evt_mu);
    coax_event_t *e = r->evt_head;
    r->evt_head = NULL;
    r->evt_tail = NULL;
    r->evt_count = 0;
    r->evt_bytes = 0;
    evt_conn_stats_clear(r);
    r->evt_shutdown = true;
    coax_cond_broadcast(&r->evt_cv);
    coax_mutex_unlock(&r->evt_mu);

    while (e) {
        coax_event_t *next = e->next;
        free(e->data);
        free(e);
        e = next;
    }
}

void coax_reactor_destroy(coax_reactor_t *r) {
    if (!r) return;
    if (coax_atomic_load(&r->started)) coax_reactor_stop(r);

    if (r->shards) {
        for (uint32_t i = 0; i < r->shard_count; i++) {
            coax_shard_t *s = &r->shards[i];
            if (s->initialized) {
                coax_cmd_t *c = s->cmd_head;
                while (c) {
                    coax_cmd_t *next = c->next;
                    if (c->type == CMD_ADD_CONN && c->fd != COAX_INVALID_SOCK) {
                        coax_sock_close(c->fd);
                    }
                    coax_buf_unref(c->buf);
                    coax_buf_unref(c->buf2);
                    free(c->str1);
                    free(c->str2);
                    free(c);
                    c = next;
                }
                coax_pubsub_destroy(&s->pubsub);
                coax_conn_pool_destroy(&s->pool);
                coax_mutex_destroy(&s->cmd_mu);
                coax_mutex_destroy(&s->stats_mu);
            }
            if (s->wakeup_ready) coax_wakeup_destroy(&s->wakeup);
            if (s->poller) coax_poller_destroy(s->poller);
        }
        free(r->shards);
    }

    coax_event_t *e = r->evt_head;
    while (e) {
        coax_event_t *next = e->next;
        free(e->data);
        free(e);
        e = next;
    }
    evt_conn_stats_clear(r);

    coax_mutex_destroy(&r->stampede_mu);
    coax_mutex_destroy(&r->evt_mu);
    coax_cond_destroy(&r->evt_cv);
    free(r);
}

bool coax_reactor_try_admit(coax_reactor_t *r) {
    coax_mutex_lock(&r->stampede_mu);
    bool ok = coax_stampede_try_admit(&r->stampede);
    coax_mutex_unlock(&r->stampede_mu);
    return ok;
}

void coax_reactor_handshake_done(coax_reactor_t *r) {
    coax_mutex_lock(&r->stampede_mu);
    coax_stampede_handshake_done(&r->stampede);
    coax_mutex_unlock(&r->stampede_mu);
}

bool coax_reactor_take_connect_token(coax_reactor_t *r) {
    coax_mutex_lock(&r->stampede_mu);
    bool ok = coax_stampede_take_connect_token(&r->stampede, coax_monotonic_ms());
    coax_mutex_unlock(&r->stampede_mu);
    return ok;
}

bool coax_reactor_take_subscribe_token(coax_reactor_t *r) {
    coax_mutex_lock(&r->stampede_mu);
    bool ok = coax_stampede_take_subscribe_token(&r->stampede, coax_monotonic_ms());
    coax_mutex_unlock(&r->stampede_mu);
    return ok;
}

uint64_t coax_reactor_add_conn(coax_reactor_t *r, coax_sock_t fd, coax_buf_t *initial_buf) {
    if (!r || !coax_atomic_load(&r->started)) {
        if (fd != COAX_INVALID_SOCK) coax_sock_close(fd);
        return 0;
    }
    uint32_t si = coax_atomic_inc(&r->next_shard) % r->shard_count;
    coax_shard_t *s = &r->shards[si];

    coax_cmd_t *cmd = (coax_cmd_t *)calloc(1, sizeof(*cmd));
    if (!cmd) {
        if (fd != COAX_INVALID_SOCK) coax_sock_close(fd);
        return 0;
    }

    coax_mutex_t mu;
    coax_cond_t cv;
    coax_mutex_init(&mu);
    coax_cond_init(&cv);
    uint64_t out_id = 0;
    bool done = false;

    cmd->type = CMD_ADD_CONN;
    cmd->fd = fd;
    cmd->buf = initial_buf ? coax_buf_ref(initial_buf) : NULL;
    cmd->out_conn_id = &out_id;
    cmd->sync_mu = &mu;
    cmd->sync_cv = &cv;
    cmd->sync_done = &done;

    if (!shard_push_cmd_if_accepting(s, cmd)) {
        coax_buf_unref(cmd->buf);
        free(cmd);
        coax_cond_destroy(&cv);
        coax_mutex_destroy(&mu);
        if (fd != COAX_INVALID_SOCK) coax_sock_close(fd);
        return 0;
    }

    coax_mutex_lock(&mu);
    while (!done) {
        coax_cond_wait(&cv, &mu);
    }
    coax_mutex_unlock(&mu);

    coax_cond_destroy(&cv);
    coax_mutex_destroy(&mu);
    return out_id;
}

bool coax_reactor_send_text(coax_reactor_t *r, uint64_t conn_id, const char *data, uint32_t len) {
    if (!r || !coax_atomic_load(&r->started) || conn_id == 0) return false;
    coax_shard_t *s = shard_for_conn(r, conn_id);
    if (!s) return false;
    coax_buf_t *frame = coax_ws_frame_buf(COAX_WS_OP_TEXT, data, len);
    if (!frame) return false;
    coax_cmd_t *cmd = (coax_cmd_t *)calloc(1, sizeof(*cmd));
    if (!cmd) { coax_buf_unref(frame); return false; }
    cmd->type = CMD_SEND_BUF;
    cmd->conn_id = conn_id;
    cmd->buf = frame;
    if (!shard_push_cmd_bounded(s, cmd, (size_t)frame->len, true)) {
        coax_buf_unref(frame);
        free(cmd);
        return false;
    }
    return true;
}

bool coax_reactor_close_conn(coax_reactor_t *r, uint64_t conn_id, uint16_t code,
                             const char *reason, uint32_t reason_len) {
    if (!r || !coax_atomic_load(&r->started) || conn_id == 0) return false;
    coax_shard_t *s = shard_for_conn(r, conn_id);
    if (!s) return false;
    coax_cmd_t *cmd = (coax_cmd_t *)calloc(1, sizeof(*cmd));
    if (!cmd) return false;
    cmd->type = CMD_CLOSE_CONN;
    cmd->conn_id = conn_id;
    cmd->close_code = code;
    if (!reason) reason_len = 0;
    if (reason_len > 123) reason_len = 123;
    if (reason_len > 0) {
        cmd->str1 = (char *)malloc((size_t)reason_len + 1);
        if (cmd->str1) {
            memcpy(cmd->str1, reason, reason_len);
            cmd->str1[reason_len] = '\0';
            cmd->len1 = reason_len;
        }
    }
    if (!shard_push_cmd_if_accepting(s, cmd)) {
        free(cmd->str1);
        free(cmd);
        return false;
    }
    return true;
}

static char *dup_str(const char *s, size_t len) {
    char *p = (char *)malloc(len + 1);
    if (!p) return NULL;
    memcpy(p, s, len);
    p[len] = '\0';
    return p;
}

bool coax_reactor_subscribe(coax_reactor_t *r, uint64_t conn_id,
                            const char *stream, size_t stream_len,
                            const char *ident, size_t ident_len) {
    if (!r || !coax_atomic_load(&r->started) || conn_id == 0 || !stream || !ident) return false;
    coax_shard_t *s = shard_for_conn(r, conn_id);
    if (!s) return false;
    coax_cmd_t *cmd = (coax_cmd_t *)calloc(1, sizeof(*cmd));
    if (!cmd) return false;
    cmd->type = CMD_SUBSCRIBE;
    cmd->conn_id = conn_id;
    cmd->str1 = dup_str(stream, stream_len);
    cmd->len1 = stream_len;
    cmd->str2 = dup_str(ident, ident_len);
    cmd->len2 = ident_len;
    if (!cmd->str1 || !cmd->str2) {
        free(cmd->str1); free(cmd->str2); free(cmd);
        return false;
    }
    if (!shard_push_cmd_if_accepting(s, cmd)) {
        free(cmd->str1); free(cmd->str2); free(cmd);
        return false;
    }
    return true;
}

bool coax_reactor_unsubscribe(coax_reactor_t *r, uint64_t conn_id,
                              const char *stream, size_t stream_len,
                              const char *ident, size_t ident_len) {
    if (!r || !coax_atomic_load(&r->started) || conn_id == 0 || !stream || !ident) return false;
    coax_shard_t *s = shard_for_conn(r, conn_id);
    if (!s) return false;
    coax_cmd_t *cmd = (coax_cmd_t *)calloc(1, sizeof(*cmd));
    if (!cmd) return false;
    cmd->type = CMD_UNSUBSCRIBE;
    cmd->conn_id = conn_id;
    cmd->str1 = dup_str(stream, stream_len);
    cmd->len1 = stream_len;
    cmd->str2 = dup_str(ident, ident_len);
    cmd->len2 = ident_len;
    if (!cmd->str1 || !cmd->str2) {
        free(cmd->str1); free(cmd->str2); free(cmd);
        return false;
    }
    if (!shard_push_cmd_if_accepting(s, cmd)) {
        free(cmd->str1); free(cmd->str2); free(cmd);
        return false;
    }
    return true;
}

bool coax_reactor_unsubscribe_ident(coax_reactor_t *r, uint64_t conn_id,
                                    const char *ident, size_t ident_len) {
    if (!r || !coax_atomic_load(&r->started) || conn_id == 0 || !ident) return false;
    coax_shard_t *s = shard_for_conn(r, conn_id);
    if (!s) return false;
    coax_cmd_t *cmd = (coax_cmd_t *)calloc(1, sizeof(*cmd));
    if (!cmd) return false;
    cmd->type = CMD_UNSUBSCRIBE_IDENT;
    cmd->conn_id = conn_id;
    cmd->str1 = dup_str(ident, ident_len);
    cmd->len1 = ident_len;
    if (!cmd->str1) { free(cmd); return false; }
    if (!shard_push_cmd_if_accepting(s, cmd)) {
        free(cmd->str1);
        free(cmd);
        return false;
    }
    return true;
}

bool coax_reactor_broadcast(coax_reactor_t *r,
                            const char *stream, size_t stream_len,
                            const char *json_payload, size_t payload_len) {
    if (!r || !coax_atomic_load(&r->started) || !stream || !json_payload) return false;
    if (stream_len > COAX_MAX_STREAM_LEN || payload_len > 0x7FFFFFFFU) return false;
    coax_buf_t *sbuf = coax_buf_from_bytes(stream, (uint32_t)stream_len);
    coax_buf_t *pbuf = coax_buf_from_bytes(json_payload, (uint32_t)payload_len);
    if (!sbuf || !pbuf) {
        coax_buf_unref(sbuf);
        coax_buf_unref(pbuf);
        return false;
    }
    size_t bbytes = (size_t)stream_len + payload_len;
    bool all_ok = true;
    /* Fan out in parallel across all I/O reactor shards! */
    for (uint32_t i = 0; i < r->shard_count; i++) {
        coax_cmd_t *cmd = (coax_cmd_t *)calloc(1, sizeof(*cmd));
        if (!cmd) {
            all_ok = false;
            continue;
        }
        cmd->type = CMD_BROADCAST;
        cmd->buf = coax_buf_ref(sbuf);
        cmd->buf2 = coax_buf_ref(pbuf);
        if (!shard_push_cmd_bounded(&r->shards[i], cmd, bbytes, true)) {
            coax_buf_unref(cmd->buf);
            coax_buf_unref(cmd->buf2);
            free(cmd);
            all_ok = false;
        }
    }
    coax_buf_unref(sbuf);
    coax_buf_unref(pbuf);
    return all_ok;
}

void coax_reactor_drain(coax_reactor_t *r, uint32_t duration_ms) {
    if (!r || !coax_atomic_load(&r->started)) return;
    coax_mutex_lock(&r->stampede_mu);
    coax_stampede_start_drain(&r->stampede, duration_ms, coax_monotonic_ms());
    coax_mutex_unlock(&r->stampede_mu);
    for (uint32_t i = 0; i < r->shard_count; i++) {
        coax_wakeup_signal(&r->shards[i].wakeup);
    }
}

bool coax_reactor_pop_event(coax_reactor_t *r, coax_event_t *out, uint32_t timeout_ms) {
    if (!r || !out) return false;
    coax_mutex_lock(&r->evt_mu);
    if (!r->evt_head && !r->evt_shutdown && timeout_ms > 0) {
        coax_cond_timedwait_ms(&r->evt_cv, &r->evt_mu, timeout_ms);
    }
    if (!r->evt_head) {
        coax_mutex_unlock(&r->evt_mu);
        return false;
    }
    coax_event_t *e = r->evt_head;
    r->evt_head = e->next;
    if (!r->evt_head) r->evt_tail = NULL;
    if (r->evt_count > 0) r->evt_count--;
    if (e->type == COAX_EVT_MESSAGE) {
        if (r->evt_bytes >= (size_t)e->len) r->evt_bytes -= (size_t)e->len;
        else r->evt_bytes = 0;
        evt_conn_stats_sub(r, e->conn_id, (size_t)e->len);
    }
    coax_mutex_unlock(&r->evt_mu);

    *out = *e;
    out->next = NULL;
    free(e);
    return true;
}

void coax_reactor_wake_events(coax_reactor_t *r) {
    if (!r) return;
    coax_mutex_lock(&r->evt_mu);
    coax_cond_broadcast(&r->evt_cv);
    coax_mutex_unlock(&r->evt_mu);
}

void coax_event_free_data(coax_event_t *evt) {
    if (evt && evt->data) {
        free(evt->data);
        evt->data = NULL;
    }
}

void coax_reactor_get_stats(coax_reactor_t *r, coax_stats_t *out) {
    if (!r || !out) return;
    memset(out, 0, sizeof(*out));

    for (uint32_t i = 0; i < r->shard_count; i++) {
        coax_shard_t *s = &r->shards[i];
        coax_mutex_lock(&s->stats_mu);
        out->active_connections += s->stats.active_connections;
        out->active_streams += s->stats.active_streams;
        out->interned_identifiers += s->stats.interned_identifiers;
        out->total_subscriptions += s->stats.total_subscriptions;
        out->total_broadcasts += s->stats.total_broadcasts;
        out->total_fanout_deliveries += s->stats.total_fanout_deliveries;
        out->slow_consumer_drops += s->stats.slow_consumer_drops;
        out->native_pool_bytes += s->stats.native_pool_bytes;
        coax_mutex_unlock(&s->stats_mu);
    }

    coax_mutex_lock(&r->evt_mu);
    out->dropped_events = r->dropped_events;
    coax_mutex_unlock(&r->evt_mu);

    coax_mutex_lock(&r->stampede_mu);
    out->shed_count = r->stampede.shed_count;
    out->rate_limited_count = r->stampede.rate_limited_count;
    out->pending_handshakes = r->stampede.pending_handshakes;
    coax_mutex_unlock(&r->stampede_mu);
}
