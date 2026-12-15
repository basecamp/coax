#include "reactor.h"

#include <stdio.h>
#include <stdlib.h>
#include <string.h>

#define COAX_WAKEUP_UDATA 0ULL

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
} coax_cmd_t;

struct coax_reactor {
    coax_reactor_config_t cfg;
    coax_poller_t *poller;
    coax_wakeup_t wakeup;
    coax_thread_t thread;
    bool running;
    bool started;

    /* Owned exclusively by reactor thread */
    coax_conn_pool_t pool;
    coax_pubsub_t pubsub;
    uint64_t last_heartbeat_ms;
    uint64_t last_drain_tick_ms;

    /* Stampede guard (protected by stampede_mu) */
    coax_mutex_t stampede_mu;
    coax_stampede_guard_t stampede;

    /* Command queue (Ruby -> Reactor) */
    coax_mutex_t cmd_mu;
    coax_cmd_t *cmd_head;
    coax_cmd_t *cmd_tail;

    /* Event queue (Reactor -> Ruby) */
    coax_mutex_t evt_mu;
    coax_cond_t evt_cv;
    coax_event_t *evt_head;
    coax_event_t *evt_tail;
    uint32_t evt_count;
    uint64_t dropped_events;
    bool evt_shutdown;

    /* Stats snapshot (protected by stats_mu) */
    coax_mutex_t stats_mu;
    coax_stats_t stats;
};

#define COAX_DEFAULT_MAX_PENDING_EVENTS 65536U

static void reactor_push_event(coax_reactor_t *r, coax_event_type_t type,
                               uint64_t conn_id, uint16_t close_code,
                               const void *data, uint32_t len) {
    coax_mutex_lock(&r->evt_mu);
    if (type == COAX_EVT_MESSAGE && r->evt_count >= r->cfg.max_pending_events) {
        r->dropped_events++;
        coax_mutex_unlock(&r->evt_mu);
        return;
    }
    coax_mutex_unlock(&r->evt_mu);

    coax_event_t *e = (coax_event_t *)calloc(1, sizeof(*e));
    if (!e) return;
    e->type = type;
    e->conn_id = conn_id;
    e->close_code = close_code;
    e->len = len;
    if (data && len > 0) {
        e->data = (uint8_t *)malloc(len + 1);
        if (!e->data) { free(e); return; }
        memcpy(e->data, data, len);
        e->data[len] = '\0';
    }

    coax_mutex_lock(&r->evt_mu);
    if (r->evt_tail) {
        r->evt_tail->next = e;
    } else {
        r->evt_head = e;
    }
    r->evt_tail = e;
    r->evt_count++;
    coax_cond_signal(&r->evt_cv);
    coax_mutex_unlock(&r->evt_mu);
}

static void on_stream_empty_cb(const char *stream, size_t stream_len, void *ctx) {
    coax_reactor_t *r = (coax_reactor_t *)ctx;
    reactor_push_event(r, COAX_EVT_STREAM_DEACTIVATED, 0, 0, stream, (uint32_t)stream_len);
}

static void reactor_update_poll_mask(coax_reactor_t *r, coax_conn_t *c) {
    uint8_t want_w = (c->wq_head != NULL) ? 1 : 0;
    if (want_w == c->want_write) return;
    c->want_write = want_w;
    uint8_t mask = COAX_EV_READ | (want_w ? COAX_EV_WRITE : 0);
    coax_poller_mod(r->poller, c->fd, coax_conn_id(c), mask);
}

static void reactor_teardown_conn(coax_reactor_t *r, coax_conn_t *c, uint16_t code) {
    if (!c || c->state == COAX_CONN_STATE_FREE) return;
    uint64_t cid = coax_conn_id(c);

    coax_poller_del(r->poller, c->fd);
    coax_pubsub_unsubscribe_conn(&r->pubsub, c, on_stream_empty_cb, r);
    coax_conn_free(&r->pool, c);

    reactor_push_event(r, COAX_EVT_CLOSE, cid, code, NULL, 0);
}

static void reactor_queue_and_flush(coax_reactor_t *r, coax_conn_t *c, coax_buf_t *buf) {
    if (!c || c->state == COAX_CONN_STATE_FREE) return;
    if (!coax_conn_enqueue(&r->pool, c, buf)) {
        /* Slow-consumer cap exceeded -> evict to prevent OOM */
        reactor_teardown_conn(r, c, 1008);
        return;
    }
    int res = coax_conn_flush(c);
    if (res < 0) {
        reactor_teardown_conn(r, c, 1006);
        return;
    }
    if (res == 0 && c->state == COAX_CONN_STATE_CLOSING) {
        reactor_teardown_conn(r, c, 1000);
        return;
    }
    reactor_update_poll_mask(r, c);
}

/* ---- WebSocket callbacks (invoked on reactor thread) ---- */

typedef struct {
    coax_reactor_t *r;
    coax_conn_t *c;
    bool closed;
} ws_cb_ctx_t;

static void ws_on_message(void *ctx, uint8_t opcode, const uint8_t *data, size_t len) {
    (void)opcode;
    ws_cb_ctx_t *w = (ws_cb_ctx_t *)ctx;
    if (w->closed) return;
    reactor_push_event(w->r, COAX_EVT_MESSAGE, coax_conn_id(w->c), 0, data, (uint32_t)len);
}

static void ws_on_ping(void *ctx, const uint8_t *data, size_t len) {
    ws_cb_ctx_t *w = (ws_cb_ctx_t *)ctx;
    if (w->closed) return;
    coax_buf_t *pong = coax_ws_frame_pong_buf(data, (uint32_t)len);
    if (pong) {
        reactor_queue_and_flush(w->r, w->c, pong);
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
            coax_conn_enqueue(&w->r->pool, w->c, cf);
            coax_buf_unref(cf);
            coax_conn_flush(w->c);
        }
    }
    reactor_teardown_conn(w->r, w->c, code);
    w->closed = true;
}

static const coax_ws_callbacks_t g_ws_cbs = {
    .on_message = ws_on_message,
    .on_ping = ws_on_ping,
    .on_pong = ws_on_pong,
    .on_close = ws_on_close
};

/* ---- Broadcast delivery callback ---- */

static void deliver_frame_cb(uint64_t conn_id, coax_buf_t *frame, void *ctx) {
    coax_reactor_t *r = (coax_reactor_t *)ctx;
    coax_conn_t *c = coax_conn_get(&r->pool, conn_id);
    if (!c || c->state != COAX_CONN_STATE_OPEN) return;
    reactor_queue_and_flush(r, c, frame);
}

/* ---- Heartbeat & Staggered Drain ---- */

typedef struct {
    coax_reactor_t *r;
    coax_buf_t *frame;
} hb_ctx_t;

static void heartbeat_each_cb(coax_conn_t *c, void *ctx) {
    hb_ctx_t *hb = (hb_ctx_t *)ctx;
    reactor_queue_and_flush(hb->r, c, hb->frame);
}

typedef struct {
    coax_reactor_t *r;
    coax_buf_t *disconnect_frame;
    coax_buf_t *close_frame;
    uint32_t budget;
} drain_ctx_t;

static void drain_each_cb(coax_conn_t *c, void *ctx) {
    drain_ctx_t *dc = (drain_ctx_t *)ctx;
    if (dc->budget == 0) return;
    dc->budget--;
    c->state = COAX_CONN_STATE_CLOSING;
    c->close_sent = 1;
    if (dc->disconnect_frame) coax_conn_enqueue(&dc->r->pool, c, dc->disconnect_frame);
    if (dc->close_frame) coax_conn_enqueue(&dc->r->pool, c, dc->close_frame);
    int res = coax_conn_flush(c);
    if (res <= 0) {
        reactor_teardown_conn(dc->r, c, 1001);
    } else {
        reactor_update_poll_mask(dc->r, c);
    }
}

static void reactor_tick_timers(coax_reactor_t *r, uint64_t now_ms) {
    /* Native ActionCable 3s ping heartbeat — 1 frame shared across all connections */
    if (r->cfg.heartbeat_interval_ms > 0 &&
        r->pool.active_count > 0 &&
        now_ms - r->last_heartbeat_ms >= r->cfg.heartbeat_interval_ms) {
        r->last_heartbeat_ms = now_ms;
        coax_buf_t *ping = coax_ws_frame_ac_ping_buf(coax_unix_time_sec());
        if (ping) {
            hb_ctx_t hb = { .r = r, .frame = ping };
            coax_conn_pool_each(&r->pool, heartbeat_each_cb, &hb);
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

    if (draining && r->pool.active_count > 0 && now_ms - r->last_drain_tick_ms >= 50) {
        r->last_drain_tick_ms = now_ms;
        uint64_t elapsed = now_ms > drain_start ? (now_ms - drain_start) : 0;
        uint32_t budget;
        if (elapsed >= drain_dur) {
            budget = r->pool.active_count;
        } else {
            uint64_t rem_ticks = (drain_dur - elapsed) / 50;
            if (rem_ticks < 1) rem_ticks = 1;
            budget = (uint32_t)((r->pool.active_count + rem_ticks - 1) / rem_ticks);
            if (budget < 1) budget = 1;
        }

        static const char disc_json[] = "{\"type\":\"disconnect\",\"reason\":\"server_restart\",\"reconnect\":true}";
        coax_buf_t *df = coax_ws_frame_buf(COAX_WS_OP_TEXT, disc_json, (uint32_t)(sizeof(disc_json) - 1));
        coax_buf_t *cf = coax_ws_frame_close_buf(1001, "server_restart", 14);
        drain_ctx_t dc = { .r = r, .disconnect_frame = df, .close_frame = cf, .budget = budget };
        coax_conn_pool_each(&r->pool, drain_each_cb, &dc);
        coax_buf_unref(df);
        coax_buf_unref(cf);
    }
}

static void reactor_update_stats(coax_reactor_t *r) {
    coax_mutex_lock(&r->stampede_mu);
    uint64_t shed = r->stampede.shed_count;
    uint64_t rl = r->stampede.rate_limited_count;
    uint32_t pend = r->stampede.pending_handshakes;
    coax_mutex_unlock(&r->stampede_mu);

    coax_mutex_lock(&r->stats_mu);
    r->stats.active_connections = r->pool.active_count;
    r->stats.active_streams = r->pubsub.stream_count;
    r->stats.interned_identifiers = r->pubsub.ident_count;
    r->stats.total_subscriptions = r->pubsub.total_subscriptions;
    r->stats.total_broadcasts = r->pubsub.total_broadcasts;
    r->stats.total_fanout_deliveries = r->pubsub.total_fanout_deliveries;
    r->stats.slow_consumer_drops = r->pool.slow_consumer_drops;
    r->stats.shed_count = shed;
    r->stats.rate_limited_count = rl;
    r->stats.pending_handshakes = pend;
    r->stats.native_pool_bytes = coax_conn_pool_mem_bytes(&r->pool);
    coax_mutex_unlock(&r->stats_mu);
}

static void reactor_process_commands(coax_reactor_t *r) {
    coax_mutex_lock(&r->cmd_mu);
    coax_cmd_t *head = r->cmd_head;
    r->cmd_head = NULL;
    r->cmd_tail = NULL;
    coax_mutex_unlock(&r->cmd_mu);

    while (head) {
        coax_cmd_t *cmd = head;
        head = cmd->next;

        switch (cmd->type) {
        case CMD_ADD_CONN: {
            uint64_t cid = 0;
            coax_sock_set_nonblock(cmd->fd);
            coax_sock_set_nodelay(cmd->fd);
            coax_conn_t *c = coax_conn_alloc(&r->pool, cmd->fd);
            if (c) {
                cid = coax_conn_id(c);
                uint8_t mask = COAX_EV_READ;
                if (cmd->buf) {
                    coax_conn_enqueue(&r->pool, c, cmd->buf);
                    int res = coax_conn_flush(c);
                    if (res < 0) {
                        coax_conn_free(&r->pool, c);
                        cid = 0;
                    } else if (res == 1) {
                        mask |= COAX_EV_WRITE;
                        c->want_write = 1;
                    }
                }
                if (cid != 0) {
                    if (coax_poller_add(r->poller, c->fd, cid, mask) != 0) {
                        coax_conn_free(&r->pool, c);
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
            coax_conn_t *c = coax_conn_get(&r->pool, cmd->conn_id);
            if (c && c->state == COAX_CONN_STATE_OPEN && cmd->buf) {
                reactor_queue_and_flush(r, c, cmd->buf);
            }
            coax_buf_unref(cmd->buf);
            break;
        }
        case CMD_CLOSE_CONN: {
            coax_conn_t *c = coax_conn_get(&r->pool, cmd->conn_id);
            if (c && c->state == COAX_CONN_STATE_OPEN) {
                c->state = COAX_CONN_STATE_CLOSING;
                if (!c->close_sent) {
                    c->close_sent = 1;
                    coax_buf_t *cf = coax_ws_frame_close_buf(
                        cmd->close_code ? cmd->close_code : 1000,
                        cmd->str1, (uint32_t)cmd->len1);
                    if (cf) {
                        coax_conn_enqueue(&r->pool, c, cf);
                        coax_buf_unref(cf);
                    }
                }
                int res = coax_conn_flush(c);
                if (res <= 0) {
                    reactor_teardown_conn(r, c, cmd->close_code ? cmd->close_code : 1000);
                } else {
                    reactor_update_poll_mask(r, c);
                }
            }
            free(cmd->str1);
            break;
        }
        case CMD_SUBSCRIBE: {
            coax_conn_t *c = coax_conn_get(&r->pool, cmd->conn_id);
            if (c && c->state == COAX_CONN_STATE_OPEN) {
                bool activated = false;
                coax_pubsub_subscribe(&r->pubsub, c, cmd->str1, cmd->len1,
                                      cmd->str2, cmd->len2, &activated);
                if (activated) {
                    reactor_push_event(r, COAX_EVT_STREAM_ACTIVATED, 0, 0,
                                       cmd->str1, (uint32_t)cmd->len1);
                }
            }
            free(cmd->str1);
            free(cmd->str2);
            break;
        }
        case CMD_UNSUBSCRIBE: {
            coax_conn_t *c = coax_conn_get(&r->pool, cmd->conn_id);
            if (c && c->state != COAX_CONN_STATE_FREE) {
                bool deactivated = false;
                coax_pubsub_unsubscribe(&r->pubsub, c, cmd->str1, cmd->len1,
                                        cmd->str2, cmd->len2, &deactivated);
                if (deactivated) {
                    reactor_push_event(r, COAX_EVT_STREAM_DEACTIVATED, 0, 0,
                                       cmd->str1, (uint32_t)cmd->len1);
                }
            }
            free(cmd->str1);
            free(cmd->str2);
            break;
        }
        case CMD_UNSUBSCRIBE_IDENT: {
            coax_conn_t *c = coax_conn_get(&r->pool, cmd->conn_id);
            if (c && c->state != COAX_CONN_STATE_FREE) {
                coax_pubsub_unsubscribe_ident(&r->pubsub, c, cmd->str1, cmd->len1,
                                              on_stream_empty_cb, r);
            }
            free(cmd->str1);
            break;
        }
        case CMD_BROADCAST: {
            coax_pubsub_broadcast(&r->pubsub, cmd->str1, cmd->len1,
                                  cmd->str2, cmd->len2, deliver_frame_cb, r);
            free(cmd->str1);
            free(cmd->str2);
            break;
        }
        case CMD_DRAIN: {
            coax_mutex_lock(&r->stampede_mu);
            coax_stampede_start_drain(&r->stampede, cmd->duration_ms, coax_monotonic_ms());
            coax_mutex_unlock(&r->stampede_mu);
            break;
        }
        case CMD_STOP: {
            r->running = false;
            break;
        }
        }
        free(cmd);
    }
}

static void *reactor_thread_main(void *arg) {
    coax_reactor_t *r = (coax_reactor_t *)arg;
    /* Single shared 64 KiB read scratch buffer for this reactor thread (0 idle read RAM/conn!) */
    uint8_t *scratch = (uint8_t *)malloc(65536);
    coax_poll_event_t evs[128];

    r->last_heartbeat_ms = coax_monotonic_ms();
    r->last_drain_tick_ms = r->last_heartbeat_ms;

    while (r->running) {
        int n = coax_poller_wait(r->poller, evs, 128, 50);
        if (n > 0) {
            for (int i = 0; i < n; i++) {
                if (evs[i].udata == COAX_WAKEUP_UDATA) {
                    coax_wakeup_drain(&r->wakeup);
                    reactor_process_commands(r);
                    continue;
                }

                coax_conn_t *c = coax_conn_get(&r->pool, evs[i].udata);
                if (!c || c->state == COAX_CONN_STATE_FREE) continue;

                if (evs[i].events & COAX_EV_ERR) {
                    reactor_teardown_conn(r, c, 1006);
                    continue;
                }

                if (evs[i].events & COAX_EV_WRITE) {
                    int res = coax_conn_flush(c);
                    if (res < 0) {
                        reactor_teardown_conn(r, c, 1006);
                        continue;
                    }
                    if (res == 0 && c->state == COAX_CONN_STATE_CLOSING) {
                        reactor_teardown_conn(r, c, 1000);
                        continue;
                    }
                    reactor_update_poll_mask(r, c);
                }

                if ((evs[i].events & COAX_EV_READ) && c->state == COAX_CONN_STATE_OPEN) {
                    for (;;) {
                        coax_ssize_t nr = coax_sock_read(c->fd, scratch, 65536);
                        if (nr > 0) {
                            ws_cb_ctx_t wctx = { .r = r, .c = c, .closed = false };
                            coax_ws_err_t err = coax_ws_parser_feed(&c->parser, scratch, (size_t)nr,
                                                                    &g_ws_cbs, &wctx);
                            if (wctx.closed) break;
                            if (err != COAX_WS_OK) {
                                coax_buf_t *cf = coax_ws_frame_close_buf((uint16_t)err, NULL, 0);
                                if (cf) {
                                    coax_conn_enqueue(&r->pool, c, cf);
                                    coax_buf_unref(cf);
                                    coax_conn_flush(c);
                                }
                                reactor_teardown_conn(r, c, (uint16_t)err);
                                break;
                            }
                        } else if (nr == 0) {
                            reactor_teardown_conn(r, c, 1006);
                            break;
                        } else {
                            if (!coax_sock_would_block()) {
                                reactor_teardown_conn(r, c, 1006);
                            }
                            break;
                        }
                    }
                }
            }
        }

        reactor_process_commands(r);
        reactor_tick_timers(r, coax_monotonic_ms());
        reactor_update_stats(r);
    }

    free(scratch);
    return NULL;
}

/* ---- Public API ---- */

static void reactor_push_cmd(coax_reactor_t *r, coax_cmd_t *cmd) {
    coax_mutex_lock(&r->cmd_mu);
    cmd->next = NULL;
    if (r->cmd_tail) {
        r->cmd_tail->next = cmd;
    } else {
        r->cmd_head = cmd;
    }
    r->cmd_tail = cmd;
    coax_mutex_unlock(&r->cmd_mu);
    coax_wakeup_signal(&r->wakeup);
}

coax_reactor_t *coax_reactor_create(const coax_reactor_config_t *cfg) {
    coax_platform_init();
    coax_reactor_t *r = (coax_reactor_t *)calloc(1, sizeof(*r));
    if (!r) return NULL;

    if (cfg) {
        r->cfg = *cfg;
    }
    if (r->cfg.max_write_queue_bytes == 0) r->cfg.max_write_queue_bytes = COAX_DEFAULT_MAX_WRITE_QUEUE;
    if (r->cfg.max_frame_size == 0) r->cfg.max_frame_size = COAX_WS_DEFAULT_MAX_FRAME;
    if (r->cfg.heartbeat_interval_ms == 0) r->cfg.heartbeat_interval_ms = 3000;
    if (r->cfg.max_pending_events == 0) r->cfg.max_pending_events = COAX_DEFAULT_MAX_PENDING_EVENTS;

    r->poller = coax_poller_create();
    if (!r->poller || coax_wakeup_init(&r->wakeup) != 0) {
        if (r->poller) coax_poller_destroy(r->poller);
        free(r);
        return NULL;
    }

    coax_conn_pool_init(&r->pool, r->cfg.max_write_queue_bytes, r->cfg.max_frame_size);
    coax_pubsub_init(&r->pubsub);
    r->pubsub.max_subs_per_conn = r->cfg.max_subscriptions_per_connection;
    coax_stampede_init(&r->stampede, r->cfg.max_connects_per_sec,
                       r->cfg.max_subscribes_per_sec, r->cfg.max_pending_handshakes);

    coax_mutex_init(&r->stampede_mu);
    coax_mutex_init(&r->cmd_mu);
    coax_mutex_init(&r->evt_mu);
    coax_cond_init(&r->evt_cv);
    coax_mutex_init(&r->stats_mu);

    coax_poller_add(r->poller, r->wakeup.read_fd, COAX_WAKEUP_UDATA, COAX_EV_READ);
    return r;
}

int coax_reactor_start(coax_reactor_t *r) {
    if (!r || r->started) return -1;
    r->running = true;
    r->started = true;
    if (coax_thread_create(&r->thread, reactor_thread_main, r) != 0) {
        r->running = false;
        r->started = false;
        return -1;
    }
    return 0;
}

void coax_reactor_stop(coax_reactor_t *r) {
    if (!r || !r->started) return;
    coax_cmd_t *cmd = (coax_cmd_t *)calloc(1, sizeof(*cmd));
    if (cmd) {
        cmd->type = CMD_STOP;
        reactor_push_cmd(r, cmd);
    }
    coax_thread_join(r->thread);
    r->started = false;
    r->running = false;

    coax_mutex_lock(&r->evt_mu);
    r->evt_shutdown = true;
    coax_cond_broadcast(&r->evt_cv);
    coax_mutex_unlock(&r->evt_mu);
}

void coax_reactor_destroy(coax_reactor_t *r) {
    if (!r) return;
    if (r->started) coax_reactor_stop(r);

    /* Drain any leftover commands */
    coax_cmd_t *c = r->cmd_head;
    while (c) {
        coax_cmd_t *next = c->next;
        coax_buf_unref(c->buf);
        free(c->str1);
        free(c->str2);
        free(c);
        c = next;
    }

    /* Drain any leftover events */
    coax_event_t *e = r->evt_head;
    while (e) {
        coax_event_t *next = e->next;
        free(e->data);
        free(e);
        e = next;
    }

    coax_pubsub_destroy(&r->pubsub);
    coax_conn_pool_destroy(&r->pool);
    coax_wakeup_destroy(&r->wakeup);
    coax_poller_destroy(r->poller);

    coax_mutex_destroy(&r->stampede_mu);
    coax_mutex_destroy(&r->cmd_mu);
    coax_mutex_destroy(&r->evt_mu);
    coax_cond_destroy(&r->evt_cv);
    coax_mutex_destroy(&r->stats_mu);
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
    if (!r || !r->started) return 0;
    coax_cmd_t *cmd = (coax_cmd_t *)calloc(1, sizeof(*cmd));
    if (!cmd) return 0;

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

    reactor_push_cmd(r, cmd);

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
    if (!r || !r->started || conn_id == 0) return false;
    coax_buf_t *frame = coax_ws_frame_buf(COAX_WS_OP_TEXT, data, len);
    if (!frame) return false;
    coax_cmd_t *cmd = (coax_cmd_t *)calloc(1, sizeof(*cmd));
    if (!cmd) { coax_buf_unref(frame); return false; }
    cmd->type = CMD_SEND_BUF;
    cmd->conn_id = conn_id;
    cmd->buf = frame;
    reactor_push_cmd(r, cmd);
    return true;
}

bool coax_reactor_close_conn(coax_reactor_t *r, uint64_t conn_id, uint16_t code,
                             const char *reason, uint32_t reason_len) {
    if (!r || !r->started || conn_id == 0) return false;
    coax_cmd_t *cmd = (coax_cmd_t *)calloc(1, sizeof(*cmd));
    if (!cmd) return false;
    cmd->type = CMD_CLOSE_CONN;
    cmd->conn_id = conn_id;
    cmd->close_code = code;
    if (reason && reason_len > 0) {
        cmd->str1 = (char *)malloc(reason_len + 1);
        if (cmd->str1) {
            memcpy(cmd->str1, reason, reason_len);
            cmd->str1[reason_len] = '\0';
            cmd->len1 = reason_len;
        }
    }
    reactor_push_cmd(r, cmd);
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
    if (!r || !r->started || conn_id == 0 || !stream || !ident) return false;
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
    reactor_push_cmd(r, cmd);
    return true;
}

bool coax_reactor_unsubscribe(coax_reactor_t *r, uint64_t conn_id,
                              const char *stream, size_t stream_len,
                              const char *ident, size_t ident_len) {
    if (!r || !r->started || conn_id == 0 || !stream || !ident) return false;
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
    reactor_push_cmd(r, cmd);
    return true;
}

bool coax_reactor_unsubscribe_ident(coax_reactor_t *r, uint64_t conn_id,
                                    const char *ident, size_t ident_len) {
    if (!r || !r->started || conn_id == 0 || !ident) return false;
    coax_cmd_t *cmd = (coax_cmd_t *)calloc(1, sizeof(*cmd));
    if (!cmd) return false;
    cmd->type = CMD_UNSUBSCRIBE_IDENT;
    cmd->conn_id = conn_id;
    cmd->str1 = dup_str(ident, ident_len);
    cmd->len1 = ident_len;
    if (!cmd->str1) { free(cmd); return false; }
    reactor_push_cmd(r, cmd);
    return true;
}

bool coax_reactor_broadcast(coax_reactor_t *r,
                            const char *stream, size_t stream_len,
                            const char *json_payload, size_t payload_len) {
    if (!r || !r->started || !stream || !json_payload) return false;
    coax_cmd_t *cmd = (coax_cmd_t *)calloc(1, sizeof(*cmd));
    if (!cmd) return false;
    cmd->type = CMD_BROADCAST;
    cmd->str1 = dup_str(stream, stream_len);
    cmd->len1 = stream_len;
    cmd->str2 = dup_str(json_payload, payload_len);
    cmd->len2 = payload_len;
    if (!cmd->str1 || !cmd->str2) {
        free(cmd->str1); free(cmd->str2); free(cmd);
        return false;
    }
    reactor_push_cmd(r, cmd);
    return true;
}

void coax_reactor_drain(coax_reactor_t *r, uint32_t duration_ms) {
    if (!r || !r->started) return;
    coax_cmd_t *cmd = (coax_cmd_t *)calloc(1, sizeof(*cmd));
    if (!cmd) return;
    cmd->type = CMD_DRAIN;
    cmd->duration_ms = duration_ms;
    reactor_push_cmd(r, cmd);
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
    coax_mutex_lock(&r->stats_mu);
    *out = r->stats;
    coax_mutex_unlock(&r->stats_mu);

    coax_mutex_lock(&r->evt_mu);
    out->dropped_events = r->dropped_events;
    coax_mutex_unlock(&r->evt_mu);

    coax_mutex_lock(&r->stampede_mu);
    out->shed_count = r->stampede.shed_count;
    out->rate_limited_count = r->stampede.rate_limited_count;
    out->pending_handshakes = r->stampede.pending_handshakes;
    coax_mutex_unlock(&r->stampede_mu);
}
