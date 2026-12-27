#ifndef COAX_REACTOR_H
#define COAX_REACTOR_H

#include "platform.h"
#include "buf.h"
#include "conn.h"
#include "pubsub.h"
#include "stampede.h"

#define COAX_EV_READ  0x01
#define COAX_EV_WRITE 0x02
#define COAX_EV_ERR   0x04

typedef struct {
    coax_sock_t fd;
    uint64_t udata;
    uint8_t events;
} coax_poll_event_t;

typedef struct coax_poller coax_poller_t;

coax_poller_t *coax_poller_create(void);
void coax_poller_destroy(coax_poller_t *p);
int coax_poller_add(coax_poller_t *p, coax_sock_t fd, uint64_t udata, uint8_t events);
int coax_poller_mod(coax_poller_t *p, coax_sock_t fd, uint64_t udata, uint8_t events);
int coax_poller_del(coax_poller_t *p, coax_sock_t fd);
int coax_poller_wait(coax_poller_t *p, coax_poll_event_t *out, int max_events, int timeout_ms);

/* Events pushed from C reactor -> Ruby dispatcher */
typedef enum {
    COAX_EVT_NONE = 0,
    COAX_EVT_MESSAGE,
    COAX_EVT_CLOSE,
    COAX_EVT_STREAM_ACTIVATED,
    COAX_EVT_STREAM_DEACTIVATED
} coax_event_type_t;

typedef struct coax_event {
    struct coax_event *next;
    coax_event_type_t type;
    uint64_t conn_id;
    uint16_t close_code;
    uint8_t *data;
    uint32_t len;
} coax_event_t;

typedef struct {
    uint32_t io_threads;
    uint32_t max_write_queue_bytes;
    uint32_t max_frame_size;
    uint32_t heartbeat_interval_ms;
    double max_connects_per_sec;
    double max_subscribes_per_sec;
    uint32_t max_pending_handshakes;
    uint32_t max_subscriptions_per_connection;
    uint32_t max_pending_events;
    size_t max_pending_event_bytes;
    uint32_t close_timeout_ms;
} coax_reactor_config_t;

typedef struct {
    uint32_t active_connections;
    uint32_t active_streams;
    uint32_t interned_identifiers;
    uint64_t total_subscriptions;
    uint64_t total_broadcasts;
    uint64_t total_fanout_deliveries;
    uint64_t slow_consumer_drops;
    uint64_t dropped_events;
    uint64_t shed_count;
    uint64_t rate_limited_count;
    uint32_t pending_handshakes;
    size_t native_pool_bytes;
} coax_stats_t;

typedef struct coax_reactor coax_reactor_t;

coax_reactor_t *coax_reactor_create(const coax_reactor_config_t *cfg);
void coax_reactor_destroy(coax_reactor_t *r);
int coax_reactor_start(coax_reactor_t *r);
void coax_reactor_stop(coax_reactor_t *r);

/* Connection admission & lifecycle (thread-safe, called from Ruby threads) */
bool coax_reactor_try_admit(coax_reactor_t *r);
void coax_reactor_handshake_done(coax_reactor_t *r);
bool coax_reactor_take_connect_token(coax_reactor_t *r);
bool coax_reactor_take_subscribe_token(coax_reactor_t *r);

/* Register an already-upgraded (or raw fd with initial response buf) socket.
 * Returns conn_id (> 0) synchronously so Ruby knows the ID immediately. */
uint64_t coax_reactor_add_conn(coax_reactor_t *r, coax_sock_t fd, coax_buf_t *initial_buf);

/* Send a raw pre-built frame buffer or text payload to one connection */
bool coax_reactor_send_text(coax_reactor_t *r, uint64_t conn_id, const char *data, uint32_t len);
bool coax_reactor_close_conn(coax_reactor_t *r, uint64_t conn_id, uint16_t code,
                             const char *reason, uint32_t reason_len);

/* Pub/Sub commands */
bool coax_reactor_subscribe(coax_reactor_t *r, uint64_t conn_id,
                            const char *stream, size_t stream_len,
                            const char *ident, size_t ident_len);
bool coax_reactor_unsubscribe(coax_reactor_t *r, uint64_t conn_id,
                              const char *stream, size_t stream_len,
                              const char *ident, size_t ident_len);
bool coax_reactor_unsubscribe_ident(coax_reactor_t *r, uint64_t conn_id,
                                    const char *ident, size_t ident_len);
bool coax_reactor_broadcast(coax_reactor_t *r,
                            const char *stream, size_t stream_len,
                            const char *json_payload, size_t payload_len);

/* Graceful staggered drain */
void coax_reactor_drain(coax_reactor_t *r, uint32_t duration_ms);

/* Event consumer (blocking with timeout, safe to call without GVL) */
bool coax_reactor_pop_event(coax_reactor_t *r, coax_event_t *out, uint32_t timeout_ms);
void coax_reactor_wake_events(coax_reactor_t *r);
void coax_event_free_data(coax_event_t *evt);

/* Snapshot stats */
void coax_reactor_get_stats(coax_reactor_t *r, coax_stats_t *out);

#endif /* COAX_REACTOR_H */
