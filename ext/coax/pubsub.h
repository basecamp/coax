#ifndef COAX_PUBSUB_H
#define COAX_PUBSUB_H

#include "platform.h"
#include "buf.h"
#include "conn.h"

#define COAX_MAX_STREAM_LEN 4096U
#define COAX_MAX_IDENT_LEN  4096U
#define COAX_MAX_IDENTS_PER_STREAM_PER_CONN 16U

typedef void (*coax_stream_empty_fn)(const char *stream, size_t stream_len, void *ctx);
typedef void (*coax_deliver_fn)(uint64_t conn_id, coax_buf_t *frame, void *ctx);

typedef struct coax_ident_entry {
    uint32_t id;
    uint32_t refcnt;
    uint64_t hash;
    char *raw;
    uint32_t raw_len;
    char *escaped;
    uint32_t escaped_len;
    struct coax_ident_entry *hash_next;
} coax_ident_entry_t;

typedef struct coax_ident_group {
    uint32_t ident_id;
    coax_conn_t **conns;
    uint32_t count;
    uint32_t cap;
    struct coax_ident_group *next;
} coax_ident_group_t;

typedef struct coax_stream_entry {
    uint32_t id;
    uint64_t hash;
    char *name;
    uint32_t name_len;
    uint32_t total_subs;
    coax_ident_group_t *groups;
    struct coax_stream_entry *hash_next;
} coax_stream_entry_t;

typedef struct coax_pubsub {
    /* Random SipHash-2-4 seed per pubsub instance (prevents hash-flooding DoS) */
    uint64_t hash_k0;
    uint64_t hash_k1;

    /* Identifier intern table */
    coax_ident_entry_t **ident_buckets;
    uint32_t ident_bucket_count;
    coax_ident_entry_t **ident_by_id;
    uint32_t ident_id_cap;
    uint32_t ident_next_id;
    uint32_t *ident_free_ids;
    uint32_t ident_free_count;
    uint32_t ident_free_cap;
    uint32_t ident_count;

    /* Stream table */
    coax_stream_entry_t **stream_buckets;
    uint32_t stream_bucket_count;
    coax_stream_entry_t **stream_by_id;
    uint32_t stream_id_cap;
    uint32_t stream_next_id;
    uint32_t *stream_free_ids;
    uint32_t stream_free_count;
    uint32_t stream_free_cap;
    uint32_t stream_count;

    /* Stats */
    uint32_t max_subs_per_conn;
    uint64_t total_subscriptions;
    uint64_t total_broadcasts;
    uint64_t total_fanout_deliveries;
} coax_pubsub_t;

int coax_pubsub_init(coax_pubsub_t *ps);
void coax_pubsub_destroy(coax_pubsub_t *ps);

bool coax_pubsub_subscribe(coax_pubsub_t *ps, coax_conn_t *c,
                           const char *stream, size_t stream_len,
                           const char *ident, size_t ident_len,
                           bool *out_stream_activated);

bool coax_pubsub_unsubscribe(coax_pubsub_t *ps, coax_conn_t *c,
                             const char *stream, size_t stream_len,
                             const char *ident, size_t ident_len,
                             bool *out_stream_deactivated);

void coax_pubsub_unsubscribe_ident(coax_pubsub_t *ps, coax_conn_t *c,
                                   const char *ident, size_t ident_len,
                                   coax_stream_empty_fn on_empty, void *ctx);

void coax_pubsub_unsubscribe_conn(coax_pubsub_t *ps, coax_conn_t *c,
                                  coax_stream_empty_fn on_empty, void *ctx);

/* Zero-copy single-frame broadcast fan-out */
uint32_t coax_pubsub_broadcast(coax_pubsub_t *ps,
                               const char *stream, size_t stream_len,
                               const char *json_payload, size_t payload_len,
                               coax_deliver_fn deliver, void *ctx);

/* Helper: build ActionCable framed JSON envelope {"identifier":"...","message":...} */
coax_buf_t *coax_pubsub_build_ac_frame(const char *escaped_ident, uint32_t escaped_len,
                                       const char *json_payload, size_t payload_len);

#endif /* COAX_PUBSUB_H */
