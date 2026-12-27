#include "platform.h"
#include "buf.h"
#include "ws.h"
#include "conn.h"
#include "pubsub.h"
#include "stampede.h"
#include "reactor.h"

#include <assert.h>
#include <stdio.h>
#include <stdlib.h>
#include <string.h>

#ifndef _WIN32
  #include <sys/socket.h>
  #include <unistd.h>
#endif

static void test_ws_accept_key(void) {
    /* RFC 6455 §1.3 official test vector */
    const char *key = "dGhlIHNhbXBsZSBub25jZQ==";
    char out[29];
    coax_ws_accept_key(key, strlen(key), out);
    assert(strcmp(out, "s3pPLMBiTxaQ9kYGzzhZRbK+xOo=") == 0);

    /* Case-insensitive multi-token Connection header (old Firefox/proxies) */
    assert(coax_ws_header_has_token("keep-alive, Upgrade", 19, "upgrade"));
    assert(!coax_ws_header_has_token("keep-alive", 10, "upgrade"));

    const char *proto = NULL;
    size_t plen = 0;
    assert(coax_ws_select_protocol("actioncable-v1-json, actioncable-unsupported", 44, &proto, &plen));
    assert(plen == 19 && memcmp(proto, "actioncable-v1-json", 19) == 0);
    printf("  [PASS] test_ws_accept_key\n");
}

typedef struct {
    char last_msg[1024];
    size_t last_len;
    int msg_count;
    int ping_count;
    uint16_t close_code;
    int close_count;
} test_ws_sink_t;

static void sink_on_msg(void *ctx, uint8_t op, const uint8_t *data, size_t len) {
    (void)op;
    test_ws_sink_t *s = (test_ws_sink_t *)ctx;
    assert(len < sizeof(s->last_msg));
    memcpy(s->last_msg, data, len);
    s->last_msg[len] = '\0';
    s->last_len = len;
    s->msg_count++;
}

static void sink_on_ping(void *ctx, const uint8_t *data, size_t len) {
    (void)data; (void)len;
    test_ws_sink_t *s = (test_ws_sink_t *)ctx;
    s->ping_count++;
}

static void sink_on_close(void *ctx, uint16_t code, const uint8_t *reason, size_t len) {
    (void)reason; (void)len;
    test_ws_sink_t *s = (test_ws_sink_t *)ctx;
    s->close_code = code;
    s->close_count++;
}

static size_t make_client_frame(uint8_t *out, uint8_t fin, uint8_t op,
                                const uint8_t *payload, size_t len, const uint8_t mask[4]) {
    size_t pos = 0;
    out[pos++] = (uint8_t)((fin ? 0x80U : 0x00U) | (op & 0x0FU));
    if (len < 126) {
        out[pos++] = (uint8_t)(0x80U | len);
    } else {
        out[pos++] = (uint8_t)(0x80U | 126);
        coax_write_be16(out + pos, (uint16_t)len);
        pos += 2;
    }
    memcpy(out + pos, mask, 4);
    pos += 4;
    for (size_t i = 0; i < len; i++) {
        out[pos++] = payload[i] ^ mask[i & 3U];
    }
    return pos;
}

static void test_ws_fragmented_and_interleaved_ping(void) {
    coax_ws_parser_t p;
    coax_ws_parser_init(&p, 65536);
    test_ws_sink_t sink = {0};
    coax_ws_callbacks_t cb = { .on_message = sink_on_msg, .on_ping = sink_on_ping, .on_close = sink_on_close };

    uint8_t mask[4] = { 0x37, 0xFA, 0x21, 0x3D };
    uint8_t f1[64], f2[64], f3[64];
    /* Fragment 1: "Hel" (also tests split multi-byte UTF-8 next) */
    const uint8_t part1[] = "Hello, \xF0\x9F"; /* First 2 bytes of emoji 🚀 (F0 9F 9A 80) */
    const uint8_t ping_p[] = "hi";
    const uint8_t part2[] = "\x9A\x80 Coax!";

    size_t n1 = make_client_frame(f1, 0, COAX_WS_OP_TEXT, part1, sizeof(part1) - 1, mask);
    size_t n2 = make_client_frame(f2, 1, COAX_WS_OP_PING, ping_p, 2, mask);
    size_t n3 = make_client_frame(f3, 1, COAX_WS_OP_CONT, part2, sizeof(part2) - 1, mask);

    /* Feed byte-by-byte to stress state machine */
    for (size_t i = 0; i < n1; i++) {
        assert(coax_ws_parser_feed(&p, f1 + i, 1, &cb, &sink) == COAX_WS_OK);
    }
    assert(sink.msg_count == 0);
    for (size_t i = 0; i < n2; i++) {
        assert(coax_ws_parser_feed(&p, f2 + i, 1, &cb, &sink) == COAX_WS_OK);
    }
    assert(sink.ping_count == 1);
    assert(sink.msg_count == 0);
    for (size_t i = 0; i < n3; i++) {
        assert(coax_ws_parser_feed(&p, f3 + i, 1, &cb, &sink) == COAX_WS_OK);
    }
    assert(sink.msg_count == 1);
    assert(strcmp(sink.last_msg, "Hello, \xF0\x9F\x9A\x80 Coax!") == 0);
    /* Verify idle read buffer was released (0 bytes idle memory!) */
    assert(p.msg_buf == NULL);

    /* Invalid UTF-8 rejected with 1007 */
    uint8_t bad_utf8[3] = { 0xFF, 0xFE, 0xFD };
    size_t nb = make_client_frame(f1, 1, COAX_WS_OP_TEXT, bad_utf8, 3, mask);
    assert(coax_ws_parser_feed(&p, f1, nb, &cb, &sink) == COAX_WS_ERR_UTF8);

    coax_ws_parser_destroy(&p);
    printf("  [PASS] test_ws_fragmented_and_interleaved_ping\n");
}

typedef struct {
    int count;
    coax_buf_t *last_frame;
} ps_deliver_ctx_t;

static void ps_deliver(uint64_t cid, coax_buf_t *frame, void *ctx) {
    (void)cid;
    ps_deliver_ctx_t *d = (ps_deliver_ctx_t *)ctx;
    d->count++;
    if (!d->last_frame) d->last_frame = coax_buf_ref(frame);
    else assert(d->last_frame == frame); /* Zero-copy: exact same frame pointer! */
}

static void test_pubsub_zero_copy_fanout(void) {
    coax_conn_pool_t pool;
    coax_conn_pool_init(&pool, 65536, 65536);
    coax_pubsub_t ps;
    coax_pubsub_init(&ps);

    const char *stream = "room_42";
    const char *ident = "{\"channel\":\"ChatChannel\",\"room_id\":42}";
    coax_conn_t *conns[100];
    for (int i = 0; i < 100; i++) {
        conns[i] = coax_conn_alloc(&pool, COAX_INVALID_SOCK);
        bool activated = false;
        assert(coax_pubsub_subscribe(&ps, conns[i], stream, strlen(stream), ident, strlen(ident), &activated));
        if (i == 0) assert(activated == true);
        else assert(activated == false);
    }

    /* Identifier should be interned ONCE across all 100 clients! */
    assert(ps.ident_count == 1);
    assert(ps.stream_count == 1);
    assert(ps.total_subscriptions == 100);

    ps_deliver_ctx_t d = {0};
    const char *payload = "{\"body\":\"hello\"}";
    uint32_t delivered = coax_pubsub_broadcast(&ps, stream, strlen(stream),
                                               payload, strlen(payload), ps_deliver, &d);
    assert(delivered == 100);
    assert(d.count == 100);
    assert(d.last_frame != NULL);
    /* Frame payload starts at offset 2 (since total < 126) */
    const char *expected = "{\"identifier\":\"{\\\"channel\\\":\\\"ChatChannel\\\",\\\"room_id\\\":42}\",\"message\":{\"body\":\"hello\"}}";
    assert(d.last_frame->len == 2 + strlen(expected));
    assert(memcmp(d.last_frame->data + 2, expected, strlen(expected)) == 0);
    coax_buf_unref(d.last_frame);

    for (int i = 0; i < 100; i++) {
        coax_pubsub_unsubscribe_conn(&ps, conns[i], NULL, NULL);
        coax_conn_free(&pool, conns[i]);
    }
    assert(ps.ident_count == 0);
    assert(ps.stream_count == 0);
    assert(ps.total_subscriptions == 0);

    coax_pubsub_destroy(&ps);
    coax_conn_pool_destroy(&pool);
    printf("  [PASS] test_pubsub_zero_copy_fanout (sizeof(coax_conn_t) = %zu bytes)\n", sizeof(coax_conn_t));
}

#ifdef _WIN32
static int coax_test_socketpair(coax_sock_t sv[2]) {
    coax_platform_init();
    SOCKET l = socket(AF_INET, SOCK_STREAM, IPPROTO_TCP);
    if (l == INVALID_SOCKET) return -1;
    struct sockaddr_in addr;
    memset(&addr, 0, sizeof(addr));
    addr.sin_family = AF_INET;
    addr.sin_addr.s_addr = htonl(INADDR_LOOPBACK);
    addr.sin_port = 0;
    if (bind(l, (struct sockaddr *)&addr, sizeof(addr)) != 0 || listen(l, 1) != 0) {
        closesocket(l);
        return -1;
    }
    int alen = sizeof(addr);
    getsockname(l, (struct sockaddr *)&addr, &alen);
    SOCKET c = socket(AF_INET, SOCK_STREAM, IPPROTO_TCP);
    if (c == INVALID_SOCKET || connect(c, (struct sockaddr *)&addr, sizeof(addr)) != 0) {
        if (c != INVALID_SOCKET) closesocket(c);
        closesocket(l);
        return -1;
    }
    SOCKET a = accept(l, NULL, NULL);
    closesocket(l);
    if (a == INVALID_SOCKET) {
        closesocket(c);
        return -1;
    }
    sv[0] = a;
    sv[1] = c;
    return 0;
}
#else
static int coax_test_socketpair(coax_sock_t sv[2]) {
    return socketpair(AF_UNIX, SOCK_STREAM, 0, sv);
}
#endif

static void test_reactor_end_to_end(void) {
    coax_reactor_config_t cfg = {
        .max_write_queue_bytes = 65536,
        .max_frame_size = 65536,
        .heartbeat_interval_ms = 5000,
        .max_connects_per_sec = 1000.0,
        .max_subscribes_per_sec = 1000.0,
        .max_pending_handshakes = 100
    };
    coax_reactor_t *r = coax_reactor_create(&cfg);
    assert(r != NULL);
    assert(coax_reactor_start(r) == 0);

    coax_sock_t sv[2] = { COAX_INVALID_SOCK, COAX_INVALID_SOCK };
    assert(coax_test_socketpair(sv) == 0);

    coax_buf_t *welcome = coax_ws_frame_buf(COAX_WS_OP_TEXT, "{\"type\":\"welcome\"}", 18);
    uint64_t cid = coax_reactor_add_conn(r, sv[0], welcome);
    coax_buf_unref(welcome);
    assert(cid > 0);

    /* Client receives welcome frame */
    uint8_t rbuf[256];
    coax_ssize_t nr = coax_sock_read(sv[1], rbuf, sizeof(rbuf));
    assert(nr == 20);
    assert(rbuf[0] == 0x81 && rbuf[1] == 18);
    assert(memcmp(rbuf + 2, "{\"type\":\"welcome\"}", 18) == 0);

    /* Client sends a masked message -> reactor pushes COAX_EVT_MESSAGE */
    uint8_t mask[4] = { 1, 2, 3, 4 };
    const char *cmsg = "{\"command\":\"subscribe\"}";
    uint8_t frame[128];
    size_t flen = make_client_frame(frame, 1, COAX_WS_OP_TEXT,
                                    (const uint8_t *)cmsg, strlen(cmsg), mask);
    assert(coax_sock_write(sv[1], frame, flen) == (coax_ssize_t)flen);

    coax_event_t evt;
    assert(coax_reactor_pop_event(r, &evt, 1000));
    assert(evt.type == COAX_EVT_MESSAGE);
    assert(evt.conn_id == cid);
    assert(evt.len == strlen(cmsg));
    assert(memcmp(evt.data, cmsg, evt.len) == 0);
    coax_event_free_data(&evt);

    /* Subscribe + broadcast via C pubsub */
    assert(coax_reactor_subscribe(r, cid, "news", 4, "{\"channel\":\"News\"}", 18));
    assert(coax_reactor_pop_event(r, &evt, 1000));
    assert(evt.type == COAX_EVT_STREAM_ACTIVATED);
    coax_event_free_data(&evt);

    assert(coax_reactor_broadcast(r, "news", 4, "{\"hi\":1}", 8));
    nr = coax_sock_read(sv[1], rbuf, sizeof(rbuf));
    assert(nr > 2);
    assert(rbuf[0] == 0x81);

    /* Client closes -> reactor emits STREAM_DEACTIVATED + CLOSE */
    coax_sock_close(sv[1]);
    bool got_close = false;
    for (int i = 0; i < 4 && !got_close; i++) {
        if (coax_reactor_pop_event(r, &evt, 1000)) {
            if (evt.type == COAX_EVT_CLOSE) got_close = true;
            coax_event_free_data(&evt);
        }
    }
    assert(got_close);

    coax_reactor_stop(r);
    coax_reactor_destroy(r);
    printf("  [PASS] test_reactor_end_to_end\n");
}

static void test_pubsub_max_subs_failure_cleanup(void) {
    coax_conn_pool_t pool;
    coax_pubsub_t ps;
    assert(coax_conn_pool_init(&pool, 65536, 65536) == 0);
    assert(coax_pubsub_init(&ps) == 0);
    ps.max_subs_per_conn = 2;

    coax_conn_t *c = coax_conn_alloc(&pool, COAX_INVALID_SOCK);
    assert(c != NULL);

    bool act = false;
    assert(coax_pubsub_subscribe(&ps, c, "s1", 2, "id1", 3, &act) == true && act == true);
    assert(coax_pubsub_subscribe(&ps, c, "s2", 2, "id2", 3, &act) == true && act == true);
    /* 3rd subscription hits max_subs_per_conn: must fail cleanly without leaking stream or ident */
    assert(coax_pubsub_subscribe(&ps, c, "s3", 2, "id3", 3, &act) == false);
    assert(ps.stream_count == 2);
    assert(ps.ident_count == 2);
    assert(ps.total_subscriptions == 2);

    coax_pubsub_unsubscribe_conn(&ps, c, NULL, NULL);
    coax_conn_free(&pool, c);
    assert(ps.stream_count == 0);
    assert(ps.ident_count == 0);

    coax_pubsub_destroy(&ps);
    coax_conn_pool_destroy(&pool);
    printf("  [PASS] test_pubsub_max_subs_failure_cleanup\n");
}

static void test_conn_sub_cap_no_uint16_overflow(void) {
    coax_conn_pool_t pool;
    assert(coax_conn_pool_init(&pool, 65536, 65536) == 0);
    coax_conn_t *c = coax_conn_alloc(&pool, COAX_INVALID_SOCK);
    assert(c != NULL);

    for (uint32_t i = 1; i <= 33000; i++) {
        assert(coax_conn_add_sub(c, i, 1, 40000));
    }
    assert(c->sub_count == 33000);
    assert(c->sub_cap == 65535);

    coax_conn_free(&pool, c);
    coax_conn_pool_destroy(&pool);
    printf("  [PASS] test_conn_sub_cap_no_uint16_overflow\n");
}

static void test_broadcast_slow_consumer_and_epipe_no_uaf(void) {
#ifndef _WIN32
    coax_reactor_config_t cfg = {
        .io_threads = 1,
        .max_write_queue_bytes = 2048,
        .max_frame_size = 65536,
        .heartbeat_interval_ms = 60000
    };
    coax_reactor_t *r = coax_reactor_create(&cfg);
    assert(r != NULL);
    assert(coax_reactor_start(r) == 0);

    /* 2 broken-pipe peers, 2 slow (unread) peers, 2 healthy readers — all on same stream & ident */
    int sv[6][2];
    uint64_t cids[6];
    const char *stream = "busy_room";
    const char *ident = "{\"channel\":\"RoomChannel\",\"id\":1}";

    for (int i = 0; i < 6; i++) {
        assert(socketpair(AF_UNIX, SOCK_STREAM, 0, sv[i]) == 0);
        if (i < 4) {
            int sndbuf = 4096;
            setsockopt(sv[i][0], SOL_SOCKET, SO_SNDBUF, &sndbuf, sizeof(sndbuf));
            setsockopt(sv[i][1], SOL_SOCKET, SO_RCVBUF, &sndbuf, sizeof(sndbuf));
        } else {
            int bigbuf = 262144;
            setsockopt(sv[i][0], SOL_SOCKET, SO_SNDBUF, &bigbuf, sizeof(bigbuf));
            setsockopt(sv[i][1], SOL_SOCKET, SO_RCVBUF, &bigbuf, sizeof(bigbuf));
        }
        cids[i] = coax_reactor_add_conn(r, sv[i][0], NULL);
        assert(cids[i] > 0);
        assert(coax_reactor_subscribe(r, cids[i], stream, strlen(stream), ident, strlen(ident)));
        /* Also subscribe under a 2nd ident on the SAME stream to test multi-group safety */
        assert(coax_reactor_subscribe(r, cids[i], stream, strlen(stream), "{\"channel\":\"Extra\"}", 19));
    }

    /* Drain STREAM_ACTIVATED */
    coax_event_t evt;
    assert(coax_reactor_pop_event(r, &evt, 1000));
    coax_event_free_data(&evt);

    /* Close peers 0 and 1 so writes hit EPIPE mid-broadcast */
    close(sv[0][1]);
    close(sv[1][1]);

    /* Blast 60 x 1.5 KiB broadcasts; peers 2 & 3 never read (hit slow-consumer cap); peers 4 & 5 drain */
    char payload[1536];
    payload[0] = '"';
    memset(payload + 1, 'x', sizeof(payload) - 2);
    payload[sizeof(payload) - 1] = '"';

    coax_sock_set_nonblock(sv[4][1]);
    coax_sock_set_nonblock(sv[5][1]);
    uint8_t drain_buf[8192];
    size_t healthy_bytes = 0;

    for (int b = 0; b < 60; b++) {
        assert(coax_reactor_broadcast(r, stream, strlen(stream), payload, sizeof(payload)));
        for (int k = 0; k < 2; k++) {
            ssize_t nr;
            while ((nr = recv(sv[4 + k][1], drain_buf, sizeof(drain_buf), 0)) > 0) {
                healthy_bytes += (size_t)nr;
            }
        }
    }

    /* Wait for slow consumers + broken pipes to be evicted and healthy peers to finish receiving */
    int closes = 0;
    const size_t min_healthy_bytes = 2 * 60 * 1500;
    for (int t = 0; t < 400; t++) {
        for (int k = 0; k < 2; k++) {
            ssize_t nr;
            while ((nr = recv(sv[4 + k][1], drain_buf, sizeof(drain_buf), 0)) > 0) {
                healthy_bytes += (size_t)nr;
            }
        }
        while (coax_reactor_pop_event(r, &evt, 5)) {
            if (evt.type == COAX_EVT_CLOSE) closes++;
            coax_event_free_data(&evt);
        }
        if (closes >= 4 && healthy_bytes >= min_healthy_bytes) break;
    }

    coax_stats_t st;
    coax_reactor_get_stats(r, &st);
    assert(closes >= 4);
    assert(st.slow_consumer_drops > 0);
    assert(healthy_bytes >= min_healthy_bytes);

    close(sv[2][1]);
    close(sv[3][1]);
    close(sv[4][1]);
    close(sv[5][1]);
    coax_reactor_stop(r);
    coax_reactor_destroy(r);
    printf("  [PASS] test_broadcast_slow_consumer_and_epipe_no_uaf\n");
#endif
}

#ifndef _WIN32
typedef struct {
    coax_reactor_t *r;
    int tid;
} churn_arg_t;

static void *churn_worker(void *arg) {
    churn_arg_t *a = (churn_arg_t *)arg;
    for (int i = 0; i < 20; i++) {
        int sv[2];
        if (socketpair(AF_UNIX, SOCK_STREAM, 0, sv) != 0) continue;
        uint64_t cid = coax_reactor_add_conn(a->r, sv[0], NULL);
        if (cid > 0) {
            coax_reactor_subscribe(a->r, cid, "churn", 5, "{\"c\":1}", 7);
            coax_reactor_broadcast(a->r, "churn", 5, "{\"n\":1}", 7);
            coax_stats_t st;
            coax_reactor_get_stats(a->r, &st);
            coax_reactor_close_conn(a->r, cid, 1000, NULL, 0);
        }
        close(sv[1]);
    }
    return NULL;
}
#endif

static void test_multishard_concurrent_churn_and_shutdown(void) {
#ifndef _WIN32
    coax_reactor_config_t cfg = {
        .io_threads = 4,
        .max_write_queue_bytes = 65536,
        .max_frame_size = 65536,
        .heartbeat_interval_ms = 60000
    };
    coax_reactor_t *r = coax_reactor_create(&cfg);
    assert(r != NULL);
    assert(coax_reactor_start(r) == 0);

    coax_thread_t threads[4];
    churn_arg_t args[4];
    for (int i = 0; i < 4; i++) {
        args[i].r = r;
        args[i].tid = i;
        assert(coax_thread_create(&threads[i], churn_worker, &args[i]) == 0);
    }
    for (int i = 0; i < 4; i++) {
        coax_thread_join(threads[i]);
    }

    coax_reactor_stop(r);
    coax_reactor_destroy(r);
    printf("  [PASS] test_multishard_concurrent_churn_and_shutdown\n");
#endif
}

static void test_ws_header_no_eager_allocation(void) {
    coax_ws_parser_t p;
    coax_ws_parser_init(&p, 1024 * 1024);

    /* 14-byte masked binary frame header claiming 1 MiB payload, with 0 payload bytes sent */
    uint8_t hdr[14] = {
        0x82, 0xFF,
        0x00, 0x00, 0x00, 0x00, 0x00, 0x10, 0x00, 0x00, /* 1 MiB */
        0x11, 0x22, 0x33, 0x44
    };
    assert(coax_ws_parser_feed(&p, hdr, sizeof(hdr), NULL, NULL) == COAX_WS_OK);
    assert(p.msg_buf == NULL);
    assert(p.msg_cap == 0);

    /* Send 100 payload bytes -> buffer grows lazily, NOT to 1 MiB */
    uint8_t chunk[100];
    memset(chunk, 'A', sizeof(chunk));
    assert(coax_ws_parser_feed(&p, chunk, sizeof(chunk), NULL, NULL) == COAX_WS_OK);
    assert(p.msg_buf != NULL);
    assert(p.msg_len == 100);
    assert(p.msg_cap < 4096);
    coax_ws_parser_destroy(&p);

    /* Oversized frame (> max_frame_size) is still rejected immediately on header */
    coax_ws_parser_init(&p, 1024 * 1024);
    uint8_t too_big[14] = {
        0x82, 0xFF,
        0x00, 0x00, 0x00, 0x00, 0x00, 0x10, 0x00, 0x01, /* 1 MiB + 1 */
        0x11, 0x22, 0x33, 0x44
    };
    assert(coax_ws_parser_feed(&p, too_big, sizeof(too_big), NULL, NULL) == COAX_WS_ERR_TOO_LARGE);
    assert(p.msg_buf == NULL);
    coax_ws_parser_destroy(&p);
    printf("  [PASS] test_ws_header_no_eager_allocation\n");
}

static void test_close_followed_by_large_header_no_leak(void) {
#ifndef _WIN32
    coax_reactor_config_t cfg = {
        .io_threads = 1,
        .max_write_queue_bytes = 65536,
        .max_frame_size = 1024 * 1024,
        .heartbeat_interval_ms = 60000
    };
    coax_reactor_t *r = coax_reactor_create(&cfg);
    assert(r != NULL);
    assert(coax_reactor_start(r) == 0);

    /* Attack packet: masked CLOSE frame (6 bytes) + 1 MiB binary header (14 bytes) + 32 payload bytes */
    uint8_t pkt[6 + 14 + 32];
    uint8_t close_hdr[6] = { 0x88, 0x80, 0x01, 0x02, 0x03, 0x04 };
    uint8_t big_hdr[14] = {
        0x82, 0xFF,
        0x00, 0x00, 0x00, 0x00, 0x00, 0x10, 0x00, 0x00, /* 1 MiB */
        0xAA, 0xBB, 0xCC, 0xDD
    };
    memcpy(pkt, close_hdr, 6);
    memcpy(pkt + 6, big_hdr, 14);
    memset(pkt + 20, 0x42, 32);

    /* Repeat across slot reuse so any leaked msg_buf is overwritten & caught by LSan/ASan */
    for (int iter = 0; iter < 5; iter++) {
        int sv[2];
        assert(socketpair(AF_UNIX, SOCK_STREAM, 0, sv) == 0);
        uint64_t cid = coax_reactor_add_conn(r, sv[0], NULL);
        assert(cid > 0);
        assert(send(sv[1], pkt, sizeof(pkt), 0) == (ssize_t)sizeof(pkt));

        coax_event_t evt;
        bool got_close = false;
        for (int i = 0; i < 4 && !got_close; i++) {
            if (coax_reactor_pop_event(r, &evt, 1000)) {
                if (evt.type == COAX_EVT_CLOSE) got_close = true;
                coax_event_free_data(&evt);
            }
        }
        assert(got_close);
        close(sv[1]);
    }

    coax_reactor_stop(r);
    coax_reactor_destroy(r);
    printf("  [PASS] test_close_followed_by_large_header_no_leak\n");
#endif
}

#ifndef _WIN32
static void *add_conn_race_worker(void *arg) {
    coax_reactor_t *r = (coax_reactor_t *)arg;
    for (int i = 0; i < 30; i++) {
        int sv[2];
        if (socketpair(AF_UNIX, SOCK_STREAM, 0, sv) != 0) continue;
        coax_reactor_add_conn(r, sv[0], NULL);
        close(sv[1]);
    }
    return NULL;
}
#endif

static void test_add_conn_racing_stop_no_deadlock(void) {
#ifndef _WIN32
    for (int round = 0; round < 5; round++) {
        coax_reactor_config_t cfg = { .io_threads = 2, .heartbeat_interval_ms = 60000 };
        coax_reactor_t *r = coax_reactor_create(&cfg);
        assert(r != NULL);
        assert(coax_reactor_start(r) == 0);

        coax_thread_t t1, t2;
        assert(coax_thread_create(&t1, add_conn_race_worker, r) == 0);
        assert(coax_thread_create(&t2, add_conn_race_worker, r) == 0);

        /* Stop reactor right in the middle of concurrent add_conn calls */
        coax_reactor_stop(r);

        coax_thread_join(t1);
        coax_thread_join(t2);
        coax_reactor_destroy(r);
    }
    printf("  [PASS] test_add_conn_racing_stop_no_deadlock\n");
#endif
}

static void test_pubsub_length_caps_rehash_and_o1_churn(void) {
    coax_conn_pool_t pool;
    coax_pubsub_t ps;
    assert(coax_conn_pool_init(&pool, 65536, 65536) == 0);
    assert(coax_pubsub_init(&ps) == 0);
    ps.max_subs_per_conn = 5000;

    coax_conn_t *c = coax_conn_alloc(&pool, COAX_INVALID_SOCK);
    assert(c != NULL);

    /* Length caps reject > 4096 byte stream or identifier */
    char big[5000];
    memset(big, 'a', sizeof(big));
    assert(coax_pubsub_subscribe(&ps, c, big, sizeof(big), "id", 2, NULL) == false);
    assert(coax_pubsub_subscribe(&ps, c, "st", 2, big, sizeof(big), NULL) == false);
    assert(ps.stream_count == 0 && ps.ident_count == 0);

    /* Dynamic bucket rehashing on > 2x load factor */
    for (int i = 0; i < 4500; i++) {
        char sname[32], iname[32];
        int sl = snprintf(sname, sizeof(sname), "stream_%d", i);
        int il = snprintf(iname, sizeof(iname), "{\"id\":%d}", i);
        assert(coax_pubsub_subscribe(&ps, c, sname, (size_t)sl, iname, (size_t)il, NULL));
    }
    assert(ps.ident_bucket_count > 1024);
    assert(ps.stream_bucket_count > 2048);
    coax_pubsub_unsubscribe_conn(&ps, c, NULL, NULL);
    coax_conn_free(&pool, c);
    assert(ps.stream_count == 0 && ps.ident_count == 0 && ps.total_subscriptions == 0);

    /* O(1) swap-delete index consistency across 500 subscribers on a shared stream */
    coax_conn_t *conns[500];
    for (int i = 0; i < 500; i++) {
        conns[i] = coax_conn_alloc(&pool, COAX_INVALID_SOCK);
        assert(coax_pubsub_subscribe(&ps, conns[i], "popular", 7, "{\"c\":\"Pop\"}", 11, NULL));
        /* Duplicate subscribe is O(1) no-op */
        assert(coax_pubsub_subscribe(&ps, conns[i], "popular", 7, "{\"c\":\"Pop\"}", 11, NULL));
    }
    assert(ps.total_subscriptions == 500);

    /* Remove all even-indexed connections (exercises swap-delete & group_idx updates) */
    for (int i = 0; i < 500; i += 2) {
        assert(coax_pubsub_unsubscribe(&ps, conns[i], "popular", 7, "{\"c\":\"Pop\"}", 11, NULL));
        coax_conn_free(&pool, conns[i]);
    }
    assert(ps.total_subscriptions == 250);

    ps_deliver_ctx_t d = {0};
    uint32_t delivered = coax_pubsub_broadcast(&ps, "popular", 7, "{\"ok\":1}", 8, ps_deliver, &d);
    assert(delivered == 250 && d.count == 250);
    coax_buf_unref(d.last_frame);

    for (int i = 1; i < 500; i += 2) {
        coax_pubsub_unsubscribe_conn(&ps, conns[i], NULL, NULL);
        coax_conn_free(&pool, conns[i]);
    }
    assert(ps.total_subscriptions == 0 && ps.stream_count == 0 && ps.ident_count == 0);

    coax_pubsub_t ps2;
    assert(coax_pubsub_init(&ps2) == 0);
    assert(ps.hash_k0 != ps2.hash_k0 || ps.hash_k1 != ps2.hash_k1);
    coax_pubsub_destroy(&ps2);

    coax_pubsub_destroy(&ps);
    coax_conn_pool_destroy(&pool);
    printf("  [PASS] test_pubsub_length_caps_rehash_and_o1_churn\n");
}

static void test_ws_rejects_1015_and_nonminimal_lengths(void) {
    /* 1. Reserved close code 1015 (0x03F7) must be rejected with 1002 */
    coax_ws_parser_t p;
    coax_ws_parser_init(&p, 4096);
    uint8_t close_1015[8] = { 0x88, 0x82, 0x00, 0x00, 0x00, 0x00, 0x03, 0xF7 };
    assert(coax_ws_parser_feed(&p, close_1015, sizeof(close_1015), NULL, NULL) == COAX_WS_ERR_PROTOCOL);
    coax_ws_parser_destroy(&p);

    /* 2. Non-minimal 16-bit length encoding (len = 50 < 126) must be rejected */
    coax_ws_parser_init(&p, 4096);
    uint8_t nonmin16[8] = { 0x81, 0xFE, 0x00, 0x32, 0x01, 0x02, 0x03, 0x04 };
    assert(coax_ws_parser_feed(&p, nonmin16, sizeof(nonmin16), NULL, NULL) == COAX_WS_ERR_PROTOCOL);
    coax_ws_parser_destroy(&p);

    /* 3. Non-minimal 64-bit length encoding (len = 1000 <= 65535) must be rejected */
    coax_ws_parser_init(&p, 4096);
    uint8_t nonmin64[14] = { 0x81, 0xFF, 0, 0, 0, 0, 0, 0, 0x03, 0xE8, 1, 2, 3, 4 };
    assert(coax_ws_parser_feed(&p, nonmin64, sizeof(nonmin64), NULL, NULL) == COAX_WS_ERR_PROTOCOL);
    coax_ws_parser_destroy(&p);

    printf("  [PASS] test_ws_rejects_1015_and_nonminimal_lengths\n");
}

static void test_pubsub_per_stream_ident_cap(void) {
    coax_conn_pool_t pool;
    coax_pubsub_t ps;
    assert(coax_conn_pool_init(&pool, 65536, 65536) == 0);
    assert(coax_pubsub_init(&ps) == 0);
    ps.max_subs_per_conn = 1024;

    coax_conn_t *c = coax_conn_alloc(&pool, COAX_INVALID_SOCK);
    assert(c != NULL);

    for (uint32_t i = 0; i < COAX_MAX_IDENTS_PER_STREAM_PER_CONN; i++) {
        char id[32];
        int il = snprintf(id, sizeof(id), "{\"c\":\"R\",\"n\":%u}", i);
        assert(coax_pubsub_subscribe(&ps, c, "room_1", 6, id, (size_t)il, NULL));
    }
    /* Next distinct identifier on the exact same stream for this connection is capped */
    assert(!coax_pubsub_subscribe(&ps, c, "room_1", 6, "{\"c\":\"R\",\"n\":999}", 17, NULL));
    assert(ps.total_subscriptions == COAX_MAX_IDENTS_PER_STREAM_PER_CONN);

    coax_pubsub_unsubscribe_conn(&ps, c, NULL, NULL);
    coax_conn_free(&pool, c);
    coax_pubsub_destroy(&ps);
    coax_conn_pool_destroy(&pool);
    printf("  [PASS] test_pubsub_per_stream_ident_cap\n");
}

static void test_closing_timeout_and_event_byte_cap_and_clean_stop(void) {
    /* 1. Backpressured CLOSING socket with unread inbound bytes is torn down by close_timeout_ms */
    coax_reactor_config_t cfg = {
        .io_threads = 1,
        .max_write_queue_bytes = 65536,
        .max_frame_size = 65536,
        .heartbeat_interval_ms = 60000,
        .close_timeout_ms = 120,
        .max_pending_event_bytes = 4096
    };
    coax_reactor_t *r = coax_reactor_create(&cfg);
    assert(r != NULL && coax_reactor_start(r) == 0);

    coax_sock_t sv[2];
    assert(coax_test_socketpair(sv) == 0);
    uint64_t cid = coax_reactor_add_conn(r, sv[0], NULL);
    assert(cid != 0);

    /* Fill send buffer so close frame backs up in CLOSING state */
    char big[8192];
    memset(big, 'x', sizeof(big));
    for (int i = 0; i < 64; i++) {
        coax_reactor_send_text(r, cid, big, sizeof(big));
    }
    coax_reactor_close_conn(r, cid, 1001, "remote", 6);
    /* Send unread byte while server is closing — must not spin or hang */
    uint8_t dummy = 0x81;
    (void)coax_sock_write(sv[1], &dummy, 1);

    bool got_close = false;
    for (int i = 0; i < 20 && !got_close; i++) {
        coax_event_t evt;
        if (coax_reactor_pop_event(r, &evt, 100)) {
            if (evt.type == COAX_EVT_CLOSE && evt.conn_id == cid) got_close = true;
            coax_event_free_data(&evt);
        }
    }
    assert(got_close);
    coax_sock_close(sv[1]);

    /* 2. Native event-queue byte cap evicts abusive client with 1008 instead of silently dropping */
    assert(coax_test_socketpair(sv) == 0);
    uint64_t cid2 = coax_reactor_add_conn(r, sv[0], NULL);
    assert(cid2 != 0);
    uint8_t frame[2200];
    uint8_t payload[2048];
    uint8_t mask[4] = { 0x11, 0x22, 0x33, 0x44 };
    memset(payload, 'a', sizeof(payload));
    size_t flen = make_client_frame(frame, 1, COAX_WS_OP_TEXT, payload, sizeof(payload), mask);
    /* Write 6 frames in a single burst (12 KiB > 4 KiB max_pending_event_bytes) before popping */
    uint8_t burst[2200 * 6];
    for (int i = 0; i < 6; i++) {
        memcpy(burst + (size_t)i * flen, frame, flen);
    }
    (void)coax_sock_write(sv[1], burst, flen * 6);
    /* Wait for shard to hit max_pending_event_bytes while dispatcher isn't popping */
    coax_stats_t st;
    for (int w = 0; w < 200; w++) {
        coax_reactor_get_stats(r, &st);
        if (st.dropped_events >= 1) break;
        struct timespec ts = { 0, 5000000L }; /* 5 ms */
        nanosleep(&ts, NULL);
    }
    bool evicted = false;
    for (int i = 0; i < 30 && !evicted; i++) {
        coax_event_t evt;
        if (coax_reactor_pop_event(r, &evt, 100)) {
            if (evt.type == COAX_EVT_CLOSE && evt.conn_id == cid2) evicted = true;
            coax_event_free_data(&evt);
        }
    }
    assert(evicted);
    coax_reactor_get_stats(r, &st);
    assert(st.dropped_events >= 1);
    coax_sock_close(sv[1]);

    /* 3. Stop clears all active native sockets & subscriptions cleanly */
    assert(coax_test_socketpair(sv) == 0);
    uint64_t cid3 = coax_reactor_add_conn(r, sv[0], NULL);
    assert(cid3 != 0);
    assert(coax_reactor_subscribe(r, cid3, "s_stop", 6, "{\"c\":\"S\"}", 9));
    coax_event_t evt;
    if (coax_reactor_pop_event(r, &evt, 500)) coax_event_free_data(&evt);
    coax_reactor_stop(r);
    coax_reactor_get_stats(r, &st);
    assert(st.active_connections == 0);
    assert(st.active_streams == 0);
    coax_sock_close(sv[1]);

    coax_reactor_destroy(r);
    printf("  [PASS] test_closing_timeout_and_event_byte_cap_and_clean_stop\n");
}

int main(void) {
    printf("Running Coax C11 unit tests...\n");
    test_ws_accept_key();
    test_ws_fragmented_and_interleaved_ping();
    test_pubsub_zero_copy_fanout();
    test_reactor_end_to_end();
    test_pubsub_max_subs_failure_cleanup();
    test_conn_sub_cap_no_uint16_overflow();
    test_broadcast_slow_consumer_and_epipe_no_uaf();
    test_multishard_concurrent_churn_and_shutdown();
    test_ws_header_no_eager_allocation();
    test_close_followed_by_large_header_no_leak();
    test_add_conn_racing_stop_no_deadlock();
    test_pubsub_length_caps_rehash_and_o1_churn();
    test_ws_rejects_1015_and_nonminimal_lengths();
    test_pubsub_per_stream_ident_cap();
    test_closing_timeout_and_event_byte_cap_and_clean_stop();
    printf("All C11 tests passed!\n");
    return 0;
}
