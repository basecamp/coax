#include <ruby.h>
#include <ruby/thread.h>
#include <ruby/io.h>

#include "platform.h"
#include "buf.h"
#include "ws.h"
#include "reactor.h"

static VALUE mCoax;
static VALUE mNative;
static VALUE cReactor;

static ID id_message;
static ID id_close;
static ID id_stream_activated;
static ID id_stream_deactivated;

static void reactor_free(void *ptr) {
    coax_reactor_t *r = (coax_reactor_t *)ptr;
    if (r) {
        coax_reactor_destroy(r);
    }
}

static size_t reactor_memsize(const void *ptr) {
    const coax_reactor_t *r = (const coax_reactor_t *)ptr;
    if (!r) return 0;
    coax_stats_t st;
    coax_reactor_get_stats((coax_reactor_t *)r, &st);
    return sizeof(void *) * 32 + st.native_pool_bytes;
}

static const rb_data_type_t coax_reactor_type = {
    .wrap_struct_name = "Coax::Native::Reactor",
    .function = {
        .dmark = NULL,
        .dfree = reactor_free,
        .dsize = reactor_memsize,
    },
    .flags = RUBY_TYPED_FREE_IMMEDIATELY
#ifdef RUBY_TYPED_FROZEN_SHAREABLE
             | RUBY_TYPED_FROZEN_SHAREABLE
#endif
};

static coax_reactor_t *get_reactor(VALUE self) {
    coax_reactor_t *r = NULL;
    TypedData_Get_Struct(self, coax_reactor_t, &coax_reactor_type, r);
    if (!r) rb_raise(rb_eRuntimeError, "Coax::Native::Reactor is not initialized");
    return r;
}

static VALUE reactor_alloc(VALUE klass) {
    return TypedData_Wrap_Struct(klass, &coax_reactor_type, NULL);
}

static VALUE opt_fetch(VALUE opts, const char *key) {
    if (NIL_P(opts)) return Qnil;
    return rb_hash_aref(opts, ID2SYM(rb_intern(key)));
}

static VALUE rb_reactor_initialize(int argc, VALUE *argv, VALUE self) {
    VALUE opts = Qnil;
    rb_scan_args(argc, argv, "01", &opts);
    if (!NIL_P(opts)) Check_Type(opts, T_HASH);

    coax_reactor_config_t cfg;
    memset(&cfg, 0, sizeof(cfg));

    VALUE v;
    if (!NIL_P(v = opt_fetch(opts, "io_threads")))                      cfg.io_threads = NUM2UINT(v);
    if (!NIL_P(v = opt_fetch(opts, "max_write_queue_bytes")))           cfg.max_write_queue_bytes = NUM2UINT(v);
    if (!NIL_P(v = opt_fetch(opts, "max_frame_size")))        cfg.max_frame_size = NUM2UINT(v);
    if (!NIL_P(v = opt_fetch(opts, "heartbeat_interval_ms"))) cfg.heartbeat_interval_ms = NUM2UINT(v);
    if (!NIL_P(v = opt_fetch(opts, "max_connects_per_sec")))            cfg.max_connects_per_sec = NUM2DBL(v);
    if (!NIL_P(v = opt_fetch(opts, "max_subscribes_per_sec")))          cfg.max_subscribes_per_sec = NUM2DBL(v);
    if (!NIL_P(v = opt_fetch(opts, "max_pending_handshakes")))          cfg.max_pending_handshakes = NUM2UINT(v);
    if (!NIL_P(v = opt_fetch(opts, "max_subscriptions_per_connection")))cfg.max_subscriptions_per_connection = NUM2UINT(v);
    if (!NIL_P(v = opt_fetch(opts, "max_pending_events")))              cfg.max_pending_events = NUM2UINT(v);
    if (!NIL_P(v = opt_fetch(opts, "max_pending_event_bytes")))         cfg.max_pending_event_bytes = NUM2SIZET(v);
    if (!NIL_P(v = opt_fetch(opts, "close_timeout_ms")))                cfg.close_timeout_ms = NUM2UINT(v);

    coax_reactor_t *old = NULL;
    TypedData_Get_Struct(self, coax_reactor_t, &coax_reactor_type, old);
    if (old) {
        rb_raise(rb_eRuntimeError, "Coax::Native::Reactor already initialized");
    }

    coax_reactor_t *r = coax_reactor_create(&cfg);
    if (!r) rb_raise(rb_eRuntimeError, "failed to create Coax native reactor");
    RTYPEDDATA_DATA(self) = r;
    return self;
}

static VALUE rb_reactor_start(VALUE self) {
    coax_reactor_t *r = get_reactor(self);
    if (coax_reactor_start(r) != 0) {
        rb_raise(rb_eRuntimeError, "failed to start Coax native reactor");
    }
    return self;
}

static void *stop_nogvl(void *arg) {
    coax_reactor_stop((coax_reactor_t *)arg);
    return NULL;
}

static VALUE rb_reactor_stop(VALUE self) {
    coax_reactor_t *r = get_reactor(self);
    rb_thread_call_without_gvl(stop_nogvl, r, RUBY_UBF_IO, NULL);
    RB_GC_GUARD(self);
    return self;
}

static VALUE rb_reactor_try_admit(VALUE self) {
    return coax_reactor_try_admit(get_reactor(self)) ? Qtrue : Qfalse;
}

static VALUE rb_reactor_handshake_done(VALUE self) {
    coax_reactor_handshake_done(get_reactor(self));
    return Qnil;
}

static VALUE rb_reactor_take_connect_token(VALUE self) {
    return coax_reactor_take_connect_token(get_reactor(self)) ? Qtrue : Qfalse;
}

static VALUE rb_reactor_take_subscribe_token(VALUE self) {
    return coax_reactor_take_subscribe_token(get_reactor(self)) ? Qtrue : Qfalse;
}

typedef struct {
    coax_reactor_t *r;
    coax_sock_t fd;
    coax_buf_t *initial_buf;
    uint64_t conn_id;
} add_conn_arg_t;

static void *add_conn_nogvl(void *p) {
    add_conn_arg_t *a = (add_conn_arg_t *)p;
    a->conn_id = coax_reactor_add_conn(a->r, a->fd, a->initial_buf);
    return NULL;
}

static VALUE rb_reactor_add_fd(int argc, VALUE *argv, VALUE self) {
    VALUE vfd, vinit = Qnil, vdup = Qtrue;
    rb_scan_args(argc, argv, "12", &vfd, &vinit, &vdup);
    coax_reactor_t *r = get_reactor(self);

    int raw_fd = NUM2INT(vfd);
    coax_buf_t *init_buf = NULL;
    if (!NIL_P(vinit)) {
        StringValue(vinit);
        long init_len = RSTRING_LEN(vinit);
        if (init_len < 0 || (uint64_t)init_len > UINT32_MAX) {
            rb_raise(rb_eArgError, "initial buffer too large");
        }
        init_buf = coax_buf_from_bytes(RSTRING_PTR(vinit), (uint32_t)init_len);
        RB_GC_GUARD(vinit);
        if (!init_buf) rb_memerror();
    }

    coax_sock_t fd;
#ifdef _WIN32
    coax_sock_t orig = (coax_sock_t)_get_osfhandle(raw_fd);
    if (orig == COAX_INVALID_SOCK) {
        coax_buf_unref(init_buf);
        rb_raise(rb_eIOError, "invalid socket handle");
    }
    if (RTEST(vdup)) {
        fd = coax_sock_dup(orig);
        if (fd == COAX_INVALID_SOCK) {
            coax_buf_unref(init_buf);
            rb_raise(rb_eRuntimeError, "coax_sock_dup failed");
        }
    } else {
        fd = orig;
    }
#else
    if (RTEST(vdup)) {
        fd = coax_sock_dup(raw_fd);
        if (fd < 0) {
            coax_buf_unref(init_buf);
            rb_sys_fail("dup");
        }
    } else {
        fd = raw_fd;
    }
#endif

    add_conn_arg_t arg = { .r = r, .fd = fd, .initial_buf = init_buf, .conn_id = 0 };
    rb_thread_call_without_gvl(add_conn_nogvl, &arg, RUBY_UBF_IO, NULL);
    RB_GC_GUARD(self);
    coax_buf_unref(init_buf);

    if (arg.conn_id == 0) return Qnil;
    return ULL2NUM(arg.conn_id);
}

static VALUE rb_reactor_send_text(VALUE self, VALUE vcid, VALUE vdata) {
    coax_reactor_t *r = get_reactor(self);
    uint64_t cid = NUM2ULL(vcid);
    StringValue(vdata);
    long data_len = RSTRING_LEN(vdata);
    if (data_len < 0 || (uint64_t)data_len > 0x7FFFFFFFU) {
        rb_raise(rb_eArgError, "message payload too large");
    }
    bool ok = coax_reactor_send_text(r, cid, RSTRING_PTR(vdata), (uint32_t)data_len);
    RB_GC_GUARD(vdata);
    return ok ? Qtrue : Qfalse;
}

static VALUE rb_reactor_close_conn(int argc, VALUE *argv, VALUE self) {
    VALUE vcid, vcode = INT2FIX(1000), vreason = Qnil;
    rb_scan_args(argc, argv, "12", &vcid, &vcode, &vreason);
    coax_reactor_t *r = get_reactor(self);
    uint64_t cid = NUM2ULL(vcid);
    uint16_t code = (uint16_t)NUM2UINT(vcode);
    const char *reason = NULL;
    uint32_t reason_len = 0;
    if (!NIL_P(vreason)) {
        StringValue(vreason);
        long rlen = RSTRING_LEN(vreason);
        reason = RSTRING_PTR(vreason);
        reason_len = rlen > 123 ? 123U : (uint32_t)(rlen < 0 ? 0 : rlen);
    }
    bool ok = coax_reactor_close_conn(r, cid, code, reason, reason_len);
    RB_GC_GUARD(vreason);
    return ok ? Qtrue : Qfalse;
}

static VALUE rb_reactor_subscribe(VALUE self, VALUE vcid, VALUE vstream, VALUE vident) {
    coax_reactor_t *r = get_reactor(self);
    uint64_t cid = NUM2ULL(vcid);
    StringValue(vstream);
    StringValue(vident);
    bool ok = coax_reactor_subscribe(r, cid,
                                     RSTRING_PTR(vstream), (size_t)RSTRING_LEN(vstream),
                                     RSTRING_PTR(vident), (size_t)RSTRING_LEN(vident));
    return ok ? Qtrue : Qfalse;
}

static VALUE rb_reactor_unsubscribe(VALUE self, VALUE vcid, VALUE vstream, VALUE vident) {
    coax_reactor_t *r = get_reactor(self);
    uint64_t cid = NUM2ULL(vcid);
    StringValue(vstream);
    StringValue(vident);
    bool ok = coax_reactor_unsubscribe(r, cid,
                                       RSTRING_PTR(vstream), (size_t)RSTRING_LEN(vstream),
                                       RSTRING_PTR(vident), (size_t)RSTRING_LEN(vident));
    return ok ? Qtrue : Qfalse;
}

static VALUE rb_reactor_unsubscribe_ident(VALUE self, VALUE vcid, VALUE vident) {
    coax_reactor_t *r = get_reactor(self);
    uint64_t cid = NUM2ULL(vcid);
    StringValue(vident);
    bool ok = coax_reactor_unsubscribe_ident(r, cid, RSTRING_PTR(vident), (size_t)RSTRING_LEN(vident));
    return ok ? Qtrue : Qfalse;
}

static VALUE rb_reactor_broadcast(VALUE self, VALUE vstream, VALUE vpayload) {
    coax_reactor_t *r = get_reactor(self);
    StringValue(vstream);
    StringValue(vpayload);
    bool ok = coax_reactor_broadcast(r,
                                     RSTRING_PTR(vstream), (size_t)RSTRING_LEN(vstream),
                                     RSTRING_PTR(vpayload), (size_t)RSTRING_LEN(vpayload));
    return ok ? Qtrue : Qfalse;
}

static VALUE rb_reactor_drain(VALUE self, VALUE vdur) {
    coax_reactor_t *r = get_reactor(self);
    coax_reactor_drain(r, NUM2UINT(vdur));
    return Qnil;
}

typedef struct {
    coax_reactor_t *r;
    uint32_t timeout_ms;
    coax_event_t evt;
    bool got;
} pop_arg_t;

static void *pop_event_nogvl(void *p) {
    pop_arg_t *a = (pop_arg_t *)p;
    a->got = coax_reactor_pop_event(a->r, &a->evt, a->timeout_ms);
    return NULL;
}

static void pop_event_ubf(void *p) {
    pop_arg_t *a = (pop_arg_t *)p;
    coax_reactor_wake_events(a->r);
}

static VALUE rb_reactor_pop_event(int argc, VALUE *argv, VALUE self) {
    VALUE vtimeout = INT2FIX(100);
    rb_scan_args(argc, argv, "01", &vtimeout);
    coax_reactor_t *r = get_reactor(self);

    pop_arg_t arg;
    memset(&arg, 0, sizeof(arg));
    arg.r = r;
    arg.timeout_ms = NUM2UINT(vtimeout);

    rb_thread_call_without_gvl(pop_event_nogvl, &arg, pop_event_ubf, &arg);
    RB_GC_GUARD(self);
    if (!arg.got) return Qnil;

    VALUE sym = Qnil;
    switch (arg.evt.type) {
    case COAX_EVT_MESSAGE:            sym = ID2SYM(id_message); break;
    case COAX_EVT_CLOSE:              sym = ID2SYM(id_close); break;
    case COAX_EVT_STREAM_ACTIVATED:   sym = ID2SYM(id_stream_activated); break;
    case COAX_EVT_STREAM_DEACTIVATED: sym = ID2SYM(id_stream_deactivated); break;
    default: break;
    }

    VALUE vdata = Qnil;
    if (arg.evt.data) {
        vdata = rb_utf8_str_new((const char *)arg.evt.data, (long)arg.evt.len);
        coax_event_free_data(&arg.evt);
    }

    VALUE ary = rb_ary_new_capa(4);
    rb_ary_push(ary, sym);
    rb_ary_push(ary, ULL2NUM(arg.evt.conn_id));
    rb_ary_push(ary, UINT2NUM(arg.evt.close_code));
    rb_ary_push(ary, vdata);
    return ary;
}

static VALUE rb_reactor_stats(VALUE self) {
    coax_reactor_t *r = get_reactor(self);
    coax_stats_t st;
    coax_reactor_get_stats(r, &st);

    VALUE h = rb_hash_new();
    rb_hash_aset(h, ID2SYM(rb_intern("active_connections")), UINT2NUM(st.active_connections));
    rb_hash_aset(h, ID2SYM(rb_intern("active_streams")), UINT2NUM(st.active_streams));
    rb_hash_aset(h, ID2SYM(rb_intern("interned_identifiers")), UINT2NUM(st.interned_identifiers));
    rb_hash_aset(h, ID2SYM(rb_intern("total_subscriptions")), ULL2NUM(st.total_subscriptions));
    rb_hash_aset(h, ID2SYM(rb_intern("total_broadcasts")), ULL2NUM(st.total_broadcasts));
    rb_hash_aset(h, ID2SYM(rb_intern("total_fanout_deliveries")), ULL2NUM(st.total_fanout_deliveries));
    rb_hash_aset(h, ID2SYM(rb_intern("slow_consumer_drops")), ULL2NUM(st.slow_consumer_drops));
    rb_hash_aset(h, ID2SYM(rb_intern("dropped_events")), ULL2NUM(st.dropped_events));
    rb_hash_aset(h, ID2SYM(rb_intern("shed_count")), ULL2NUM(st.shed_count));
    rb_hash_aset(h, ID2SYM(rb_intern("rate_limited_count")), ULL2NUM(st.rate_limited_count));
    rb_hash_aset(h, ID2SYM(rb_intern("pending_handshakes")), UINT2NUM(st.pending_handshakes));
    rb_hash_aset(h, ID2SYM(rb_intern("native_pool_bytes")), SIZET2NUM(st.native_pool_bytes));
    return h;
}

/* ---- Module helpers ---- */

static VALUE rb_ws_accept_key(VALUE self, VALUE vkey) {
    StringValue(vkey);
    char out[29];
    coax_ws_accept_key(RSTRING_PTR(vkey), (size_t)RSTRING_LEN(vkey), out);
    return rb_usascii_str_new(out, 28);
}

static VALUE rb_ws_handshake_response(int argc, VALUE *argv, VALUE self) {
    VALUE vkey, vproto = Qnil;
    rb_scan_args(argc, argv, "11", &vkey, &vproto);
    StringValue(vkey);
    const char *proto = NULL;
    size_t proto_len = 0;
    if (!NIL_P(vproto)) {
        StringValue(vproto);
        proto = RSTRING_PTR(vproto);
        proto_len = (size_t)RSTRING_LEN(vproto);
    }
    coax_buf_t *buf = coax_ws_build_handshake_response(RSTRING_PTR(vkey), (size_t)RSTRING_LEN(vkey),
                                                       proto, proto_len);
    if (!buf) rb_raise(rb_eRuntimeError, "failed to build handshake response");
    VALUE str = rb_str_new((const char *)buf->data, (long)buf->len);
    coax_buf_unref(buf);
    return str;
}

static VALUE rb_ws_header_has_token(VALUE self, VALUE vhdr, VALUE vtok) {
    if (NIL_P(vhdr)) return Qfalse;
    StringValue(vhdr);
    const char *tok = StringValueCStr(vtok);
    bool ok = coax_ws_header_has_token(RSTRING_PTR(vhdr), (size_t)RSTRING_LEN(vhdr), tok);
    return ok ? Qtrue : Qfalse;
}

static VALUE rb_ws_select_protocol(VALUE self, VALUE vhdr) {
    if (NIL_P(vhdr)) return Qnil;
    StringValue(vhdr);
    const char *proto = NULL;
    size_t proto_len = 0;
    if (coax_ws_select_protocol(RSTRING_PTR(vhdr), (size_t)RSTRING_LEN(vhdr), &proto, &proto_len)) {
        return rb_usascii_str_new(proto, (long)proto_len);
    }
    return Qnil;
}

static VALUE rb_stampede_retry_after(VALUE self, VALUE vseed) {
    uint64_t seed = NUM2ULL(vseed);
    return UINT2NUM(coax_stampede_retry_after_sec(seed));
}

void Init_coax_ext(void) {
#ifdef HAVE_RB_EXT_RACTOR_SAFE
    rb_ext_ractor_safe(true);
#endif
    mCoax = rb_define_module("Coax");
    mNative = rb_define_module_under(mCoax, "Native");

    rb_define_singleton_method(mNative, "ws_accept_key", rb_ws_accept_key, 1);
    rb_define_singleton_method(mNative, "ws_handshake_response", rb_ws_handshake_response, -1);
    rb_define_singleton_method(mNative, "ws_header_has_token?", rb_ws_header_has_token, 2);
    rb_define_singleton_method(mNative, "ws_select_protocol", rb_ws_select_protocol, 1);
    rb_define_singleton_method(mNative, "stampede_retry_after", rb_stampede_retry_after, 1);

    cReactor = rb_define_class_under(mNative, "Reactor", rb_cObject);
    rb_define_alloc_func(cReactor, reactor_alloc);
    rb_define_method(cReactor, "initialize", rb_reactor_initialize, -1);
    rb_define_method(cReactor, "start", rb_reactor_start, 0);
    rb_define_method(cReactor, "stop", rb_reactor_stop, 0);
    rb_define_method(cReactor, "try_admit?", rb_reactor_try_admit, 0);
    rb_define_method(cReactor, "handshake_done", rb_reactor_handshake_done, 0);
    rb_define_method(cReactor, "take_connect_token?", rb_reactor_take_connect_token, 0);
    rb_define_method(cReactor, "take_subscribe_token?", rb_reactor_take_subscribe_token, 0);
    rb_define_method(cReactor, "add_fd", rb_reactor_add_fd, -1);
    rb_define_method(cReactor, "send_text", rb_reactor_send_text, 2);
    rb_define_method(cReactor, "close_conn", rb_reactor_close_conn, -1);
    rb_define_method(cReactor, "subscribe", rb_reactor_subscribe, 3);
    rb_define_method(cReactor, "unsubscribe", rb_reactor_unsubscribe, 3);
    rb_define_method(cReactor, "unsubscribe_identifier", rb_reactor_unsubscribe_ident, 2);
    rb_define_method(cReactor, "broadcast", rb_reactor_broadcast, 2);
    rb_define_method(cReactor, "drain", rb_reactor_drain, 1);
    rb_define_method(cReactor, "pop_event", rb_reactor_pop_event, -1);
    rb_define_method(cReactor, "stats", rb_reactor_stats, 0);

    id_message = rb_intern("message");
    id_close = rb_intern("close");
    id_stream_activated = rb_intern("stream_activated");
    id_stream_deactivated = rb_intern("stream_deactivated");
}
