#include "pubsub.h"
#include "ws.h"

#include <stdio.h>
#include <stdlib.h>
#include <string.h>

static inline uint64_t sip_rotl64(uint64_t x, int b) {
    return (x << b) | (x >> (64 - b));
}

#define SIPROUND do { \
    v0 += v1; v1 = sip_rotl64(v1, 13); v1 ^= v0; v0 = sip_rotl64(v0, 32); \
    v2 += v3; v3 = sip_rotl64(v3, 16); v3 ^= v2; \
    v0 += v3; v3 = sip_rotl64(v3, 21); v3 ^= v0; \
    v2 += v1; v1 = sip_rotl64(v1, 17); v1 ^= v2; v2 = sip_rotl64(v2, 32); \
} while (0)

static uint64_t coax_siphash24(const char *src, size_t len, uint64_t k0, uint64_t k1) {
    const uint8_t *in = (const uint8_t *)src;
    uint64_t v0 = 0x736f6d6570736575ULL ^ k0;
    uint64_t v1 = 0x646f72616e646f6dULL ^ k1;
    uint64_t v2 = 0x6c7967656e657261ULL ^ k0;
    uint64_t v3 = 0x7465646279746573ULL ^ k1;
    uint64_t b = ((uint64_t)len) << 56;

    const uint8_t *end = in + (len & ~(size_t)7);
    for (; in != end; in += 8) {
        uint64_t m = ((uint64_t)in[0])       | ((uint64_t)in[1] << 8)  |
                     ((uint64_t)in[2] << 16) | ((uint64_t)in[3] << 24) |
                     ((uint64_t)in[4] << 32) | ((uint64_t)in[5] << 40) |
                     ((uint64_t)in[6] << 48) | ((uint64_t)in[7] << 56);
        v3 ^= m;
        SIPROUND; SIPROUND;
        v0 ^= m;
    }

    switch (len & 7U) {
    case 7: b |= ((uint64_t)in[6]) << 48; /* fallthrough */
    case 6: b |= ((uint64_t)in[5]) << 40; /* fallthrough */
    case 5: b |= ((uint64_t)in[4]) << 32; /* fallthrough */
    case 4: b |= ((uint64_t)in[3]) << 24; /* fallthrough */
    case 3: b |= ((uint64_t)in[2]) << 16; /* fallthrough */
    case 2: b |= ((uint64_t)in[1]) << 8;  /* fallthrough */
    case 1: b |= ((uint64_t)in[0]); break;
    case 0: break;
    }

    v3 ^= b;
    SIPROUND; SIPROUND;
    v0 ^= b;
    v2 ^= 0xff;
    SIPROUND; SIPROUND; SIPROUND; SIPROUND;
    return v0 ^ v1 ^ v2 ^ v3;
}

static bool pubsub_seed_hash(coax_pubsub_t *ps) {
    uint64_t keys[2] = {0, 0};
    if (!coax_random_bytes(keys, sizeof(keys))) {
        return false;
    }
    ps->hash_k0 = keys[0];
    ps->hash_k1 = keys[1];
    return true;
}

static uint64_t pubsub_hash(const coax_pubsub_t *ps, const char *s, size_t len) {
    return coax_siphash24(s, len, ps->hash_k0, ps->hash_k1);
}

/* JSON-escape a string for embedding inside "..." */
static char *json_escape_string(const char *src, size_t len, uint32_t *out_len) {
    /* Worst case: every byte becomes \u00XX (6x) */
    size_t cap = len * 2 + 16;
    char *dst = (char *)malloc(cap);
    if (!dst) return NULL;
    size_t o = 0;
    for (size_t i = 0; i < len; i++) {
        unsigned char ch = (unsigned char)src[i];
        if (o + 8 > cap) {
            cap *= 2;
            char *nd = (char *)realloc(dst, cap);
            if (!nd) {
                free(dst);
                return NULL;
            }
            dst = nd;
        }
        switch (ch) {
        case '"':  dst[o++] = '\\'; dst[o++] = '"';  break;
        case '\\': dst[o++] = '\\'; dst[o++] = '\\'; break;
        case '\b': dst[o++] = '\\'; dst[o++] = 'b';  break;
        case '\f': dst[o++] = '\\'; dst[o++] = 'f';  break;
        case '\n': dst[o++] = '\\'; dst[o++] = 'n';  break;
        case '\r': dst[o++] = '\\'; dst[o++] = 'r';  break;
        case '\t': dst[o++] = '\\'; dst[o++] = 't';  break;
        default:
            if (ch < 0x20) {
                o += (size_t)snprintf(dst + o, 7, "\\u%04x", ch);
            } else {
                dst[o++] = (char)ch;
            }
            break;
        }
    }
    dst[o] = '\0';
    *out_len = (uint32_t)o;
    return dst;
}

int coax_pubsub_init(coax_pubsub_t *ps) {
    memset(ps, 0, sizeof(*ps));
    if (!pubsub_seed_hash(ps)) {
        return -1;
    }
    ps->ident_bucket_count = 1024;
    ps->ident_buckets = (coax_ident_entry_t **)calloc(ps->ident_bucket_count, sizeof(coax_ident_entry_t *));
    ps->stream_bucket_count = 2048;
    ps->stream_buckets = (coax_stream_entry_t **)calloc(ps->stream_bucket_count, sizeof(coax_stream_entry_t *));
    ps->ident_next_id = 1;
    ps->stream_next_id = 1;
    if (!ps->ident_buckets || !ps->stream_buckets) {
        coax_pubsub_destroy(ps);
        return -1;
    }
    return 0;
}

void coax_pubsub_destroy(coax_pubsub_t *ps) {
    if (ps->ident_buckets) {
        for (uint32_t i = 0; i < ps->ident_bucket_count; i++) {
            coax_ident_entry_t *e = ps->ident_buckets[i];
            while (e) {
                coax_ident_entry_t *next = e->hash_next;
                free(e->raw);
                free(e->escaped);
                free(e);
                e = next;
            }
        }
        free(ps->ident_buckets);
    }
    free(ps->ident_by_id);
    free(ps->ident_free_ids);

    if (ps->stream_buckets) {
        for (uint32_t i = 0; i < ps->stream_bucket_count; i++) {
            coax_stream_entry_t *s = ps->stream_buckets[i];
            while (s) {
                coax_stream_entry_t *next = s->hash_next;
                coax_ident_group_t *g = s->groups;
                while (g) {
                    coax_ident_group_t *gn = g->next;
                    free(g->conns);
                    free(g);
                    g = gn;
                }
                free(s->name);
                free(s);
                s = next;
            }
        }
        free(ps->stream_buckets);
    }
    free(ps->stream_by_id);
    free(ps->stream_free_ids);
    memset(ps, 0, sizeof(*ps));
}

static void ident_maybe_rehash(coax_pubsub_t *ps) {
    if (ps->ident_count <= ps->ident_bucket_count * 2U) return;
    if (ps->ident_bucket_count >= (1U << 24)) return;
    uint32_t new_cnt = ps->ident_bucket_count * 2U;
    coax_ident_entry_t **nb = (coax_ident_entry_t **)calloc(new_cnt, sizeof(coax_ident_entry_t *));
    if (!nb) return;
    for (uint32_t i = 0; i < ps->ident_bucket_count; i++) {
        coax_ident_entry_t *e = ps->ident_buckets[i];
        while (e) {
            coax_ident_entry_t *next = e->hash_next;
            uint32_t b = (uint32_t)(e->hash & (new_cnt - 1));
            e->hash_next = nb[b];
            nb[b] = e;
            e = next;
        }
    }
    free(ps->ident_buckets);
    ps->ident_buckets = nb;
    ps->ident_bucket_count = new_cnt;
}

static coax_ident_entry_t *ident_intern(coax_pubsub_t *ps, const char *raw, size_t len) {
    uint64_t h = pubsub_hash(ps, raw, len);
    uint32_t b = (uint32_t)(h & (ps->ident_bucket_count - 1));
    for (coax_ident_entry_t *e = ps->ident_buckets[b]; e; e = e->hash_next) {
        if (e->hash == h && e->raw_len == len && memcmp(e->raw, raw, len) == 0) {
            e->refcnt++;
            return e;
        }
    }

    coax_ident_entry_t *e = (coax_ident_entry_t *)calloc(1, sizeof(*e));
    if (!e) return NULL;
    e->raw = (char *)malloc(len + 1);
    if (!e->raw) { free(e); return NULL; }
    memcpy(e->raw, raw, len);
    e->raw[len] = '\0';
    e->raw_len = (uint32_t)len;
    e->escaped = json_escape_string(raw, len, &e->escaped_len);
    if (!e->escaped) { free(e->raw); free(e); return NULL; }
    e->hash = h;
    e->refcnt = 1;
    if (ps->ident_free_count > 0) {
        e->id = ps->ident_free_ids[--ps->ident_free_count];
    } else {
        e->id = ps->ident_next_id++;
    }

    if (e->id >= ps->ident_id_cap) {
        uint32_t new_cap = ps->ident_id_cap ? ps->ident_id_cap * 2 : 256;
        while (new_cap <= e->id) new_cap *= 2;
        coax_ident_entry_t **arr = (coax_ident_entry_t **)realloc(
            ps->ident_by_id, (size_t)new_cap * sizeof(coax_ident_entry_t *));
        if (!arr) { free(e->escaped); free(e->raw); free(e); return NULL; }
        memset(arr + ps->ident_id_cap, 0, (size_t)(new_cap - ps->ident_id_cap) * sizeof(coax_ident_entry_t *));
        ps->ident_by_id = arr;
        ps->ident_id_cap = new_cap;
    }

    ps->ident_by_id[e->id] = e;
    e->hash_next = ps->ident_buckets[b];
    ps->ident_buckets[b] = e;
    ps->ident_count++;
    ident_maybe_rehash(ps);
    return e;
}

static coax_ident_entry_t *ident_find(coax_pubsub_t *ps, const char *raw, size_t len) {
    uint64_t h = pubsub_hash(ps, raw, len);
    uint32_t b = (uint32_t)(h & (ps->ident_bucket_count - 1));
    for (coax_ident_entry_t *e = ps->ident_buckets[b]; e; e = e->hash_next) {
        if (e->hash == h && e->raw_len == len && memcmp(e->raw, raw, len) == 0) {
            return e;
        }
    }
    return NULL;
}

static void ident_release(coax_pubsub_t *ps, uint32_t ident_id) {
    if (ident_id == 0 || ident_id >= ps->ident_id_cap) return;
    coax_ident_entry_t *e = ps->ident_by_id[ident_id];
    if (!e) return;
    if (--e->refcnt > 0) return;

    uint32_t b = (uint32_t)(e->hash & (ps->ident_bucket_count - 1));
    coax_ident_entry_t **pp = &ps->ident_buckets[b];
    while (*pp) {
        if (*pp == e) {
            *pp = e->hash_next;
            break;
        }
        pp = &(*pp)->hash_next;
    }
    ps->ident_by_id[ident_id] = NULL;
    ps->ident_count--;
    if (ps->ident_free_count == ps->ident_free_cap) {
        uint32_t new_cap = ps->ident_free_cap ? ps->ident_free_cap * 2 : 128;
        uint32_t *nf = (uint32_t *)realloc(ps->ident_free_ids, (size_t)new_cap * sizeof(uint32_t));
        if (nf) {
            ps->ident_free_ids = nf;
            ps->ident_free_cap = new_cap;
        }
    }
    if (ps->ident_free_count < ps->ident_free_cap) {
        ps->ident_free_ids[ps->ident_free_count++] = ident_id;
    }
    free(e->raw);
    free(e->escaped);
    free(e);
}

static void stream_maybe_rehash(coax_pubsub_t *ps) {
    if (ps->stream_count <= ps->stream_bucket_count * 2U) return;
    if (ps->stream_bucket_count >= (1U << 24)) return;
    uint32_t new_cnt = ps->stream_bucket_count * 2U;
    coax_stream_entry_t **nb = (coax_stream_entry_t **)calloc(new_cnt, sizeof(coax_stream_entry_t *));
    if (!nb) return;
    for (uint32_t i = 0; i < ps->stream_bucket_count; i++) {
        coax_stream_entry_t *s = ps->stream_buckets[i];
        while (s) {
            coax_stream_entry_t *next = s->hash_next;
            uint32_t b = (uint32_t)(s->hash & (new_cnt - 1));
            s->hash_next = nb[b];
            nb[b] = s;
            s = next;
        }
    }
    free(ps->stream_buckets);
    ps->stream_buckets = nb;
    ps->stream_bucket_count = new_cnt;
}

static coax_stream_entry_t *stream_find(coax_pubsub_t *ps, const char *name, size_t len) {
    uint64_t h = pubsub_hash(ps, name, len);
    uint32_t b = (uint32_t)(h & (ps->stream_bucket_count - 1));
    for (coax_stream_entry_t *s = ps->stream_buckets[b]; s; s = s->hash_next) {
        if (s->hash == h && s->name_len == len && memcmp(s->name, name, len) == 0) {
            return s;
        }
    }
    return NULL;
}

static coax_stream_entry_t *stream_get_or_create(coax_pubsub_t *ps, const char *name, size_t len, bool *created) {
    coax_stream_entry_t *s = stream_find(ps, name, len);
    if (s) {
        if (created) *created = false;
        return s;
    }
    s = (coax_stream_entry_t *)calloc(1, sizeof(*s));
    if (!s) return NULL;
    s->name = (char *)malloc(len + 1);
    if (!s->name) { free(s); return NULL; }
    memcpy(s->name, name, len);
    s->name[len] = '\0';
    s->name_len = (uint32_t)len;
    s->hash = pubsub_hash(ps, name, len);
    if (ps->stream_free_count > 0) {
        s->id = ps->stream_free_ids[--ps->stream_free_count];
    } else {
        s->id = ps->stream_next_id++;
    }

    if (s->id >= ps->stream_id_cap) {
        uint32_t new_cap = ps->stream_id_cap ? ps->stream_id_cap * 2 : 256;
        while (new_cap <= s->id) new_cap *= 2;
        coax_stream_entry_t **arr = (coax_stream_entry_t **)realloc(
            ps->stream_by_id, (size_t)new_cap * sizeof(coax_stream_entry_t *));
        if (!arr) { free(s->name); free(s); return NULL; }
        memset(arr + ps->stream_id_cap, 0, (size_t)(new_cap - ps->stream_id_cap) * sizeof(coax_stream_entry_t *));
        ps->stream_by_id = arr;
        ps->stream_id_cap = new_cap;
    }

    uint32_t b = (uint32_t)(s->hash & (ps->stream_bucket_count - 1));
    ps->stream_by_id[s->id] = s;
    s->hash_next = ps->stream_buckets[b];
    ps->stream_buckets[b] = s;
    ps->stream_count++;
    stream_maybe_rehash(ps);
    if (created) *created = true;
    return s;
}

static void stream_remove_if_empty(coax_pubsub_t *ps, coax_stream_entry_t *s,
                                   coax_stream_empty_fn on_empty, void *ctx) {
    if (!s || s->total_subs > 0) return;

    if (on_empty) {
        on_empty(s->name, s->name_len, ctx);
    }

    uint32_t b = (uint32_t)(s->hash & (ps->stream_bucket_count - 1));
    coax_stream_entry_t **pp = &ps->stream_buckets[b];
    while (*pp) {
        if (*pp == s) {
            *pp = s->hash_next;
            break;
        }
        pp = &(*pp)->hash_next;
    }
    if (s->id < ps->stream_id_cap) {
        ps->stream_by_id[s->id] = NULL;
    }
    if (ps->stream_free_count == ps->stream_free_cap) {
        uint32_t new_cap = ps->stream_free_cap ? ps->stream_free_cap * 2 : 128;
        uint32_t *nf = (uint32_t *)realloc(ps->stream_free_ids, (size_t)new_cap * sizeof(uint32_t));
        if (nf) {
            ps->stream_free_ids = nf;
            ps->stream_free_cap = new_cap;
        }
    }
    if (ps->stream_free_count < ps->stream_free_cap) {
        ps->stream_free_ids[ps->stream_free_count++] = s->id;
    }
    ps->stream_count--;
    free(s->name);
    free(s);
}

bool coax_pubsub_subscribe(coax_pubsub_t *ps, coax_conn_t *c,
                           const char *stream, size_t stream_len,
                           const char *ident, size_t ident_len,
                           bool *out_stream_activated) {
    if (out_stream_activated) *out_stream_activated = false;
    if (!c || !stream || stream_len == 0 || stream_len > COAX_MAX_STREAM_LEN ||
        !ident || ident_len == 0 || ident_len > COAX_MAX_IDENT_LEN) {
        return false;
    }

    bool created = false;
    coax_stream_entry_t *s = stream_get_or_create(ps, stream, stream_len, &created);
    if (!s) return false;

    coax_ident_entry_t *ie = ident_intern(ps, ident, ident_len);
    if (!ie) {
        if (created) stream_remove_if_empty(ps, s, NULL, NULL);
        return false;
    }

    /* O(1) duplicate check on the connection's own subscription list, plus cap
     * distinct identifiers per connection on the same stream to bound fan-out amplification. */
    uint32_t same_stream_count = 0;
    for (uint16_t i = 0; i < c->sub_count; i++) {
        if (c->subs[i].stream_id == s->id) {
            if (c->subs[i].ident_id == ie->id) {
                ident_release(ps, ie->id); /* Undo extra ref */
                return true;
            }
            same_stream_count++;
        }
    }
    if (same_stream_count >= COAX_MAX_IDENTS_PER_STREAM_PER_CONN) {
        ident_release(ps, ie->id);
        if (created) stream_remove_if_empty(ps, s, NULL, NULL);
        return false;
    }

    coax_ident_group_t *g = s->groups;
    while (g && g->ident_id != ie->id) g = g->next;

    bool group_created = false;
    if (!g) {
        g = (coax_ident_group_t *)calloc(1, sizeof(*g));
        if (!g) {
            ident_release(ps, ie->id);
            if (created) stream_remove_if_empty(ps, s, NULL, NULL);
            return false;
        }
        g->ident_id = ie->id;
        g->next = s->groups;
        s->groups = g;
        group_created = true;
    }

    if (g->count == g->cap) {
        uint32_t new_cap = g->cap ? g->cap * 2 : 8;
        coax_conn_t **nc = (coax_conn_t **)realloc(g->conns, (size_t)new_cap * sizeof(coax_conn_t *));
        if (!nc) {
            if (group_created) {
                s->groups = g->next;
                free(g->conns);
                free(g);
            }
            ident_release(ps, ie->id);
            if (created) stream_remove_if_empty(ps, s, NULL, NULL);
            return false;
        }
        g->conns = nc;
        g->cap = new_cap;
    }

    if (!coax_conn_add_sub(c, s->id, ie->id, ps->max_subs_per_conn)) {
        if (group_created) {
            s->groups = g->next;
            free(g->conns);
            free(g);
        }
        ident_release(ps, ie->id);
        if (created) stream_remove_if_empty(ps, s, NULL, NULL);
        return false;
    }

    uint32_t idx = g->count++;
    g->conns[idx] = c;
    coax_conn_sub_t *sub = coax_conn_find_sub(c, s->id, ie->id);
    if (sub) sub->group_idx = idx;

    bool was_empty = (s->total_subs == 0);
    s->total_subs++;
    ps->total_subscriptions++;
    if (out_stream_activated && was_empty) {
        *out_stream_activated = true;
    }
    return true;
}

static bool remove_conn_from_stream_group(coax_pubsub_t *ps, coax_stream_entry_t *s,
                                          uint32_t ident_id, coax_conn_t *c, uint32_t hint_idx) {
    coax_ident_group_t **gp = &s->groups;
    while (*gp) {
        coax_ident_group_t *g = *gp;
        if (g->ident_id == ident_id) {
            uint32_t idx = g->count;
            if (hint_idx < g->count && g->conns[hint_idx] == c) {
                idx = hint_idx;
            } else {
                for (uint32_t i = 0; i < g->count; i++) {
                    if (g->conns[i] == c) {
                        idx = i;
                        break;
                    }
                }
            }
            if (idx >= g->count) return false;

            uint32_t last = g->count - 1;
            if (idx != last) {
                coax_conn_t *moved = g->conns[last];
                g->conns[idx] = moved;
                coax_conn_sub_t *msub = coax_conn_find_sub(moved, s->id, ident_id);
                if (msub) msub->group_idx = idx;
            }
            g->count--;
            s->total_subs--;
            if (ps->total_subscriptions > 0) ps->total_subscriptions--;
            ident_release(ps, ident_id);
            if (g->count == 0) {
                *gp = g->next;
                free(g->conns);
                free(g);
            }
            return true;
        }
        gp = &g->next;
    }
    return false;
}

bool coax_pubsub_unsubscribe(coax_pubsub_t *ps, coax_conn_t *c,
                             const char *stream, size_t stream_len,
                             const char *ident, size_t ident_len,
                             bool *out_stream_deactivated) {
    if (out_stream_deactivated) *out_stream_deactivated = false;
    if (!c || !stream || !ident) return false;

    coax_stream_entry_t *s = stream_find(ps, stream, stream_len);
    coax_ident_entry_t *ie = ident_find(ps, ident, ident_len);
    if (!s || !ie) return false;

    uint32_t ident_id = ie->id;
    uint32_t stream_id = s->id;
    coax_conn_sub_t *sub = coax_conn_find_sub(c, stream_id, ident_id);
    if (!sub) return false;
    uint32_t hint_idx = sub->group_idx;

    if (!remove_conn_from_stream_group(ps, s, ident_id, c, hint_idx)) {
        return false;
    }
    coax_conn_remove_sub(c, stream_id, ident_id);
    if (s->total_subs == 0) {
        if (out_stream_deactivated) *out_stream_deactivated = true;
        stream_remove_if_empty(ps, s, NULL, NULL);
    }
    return true;
}

void coax_pubsub_unsubscribe_ident(coax_pubsub_t *ps, coax_conn_t *c,
                                   const char *ident, size_t ident_len,
                                   coax_stream_empty_fn on_empty, void *ctx) {
    if (!c || !ident) return;
    coax_ident_entry_t *ie = ident_find(ps, ident, ident_len);
    if (!ie) return;
    uint32_t target_ident = ie->id;

    uint16_t i = 0;
    while (i < c->sub_count) {
        if (c->subs[i].ident_id == target_ident) {
            uint32_t sid = c->subs[i].stream_id;
            uint32_t hint_idx = c->subs[i].group_idx;
            c->subs[i] = c->subs[c->sub_count - 1];
            c->sub_count--;
            if (sid < ps->stream_id_cap && ps->stream_by_id[sid]) {
                coax_stream_entry_t *s = ps->stream_by_id[sid];
                remove_conn_from_stream_group(ps, s, target_ident, c, hint_idx);
                stream_remove_if_empty(ps, s, on_empty, ctx);
            }
        } else {
            i++;
        }
    }
}

void coax_pubsub_unsubscribe_conn(coax_pubsub_t *ps, coax_conn_t *c,
                                  coax_stream_empty_fn on_empty, void *ctx) {
    if (!c) return;
    for (uint16_t i = 0; i < c->sub_count; i++) {
        uint32_t sid = c->subs[i].stream_id;
        uint32_t iid = c->subs[i].ident_id;
        uint32_t hint_idx = c->subs[i].group_idx;
        if (sid < ps->stream_id_cap && ps->stream_by_id[sid]) {
            coax_stream_entry_t *s = ps->stream_by_id[sid];
            remove_conn_from_stream_group(ps, s, iid, c, hint_idx);
            stream_remove_if_empty(ps, s, on_empty, ctx);
        }
    }
    c->sub_count = 0;
}

coax_buf_t *coax_pubsub_build_ac_frame(const char *escaped_ident, uint32_t escaped_len,
                                       const char *json_payload, size_t payload_len) {
    /* {"identifier":"<escaped_ident>","message":<json_payload>} */
    static const char p1[] = "{\"identifier\":\"";
    static const char p2[] = "\",\"message\":";
    static const char p3[] = "}";

    size_t total = (sizeof(p1) - 1) + escaped_len + (sizeof(p2) - 1) + payload_len + (sizeof(p3) - 1);
    if (total > 0x7FFFFFFFU) return NULL;

    uint32_t hdr_len = (total < 126) ? 2U : (total <= 65535 ? 4U : 10U);
    coax_buf_t *buf = coax_buf_alloc(hdr_len + (uint32_t)total);
    if (!buf) return NULL;

    buf->data[0] = (uint8_t)(0x80U | COAX_WS_OP_TEXT);
    if (total < 126) {
        buf->data[1] = (uint8_t)total;
    } else if (total <= 65535) {
        buf->data[1] = 126;
        coax_write_be16(buf->data + 2, (uint16_t)total);
    } else {
        buf->data[1] = 127;
        coax_write_be64(buf->data + 2, (uint64_t)total);
    }

    uint8_t *dst = buf->data + hdr_len;
    memcpy(dst, p1, sizeof(p1) - 1); dst += sizeof(p1) - 1;
    memcpy(dst, escaped_ident, escaped_len); dst += escaped_len;
    memcpy(dst, p2, sizeof(p2) - 1); dst += sizeof(p2) - 1;
    memcpy(dst, json_payload, payload_len); dst += payload_len;
    memcpy(dst, p3, sizeof(p3) - 1);
    return buf;
}

uint32_t coax_pubsub_broadcast(coax_pubsub_t *ps,
                               const char *stream, size_t stream_len,
                               const char *json_payload, size_t payload_len,
                               coax_deliver_fn deliver, void *ctx) {
    if (!ps || !stream || !json_payload || !deliver) return 0;
    coax_stream_entry_t *s = stream_find(ps, stream, stream_len);
    if (!s || s->total_subs == 0) return 0;

    ps->total_broadcasts++;
    uint32_t delivered = 0;

    for (coax_ident_group_t *g = s->groups; g; g = g->next) {
        if (g->count == 0) continue;
        if (g->ident_id >= ps->ident_id_cap || !ps->ident_by_id[g->ident_id]) continue;
        coax_ident_entry_t *ie = ps->ident_by_id[g->ident_id];

        /* Build ONE WebSocket frame for ALL subscribers sharing this identifier! */
        coax_buf_t *frame = coax_pubsub_build_ac_frame(ie->escaped, ie->escaped_len,
                                                       json_payload, payload_len);
        if (!frame) continue;

        for (uint32_t i = 0; i < g->count; i++) {
            deliver(coax_conn_id(g->conns[i]), frame, ctx);
            delivered++;
        }
        coax_buf_unref(frame);
    }

    ps->total_fanout_deliveries += delivered;
    return delivered;
}
