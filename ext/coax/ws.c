#include "ws.h"

#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#include <ctype.h>

/* =========================================================================
 * Built-in SHA-1 (RFC 3174) & Base64 (RFC 4648) — zero OpenSSL dependency
 * ========================================================================= */

typedef struct {
    uint32_t state[5];
    uint64_t count;
    uint8_t buffer[64];
} coax_sha1_ctx_t;

static inline uint32_t rol32(uint32_t v, unsigned int bits) {
    return (v << bits) | (v >> (32 - bits));
}

static void sha1_transform(uint32_t state[5], const uint8_t block[64]) {
    uint32_t w[80];
    for (int i = 0; i < 16; i++) {
        w[i] = ((uint32_t)block[i * 4] << 24) |
               ((uint32_t)block[i * 4 + 1] << 16) |
               ((uint32_t)block[i * 4 + 2] << 8) |
               ((uint32_t)block[i * 4 + 3]);
    }
    for (int i = 16; i < 80; i++) {
        w[i] = rol32(w[i - 3] ^ w[i - 8] ^ w[i - 14] ^ w[i - 16], 1);
    }

    uint32_t a = state[0], b = state[1], c = state[2], d = state[3], e = state[4];
    for (int i = 0; i < 80; i++) {
        uint32_t f, k;
        if (i < 20) {
            f = (b & c) | ((~b) & d);
            k = 0x5A827999U;
        } else if (i < 40) {
            f = b ^ c ^ d;
            k = 0x6ED9EBA1U;
        } else if (i < 60) {
            f = (b & c) | (b & d) | (c & d);
            k = 0x8F1BBCDCU;
        } else {
            f = b ^ c ^ d;
            k = 0xCA62C1D6U;
        }
        uint32_t tmp = rol32(a, 5) + f + e + k + w[i];
        e = d;
        d = c;
        c = rol32(b, 30);
        b = a;
        a = tmp;
    }

    state[0] += a;
    state[1] += b;
    state[2] += c;
    state[3] += d;
    state[4] += e;
}

static void sha1_init(coax_sha1_ctx_t *ctx) {
    ctx->state[0] = 0x67452301U;
    ctx->state[1] = 0xEFCDAB89U;
    ctx->state[2] = 0x98BADCFEU;
    ctx->state[3] = 0x10325476U;
    ctx->state[4] = 0xC3D2E1F0U;
    ctx->count = 0;
}

static void sha1_update(coax_sha1_ctx_t *ctx, const uint8_t *data, size_t len) {
    size_t idx = (size_t)(ctx->count & 63U);
    ctx->count += len;

    if (idx > 0 && idx + len >= 64) {
        size_t take = 64 - idx;
        memcpy(ctx->buffer + idx, data, take);
        sha1_transform(ctx->state, ctx->buffer);
        data += take;
        len -= take;
        idx = 0;
    }
    while (len >= 64) {
        sha1_transform(ctx->state, data);
        data += 64;
        len -= 64;
    }
    if (len > 0) {
        memcpy(ctx->buffer + idx, data, len);
    }
}

static void sha1_final(coax_sha1_ctx_t *ctx, uint8_t digest[20]) {
    uint64_t bit_len = ctx->count * 8ULL;
    uint8_t pad = 0x80;
    sha1_update(ctx, &pad, 1);
    uint8_t zero = 0x00;
    while ((ctx->count & 63U) != 56U) {
        sha1_update(ctx, &zero, 1);
    }
    uint8_t len_be[8];
    coax_write_be64(len_be, bit_len);
    sha1_update(ctx, len_be, 8);

    for (int i = 0; i < 5; i++) {
        digest[i * 4]     = (uint8_t)(ctx->state[i] >> 24);
        digest[i * 4 + 1] = (uint8_t)(ctx->state[i] >> 16);
        digest[i * 4 + 2] = (uint8_t)(ctx->state[i] >> 8);
        digest[i * 4 + 3] = (uint8_t)(ctx->state[i]);
    }
}

static void base64_encode_20(const uint8_t in[20], char out[29]) {
    static const char tbl[] = "ABCDEFGHIJKLMNOPQRSTUVWXYZabcdefghijklmnopqrstuvwxyz0123456789+/";
    size_t o = 0;
    for (size_t i = 0; i < 20; i += 3) {
        uint32_t v = ((uint32_t)in[i] << 16);
        if (i + 1 < 20) v |= ((uint32_t)in[i + 1] << 8);
        if (i + 2 < 20) v |= (uint32_t)in[i + 2];

        out[o++] = tbl[(v >> 18) & 0x3F];
        out[o++] = tbl[(v >> 12) & 0x3F];
        out[o++] = (i + 1 < 20) ? tbl[(v >> 6) & 0x3F] : '=';
        out[o++] = (i + 2 < 20) ? tbl[v & 0x3F] : '=';
    }
    out[28] = '\0';
}

void coax_ws_accept_key(const char *client_key, size_t key_len, char out_b64[29]) {
    static const char guid[] = "258EAFA5-E914-47DA-95CA-C5AB0DC85B11";
    coax_sha1_ctx_t ctx;
    sha1_init(&ctx);
    sha1_update(&ctx, (const uint8_t *)client_key, key_len);
    sha1_update(&ctx, (const uint8_t *)guid, sizeof(guid) - 1);
    uint8_t digest[20];
    sha1_final(&ctx, digest);
    base64_encode_20(digest, out_b64);
}

coax_buf_t *coax_ws_build_handshake_response(const char *client_key, size_t key_len,
                                             const char *protocol, size_t proto_len) {
    char accept[29];
    coax_ws_accept_key(client_key, key_len, accept);

    if (protocol && proto_len > 0) {
        if (proto_len >= 128) return NULL;
        for (size_t i = 0; i < proto_len; i++) {
            unsigned char ch = (unsigned char)protocol[i];
            if (ch < 0x21 || ch > 0x7E || ch == ',' || ch == ';') return NULL;
        }
    }

    char resp[512];
    int n;
    if (protocol && proto_len > 0) {
        n = snprintf(resp, sizeof(resp),
                     "HTTP/1.1 101 Switching Protocols\r\n"
                     "Upgrade: websocket\r\n"
                     "Connection: Upgrade\r\n"
                     "Sec-WebSocket-Accept: %s\r\n"
                     "Sec-WebSocket-Protocol: %.*s\r\n"
                     "\r\n",
                     accept, (int)proto_len, protocol);
    } else {
        n = snprintf(resp, sizeof(resp),
                     "HTTP/1.1 101 Switching Protocols\r\n"
                     "Upgrade: websocket\r\n"
                     "Connection: Upgrade\r\n"
                     "Sec-WebSocket-Accept: %s\r\n"
                     "\r\n",
                     accept);
    }
    if (n <= 0 || (size_t)n >= sizeof(resp)) return NULL;
    return coax_buf_from_bytes(resp, (uint32_t)n);
}

static bool ascii_ieq(const char *a, size_t a_len, const char *b, size_t b_len) {
    if (a_len != b_len) return false;
    for (size_t i = 0; i < a_len; i++) {
        if (tolower((unsigned char)a[i]) != tolower((unsigned char)b[i])) return false;
    }
    return true;
}

bool coax_ws_header_has_token(const char *header, size_t len, const char *token) {
    if (!header || !token) return false;
    size_t tok_len = strlen(token);
    size_t i = 0;
    while (i < len) {
        while (i < len && (header[i] == ' ' || header[i] == '\t' || header[i] == ',')) i++;
        size_t start = i;
        while (i < len && header[i] != ',') i++;
        size_t end = i;
        while (end > start && (header[end - 1] == ' ' || header[end - 1] == '\t')) end--;
        if (ascii_ieq(header + start, end - start, token, tok_len)) return true;
    }
    return false;
}

bool coax_ws_select_protocol(const char *header, size_t len,
                             const char **out_proto, size_t *out_len) {
    static const char ac_v1[] = "actioncable-v1-json";
    if (!header || len == 0) {
        *out_proto = NULL;
        *out_len = 0;
        return false;
    }
    if (coax_ws_header_has_token(header, len, ac_v1)) {
        *out_proto = ac_v1;
        *out_len = sizeof(ac_v1) - 1;
        return true;
    }
    *out_proto = NULL;
    *out_len = 0;
    return false;
}

/* =========================================================================
 * Alignment-Safe 64-bit XOR Unmasking
 * ========================================================================= */

void coax_ws_unmask(uint8_t *data, size_t len, const uint8_t mask[4], uint64_t offset) {
    size_t i = 0;
    /* Align to offset % 4 == 0 so mask64 pattern is consistent */
    while (i < len && ((offset + i) & 3U) != 0) {
        data[i] ^= mask[(offset + i) & 3U];
        i++;
    }
    if (len - i >= 8) {
        uint8_t m8[8] = { mask[0], mask[1], mask[2], mask[3],
                          mask[0], mask[1], mask[2], mask[3] };
        uint64_t mask64;
        memcpy(&mask64, m8, 8);
        while (len - i >= 8) {
            uint64_t chunk;
            memcpy(&chunk, data + i, 8);
            chunk ^= mask64;
            memcpy(data + i, &chunk, 8);
            i += 8;
        }
    }
    while (i < len) {
        data[i] ^= mask[(offset + i) & 3U];
        i++;
    }
}

/* =========================================================================
 * Incremental UTF-8 DFA Validator (Bjoern Hoehrmann, MIT license)
 * ========================================================================= */

#define UTF8_ACCEPT 0
#define UTF8_REJECT 12

static const uint8_t utf8d[] = {
    0,0,0,0,0,0,0,0,0,0,0,0,0,0,0,0, 0,0,0,0,0,0,0,0,0,0,0,0,0,0,0,0,
    0,0,0,0,0,0,0,0,0,0,0,0,0,0,0,0, 0,0,0,0,0,0,0,0,0,0,0,0,0,0,0,0,
    0,0,0,0,0,0,0,0,0,0,0,0,0,0,0,0, 0,0,0,0,0,0,0,0,0,0,0,0,0,0,0,0,
    0,0,0,0,0,0,0,0,0,0,0,0,0,0,0,0, 0,0,0,0,0,0,0,0,0,0,0,0,0,0,0,0,
    1,1,1,1,1,1,1,1,1,1,1,1,1,1,1,1, 9,9,9,9,9,9,9,9,9,9,9,9,9,9,9,9,
    7,7,7,7,7,7,7,7,7,7,7,7,7,7,7,7, 7,7,7,7,7,7,7,7,7,7,7,7,7,7,7,7,
    8,8,2,2,2,2,2,2,2,2,2,2,2,2,2,2, 2,2,2,2,2,2,2,2,2,2,2,2,2,2,2,2,
    10,3,3,3,3,3,3,3,3,3,3,3,3,4,3,3, 11,6,6,6,5,8,8,8,8,8,8,8,8,8,8,8,

    0,12,24,36,60,96,84,12,12,12,48,72, 12,12,12,12,12,12,12,12,12,12,12,12,
    12, 0,12,12,12,12,12, 0,12, 0,12,12, 12,24,12,12,12,12,12,24,12,24,12,12,
    12,12,12,12,12,12,12,24,12,12,12,12, 12,24,12,12,12,12,12,12,12,24,12,12,
    12,12,12,12,12,12,12,36,12,36,12,12, 12,36,12,12,12,12,12,36,12,36,12,12,
    12,36,12,12,12,12,12,12,12,12,12,12
};

static inline uint32_t utf8_step(uint32_t state, uint8_t byte) {
    uint32_t type = utf8d[byte];
    return utf8d[256 + state + type];
}

static uint32_t utf8_feed(uint32_t state, const uint8_t *data, size_t len) {
    for (size_t i = 0; i < len; i++) {
        state = utf8_step(state, data[i]);
        if (state == UTF8_REJECT) return UTF8_REJECT;
    }
    return state;
}

bool coax_utf8_validate(const uint8_t *data, size_t len) {
    return utf8_feed(UTF8_ACCEPT, data, len) == UTF8_ACCEPT;
}

/* =========================================================================
 * Incremental RFC 6455 Frame Parser
 * ========================================================================= */

void coax_ws_parser_init(coax_ws_parser_t *p, uint32_t max_frame_size) {
    memset(p, 0, sizeof(*p));
    p->max_frame_size = max_frame_size > 0 ? max_frame_size : COAX_WS_DEFAULT_MAX_FRAME;
    p->state = COAX_WSP_HDR0;
}

void coax_ws_parser_destroy(coax_ws_parser_t *p) {
    free(p->msg_buf);
    p->msg_buf = NULL;
    p->msg_len = 0;
    p->msg_cap = 0;
    p->state = COAX_WSP_CLOSED;
}

static bool ws_ensure_msg_cap(coax_ws_parser_t *p, size_t needed) {
    if (needed > p->max_frame_size) return false;
    if (needed <= p->msg_cap) return true;
    size_t new_cap = p->msg_cap ? p->msg_cap : 256;
    while (new_cap < needed) {
        if (new_cap > (size_t)p->max_frame_size / 2) {
            new_cap = p->max_frame_size;
            break;
        }
        new_cap *= 2;
    }
    if (new_cap > p->max_frame_size) new_cap = p->max_frame_size;
    uint8_t *nb = (uint8_t *)realloc(p->msg_buf, new_cap);
    if (!nb) return false;
    p->msg_buf = nb;
    p->msg_cap = new_cap;
    return true;
}

static void ws_release_msg_buf(coax_ws_parser_t *p) {
    /* Free buffer after message completes -> 0 bytes idle read memory! */
    free(p->msg_buf);
    p->msg_buf = NULL;
    p->msg_len = 0;
    p->msg_cap = 0;
}

static bool ws_is_control(uint8_t op) {
    return (op & 0x08U) != 0;
}

static coax_ws_err_t ws_finish_frame(coax_ws_parser_t *p, const coax_ws_callbacks_t *cb, void *ctx) {
    uint8_t op = p->opcode;

    if (ws_is_control(op)) {
        if (op == COAX_WS_OP_PING) {
            if (cb && cb->on_ping) cb->on_ping(ctx, p->ctrl_buf, p->ctrl_len);
        } else if (op == COAX_WS_OP_PONG) {
            if (cb && cb->on_pong) cb->on_pong(ctx, p->ctrl_buf, p->ctrl_len);
        } else if (op == COAX_WS_OP_CLOSE) {
            uint16_t code = 1005;
            const uint8_t *reason = NULL;
            size_t reason_len = 0;
            if (p->ctrl_len == 1) {
                return COAX_WS_ERR_PROTOCOL;
            }
            if (p->ctrl_len >= 2) {
                code = coax_read_be16(p->ctrl_buf);
                /* RFC 6455 §7.4.1 invalid/reserved close codes */
                if (code < 1000 || code == 1004 || code == 1005 || code == 1006 || code == 1015 ||
                    (code >= 1016 && code <= 2999) || code >= 5000) {
                    return COAX_WS_ERR_PROTOCOL;
                }
                reason = p->ctrl_buf + 2;
                reason_len = (size_t)(p->ctrl_len - 2);
                if (reason_len > 0 && !coax_utf8_validate(reason, reason_len)) {
                    return COAX_WS_ERR_UTF8;
                }
            }
            if (cb && cb->on_close) cb->on_close(ctx, code, reason, reason_len);
        }
        if (p->state == COAX_WSP_CLOSED) return COAX_WS_OK;
        p->ctrl_len = 0;
        p->state = COAX_WSP_HDR0;
        return COAX_WS_OK;
    }

    /* Data frame */
    if (p->fin) {
        uint8_t msg_op = p->frag_opcode ? p->frag_opcode : op;
        if (msg_op == COAX_WS_OP_TEXT && p->utf8_state != UTF8_ACCEPT) {
            ws_release_msg_buf(p);
            return COAX_WS_ERR_UTF8;
        }
        if (cb && cb->on_message) {
            cb->on_message(ctx, msg_op, p->msg_buf, p->msg_len);
        }
        if (p->state == COAX_WSP_CLOSED) return COAX_WS_OK;
        ws_release_msg_buf(p);
        p->frag_opcode = 0;
        p->utf8_state = UTF8_ACCEPT;
    } else {
        if (p->frag_opcode == 0) {
            p->frag_opcode = op;
        }
    }

    p->state = COAX_WSP_HDR0;
    return COAX_WS_OK;
}

coax_ws_err_t coax_ws_parser_feed(coax_ws_parser_t *p, const uint8_t *data, size_t len,
                                  const coax_ws_callbacks_t *cb, void *ctx) {
    size_t i = 0;
    while (i < len) {
        if (p->state == COAX_WSP_CLOSED) return COAX_WS_OK;
        switch ((coax_ws_state_t)p->state) {
        case COAX_WSP_HDR0: {
            uint8_t b = data[i++];
            if (b & 0x70U) return COAX_WS_ERR_PROTOCOL; /* RSV1-3 must be 0 */
            p->fin = (b & 0x80U) ? 1 : 0;
            p->opcode = b & 0x0FU;

            /* Validate opcode */
            switch (p->opcode) {
            case COAX_WS_OP_CONT:
                if (p->frag_opcode == 0) return COAX_WS_ERR_PROTOCOL;
                break;
            case COAX_WS_OP_TEXT:
            case COAX_WS_OP_BINARY:
                if (p->frag_opcode != 0) return COAX_WS_ERR_PROTOCOL;
                p->utf8_state = UTF8_ACCEPT;
                break;
            case COAX_WS_OP_CLOSE:
            case COAX_WS_OP_PING:
            case COAX_WS_OP_PONG:
                if (!p->fin) return COAX_WS_ERR_PROTOCOL; /* Control frames cannot fragment */
                p->ctrl_len = 0;
                break;
            default:
                return COAX_WS_ERR_PROTOCOL;
            }
            p->state = COAX_WSP_HDR1;
            break;
        }
        case COAX_WSP_HDR1: {
            uint8_t b = data[i++];
            p->masked = (b & 0x80U) ? 1 : 0;
            if (!p->masked) return COAX_WS_ERR_PROTOCOL; /* RFC 6455 §5.1: client MUST mask */
            uint8_t plen = b & 0x7FU;
            if (ws_is_control(p->opcode) && plen > 125) return COAX_WS_ERR_PROTOCOL;

            p->payload_read = 0;
            p->hdr_pos = 0;
            if (plen < 126) {
                p->payload_len = plen;
                p->state = COAX_WSP_MASK;
            } else if (plen == 126) {
                p->state = COAX_WSP_LEN16;
            } else {
                p->state = COAX_WSP_LEN64;
            }
            break;
        }
        case COAX_WSP_LEN16: {
            p->hdr_tmp[p->hdr_pos++] = data[i++];
            if (p->hdr_pos == 2) {
                p->payload_len = coax_read_be16(p->hdr_tmp);
                if (p->payload_len < 126) return COAX_WS_ERR_PROTOCOL; /* RFC 6455 §5.2 minimal length */
                if (p->payload_len > p->max_frame_size ||
                    p->msg_len > p->max_frame_size ||
                    p->payload_len > (uint64_t)(p->max_frame_size - p->msg_len)) {
                    return COAX_WS_ERR_TOO_LARGE;
                }
                p->hdr_pos = 0;
                p->state = COAX_WSP_MASK;
            }
            break;
        }
        case COAX_WSP_LEN64: {
            p->hdr_tmp[p->hdr_pos++] = data[i++];
            if (p->hdr_pos == 8) {
                if (p->hdr_tmp[0] & 0x80U) return COAX_WS_ERR_PROTOCOL; /* MSB must be 0 */
                p->payload_len = coax_read_be64(p->hdr_tmp);
                if (p->payload_len <= 65535) return COAX_WS_ERR_PROTOCOL; /* RFC 6455 §5.2 minimal length */
                if (p->payload_len > p->max_frame_size ||
                    p->msg_len > p->max_frame_size ||
                    p->payload_len > (uint64_t)(p->max_frame_size - p->msg_len)) {
                    return COAX_WS_ERR_TOO_LARGE;
                }
                p->hdr_pos = 0;
                p->state = COAX_WSP_MASK;
            }
            break;
        }
        case COAX_WSP_MASK: {
            p->mask[p->hdr_pos++] = data[i++];
            if (p->hdr_pos == 4) {
                p->hdr_pos = 0;
                if (p->payload_len == 0) {
                    coax_ws_err_t err = ws_finish_frame(p, cb, ctx);
                    if (err != COAX_WS_OK) return err;
                } else {
                    if (!ws_is_control(p->opcode)) {
                        if (p->payload_len > p->max_frame_size ||
                            p->msg_len > p->max_frame_size ||
                            p->payload_len > (uint64_t)(p->max_frame_size - p->msg_len)) {
                            return COAX_WS_ERR_TOO_LARGE;
                        }
                    }
                    p->state = COAX_WSP_PAYLOAD;
                }
            }
            break;
        }
        case COAX_WSP_PAYLOAD: {
            uint64_t rem = p->payload_len - p->payload_read;
            size_t take = len - i;
            if ((uint64_t)take > rem) take = (size_t)rem;

            if (ws_is_control(p->opcode)) {
                memcpy(p->ctrl_buf + p->ctrl_len, data + i, take);
                coax_ws_unmask(p->ctrl_buf + p->ctrl_len, take, p->mask, p->payload_read);
                p->ctrl_len += (uint8_t)take;
            } else {
                if (!ws_ensure_msg_cap(p, p->msg_len + take)) return COAX_WS_ERR_TOO_LARGE;
                uint8_t *dst = p->msg_buf + p->msg_len;
                memcpy(dst, data + i, take);
                coax_ws_unmask(dst, take, p->mask, p->payload_read);
                uint8_t eff_op = p->frag_opcode ? p->frag_opcode : p->opcode;
                if (eff_op == COAX_WS_OP_TEXT) {
                    p->utf8_state = utf8_feed(p->utf8_state, dst, take);
                    if (p->utf8_state == UTF8_REJECT) {
                        ws_release_msg_buf(p);
                        return COAX_WS_ERR_UTF8;
                    }
                }
                p->msg_len += take;
            }

            p->payload_read += take;
            i += take;

            if (p->payload_read == p->payload_len) {
                coax_ws_err_t err = ws_finish_frame(p, cb, ctx);
                if (err != COAX_WS_OK) return err;
            }
            break;
        }
        case COAX_WSP_CLOSED:
            return COAX_WS_OK;
        }
    }
    return COAX_WS_OK;
}

/* =========================================================================
 * Zero-Copy Server-to-Client Frame Builders
 * ========================================================================= */

coax_buf_t *coax_ws_frame_buf(uint8_t opcode, const void *payload, uint32_t len) {
    uint32_t hdr_len;
    if (len < 126) {
        hdr_len = 2;
    } else if (len <= 65535) {
        hdr_len = 4;
    } else {
        hdr_len = 10;
    }

    if (len > 0 && !payload) return NULL;
    if (len > UINT32_MAX - hdr_len) return NULL;
    coax_buf_t *buf = coax_buf_alloc(hdr_len + len);
    if (!buf) return NULL;

    buf->data[0] = (uint8_t)(0x80U | (opcode & 0x0FU));
    if (len < 126) {
        buf->data[1] = (uint8_t)len;
    } else if (len <= 65535) {
        buf->data[1] = 126;
        coax_write_be16(buf->data + 2, (uint16_t)len);
    } else {
        buf->data[1] = 127;
        coax_write_be64(buf->data + 2, (uint64_t)len);
    }

    if (len > 0 && payload) {
        memcpy(buf->data + hdr_len, payload, len);
    }
    return buf;
}

coax_buf_t *coax_ws_frame_pong_buf(const void *payload, uint32_t len) {
    if (len > 125) len = 125;
    return coax_ws_frame_buf(COAX_WS_OP_PONG, payload, len);
}

coax_buf_t *coax_ws_frame_close_buf(uint16_t code, const char *reason, uint32_t reason_len) {
    if (!reason) reason_len = 0;
    if (reason_len > 123) reason_len = 123;
    uint8_t tmp[125];
    coax_write_be16(tmp, code);
    if (reason_len > 0) {
        memcpy(tmp + 2, reason, reason_len);
    }
    return coax_ws_frame_buf(COAX_WS_OP_CLOSE, tmp, 2 + reason_len);
}

coax_buf_t *coax_ws_frame_ac_ping_buf(int64_t unix_ts) {
    char json[64];
    int n = snprintf(json, sizeof(json), "{\"type\":\"ping\",\"message\":%lld}", (long long)unix_ts);
    if (n <= 0 || (size_t)n >= sizeof(json)) return NULL;
    return coax_ws_frame_buf(COAX_WS_OP_TEXT, json, (uint32_t)n);
}
