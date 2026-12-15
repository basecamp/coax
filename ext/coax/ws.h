#ifndef COAX_WS_H
#define COAX_WS_H

#include "platform.h"
#include "buf.h"

#define COAX_WS_OP_CONT   0x0
#define COAX_WS_OP_TEXT   0x1
#define COAX_WS_OP_BINARY 0x2
#define COAX_WS_OP_CLOSE  0x8
#define COAX_WS_OP_PING   0x9
#define COAX_WS_OP_PONG   0xA

#define COAX_WS_DEFAULT_MAX_FRAME (1024U * 1024U) /* 1 MiB */

typedef enum {
    COAX_WS_OK = 0,
    COAX_WS_ERR_PROTOCOL = 1002,
    COAX_WS_ERR_UTF8 = 1007,
    COAX_WS_ERR_TOO_LARGE = 1009
} coax_ws_err_t;

typedef enum {
    COAX_WSP_HDR0 = 0,
    COAX_WSP_HDR1,
    COAX_WSP_LEN16,
    COAX_WSP_LEN64,
    COAX_WSP_MASK,
    COAX_WSP_PAYLOAD,
    COAX_WSP_CLOSED
} coax_ws_state_t;

typedef struct coax_ws_parser coax_ws_parser_t;

typedef struct {
    void (*on_message)(void *ctx, uint8_t opcode, const uint8_t *data, size_t len);
    void (*on_ping)(void *ctx, const uint8_t *data, size_t len);
    void (*on_pong)(void *ctx, const uint8_t *data, size_t len);
    void (*on_close)(void *ctx, uint16_t code, const uint8_t *reason, size_t len);
} coax_ws_callbacks_t;

/* Compact incremental RFC 6455 parser embedded inside coax_conn_t */
struct coax_ws_parser {
    uint8_t state;
    uint8_t fin;
    uint8_t opcode;
    uint8_t masked;
    uint8_t frag_opcode;   /* 0 when not inside a fragmented data message */
    uint8_t hdr_pos;
    uint8_t mask[4];
    uint8_t hdr_tmp[8];

    uint32_t utf8_state;   /* Incremental UTF-8 DFA state for current data message */
    uint32_t max_frame_size;

    uint64_t payload_len;
    uint64_t payload_read;

    /* On-demand buffers (NULL while idle -> 0 bytes idle memory!) */
    uint8_t *msg_buf;
    size_t msg_len;
    size_t msg_cap;

    /* Control frame scratch (RFC 6455 max control payload is 125 bytes) */
    uint8_t ctrl_buf[125];
    uint8_t ctrl_len;
};

/* Handshake helpers */
void coax_ws_accept_key(const char *client_key, size_t key_len, char out_b64[29]);
coax_buf_t *coax_ws_build_handshake_response(const char *client_key, size_t key_len,
                                             const char *protocol, size_t proto_len);
bool coax_ws_header_has_token(const char *header, size_t len, const char *token);
bool coax_ws_select_protocol(const char *header, size_t len,
                             const char **out_proto, size_t *out_len);

/* Unmasking & UTF-8 */
void coax_ws_unmask(uint8_t *data, size_t len, const uint8_t mask[4], uint64_t offset);
bool coax_utf8_validate(const uint8_t *data, size_t len);

/* Parser lifecycle & feed */
void coax_ws_parser_init(coax_ws_parser_t *p, uint32_t max_frame_size);
void coax_ws_parser_destroy(coax_ws_parser_t *p);
coax_ws_err_t coax_ws_parser_feed(coax_ws_parser_t *p, const uint8_t *data, size_t len,
                                  const coax_ws_callbacks_t *cb, void *ctx);

/* Zero-copy frame builders */
coax_buf_t *coax_ws_frame_buf(uint8_t opcode, const void *payload, uint32_t len);
coax_buf_t *coax_ws_frame_pong_buf(const void *payload, uint32_t len);
coax_buf_t *coax_ws_frame_close_buf(uint16_t code, const char *reason, uint32_t reason_len);
coax_buf_t *coax_ws_frame_ac_ping_buf(int64_t unix_ts);

#endif /* COAX_WS_H */
