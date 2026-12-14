#ifndef COAX_BUF_H
#define COAX_BUF_H

#include "platform.h"

/* Refcounted immutable byte buffer for zero-copy broadcast fan-out */
typedef struct coax_buf {
    coax_atomic_u32_t refcnt;
    uint32_t len;
    uint8_t data[];
} coax_buf_t;

coax_buf_t *coax_buf_alloc(uint32_t len);
coax_buf_t *coax_buf_from_bytes(const void *src, uint32_t len);
coax_buf_t *coax_buf_ref(coax_buf_t *buf);
void coax_buf_unref(coax_buf_t *buf);

#endif /* COAX_BUF_H */
