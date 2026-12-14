#include "buf.h"

#include <stdlib.h>
#include <string.h>

coax_buf_t *coax_buf_alloc(uint32_t len) {
    coax_buf_t *buf = (coax_buf_t *)malloc(sizeof(coax_buf_t) + (size_t)len);
    if (!buf) return NULL;
    coax_atomic_store(&buf->refcnt, 1);
    buf->len = len;
    return buf;
}

coax_buf_t *coax_buf_from_bytes(const void *src, uint32_t len) {
    coax_buf_t *buf = coax_buf_alloc(len);
    if (!buf) return NULL;
    if (len > 0 && src) {
        memcpy(buf->data, src, len);
    }
    return buf;
}

coax_buf_t *coax_buf_ref(coax_buf_t *buf) {
    if (buf) {
        coax_atomic_inc(&buf->refcnt);
    }
    return buf;
}

void coax_buf_unref(coax_buf_t *buf) {
    if (!buf) return;
    if (coax_atomic_dec(&buf->refcnt) == 0) {
        free(buf);
    }
}
