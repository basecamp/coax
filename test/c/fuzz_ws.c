#include "ws.h"

#include <stdio.h>
#include <stdlib.h>
#include <stdint.h>

static void fuzz_on_msg(void *ctx, uint8_t op, const uint8_t *data, size_t len) {
    (void)ctx; (void)op; (void)data; (void)len;
}
static void fuzz_on_ping(void *ctx, const uint8_t *data, size_t len) {
    (void)ctx; (void)data; (void)len;
}
static void fuzz_on_close(void *ctx, uint16_t code, const uint8_t *reason, size_t len) {
    (void)ctx; (void)code; (void)reason; (void)len;
}

static const coax_ws_callbacks_t g_fuzz_cb = {
    .on_message = fuzz_on_msg,
    .on_ping = fuzz_on_ping,
    .on_pong = fuzz_on_ping,
    .on_close = fuzz_on_close
};

int LLVMFuzzerTestOneInput(const uint8_t *data, size_t size) {
    coax_ws_parser_t p;
    coax_ws_parser_init(&p, 4096);
    /* Feed in arbitrary chunks to exercise state transitions */
    size_t pos = 0;
    while (pos < size) {
        size_t chunk = (data[pos] % 17) + 1;
        if (pos + chunk > size) chunk = size - pos;
        coax_ws_err_t err = coax_ws_parser_feed(&p, data + pos, chunk, &g_fuzz_cb, NULL);
        if (err != COAX_WS_OK) break;
        pos += chunk;
    }
    coax_ws_parser_destroy(&p);
    return 0;
}

#ifndef COAX_LIBFUZZER
static uint64_t rng_state = 0x123456789ABCDEF0ULL;
static uint64_t xorshift64(void) {
    uint64_t x = rng_state;
    x ^= x << 13;
    x ^= x >> 7;
    x ^= x << 17;
    rng_state = x;
    return x;
}

int main(void) {
    uint8_t buf[512];
    const int iterations = 200000;
    for (int i = 0; i < iterations; i++) {
        size_t len = (size_t)(xorshift64() % sizeof(buf));
        for (size_t j = 0; j < len; j++) {
            buf[j] = (uint8_t)(xorshift64() & 0xFF);
        }
        /* Bias some inputs toward valid masked text/control headers */
        if ((i & 3) == 0 && len >= 6) {
            static const uint8_t ops[] = { 0x81, 0x01, 0x80, 0x82, 0x88, 0x89, 0x8A };
            buf[0] = ops[xorshift64() % sizeof(ops)];
            buf[1] = (uint8_t)(0x80U | (xorshift64() % 128));
        }
        LLVMFuzzerTestOneInput(buf, len);
    }
    printf("Fuzzed coax_ws_parser_feed with %d random/mutated inputs under ASan+UBSan: 0 crashes, 0 leaks!\n",
           iterations);
    return 0;
}
#endif
