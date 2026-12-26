#pragma once

#include <stddef.h>
#include <stdint.h>

/* 0 = ok, 1 = no data right now, -1 = broken.
   read with got == 0 and return 0 means the peer closed. */
typedef struct ByteStream {
    int (*read)(void *ctx, uint8_t *buf, size_t n, size_t *got);
    int (*write)(void *ctx, const uint8_t *buf, size_t n, size_t *wrote);
    void (*close)(void *ctx);
    void *ctx;
} ByteStream;

typedef struct LinkOps {
    int (*read)(void *ctx, uint8_t *buf, size_t n, size_t *got);
    int (*write)(void *ctx, const uint8_t *buf, size_t n, size_t *wrote);
    void *ctx;
} LinkOps;
