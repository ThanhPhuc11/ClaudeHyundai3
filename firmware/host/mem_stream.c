#include "mem_stream.h"

#include <stdlib.h>
#include <string.h>

struct MemBuf {
    uint8_t *data;
    size_t cap;
    size_t len;
    size_t off;
    int closed;
};

MemBuf *mem_buf_new(size_t cap) {
    MemBuf *buf = calloc(1, sizeof(*buf));
    if (buf == NULL) {
        return NULL;
    }
    buf->data = calloc(1, cap);
    if (buf->data == NULL) {
        free(buf);
        return NULL;
    }
    buf->cap = cap;
    return buf;
}

void mem_buf_free(MemBuf *buf) {
    if (buf == NULL) {
        return;
    }
    free(buf->data);
    free(buf);
}

void mem_buf_close(MemBuf *buf) {
    buf->closed = 1;
}

int mem_buf_write(void *ctx, const uint8_t *data, size_t n, size_t *wrote) {
    MemBuf *buf = ctx;
    if (buf->closed) {
        return -1;
    }
    if (buf->len + n > buf->cap) {
        return -1;
    }
    memcpy(buf->data + buf->len, data, n);
    buf->len += n;
    *wrote = n;
    return 0;
}

int mem_buf_read(void *ctx, uint8_t *data, size_t n, size_t *got) {
    MemBuf *buf = ctx;
    size_t have;
    if (buf->off >= buf->len) {
        if (buf->closed) {
            *got = 0;
            return 0;
        }
        return 1;
    }
    have = buf->len - buf->off;
    if (have > n) {
        have = n;
    }
    memcpy(data, buf->data + buf->off, have);
    buf->off += have;
    *got = have;
    return 0;
}

size_t mem_buf_len(const MemBuf *buf) {
    if (buf->off >= buf->len) {
        return 0;
    }
    return buf->len - buf->off;
}

const uint8_t *mem_buf_data(const MemBuf *buf) {
    return buf->data + buf->off;
}

void mem_buf_consume(MemBuf *buf, size_t n) {
    if (n > buf->len - buf->off) {
        n = buf->len - buf->off;
    }
    buf->off += n;
}
