#pragma once

#include "stream.h"

#include <stddef.h>
#include <stdint.h>

typedef struct MemBuf MemBuf;

MemBuf *mem_buf_new(size_t cap);
void mem_buf_free(MemBuf *buf);
void mem_buf_close(MemBuf *buf);

int mem_buf_write(void *ctx, const uint8_t *data, size_t n, size_t *wrote);
int mem_buf_read(void *ctx, uint8_t *data, size_t n, size_t *got);

/* Bytes currently stored, for assertions. */
size_t mem_buf_len(const MemBuf *buf);
const uint8_t *mem_buf_data(const MemBuf *buf);
void mem_buf_consume(MemBuf *buf, size_t n);
