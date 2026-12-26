#pragma once

#include "http_session.h"

#include <stddef.h>

#define META_JSON_MAX 16384

typedef struct MetaResponse {
    int status;
    HttpHeader headers[HTTP_MAX_HEADERS];
    int header_count;
    char storage[HTTP_ARENA_SIZE];
    size_t storage_used;
} MetaResponse;

int meta_write_request(char *out, size_t cap, const HttpHead *head, size_t *out_len);
int meta_parse_response(const char *json, size_t len, MetaResponse *out);
