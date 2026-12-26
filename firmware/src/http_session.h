#pragma once

#include "stream.h"

#include <stddef.h>
#include <stdint.h>

#define HTTP_MAX_HEADERS 32
#define HTTP_ARENA_SIZE 8192

typedef struct HttpHeader {
    const char *name;
    size_t name_len;
    const char *value;
    size_t value_len;
} HttpHeader;

typedef struct HttpHead {
    char method[16];
    char path[1024];
    char query[1024];
    HttpHeader headers[HTTP_MAX_HEADERS];
    int header_count;
    char arena[HTTP_ARENA_SIZE];
    size_t arena_used;
} HttpHead;

typedef struct HttpHandlers {
    int (*on_head)(void *ctx, const HttpHead *head);
    int (*on_body)(void *ctx, const uint8_t *data, size_t n);
    int (*on_end)(void *ctx);
    /* Parser or handler failure. status is the HTTP code the peer should see. */
    int (*on_error)(void *ctx, int status, const char *msg);
    void *ctx;
} HttpHandlers;

typedef struct HttpSession HttpSession;

HttpSession *http_session_new(const ByteStream *out, const HttpHandlers *handlers);
void http_session_free(HttpSession *session);

int http_session_feed(HttpSession *session, const uint8_t *data, size_t n);
int http_session_eof(HttpSession *session);

/* Always answers with Transfer-Encoding: chunked. Copies header text during the call. */
int http_session_reply(HttpSession *session, int status,
                       const HttpHeader *headers, int header_count);
int http_session_reply_chunk(HttpSession *session, const uint8_t *data, size_t n);
int http_session_reply_end(HttpSession *session);

/* Status line, empty chunked body, then the session stays dead. */
int http_session_reject(HttpSession *session, int status);

int http_session_response_started(const HttpSession *session);
