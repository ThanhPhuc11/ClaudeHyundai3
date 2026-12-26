#include "http_session.h"

#include <ctype.h>
#include <stdio.h>
#include <stdlib.h>
#include <string.h>

enum {
    ST_LINE = 0,
    ST_HEADERS,
    ST_BODY,
    ST_CHUNK_SIZE,
    ST_CHUNK_DATA,
    ST_CHUNK_CRLF,
    ST_TRAILERS,
    ST_WAIT,
    ST_DEAD
};

struct HttpSession {
    ByteStream out;
    HttpHandlers handlers;
    HttpHead head;
    int state;
    int failed;
    int response_started;
    int close_after;
    int chunked;
    size_t body_left;
    char line[2048];
    size_t line_len;
    uint8_t stash[8192];
    size_t stash_len;
};

static int fail(HttpSession *s, int status, const char *msg) {
    s->state = ST_DEAD;
    s->failed = 1;
    if (s->handlers.on_error != NULL) {
        s->handlers.on_error(s->handlers.ctx, status, msg);
    }
    return -1;
}

static int write_all(HttpSession *s, const void *data, size_t n) {
    const uint8_t *p = data;
    size_t off = 0;
    if (s->out.write == NULL) {
        return -1;
    }
    while (off < n) {
        size_t wrote = 0;
        int rc = s->out.write(s->out.ctx, p + off, n - off, &wrote);
        if (rc < 0) {
            return -1;
        }
        if (rc > 0 || wrote == 0) {
            return -1;
        }
        off += wrote;
    }
    return 0;
}

static int arena_put(HttpHead *head, const char *p, size_t n, const char **out) {
    if (head->arena_used + n + 1 > HTTP_ARENA_SIZE) {
        return -1;
    }
    memcpy(head->arena + head->arena_used, p, n);
    head->arena[head->arena_used + n] = '\0';
    *out = head->arena + head->arena_used;
    head->arena_used += n + 1;
    return 0;
}

static const char *reason_phrase(int status) {
    switch (status) {
    case 200:
        return "OK";
    case 400:
        return "Bad Request";
    case 413:
        return "Payload Too Large";
    case 502:
        return "Bad Gateway";
    case 504:
        return "Gateway Timeout";
    default:
        return "Error";
    }
}

static int str_has_token(const char *value, const char *token) {
    size_t n = strlen(token);
    size_t i = 0;
    for (i = 0; value[i] != '\0'; i++) {
        size_t j;
        for (j = 0; j < n; j++) {
            unsigned char c = (unsigned char)value[i + j];
            if (c == '\0' || tolower(c) != tolower((unsigned char)token[j])) {
                break;
            }
        }
        if (j == n) {
            return 1;
        }
    }
    return 0;
}

static int header_is(const HttpHeader *h, const char *name) {
    size_t n = strlen(name);
    size_t i;
    if (h->name_len != n) {
        return 0;
    }
    for (i = 0; i < n; i++) {
        if (tolower((unsigned char)h->name[i]) != tolower((unsigned char)name[i])) {
            return 0;
        }
    }
    return 1;
}

static int hop_by_hop(const HttpHeader *h) {
    return header_is(h, "connection") || header_is(h, "keep-alive") ||
           header_is(h, "transfer-encoding") || header_is(h, "te") ||
           header_is(h, "trailer") || header_is(h, "upgrade") ||
           header_is(h, "proxy-connection") || header_is(h, "content-length");
}

static void reset_request(HttpSession *s) {
    s->head.header_count = 0;
    s->head.arena_used = 0;
    s->head.method[0] = '\0';
    s->head.path[0] = '\0';
    s->head.query[0] = '\0';
    s->line_len = 0;
    s->chunked = 0;
    s->body_left = 0;
    s->response_started = 0;
    s->state = ST_LINE;
}

HttpSession *http_session_new(const ByteStream *out, const HttpHandlers *handlers) {
    HttpSession *s = calloc(1, sizeof(*s));
    if (s == NULL) {
        return NULL;
    }
    if (out != NULL) {
        s->out = *out;
    }
    if (handlers != NULL) {
        s->handlers = *handlers;
    }
    reset_request(s);
    return s;
}

void http_session_free(HttpSession *session) {
    free(session);
}

int http_session_response_started(const HttpSession *session) {
    return session->response_started;
}

int http_session_reject(HttpSession *session, int status) {
    if (session->response_started) {
        session->failed = 1;
        session->state = ST_DEAD;
        return 0;
    }
    if (http_session_reply(session, status, NULL, 0) != 0) {
        session->failed = 1;
        session->state = ST_DEAD;
        return -1;
    }
    session->failed = 1;
    return http_session_reply_end(session);
}

static int finish_headers(HttpSession *s) {
    int has_cl = 0;
    int has_te = 0;
    size_t content_length = 0;
    int i;
    for (i = 0; i < s->head.header_count; i++) {
        HttpHeader *h = &s->head.headers[i];
        if (header_is(h, "content-length")) {
            char *end = NULL;
            unsigned long v;
            has_cl = 1;
            v = strtoul(h->value, &end, 10);
            if (end == h->value || *end != '\0') {
                return fail(s, 400, "bad content-length");
            }
            content_length = (size_t)v;
        } else if (header_is(h, "transfer-encoding")) {
            if (!str_has_token(h->value, "chunked")) {
                return fail(s, 400, "transfer-encoding");
            }
            has_te = 1;
        } else if (header_is(h, "connection") && str_has_token(h->value, "close")) {
            s->close_after = 1;
        }
    }
    if (has_cl && has_te) {
        return fail(s, 400, "length and chunked");
    }
    if (s->handlers.on_head != NULL &&
        s->handlers.on_head(s->handlers.ctx, &s->head) != 0) {
        s->state = ST_DEAD;
        s->failed = 1;
        return -1;
    }
    if (has_te) {
        s->chunked = 1;
        s->state = ST_CHUNK_SIZE;
        s->line_len = 0;
        return 0;
    }
    s->body_left = has_cl ? content_length : 0;
    if (s->body_left == 0) {
        if (s->handlers.on_end != NULL && s->handlers.on_end(s->handlers.ctx) != 0) {
            s->state = ST_DEAD;
            s->failed = 1;
            return -1;
        }
        s->state = ST_WAIT;
        return 0;
    }
    s->state = ST_BODY;
    return 0;
}

static int take_request_line(HttpSession *s, char *line) {
    char *sp1;
    char *sp2;
    char *q;
    size_t method_len;
    size_t path_len;
    size_t query_len;
    sp1 = strchr(line, ' ');
    if (sp1 == NULL) {
        return fail(s, 400, "bad request line");
    }
    *sp1 = '\0';
    sp2 = strchr(sp1 + 1, ' ');
    if (sp2 == NULL) {
        return fail(s, 400, "bad request line");
    }
    *sp2 = '\0';
    if (strcmp(sp2 + 1, "HTTP/1.1") != 0) {
        return fail(s, 400, "http version");
    }
    method_len = strlen(line);
    if (method_len == 0 || method_len >= sizeof s->head.method) {
        return fail(s, 400, "method");
    }
    memcpy(s->head.method, line, method_len + 1);
    q = strchr(sp1 + 1, '?');
    if (q != NULL) {
        *q = '\0';
    }
    if ((sp1 + 1)[0] != '/') {
        return fail(s, 400, "path");
    }
    path_len = strlen(sp1 + 1);
    query_len = q ? strlen(q + 1) : 0;
    if (path_len >= sizeof s->head.path || query_len >= sizeof s->head.query) {
        return fail(s, 400, "path length");
    }
    memcpy(s->head.path, sp1 + 1, path_len + 1);
    if (q != NULL) {
        memcpy(s->head.query, q + 1, query_len + 1);
    } else {
        s->head.query[0] = '\0';
    }
    s->state = ST_HEADERS;
    s->line_len = 0;
    return 0;
}

static int take_header_line(HttpSession *s, char *line) {
    char *colon;
    char *value;
    size_t name_len;
    size_t value_len;
    HttpHeader *h;
    if (line[0] == '\0') {
        if (s->state == ST_TRAILERS) {
            if (s->handlers.on_end != NULL && s->handlers.on_end(s->handlers.ctx) != 0) {
                s->state = ST_DEAD;
                s->failed = 1;
                return -1;
            }
            s->state = ST_WAIT;
            return 0;
        }
        return finish_headers(s);
    }
    if (s->state == ST_TRAILERS) {
        return 0;
    }
    colon = strchr(line, ':');
    if (colon == NULL) {
        return fail(s, 400, "bad header");
    }
    *colon = '\0';
    value = colon + 1;
    while (*value == ' ' || *value == '\t') {
        value++;
    }
    name_len = strlen(line);
    value_len = strlen(value);
    if (name_len == 0 || s->head.header_count >= HTTP_MAX_HEADERS) {
        return fail(s, 400, "headers");
    }
    h = &s->head.headers[s->head.header_count];
    if (arena_put(&s->head, line, name_len, &h->name) != 0 ||
        arena_put(&s->head, value, value_len, &h->value) != 0) {
        return fail(s, 400, "headers");
    }
    h->name_len = name_len;
    h->value_len = value_len;
    s->head.header_count++;
    return 0;
}

static int on_line(HttpSession *s) {
    if (s->line_len == 0 || s->line[s->line_len - 1] != '\n') {
        return 0;
    }
    if (s->line_len < 2 || s->line[s->line_len - 2] != '\r') {
        return fail(s, 400, "line ending");
    }
    s->line[s->line_len - 2] = '\0';
    if (s->state == ST_LINE) {
        return take_request_line(s, s->line);
    }
    if (s->state == ST_HEADERS || s->state == ST_TRAILERS) {
        int rc = take_header_line(s, s->line);
        s->line_len = 0;
        return rc;
    }
    if (s->state == ST_CHUNK_SIZE) {
        char *end = NULL;
        unsigned long sz = strtoul(s->line, &end, 16);
        if (end == s->line) {
            return fail(s, 400, "chunk size");
        }
        s->line_len = 0;
        s->body_left = (size_t)sz;
        if (sz == 0) {
            s->state = ST_TRAILERS;
            return 0;
        }
        s->state = ST_CHUNK_DATA;
        return 0;
    }
    return fail(s, 400, "line");
}

static int push_line_byte(HttpSession *s, uint8_t b) {
    if (s->line_len + 1 >= sizeof s->line) {
        return fail(s, 400, "line too long");
    }
    s->line[s->line_len++] = (char)b;
    if (b == '\n') {
        return on_line(s);
    }
    return 0;
}

static int feed_body(HttpSession *s, const uint8_t *data, size_t n, size_t *used) {
    size_t take = n;
    if (take > s->body_left) {
        take = s->body_left;
    }
    if (take > 0 && s->handlers.on_body != NULL &&
        s->handlers.on_body(s->handlers.ctx, data, take) != 0) {
        s->state = ST_DEAD;
        s->failed = 1;
        *used = take;
        return -1;
    }
    s->body_left -= take;
    *used = take;
    if (s->body_left == 0) {
        s->state = ST_CHUNK_CRLF;
    }
    return 0;
}

static int feed_one(HttpSession *s, const uint8_t *data, size_t n, size_t *used) {
    size_t i;
    *used = 0;
    if (s->state == ST_DEAD) {
        return -1;
    }
    if (s->state == ST_WAIT) {
        if (s->stash_len + n > sizeof s->stash) {
            return fail(s, 400, "pipelined");
        }
        memcpy(s->stash + s->stash_len, data, n);
        s->stash_len += n;
        *used = n;
        return 0;
    }
    if (s->state == ST_BODY || s->state == ST_CHUNK_DATA) {
        int rc = feed_body(s, data, n, used);
        return rc;
    }
    if (s->state == ST_CHUNK_CRLF) {
        /* Expect CRLF after a chunk body or after a content-length body we reuse this only for chunks.
           Content-length completion is handled below. */
    }
    if (s->state == ST_BODY) {
        return 0;
    }
    for (i = 0; i < n; i++) {
        int rc;
        if (s->state == ST_CHUNK_DATA) {
            size_t took = 0;
            rc = feed_body(s, data + i, n - i, &took);
            *used = i + took;
            return rc;
        }
        if (s->state == ST_CHUNK_CRLF) {
            uint8_t b = data[i];
            if (s->line_len == 0 && b == '\r') {
                s->line_len = 1;
                continue;
            }
            if (s->line_len == 1 && b == '\n') {
                s->line_len = 0;
                if (s->chunked) {
                    s->state = ST_CHUNK_SIZE;
                } else {
                    if (s->handlers.on_end != NULL &&
                        s->handlers.on_end(s->handlers.ctx) != 0) {
                        s->state = ST_DEAD;
                        s->failed = 1;
                        *used = i + 1;
                        return -1;
                    }
                    s->state = ST_WAIT;
                }
                *used = i + 1;
                return 0;
            }
            return fail(s, 400, "chunk crlf");
        }
        rc = push_line_byte(s, data[i]);
        if (rc != 0) {
            *used = i + 1;
            return rc;
        }
        if (s->state == ST_BODY || s->state == ST_CHUNK_DATA || s->state == ST_WAIT ||
            s->state == ST_DEAD) {
            *used = i + 1;
            return s->state == ST_DEAD ? -1 : 0;
        }
    }
    *used = n;
    return 0;
}

/* Content-length body does not have a trailing CRLF. feed_body set ST_CHUNK_CRLF
   which is wrong for that case. Fix: use a dedicated completion. */

static int feed_content(HttpSession *s, const uint8_t *data, size_t n, size_t *used) {
    size_t take = n < s->body_left ? n : s->body_left;
    if (take > 0 && s->handlers.on_body != NULL &&
        s->handlers.on_body(s->handlers.ctx, data, take) != 0) {
        s->state = ST_DEAD;
        s->failed = 1;
        *used = take;
        return -1;
    }
    s->body_left -= take;
    *used = take;
    if (s->body_left == 0) {
        if (s->handlers.on_end != NULL && s->handlers.on_end(s->handlers.ctx) != 0) {
            s->state = ST_DEAD;
            s->failed = 1;
            return -1;
        }
        s->state = ST_WAIT;
    }
    return 0;
}

int http_session_feed(HttpSession *session, const uint8_t *data, size_t n) {
    size_t off = 0;
    if (session->failed) {
        return -1;
    }
    while (off < n) {
        size_t used = 0;
        int rc;
        if (session->state == ST_BODY && !session->chunked) {
            rc = feed_content(session, data + off, n - off, &used);
        } else {
            rc = feed_one(session, data + off, n - off, &used);
        }
        if (used == 0 && rc == 0) {
            return fail(session, 400, "stall");
        }
        off += used;
        if (rc != 0) {
            return rc;
        }
    }
    return 0;
}

int http_session_eof(HttpSession *session) {
    if (session->failed) {
        return -1;
    }
    if (session->state == ST_LINE && session->line_len == 0) {
        session->state = ST_DEAD;
        return 0;
    }
    if (session->state == ST_WAIT) {
        session->state = ST_DEAD;
        return 0;
    }
    return fail(session, 400, "eof");
}

int http_session_reply(HttpSession *session, int status,
                       const HttpHeader *headers, int header_count) {
    char line[128];
    int n;
    int i;
    if (session->response_started) {
        return -1;
    }
    n = snprintf(line, sizeof line, "HTTP/1.1 %d %s\r\n", status, reason_phrase(status));
    if (n < 0 || (size_t)n >= sizeof line || write_all(session, line, (size_t)n) != 0) {
        return -1;
    }
    for (i = 0; i < header_count; i++) {
        if (hop_by_hop(&headers[i])) {
            continue;
        }
        if (write_all(session, headers[i].name, headers[i].name_len) != 0 ||
            write_all(session, ": ", 2) != 0 ||
            write_all(session, headers[i].value, headers[i].value_len) != 0 ||
            write_all(session, "\r\n", 2) != 0) {
            return -1;
        }
    }
    if (write_all(session, "Transfer-Encoding: chunked\r\n\r\n",
                  strlen("Transfer-Encoding: chunked\r\n\r\n")) != 0) {
        return -1;
    }
    session->response_started = 1;
    return 0;
}

int http_session_reply_chunk(HttpSession *session, const uint8_t *data, size_t n) {
    char hex[16];
    int hn;
    if (!session->response_started || n == 0) {
        return n == 0 ? 0 : -1;
    }
    hn = snprintf(hex, sizeof hex, "%zx\r\n", n);
    if (hn < 0 || write_all(session, hex, (size_t)hn) != 0 ||
        write_all(session, data, n) != 0 || write_all(session, "\r\n", 2) != 0) {
        return -1;
    }
    return 0;
}

int http_session_reply_end(HttpSession *session) {
    uint8_t *stash = NULL;
    size_t stash_len;
    int close_after;
    int rc = 0;
    if (!session->response_started) {
        return -1;
    }
    if (write_all(session, "0\r\n\r\n", 5) != 0) {
        return -1;
    }
    if (session->failed) {
        session->state = ST_DEAD;
        return 0;
    }
    close_after = session->close_after;
    stash_len = session->stash_len;
    if (stash_len > 0) {
        stash = malloc(stash_len);
        if (stash == NULL) {
            return -1;
        }
        memcpy(stash, session->stash, stash_len);
    }
    if (close_after) {
        if (session->out.close != NULL) {
            session->out.close(session->out.ctx);
        }
        session->state = ST_DEAD;
        session->stash_len = 0;
        free(stash);
        return 0;
    }
    reset_request(session);
    session->stash_len = 0;
    if (stash_len > 0) {
        rc = http_session_feed(session, stash, stash_len);
    }
    free(stash);
    return rc;
}
