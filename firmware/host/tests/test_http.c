#include "http_session.h"

#include <stdio.h>
#include <stdlib.h>
#include <string.h>

static int g_failed = 0;

#define EXPECT(cond)                                                                 \
    do {                                                                             \
        if (!(cond)) {                                                               \
            fprintf(stderr, "fail %s:%d %s\n", __FILE__, __LINE__, #cond);         \
            g_failed = 1;                                                            \
            return;                                                                  \
        }                                                                            \
    } while (0)

typedef struct Cap {
    uint8_t data[8192];
    size_t len;
} Cap;

typedef struct Log {
    HttpSession *session;
    int heads;
    int ends;
    int errors;
    int last_status;
    char method[16];
    char path[256];
    char query[256];
    char body[1024];
    size_t body_len;
    Cap *out;
} Log;

static int cap_write(void *ctx, const uint8_t *data, size_t n, size_t *wrote) {
    Cap *cap = ctx;
    if (cap->len + n > sizeof cap->data) {
        return -1;
    }
    memcpy(cap->data + cap->len, data, n);
    cap->len += n;
    *wrote = n;
    return 0;
}

static int on_head(void *ctx, const HttpHead *head) {
    Log *log = ctx;
    log->heads++;
    snprintf(log->method, sizeof log->method, "%s", head->method);
    snprintf(log->path, sizeof log->path, "%s", head->path);
    snprintf(log->query, sizeof log->query, "%s", head->query);
    return 0;
}

static int on_body(void *ctx, const uint8_t *data, size_t n) {
    Log *log = ctx;
    if (log->body_len + n >= sizeof log->body) {
        return -1;
    }
    memcpy(log->body + log->body_len, data, n);
    log->body_len += n;
    return 0;
}

static int on_end(void *ctx) {
    Log *log = ctx;
    log->ends++;
    return 0;
}

static int on_error(void *ctx, int status, const char *msg) {
    Log *log = ctx;
    (void)msg;
    log->errors++;
    log->last_status = status;
    http_session_reject(log->session, status);
    return 0;
}

static void feed_all(HttpSession *session, const char *text) {
    size_t n = strlen(text);
    size_t i;
    for (i = 0; i < n; i++) {
        if (http_session_feed(session, (const uint8_t *)text + i, 1) != 0) {
            return;
        }
    }
}

static Log *new_log(Cap *cap) {
    Log *log = calloc(1, sizeof(*log));
    ByteStream out;
    HttpHandlers handlers;
    memset(&out, 0, sizeof out);
    out.write = cap_write;
    out.ctx = cap;
    memset(&handlers, 0, sizeof handlers);
    handlers.on_head = on_head;
    handlers.on_body = on_body;
    handlers.on_end = on_end;
    handlers.on_error = on_error;
    handlers.ctx = log;
    log->out = cap;
    log->session = http_session_new(&out, &handlers);
    return log;
}

static void test_content_length_split(void) {
    Cap cap;
    Log *log;
    const char *req =
        "POST /v1/messages?x=1 HTTP/1.1\r\n"
        "Host: 192.168.4.1\r\n"
        "Content-Length: 5\r\n"
        "\r\n"
        "hello";
    memset(&cap, 0, sizeof cap);
    log = new_log(&cap);
    feed_all(log->session, req);
    EXPECT(log->heads == 1);
    EXPECT(log->ends == 1);
    EXPECT(strcmp(log->method, "POST") == 0);
    EXPECT(strcmp(log->path, "/v1/messages") == 0);
    EXPECT(strcmp(log->query, "x=1") == 0);
    EXPECT(log->body_len == 5);
    EXPECT(memcmp(log->body, "hello", 5) == 0);
    EXPECT(http_session_reply(log->session, 200, NULL, 0) == 0);
    EXPECT(http_session_reply_chunk(log->session, (const uint8_t *)"ab", 2) == 0);
    EXPECT(http_session_reply_end(log->session) == 0);
    EXPECT(memmem(cap.data, cap.len, "HTTP/1.1 200 OK", 15) != NULL);
    EXPECT(memmem(cap.data, cap.len, "\r\n\r\n2\r\nab\r\n0\r\n\r\n", 16) != NULL ||
           memmem(cap.data, cap.len, "2\r\nab\r\n0\r\n\r\n", 12) != NULL);
    http_session_free(log->session);
    free(log);
}

static void test_chunked(void) {
    Cap cap;
    Log *log;
    const char *req =
        "POST /a HTTP/1.1\r\n"
        "Transfer-Encoding: chunked\r\n"
        "\r\n"
        "5\r\nhello\r\n0\r\n\r\n";
    memset(&cap, 0, sizeof cap);
    log = new_log(&cap);
    EXPECT(http_session_feed(log->session, (const uint8_t *)req, strlen(req)) == 0);
    EXPECT(log->ends == 1);
    EXPECT(log->body_len == 5);
    EXPECT(memcmp(log->body, "hello", 5) == 0);
    http_session_free(log->session);
    free(log);
}

static void test_keepalive(void) {
    Cap cap;
    Log *log;
    const char *req =
        "POST /one HTTP/1.1\r\nContent-Length: 1\r\n\r\nA"
        "POST /two HTTP/1.1\r\nContent-Length: 1\r\n\r\nB";
    memset(&cap, 0, sizeof cap);
    log = new_log(&cap);
    EXPECT(http_session_feed(log->session, (const uint8_t *)req, strlen(req)) == 0);
    EXPECT(log->heads == 1);
    EXPECT(strcmp(log->path, "/one") == 0);
    EXPECT(http_session_reply(log->session, 200, NULL, 0) == 0);
    EXPECT(http_session_reply_end(log->session) == 0);
    EXPECT(log->heads == 2);
    EXPECT(strcmp(log->path, "/two") == 0);
    EXPECT(log->body_len == 2);
    EXPECT(log->body[0] == 'A' && log->body[1] == 'B');
    http_session_free(log->session);
    free(log);
}

static void test_eof_mid_body(void) {
    Cap cap;
    Log *log;
    const char *req = "POST /a HTTP/1.1\r\nContent-Length: 10\r\n\r\nabc";
    memset(&cap, 0, sizeof cap);
    log = new_log(&cap);
    EXPECT(http_session_feed(log->session, (const uint8_t *)req, strlen(req)) == 0);
    EXPECT(http_session_eof(log->session) != 0);
    EXPECT(log->errors == 1);
    EXPECT(log->last_status == 400);
    EXPECT(memmem(cap.data, cap.len, "400", 3) != NULL);
    http_session_free(log->session);
    free(log);
}

static void test_bad_version(void) {
    Cap cap;
    Log *log;
    const char *req = "GET / HTTP/1.0\r\n\r\n";
    memset(&cap, 0, sizeof cap);
    log = new_log(&cap);
    EXPECT(http_session_feed(log->session, (const uint8_t *)req, strlen(req)) != 0);
    EXPECT(log->last_status == 400);
    http_session_free(log->session);
    free(log);
}

int main(void) {
    test_content_length_split();
    test_chunked();
    test_keepalive();
    test_eof_mid_body();
    test_bad_version();
    if (g_failed) {
        return 1;
    }
    puts("ok");
    return 0;
}
