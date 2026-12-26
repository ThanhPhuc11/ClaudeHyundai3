#include "router.h"

#include "frame_codec.h"
#include "http_session.h"
#include "meta_json.h"

#include <stdlib.h>
#include <string.h>

#define ROUTER_CONN_MAX 4

typedef struct Router Router;

typedef struct Conn {
    int used;
    int done;
    uint32_t req_id;
    ByteStream client;
    HttpSession *http;
    Router *router;
    size_t body_bytes;
} Conn;

struct Router {
    LinkOps link;
    int link_dead;
    Conn conns[ROUTER_CONN_MAX];
    FrameFeed feed;
    uint8_t raw[FRAME_HEADER_SIZE + FRAME_META_MAX];
    uint8_t io[2048];
    char json[META_JSON_MAX];
    MetaResponse meta;
};

static Conn *conn_by_id(Router *router, uint32_t req_id) {
    int i;
    for (i = 0; i < ROUTER_CONN_MAX; i++) {
        if (router->conns[i].used && router->conns[i].req_id == req_id) {
            return &router->conns[i];
        }
    }
    return NULL;
}

static int send_frame(Router *router, uint8_t type, uint16_t flags, uint32_t req_id,
                      const uint8_t *payload, uint32_t length) {
    size_t n = 0;
    size_t off = 0;
    if (router->link_dead) {
        return -1;
    }
    if (frame_encode(type, flags, req_id, payload, length, router->raw, sizeof router->raw, &n) !=
        FRAME_OK) {
        return -1;
    }
    while (off < n) {
        size_t wrote = 0;
        int rc = router->link.write(router->link.ctx, router->raw + off, n - off, &wrote);
        if (rc != 0 || wrote == 0) {
            router->link_dead = 1;
            return -1;
        }
        off += wrote;
    }
    return 0;
}

static int on_head(void *ctx, const HttpHead *head) {
    Conn *conn = ctx;
    size_t n = 0;
    conn->body_bytes = 0;
    if (meta_write_request(conn->router->json, sizeof conn->router->json, head, &n) != 0) {
        return -1;
    }
    if (send_frame(conn->router, FRAME_REQ_META, 0, conn->req_id, (const uint8_t *)conn->router->json,
                   (uint32_t)n) != 0) {
        return -1;
    }
    return 0;
}

static int on_body(void *ctx, const uint8_t *data, size_t n) {
    Conn *conn = ctx;
    size_t off = 0;
    if (conn->body_bytes + n > FRAME_BODY_MAX) {
        static const char msg[] = "body too large";
        send_frame(conn->router, FRAME_ERROR, 0, conn->req_id, (const uint8_t *)msg,
                   (uint32_t)(sizeof msg - 1));
        http_session_reject(conn->http, 413);
        conn->done = 1;
        return -1;
    }
    while (off < n) {
        size_t take = n - off;
        if (take > FRAME_CHUNK_MAX) {
            take = FRAME_CHUNK_MAX;
        }
        if (send_frame(conn->router, FRAME_REQ_CHUNK, 0, conn->req_id, data + off,
                       (uint32_t)take) != 0) {
            return -1;
        }
        conn->body_bytes += take;
        off += take;
    }
    return 0;
}

static int on_end(void *ctx) {
    Conn *conn = ctx;
    return send_frame(conn->router, FRAME_REQ_END, 0, conn->req_id, NULL, 0);
}

static int on_error(void *ctx, int status, const char *msg) {
    Conn *conn = ctx;
    (void)msg;
    http_session_reject(conn->http, status);
    conn->done = 1;
    return 0;
}

static void release_conn(Conn *conn) {
    if (conn->http != NULL) {
        http_session_free(conn->http);
        conn->http = NULL;
    }
    if (conn->client.close != NULL) {
        conn->client.close(conn->client.ctx);
        conn->client.close = NULL;
    }
    conn->used = 0;
    conn->done = 1;
}

static int on_link_frame(void *ctx, const FrameView *frame) {
    Router *router = ctx;
    Conn *conn = conn_by_id(router, frame->req_id);
    MetaResponse *meta = &router->meta;
    if (conn == NULL || conn->done || conn->http == NULL) {
        return 0;
    }
    if (frame->type == FRAME_RESP_META) {
        if (frame->payload == NULL ||
            meta_parse_response((const char *)frame->payload, frame->length, meta) != 0 ||
            http_session_reply(conn->http, meta->status, meta->headers, meta->header_count) != 0) {
            http_session_reject(conn->http, 502);
            conn->done = 1;
            return 0;
        }
        return 0;
    }
    if (frame->type == FRAME_RESP_CHUNK) {
        if (http_session_reply_chunk(conn->http, frame->payload, frame->length) != 0) {
            conn->done = 1;
            return -1;
        }
        return 0;
    }
    if (frame->type == FRAME_RESP_END) {
        if (http_session_reply_end(conn->http) != 0) {
            conn->done = 1;
            return -1;
        }
        return 0;
    }
    if (frame->type == FRAME_ERROR) {
        int status = (frame->flags & 1u) != 0 ? 504 : 502;
        if (!http_session_response_started(conn->http)) {
            http_session_reject(conn->http, status);
        }
        conn->done = 1;
        return 0;
    }
    return 0;
}

static void sweep_done(Router *router) {
    int i;
    for (i = 0; i < ROUTER_CONN_MAX; i++) {
        if (router->conns[i].used && router->conns[i].done) {
            release_conn(&router->conns[i]);
        }
    }
}

static void fail_open_clients(Router *router) {
    int i;
    for (i = 0; i < ROUTER_CONN_MAX; i++) {
        Conn *conn = &router->conns[i];
        if (!conn->used || conn->done || conn->http == NULL) {
            continue;
        }
        if (!http_session_response_started(conn->http)) {
            http_session_reject(conn->http, 502);
        }
        conn->done = 1;
    }
}

Router *router_create(const LinkOps *link) {
    Router *router = calloc(1, sizeof(*router));
    if (router == NULL) {
        return NULL;
    }
    if (link != NULL) {
        router->link = *link;
    }
    frame_feed_init(&router->feed);
    return router;
}

void router_destroy(Router *router) {
    int i;
    if (router == NULL) {
        return;
    }
    for (i = 0; i < ROUTER_CONN_MAX; i++) {
        if (router->conns[i].used) {
            release_conn(&router->conns[i]);
        }
    }
    free(router);
}

int router_attach(Router *router, const ByteStream *client) {
    int i;
    Conn *conn;
    HttpHandlers handlers;
    for (i = 0; i < ROUTER_CONN_MAX; i++) {
        if (!router->conns[i].used) {
            break;
        }
    }
    if (i == ROUTER_CONN_MAX) {
        return -1;
    }
    conn = &router->conns[i];
    memset(conn, 0, sizeof *conn);
    conn->used = 1;
    conn->req_id = (uint32_t)(i + 1);
    conn->client = *client;
    conn->router = router;
    memset(&handlers, 0, sizeof handlers);
    handlers.on_head = on_head;
    handlers.on_body = on_body;
    handlers.on_end = on_end;
    handlers.on_error = on_error;
    handlers.ctx = conn;
    conn->http = http_session_new(&conn->client, &handlers);
    if (conn->http == NULL) {
        conn->used = 0;
        return -1;
    }
    return 0;
}

int router_step(Router *router) {
    int i;
    uint8_t *buf = router->io;
    if (router->link_dead) {
        return -1;
    }
    for (i = 0; i < ROUTER_CONN_MAX; i++) {
        Conn *conn = &router->conns[i];
        size_t got = 0;
        int rc;
        if (!conn->used || conn->done) {
            continue;
        }
        for (;;) {
            got = 0;
            rc = conn->client.read(conn->client.ctx, buf, sizeof router->io, &got);
            if (rc > 0) {
                break;
            }
            if (rc < 0) {
                if (!http_session_response_started(conn->http)) {
                    http_session_reject(conn->http, 502);
                }
                conn->done = 1;
                break;
            }
            if (got == 0) {
                http_session_eof(conn->http);
                conn->done = 1;
                break;
            }
            if (http_session_feed(conn->http, buf, got) != 0) {
                conn->done = 1;
                break;
            }
        }
    }
    if (router->link.read == NULL) {
        return router->link_dead ? -1 : 0;
    }
    for (;;) {
        size_t got = 0;
        int rc = router->link.read(router->link.ctx, buf, sizeof router->io, &got);
        if (rc > 0) {
            break;
        }
        if (rc < 0 || got == 0) {
            router->link_dead = 1;
            fail_open_clients(router);
            sweep_done(router);
            return -1;
        }
        if (frame_feed_push(&router->feed, buf, got, on_link_frame, router) != FRAME_OK) {
            router->link_dead = 1;
            fail_open_clients(router);
            sweep_done(router);
            return -1;
        }
        if (got < sizeof router->io) {
            break;
        }
    }
    sweep_done(router);
    return router->link_dead ? -1 : 0;
}
