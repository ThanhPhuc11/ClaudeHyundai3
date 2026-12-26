#include "frame_codec.h"
#include "mem_stream.h"
#include "router.h"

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

typedef struct Pair {
    MemBuf *in;
    MemBuf *out;
} Pair;

static int pair_read(void *ctx, uint8_t *data, size_t n, size_t *got) {
    return mem_buf_read(((Pair *)ctx)->in, data, n, got);
}

static int pair_write(void *ctx, const uint8_t *data, size_t n, size_t *wrote) {
    return mem_buf_write(((Pair *)ctx)->out, data, n, wrote);
}

static int decode_all(const uint8_t *data, size_t len, FrameView *out, int cap,
                      uint8_t store[][512], int store_cap) {
    size_t off = 0;
    int count = 0;
    while (off < len && count < cap) {
        FrameView view;
        size_t consumed = 0;
        int rc = frame_decode(data + off, len - off, &view, &consumed);
        if (rc == FRAME_NEED_MORE) {
            break;
        }
        if (rc != FRAME_OK) {
            return -1;
        }
        out[count] = view;
        if (view.length > (uint32_t)store_cap) {
            return -1;
        }
        if (view.length > 0) {
            memcpy(store[count], view.payload, view.length);
            out[count].payload = store[count];
        }
        off += consumed;
        count++;
    }
    return count;
}

static void attach(Router *router, Pair *pair) {
    ByteStream stream;
    memset(&stream, 0, sizeof stream);
    stream.read = pair_read;
    stream.write = pair_write;
    stream.ctx = pair;
    EXPECT(router_attach(router, &stream) == 0);
}

static void test_roundtrip(void) {
    MemBuf *c2r = mem_buf_new(1 << 20);
    MemBuf *r2c = mem_buf_new(1 << 20);
    MemBuf *to_bridge = mem_buf_new(1 << 20);
    MemBuf *from_bridge = mem_buf_new(1 << 20);
    Pair pair;
    LinkOps link;
    Router *router;
    const char *req =
        "POST /v1/messages HTTP/1.1\r\nHost: 192.168.4.1\r\nx-api-key: dummy\r\n"
        "Content-Length: 2\r\n\r\nhi";
    size_t wrote = 0;
    FrameView frames[8];
    uint8_t store[8][512];
    int n;
    char meta[128];
    uint8_t raw[256];
    size_t raw_len = 0;
    int meta_n;
    pair.in = c2r;
    pair.out = r2c;
    memset(&link, 0, sizeof link);
    link.read = mem_buf_read;
    link.write = mem_buf_write;
    link.ctx = NULL;
    /* Link read and write need different buffers. Use a small adapter below. */
    {
        static Pair link_pair;
        link_pair.in = from_bridge;
        link_pair.out = to_bridge;
        link.ctx = &link_pair;
        link.read = pair_read;
        link.write = pair_write;
        router = router_create(&link);
        attach(router, &pair);
        mem_buf_write(c2r, (const uint8_t *)req, strlen(req), &wrote);
        EXPECT(router_step(router) == 0);
        n = decode_all(mem_buf_data(to_bridge), mem_buf_len(to_bridge), frames, 8, store, 512);
        EXPECT(n == 3);
        EXPECT(frames[0].type == FRAME_REQ_META);
        EXPECT(frames[0].req_id == 1);
        EXPECT(memmem(frames[0].payload, frames[0].length, "/v1/messages", 12) != NULL);
        EXPECT(frames[1].type == FRAME_REQ_CHUNK);
        EXPECT(frames[1].length == 2);
        EXPECT(memcmp(frames[1].payload, "hi", 2) == 0);
        EXPECT(frames[2].type == FRAME_REQ_END);
        meta_n = snprintf(meta, sizeof meta,
                          "{\"status\":200,\"headers\":[[\"content-type\",\"text/event-stream\"]]}");
        EXPECT(frame_encode(FRAME_RESP_META, 0, 1, (const uint8_t *)meta, (uint32_t)meta_n, raw,
                            sizeof raw, &raw_len) == FRAME_OK);
        mem_buf_write(from_bridge, raw, raw_len, &wrote);
        EXPECT(frame_encode(FRAME_RESP_CHUNK, 0, 1, (const uint8_t *)"data: z\n\n", 9, raw,
                            sizeof raw, &raw_len) == FRAME_OK);
        mem_buf_write(from_bridge, raw, raw_len, &wrote);
        EXPECT(frame_encode(FRAME_RESP_END, 0, 1, NULL, 0, raw, sizeof raw, &raw_len) == FRAME_OK);
        mem_buf_write(from_bridge, raw, raw_len, &wrote);
        EXPECT(router_step(router) == 0);
        EXPECT(memmem(mem_buf_data(r2c), mem_buf_len(r2c), "200", 3) != NULL);
        EXPECT(memmem(mem_buf_data(r2c), mem_buf_len(r2c), "data: z", 7) != NULL);
        router_destroy(router);
    }
    mem_buf_free(c2r);
    mem_buf_free(r2c);
    mem_buf_free(to_bridge);
    mem_buf_free(from_bridge);
}

static void test_two_streams(void) {
    MemBuf *a_in = mem_buf_new(65536);
    MemBuf *a_out = mem_buf_new(65536);
    MemBuf *b_in = mem_buf_new(65536);
    MemBuf *b_out = mem_buf_new(65536);
    MemBuf *to_bridge = mem_buf_new(65536);
    MemBuf *from_bridge = mem_buf_new(65536);
    Pair a = {a_in, a_out};
    Pair b = {b_in, b_out};
    Pair link_pair = {from_bridge, to_bridge};
    LinkOps link;
    Router *router;
    const char *ra = "POST /one HTTP/1.1\r\nContent-Length: 1\r\n\r\nA";
    const char *rb = "POST /two HTTP/1.1\r\nContent-Length: 1\r\n\r\nB";
    size_t wrote = 0;
    FrameView frames[8];
    uint8_t store[8][512];
    int n;
    int i;
    uint32_t id_one = 0;
    uint32_t id_two = 0;
    memset(&link, 0, sizeof link);
    link.read = pair_read;
    link.write = pair_write;
    link.ctx = &link_pair;
    router = router_create(&link);
    attach(router, &a);
    attach(router, &b);
    mem_buf_write(a_in, (const uint8_t *)ra, strlen(ra), &wrote);
    mem_buf_write(b_in, (const uint8_t *)rb, strlen(rb), &wrote);
    EXPECT(router_step(router) == 0);
    n = decode_all(mem_buf_data(to_bridge), mem_buf_len(to_bridge), frames, 8, store, 512);
    EXPECT(n == 6);
    for (i = 0; i < n; i++) {
        if (frames[i].type == FRAME_REQ_META &&
            memmem(frames[i].payload, frames[i].length, "/one", 4) != NULL) {
            id_one = frames[i].req_id;
        }
        if (frames[i].type == FRAME_REQ_META &&
            memmem(frames[i].payload, frames[i].length, "/two", 4) != NULL) {
            id_two = frames[i].req_id;
        }
    }
    EXPECT(id_one != 0 && id_two != 0 && id_one != id_two);
    {
        char meta[64];
        uint8_t raw[128];
        size_t raw_len = 0;
        int meta_n = snprintf(meta, sizeof meta, "{\"status\":200,\"headers\":[]}");
        EXPECT(frame_encode(FRAME_RESP_META, 0, id_two, (const uint8_t *)meta, (uint32_t)meta_n,
                            raw, sizeof raw, &raw_len) == FRAME_OK);
        mem_buf_write(from_bridge, raw, raw_len, &wrote);
        EXPECT(frame_encode(FRAME_RESP_CHUNK, 0, id_two, (const uint8_t *)"TWO", 3, raw, sizeof raw,
                            &raw_len) == FRAME_OK);
        mem_buf_write(from_bridge, raw, raw_len, &wrote);
        EXPECT(frame_encode(FRAME_RESP_END, 0, id_two, NULL, 0, raw, sizeof raw, &raw_len) ==
               FRAME_OK);
        mem_buf_write(from_bridge, raw, raw_len, &wrote);
        EXPECT(frame_encode(FRAME_RESP_META, 0, id_one, (const uint8_t *)meta, (uint32_t)meta_n,
                            raw, sizeof raw, &raw_len) == FRAME_OK);
        mem_buf_write(from_bridge, raw, raw_len, &wrote);
        EXPECT(frame_encode(FRAME_RESP_CHUNK, 0, id_one, (const uint8_t *)"ONE", 3, raw, sizeof raw,
                            &raw_len) == FRAME_OK);
        mem_buf_write(from_bridge, raw, raw_len, &wrote);
        EXPECT(frame_encode(FRAME_RESP_END, 0, id_one, NULL, 0, raw, sizeof raw, &raw_len) ==
               FRAME_OK);
        mem_buf_write(from_bridge, raw, raw_len, &wrote);
    }
    EXPECT(router_step(router) == 0);
    EXPECT(memmem(mem_buf_data(b_out), mem_buf_len(b_out), "TWO", 3) != NULL);
    EXPECT(memmem(mem_buf_data(a_out), mem_buf_len(a_out), "ONE", 3) != NULL);
    EXPECT(memmem(mem_buf_data(a_out), mem_buf_len(a_out), "TWO", 3) == NULL);
    router_destroy(router);
    mem_buf_free(a_in);
    mem_buf_free(a_out);
    mem_buf_free(b_in);
    mem_buf_free(b_out);
    mem_buf_free(to_bridge);
    mem_buf_free(from_bridge);
}

static void test_body_limit(void) {
    enum { N = FRAME_BODY_MAX + 1 };
    MemBuf *c2r = mem_buf_new(N + 4096);
    MemBuf *r2c = mem_buf_new(65536);
    MemBuf *to_bridge = mem_buf_new(N + 65536);
    MemBuf *from_bridge = mem_buf_new(4096);
    Pair pair = {c2r, r2c};
    Pair link_pair = {from_bridge, to_bridge};
    LinkOps link;
    Router *router;
    char header[128];
    uint8_t *body;
    size_t wrote = 0;
    int header_n;
    memset(&link, 0, sizeof link);
    link.read = pair_read;
    link.write = pair_write;
    link.ctx = &link_pair;
    router = router_create(&link);
    attach(router, &pair);
    header_n = snprintf(header, sizeof header,
                        "POST /big HTTP/1.1\r\nContent-Length: %d\r\n\r\n", N);
    body = malloc(N);
    EXPECT(body != NULL);
    memset(body, 'x', N);
    mem_buf_write(c2r, (const uint8_t *)header, (size_t)header_n, &wrote);
    mem_buf_write(c2r, body, N, &wrote);
    free(body);
    EXPECT(router_step(router) == 0);
    EXPECT(memmem(mem_buf_data(r2c), mem_buf_len(r2c), "413", 3) != NULL);
    router_destroy(router);
    mem_buf_free(c2r);
    mem_buf_free(r2c);
    mem_buf_free(to_bridge);
    mem_buf_free(from_bridge);
}

static void test_link_drop(void) {
    MemBuf *c2r = mem_buf_new(4096);
    MemBuf *r2c = mem_buf_new(4096);
    MemBuf *to_bridge = mem_buf_new(4096);
    MemBuf *from_bridge = mem_buf_new(4096);
    Pair pair = {c2r, r2c};
    Pair link_pair = {from_bridge, to_bridge};
    LinkOps link;
    Router *router;
    const char *req = "POST /a HTTP/1.1\r\nContent-Length: 1\r\n\r\nZ";
    size_t wrote = 0;
    memset(&link, 0, sizeof link);
    link.read = pair_read;
    link.write = pair_write;
    link.ctx = &link_pair;
    router = router_create(&link);
    attach(router, &pair);
    mem_buf_write(c2r, (const uint8_t *)req, strlen(req), &wrote);
    EXPECT(router_step(router) == 0);
    mem_buf_close(from_bridge);
    EXPECT(router_step(router) == -1);
    EXPECT(memmem(mem_buf_data(r2c), mem_buf_len(r2c), "502", 3) != NULL);
    router_destroy(router);
    mem_buf_free(c2r);
    mem_buf_free(r2c);
    mem_buf_free(to_bridge);
    mem_buf_free(from_bridge);
}

int main(void) {
    test_roundtrip();
    test_two_streams();
    test_body_limit();
    test_link_drop();
    if (g_failed) {
        return 1;
    }
    puts("ok");
    return 0;
}
