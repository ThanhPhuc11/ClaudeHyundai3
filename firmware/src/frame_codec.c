#include "frame_codec.h"

#include <string.h>

static void put_u16(uint8_t *p, uint16_t v) {
    p[0] = (uint8_t)(v & 0xff);
    p[1] = (uint8_t)((v >> 8) & 0xff);
}

static void put_u32(uint8_t *p, uint32_t v) {
    p[0] = (uint8_t)(v & 0xff);
    p[1] = (uint8_t)((v >> 8) & 0xff);
    p[2] = (uint8_t)((v >> 16) & 0xff);
    p[3] = (uint8_t)((v >> 24) & 0xff);
}

static uint16_t get_u16(const uint8_t *p) {
    return (uint16_t)(p[0] | ((uint16_t)p[1] << 8));
}

static uint32_t get_u32(const uint8_t *p) {
    return (uint32_t)p[0] | ((uint32_t)p[1] << 8) | ((uint32_t)p[2] << 16) |
           ((uint32_t)p[3] << 24);
}

int frame_payload_ok(uint8_t type, uint32_t length) {
    if (type == FRAME_REQ_CHUNK || type == FRAME_RESP_CHUNK) {
        return length <= FRAME_CHUNK_MAX;
    }
    if (type == FRAME_REQ_END || type == FRAME_RESP_END) {
        return length == 0;
    }
    if (type == FRAME_REQ_META || type == FRAME_RESP_META || type == FRAME_ERROR) {
        return length <= FRAME_META_MAX;
    }
    return 0;
}

int frame_encode(uint8_t type, uint16_t flags, uint32_t req_id,
                 const uint8_t *payload, uint32_t length,
                 uint8_t *out, size_t out_cap, size_t *out_len) {
    if (!frame_payload_ok(type, length)) {
        return FRAME_ERR;
    }
    if (length > 0 && payload == NULL) {
        return FRAME_ERR;
    }
    if (out_cap < FRAME_HEADER_SIZE + (size_t)length) {
        return FRAME_ERR;
    }
    put_u32(out, FRAME_MAGIC);
    out[4] = FRAME_VERSION;
    out[5] = type;
    put_u16(out + 6, flags);
    put_u32(out + 8, req_id);
    put_u32(out + 12, length);
    if (length > 0) {
        memcpy(out + FRAME_HEADER_SIZE, payload, length);
    }
    *out_len = FRAME_HEADER_SIZE + (size_t)length;
    return FRAME_OK;
}

int frame_decode(const uint8_t *buf, size_t len, FrameView *view, size_t *consumed) {
    uint32_t length;
    if (len < FRAME_HEADER_SIZE) {
        return FRAME_NEED_MORE;
    }
    if (get_u32(buf) != FRAME_MAGIC || buf[4] != FRAME_VERSION) {
        return FRAME_ERR;
    }
    length = get_u32(buf + 12);
    if (!frame_payload_ok(buf[5], length)) {
        return FRAME_ERR;
    }
    if (len < FRAME_HEADER_SIZE + (size_t)length) {
        return FRAME_NEED_MORE;
    }
    view->type = buf[5];
    view->flags = get_u16(buf + 6);
    view->req_id = get_u32(buf + 8);
    view->length = length;
    view->payload = length ? buf + FRAME_HEADER_SIZE : NULL;
    *consumed = FRAME_HEADER_SIZE + (size_t)length;
    return FRAME_OK;
}

void frame_feed_init(FrameFeed *feed) {
    feed->have = 0;
    feed->need = 0;
    feed->failed = 0;
}

static int feed_fail(FrameFeed *feed) {
    feed->failed = 1;
    feed->have = 0;
    feed->need = 0;
    return FRAME_ERR;
}

int frame_feed_push(FrameFeed *feed, const uint8_t *data, size_t n,
                    FrameHandler on_frame, void *ctx) {
    size_t off = 0;
    if (feed->failed) {
        return FRAME_ERR;
    }
    while (off < n) {
        size_t room;
        size_t take;
        if (feed->need == 0) {
            room = FRAME_HEADER_SIZE - feed->have;
        } else {
            room = feed->need - feed->have;
        }
        take = n - off;
        if (take > room) {
            take = room;
        }
        if (feed->have + take > sizeof feed->buf) {
            return feed_fail(feed);
        }
        memcpy(feed->buf + feed->have, data + off, take);
        feed->have += take;
        off += take;

        if (feed->need == 0 && feed->have == FRAME_HEADER_SIZE) {
            uint32_t length;
            if (get_u32(feed->buf) != FRAME_MAGIC || feed->buf[4] != FRAME_VERSION) {
                return feed_fail(feed);
            }
            length = get_u32(feed->buf + 12);
            if (!frame_payload_ok(feed->buf[5], length)) {
                return feed_fail(feed);
            }
            feed->need = FRAME_HEADER_SIZE + (size_t)length;
        }

        if (feed->need > 0 && feed->have == feed->need) {
            FrameView view;
            size_t consumed = 0;
            if (frame_decode(feed->buf, feed->have, &view, &consumed) != FRAME_OK) {
                return feed_fail(feed);
            }
            if (on_frame != NULL && on_frame(ctx, &view) != 0) {
                return feed_fail(feed);
            }
            feed->have = 0;
            feed->need = 0;
        }
    }
    return FRAME_OK;
}
