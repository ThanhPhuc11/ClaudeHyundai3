#pragma once

#include <stddef.h>
#include <stdint.h>

#define FRAME_MAGIC 0x314C4552u
#define FRAME_VERSION 1u
#define FRAME_HEADER_SIZE 16u
#define FRAME_CHUNK_MAX 4096u
#define FRAME_META_MAX 16384u
#define FRAME_BODY_MAX (1024u * 1024u)

enum FrameType {
    FRAME_REQ_META = 1,
    FRAME_REQ_CHUNK = 2,
    FRAME_REQ_END = 3,
    FRAME_RESP_META = 4,
    FRAME_RESP_CHUNK = 5,
    FRAME_RESP_END = 6,
    FRAME_ERROR = 7
};

enum FrameStatus {
    FRAME_OK = 0,
    FRAME_NEED_MORE = 1,
    FRAME_ERR = -1
};

typedef struct FrameView {
    uint8_t type;
    uint16_t flags;
    uint32_t req_id;
    const uint8_t *payload;
    uint32_t length;
} FrameView;

/* Payload pointer is valid until the next push that overwrites the feed buffer.
   Handlers must copy anything they keep. */
typedef int (*FrameHandler)(void *ctx, const FrameView *frame);

typedef struct FrameFeed {
    uint8_t buf[FRAME_HEADER_SIZE + FRAME_META_MAX];
    size_t have;
    size_t need; /* 0 while the 16-byte header is incomplete */
    int failed;
} FrameFeed;

int frame_payload_ok(uint8_t type, uint32_t length);

int frame_encode(uint8_t type, uint16_t flags, uint32_t req_id,
                 const uint8_t *payload, uint32_t length,
                 uint8_t *out, size_t out_cap, size_t *out_len);

/* Decode one frame at the start of buf. *consumed is the frame size. */
int frame_decode(const uint8_t *buf, size_t len, FrameView *view, size_t *consumed);

void frame_feed_init(FrameFeed *feed);

/* 0 = ok (zero or more frames delivered), -1 = bad magic, illegal length, or handler error.
   On error the feed is reset and must not be reused for the rest of the connection. */
int frame_feed_push(FrameFeed *feed, const uint8_t *data, size_t n,
                    FrameHandler on_frame, void *ctx);
