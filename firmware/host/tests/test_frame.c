#include "frame_codec.h"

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

static int hex_nibble(char c) {
    if (c >= '0' && c <= '9') {
        return c - '0';
    }
    if (c >= 'a' && c <= 'f') {
        return c - 'a' + 10;
    }
    if (c >= 'A' && c <= 'F') {
        return c - 'A' + 10;
    }
    return -1;
}

static size_t unhex(const char *hex, uint8_t *out, size_t cap) {
    size_t n = 0;
    if (hex == NULL) {
        return 0;
    }
    while (hex[0] != '\0' && hex[1] != '\0' && n < cap) {
        int hi = hex_nibble(hex[0]);
        int lo = hex_nibble(hex[1]);
        if (hi < 0 || lo < 0) {
            break;
        }
        out[n++] = (uint8_t)((hi << 4) | lo);
        hex += 2;
    }
    return n;
}

static char *read_file(const char *path) {
    FILE *f = fopen(path, "rb");
    long n;
    char *buf;
    if (f == NULL) {
        return NULL;
    }
    fseek(f, 0, SEEK_END);
    n = ftell(f);
    fseek(f, 0, SEEK_SET);
    buf = malloc((size_t)n + 1);
    if (buf == NULL) {
        fclose(f);
        return NULL;
    }
    if (fread(buf, 1, (size_t)n, f) != (size_t)n) {
        free(buf);
        fclose(f);
        return NULL;
    }
    buf[n] = '\0';
    fclose(f);
    return buf;
}

/* Skip one JSON value. Strings ignore escaped quotes well enough for this file. */
static const char *skip_value(const char *p) {
    if (*p == '"') {
        p++;
        while (*p != '\0' && *p != '"') {
            if (*p == '\\' && p[1] != '\0') {
                p += 2;
                continue;
            }
            p++;
        }
        return *p == '"' ? p + 1 : p;
    }
    if (*p == '{') {
        int depth = 0;
        do {
            if (*p == '{') {
                depth++;
            } else if (*p == '}') {
                depth--;
            } else if (*p == '"') {
                p = skip_value(p) - 1;
            }
            p++;
        } while (*p != '\0' && depth > 0);
        return p;
    }
    if (*p == '[') {
        int depth = 0;
        do {
            if (*p == '[') {
                depth++;
            } else if (*p == ']') {
                depth--;
            } else if (*p == '"') {
                p = skip_value(p) - 1;
            }
            p++;
        } while (*p != '\0' && depth > 0);
        return p;
    }
    while (*p == '-' || (*p >= '0' && *p <= '9')) {
        p++;
    }
    if (strncmp(p, "true", 4) == 0) {
        return p + 4;
    }
    if (strncmp(p, "false", 5) == 0) {
        return p + 5;
    }
    return p;
}

static const char *object_field(const char *obj, const char *key, const char **value) {
    const char *p = obj;
    if (*p != '{') {
        return NULL;
    }
    p++;
    while (*p != '\0') {
        while (*p == ' ' || *p == '\n' || *p == '\r' || *p == '\t' || *p == ',') {
            p++;
        }
        if (*p == '}') {
            return NULL;
        }
        if (*p != '"') {
            return NULL;
        }
        {
            const char *key_end;
            size_t key_len;
            int match;
            p++;
            key_end = strchr(p, '"');
            if (key_end == NULL) {
                return NULL;
            }
            key_len = (size_t)(key_end - p);
            match = strlen(key) == key_len && strncmp(p, key, key_len) == 0;
            p = key_end + 1;
            while (*p == ' ' || *p == '\n' || *p == ':') {
                p++;
            }
            if (match) {
                *value = p;
                return p;
            }
            p = skip_value(p);
        }
    }
    return NULL;
}

static int json_int(const char *p) {
    return atoi(p);
}

static void json_string(const char *p, char *out, size_t cap) {
    size_t n = 0;
    if (*p != '"') {
        out[0] = '\0';
        return;
    }
    p++;
    while (*p != '\0' && *p != '"' && n + 1 < cap) {
        out[n++] = *p++;
    }
    out[n] = '\0';
}

typedef struct GotFrames {
    FrameView items[8];
    uint8_t payload[8][64];
    int count;
    int err;
} GotFrames;

static int on_got(void *ctx, const FrameView *frame) {
    GotFrames *got = ctx;
    if (got->count >= 8 || frame->length > 64) {
        got->err = 1;
        return -1;
    }
    got->items[got->count] = *frame;
    if (frame->length > 0) {
        memcpy(got->payload[got->count], frame->payload, frame->length);
        got->items[got->count].payload = got->payload[got->count];
    }
    got->count++;
    return 0;
}

static void test_encode_cases(const char *json) {
    const char *encode = NULL;
    const char *p;
    EXPECT(object_field(json, "encode", &encode) != NULL);
    EXPECT(*encode == '[');
    p = encode + 1;
    while (*p != '\0' && *p != ']') {
        const char *obj;
        const char *type_s = NULL;
        const char *flags_s = NULL;
        const char *id_s = NULL;
        const char *payload_s = NULL;
        const char *bytes_s = NULL;
        char payload_hex[256];
        char bytes_hex[1024];
        uint8_t payload[128];
        uint8_t expect[512];
        uint8_t got[512];
        size_t payload_len;
        size_t expect_len;
        size_t got_len = 0;
        FrameView view;
        size_t consumed = 0;
        while (*p == ' ' || *p == '\n' || *p == ',') {
            p++;
        }
        if (*p == ']') {
            break;
        }
        EXPECT(*p == '{');
        obj = p;
        p = skip_value(p);
        EXPECT(object_field(obj, "type", &type_s));
        EXPECT(object_field(obj, "flags", &flags_s));
        EXPECT(object_field(obj, "req_id", &id_s));
        EXPECT(object_field(obj, "payload_hex", &payload_s));
        EXPECT(object_field(obj, "bytes_hex", &bytes_s));
        json_string(payload_s, payload_hex, sizeof payload_hex);
        json_string(bytes_s, bytes_hex, sizeof bytes_hex);
        payload_len = unhex(payload_hex, payload, sizeof payload);
        expect_len = unhex(bytes_hex, expect, sizeof expect);
        EXPECT(frame_encode((uint8_t)json_int(type_s), (uint16_t)json_int(flags_s),
                            (uint32_t)json_int(id_s), payload_len ? payload : NULL,
                            (uint32_t)payload_len, got, sizeof got, &got_len) == FRAME_OK);
        EXPECT(got_len == expect_len);
        EXPECT(memcmp(got, expect, expect_len) == 0);
        EXPECT(frame_decode(expect, expect_len, &view, &consumed) == FRAME_OK);
        EXPECT(consumed == expect_len);
        EXPECT(view.type == (uint8_t)json_int(type_s));
        EXPECT(view.flags == (uint16_t)json_int(flags_s));
        EXPECT(view.req_id == (uint32_t)json_int(id_s));
        EXPECT(view.length == payload_len);
    }
}

static const char *array_next_string(const char **pp, char *out, size_t cap) {
    const char *p = *pp;
    while (*p == ' ' || *p == '\n' || *p == ',') {
        p++;
    }
    if (*p == ']') {
        *pp = p;
        return NULL;
    }
    json_string(p, out, cap);
    *pp = skip_value(p);
    return out;
}

static void test_feed_cases(const char *json) {
    const char *feed = NULL;
    const char *p;
    EXPECT(object_field(json, "feed", &feed) != NULL);
    p = feed + 1;
    while (*p != '\0') {
        const char *obj;
        const char *chunks_s = NULL;
        const char *ok_s = NULL;
        const char *frames_s = NULL;
        const char *cp;
        const char *fp;
        FrameFeed feed_state;
        GotFrames got;
        int push_rc = FRAME_OK;
        char hex[1024];
        uint8_t chunk[512];
        while (*p == ' ' || *p == '\n' || *p == ',') {
            p++;
        }
        if (*p == ']') {
            break;
        }
        EXPECT(*p == '{');
        obj = p;
        p = skip_value(p);
        EXPECT(object_field(obj, "chunks_hex", &chunks_s));
        EXPECT(object_field(obj, "ok", &ok_s));
        EXPECT(object_field(obj, "frames", &frames_s));
        frame_feed_init(&feed_state);
        memset(&got, 0, sizeof got);
        cp = chunks_s + 1;
        while (array_next_string(&cp, hex, sizeof hex) != NULL) {
            size_t n = unhex(hex, chunk, sizeof chunk);
            int rc = frame_feed_push(&feed_state, chunk, n, on_got, &got);
            if (rc != FRAME_OK) {
                push_rc = rc;
                break;
            }
        }
        if (*ok_s == 't') {
            EXPECT(push_rc == FRAME_OK);
        } else {
            EXPECT(push_rc == FRAME_ERR);
        }
        fp = frames_s + 1;
        {
            int index = 0;
            while (*fp != '\0') {
                const char *fobj;
                const char *type_s = NULL;
                const char *flags_s = NULL;
                const char *id_s = NULL;
                const char *payload_s = NULL;
                char payload_hex[128];
                uint8_t payload[64];
                size_t payload_len;
                while (*fp == ' ' || *fp == '\n' || *fp == ',') {
                    fp++;
                }
                if (*fp == ']') {
                    break;
                }
                EXPECT(*fp == '{');
                fobj = fp;
                fp = skip_value(fp);
                EXPECT(object_field(fobj, "type", &type_s));
                EXPECT(object_field(fobj, "flags", &flags_s));
                EXPECT(object_field(fobj, "req_id", &id_s));
                EXPECT(object_field(fobj, "payload_hex", &payload_s));
                json_string(payload_s, payload_hex, sizeof payload_hex);
                payload_len = unhex(payload_hex, payload, sizeof payload);
                EXPECT(index < got.count);
                EXPECT(got.items[index].type == (uint8_t)json_int(type_s));
                EXPECT(got.items[index].flags == (uint16_t)json_int(flags_s));
                EXPECT(got.items[index].req_id == (uint32_t)json_int(id_s));
                EXPECT(got.items[index].length == payload_len);
                if (payload_len > 0) {
                    EXPECT(memcmp(got.items[index].payload, payload, payload_len) == 0);
                }
                index++;
            }
            EXPECT(index == got.count);
        }
    }
}

int main(void) {
    char *json = read_file(VECTORS_PATH);
    if (json == NULL) {
        fprintf(stderr, "cannot read %s\n", VECTORS_PATH);
        return 1;
    }
    test_encode_cases(json);
    test_feed_cases(json);
    free(json);
    if (g_failed) {
        return 1;
    }
    puts("ok");
    return 0;
}
