#include "meta_json.h"

#include <stdio.h>
#include <string.h>

static int emit(char *out, size_t cap, size_t *o, const char *s, size_t n) {
    if (*o + n > cap) {
        return -1;
    }
    memcpy(out + *o, s, n);
    *o += n;
    return 0;
}

static int emit_str(char *out, size_t cap, size_t *o, const char *s, size_t n) {
    size_t i;
    if (emit(out, cap, o, "\"", 1) != 0) {
        return -1;
    }
    for (i = 0; i < n; i++) {
        unsigned char c = (unsigned char)s[i];
        char esc[8];
        int en;
        if (c == '"' || c == '\\') {
            esc[0] = '\\';
            esc[1] = (char)c;
            if (emit(out, cap, o, esc, 2) != 0) {
                return -1;
            }
            continue;
        }
        if (c < 0x20) {
            en = snprintf(esc, sizeof esc, "\\u%04x", c);
            if (en < 0 || emit(out, cap, o, esc, (size_t)en) != 0) {
                return -1;
            }
            continue;
        }
        if (emit(out, cap, o, (const char *)&c, 1) != 0) {
            return -1;
        }
    }
    return emit(out, cap, o, "\"", 1);
}

int meta_write_request(char *out, size_t cap, const HttpHead *head, size_t *out_len) {
    size_t o = 0;
    int i;
    if (emit(out, cap, &o, "{\"method\":", 10) != 0 ||
        emit_str(out, cap, &o, head->method, strlen(head->method)) != 0 ||
        emit(out, cap, &o, ",\"path\":", 8) != 0 ||
        emit_str(out, cap, &o, head->path, strlen(head->path)) != 0 ||
        emit(out, cap, &o, ",\"query\":", 9) != 0 ||
        emit_str(out, cap, &o, head->query, strlen(head->query)) != 0 ||
        emit(out, cap, &o, ",\"headers\":[", 12) != 0) {
        return -1;
    }
    for (i = 0; i < head->header_count; i++) {
        if (i > 0 && emit(out, cap, &o, ",", 1) != 0) {
            return -1;
        }
        if (emit(out, cap, &o, "[", 1) != 0 ||
            emit_str(out, cap, &o, head->headers[i].name, head->headers[i].name_len) != 0 ||
            emit(out, cap, &o, ",", 1) != 0 ||
            emit_str(out, cap, &o, head->headers[i].value, head->headers[i].value_len) != 0 ||
            emit(out, cap, &o, "]", 1) != 0) {
            return -1;
        }
    }
    if (emit(out, cap, &o, "]}", 2) != 0) {
        return -1;
    }
    *out_len = o;
    return 0;
}

static const char *skip_ws(const char *p, const char *end) {
    while (p < end && (*p == ' ' || *p == '\n' || *p == '\r' || *p == '\t')) {
        p++;
    }
    return p;
}

static int parse_string(const char **pp, const char *end, char *dest, size_t dest_cap, size_t *out_len) {
    const char *p = *pp;
    size_t n = 0;
    if (p >= end || *p != '"') {
        return -1;
    }
    p++;
    while (p < end && *p != '"') {
        char c = *p++;
        if (c == '\\') {
            if (p >= end) {
                return -1;
            }
            c = *p++;
            if (c == 'u') {
                if (p + 4 > end) {
                    return -1;
                }
                c = '?';
                p += 4;
            }
        }
        if (n + 1 >= dest_cap) {
            return -1;
        }
        dest[n++] = c;
    }
    if (p >= end || *p != '"') {
        return -1;
    }
    dest[n] = '\0';
    *out_len = n;
    *pp = p + 1;
    return 0;
}

static int store_str(MetaResponse *out, const char *tmp, size_t n, const char **ptr) {
    if (out->storage_used + n + 1 > sizeof out->storage) {
        return -1;
    }
    memcpy(out->storage + out->storage_used, tmp, n + 1);
    *ptr = out->storage + out->storage_used;
    out->storage_used += n + 1;
    return 0;
}

int meta_parse_response(const char *json, size_t len, MetaResponse *out) {
    const char *p = json;
    const char *end = json + len;
    char key[64];
    char tmp[1024];
    size_t key_len = 0;
    size_t tmp_len = 0;
    memset(out, 0, sizeof *out);
    out->status = -1;
    p = skip_ws(p, end);
    if (p >= end || *p != '{') {
        return -1;
    }
    p++;
    while (p < end) {
        p = skip_ws(p, end);
        if (p < end && *p == '}') {
            return out->status >= 0 ? 0 : -1;
        }
        if (parse_string(&p, end, key, sizeof key, &key_len) != 0) {
            return -1;
        }
        p = skip_ws(p, end);
        if (p >= end || *p != ':') {
            return -1;
        }
        p++;
        p = skip_ws(p, end);
        if (strcmp(key, "status") == 0) {
            int v = 0;
            if (p >= end || *p < '0' || *p > '9') {
                return -1;
            }
            while (p < end && *p >= '0' && *p <= '9') {
                v = v * 10 + (*p - '0');
                p++;
            }
            out->status = v;
        } else if (strcmp(key, "headers") == 0) {
            if (p >= end || *p != '[') {
                return -1;
            }
            p++;
            while (p < end) {
                HttpHeader *h;
                p = skip_ws(p, end);
                if (p < end && *p == ']') {
                    p++;
                    break;
                }
                if (p < end && *p == ',') {
                    p++;
                    continue;
                }
                if (p >= end || *p != '[') {
                    return -1;
                }
                p++;
                if (out->header_count >= HTTP_MAX_HEADERS) {
                    return -1;
                }
                h = &out->headers[out->header_count];
                p = skip_ws(p, end);
                if (parse_string(&p, end, tmp, sizeof tmp, &tmp_len) != 0 ||
                    store_str(out, tmp, tmp_len, &h->name) != 0) {
                    return -1;
                }
                h->name_len = tmp_len;
                p = skip_ws(p, end);
                if (p >= end || *p != ',') {
                    return -1;
                }
                p++;
                p = skip_ws(p, end);
                if (parse_string(&p, end, tmp, sizeof tmp, &tmp_len) != 0 ||
                    store_str(out, tmp, tmp_len, &h->value) != 0) {
                    return -1;
                }
                h->value_len = tmp_len;
                p = skip_ws(p, end);
                if (p >= end || *p != ']') {
                    return -1;
                }
                p++;
                out->header_count++;
            }
        } else {
            return -1;
        }
        p = skip_ws(p, end);
        if (p < end && *p == ',') {
            p++;
        }
    }
    return -1;
}
