#include "usb_cdc.h"
#include "wifi_ap.h"

#include <errno.h>
#include <fcntl.h>
#include <string.h>

#include "esp_event.h"
#include "esp_log.h"
#include "esp_netif.h"
#include "esp_system.h"
#include "freertos/FreeRTOS.h"
#include "lwip/sockets.h"
#include "nvs_flash.h"
#include "router.h"

#define SLOT_MAX 4
#define PEND_MAX 16384

static const char *TAG = "relay";

typedef struct Sock {
    int fd;
    uint8_t pend[PEND_MAX];
    size_t pend_len;
} Sock;

/* 4 * 16 KB. Main task stack is 3584 bytes, so this stays in BSS. */
static Sock clients[SLOT_MAX];

static int set_nonblock(int fd) {
    int flags = fcntl(fd, F_GETFL, 0);
    if (flags < 0) {
        return -1;
    }
    return fcntl(fd, F_SETFL, flags | O_NONBLOCK);
}

static int listen_http(void) {
    int fd = socket(AF_INET, SOCK_STREAM, 0);
    int yes = 1;
    struct sockaddr_in addr;
    if (fd < 0) {
        return -1;
    }
    setsockopt(fd, SOL_SOCKET, SO_REUSEADDR, &yes, sizeof yes);
    memset(&addr, 0, sizeof addr);
    addr.sin_family = AF_INET;
    addr.sin_port = htons(80);
    addr.sin_addr.s_addr = htonl(INADDR_ANY);
    if (bind(fd, (struct sockaddr *)&addr, sizeof addr) != 0 || listen(fd, 4) != 0 ||
        set_nonblock(fd) != 0) {
        close(fd);
        return -1;
    }
    return fd;
}

static int sock_flush(Sock *sock) {
    while (sock->pend_len > 0 && sock->fd >= 0) {
        int n = send(sock->fd, sock->pend, sock->pend_len, 0);
        if (n < 0 && (errno == EAGAIN || errno == EWOULDBLOCK)) {
            return 0;
        }
        if (n < 0) {
            return -1;
        }
        memmove(sock->pend, sock->pend + n, sock->pend_len - (size_t)n);
        sock->pend_len -= (size_t)n;
    }
    return 0;
}

static int sock_write(void *ctx, const uint8_t *data, size_t n, size_t *wrote) {
    Sock *sock = ctx;
    if (sock->fd < 0 || sock->pend_len + n > PEND_MAX) {
        return -1;
    }
    memcpy(sock->pend + sock->pend_len, data, n);
    sock->pend_len += n;
    *wrote = n;
    return sock_flush(sock);
}

static int sock_read(void *ctx, uint8_t *data, size_t n, size_t *got) {
    Sock *sock = ctx;
    int r;
    if (sock->fd < 0) {
        return 1;
    }
    r = recv(sock->fd, data, n, 0);
    if (r < 0 && (errno == EAGAIN || errno == EWOULDBLOCK)) {
        return 1;
    }
    if (r < 0) {
        return -1;
    }
    *got = (size_t)r;
    return 0;
}

static void sock_close(void *ctx) {
    Sock *sock = ctx;
    if (sock->fd >= 0) {
        sock_flush(sock);
        close(sock->fd);
        sock->fd = -1;
    }
}

void app_main(void) {
    esp_err_t err = nvs_flash_init();
    int listen_fd;
    int i;
    LinkOps link;
    Router *router;
    if (err == ESP_ERR_NVS_NO_FREE_PAGES || err == ESP_ERR_NVS_NEW_VERSION_FOUND) {
        ESP_ERROR_CHECK(nvs_flash_erase());
        err = nvs_flash_init();
    }
    ESP_ERROR_CHECK(err);
    ESP_ERROR_CHECK(esp_netif_init());
    ESP_ERROR_CHECK(esp_event_loop_create_default());
    wifi_ap_start();
    usb_cdc_start();
    listen_fd = listen_http();
    if (listen_fd < 0) {
        ESP_LOGE(TAG, "port 80 failed");
        return;
    }
    for (i = 0; i < SLOT_MAX; i++) {
        clients[i].fd = -1;
        clients[i].pend_len = 0;
    }
    usb_cdc_bind(&link);
    router = router_create(&link);
    ESP_LOGI(TAG, "http://192.168.4.1");
    for (;;) {
        fd_set rfds;
        fd_set wfds;
        struct timeval tv;
        int maxfd = listen_fd;
        FD_ZERO(&rfds);
        FD_ZERO(&wfds);
        FD_SET(listen_fd, &rfds);
        for (i = 0; i < SLOT_MAX; i++) {
            if (clients[i].fd < 0) {
                continue;
            }
            FD_SET(clients[i].fd, &rfds);
            if (clients[i].pend_len > 0) {
                FD_SET(clients[i].fd, &wfds);
            }
            if (clients[i].fd > maxfd) {
                maxfd = clients[i].fd;
            }
        }
        tv.tv_sec = 0;
        tv.tv_usec = 50000;
        select(maxfd + 1, &rfds, &wfds, NULL, &tv);
        if (FD_ISSET(listen_fd, &rfds)) {
            int fd = accept(listen_fd, NULL, NULL);
            if (fd >= 0) {
                int slot = -1;
                set_nonblock(fd);
                for (i = 0; i < SLOT_MAX; i++) {
                    if (clients[i].fd < 0) {
                        slot = i;
                        break;
                    }
                }
                if (slot < 0) {
                    close(fd);
                } else {
                    ByteStream stream;
                    clients[slot].fd = fd;
                    clients[slot].pend_len = 0;
                    memset(&stream, 0, sizeof stream);
                    stream.read = sock_read;
                    stream.write = sock_write;
                    stream.close = sock_close;
                    stream.ctx = &clients[slot];
                    if (router_attach(router, &stream) != 0) {
                        close(fd);
                        clients[slot].fd = -1;
                    }
                }
            }
        }
        for (i = 0; i < SLOT_MAX; i++) {
            if (clients[i].fd >= 0) {
                sock_flush(&clients[i]);
            }
        }
        if (router_step(router) != 0) {
            ESP_LOGE(TAG, "usb link failed, restart");
            esp_restart();
        }
    }
}
