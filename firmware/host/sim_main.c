#include "router.h"

#include <arpa/inet.h>
#include <errno.h>
#include <fcntl.h>
#include <netinet/in.h>
#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#include <sys/socket.h>
#include <unistd.h>

#define SLOT_MAX 4
#define PEND_MAX 65536

typedef struct Sock {
    int fd;
    uint8_t pend[PEND_MAX];
    size_t pend_len;
} Sock;

static int set_nonblock(int fd) {
    int flags = fcntl(fd, F_GETFL, 0);
    if (flags < 0) {
        return -1;
    }
    return fcntl(fd, F_SETFL, flags | O_NONBLOCK);
}

static int listen_on(int port) {
    int fd = socket(AF_INET, SOCK_STREAM, 0);
    int yes = 1;
    struct sockaddr_in addr;
    if (fd < 0) {
        return -1;
    }
    setsockopt(fd, SOL_SOCKET, SO_REUSEADDR, &yes, sizeof yes);
    memset(&addr, 0, sizeof addr);
    addr.sin_family = AF_INET;
    addr.sin_port = htons((uint16_t)port);
    addr.sin_addr.s_addr = htonl(INADDR_LOOPBACK);
    if (bind(fd, (struct sockaddr *)&addr, sizeof addr) != 0 || listen(fd, 8) != 0 ||
        set_nonblock(fd) != 0) {
        close(fd);
        return -1;
    }
    return fd;
}

static int sock_flush(Sock *sock) {
    while (sock->pend_len > 0) {
        ssize_t n = send(sock->fd, sock->pend, sock->pend_len, 0);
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
    if (sock->fd < 0) {
        return -1;
    }
    if (sock->pend_len + n > PEND_MAX) {
        return -1;
    }
    memcpy(sock->pend + sock->pend_len, data, n);
    sock->pend_len += n;
    *wrote = n;
    if (sock_flush(sock) != 0) {
        return -1;
    }
    return 0;
}

static int sock_read(void *ctx, uint8_t *data, size_t n, size_t *got) {
    Sock *sock = ctx;
    ssize_t r;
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

int main(int argc, char **argv) {
    int http_port = 8080;
    int link_port = 8090;
    int http_listen;
    int link_listen;
    int i;
    Sock link_sock;
    Sock clients[SLOT_MAX];
    Router *router;
    LinkOps link_ops;
    for (i = 1; i < argc; i++) {
        if (strcmp(argv[i], "--http-port") == 0 && i + 1 < argc) {
            http_port = atoi(argv[++i]);
        } else if (strcmp(argv[i], "--link-port") == 0 && i + 1 < argc) {
            link_port = atoi(argv[++i]);
        }
    }
    http_listen = listen_on(http_port);
    link_listen = listen_on(link_port);
    if (http_listen < 0 || link_listen < 0) {
        fprintf(stderr, "bind failed\n");
        return 1;
    }
    memset(&link_sock, 0, sizeof link_sock);
    link_sock.fd = -1;
    for (i = 0; i < SLOT_MAX; i++) {
        clients[i].fd = -1;
        clients[i].pend_len = 0;
    }
    memset(&link_ops, 0, sizeof link_ops);
    link_ops.read = sock_read;
    link_ops.write = sock_write;
    link_ops.ctx = &link_sock;
    router = router_create(&link_ops);
    if (router == NULL) {
        return 1;
    }
    {
        struct sockaddr_in bound;
        socklen_t bound_len = sizeof bound;
        int http_ready = http_port;
        int link_ready = link_port;
        if (getsockname(http_listen, (struct sockaddr *)&bound, &bound_len) == 0) {
            http_ready = ntohs(bound.sin_port);
        }
        bound_len = sizeof bound;
        if (getsockname(link_listen, (struct sockaddr *)&bound, &bound_len) == 0) {
            link_ready = ntohs(bound.sin_port);
        }
        printf("ready http=%d link=%d\n", http_ready, link_ready);
    }
    fflush(stdout);
    for (;;) {
        fd_set rfds;
        fd_set wfds;
        int maxfd = http_listen;
        struct timeval tv;
        FD_ZERO(&rfds);
        FD_ZERO(&wfds);
        FD_SET(http_listen, &rfds);
        FD_SET(link_listen, &rfds);
        if (link_listen > maxfd) {
            maxfd = link_listen;
        }
        if (link_sock.fd >= 0) {
            FD_SET(link_sock.fd, &rfds);
            if (link_sock.pend_len > 0) {
                FD_SET(link_sock.fd, &wfds);
            }
            if (link_sock.fd > maxfd) {
                maxfd = link_sock.fd;
            }
        }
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
        tv.tv_usec = 200000;
        select(maxfd + 1, &rfds, &wfds, NULL, &tv);
        if (FD_ISSET(http_listen, &rfds)) {
            int fd = accept(http_listen, NULL, NULL);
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
        if (link_sock.fd < 0 && FD_ISSET(link_listen, &rfds)) {
            int fd = accept(link_listen, NULL, NULL);
            if (fd >= 0) {
                set_nonblock(fd);
                link_sock.fd = fd;
                link_sock.pend_len = 0;
            }
        }
        sock_flush(&link_sock);
        for (i = 0; i < SLOT_MAX; i++) {
            if (clients[i].fd >= 0) {
                sock_flush(&clients[i]);
            }
        }
        if (router_step(router) != 0 && link_sock.fd >= 0) {
            sock_close(&link_sock);
        }
    }
}
