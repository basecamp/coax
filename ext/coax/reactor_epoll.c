#include "reactor.h"

#ifdef __linux__

#include <stdlib.h>
#include <sys/epoll.h>
#include <unistd.h>
#include <errno.h>

struct coax_poller {
    int epfd;
};

coax_poller_t *coax_poller_create(void) {
    coax_poller_t *p = (coax_poller_t *)calloc(1, sizeof(*p));
    if (!p) return NULL;
    p->epfd = epoll_create1(EPOLL_CLOEXEC);
    if (p->epfd < 0) {
        free(p);
        return NULL;
    }
    return p;
}

void coax_poller_destroy(coax_poller_t *p) {
    if (!p) return;
    if (p->epfd >= 0) close(p->epfd);
    free(p);
}

static uint32_t to_ep_events(uint8_t ev) {
    uint32_t out = 0;
    if (ev & COAX_EV_READ)  out |= EPOLLIN | EPOLLRDHUP;
    if (ev & COAX_EV_WRITE) out |= EPOLLOUT;
    return out;
}

int coax_poller_add(coax_poller_t *p, coax_sock_t fd, uint64_t udata, uint8_t events) {
    struct epoll_event ee;
    ee.events = to_ep_events(events);
    ee.data.u64 = udata;
    return epoll_ctl(p->epfd, EPOLL_CTL_ADD, fd, &ee);
}

int coax_poller_mod(coax_poller_t *p, coax_sock_t fd, uint64_t udata, uint8_t events) {
    struct epoll_event ee;
    ee.events = to_ep_events(events);
    ee.data.u64 = udata;
    return epoll_ctl(p->epfd, EPOLL_CTL_MOD, fd, &ee);
}

int coax_poller_del(coax_poller_t *p, coax_sock_t fd) {
    return epoll_ctl(p->epfd, EPOLL_CTL_DEL, fd, NULL);
}

int coax_poller_wait(coax_poller_t *p, coax_poll_event_t *out, int max_events, int timeout_ms) {
    struct epoll_event evs[128];
    if (max_events > 128) max_events = 128;
    int n;
    do {
        n = epoll_wait(p->epfd, evs, max_events, timeout_ms);
    } while (n < 0 && errno == EINTR);
    if (n <= 0) return n;

    for (int i = 0; i < n; i++) {
        out[i].fd = COAX_INVALID_SOCK;
        out[i].udata = evs[i].data.u64;
        uint8_t mask = 0;
        if (evs[i].events & (EPOLLIN | EPOLLRDHUP)) mask |= COAX_EV_READ;
        if (evs[i].events & EPOLLOUT) mask |= COAX_EV_WRITE;
        if (evs[i].events & (EPOLLERR | EPOLLHUP)) mask |= COAX_EV_ERR;
        out[i].events = mask;
    }
    return n;
}

#endif /* __linux__ */
