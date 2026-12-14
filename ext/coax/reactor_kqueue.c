#include "reactor.h"

#if defined(__APPLE__) || defined(__FreeBSD__) || defined(__OpenBSD__) || defined(__NetBSD__) || defined(__DragonFly__)

#include <stdlib.h>
#include <sys/types.h>
#include <sys/event.h>
#include <sys/time.h>
#include <unistd.h>
#include <errno.h>

struct coax_poller {
    int kq;
};

coax_poller_t *coax_poller_create(void) {
    coax_poller_t *p = (coax_poller_t *)calloc(1, sizeof(*p));
    if (!p) return NULL;
    p->kq = kqueue();
    if (p->kq < 0) {
        free(p);
        return NULL;
    }
    fcntl(p->kq, F_SETFD, FD_CLOEXEC);
    return p;
}

void coax_poller_destroy(coax_poller_t *p) {
    if (!p) return;
    if (p->kq >= 0) close(p->kq);
    free(p);
}

int coax_poller_add(coax_poller_t *p, coax_sock_t fd, uint64_t udata, uint8_t events) {
    struct kevent ch[2];
    int n = 0;
    EV_SET(&ch[n++], (uintptr_t)fd, EVFILT_READ,
           (events & COAX_EV_READ) ? (EV_ADD | EV_ENABLE) : (EV_ADD | EV_DISABLE),
           0, 0, (void *)(uintptr_t)udata);
    EV_SET(&ch[n++], (uintptr_t)fd, EVFILT_WRITE,
           (events & COAX_EV_WRITE) ? (EV_ADD | EV_ENABLE) : (EV_ADD | EV_DISABLE),
           0, 0, (void *)(uintptr_t)udata);
    return kevent(p->kq, ch, n, NULL, 0, NULL);
}

int coax_poller_mod(coax_poller_t *p, coax_sock_t fd, uint64_t udata, uint8_t events) {
    return coax_poller_add(p, fd, udata, events);
}

int coax_poller_del(coax_poller_t *p, coax_sock_t fd) {
    struct kevent ch[2];
    EV_SET(&ch[0], (uintptr_t)fd, EVFILT_READ, EV_DELETE, 0, 0, NULL);
    EV_SET(&ch[1], (uintptr_t)fd, EVFILT_WRITE, EV_DELETE, 0, 0, NULL);
    kevent(p->kq, ch, 2, NULL, 0, NULL);
    return 0;
}

int coax_poller_wait(coax_poller_t *p, coax_poll_event_t *out, int max_events, int timeout_ms) {
    struct kevent evs[128];
    if (max_events > 128) max_events = 128;
    struct timespec ts;
    struct timespec *tsp = NULL;
    if (timeout_ms >= 0) {
        ts.tv_sec = timeout_ms / 1000;
        ts.tv_nsec = (long)(timeout_ms % 1000) * 1000000L;
        tsp = &ts;
    }
    int n;
    do {
        n = kevent(p->kq, NULL, 0, evs, max_events, tsp);
    } while (n < 0 && errno == EINTR);
    if (n <= 0) return n;

    for (int i = 0; i < n; i++) {
        out[i].fd = (coax_sock_t)evs[i].ident;
        out[i].udata = (uint64_t)(uintptr_t)evs[i].udata;
        uint8_t mask = 0;
        if (evs[i].filter == EVFILT_READ)  mask |= COAX_EV_READ;
        if (evs[i].filter == EVFILT_WRITE) mask |= COAX_EV_WRITE;
        if (evs[i].flags & (EV_EOF | EV_ERROR)) mask |= COAX_EV_ERR;
        out[i].events = mask;
    }
    return n;
}

#endif
