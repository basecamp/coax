#include "reactor.h"

#if defined(COAX_BACKEND_POLL) || (!defined(__linux__) && !defined(__APPLE__) && !defined(__FreeBSD__) && !defined(__OpenBSD__) && !defined(__NetBSD__) && !defined(__DragonFly__))

#include <stdlib.h>
#include <string.h>

#ifdef _WIN32
  typedef WSAPOLLFD coax_pollfd_t;
  #define COAX_POLL_FN WSAPoll
#else
  #include <poll.h>
  typedef struct pollfd coax_pollfd_t;
  #define COAX_POLL_FN poll
#endif

struct coax_poller {
    coax_pollfd_t *fds;
    uint64_t *udatas;
    int count;
    int cap;
    int cursor;
};

coax_poller_t *coax_poller_create(void) {
    coax_poller_t *p = (coax_poller_t *)calloc(1, sizeof(*p));
    return p;
}

void coax_poller_destroy(coax_poller_t *p) {
    if (!p) return;
    free(p->fds);
    free(p->udatas);
    free(p);
}

static short to_poll_events(uint8_t ev) {
    short out = 0;
    if (ev & COAX_EV_READ)  out |= POLLIN;
    if (ev & COAX_EV_WRITE) out |= POLLOUT;
    return out;
}

int coax_poller_add(coax_poller_t *p, coax_sock_t fd, uint64_t udata, uint8_t events) {
    for (int i = 0; i < p->count; i++) {
        if (p->fds[i].fd == fd) {
            p->fds[i].events = to_poll_events(events);
            p->udatas[i] = udata;
            return 0;
        }
    }
    if (p->count == p->cap) {
        int new_cap = p->cap ? p->cap * 2 : 128;
        coax_pollfd_t *nf = (coax_pollfd_t *)realloc(p->fds, (size_t)new_cap * sizeof(coax_pollfd_t));
        if (!nf) return -1;
        p->fds = nf;
        uint64_t *nu = (uint64_t *)realloc(p->udatas, (size_t)new_cap * sizeof(uint64_t));
        if (!nu) return -1;
        p->udatas = nu;
        p->cap = new_cap;
    }
    p->fds[p->count].fd = fd;
    p->fds[p->count].events = to_poll_events(events);
    p->fds[p->count].revents = 0;
    p->udatas[p->count] = udata;
    p->count++;
    return 0;
}

int coax_poller_mod(coax_poller_t *p, coax_sock_t fd, uint64_t udata, uint8_t events) {
    return coax_poller_add(p, fd, udata, events);
}

int coax_poller_del(coax_poller_t *p, coax_sock_t fd) {
    for (int i = 0; i < p->count; i++) {
        if (p->fds[i].fd == fd) {
            p->fds[i] = p->fds[p->count - 1];
            p->udatas[i] = p->udatas[p->count - 1];
            p->count--;
            return 0;
        }
    }
    return 0;
}

int coax_poller_wait(coax_poller_t *p, coax_poll_event_t *out, int max_events, int timeout_ms) {
    if (p->count == 0) return 0;
    int n = COAX_POLL_FN(p->fds, (unsigned long)p->count, timeout_ms);
    if (n <= 0) return n;

    int emitted = 0;
    int start = (p->count > 0) ? (p->cursor % p->count) : 0;
    int scanned = 0;
    for (; scanned < p->count && emitted < max_events; scanned++) {
        int i = (start + scanned) % p->count;
        short rev = p->fds[i].revents;
        if (rev == 0) continue;
        out[emitted].fd = p->fds[i].fd;
        out[emitted].udata = p->udatas[i];
        uint8_t mask = 0;
        if (rev & POLLIN) mask |= COAX_EV_READ;
        if (rev & POLLOUT) mask |= COAX_EV_WRITE;
        if (rev & (POLLERR | POLLHUP | POLLNVAL)) mask |= COAX_EV_ERR;
        out[emitted].events = mask;
        emitted++;
    }
    if (p->count > 0) {
        p->cursor = (start + scanned) % p->count;
    }
    return emitted;
}

#endif
