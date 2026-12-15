#include "platform.h"

#include <stdlib.h>
#include <string.h>
#include <time.h>

#ifdef _WIN32
  #include <bcrypt.h>
  #include <stdio.h>
#endif

#ifdef __linux__
  #include <sys/eventfd.h>
  #include <sys/random.h>
#endif

#ifndef _WIN32
  #include <signal.h>
#endif

int coax_platform_init(void) {
#ifdef _WIN32
    WSADATA wsa;
    return WSAStartup(MAKEWORD(2, 2), &wsa) == 0 ? 0 : -1;
#else
    signal(SIGPIPE, SIG_IGN);
    return 0;
#endif
}

int coax_sock_set_nonblock(coax_sock_t fd) {
#ifdef _WIN32
    u_long mode = 1;
    return ioctlsocket(fd, FIONBIO, &mode) == 0 ? 0 : -1;
#else
    int flags = fcntl(fd, F_GETFL, 0);
    if (flags < 0) return -1;
    return fcntl(fd, F_SETFL, flags | O_NONBLOCK);
#endif
}

int coax_sock_set_nodelay(coax_sock_t fd) {
    int one = 1;
#ifdef _WIN32
    return setsockopt(fd, IPPROTO_TCP, TCP_NODELAY, (const char *)&one, sizeof(one)) == 0 ? 0 : -1;
#else
    return setsockopt(fd, IPPROTO_TCP, TCP_NODELAY, &one, sizeof(one)) == 0 ? 0 : -1;
#endif
}

void coax_sock_close(coax_sock_t fd) {
    if (fd == COAX_INVALID_SOCK) return;
#ifdef _WIN32
    closesocket(fd);
#else
    close(fd);
#endif
}

coax_sock_t coax_sock_dup(coax_sock_t orig) {
    if (orig == COAX_INVALID_SOCK) return COAX_INVALID_SOCK;
#ifdef _WIN32
    int stype = 0, slen = sizeof(stype);
    int orig_ok = getsockopt(orig, SOL_SOCKET, SO_TYPE, (char *)&stype, &slen);
    int orig_err = orig_ok == 0 ? 0 : WSAGetLastError();

    WSAPROTOCOL_INFOW pinfo;
    memset(&pinfo, 0, sizeof(pinfo));
    if (WSADuplicateSocketW(orig, GetCurrentProcessId(), &pinfo) == 0) {
        coax_sock_t fd = WSASocketW(FROM_PROTOCOL_INFO, FROM_PROTOCOL_INFO, FROM_PROTOCOL_INFO,
                                    &pinfo, 0, WSA_FLAG_OVERLAPPED);
        if (fd != COAX_INVALID_SOCK) {
            slen = sizeof(stype);
            int fd_ok = getsockopt(fd, SOL_SOCKET, SO_TYPE, (char *)&stype, &slen);
            if (fd_ok == 0) return fd;
            int fd_err = WSAGetLastError();
            fprintf(stderr, "[coax-win-diag] coax_sock_dup orig=%llu(ok=%d err=%d) wsa_fd=%llu(ok=%d err=%d)\n",
                    (unsigned long long)orig, orig_ok, orig_err, (unsigned long long)fd, fd_ok, fd_err);
            fflush(stderr);
            closesocket(fd);
        }
    }
    HANDLE dup_h = INVALID_HANDLE_VALUE;
    if (DuplicateHandle(GetCurrentProcess(), (HANDLE)orig, GetCurrentProcess(),
                        &dup_h, 0, FALSE, DUPLICATE_SAME_ACCESS)) {
        coax_sock_t dfd = (coax_sock_t)dup_h;
        slen = sizeof(stype);
        int dok = getsockopt(dfd, SOL_SOCKET, SO_TYPE, (char *)&stype, &slen);
        fprintf(stderr, "[coax-win-diag] DuplicateHandle dfd=%llu ok=%d err=%d\n",
                (unsigned long long)dfd, dok, dok == 0 ? 0 : WSAGetLastError());
        fflush(stderr);
        if (dok == 0) return dfd;
        CloseHandle(dup_h);
    }
    return COAX_INVALID_SOCK;
#else
    return dup(orig);
#endif
}

coax_ssize_t coax_sock_read(coax_sock_t fd, void *buf, size_t len) {
#ifdef _WIN32
    int n = recv(fd, (char *)buf, (int)(len > 0x7FFFFFFF ? 0x7FFFFFFF : len), 0);
    return (coax_ssize_t)n;
#else
    ssize_t n;
    do {
        n = recv(fd, buf, len, 0);
    } while (n < 0 && errno == EINTR);
    return n;
#endif
}

coax_ssize_t coax_sock_write(coax_sock_t fd, const void *buf, size_t len) {
#ifdef _WIN32
    int n = send(fd, (const char *)buf, (int)(len > 0x7FFFFFFF ? 0x7FFFFFFF : len), 0);
    return (coax_ssize_t)n;
#else
    ssize_t n;
    int flags = 0;
  #ifdef MSG_NOSIGNAL
    flags = MSG_NOSIGNAL;
  #endif
    do {
        n = send(fd, buf, len, flags);
    } while (n < 0 && errno == EINTR);
    return n;
#endif
}

coax_ssize_t coax_sock_writev(coax_sock_t fd, const coax_iov_t *iovs, int count) {
    if (count <= 0) return 0;
#ifdef _WIN32
    WSABUF wbufs[32];
    if (count > 32) count = 32;
    for (int i = 0; i < count; i++) {
        wbufs[i].buf = (CHAR *)iovs[i].base;
        wbufs[i].len = (ULONG)iovs[i].len;
    }
    DWORD sent = 0;
    if (WSASend(fd, wbufs, (DWORD)count, &sent, 0, NULL, NULL) == SOCKET_ERROR) {
        return -1;
    }
    return (coax_ssize_t)sent;
#else
    struct iovec vecs[32];
    if (count > 32) count = 32;
    for (int i = 0; i < count; i++) {
        vecs[i].iov_base = (void *)iovs[i].base;
        vecs[i].iov_len = iovs[i].len;
    }
    ssize_t n;
    do {
        n = writev(fd, vecs, count);
    } while (n < 0 && errno == EINTR);
    return n;
#endif
}

bool coax_sock_would_block(void) {
#ifdef _WIN32
    int err = WSAGetLastError();
    return err == WSAEWOULDBLOCK || err == WSAEINPROGRESS;
#else
    return errno == EAGAIN || errno == EWOULDBLOCK;
#endif
}

/* ---- Wakeup ---- */

int coax_wakeup_init(coax_wakeup_t *w) {
    w->read_fd = COAX_INVALID_SOCK;
    w->write_fd = COAX_INVALID_SOCK;
    w->is_eventfd = false;

#ifdef __linux__
    int efd = eventfd(0, EFD_NONBLOCK | EFD_CLOEXEC);
    if (efd >= 0) {
        w->read_fd = efd;
        w->write_fd = efd;
        w->is_eventfd = true;
        return 0;
    }
#endif

#ifdef _WIN32
    SOCKET listener = socket(AF_INET, SOCK_STREAM, IPPROTO_TCP);
    if (listener == INVALID_SOCKET) return -1;
    struct sockaddr_in addr;
    memset(&addr, 0, sizeof(addr));
    addr.sin_family = AF_INET;
    addr.sin_addr.s_addr = htonl(INADDR_LOOPBACK);
    addr.sin_port = 0;
    if (bind(listener, (struct sockaddr *)&addr, sizeof(addr)) != 0 ||
        listen(listener, 1) != 0) {
        closesocket(listener);
        return -1;
    }
    int addrlen = sizeof(addr);
    getsockname(listener, (struct sockaddr *)&addr, &addrlen);
    SOCKET writer = socket(AF_INET, SOCK_STREAM, IPPROTO_TCP);
    if (writer == INVALID_SOCKET ||
        connect(writer, (struct sockaddr *)&addr, sizeof(addr)) != 0) {
        if (writer != INVALID_SOCKET) closesocket(writer);
        closesocket(listener);
        return -1;
    }
    SOCKET reader = accept(listener, NULL, NULL);
    closesocket(listener);
    if (reader == INVALID_SOCKET) {
        closesocket(writer);
        return -1;
    }
    coax_sock_set_nonblock(reader);
    coax_sock_set_nonblock(writer);
    coax_sock_set_nodelay(writer);
    w->read_fd = reader;
    w->write_fd = writer;
    return 0;
#else
    int fds[2];
    if (pipe(fds) != 0) return -1;
    coax_sock_set_nonblock(fds[0]);
    coax_sock_set_nonblock(fds[1]);
    fcntl(fds[0], F_SETFD, FD_CLOEXEC);
    fcntl(fds[1], F_SETFD, FD_CLOEXEC);
    w->read_fd = fds[0];
    w->write_fd = fds[1];
    return 0;
#endif
}

void coax_wakeup_destroy(coax_wakeup_t *w) {
    if (w->is_eventfd) {
        coax_sock_close(w->read_fd);
    } else {
        coax_sock_close(w->read_fd);
        coax_sock_close(w->write_fd);
    }
    w->read_fd = COAX_INVALID_SOCK;
    w->write_fd = COAX_INVALID_SOCK;
}

void coax_wakeup_signal(coax_wakeup_t *w) {
    if (w->write_fd == COAX_INVALID_SOCK) return;
#ifdef __linux__
    if (w->is_eventfd) {
        uint64_t one = 1;
        ssize_t r = write(w->write_fd, &one, sizeof(one));
        (void)r;
        return;
    }
#endif
    uint8_t byte = 1;
#ifdef _WIN32
    send(w->write_fd, (const char *)&byte, 1, 0);
#else
    ssize_t r = write(w->write_fd, &byte, 1);
    (void)r;
#endif
}

void coax_wakeup_drain(coax_wakeup_t *w) {
    if (w->read_fd == COAX_INVALID_SOCK) return;
#ifdef __linux__
    if (w->is_eventfd) {
        uint64_t val = 0;
        ssize_t r = read(w->read_fd, &val, sizeof(val));
        (void)r;
        return;
    }
#endif
    uint8_t buf[64];
#ifdef _WIN32
    while (recv(w->read_fd, (char *)buf, sizeof(buf), 0) > 0) {}
#else
    while (read(w->read_fd, buf, sizeof(buf)) > 0) {}
#endif
}

/* ---- Threads & Locks ---- */

void coax_mutex_init(coax_mutex_t *m) {
#ifdef _WIN32
    InitializeSRWLock(m);
#else
    pthread_mutex_init(m, NULL);
#endif
}

void coax_mutex_destroy(coax_mutex_t *m) {
#ifdef _WIN32
    (void)m;
#else
    pthread_mutex_destroy(m);
#endif
}

void coax_mutex_lock(coax_mutex_t *m) {
#ifdef _WIN32
    AcquireSRWLockExclusive(m);
#else
    pthread_mutex_lock(m);
#endif
}

void coax_mutex_unlock(coax_mutex_t *m) {
#ifdef _WIN32
    ReleaseSRWLockExclusive(m);
#else
    pthread_mutex_unlock(m);
#endif
}

void coax_cond_init(coax_cond_t *c) {
#ifdef _WIN32
    InitializeConditionVariable(c);
#else
    pthread_cond_init(c, NULL);
#endif
}

void coax_cond_destroy(coax_cond_t *c) {
#ifdef _WIN32
    (void)c;
#else
    pthread_cond_destroy(c);
#endif
}

void coax_cond_signal(coax_cond_t *c) {
#ifdef _WIN32
    WakeConditionVariable(c);
#else
    pthread_cond_signal(c);
#endif
}

void coax_cond_broadcast(coax_cond_t *c) {
#ifdef _WIN32
    WakeAllConditionVariable(c);
#else
    pthread_cond_broadcast(c);
#endif
}

void coax_cond_wait(coax_cond_t *c, coax_mutex_t *m) {
#ifdef _WIN32
    SleepConditionVariableSRW(c, m, INFINITE, 0);
#else
    pthread_cond_wait(c, m);
#endif
}

bool coax_cond_timedwait_ms(coax_cond_t *c, coax_mutex_t *m, uint32_t timeout_ms) {
#ifdef _WIN32
    return SleepConditionVariableSRW(c, m, timeout_ms, 0) != 0;
#else
    struct timespec ts;
    clock_gettime(CLOCK_REALTIME, &ts);
    ts.tv_sec += timeout_ms / 1000;
    ts.tv_nsec += (long)(timeout_ms % 1000) * 1000000L;
    if (ts.tv_nsec >= 1000000000L) {
        ts.tv_sec += 1;
        ts.tv_nsec -= 1000000000L;
    }
    return pthread_cond_timedwait(c, m, &ts) == 0;
#endif
}

#ifdef _WIN32
typedef struct {
    coax_thread_fn fn;
    void *arg;
} coax_win_thread_arg_t;

static DWORD WINAPI coax_win_thread_entry(LPVOID p) {
    coax_win_thread_arg_t *a = (coax_win_thread_arg_t *)p;
    coax_thread_fn fn = a->fn;
    void *arg = a->arg;
    free(a);
    fn(arg);
    return 0;
}
#endif

int coax_thread_create(coax_thread_t *t, coax_thread_fn fn, void *arg) {
#ifdef _WIN32
    coax_win_thread_arg_t *a = (coax_win_thread_arg_t *)malloc(sizeof(*a));
    if (!a) return -1;
    a->fn = fn;
    a->arg = arg;
    *t = CreateThread(NULL, 0, coax_win_thread_entry, a, 0, NULL);
    if (!*t) {
        free(a);
        return -1;
    }
    return 0;
#else
    return pthread_create(t, NULL, fn, arg) == 0 ? 0 : -1;
#endif
}

void coax_thread_join(coax_thread_t t) {
#ifdef _WIN32
    WaitForSingleObject(t, INFINITE);
    CloseHandle(t);
#else
    pthread_join(t, NULL);
#endif
}

/* ---- Time ---- */

uint64_t coax_monotonic_ms(void) {
#ifdef _WIN32
    return (uint64_t)GetTickCount64();
#else
    struct timespec ts;
    clock_gettime(CLOCK_MONOTONIC, &ts);
    return (uint64_t)ts.tv_sec * 1000ULL + (uint64_t)(ts.tv_nsec / 1000000L);
#endif
}

int64_t coax_unix_time_sec(void) {
    return (int64_t)time(NULL);
}

bool coax_random_bytes(void *buf, size_t len) {
    if (len == 0) return true;
    if (!buf) return false;
#ifdef _WIN32
    if (len > 0xFFFFFFFFUL) return false;
    return BCryptGenRandom(NULL, (PUCHAR)buf, (ULONG)len, BCRYPT_USE_SYSTEM_PREFERRED_RNG) == 0;
#elif defined(__APPLE__) || defined(__FreeBSD__) || defined(__OpenBSD__) || defined(__NetBSD__) || defined(__DragonFly__)
    arc4random_buf(buf, len);
    return true;
#else
    uint8_t *dst = (uint8_t *)buf;
    size_t off = 0;
  #ifdef __linux__
    while (off < len) {
        ssize_t n = getrandom(dst + off, len - off, 0);
        if (n > 0) {
            off += (size_t)n;
        } else if (n < 0 && errno == EINTR) {
            continue;
        } else if (n < 0 && errno == ENOSYS) {
            break; /* Old kernel fallback to /dev/urandom */
        } else {
            return false;
        }
    }
    if (off == len) return true;
  #endif
    int fd = open("/dev/urandom", O_RDONLY | O_CLOEXEC);
    if (fd < 0) return false;
    while (off < len) {
        ssize_t n = read(fd, dst + off, len - off);
        if (n > 0) {
            off += (size_t)n;
        } else if (n < 0 && errno == EINTR) {
            continue;
        } else {
            close(fd);
            return false;
        }
    }
    close(fd);
    return true;
#endif
}
