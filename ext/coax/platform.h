#ifndef COAX_PLATFORM_H
#define COAX_PLATFORM_H

#ifdef __linux__
  #ifndef _POSIX_C_SOURCE
    #define _POSIX_C_SOURCE 200809L
  #endif
  #ifndef _DEFAULT_SOURCE
    #define _DEFAULT_SOURCE
  #endif
#elif defined(__APPLE__)
  #ifndef _DARWIN_C_SOURCE
    #define _DARWIN_C_SOURCE 1
  #endif
#endif

#include <stddef.h>
#include <stdint.h>
#include <stdbool.h>

#ifdef _WIN32
  #ifndef WIN32_LEAN_AND_MEAN
    #define WIN32_LEAN_AND_MEAN
  #endif
  #include <winsock2.h>
  #include <ws2tcpip.h>
  #include <windows.h>

  typedef SOCKET coax_sock_t;
  #define COAX_INVALID_SOCK INVALID_SOCKET
  typedef SSIZE_T coax_ssize_t;

  typedef SRWLOCK coax_mutex_t;
  typedef CONDITION_VARIABLE coax_cond_t;
  typedef HANDLE coax_thread_t;

  typedef struct {
      volatile LONG val;
  } coax_atomic_u32_t;

  static inline uint32_t coax_atomic_load(const coax_atomic_u32_t *a) {
      return (uint32_t)InterlockedCompareExchange((volatile LONG *)&a->val, 0, 0);
  }
  static inline void coax_atomic_store(coax_atomic_u32_t *a, uint32_t v) {
      InterlockedExchange(&a->val, (LONG)v);
  }
  static inline uint32_t coax_atomic_inc(coax_atomic_u32_t *a) {
      return (uint32_t)InterlockedIncrement(&a->val);
  }
  static inline uint32_t coax_atomic_dec(coax_atomic_u32_t *a) {
      return (uint32_t)InterlockedDecrement(&a->val);
  }
#else
  #include <unistd.h>
  #include <errno.h>
  #include <fcntl.h>
  #include <pthread.h>
  #include <stdatomic.h>
  #include <sys/types.h>
  #include <sys/socket.h>
  #include <sys/uio.h>
  #include <netinet/in.h>
  #include <netinet/tcp.h>

  typedef int coax_sock_t;
  #define COAX_INVALID_SOCK (-1)
  typedef ssize_t coax_ssize_t;

  typedef pthread_mutex_t coax_mutex_t;
  typedef pthread_cond_t coax_cond_t;
  typedef pthread_t coax_thread_t;

  typedef struct {
      _Atomic uint32_t val;
  } coax_atomic_u32_t;

  static inline uint32_t coax_atomic_load(const coax_atomic_u32_t *a) {
      return atomic_load_explicit(&a->val, memory_order_acquire);
  }
  static inline void coax_atomic_store(coax_atomic_u32_t *a, uint32_t v) {
      atomic_store_explicit(&a->val, v, memory_order_release);
  }
  static inline uint32_t coax_atomic_inc(coax_atomic_u32_t *a) {
      return atomic_fetch_add_explicit(&a->val, 1, memory_order_acq_rel) + 1;
  }
  static inline uint32_t coax_atomic_dec(coax_atomic_u32_t *a) {
      return atomic_fetch_sub_explicit(&a->val, 1, memory_order_acq_rel) - 1;
  }
#endif

typedef struct {
    const void *base;
    size_t len;
} coax_iov_t;

/* Cross-platform wakeup primitive for signaling reactor loops */
typedef struct {
    coax_sock_t read_fd;
    coax_sock_t write_fd;
    bool is_eventfd;
} coax_wakeup_t;

/* Socket helpers */
int coax_platform_init(void);
int coax_sock_set_nonblock(coax_sock_t fd);
int coax_sock_set_nodelay(coax_sock_t fd);
void coax_sock_close(coax_sock_t fd);
coax_ssize_t coax_sock_read(coax_sock_t fd, void *buf, size_t len);
coax_ssize_t coax_sock_write(coax_sock_t fd, const void *buf, size_t len);
coax_ssize_t coax_sock_writev(coax_sock_t fd, const coax_iov_t *iovs, int count);
bool coax_sock_would_block(void);
coax_sock_t coax_sock_dup(coax_sock_t orig);

/* Wakeup helpers */
int coax_wakeup_init(coax_wakeup_t *w);
void coax_wakeup_destroy(coax_wakeup_t *w);
void coax_wakeup_signal(coax_wakeup_t *w);
void coax_wakeup_drain(coax_wakeup_t *w);

/* Thread & synchronization helpers */
void coax_mutex_init(coax_mutex_t *m);
void coax_mutex_destroy(coax_mutex_t *m);
void coax_mutex_lock(coax_mutex_t *m);
void coax_mutex_unlock(coax_mutex_t *m);

void coax_cond_init(coax_cond_t *c);
void coax_cond_destroy(coax_cond_t *c);
void coax_cond_signal(coax_cond_t *c);
void coax_cond_broadcast(coax_cond_t *c);
void coax_cond_wait(coax_cond_t *c, coax_mutex_t *m);
bool coax_cond_timedwait_ms(coax_cond_t *c, coax_mutex_t *m, uint32_t timeout_ms);

typedef void *(*coax_thread_fn)(void *);
int coax_thread_create(coax_thread_t *t, coax_thread_fn fn, void *arg);
void coax_thread_join(coax_thread_t t);

/* Time & CSPRNG helpers */
uint64_t coax_monotonic_ms(void);
int64_t coax_unix_time_sec(void);
bool coax_random_bytes(void *buf, size_t len);

/* Portable endian helpers */
static inline uint16_t coax_read_be16(const uint8_t *p) {
    return (uint16_t)(((uint16_t)p[0] << 8) | (uint16_t)p[1]);
}
static inline uint64_t coax_read_be64(const uint8_t *p) {
    return ((uint64_t)p[0] << 56) | ((uint64_t)p[1] << 48) |
           ((uint64_t)p[2] << 40) | ((uint64_t)p[3] << 32) |
           ((uint64_t)p[4] << 24) | ((uint64_t)p[5] << 16) |
           ((uint64_t)p[6] << 8)  | (uint64_t)p[7];
}
static inline void coax_write_be16(uint8_t *p, uint16_t v) {
    p[0] = (uint8_t)(v >> 8);
    p[1] = (uint8_t)(v & 0xFF);
}
static inline void coax_write_be64(uint8_t *p, uint64_t v) {
    p[0] = (uint8_t)(v >> 56);
    p[1] = (uint8_t)(v >> 48);
    p[2] = (uint8_t)(v >> 40);
    p[3] = (uint8_t)(v >> 32);
    p[4] = (uint8_t)(v >> 24);
    p[5] = (uint8_t)(v >> 16);
    p[6] = (uint8_t)(v >> 8);
    p[7] = (uint8_t)(v & 0xFF);
}

#endif /* COAX_PLATFORM_H */
