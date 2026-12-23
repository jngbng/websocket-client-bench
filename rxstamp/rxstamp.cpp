// LD_PRELOAD shim: records when the kernel received the data each socket read
// returned, so that a client's latency can be split into "until the kernel had
// it" and "inside the client".
//
//   LD_PRELOAD=build/rxstamp/librxstamp.so build/boost_beast/beast_client ...
//
// On the first read from a TCP socket it turns on SO_TIMESTAMPING (software
// receive stamps). Every read, recv, recvfrom, readv and recvmsg on such a
// socket then goes through recvmsg with room for the stamp; the caller sees the
// same return value, errno, data and flags as without the shim. LatencyRecorder
// finds rxstamp_last_ns() with dlsym; without the shim the split is off.
//
// What the stamp means (Linux TCP): the time the *last* segment returned by the
// read reached the network stack (CLOCK_REALTIME, converted here to
// CLOCK_MONOTONIC). One read often returns several messages, and a message
// completed from bytes read earlier keeps the stamp of the latest read, so the
// stamp is an upper bound on when a message's last byte arrived.
//
// Not seen: libraries that make system calls directly (no libc wrapper),
// io_uring, or a statically linked libc. The recorder then reports the split
// as unavailable instead of zero.

#include <dlfcn.h>
#include <linux/net_tstamp.h>
#include <sys/socket.h>
#include <sys/uio.h>
#include <time.h>
#include <unistd.h>

#include <atomic>
#include <cerrno>
#include <cstdint>
#include <cstdio>
#include <cstdlib>
#include <cstring>

namespace {

constexpr int kMaxFd = 1 << 16;
constexpr std::uint64_t kNsPerSec = 1'000'000'000ull;
constexpr unsigned kResampleEvery = 256;  // stamps between clock-offset updates

// struct scm_timestamping from linux/errqueue.h, which does not compile on its own.
struct Stamps {
  timespec ts[3];  // [0]: software
};

enum : unsigned char {
  kUnknown = 0,
  kSkip = 1,
  kStamped = 2
};

unsigned char g_kind[kMaxFd];
std::atomic<std::uint64_t> g_last_ns[kMaxFd];

std::atomic<std::int64_t> g_offset{0};  // CLOCK_REALTIME - CLOCK_MONOTONIC, ns
std::atomic<unsigned> g_until_resample{0};

// RXSTAMP_DEBUG=1: call counts at exit, to check which calls a client uses.
enum Call {
  cRead,
  cReadChk,
  cRecv,
  cRecvChk,
  cRecvfrom,
  cRecvfromChk,
  cReadv,
  cRecvmsg,
  cStamps,
  cNoStamp,
  cN
};
const char* const kCallNames[cN] = {"read",           "__read_chk", "recv",    "__recv_chk", "recvfrom",
                                    "__recvfrom_chk", "readv",      "recvmsg", "stamped",    "no_stamp"};
std::atomic<std::uint64_t> g_calls[cN];
bool g_debug = false;

using read_fn = ssize_t (*)(int, void*, size_t);
using read_chk_fn = ssize_t (*)(int, void*, size_t, size_t);
using recv_fn = ssize_t (*)(int, void*, size_t, int);
using recv_chk_fn = ssize_t (*)(int, void*, size_t, size_t, int);
using recvfrom_fn = ssize_t (*)(int, void*, size_t, int, sockaddr*, socklen_t*);
using recvfrom_chk_fn = ssize_t (*)(int, void*, size_t, size_t, int, sockaddr*, socklen_t*);
using readv_fn = ssize_t (*)(int, const iovec*, int);
using recvmsg_fn = ssize_t (*)(int, msghdr*, int);
using close_fn = int (*)(int);

template <typename F>
F next(const char* name) {
  return reinterpret_cast<F>(dlsym(RTLD_NEXT, name));
}

read_fn real_read() {
  static read_fn f = next<read_fn>("read");
  return f;
}
recvmsg_fn real_recvmsg() {
  static recvmsg_fn f = next<recvmsg_fn>("recvmsg");
  return f;
}

std::uint64_t clock_ns(clockid_t id) {
  timespec ts;
  clock_gettime(id, &ts);
  return static_cast<std::uint64_t>(ts.tv_sec) * kNsPerSec + static_cast<std::uint64_t>(ts.tv_nsec);
}

// NTP may step or slew CLOCK_REALTIME, so the offset is sampled again every
// kResampleEvery stamps; a step shows up for at most that many messages.
std::int64_t offset() {
  if (g_until_resample.fetch_sub(1, std::memory_order_relaxed) == 0) {
    const std::uint64_t m1 = clock_ns(CLOCK_MONOTONIC);
    const std::uint64_t r = clock_ns(CLOCK_REALTIME);
    const std::uint64_t m2 = clock_ns(CLOCK_MONOTONIC);
    g_offset.store(static_cast<std::int64_t>(r) - static_cast<std::int64_t>(m1 + (m2 - m1) / 2),
                   std::memory_order_relaxed);
    g_until_resample.store(kResampleEvery, std::memory_order_relaxed);
  }
  return g_offset.load(std::memory_order_relaxed);
}

void count(Call c) {
  if (g_debug) {
    g_calls[c].fetch_add(1, std::memory_order_relaxed);
  }
}

// Decides once per descriptor whether to stamp it; leaves errno as it was.
bool stamped(int fd) {
  if (fd < 0 || fd >= kMaxFd) {
    return false;
  }
  const unsigned char kind = g_kind[fd];
  if (kind != kUnknown) [[likely]] {
    return kind == kStamped;
  }
  const int saved = errno;
  int type = 0;
  int domain = 0;
  socklen_t len = sizeof(type);
  bool ok = getsockopt(fd, SOL_SOCKET, SO_TYPE, &type, &len) == 0 && type == SOCK_STREAM;
  len = sizeof(domain);
  ok = ok && getsockopt(fd, SOL_SOCKET, SO_DOMAIN, &domain, &len) == 0 && (domain == AF_INET || domain == AF_INET6);
  if (ok) {
    const int flags = SOF_TIMESTAMPING_RX_SOFTWARE | SOF_TIMESTAMPING_SOFTWARE;
    ok = setsockopt(fd, SOL_SOCKET, SO_TIMESTAMPING, &flags, sizeof(flags)) == 0;
  }
  g_kind[fd] = ok ? kStamped : kSkip;
  errno = saved;
  return ok;
}

std::atomic<std::uint64_t> g_bytes{0};  // returned by stamped reads

void take_stamp(int fd, const msghdr& msg, ssize_t n) {
  g_bytes.fetch_add(static_cast<std::uint64_t>(n), std::memory_order_relaxed);
  for (cmsghdr* c = CMSG_FIRSTHDR(&msg); c != nullptr; c = CMSG_NXTHDR(const_cast<msghdr*>(&msg), c)) {
    if (c->cmsg_level == SOL_SOCKET && c->cmsg_type == SO_TIMESTAMPING) {
      Stamps ts;
      std::memcpy(&ts, CMSG_DATA(c), sizeof(ts));
      if (ts.ts[0].tv_sec != 0 || ts.ts[0].tv_nsec != 0) {
        const std::uint64_t real =
            static_cast<std::uint64_t>(ts.ts[0].tv_sec) * kNsPerSec + static_cast<std::uint64_t>(ts.ts[0].tv_nsec);
        g_last_ns[fd].store(real - static_cast<std::uint64_t>(offset()), std::memory_order_relaxed);
        g_calls[cStamps].fetch_add(1, std::memory_order_relaxed);  // always: rxstamp_reads()
        return;
      }
    }
  }
  g_calls[cNoStamp].fetch_add(1, std::memory_order_relaxed);
}

// recvmsg with our own control buffer; the caller's msghdr has none.
ssize_t stamped_recv(int fd, iovec* iov, int iovcnt, int flags, sockaddr* name, socklen_t* namelen) {
  alignas(cmsghdr) char control[CMSG_SPACE(sizeof(Stamps)) + 64];
  msghdr msg{};
  msg.msg_name = name;
  msg.msg_namelen = namelen != nullptr ? *namelen : 0;
  msg.msg_iov = iov;
  msg.msg_iovlen = static_cast<size_t>(iovcnt);
  msg.msg_control = control;
  msg.msg_controllen = sizeof(control);
  const ssize_t n = real_recvmsg()(fd, &msg, flags);
  if (n > 0) {
    const int saved = errno;
    take_stamp(fd, msg, n);
    errno = saved;
  }
  if (n >= 0 && namelen != nullptr) {
    *namelen = msg.msg_namelen;
  }
  return n;
}

ssize_t stamped_recv1(int fd, void* buf, size_t len, int flags, sockaddr* name, socklen_t* namelen) {
  iovec iov{buf, len};
  return stamped_recv(fd, &iov, 1, flags, name, namelen);
}

__attribute__((constructor)) void init() {
  const char* d = std::getenv("RXSTAMP_DEBUG");
  g_debug = d != nullptr && d[0] == '1';
}

__attribute__((destructor)) void report() {
  if (!g_debug) {
    return;
  }
  std::fprintf(stderr, "rxstamp:");
  for (int i = 0; i < cN; ++i) {
    std::fprintf(stderr, " %s=%llu", kCallNames[i],
                 static_cast<unsigned long long>(g_calls[i].load(std::memory_order_relaxed)));
  }
  std::fprintf(stderr, "\n");
}

}  // namespace

extern "C" {

// Kernel receive time (CLOCK_MONOTONIC ns) of the latest read on `fd` that
// returned data, or 0 if none was stamped.
__attribute__((visibility("default"))) std::uint64_t rxstamp_last_ns(int fd) {
  if (fd < 0 || fd >= kMaxFd) {
    return 0;
  }
  return g_last_ns[fd].load(std::memory_order_relaxed);
}

// Reads from stamped sockets that returned data, with or without a stamp.
// Bytes those reads returned.
__attribute__((visibility("default"))) std::uint64_t rxstamp_bytes() {
  return g_bytes.load(std::memory_order_relaxed);
}

__attribute__((visibility("default"))) std::uint64_t rxstamp_reads() {
  return g_calls[cStamps].load(std::memory_order_relaxed) + g_calls[cNoStamp].load(std::memory_order_relaxed);
}

__attribute__((visibility("default"))) ssize_t read(int fd, void* buf, size_t len) {
  count(cRead);
  if (!stamped(fd)) {
    return real_read()(fd, buf, len);
  }
  return stamped_recv1(fd, buf, len, 0, nullptr, nullptr);
}

__attribute__((visibility("default"))) ssize_t __read_chk(int fd, void* buf, size_t len, size_t buflen) {
  count(cReadChk);
  static read_chk_fn real = next<read_chk_fn>("__read_chk");
  if (len > buflen || !stamped(fd)) {
    return real(fd, buf, len, buflen);  // keeps the overflow check
  }
  return stamped_recv1(fd, buf, len, 0, nullptr, nullptr);
}

__attribute__((visibility("default"))) ssize_t recv(int fd, void* buf, size_t len, int flags) {
  count(cRecv);
  static recv_fn real = next<recv_fn>("recv");
  if (!stamped(fd)) {
    return real(fd, buf, len, flags);
  }
  return stamped_recv1(fd, buf, len, flags, nullptr, nullptr);
}

__attribute__((visibility("default"))) ssize_t __recv_chk(int fd, void* buf, size_t len, size_t buflen, int flags) {
  count(cRecvChk);
  static recv_chk_fn real = next<recv_chk_fn>("__recv_chk");
  if (len > buflen || !stamped(fd)) {
    return real(fd, buf, len, buflen, flags);
  }
  return stamped_recv1(fd, buf, len, flags, nullptr, nullptr);
}

__attribute__((visibility("default"))) ssize_t recvfrom(int fd, void* buf, size_t len, int flags, sockaddr* addr,
                                                        socklen_t* addrlen) {
  count(cRecvfrom);
  static recvfrom_fn real = next<recvfrom_fn>("recvfrom");
  if (!stamped(fd)) {
    return real(fd, buf, len, flags, addr, addrlen);
  }
  return stamped_recv1(fd, buf, len, flags, addr, addr != nullptr ? addrlen : nullptr);
}

__attribute__((visibility("default"))) ssize_t __recvfrom_chk(int fd, void* buf, size_t len, size_t buflen, int flags,
                                                              sockaddr* addr, socklen_t* addrlen) {
  count(cRecvfromChk);
  static recvfrom_chk_fn real = next<recvfrom_chk_fn>("__recvfrom_chk");
  if (len > buflen || !stamped(fd)) {
    return real(fd, buf, len, buflen, flags, addr, addrlen);
  }
  return stamped_recv1(fd, buf, len, flags, addr, addr != nullptr ? addrlen : nullptr);
}

__attribute__((visibility("default"))) ssize_t readv(int fd, const iovec* iov, int iovcnt) {
  count(cReadv);
  static readv_fn real = next<readv_fn>("readv");
  if (!stamped(fd)) {
    return real(fd, iov, iovcnt);
  }
  return stamped_recv(fd, const_cast<iovec*>(iov), iovcnt, 0, nullptr, nullptr);
}

__attribute__((visibility("default"))) ssize_t recvmsg(int fd, msghdr* msg, int flags) {
  count(cRecvmsg);
  if (!stamped(fd)) {
    return real_recvmsg()(fd, msg, flags);
  }
  if (msg->msg_control != nullptr) {
    // The caller wants its own ancillary data: pass it through, stamp from it if present.
    const ssize_t n = real_recvmsg()(fd, msg, flags);
    if (n > 0) {
      const int saved = errno;
      take_stamp(fd, *msg, n);
      errno = saved;
    }
    return n;
  }
  alignas(cmsghdr) char control[CMSG_SPACE(sizeof(Stamps)) + 64];
  msg->msg_control = control;
  msg->msg_controllen = sizeof(control);
  const ssize_t n = real_recvmsg()(fd, msg, flags);
  if (n > 0) {
    const int saved = errno;
    take_stamp(fd, *msg, n);
    errno = saved;
  }
  msg->msg_control = nullptr;
  msg->msg_controllen = 0;
  msg->msg_flags &= ~MSG_CTRUNC;
  return n;
}

__attribute__((visibility("default"))) int close(int fd) {
  static close_fn real = next<close_fn>("close");
  if (fd >= 0 && fd < kMaxFd) {
    // The number may come back for another socket.
    g_kind[fd] = kUnknown;
    g_last_ns[fd].store(0, std::memory_order_relaxed);
  }
  return real(fd);
}

}  // extern "C"
