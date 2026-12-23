// Push server for receive-latency benchmarks.
//
// Waits for --connections WebSocket clients, then sends each of them TEXT
// frames on a fixed schedule, like an exchange market-data stream. The first
// 20 bytes of every payload carry the scheduled send time (CLOCK_MONOTONIC ns,
// see common/latency.h); the rest is filler. Frames are built in place and
// written with blocking send(), so the server does almost no work per message
// and should not be the bottleneck. About once a millisecond it reads what the
// clients sent: pings get a pong (libhv drops the connection after ~12 s
// without one), a close frame ends that client, anything else is ignored.
//
// With --secure it speaks wss: TLS with a throwaway self-signed certificate
// made at startup (clients must skip verification), one TLS record per frame.
//
// With --replay it sends a recorded stream (common/recording.h) instead of the
// filler: the 20-byte stamp followed by the recorded message, at the recorded
// times. Messages that arrived in one read go out in one write.
//
// With --flood it sends as fast as the connection takes it, for the most
// messages a client can receive: --burst frames per write, each stamped with the
// actual send time (so latency is mostly queueing). At the end it prints its own
// CPU use, to tell whether the server or the client was the limit.
//
// Run it pinned to its own physical core: the sender busy-waits between ticks.

#include <arpa/inet.h>
#include <fcntl.h>
#include <netinet/in.h>
#include <netinet/tcp.h>
#include <openssl/err.h>
#include <openssl/evp.h>
#include <openssl/sha.h>
#include <openssl/ssl.h>
#include <openssl/x509.h>
#include <poll.h>
#include <sched.h>
#include <signal.h>
#include <sys/resource.h>
#include <sys/socket.h>
#include <unistd.h>

#include <algorithm>
#include <argparse/argparse.hpp>
#include <cctype>
#include <cerrno>
#include <cstdint>
#include <cstdio>
#include <cstdlib>
#include <cstring>
#include <ctime>
#include <iostream>
#include <optional>
#include <stdexcept>
#include <string>
#include <string_view>
#include <vector>

#include "common/latency.h"
#include "common/recording.h"

namespace {

volatile sig_atomic_t g_stop = 0;

void on_signal(int) {
  g_stop = 1;
}

struct Options {
  uint16_t port;
  std::size_t connections;
  unsigned int rate;  // messages per second, per connection
  std::size_t payload;
  unsigned int burst;  // messages sent back to back per tick
  unsigned int duration;  // seconds, 0 = forever
  bool secure;  // wss
  std::string cipher;  // only allow this TLS 1.3 cipher suite, empty = OpenSSL default
  std::string replay;  // recording to send instead of fixed-size messages
  double speed;  // replay speed, 2 = twice as fast
  bool loop;  // start the recording over at its end
  bool flood;  // no schedule: send as fast as possible
  unsigned int stall_us;  // report send-loop gaps at least this long, 0 = off
};

bool parse(int argc, const char* const argv[], Options& opt) {
  argparse::ArgumentParser program(argv[0]);
  program.add_argument("-p", "--port")
      .default_value(static_cast<uint16_t>(9002u))
      .scan<'u', uint16_t>()
      .store_into(opt.port);
  program.add_argument("-n", "--connections")
      .help("Clients to wait for before sending")
      .default_value(1ul)
      .scan<'u', std::size_t>()
      .store_into(opt.connections);
  program.add_argument("--rate")
      .help("Messages per second, per connection")
      .default_value(10'000u)
      .scan<'u', unsigned int>()
      .store_into(opt.rate);
  program.add_argument("--payload")
      .help("Payload bytes (>= 20)")
      .default_value(512ul)
      .scan<'u', std::size_t>()
      .store_into(opt.payload);
  program.add_argument("--burst")
      .help("Messages sent back to back per tick (rate stays the same)")
      .default_value(1u)
      .scan<'u', unsigned int>()
      .store_into(opt.burst);
  program.add_argument("--duration")
      .help("Seconds to send, 0 = forever")
      .default_value(0u)
      .scan<'u', unsigned int>()
      .store_into(opt.duration);
  program.add_argument("-s", "--secure")
      .help("Serve wss:// with a self-signed certificate made at startup")
      .default_value(false)
      .implicit_value(true)
      .store_into(opt.secure);
  program.add_argument("--replay")
      .help("Send this recording (see recorder/) instead of --rate, --payload and --burst")
      .metavar("FILE")
      .default_value<std::string>("")
      .store_into(opt.replay);
  program.add_argument("--speed")
      .help("[replay] Speed factor, 2 = twice as fast")
      .default_value(1.0)
      .scan<'g', double>()
      .store_into(opt.speed);
  program.add_argument("--loop")
      .help("[replay] Start over at the end of the recording")
      .default_value(false)
      .implicit_value(true)
      .store_into(opt.loop);
  program.add_argument("--flood")
      .help("Send as fast as possible (--rate unused), --burst frames per write, stamped with the send time")
      .default_value(false)
      .implicit_value(true)
      .store_into(opt.flood);
  program.add_argument("--cipher")
      .help(
          "[wss] Only TLS 1.3 with this cipher suite, e.g. TLS_AES_128_GCM_SHA256 (default: client and OpenSSL choose)")
      .default_value<std::string>("")
      .store_into(opt.cipher);
  program.add_argument("--stall-us")
      .help("Report send-loop gaps of at least this many µs at exit, 0 = off")
      .default_value(500u)
      .scan<'u', unsigned int>()
      .store_into(opt.stall_us);
  try {
    program.parse_args(argc, argv);
  } catch (const std::exception& err) {
    std::cerr << err.what() << '\n' << program;
    return false;
  }
  if (opt.payload < bench::kTimestampDigits || opt.rate == 0 || opt.burst == 0) {
    std::cerr << "--payload must be >= " << bench::kTimestampDigits << ", --rate and --burst must be > 0\n";
    return false;
  }
  if (opt.flood && !opt.replay.empty()) {
    std::cerr << "--flood and --replay don't mix\n";
    return false;
  }
  if (!(opt.speed > 0)) {
    std::cerr << "--speed must be > 0\n";
    return false;
  }
  return true;
}

// Finds where the send loop lost the CPU. Every time the loop reads the clock
// it compares with the previous reading; a gap of at least --stall-us is
// recorded with the context switches and page faults since the last ~1 ms
// snapshot. Involuntary switches mean another task ran on this core; none at
// all points at interrupts, SMIs or the CPU itself (frequency/idle states).
class StallTracer {
 public:
  explicit StallTracer(std::uint64_t threshold_ns) : threshold_ns_(threshold_ns) {
    stalls_.reserve(kMax);  // no allocation in the send loop
  }

  // Call about once a millisecond, outside the hot path.
  void snapshot() {
    if (threshold_ns_ != 0) {
      ::getrusage(RUSAGE_THREAD, &snap_);
    }
  }

  // `what` names the work done since the previous call.
  void observe(std::uint64_t now, const char* what) {
    if (threshold_ns_ != 0 && last_ns_ != 0 && now - last_ns_ >= threshold_ns_) {
      record(now, what);
    }
    last_ns_ = now;
  }

  void report(std::uint64_t start_ns) const {
    if (threshold_ns_ == 0) {
      return;
    }
    std::printf("push_server: stalls >= %lu us: %zu%s\n", static_cast<unsigned long>(threshold_ns_ / 1000), count_,
                count_ > kMax ? " (first ones listed)" : "");
    for (const auto& st : stalls_) {
      char clock[32];
      std::tm tm{};
      ::localtime_r(&st.wall.tv_sec, &tm);
      std::strftime(clock, sizeof(clock), "%H:%M:%S", &tm);
      std::printf(
          "push_server: stall at %s.%06ld (t=%+.3fs) %lu us during %s, cpu %d, "
          "ctx switches invol %ld vol %ld, faults minor %ld major %ld\n",
          clock, st.wall.tv_nsec / 1000, (static_cast<double>(st.at_ns) - static_cast<double>(start_ns)) / 1e9,
          static_cast<unsigned long>(st.gap_ns / 1000), st.what, st.cpu, st.nivcsw, st.nvcsw, st.minflt, st.majflt);
    }
  }

 private:
  struct Stall {
    std::uint64_t at_ns;  // when the gap started
    std::uint64_t gap_ns;
    const char* what;
    timespec wall;  // CLOCK_REALTIME at detection, to match with dmesg/journal
    int cpu;
    long nivcsw, nvcsw, minflt, majflt;  // since the last snapshot
  };
  static constexpr std::size_t kMax = 64;

  void record(std::uint64_t now, const char* what) {
    ++count_;
    if (stalls_.size() >= kMax) {
      return;
    }
    rusage ru{};
    ::getrusage(RUSAGE_THREAD, &ru);
    Stall st{.at_ns = last_ns_,
             .gap_ns = now - last_ns_,
             .what = what,
             .wall = {},
             .cpu = ::sched_getcpu(),
             .nivcsw = ru.ru_nivcsw - snap_.ru_nivcsw,
             .nvcsw = ru.ru_nvcsw - snap_.ru_nvcsw,
             .minflt = ru.ru_minflt - snap_.ru_minflt,
             .majflt = ru.ru_majflt - snap_.ru_majflt};
    ::clock_gettime(CLOCK_REALTIME, &st.wall);
    stalls_.push_back(st);
    snap_ = ru;
  }

  std::uint64_t threshold_ns_;
  std::uint64_t last_ns_ = 0;
  rusage snap_{};
  std::vector<Stall> stalls_;
  std::size_t count_ = 0;
};

// One accepted client: plain TCP, or TLS when `ssl` is set.
struct Conn {
  int fd = -1;
  SSL* ssl = nullptr;
  std::string rx;  // bytes received but not yet parsed into whole frames
};

void close_conn(Conn& c) {
  if (c.ssl) {
    SSL_free(c.ssl);
    c.ssl = nullptr;
  }
  if (c.fd >= 0) {
    ::close(c.fd);
    c.fd = -1;
  }
}

bool send_all(int fd, const char* data, std::size_t len) {
  while (len > 0) {
    ssize_t n = ::send(fd, data, len, MSG_NOSIGNAL);
    if (n < 0) {
      if (errno == EINTR && !g_stop) {
        continue;
      }
      return false;
    }
    data += n;
    len -= static_cast<std::size_t>(n);
  }
  return true;
}

// Waits until `fd` is ready for what OpenSSL asked for. False on error or stop.
bool wait_ssl(const Conn& c, int ret) {
  const int err = SSL_get_error(c.ssl, ret);
  short events = 0;
  if (err == SSL_ERROR_WANT_WRITE) {
    events = POLLOUT;
  } else if (err == SSL_ERROR_WANT_READ) {
    events = POLLIN;
  } else {
    return false;
  }
  pollfd p{.fd = c.fd, .events = events, .revents = 0};
  return ::poll(&p, 1, -1) > 0 && !g_stop;
}

bool write_all(Conn& c, const char* data, std::size_t len) {
  if (!c.ssl) {
    return send_all(c.fd, data, len);
  }
  while (len > 0) {
    const int n = SSL_write(c.ssl, data, static_cast<int>(len));
    if (n > 0) {
      data += n;
      len -= static_cast<std::size_t>(n);
    } else if (!wait_ssl(c, n)) {
      return false;
    }
  }
  return true;
}

// Blocking read, used only during the upgrade handshake.
ssize_t read_some(Conn& c, char* buf, std::size_t len) {
  if (!c.ssl) {
    return ::recv(c.fd, buf, len, 0);
  }
  while (true) {
    const int n = SSL_read(c.ssl, buf, static_cast<int>(len));
    if (n > 0) {
      return n;
    }
    if (!wait_ssl(c, n)) {
      return -1;
    }
  }
}

// Self-signed P-256 certificate for "localhost", valid for a day.
SSL_CTX* make_server_ctx(const std::string& cipher) {
  SSL_CTX* ctx = SSL_CTX_new(TLS_server_method());
  EVP_PKEY* key = EVP_EC_gen("P-256");
  X509* cert = X509_new();
  if (!ctx || !key || !cert) {
    return nullptr;
  }
  ASN1_INTEGER_set(X509_get_serialNumber(cert), 1);
  X509_gmtime_adj(X509_getm_notBefore(cert), -3600);
  X509_gmtime_adj(X509_getm_notAfter(cert), 24 * 3600);
  X509_set_pubkey(cert, key);
  X509_NAME* name = X509_get_subject_name(cert);
  X509_NAME_add_entry_by_txt(name, "CN", MBSTRING_ASC, reinterpret_cast<const unsigned char*>("localhost"), -1, -1, 0);
  X509_set_issuer_name(cert, name);
  if (X509_sign(cert, key, EVP_sha256()) == 0 || SSL_CTX_use_certificate(ctx, cert) != 1 ||
      SSL_CTX_use_PrivateKey(ctx, key) != 1) {
    ERR_print_errors_fp(stderr);
    return nullptr;
  }
  if (!cipher.empty() &&
      (SSL_CTX_set_min_proto_version(ctx, TLS1_3_VERSION) != 1 || SSL_CTX_set_ciphersuites(ctx, cipher.c_str()) != 1)) {
    ERR_print_errors_fp(stderr);
    return nullptr;
  }
  X509_free(cert);
  EVP_PKEY_free(key);
  return ctx;
}

std::string websocket_accept(std::string_view key) {
  static constexpr std::string_view kGuid = "258EAFA5-E914-47DA-95CA-C5AB0DC85B11";
  std::string input(key);
  input += kGuid;
  unsigned char digest[SHA_DIGEST_LENGTH];
  SHA1(reinterpret_cast<const unsigned char*>(input.data()), input.size(), digest);
  char out[64];
  int n = EVP_EncodeBlock(reinterpret_cast<unsigned char*>(out), digest, SHA_DIGEST_LENGTH);
  return std::string(out, static_cast<std::size_t>(n));
}

// Reads the HTTP upgrade request and answers 101. Returns false on error.
bool handshake(Conn& c) {
  std::string req;
  char buf[4096];
  while (req.find("\r\n\r\n") == std::string::npos) {
    ssize_t n = read_some(c, buf, sizeof(buf));
    if (n <= 0) {
      return false;
    }
    req.append(buf, static_cast<std::size_t>(n));
    if (req.size() > 16 * 1024) {
      return false;
    }
  }

  // Header names are case-insensitive.
  std::string lower = req;
  for (auto& c : lower) {
    c = static_cast<char>(std::tolower(static_cast<unsigned char>(c)));
  }
  static constexpr std::string_view kKeyHeader = "sec-websocket-key:";
  auto pos = lower.find(kKeyHeader);
  if (pos == std::string::npos) {
    return false;
  }
  pos += kKeyHeader.size();
  auto end = req.find("\r\n", pos);
  std::string_view key(req.data() + pos, end - pos);
  while (!key.empty() && key.front() == ' ') {
    key.remove_prefix(1);
  }
  while (!key.empty() && key.back() == ' ') {
    key.remove_suffix(1);
  }

  std::string resp =
      "HTTP/1.1 101 Switching Protocols\r\n"
      "Upgrade: websocket\r\n"
      "Connection: Upgrade\r\n"
      "Sec-WebSocket-Accept: " +
      websocket_accept(key) + "\r\n\r\n";
  return write_all(c, resp.data(), resp.size());
}

// Unmasked server-to-client control frame (payload <= 125 bytes).
bool send_control(Conn& c, unsigned char opcode, std::string_view payload) {
  std::string out;
  out.push_back(static_cast<char>(0x80 | opcode));
  out.push_back(static_cast<char>(payload.size()));
  out.append(payload);
  return write_all(c, out.data(), out.size());
}

// Reads whatever the client sent without blocking and answers control frames.
// Returns false once the client is gone or has sent a close frame.
bool service_client(Conn& c) {
  char buf[4096];
  while (c.ssl) {
    // The TLS socket is non-blocking after the handshake.
    const int n = SSL_read(c.ssl, buf, sizeof(buf));
    if (n > 0) {
      c.rx.append(buf, static_cast<std::size_t>(n));
      continue;
    }
    const int err = SSL_get_error(c.ssl, n);
    if (err == SSL_ERROR_WANT_READ || err == SSL_ERROR_WANT_WRITE) {
      break;
    }
    return false;  // closed or failed
  }
  while (!c.ssl) {
    ssize_t n = ::recv(c.fd, buf, sizeof(buf), MSG_DONTWAIT);
    if (n > 0) {
      c.rx.append(buf, static_cast<std::size_t>(n));
      continue;
    }
    if (n == 0) {
      return false;  // peer closed
    }
    if (errno == EAGAIN || errno == EWOULDBLOCK) {
      break;
    }
    if (errno == EINTR) {
      continue;
    }
    return false;
  }

  std::size_t pos = 0;
  while (true) {
    const auto* p = reinterpret_cast<const unsigned char*>(c.rx.data()) + pos;
    const std::size_t avail = c.rx.size() - pos;
    if (avail < 2) {
      break;
    }
    const unsigned char opcode = p[0] & 0x0f;
    const bool masked = (p[1] & 0x80) != 0;
    std::uint64_t len = p[1] & 0x7f;
    std::size_t header = 2;
    if (len == 126) {
      if (avail < 4) {
        break;
      }
      len = (static_cast<std::uint64_t>(p[2]) << 8) | p[3];
      header = 4;
    } else if (len == 127) {
      if (avail < 10) {
        break;
      }
      len = 0;
      for (int i = 0; i < 8; ++i) {
        len = (len << 8) | p[2 + i];
      }
      header = 10;
    }
    const std::size_t mask_at = header;
    if (masked) {
      header += 4;
    }
    if (avail < header + len) {
      break;
    }

    std::string payload(reinterpret_cast<const char*>(p) + header, static_cast<std::size_t>(len));
    if (masked) {
      for (std::size_t i = 0; i < payload.size(); ++i) {
        payload[i] = static_cast<char>(payload[i] ^ p[mask_at + (i % 4)]);
      }
    }
    pos += header + static_cast<std::size_t>(len);

    if (opcode == 0x9) {  // ping
      if (!send_control(c, 0xA, payload)) {
        return false;
      }
    } else if (opcode == 0x8) {  // close: echo the status code, then drop
      send_control(c, 0x8, std::string_view(payload).substr(0, 2));
      return false;
    }
  }
  c.rx.erase(0, pos);
  return true;
}

// Appends the header of an unmasked, unfragmented frame.
void append_header(std::vector<char>& frame, std::uint8_t opcode, std::size_t payload) {
  frame.push_back(static_cast<char>(0x80 | opcode));
  if (payload <= 125) {
    frame.push_back(static_cast<char>(payload));
  } else if (payload <= 65535) {
    frame.push_back(126);
    frame.push_back(static_cast<char>((payload >> 8) & 0xff));
    frame.push_back(static_cast<char>(payload & 0xff));
  } else {
    frame.push_back(127);
    for (int i = 7; i >= 0; --i) {
      frame.push_back(static_cast<char>((static_cast<uint64_t>(payload) >> (i * 8)) & 0xff));
    }
  }
}

// Server-to-client TEXT frame: header + payload.
std::vector<char> make_frame(std::size_t payload, std::size_t& payload_offset) {
  std::vector<char> frame;
  append_header(frame, 0x1, payload);
  payload_offset = frame.size();
  frame.resize(frame.size() + payload, 'a');
  return frame;
}

// A recording turned into ready-to-send frames, grouped by arrival time.
class Replay {
 public:
  Replay(const std::string& path, double speed) {
    std::uint64_t first_ns = 0;
    std::uint64_t last_ns = 0;
    bench::read_recording(path, [&](std::uint64_t recv_ns, std::uint8_t opcode, std::string_view payload) {
      if (stamps_.empty()) {
        first_ns = last_ns = recv_ns;
      }
      if (stamps_.empty() || recv_ns > last_ns) {
        const auto offset = static_cast<double>(recv_ns - first_ns) / speed;
        batches_.push_back(
            {.offset_ns = static_cast<std::uint64_t>(offset), .begin = data_.size(), .first_stamp = stamps_.size()});
        last_ns = recv_ns;
      }
      append_header(data_, opcode, bench::kTimestampDigits + payload.size());
      stamps_.push_back(data_.size());
      data_.resize(data_.size() + bench::kTimestampDigits, '0');
      data_.insert(data_.end(), payload.begin(), payload.end());
    });
    if (batches_.empty()) {
      throw std::runtime_error(path + " has no messages");
    }
    // Laps of a looped replay are 1 ms apart.
    length_ns_ = batches_.back().offset_ns + 1'000'000;
  }

  std::size_t batches() const {
    return batches_.size();
  }
  std::size_t messages() const {
    return stamps_.size();
  }
  std::size_t messages(std::uint64_t tick) const {
    return last_stamp(tick % batches_.size()) - batches_[tick % batches_.size()].first_stamp;
  }
  std::uint64_t length_ns() const {
    return length_ns_;
  }
  std::uint64_t offset_ns(std::uint64_t tick) const {
    return tick / batches_.size() * length_ns_ + batches_[tick % batches_.size()].offset_ns;
  }

  // Writes the timestamps of one batch and pulls it into the cache, so that a
  // cold read of a large recording does not count as latency.
  void prepare(std::uint64_t tick, std::uint64_t scheduled) {
    const std::size_t i = tick % batches_.size();
    for (std::size_t s = batches_[i].first_stamp; s < last_stamp(i); ++s) {
      bench::encode_timestamp(data_.data() + stamps_[s], scheduled);
    }
    const std::string_view batch = frames(tick);
    for (std::size_t k = 0; k < batch.size(); k += 64) {
      __builtin_prefetch(batch.data() + k);
    }
  }
  std::string_view frames(std::uint64_t tick) const {
    const std::size_t i = tick % batches_.size();
    const std::size_t end = i + 1 < batches_.size() ? batches_[i + 1].begin : data_.size();
    return {data_.data() + batches_[i].begin, end - batches_[i].begin};
  }

 private:
  struct Batch {
    std::uint64_t offset_ns;  // from the start of the replay, speed applied
    std::size_t begin;  // in data_
    std::size_t first_stamp;  // in stamps_
  };

  std::size_t last_stamp(std::size_t i) const {
    return i + 1 < batches_.size() ? batches_[i + 1].first_stamp : stamps_.size();
  }

  std::vector<char> data_;
  std::vector<std::size_t> stamps_;  // where each message's timestamp goes in data_
  std::vector<Batch> batches_;
  std::uint64_t length_ns_ = 0;
};

}  // namespace

int main(int argc, const char* const argv[]) {
  Options opt;
  if (!parse(argc, argv, opt)) {
    return EXIT_FAILURE;
  }

  std::optional<Replay> replay;
  if (!opt.replay.empty()) {
    try {
      replay.emplace(opt.replay, opt.speed);
    } catch (const std::exception& err) {
      std::fprintf(stderr, "push_server: %s\n", err.what());
      return EXIT_FAILURE;
    }
  }

  // Stop the send loop on SIGINT/SIGTERM so the summary (late ticks) is still printed.
  struct sigaction sa{};
  sa.sa_handler = on_signal;
  ::sigaction(SIGINT, &sa, nullptr);
  ::sigaction(SIGTERM, &sa, nullptr);

  int listener = ::socket(AF_INET, SOCK_STREAM, 0);
  int one = 1;
  ::setsockopt(listener, SOL_SOCKET, SO_REUSEADDR, &one, sizeof(one));
  sockaddr_in addr{};
  addr.sin_family = AF_INET;
  addr.sin_port = htons(opt.port);
  addr.sin_addr.s_addr = htonl(INADDR_LOOPBACK);
  if (::bind(listener, reinterpret_cast<sockaddr*>(&addr), sizeof(addr)) != 0 || ::listen(listener, 128) != 0) {
    std::perror("bind/listen");
    return EXIT_FAILURE;
  }
  if (replay) {
    std::printf(
        "push_server: port %u, waiting for %zu connection(s); replay %s at %gx: %zu messages in %zu writes, %.1f s%s\n",
        opt.port, opt.connections, opt.replay.c_str(), opt.speed, replay->messages(), replay->batches(),
        static_cast<double>(replay->length_ns()) / 1e9, opt.loop ? ", looped" : "");
  } else {
    std::printf(
        "push_server: port %u, waiting for %zu connection(s); rate %u msg/s per connection, payload %zu, burst %u\n",
        opt.port, opt.connections, opt.rate, opt.payload, opt.burst);
  }
  std::fflush(stdout);

  SSL_CTX* ssl_ctx = nullptr;
  if (opt.secure) {
    ssl_ctx = make_server_ctx(opt.cipher);
    if (!ssl_ctx) {
      std::fprintf(stderr, "failed to set up TLS\n");
      return EXIT_FAILURE;
    }
  }

  std::vector<Conn> clients;
  while (clients.size() < opt.connections) {
    int fd = ::accept(listener, nullptr, nullptr);
    if (fd < 0 && g_stop) {
      return EXIT_FAILURE;
    }
    if (fd < 0) {
      std::perror("accept");
      continue;
    }
    ::setsockopt(fd, IPPROTO_TCP, TCP_NODELAY, &one, sizeof(one));
    Conn c{.fd = fd, .ssl = nullptr, .rx = {}};
    if (ssl_ctx) {
      c.ssl = SSL_new(ssl_ctx);
      SSL_set_fd(c.ssl, fd);
      if (SSL_accept(c.ssl) != 1) {
        std::fprintf(stderr, "TLS handshake failed\n");
        ERR_print_errors_fp(stderr);
        close_conn(c);
        continue;
      }
    }
    if (!handshake(c)) {
      std::fprintf(stderr, "handshake failed\n");
      close_conn(c);
      continue;
    }
    if (c.ssl) {
      // Lets service_client() poll with SSL_read; write_all() waits on WANT_WRITE.
      ::fcntl(fd, F_SETFL, ::fcntl(fd, F_GETFL) | O_NONBLOCK);
      std::printf("push_server: TLS %s %s\n", SSL_get_version(c.ssl), SSL_get_cipher_name(c.ssl));
    }
    clients.push_back(std::move(c));
    std::printf("push_server: client %zu/%zu connected\n", clients.size(), opt.connections);
    std::fflush(stdout);
  }

  std::size_t payload_offset = 0;
  std::vector<char> frame = make_frame(opt.payload, payload_offset);
  char* stamp = frame.data() + payload_offset;
  // --flood: all burst frames in one buffer, one write per tick.
  std::vector<char> flood_frames;
  if (opt.flood) {
    for (unsigned int b = 0; b < opt.burst; ++b) {
      flood_frames.insert(flood_frames.end(), frame.begin(), frame.end());
    }
  }

  const std::uint64_t period_ns = 1'000'000'000ull * opt.burst / opt.rate;
  const std::uint64_t start_ns = bench::now_ns() + 100'000'000ull;  // let clients settle
  const std::uint64_t end_ns = opt.duration == 0 ? 0 : start_ns + opt.duration * 1'000'000'000ull;
  // A tick is late if it starts more than one period behind, in a replay more than 100 us.
  const std::uint64_t late_ns = replay ? 100'000 : opt.flood ? ~std::uint64_t{0} / 2 : period_ns;
  std::uint64_t late_ticks = 0;
  std::uint64_t ticks_sent = 0;
  std::uint64_t messages_sent = 0;
  constexpr std::uint64_t kServiceEveryNs = 1'000'000;  // read client frames ~1 kHz
  std::uint64_t next_service_ns = 0;
  auto drop = [&](std::size_t i, const char* why) {
    std::printf("push_server: client %s\n", why);
    close_conn(clients[i]);
    clients.erase(clients.begin() + static_cast<std::ptrdiff_t>(i));
  };
  StallTracer stalls(std::uint64_t{opt.stall_us} * 1000);
  auto service_all = [&](std::uint64_t now) {
    next_service_ns = now + kServiceEveryNs;
    stalls.snapshot();
    for (std::size_t i = 0; i < clients.size();) {
      if (!service_client(clients[i])) {
        drop(i, "closed");
        continue;
      }
      ++i;
    }
  };
  if (replay) {
    std::printf("push_server: sending the recording\n");
    replay->prepare(0, start_ns);
  } else if (opt.flood) {
    std::printf("push_server: flooding, %u frame(s) per write\n", opt.burst);
  } else {
    std::printf("push_server: sending, tick every %lu ns\n", static_cast<unsigned long>(period_ns));
  }
  std::fflush(stdout);

  for (std::uint64_t tick = 0; !clients.empty() && !g_stop; ++tick) {
    if (replay && !opt.loop && tick == replay->batches()) {
      break;
    }
    std::uint64_t scheduled = start_ns + (replay ? replay->offset_ns(tick) : tick * period_ns);
    if (opt.flood) {
      scheduled = std::max(start_ns, bench::now_ns());
    }
    if (end_ns != 0 && scheduled >= end_ns) {
      break;
    }
    std::uint64_t now = bench::now_ns();
    stalls.observe(now, "send");
    if (now > scheduled + late_ns) {
      ++late_ticks;
    }
    if (now >= next_service_ns) {
      service_all(now);
      now = bench::now_ns();
      stalls.observe(now, "service");
    }
    while (now < scheduled && !g_stop) {
      now = bench::now_ns();
      stalls.observe(now, "wait");
      if (now >= next_service_ns) {
        service_all(now);
        now = bench::now_ns();
        stalls.observe(now, "service");
      }
    }
    // A signal cuts the wait short: don't send a frame stamped in the future.
    if (clients.empty() || g_stop) {
      break;
    }

    // The stamp is the schedule, not `now`: if we fall behind, clients see it.
    // Replay batches were prepared ahead of time, below.
    if (opt.flood) {
      const std::uint64_t sent = bench::now_ns();
      for (unsigned int b = 0; b < opt.burst; ++b) {
        bench::encode_timestamp(flood_frames.data() + b * frame.size() + payload_offset, sent);
      }
    } else if (!replay) {
      bench::encode_timestamp(stamp, scheduled);
    }
    ++ticks_sent;
    messages_sent += replay ? replay->messages(tick) : opt.burst;
    for (std::size_t i = 0; i < clients.size();) {
      bool ok = true;
      if (replay) {
        const std::string_view frames = replay->frames(tick);
        ok = write_all(clients[i], frames.data(), frames.size());
      } else if (opt.flood) {
        ok = write_all(clients[i], flood_frames.data(), flood_frames.size());
      } else {
        for (unsigned int b = 0; b < opt.burst && ok; ++b) {
          ok = write_all(clients[i], frame.data(), frame.size());
        }
      }
      if (!ok) {
        drop(i, "disconnected");
        continue;
      }
      ++i;
    }
    if (replay) {
      replay->prepare(tick + 1, start_ns + replay->offset_ns(tick + 1));
    }
  }

  std::printf("push_server: done, ticks %lu, late ticks %lu, messages %lu\n", static_cast<unsigned long>(ticks_sent),
              static_cast<unsigned long>(late_ticks), static_cast<unsigned long>(messages_sent));
  stalls.report(start_ns);
  {
    // Near 100%: the server, not the client, set the pace (--flood).
    rusage ru{};
    ::getrusage(RUSAGE_SELF, &ru);
    const double cpu = static_cast<double>(ru.ru_utime.tv_sec + ru.ru_stime.tv_sec) +
                       static_cast<double>(ru.ru_utime.tv_usec + ru.ru_stime.tv_usec) / 1e6;
    const double wall = static_cast<double>(bench::now_ns() - start_ns) / 1e9;
    std::printf("push_server: cpu %.1f%% of one core while sending (user %.2fs sys %.2fs, %.2fs)\n",
                wall > 0 ? 100.0 * cpu / wall : 0.0,
                static_cast<double>(ru.ru_utime.tv_sec) + ru.ru_utime.tv_usec / 1e6,
                static_cast<double>(ru.ru_stime.tv_sec) + ru.ru_stime.tv_usec / 1e6, wall);
  }
  for (auto& c : clients) {
    close_conn(c);
  }
  SSL_CTX_free(ssl_ctx);
  ::close(listener);
  return EXIT_SUCCESS;
}
