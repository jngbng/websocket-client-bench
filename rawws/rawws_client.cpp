// Hand-written low-latency WebSocket client (push mode only).
//
// No WebSocket or event-loop library: a non-blocking TCP socket, optional
// OpenSSL, and a minimal frame parser. It is the baseline for "what is left
// once the library is gone":
//
// - frames are parsed in place in one reusable receive buffer and handed to
//   the latency recorder as views, without copying or allocating
// - every readable socket is drained until EAGAIN before waiting again
// - --busy-poll spins on non-blocking reads; otherwise it sleeps in epoll_wait
// - TCP_NODELAY is set; --tcp-ack applies like in every other client
//
// Only what an exchange market-data stream needs is implemented: TEXT/BINARY
// (also fragmented), ping -> pong, close. No extensions (permessage-deflate).
// Protocol errors (RSV bits, masked or oversized frames, bad fragmentation) end
// the run instead of being guessed around.

#include <arpa/inet.h>
#include <fcntl.h>
#include <netdb.h>
#include <netinet/in.h>
#include <netinet/tcp.h>
#include <openssl/err.h>
#include <openssl/evp.h>
#include <openssl/rand.h>
#include <openssl/sha.h>
#include <openssl/ssl.h>
#include <poll.h>
#include <signal.h>
#include <sys/epoll.h>
#include <sys/socket.h>
#include <unistd.h>

#include <cerrno>
#include <cstdint>
#include <cstdio>
#include <cstdlib>
#include <cstring>
#include <optional>
#include <string>
#include <string_view>
#include <vector>

#include "common/cmd.h"
#include "common/latency.h"

namespace {

constexpr std::size_t kInitialBuffer = 1 << 20;  // grows only for frames larger than this
constexpr std::size_t kMinReadRoom = 64 * 1024;  // compact the buffer when less is free
constexpr std::uint64_t kMaxMessage = 64ull << 20;  // a larger frame or message ends the run

enum : std::uint8_t {
  kOpContinuation = 0x0,
  kOpText = 0x1,
  kOpBinary = 0x2,
  kOpClose = 0x8,
  kOpPing = 0x9,
  kOpPong = 0xA,
};

[[noreturn]] void die(const char* what) {
  std::fprintf(stderr, "rawws: %s: %s\n", what, std::strerror(errno));
  ERR_print_errors_fp(stderr);
  std::exit(EXIT_FAILURE);
}

std::string base64(const unsigned char* data, int len) {
  std::string out(4 * ((len + 2) / 3), '\0');
  const int n = EVP_EncodeBlock(reinterpret_cast<unsigned char*>(out.data()), data, len);
  out.resize(static_cast<std::size_t>(n));
  return out;
}

struct Conn {
  int fd = -1;
  SSL* ssl = nullptr;
  std::vector<char> buf = std::vector<char>(kInitialBuffer);
  std::size_t rpos = 0;  // start of unparsed bytes
  std::size_t wpos = 0;  // end of received bytes
  std::string fragments;  // payload of a fragmented message being assembled
  std::uint8_t fragment_opcode = 0;
};

// Blocking until everything is written (handshake, pong and close are rare).
void write_all(Conn& c, const char* data, std::size_t len) {
  while (len > 0) {
    ssize_t n;
    if (c.ssl) {
      n = SSL_write(c.ssl, data, static_cast<int>(len));
      if (n <= 0) {
        const int err = SSL_get_error(c.ssl, static_cast<int>(n));
        if (err == SSL_ERROR_WANT_READ || err == SSL_ERROR_WANT_WRITE) {
          pollfd p{
              .fd = c.fd, .events = static_cast<short>(err == SSL_ERROR_WANT_READ ? POLLIN : POLLOUT), .revents = 0};
          ::poll(&p, 1, 100);
          continue;
        }
        die("SSL_write");
      }
    } else {
      n = ::send(c.fd, data, len, MSG_NOSIGNAL);
      if (n < 0) {
        if (errno == EAGAIN || errno == EWOULDBLOCK || errno == EINTR) {
          pollfd p{.fd = c.fd, .events = POLLOUT, .revents = 0};
          ::poll(&p, 1, 100);
          continue;
        }
        die("send");
      }
    }
    data += n;
    len -= static_cast<std::size_t>(n);
  }
}

// Control frames only (payload <= 125 bytes). Client frames are masked with a
// random key, as RFC 6455 requires.
void send_frame(Conn& c, std::uint8_t opcode, std::string_view payload) {
  unsigned char key[4];
  RAND_bytes(key, sizeof(key));
  std::string frame;
  frame.push_back(static_cast<char>(0x80 | opcode));
  frame.push_back(static_cast<char>(0x80 | payload.size()));
  frame.append(reinterpret_cast<const char*>(key), sizeof(key));
  for (std::size_t i = 0; i < payload.size(); ++i) {
    frame.push_back(static_cast<char>(payload[i] ^ static_cast<char>(key[i & 3])));
  }
  write_all(c, frame.data(), frame.size());
}

void connect_tcp(Conn& c, const CmdOpt& opt) {
  addrinfo hints{};
  hints.ai_family = AF_UNSPEC;
  hints.ai_socktype = SOCK_STREAM;
  addrinfo* res = nullptr;
  const std::string port = std::to_string(opt.port);
  if (::getaddrinfo(opt.host.c_str(), port.c_str(), &hints, &res) != 0 || res == nullptr) {
    die("getaddrinfo");
  }
  for (addrinfo* ai = res; ai != nullptr; ai = ai->ai_next) {
    c.fd = ::socket(ai->ai_family, ai->ai_socktype, ai->ai_protocol);
    if (c.fd >= 0 && ::connect(c.fd, ai->ai_addr, ai->ai_addrlen) == 0) {
      break;
    }
    if (c.fd >= 0) {
      ::close(c.fd);
      c.fd = -1;
    }
  }
  ::freeaddrinfo(res);
  if (c.fd < 0) {
    die("connect");
  }
  const int one = 1;
  ::setsockopt(c.fd, IPPROTO_TCP, TCP_NODELAY, &one, sizeof(one));
}

// Blocking read used only during the handshake.
std::size_t read_blocking(Conn& c, char* out, std::size_t cap) {
  const ssize_t n = c.ssl ? SSL_read(c.ssl, out, static_cast<int>(cap)) : ::recv(c.fd, out, cap, 0);
  if (n <= 0) {
    die("read during handshake");
  }
  return static_cast<std::size_t>(n);
}

void handshake(Conn& c, const CmdOpt& opt, SSL_CTX* ssl_ctx) {
  if (ssl_ctx) {
    c.ssl = SSL_new(ssl_ctx);
    SSL_set_fd(c.ssl, c.fd);
    SSL_set_tlsext_host_name(c.ssl, opt.host.c_str());
    // One read() can bring several records instead of two read()s (header, body)
    // per record. drain() reads until WANT_READ, so nothing is left behind.
    SSL_set_read_ahead(c.ssl, 1);
    if (SSL_connect(c.ssl) != 1) {
      die("SSL_connect");
    }
  }

  unsigned char nonce[16];
  RAND_bytes(nonce, sizeof(nonce));
  const std::string key = base64(nonce, sizeof(nonce));
  const std::string req = "GET / HTTP/1.1\r\nHost: " + opt.host + ':' + std::to_string(opt.port) +
                          "\r\nUpgrade: websocket\r\nConnection: Upgrade\r\nSec-WebSocket-Key: " + key +
                          "\r\nSec-WebSocket-Version: 13\r\n\r\n";
  write_all(c, req.data(), req.size());

  // Read the response; bytes after the header are already frames and stay in buf.
  std::size_t end = std::string_view::npos;
  while (end == std::string_view::npos) {
    c.wpos += read_blocking(c, c.buf.data() + c.wpos, c.buf.size() - c.wpos);
    end = std::string_view(c.buf.data(), c.wpos).find("\r\n\r\n");
  }
  const std::string_view head(c.buf.data(), end);

  const std::string magic = key + "258EAFA5-E914-47DA-95CA-C5AB0DC85B11";
  unsigned char digest[SHA_DIGEST_LENGTH];
  SHA1(reinterpret_cast<const unsigned char*>(magic.data()), magic.size(), digest);
  const std::string accept = base64(digest, SHA_DIGEST_LENGTH);
  if (head.substr(0, 12) != "HTTP/1.1 101" || head.find(accept) == std::string_view::npos) {
    std::fprintf(stderr, "rawws: handshake rejected:\n%.*s\n", static_cast<int>(head.size()), head.data());
    std::exit(EXIT_FAILURE);
  }
  c.rpos = end + 4;

  ::fcntl(c.fd, F_SETFL, ::fcntl(c.fd, F_GETFL) | O_NONBLOCK);
}

class Client {
 public:
  explicit Client(bench::LatencyRecorder& latency) : latency_(latency) {
  }

  // Reads everything the socket (and TLS) has and handles every complete frame.
  // Returns false if nothing was read.
  bool drain(Conn& c) {
    bool any = false;
    while (true) {
      if (c.buf.size() - c.wpos < kMinReadRoom) {
        make_room(c);
      }
      ssize_t n;
      if (c.ssl) {
        n = SSL_read(c.ssl, c.buf.data() + c.wpos, static_cast<int>(c.buf.size() - c.wpos));
        if (n <= 0) {
          const int err = SSL_get_error(c.ssl, static_cast<int>(n));
          if (err == SSL_ERROR_WANT_READ || err == SSL_ERROR_WANT_WRITE) {
            return any;
          }
          latency_.abort_run(err == SSL_ERROR_ZERO_RETURN ? "connection closed" : "TLS read failed");
        }
      } else {
        n = ::recv(c.fd, c.buf.data() + c.wpos, c.buf.size() - c.wpos, 0);
        if (n <= 0) {
          if (n < 0 && (errno == EAGAIN || errno == EWOULDBLOCK || errno == EINTR)) {
            return any;
          }
          latency_.abort_run(n == 0 ? "connection closed" : "recv failed");
        }
      }
      any = true;
      c.wpos += static_cast<std::size_t>(n);
      parse(c);
    }
  }

  // Frames that arrived with the handshake response.
  void parse_pending(Conn& c) {
    parse(c);
  }

 private:
  void make_room(Conn& c) {
    const std::size_t pending = c.wpos - c.rpos;
    if (c.rpos != 0) {
      std::memmove(c.buf.data(), c.buf.data() + c.rpos, pending);
      c.rpos = 0;
      c.wpos = pending;
    }
    if (c.buf.size() - c.wpos < kMinReadRoom) {
      c.buf.resize(c.buf.size() * 2);  // a frame larger than the buffer
    }
  }

  void parse(Conn& c) {
    while (true) {
      const auto* p = reinterpret_cast<const std::uint8_t*>(c.buf.data() + c.rpos);
      const std::size_t avail = c.wpos - c.rpos;
      if (avail < 2) {
        break;
      }
      const bool fin = (p[0] & 0x80) != 0;
      const std::uint8_t opcode = p[0] & 0x0F;
      if ((p[0] & 0x70) != 0) {
        latency_.abort_run("protocol error: RSV bit set (no extension was negotiated)");
      }
      if ((p[1] & 0x80) != 0) {
        latency_.abort_run("protocol error: masked frame from server");
      }
      std::uint64_t len = p[1] & 0x7F;
      std::size_t header = 2;
      if (len == 126) {
        header = 4;
        if (avail < header) {
          break;
        }
        len = (std::uint64_t{p[2]} << 8) | p[3];
      } else if (len == 127) {
        header = 10;
        if (avail < header) {
          break;
        }
        len = 0;
        for (int i = 2; i < 10; ++i) {
          len = (len << 8) | p[i];
        }
      }
      if (len > kMaxMessage) {
        latency_.abort_run("protocol error: frame too large");
      }
      if ((opcode & 0x8) != 0 && (len > 125 || !fin)) {
        latency_.abort_run("protocol error: control frame too long or fragmented");
      }
      if (avail < header || avail - header < len) {
        break;  // incomplete: wait for more bytes
      }
      const std::string_view data(c.buf.data() + c.rpos + header, len);
      c.rpos += header + len;
      on_frame(c, fin, opcode, data);
    }
    if (c.rpos == c.wpos) {
      c.rpos = c.wpos = 0;  // common case: everything consumed, no memmove needed
    }
  }

  void on_frame(Conn& c, bool fin, std::uint8_t opcode, std::string_view data) {
    switch (opcode) {
      case kOpText:
      case kOpBinary:
        if (c.fragment_opcode != 0) {
          latency_.abort_run("protocol error: new message inside a fragmented one");
        }
        if (fin) {
          latency_.on_message(data);
          latency_.after_message(c.fd);
        } else {
          c.fragment_opcode = opcode;
          c.fragments.assign(data);
        }
        return;
      case kOpContinuation:
        if (c.fragment_opcode == 0) {
          latency_.abort_run("protocol error: continuation without a first fragment");
        }
        if (c.fragments.size() + data.size() > kMaxMessage) {
          latency_.abort_run("protocol error: message too large");
        }
        c.fragments.append(data);
        if (fin) {
          latency_.on_message(c.fragments);
          latency_.after_message(c.fd);
          c.fragments.clear();
          c.fragment_opcode = 0;
        }
        return;
      case kOpPing:
        send_frame(c, kOpPong, data);
        return;
      case kOpPong:
        return;
      case kOpClose:
        send_frame(c, kOpClose, data.substr(0, 2));
        latency_.abort_run("connection closed");
      default:
        latency_.abort_run("unknown opcode");
    }
  }

  bench::LatencyRecorder& latency_;
};

int run(const CmdOpt& opt) {
  if (opt.mode != BenchMode::push) {
    std::fprintf(stderr, "rawws: only --mode push is supported\n");
    return EXIT_FAILURE;
  }
  if (opt.deflate) {
    std::fprintf(stderr, "rawws: --deflate is not supported\n");
    return EXIT_FAILURE;
  }

  ::signal(SIGPIPE, SIG_IGN);  // SSL_write() uses write(): a closed peer must not kill us

  SSL_CTX* ssl_ctx = nullptr;
  if (opt.secure) {
    ssl_ctx = SSL_CTX_new(TLS_client_method());
    SSL_CTX_set_min_proto_version(ssl_ctx, TLS1_2_VERSION);
    SSL_CTX_set_verify(ssl_ctx, SSL_VERIFY_NONE, nullptr);  // bench server: self-signed
  }

  bench::LatencyRecorder latency("rawws", opt);
  Client client(latency);

  std::vector<Conn> conns(opt.connections);
  for (auto& c : conns) {
    connect_tcp(c, opt);
    handshake(c, opt, ssl_ctx);
  }
  std::printf("rawws: %zu connection(s) open%s, %s\n", conns.size(), opt.secure ? " (wss)" : "",
              opt.busy_poll ? "busy-poll" : "epoll");
  std::fflush(stdout);
  for (auto& c : conns) {
    client.parse_pending(c);
  }

  if (opt.busy_poll) {
    while (true) {
      for (auto& c : conns) {
        client.drain(c);
      }
    }
  }

  const int ep = ::epoll_create1(0);
  for (std::size_t i = 0; i < conns.size(); ++i) {
    epoll_event ev{};
    ev.events = EPOLLIN;
    ev.data.u64 = i;
    if (::epoll_ctl(ep, EPOLL_CTL_ADD, conns[i].fd, &ev) != 0) {
      die("epoll_ctl");
    }
  }
  std::vector<epoll_event> events(conns.size());
  while (true) {
    // Records TLS already decrypted (or read off the socket) are invisible to epoll.
    int timeout = -1;
    for (auto& c : conns) {
      if (c.ssl && SSL_has_pending(c.ssl)) {
        timeout = 0;
      }
    }
    const int n = ::epoll_wait(ep, events.data(), static_cast<int>(events.size()), timeout);
    if (n < 0 && errno != EINTR) {
      die("epoll_wait");
    }
    if (timeout == 0) {
      for (auto& c : conns) {
        client.drain(c);
      }
      continue;
    }
    for (int i = 0; i < n; ++i) {
      client.drain(conns[events[i].data.u64]);
    }
  }
}

}  // namespace

int main(int argc, const char* const argv[]) {
  auto opt = parse_opt(argc, argv);
  if (!opt) {
    return EXIT_FAILURE;
  }
  return run(*opt);
}
