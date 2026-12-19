// Push server for receive-latency benchmarks.
//
// Waits for --connections WebSocket clients, then sends each of them TEXT
// frames on a fixed schedule, like an exchange market-data stream. The first
// 20 bytes of every payload carry the scheduled send time (CLOCK_MONOTONIC ns,
// see common/latency.h); the rest is filler. Frames are built in place and
// written with blocking send(), so the server does almost no work per message
// and should not be the bottleneck. Client frames (pings, close) are ignored.
//
// Run it pinned to its own physical core: the sender busy-waits between ticks.

#include <arpa/inet.h>
#include <netinet/in.h>
#include <netinet/tcp.h>
#include <openssl/evp.h>
#include <openssl/sha.h>
#include <signal.h>
#include <sys/socket.h>
#include <unistd.h>

#include <argparse/argparse.hpp>
#include <cctype>
#include <cerrno>
#include <cstdint>
#include <cstdio>
#include <cstdlib>
#include <cstring>
#include <iostream>
#include <string>
#include <string_view>
#include <vector>

#include "common/latency.h"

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
  return true;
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
bool handshake(int fd) {
  std::string req;
  char buf[4096];
  while (req.find("\r\n\r\n") == std::string::npos) {
    ssize_t n = ::recv(fd, buf, sizeof(buf), 0);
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
  return send_all(fd, resp.data(), resp.size());
}

// Unmasked server-to-client TEXT frame: header + payload.
std::vector<char> make_frame(std::size_t payload, std::size_t& payload_offset) {
  std::vector<char> frame;
  frame.push_back(static_cast<char>(0x81));  // FIN + TEXT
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
  payload_offset = frame.size();
  frame.resize(frame.size() + payload, 'a');
  return frame;
}

}  // namespace

int main(int argc, const char* const argv[]) {
  Options opt;
  if (!parse(argc, argv, opt)) {
    return EXIT_FAILURE;
  }

  // Stop the send loop on SIGINT/SIGTERM so the summary (late ticks) is still printed.
  struct sigaction sa {};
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
  std::printf(
      "push_server: port %u, waiting for %zu connection(s); rate %u msg/s per connection, payload %zu, burst %u\n",
      opt.port, opt.connections, opt.rate, opt.payload, opt.burst);
  std::fflush(stdout);

  std::vector<int> clients;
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
    if (!handshake(fd)) {
      std::fprintf(stderr, "handshake failed\n");
      ::close(fd);
      continue;
    }
    clients.push_back(fd);
    std::printf("push_server: client %zu/%zu connected\n", clients.size(), opt.connections);
    std::fflush(stdout);
  }

  std::size_t payload_offset = 0;
  std::vector<char> frame = make_frame(opt.payload, payload_offset);
  char* stamp = frame.data() + payload_offset;

  const std::uint64_t period_ns = 1'000'000'000ull * opt.burst / opt.rate;
  const std::uint64_t start_ns = bench::now_ns() + 100'000'000ull;  // let clients settle
  const std::uint64_t end_ns = opt.duration == 0 ? 0 : start_ns + opt.duration * 1'000'000'000ull;
  std::uint64_t late_ticks = 0;  // ticks that started more than one period late
  std::uint64_t ticks_sent = 0;
  std::printf("push_server: sending, tick every %lu ns\n", static_cast<unsigned long>(period_ns));
  std::fflush(stdout);

  for (std::uint64_t tick = 0; !clients.empty() && !g_stop; ++tick) {
    const std::uint64_t scheduled = start_ns + tick * period_ns;
    if (end_ns != 0 && scheduled >= end_ns) {
      break;
    }
    std::uint64_t now = bench::now_ns();
    if (now > scheduled + period_ns) {
      ++late_ticks;
    }
    while (now < scheduled && !g_stop) {
      now = bench::now_ns();
    }

    // The stamp is the schedule, not `now`: if we fall behind, clients see it.
    bench::encode_timestamp(stamp, scheduled);
    ++ticks_sent;
    for (std::size_t i = 0; i < clients.size();) {
      bool ok = true;
      for (unsigned int b = 0; b < opt.burst && ok; ++b) {
        ok = send_all(clients[i], frame.data(), frame.size());
      }
      if (!ok) {
        std::printf("push_server: client disconnected\n");
        ::close(clients[i]);
        clients.erase(clients.begin() + static_cast<std::ptrdiff_t>(i));
        continue;
      }
      ++i;
    }
  }

  std::printf("push_server: done, ticks %lu, late ticks %lu\n", static_cast<unsigned long>(ticks_sent),
              static_cast<unsigned long>(late_ticks));
  for (int fd : clients) {
    ::close(fd);
  }
  ::close(listener);
  return EXIT_SUCCESS;
}
