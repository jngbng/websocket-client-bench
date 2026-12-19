#pragma once

#include <cstdint>
#include <optional>
#include <string>

enum class BenchMode {
  // Client sends, server echoes, count round trips (throughput).
  echo,
  // push_server sends timestamped messages, client records receive latency.
  push,
};

struct CmdOpt {
  std::string host;
  uint16_t port;
  bool secure;
  std::size_t connections;
  bool deflate;
  std::size_t payload_size_bytes;
  unsigned int interval;
  BenchMode mode;
  unsigned int warmup;  // push mode: seconds ignored after the first message
  unsigned int duration;  // push mode: seconds measured after warmup, 0 = forever
  std::string hgrm_path;  // push mode: write the total histogram here
  bool busy_poll;  // spin on a non-blocking event-loop poll instead of sleeping in epoll
};

std::optional<CmdOpt> parse_opt(int argc, const char* const argv[]);

std::string get_ws_url(const CmdOpt&);
