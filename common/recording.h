#pragma once

// Recorded WebSocket stream: written by recorder/, replayed by push_server.
//
// Layout, little endian:
//   char     magic[8]   "WSREC01\n"
//   uint64   wall_ns    CLOCK_REALTIME when the recording started
//   then per message:
//   uint64   recv_ns    CLOCK_MONOTONIC when the socket read that completed it returned
//   uint32   size       payload bytes
//   uint8    opcode     1 = TEXT, 2 = BINARY
//   char     payload[size]
//
// Messages completed by the same socket read share one recv_ns. That keeps
// bursts intact: the replay sends them together again.

#include <bit>
#include <cstdint>
#include <cstring>
#include <fstream>
#include <stdexcept>
#include <string>
#include <string_view>

namespace bench {

static_assert(std::endian::native == std::endian::little);

inline constexpr std::string_view kRecordingMagic = "WSREC01\n";

class RecordingWriter {
 public:
  RecordingWriter(const std::string& path, std::uint64_t wall_ns) : out_(path, std::ios::binary | std::ios::trunc) {
    out_.write(kRecordingMagic.data(), kRecordingMagic.size());
    put(wall_ns);
    if (!out_) {
      throw std::runtime_error("cannot write " + path);
    }
  }

  void write(std::uint64_t recv_ns, std::uint8_t opcode, std::string_view payload) {
    put(recv_ns);
    put(static_cast<std::uint32_t>(payload.size()));
    put(opcode);
    out_.write(payload.data(), static_cast<std::streamsize>(payload.size()));
  }

  // False if anything could not be written, e.g. the disk is full.
  bool close() {
    out_.close();
    return !out_.fail();
  }

 private:
  template <typename T>
  void put(T value) {
    out_.write(reinterpret_cast<const char*>(&value), sizeof(value));
  }

  std::ofstream out_;
};

// Calls on_message(recv_ns, opcode, payload) for every message in the file.
// A message cut off at the end (recorder killed) is ignored.
template <typename OnMessage>
void read_recording(const std::string& path, OnMessage&& on_message) {
  std::ifstream in(path, std::ios::binary);
  std::string magic(kRecordingMagic.size(), '\0');
  std::uint64_t wall_ns = 0;
  in.read(magic.data(), static_cast<std::streamsize>(magic.size()));
  in.read(reinterpret_cast<char*>(&wall_ns), sizeof(wall_ns));
  if (!in || magic != kRecordingMagic) {
    throw std::runtime_error(path + " is not a recording");
  }
  std::string payload;
  while (true) {
    std::uint64_t recv_ns = 0;
    std::uint32_t size = 0;
    std::uint8_t opcode = 0;
    in.read(reinterpret_cast<char*>(&recv_ns), sizeof(recv_ns));
    in.read(reinterpret_cast<char*>(&size), sizeof(size));
    in.read(reinterpret_cast<char*>(&opcode), sizeof(opcode));
    if (!in) {
      return;
    }
    payload.resize(size);
    in.read(payload.data(), size);
    if (!in) {
      return;
    }
    on_message(recv_ns, opcode, std::string_view(payload));
  }
}

}  // namespace bench
