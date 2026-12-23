#pragma once

// Receive-latency measurement shared by every client in push mode.
//
// The push server (push_server/) writes the time it *intended* to send each
// message into the first kTimestampDigits bytes of the payload, as zero-padded
// decimal nanoseconds of CLOCK_MONOTONIC. Server and client run on the same
// host, so they share that clock. Because the stamp is the scheduled send time
// rather than the actual one, a stalled sender or receiver shows up as latency
// instead of disappearing (no coordinated omission).

#include <atomic>
#include <cstddef>
#include <cstdint>
#include <string>
#include <string_view>
#include <thread>
#include <vector>

#include "common/cmd.h"

struct hdr_histogram;

namespace bench {

inline constexpr std::size_t kTimestampDigits = 20;

// CLOCK_MONOTONIC in nanoseconds.
std::uint64_t now_ns();

// Writes `ns` as kTimestampDigits ASCII digits into `out`.
void encode_timestamp(char* out, std::uint64_t ns);

// Parses the stamp at the start of `payload`. Returns 0 if it is malformed.
std::uint64_t decode_timestamp(std::string_view payload);

class LatencyRecorder {
 public:
  // `name` labels the output lines, e.g. "beast".
  LatencyRecorder(std::string name, const CmdOpt& opt);
  ~LatencyRecorder();

  LatencyRecorder(const LatencyRecorder&) = delete;
  LatencyRecorder& operator=(const LatencyRecorder&) = delete;

  // Call first thing in the library's "message complete" callback.
  // Prints a line every --interval seconds and, once --duration has passed,
  // prints the summary, writes --hgrm if given and ends the process (_Exit).
  void on_message(std::string_view payload) {
    const std::uint64_t recv_ns = now_ns();
    record(decode_timestamp(payload), payload.size(), recv_ns);
  }

  // For libraries that hand the message over in chunks: decode the stamp from
  // the first chunk, then call this when the message is complete.
  // `sent_ns` == 0 counts as malformed.
  void record(std::uint64_t sent_ns, std::size_t payload_bytes, std::uint64_t recv_ns);

  // Call after on_message() / record() with the connection's socket: applies
  // --tcp-ack, so that every library is measured under the same ACK policy. Runs
  // after the latency is taken, so its own cost is not in the result.
  void after_message(int fd) {
    if (fd != last_fd_) [[unlikely]] {
      remember(fd);
    }
    if (split_pending_) {
      record_split(fd);
    }
    if (opt_.ack != AckMode::kernel) {
      set_quickack(fd, opt_.ack == AckMode::quick);
    }
  }

  // Call when the connection or event loop ends before --duration is reached:
  // prints `why`, the partial result if any, and exits with code 2.
  [[noreturn]] void abort_run(const char* why);

 private:
  static void set_quickack(int fd, bool on);
  void remember(int fd);
  void record_split(int fd);
  void print_split() const;
  void print_throughput() const;
  void print_acks() const;
  void report_interval(std::uint64_t now);
  [[noreturn]] void finish(int exit_code = 0);
  void watchdog();

  std::string name_;
  const CmdOpt& opt_;
  hdr_histogram* interval_hist_ = nullptr;
  hdr_histogram* total_hist_ = nullptr;
  std::uint64_t first_ns_ = 0;  // first message seen
  std::uint64_t measure_from_ns_ = 0;  // first_ns_ + warmup
  std::uint64_t next_report_ns_ = 0;
  std::uint64_t end_ns_ = 0;  // 0: run forever
  std::uint64_t interval_count_ = 0;
  std::uint64_t interval_bytes_ = 0;
  std::uint64_t malformed_ = 0;
  std::uint64_t total_bytes_ = 0;
  std::uint64_t measured_from_ns_ = 0;  // first measured message
  double cpu_at_start_s_ = 0;  // process CPU time then
  std::uint64_t negative_ = 0;
  int last_fd_ = -1;

  // With LD_PRELOAD=librxstamp.so: the latency split at the kernel receive time.
  using RxStampFn = std::uint64_t (*)(int);
  RxStampFn rxstamp_last_ns_ = nullptr;
  std::uint64_t (*rxstamp_reads_)() = nullptr;
  std::uint64_t (*rxstamp_bytes_)() = nullptr;
  std::uint64_t reads_at_start_ = 0;  // rxstamp counters at the first measured message
  std::uint64_t bytes_at_start_ = 0;
  hdr_histogram* to_kernel_hist_ = nullptr;  // scheduled send -> kernel received the data
  hdr_histogram* in_client_hist_ = nullptr;  // kernel received -> callback
  bool split_pending_ = false;  // record() measured a message; after_message() splits it
  std::uint64_t split_sent_ns_ = 0;
  std::uint64_t split_recv_ns_ = 0;
  std::uint64_t no_stamp_ = 0;  // socket had no kernel stamp yet
  std::uint64_t bad_stamp_ = 0;  // stamp before the send time or after the callback
  std::vector<int> fds_;  // sockets seen by after_message(), for the ACK count

  // A lost connection must not hang the run: the watchdog thread ends the
  // process if no message arrives for a while (libraries may reconnect forever).
  std::atomic<std::uint64_t> last_recv_ns_{0};
  std::uint64_t created_ns_ = 0;
  std::thread watchdog_;
};

}  // namespace bench
