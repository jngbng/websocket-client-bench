#include "common/latency.h"

#include <dlfcn.h>
#include <hdr/hdr_histogram.h>
#include <linux/tcp.h>  // tcp_info with the segment counters; glibc's lacks them
#include <netinet/in.h>
#include <sys/resource.h>
#include <sys/socket.h>
#include <time.h>

#include <algorithm>
#include <chrono>
#include <cinttypes>
#include <cstddef>
#include <cstdio>
#include <cstdlib>
#include <utility>

namespace bench {

namespace {

// Track 1 ns .. 10 s with 3 significant digits.
constexpr std::int64_t kLowest = 1;
constexpr std::int64_t kHighest = 10'000'000'000;
constexpr int kSigFigs = 3;

constexpr std::uint64_t kNsPerSec = 1'000'000'000ull;

// Watchdog limits.
constexpr std::uint64_t kFirstMessageTimeoutNs = 30 * kNsPerSec;
constexpr std::uint64_t kStallTimeoutNs = 5 * kNsPerSec;
constexpr auto kWatchdogPeriod = std::chrono::milliseconds(500);

hdr_histogram* make_hist() {
  hdr_histogram* h = nullptr;
  if (hdr_init(kLowest, kHighest, kSigFigs, &h) != 0) {
    std::fprintf(stderr, "hdr_init failed\n");
    std::exit(EXIT_FAILURE);
  }
  return h;
}

double cpu_seconds() {
  rusage ru{};
  ::getrusage(RUSAGE_SELF, &ru);
  return static_cast<double>(ru.ru_utime.tv_sec + ru.ru_stime.tv_sec) +
         static_cast<double>(ru.ru_utime.tv_usec + ru.ru_stime.tv_usec) / 1e6;
}

double us(std::int64_t ns) {
  return static_cast<double>(ns) / 1000.0;
}

void print_percentiles(const char* tag, const std::string& name, const hdr_histogram* h) {
  std::printf("[%s] %s n=%" PRId64 " p50=%.2fus p90=%.2fus p99=%.2fus p99.9=%.2fus p99.99=%.2fus max=%.2fus\n",
              name.c_str(), tag, h->total_count, us(hdr_value_at_percentile(h, 50.0)),
              us(hdr_value_at_percentile(h, 90.0)), us(hdr_value_at_percentile(h, 99.0)),
              us(hdr_value_at_percentile(h, 99.9)), us(hdr_value_at_percentile(h, 99.99)), us(hdr_max(h)));
}

}  // namespace

std::uint64_t now_ns() {
  timespec ts;
  clock_gettime(CLOCK_MONOTONIC, &ts);
  return static_cast<std::uint64_t>(ts.tv_sec) * kNsPerSec + static_cast<std::uint64_t>(ts.tv_nsec);
}

void encode_timestamp(char* out, std::uint64_t ns) {
  for (std::size_t i = kTimestampDigits; i > 0; --i) {
    out[i - 1] = static_cast<char>('0' + ns % 10);
    ns /= 10;
  }
}

std::uint64_t decode_timestamp(std::string_view payload) {
  if (payload.size() < kTimestampDigits) {
    return 0;
  }
  std::uint64_t ns = 0;
  for (std::size_t i = 0; i < kTimestampDigits; ++i) {
    const char c = payload[i];
    if (c < '0' || c > '9') {
      return 0;
    }
    ns = ns * 10 + static_cast<std::uint64_t>(c - '0');
  }
  return ns;
}

LatencyRecorder::LatencyRecorder(std::string name, const CmdOpt& opt)
    : name_(std::move(name)),
      opt_(opt),
      interval_hist_(make_hist()),
      total_hist_(make_hist()),
      created_ns_(now_ns()),
      watchdog_([this] {
        watchdog();
      }) {
  rxstamp_last_ns_ = reinterpret_cast<RxStampFn>(dlsym(RTLD_DEFAULT, "rxstamp_last_ns"));
  rxstamp_reads_ = reinterpret_cast<std::uint64_t (*)()>(dlsym(RTLD_DEFAULT, "rxstamp_reads"));
  rxstamp_bytes_ = reinterpret_cast<std::uint64_t (*)()>(dlsym(RTLD_DEFAULT, "rxstamp_bytes"));
  if (rxstamp_last_ns_ != nullptr) {
    to_kernel_hist_ = make_hist();
    in_client_hist_ = make_hist();
  }
}

LatencyRecorder::~LatencyRecorder() {
  // The process normally ends in finish() via _Exit; this runs only on early teardown.
  watchdog_.detach();
  hdr_close(interval_hist_);
  hdr_close(total_hist_);
  if (to_kernel_hist_ != nullptr) {
    hdr_close(to_kernel_hist_);
    hdr_close(in_client_hist_);
  }
}

void LatencyRecorder::record(std::uint64_t sent_ns, std::size_t payload_bytes, std::uint64_t recv_ns) {
  last_recv_ns_.store(recv_ns, std::memory_order_relaxed);
  if (first_ns_ == 0) [[unlikely]] {
    first_ns_ = recv_ns;
    measure_from_ns_ = recv_ns + opt_.warmup * kNsPerSec;
    next_report_ns_ = measure_from_ns_ + opt_.interval * kNsPerSec;
    end_ns_ = opt_.duration == 0 ? 0 : measure_from_ns_ + opt_.duration * kNsPerSec;
    std::printf("[%s] first message; warming up %us, then measuring %us\n", name_.c_str(), opt_.warmup, opt_.duration);
    std::fflush(stdout);
  }

  if (sent_ns == 0) [[unlikely]] {
    ++malformed_;
    return;
  }

  if (recv_ns < measure_from_ns_) {
    return;
  }

  if (recv_ns < sent_ns) [[unlikely]] {
    ++negative_;
    return;
  }

  if (measured_from_ns_ == 0) [[unlikely]] {
    measured_from_ns_ = recv_ns;
    cpu_at_start_s_ = cpu_seconds();
    if (rxstamp_reads_ != nullptr && rxstamp_bytes_ != nullptr) {
      reads_at_start_ = rxstamp_reads_();
      bytes_at_start_ = rxstamp_bytes_();
    }
  }
  const auto latency = static_cast<std::int64_t>(recv_ns - sent_ns);
  hdr_record_value(interval_hist_, latency);
  hdr_record_value(total_hist_, latency);
  ++interval_count_;
  interval_bytes_ += payload_bytes;
  total_bytes_ += payload_bytes;
  if (rxstamp_last_ns_ != nullptr) {
    split_pending_ = true;
    split_sent_ns_ = sent_ns;
    split_recv_ns_ = recv_ns;
  }

  if (recv_ns >= next_report_ns_) [[unlikely]] {
    report_interval(recv_ns);
  }
  if (end_ns_ != 0 && recv_ns >= end_ns_) [[unlikely]] {
    finish();
  }
}

void LatencyRecorder::set_quickack(int fd, bool on) {
  // Not sticky: the kernel falls back to its own heuristics, so this is repeated per message.
  const int value = on ? 1 : 0;
  ::setsockopt(fd, IPPROTO_TCP, TCP_QUICKACK, &value, sizeof(value));
}

void LatencyRecorder::remember(int fd) {
  last_fd_ = fd;
  if (std::find(fds_.begin(), fds_.end(), fd) == fds_.end()) {
    fds_.push_back(fd);
  }
}

void LatencyRecorder::record_split(int fd) {
  // Same message as the last record(): its two parts add up to its total.
  split_pending_ = false;
  const std::uint64_t kernel_ns = rxstamp_last_ns_(fd);
  if (kernel_ns == 0) {
    ++no_stamp_;
    return;
  }
  if (kernel_ns < split_sent_ns_ || kernel_ns > split_recv_ns_) [[unlikely]] {
    ++bad_stamp_;
    return;
  }
  hdr_record_value(to_kernel_hist_, static_cast<std::int64_t>(kernel_ns - split_sent_ns_));
  hdr_record_value(in_client_hist_, static_cast<std::int64_t>(split_recv_ns_ - kernel_ns));
}

void LatencyRecorder::print_split() const {
  if (rxstamp_last_ns_ == nullptr) {
    return;  // shim not preloaded: nothing to say
  }
  if (to_kernel_hist_->total_count == 0) {
    // Loaded but no stamped read: the library bypasses libc (unsupported), not "zero".
    std::printf("[%s] split unavailable: no kernel receive stamp (stamped reads=%" PRIu64 " no_stamp=%" PRIu64 ")\n",
                name_.c_str(), rxstamp_reads_ != nullptr ? rxstamp_reads_() : 0, no_stamp_);
    return;
  }
  print_percentiles("to_kernel", name_, to_kernel_hist_);
  print_percentiles("in_client", name_, in_client_hist_);
  std::printf("[%s] split no_stamp=%" PRIu64 " bad_stamp=%" PRIu64, name_.c_str(), no_stamp_, bad_stamp_);
  if (rxstamp_reads_ != nullptr && rxstamp_bytes_ != nullptr && total_hist_->total_count != 0) {
    // Socket reads that returned data while measuring; with TLS these are TLS bytes.
    const std::uint64_t reads = rxstamp_reads_() - reads_at_start_;
    const std::uint64_t bytes = rxstamp_bytes_() - bytes_at_start_;
    std::printf(" reads_per_msg=%.2f bytes_per_read=%.0f",
                static_cast<double>(reads) / static_cast<double>(total_hist_->total_count),
                reads != 0 ? static_cast<double>(bytes) / static_cast<double>(reads) : 0.0);
  }
  std::printf("\n");
}

void LatencyRecorder::print_throughput() const {
  // Over the measured window. cpu near 100%: the client was the limit (push_server --flood).
  const std::uint64_t last = last_recv_ns_.load(std::memory_order_relaxed);
  if (measured_from_ns_ == 0 || last <= measured_from_ns_) {
    return;
  }
  const double secs = static_cast<double>(last - measured_from_ns_) / static_cast<double>(kNsPerSec);
  std::printf("[%s] throughput msg/s=%.0f MiB/s=%.1f cpu=%.1f%%\n", name_.c_str(),
              static_cast<double>(total_hist_->total_count) / secs,
              static_cast<double>(total_bytes_) / secs / (1024.0 * 1024.0),
              100.0 * (cpu_seconds() - cpu_at_start_s_) / secs);
}

void LatencyRecorder::print_acks() const {
  // Whole connection, warmup included. Pure ACKs = segments sent without data.
  std::uint64_t acks = 0;
  std::uint64_t data_in = 0;
  for (const int fd : fds_) {
    tcp_info info{};
    socklen_t len = sizeof(info);
    if (::getsockopt(fd, IPPROTO_TCP, TCP_INFO, &info, &len) != 0 ||
        len < offsetof(tcp_info, tcpi_data_segs_out) + sizeof(info.tcpi_data_segs_out)) {
      continue;  // already closed
    }
    acks += info.tcpi_segs_out - info.tcpi_data_segs_out;
    data_in += info.tcpi_data_segs_in;
  }
  if (data_in != 0) {
    std::printf("[%s] tcp acks_sent=%" PRIu64 " data_segs_in=%" PRIu64 " acks_per_seg=%.2f\n", name_.c_str(), acks,
                data_in, static_cast<double>(acks) / static_cast<double>(data_in));
  }
}

void LatencyRecorder::report_interval(std::uint64_t now) {
  const double secs =
      static_cast<double>(now - (next_report_ns_ - opt_.interval * kNsPerSec)) / static_cast<double>(kNsPerSec);
  std::printf("[%s] Msg/sec: %.0f (%.0f KiB/sec)\n", name_.c_str(), static_cast<double>(interval_count_) / secs,
              static_cast<double>(interval_bytes_) / 1024.0 / secs);
  print_percentiles("interval", name_, interval_hist_);
  std::fflush(stdout);
  hdr_reset(interval_hist_);
  interval_count_ = 0;
  interval_bytes_ = 0;
  next_report_ns_ = now + opt_.interval * kNsPerSec;
}

void LatencyRecorder::watchdog() {
  // Sleeps between checks, so it barely touches the measured core.
  while (true) {
    std::this_thread::sleep_for(kWatchdogPeriod);
    const std::uint64_t now = now_ns();
    const std::uint64_t last = last_recv_ns_.load(std::memory_order_relaxed);
    if (last == 0 && now - created_ns_ > kFirstMessageTimeoutNs) {
      std::printf("[%s] ERROR no message within %llus; is push_server running?\n", name_.c_str(),
                  static_cast<unsigned long long>(kFirstMessageTimeoutNs / kNsPerSec));
      std::fflush(stdout);
      std::_Exit(2);
    }
    if (last != 0 && now > last && now - last > kStallTimeoutNs) {
      // Not thread-safe with on_message, but the message thread has been idle for seconds.
      std::printf("[%s] ERROR no message for %llus; connection lost? partial result follows\n", name_.c_str(),
                  static_cast<unsigned long long>(kStallTimeoutNs / kNsPerSec));
      finish(2);
    }
  }
}

void LatencyRecorder::abort_run(const char* why) {
  std::printf("[%s] ERROR %s before the measurement finished\n", name_.c_str(), why);
  finish(2);
}

void LatencyRecorder::finish(int exit_code) {
  print_percentiles("total", name_, total_hist_);
  print_split();
  print_throughput();
  print_acks();
  if (malformed_ != 0 || negative_ != 0) {
    std::printf("[%s] malformed=%" PRIu64 " negative=%" PRIu64 "\n", name_.c_str(), malformed_, negative_);
  }
  if (!opt_.hgrm_path.empty()) {
    if (FILE* f = std::fopen(opt_.hgrm_path.c_str(), "w")) {
      // Output in microseconds so the file plots directly.
      hdr_percentiles_print(total_hist_, f, 5, 1000.0, CLASSIC);
      std::fclose(f);
      std::printf("[%s] wrote %s\n", name_.c_str(), opt_.hgrm_path.c_str());
    } else {
      std::perror(opt_.hgrm_path.c_str());
    }
  }
  std::fflush(stdout);
  // Skip destructors: the libraries' event loops may still be running on other threads.
  std::_Exit(exit_code);
}

}  // namespace bench
