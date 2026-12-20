#pragma once

// Stream layer for websocket::stream that reads everything available at once
// and knows where WebSocket frames end.
//
//   websocket::stream<read_ahead_stream<ssl::stream<tcp::socket>>>
//
// Exchanges send several messages together. websocket::stream then runs one or
// more asynchronous operations per message, although all of them have arrived
// already. With this layer the first message still comes through async_read(),
// but message_ready() tells whether the next one is complete in memory. If so,
// a synchronous ws.read() returns it at once, without Asio and without
// touching the socket:
//
//   void on_read(error_code ec, std::size_t) {
//     handle(buffer);
//     while (ws.next_layer().message_ready()) {
//       ws.read(buffer, ec);  // does not block
//       handle(buffer);
//     }
//     ws.async_read(buffer, ...);
//   }
//
// This works because the layer never hands out bytes of two frames in one read,
// so websocket::stream keeps no unread bytes of its own between messages.
// Client side only, no extensions (permessage-deflate) assumed.

#include <algorithm>
#include <boost/asio/append.hpp>
#include <boost/asio/associator.hpp>
#include <boost/asio/async_result.hpp>
#include <boost/asio/buffer.hpp>
#include <boost/asio/error.hpp>
#include <boost/asio/post.hpp>
#include <boost/beast/core/error.hpp>
#include <boost/beast/core/role.hpp>
#include <boost/beast/websocket/teardown.hpp>
#include <cstddef>
#include <cstdint>
#include <cstring>
#include <string_view>
#include <utility>
#include <vector>

// Runs when the next layer has read into the buffer.
template <typename Stream, typename Handler, typename Buffers>
struct read_ahead_op {
  Stream* stream;
  Buffers out;
  Handler handler;

  void operator()(boost::beast::error_code ec, std::size_t n) {
    stream->end_ += n;
    if (!ec && !stream->can_take()) {
      stream->start_read(std::move(*this));  // only part of a frame header so far
      return;
    }
    n = ec ? 0 : stream->take(out);
    std::move(handler)(ec, n);
  }
};

// It runs with the executor and allocator of the handler it wraps.
template <template <typename, typename> class Associator, typename Stream, typename Handler, typename Buffers,
          typename Default>
struct boost::asio::associator<Associator, read_ahead_op<Stream, Handler, Buffers>, Default>
    : Associator<Handler, Default> {
  static auto get(const read_ahead_op<Stream, Handler, Buffers>& op) noexcept {
    return Associator<Handler, Default>::get(op.handler);
  }
  static auto get(const read_ahead_op<Stream, Handler, Buffers>& op, const Default& d) noexcept {
    return Associator<Handler, Default>::get(op.handler, d);
  }
};

template <typename NextLayer>
class read_ahead_stream {
 public:
  using next_layer_type = NextLayer;
  using executor_type = typename NextLayer::executor_type;

  static constexpr std::size_t kBufferSize = 64 * 1024;

  template <typename... Args>
  explicit read_ahead_stream(Args&&... args) : next_(std::forward<Args>(args)...), buffer_(kBufferSize) {
  }

  executor_type get_executor() {
    return next_.get_executor();
  }
  next_layer_type& next_layer() {
    return next_;
  }
  const next_layer_type& next_layer() const {
    return next_;
  }

  // True if a whole, unfragmented data message is in memory: the next
  // synchronous read() of the websocket::stream returns it without blocking.
  // Control frames and fragments return false; leave them to async_read().
  bool message_ready() const {
    if (in_http_ || frame_left_ != 0) {
      return false;
    }
    const std::size_t size = frame_size();
    const auto first = static_cast<unsigned char>(buffer_[begin_]);
    return size != 0 && size <= end_ - begin_ && (first == 0x81 || first == 0x82);
  }

  template <typename Buffers>
  std::size_t read_some(const Buffers& out, boost::beast::error_code& ec) {
    ec = {};
    while (!can_take()) {
      make_room();
      const std::size_t n = next_.read_some(free_space(), ec);
      if (ec) {
        return 0;
      }
      end_ += n;
    }
    return take(out);
  }
  template <typename Buffers>
  std::size_t read_some(const Buffers& out) {
    boost::beast::error_code ec;
    const std::size_t n = read_some(out, ec);
    if (ec) {
      throw boost::beast::system_error(ec);
    }
    return n;
  }

  template <typename Buffers, typename Token>
  auto async_read_some(const Buffers& buffers, Token&& token) {
    return boost::asio::async_initiate<Token, void(boost::beast::error_code, std::size_t)>(
        [this](auto handler, const Buffers& out) {
          if (can_take()) {
            const std::size_t n = take(out);
            boost::asio::post(get_executor(), boost::asio::append(std::move(handler), boost::beast::error_code{}, n));
          } else {
            start_read(read_ahead_op<read_ahead_stream, decltype(handler), Buffers>{this, out, std::move(handler)});
          }
        },
        token, buffers);
  }

  template <typename Buffers>
  std::size_t write_some(const Buffers& buffers, boost::beast::error_code& ec) {
    return next_.write_some(buffers, ec);
  }
  template <typename Buffers>
  std::size_t write_some(const Buffers& buffers) {
    return next_.write_some(buffers);
  }
  template <typename Buffers, typename Token>
  auto async_write_some(const Buffers& buffers, Token&& token) {
    return next_.async_write_some(buffers, std::forward<Token>(token));
  }

  friend void teardown(boost::beast::role_type role, read_ahead_stream& stream, boost::beast::error_code& ec) {
    using boost::beast::websocket::teardown;
    teardown(role, stream.next_, ec);
  }
  template <typename Handler>
  friend void async_teardown(boost::beast::role_type role, read_ahead_stream& stream, Handler&& handler) {
    using boost::beast::websocket::async_teardown;
    async_teardown(role, stream.next_, std::forward<Handler>(handler));
  }

 private:
  template <typename, typename, typename>
  friend struct read_ahead_op;

  // Total size of the frame at begin_, 0 while its header is incomplete.
  std::size_t frame_size() const {
    const std::size_t avail = end_ - begin_;
    if (avail < 2) {
      return 0;
    }
    const auto* p = reinterpret_cast<const unsigned char*>(buffer_.data()) + begin_;
    const std::size_t mask = (p[1] & 0x80) != 0 ? 4 : 0;  // a protocol error, reported by websocket::stream
    const unsigned len7 = p[1] & 0x7f;
    if (len7 < 126) {
      return 2 + mask + len7;
    }
    const std::size_t header = len7 == 126 ? 4 : 10;
    if (avail < header) {
      return 0;
    }
    std::uint64_t len = 0;
    for (std::size_t i = 2; i < header; ++i) {
      len = len << 8 | p[i];
    }
    return header + mask + static_cast<std::size_t>(len);
  }

  // Can take() hand out at least one byte?
  bool can_take() const {
    return begin_ != end_ && (in_http_ || frame_left_ != 0 || frame_size() != 0);
  }

  // Copies buffered bytes into `out`, never past the end of the HTTP response
  // head or of the current frame. Requires can_take().
  template <typename Buffers>
  std::size_t take(const Buffers& out) {
    std::size_t limit = end_ - begin_;
    if (in_http_) {
      limit = http_bytes(limit);
    } else {
      if (frame_left_ == 0) {
        frame_left_ = frame_size();
      }
      limit = std::min(limit, frame_left_);
    }
    const std::size_t n = boost::asio::buffer_copy(out, boost::asio::const_buffer(buffer_.data() + begin_, limit));
    if (in_http_) {
      for (std::size_t i = 0; i < n; ++i) {
        match_http_end(buffer_[begin_ + i]);
      }
    } else {
      frame_left_ -= n;
    }
    begin_ += n;
    if (begin_ == end_) {
      begin_ = end_ = 0;
    }
    return n;
  }

  // Bytes up to and including the blank line that ends the upgrade response.
  std::size_t http_bytes(std::size_t avail) const {
    std::size_t matched = http_matched_;
    for (std::size_t i = 0; i < avail; ++i) {
      matched = next_match(matched, buffer_[begin_ + i]);
      if (matched == kHttpEnd.size()) {
        return i + 1;
      }
    }
    return avail;
  }
  void match_http_end(char c) {
    http_matched_ = next_match(http_matched_, c);
    if (http_matched_ == kHttpEnd.size()) {
      in_http_ = false;
    }
  }
  static std::size_t next_match(std::size_t matched, char c) {
    return c == kHttpEnd[matched] ? matched + 1 : (c == '\r' ? 1 : 0);
  }

  // Called with less than a frame header left, so this moves a few bytes at most.
  void make_room() {
    std::memmove(buffer_.data(), buffer_.data() + begin_, end_ - begin_);
    end_ -= begin_;
    begin_ = 0;
  }
  boost::asio::mutable_buffer free_space() {
    return boost::asio::buffer(buffer_.data() + end_, buffer_.size() - end_);
  }

  template <typename Op>
  void start_read(Op&& op) {
    make_room();
    next_.async_read_some(free_space(), std::forward<Op>(op));
  }

  static constexpr std::string_view kHttpEnd = "\r\n\r\n";

  NextLayer next_;
  std::vector<char> buffer_;
  std::size_t begin_ = 0;  // [begin_, end_) is read but not handed out yet
  std::size_t end_ = 0;
  std::size_t frame_left_ = 0;  // bytes of the current frame not handed out yet
  bool in_http_ = true;  // until the end of the upgrade response
  std::size_t http_matched_ = 0;
};
