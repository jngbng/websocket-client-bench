// Beast client with the receive path tuned for bursty market data (push mode only).
//
// Built twice, to show what each change is worth:
//
//   beast_exec_client   a plain socket whose executor is io_context's own type,
//                       instead of beast::tcp_stream with any_io_executor
//   beast_tuned_client  the same plus read_ahead_stream: messages that have
//                       already arrived are read without going through Asio
//
// beast_client stays as it is, the way Beast's examples do it.

#include <boost/asio/basic_stream_socket.hpp>
#include <boost/asio/io_context.hpp>
#include <boost/asio/ip/tcp.hpp>
#include <boost/asio/ssl.hpp>
#include <boost/beast/core.hpp>
#include <boost/beast/ssl.hpp>
#include <boost/beast/websocket.hpp>
#include <boost/beast/websocket/ssl.hpp>
#include <cstdint>
#include <cstdlib>
#include <deque>
#include <iostream>
#include <string>
#include <string_view>
#include <type_traits>

#include "boost_beast/read_ahead_stream.h"
#include "common/cmd.h"
#include "common/latency.h"

namespace {

namespace beast = boost::beast;
namespace websocket = beast::websocket;
namespace net = boost::asio;
namespace ssl = net::ssl;
using tcp = net::ip::tcp;

// tcp::socket would hold an any_io_executor. It is copied several times per
// asynchronous operation, each time through type-erased calls.
using socket_t = net::basic_stream_socket<tcp, net::io_context::executor_type>;

#ifdef BEAST_READ_AHEAD
constexpr bool kReadAhead = true;
constexpr const char* kName = "beast_tuned";
#else
constexpr bool kReadAhead = false;
constexpr const char* kName = "beast_exec";
#endif

template <bool Secure>
class Client {
  using transport_t = std::conditional_t<Secure, ssl::stream<socket_t>, socket_t>;
  using layer_t = std::conditional_t<kReadAhead, read_ahead_stream<transport_t>, transport_t>;
  using stream_t = websocket::stream<layer_t>;

 public:
  Client(net::io_context& ioc, ssl::context& ssl_ctx, bench::LatencyRecorder& latency)
      : ws_(make_stream(ioc, ssl_ctx)), latency_(latency) {
  }

  void start(const CmdOpt& opt) {
    host_ = opt.host + ':' + std::to_string(opt.port);
    socket().async_connect(tcp::endpoint(net::ip::make_address(opt.host), opt.port),
                           beast::bind_front_handler(&Client::on_connect, this));
  }

 private:
  static stream_t make_stream(net::io_context& ioc, ssl::context& ssl_ctx) {
    if constexpr (Secure) {
      return stream_t(ioc.get_executor(), ssl_ctx);
    } else {
      return stream_t(ioc.get_executor());
    }
  }

  transport_t& transport() {
    if constexpr (kReadAhead) {
      return ws_.next_layer().next_layer();
    } else {
      return ws_.next_layer();
    }
  }
  socket_t& socket() {
    if constexpr (Secure) {
      return transport().next_layer();
    } else {
      return transport();
    }
  }

  void on_connect(beast::error_code ec) {
    if (ec) {
      return fail(ec, "connect");
    }
    socket().set_option(tcp::no_delay(true));
    if constexpr (Secure) {
      transport().async_handshake(ssl::stream_base::client, beast::bind_front_handler(&Client::on_transport, this));
    } else {
      on_transport({});
    }
  }

  void on_transport(beast::error_code ec) {
    if (ec) {
      return fail(ec, "ssl_handshake");
    }
    // Replaces the timeouts of beast::tcp_stream.
    ws_.set_option(websocket::stream_base::timeout::suggested(beast::role_type::client));
    ws_.async_handshake(host_, "/", beast::bind_front_handler(&Client::on_handshake, this));
  }

  void on_handshake(beast::error_code ec) {
    if (ec) {
      return fail(ec, "handshake");
    }
    start_read();
  }

  void start_read() {
    ws_.async_read(buffer_, beast::bind_front_handler(&Client::on_read, this));
  }

  void on_read(beast::error_code ec, std::size_t) {
    if (ec) {
      return fail(ec, "read");
    }
    on_message();
    if constexpr (kReadAhead) {
      while (ws_.next_layer().message_ready()) {
        ws_.read(buffer_, ec);  // from memory, does not block
        if (ec) {
          return fail(ec, "read");
        }
        on_message();
      }
    }
    start_read();
  }

  void on_message() {
    const auto data = buffer_.data();
    latency_.on_message(std::string_view(static_cast<const char*>(data.data()), data.size()));
    latency_.after_message(socket().native_handle());
    buffer_.consume(buffer_.size());
  }

  void fail(beast::error_code ec, const char* what) {
    std::cerr << what << ": " << ec.message() << std::endl;
    const bool closed = ec == net::error::eof || ec == websocket::error::closed || ec == ssl::error::stream_truncated;
    latency_.abort_run(closed ? "connection closed" : what);
  }

  stream_t ws_;
  beast::flat_buffer buffer_;
  std::string host_;
  bench::LatencyRecorder& latency_;
};

template <bool Secure>
int run(const CmdOpt& opt) {
  net::io_context ioc;
  ssl::context ssl_ctx(ssl::context::tls_client);
  ssl_ctx.set_verify_mode(ssl::verify_none);  // the benchmark server's certificate is self-signed
  bench::LatencyRecorder latency(kName, opt);

  std::deque<Client<Secure>> clients;
  for (std::size_t i = 0; i < opt.connections; ++i) {
    clients.emplace_back(ioc, ssl_ctx, latency).start(opt);
  }

  if (opt.busy_poll) {
    while (!ioc.stopped()) {
      ioc.poll();
    }
  } else {
    ioc.run();
  }
  latency.abort_run("event loop ended");
}

}  // namespace

int main(int argc, const char* const argv[]) {
  const auto opt = parse_opt(argc, argv);
  if (!opt) {
    return EXIT_FAILURE;
  }
  if (opt->mode != BenchMode::push || opt->deflate) {
    std::cerr << kName << ": only --mode push without --deflate is supported\n";
    return EXIT_FAILURE;
  }
  return opt->secure ? run<true>(*opt) : run<false>(*opt);
}
