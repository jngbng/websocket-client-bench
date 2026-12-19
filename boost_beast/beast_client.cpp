#include <boost/asio/detail/chrono.hpp>
#include <boost/asio/ssl.hpp>
#include <boost/asio/steady_timer.hpp>
#include <boost/beast/core.hpp>
#include <boost/beast/ssl.hpp>
#include <boost/beast/websocket.hpp>
#include <boost/beast/websocket/ssl.hpp>
#include <chrono>
#include <cstdlib>
#include <iostream>
#include <locale>
#include <optional>
#include <string>
#include <type_traits>
#include <vector>

#include "common/cmd.h"
#include "common/latency.h"

namespace beast = boost::beast;  // from <boost/beast.hpp>
namespace websocket = beast::websocket;  // from <boost/beast/websocket.hpp>
namespace net = boost::asio;  // from <boost/asio.hpp>
using tcp = boost::asio::ip::tcp;  // from <boost/asio/ip/tcp.hpp>
namespace ssl = boost::asio::ssl;

namespace {

struct BenchData {
  int responses = 0;
  std::size_t response_bytes = 0;
  std::string host;
  uint16_t port;
  std::string request_data;
  bench::LatencyRecorder* latency = nullptr;  // set in push mode
};

// Secure = wss: the WebSocket runs over an ssl::stream.
template <bool Secure>
class ws_client {
  using stream_t = std::conditional_t<Secure, websocket::stream<ssl::stream<beast::tcp_stream>>,
                                      websocket::stream<beast::tcp_stream>>;

  stream_t ws_;
  beast::flat_buffer buffer_;
  BenchData* bench_data_;

  static stream_t make_stream(net::io_context& ioc, ssl::context* ctx) {
    if constexpr (Secure) {
      return stream_t(ioc.get_executor(), *ctx);
    } else {
      return stream_t(ioc.get_executor());
    }
  }

 public:
  // Resolver and socket require an io_context
  ws_client(net::io_context& ioc, ssl::context* ctx, BenchData* bench_data)
      : ws_(make_stream(ioc, ctx)), bench_data_(bench_data) {
    // Exchanges stream TEXT frames; use the same opcode in every client.
    ws_.text(true);
  }

  // Start the asynchronous operation
  void run() {
    // Set a timeout on the operation
    beast::get_lowest_layer(ws_).expires_after(std::chrono::seconds(30));

    auto endpoint = tcp::endpoint(boost::asio::ip::make_address(bench_data_->host), bench_data_->port);

    // Make the connection on the IP address we get from a lookup
    beast::get_lowest_layer(ws_).async_connect(endpoint, beast::bind_front_handler(&ws_client::on_connect, this));
  }

  void on_connect(beast::error_code ec) {
    if (ec) {
      return fail(ec, "connect");
    }

    if constexpr (Secure) {
      // SNI, as a real exchange endpoint would need.
      SSL_set_tlsext_host_name(ws_.next_layer().native_handle(), bench_data_->host.c_str());
      ws_.next_layer().async_handshake(ssl::stream_base::client,
                                       beast::bind_front_handler(&ws_client::on_ssl_handshake, this));
    } else {
      on_ssl_handshake({});
    }
  }

  void on_ssl_handshake(beast::error_code ec) {
    if (ec) {
      return fail(ec, "ssl_handshake");
    }

    beast::get_lowest_layer(ws_).expires_never();

    auto host = bench_data_->host + ':' + std::to_string(bench_data_->port);

    ws_.set_option(websocket::stream_base::timeout::suggested(beast::role_type::client));

    ws_.async_handshake(host, "/", beast::bind_front_handler(&ws_client::on_handshake, this));
  }

  void on_handshake(beast::error_code ec) {
    if (ec) {
      return fail(ec, "handshake");
    }

    if (bench_data_->latency) {
      start_read();
    } else {
      start_send();
    }
  }

  void start_read() {
    ws_.async_read(buffer_, beast::bind_front_handler(&ws_client::on_read, this));
  }

  void start_send() {
    ws_.async_write(net::buffer(bench_data_->request_data), beast::bind_front_handler(&ws_client::on_write, this));
  }

  void on_write(beast::error_code ec, std::size_t bytes_transferred) {
    boost::ignore_unused(bytes_transferred);

    if (ec) {
      return fail(ec, "write");
    }

    start_read();
  }

  void on_read(beast::error_code ec, std::size_t bytes_transferred) {
    if (ec) {
      return fail(ec, "read");
    }

    if (bench_data_->latency) {
      auto data = buffer_.data();
      bench_data_->latency->on_message(std::string_view(static_cast<const char*>(data.data()), data.size()));
      bench_data_->latency->after_message(beast::get_lowest_layer(ws_).socket().native_handle());
    }

    ++bench_data_->responses;
    bench_data_->response_bytes += bytes_transferred;

    // async_read appends to the dynamic buffer; drop the message so the buffer is reused.
    buffer_.consume(buffer_.size());

    if (bench_data_->latency) {
      start_read();
    } else {
      start_send();
    }
  }

  void fail(beast::error_code ec, char const* what) {
    std::cerr << what << ": " << ec.message() << "\n";
  }
};

class interval_timer {
 public:
  explicit interval_timer(net::io_context& context, net::chrono::seconds interval)
      : timer_(context), interval_(interval) {
  }

  template <typename Callback>
  void run(Callback callback) {
    timer_.expires_after(interval_);
    timer_.async_wait([callback, this]([[maybe_unused]] boost::system::error_code ec) {
      callback();
      run(callback);
    });
  }

 private:
  net::steady_timer timer_;
  net::chrono::seconds interval_;
};

void run(const CmdOpt& cmd) {
  net::io_context ioc;

  BenchData bench_data{
      .responses = 0,
      .response_bytes = 0ul,
      .host = cmd.host,
      .port = cmd.port,
      .request_data = std::string(cmd.payload_size_bytes, 'a'),
  };

  std::optional<bench::LatencyRecorder> latency;
  if (cmd.mode == BenchMode::push) {
    bench_data.latency = &latency.emplace("beast", cmd);
  }

  // The benchmark server uses a throwaway self-signed certificate: don't verify it.
  ssl::context ssl_ctx(ssl::context::tls_client);
  ssl_ctx.set_verify_mode(ssl::verify_none);

  std::vector<ws_client<false>> plain_clients;
  std::vector<ws_client<true>> secure_clients;
  auto start = [&](auto& clients) {
    clients.reserve(cmd.connections);
    for (std::size_t i = 0; i < cmd.connections; ++i) {
      clients.emplace_back(ioc, &ssl_ctx, &bench_data).run();
    }
  };
  if (cmd.secure) {
    start(secure_clients);
  } else {
    start(plain_clients);
  }

  std::cout << "Running benchmark now...\n";

  auto interval = net::chrono::seconds(cmd.interval);
  auto timer = interval_timer(ioc, interval);
  // In push mode the latency recorder prints its own report.
  if (cmd.mode == BenchMode::echo) {
    timer.run([&]() {
      std::cout << "Msg/sec: " << static_cast<float>(bench_data.responses) / static_cast<float>(interval.count())
                << " (" << bench_data.response_bytes / (1024ul * interval.count()) << " KiB/sec)" << "\n";
      bench_data.responses = 0;
      bench_data.response_bytes = 0ul;
    });
  }

  if (cmd.busy_poll) {
    // Never sleep in epoll_wait: poll() runs ready handlers and returns at once.
    while (!ioc.stopped()) {
      ioc.poll();
    }
  } else {
    ioc.run();
  }

  // run() only returns once every connection is gone.
  if (bench_data.latency) {
    bench_data.latency->abort_run("event loop ended (connection closed?)");
  }
}

}  // namespace

int main(int argc, const char* const argv[]) {
  auto cmd = parse_opt(argc, argv);
  if (!cmd) {
    return EXIT_FAILURE;
  }

  std::cout.imbue(std::locale("en_US.UTF-8"));

  if (cmd->deflate) {
    std::cerr << "gzip-compression is not supported\n";
    return EXIT_FAILURE;
  }

  run(cmd.value());

  return EXIT_SUCCESS;
}
