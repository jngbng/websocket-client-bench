#include <boost/asio/awaitable.hpp>
#include <boost/asio/co_spawn.hpp>
#include <boost/asio/detail/chrono.hpp>
#include <boost/asio/io_context.hpp>
#include <boost/asio/ssl.hpp>
#include <boost/asio/steady_timer.hpp>
#include <boost/beast/core.hpp>
#include <boost/beast/ssl.hpp>
#include <boost/beast/websocket.hpp>
#include <boost/beast/websocket/ssl.hpp>
#include <chrono>
#include <cstdio>
#include <cstdlib>
#include <iostream>
#include <locale>
#include <optional>
#include <string>
#include <type_traits>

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
auto make_stream(const net::any_io_executor& executor, ssl::context& ctx) {
  if constexpr (Secure) {
    return websocket::stream<ssl::stream<beast::tcp_stream>>(executor, ctx);
  } else {
    return websocket::stream<beast::tcp_stream>(executor);
  }
}

// Start the asynchronous operation
template <bool Secure>
net::awaitable<void> run_client(BenchData* bench_data, ssl::context& ssl_ctx) {
  auto executor = co_await net::this_coro::executor;

  beast::flat_buffer buffer;

  auto ws = make_stream<Secure>(executor, ssl_ctx);

  // Set a timeout on the operation
  beast::get_lowest_layer(ws).expires_after(std::chrono::seconds(30));

  auto endpoint = tcp::endpoint(boost::asio::ip::make_address(bench_data->host), bench_data->port);

  // Make the connection on the IP address we get from a lookup
  co_await beast::get_lowest_layer(ws).async_connect(endpoint);

  if constexpr (Secure) {
    // SNI, as a real exchange endpoint would need.
    SSL_set_tlsext_host_name(ws.next_layer().native_handle(), bench_data->host.c_str());
    co_await ws.next_layer().async_handshake(ssl::stream_base::client);
  }

  beast::get_lowest_layer(ws).expires_never();

  auto host = bench_data->host + ':' + std::to_string(bench_data->port);

  ws.set_option(websocket::stream_base::timeout::suggested(beast::role_type::client));

  co_await ws.async_handshake(host, "/");

  // Exchanges stream TEXT frames; use the same opcode in every client.
  ws.text(true);

  if (bench_data->latency) {
    while (true) {
      co_await ws.async_read(buffer);
      auto data = buffer.data();
      bench_data->latency->on_message(std::string_view(static_cast<const char*>(data.data()), data.size()));
      bench_data->latency->after_message(beast::get_lowest_layer(ws).socket().native_handle());
      buffer.consume(buffer.size());
    }
  }

  while (true) {
    co_await ws.async_write(net::buffer(bench_data->request_data));
    auto bytes_transferred = co_await ws.async_read(buffer);

    ++bench_data->responses;
    bench_data->response_bytes += bytes_transferred;

    // async_read appends to the dynamic buffer; drop the message so the buffer is reused.
    buffer.consume(buffer.size());
  }
}

template <typename Callback>
net::awaitable<void> run_interval(net::chrono::seconds interval, Callback callback) {
  auto executor = co_await net::this_coro::executor;
  net::steady_timer timer(executor);

  while (true) {
    timer.expires_after(interval);
    co_await timer.async_wait();
    callback();
  }
}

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
    bench_data.latency = &latency.emplace("beast_coro", cmd);
  }

  // Bench only: the push server uses a throwaway self-signed certificate.
  ssl::context ssl_ctx(ssl::context::tls_client);
  ssl_ctx.set_verify_mode(ssl::verify_none);

  for (int i = 0; i < cmd.connections; ++i) {
    auto client = cmd.secure ? run_client<true>(&bench_data, ssl_ctx) : run_client<false>(&bench_data, ssl_ctx);
    net::co_spawn(ioc, std::move(client), [&bench_data](std::exception_ptr e) {
      if (!e) {
        return;
      }
      if (bench_data.latency) {
        // A closed connection surfaces here as an exception (e.g. End of file).
        try {
          std::rethrow_exception(e);
        } catch (const std::exception& ex) {
          std::printf("%s\n", ex.what());
        }
        bench_data.latency->abort_run("connection closed");
      }
      std::rethrow_exception(e);
    });
  }

  std::cout << "Running benchmark now...\n";

  auto interval = net::chrono::seconds(cmd.interval);
  // In push mode the latency recorder prints its own report.
  if (cmd.mode == BenchMode::echo) {
    net::co_spawn(ioc,
                  run_interval(interval,
                               [&]() {
                                 std::cout
                                     << "Msg/sec: "
                                     << static_cast<float>(bench_data.responses) / static_cast<float>(interval.count())
                                     << " (" << bench_data.response_bytes / (1024ul * interval.count()) << " KiB/sec)"
                                     << "\n";
                                 bench_data.responses = 0;
                                 bench_data.response_bytes = 0ul;
                               }),
                  [](std::exception_ptr e) {
                    if (e) {
                      std::rethrow_exception(e);
                    }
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
