// Records Upbit's public market-data stream for push_server --replay.
//
// Subscribes to orderbook, trade and ticker of every market on one connection
// and stores each message with the time the socket read that completed it
// returned (common/recording.h). Public data only: no API key is used.
//
// Docs: https://docs.upbit.com/kr/reference/websocket-guide

#include <signal.h>
#include <time.h>

#include <algorithm>
#include <argparse/argparse.hpp>
#include <boost/asio/connect.hpp>
#include <boost/asio/io_context.hpp>
#include <boost/asio/ip/tcp.hpp>
#include <boost/asio/ssl.hpp>
#include <boost/beast/core.hpp>
#include <boost/beast/http.hpp>
#include <boost/beast/ssl.hpp>
#include <boost/beast/websocket.hpp>
#include <boost/beast/websocket/ssl.hpp>
#include <boost/certify/https_verification.hpp>
#include <cstdint>
#include <cstdio>
#include <cstdlib>
#include <sstream>
#include <string>
#include <string_view>
#include <utility>
#include <vector>

#include "common/latency.h"
#include "common/recording.h"

namespace {

namespace beast = boost::beast;
namespace http = beast::http;
namespace websocket = beast::websocket;
namespace net = boost::asio;
namespace ssl = boost::asio::ssl;
using tcp = net::ip::tcp;

constexpr const char* kHost = "api.upbit.com";

volatile sig_atomic_t g_stop = 0;

void on_signal(int) {
  g_stop = 1;
}

// TCP socket that remembers when its last read returned. It sits below TLS, so
// every WebSocket message decoded from one read gets the same time.
class StampedSocket {
 public:
  using executor_type = tcp::socket::executor_type;
  using lowest_layer_type = tcp::socket::lowest_layer_type;

  explicit StampedSocket(tcp::socket socket) : socket_(std::move(socket)) {
  }

  executor_type get_executor() {
    return socket_.get_executor();
  }
  lowest_layer_type& lowest_layer() {
    return socket_.lowest_layer();
  }
  std::uint64_t last_read_ns() const {
    return last_read_ns_;
  }

  template <typename Buffers>
  std::size_t read_some(const Buffers& buffers, beast::error_code& ec) {
    const std::size_t n = socket_.read_some(buffers, ec);
    last_read_ns_ = bench::now_ns();
    return n;
  }
  template <typename Buffers>
  std::size_t read_some(const Buffers& buffers) {
    beast::error_code ec;
    const std::size_t n = read_some(buffers, ec);
    if (ec) {
      throw beast::system_error(ec);
    }
    return n;
  }
  template <typename Buffers>
  std::size_t write_some(const Buffers& buffers, beast::error_code& ec) {
    return socket_.write_some(buffers, ec);
  }
  template <typename Buffers>
  std::size_t write_some(const Buffers& buffers) {
    return socket_.write_some(buffers);
  }

  // Beast closes the connection through this, found by argument-dependent lookup.
  friend void teardown(beast::role_type role, StampedSocket& stream, beast::error_code& ec) {
    websocket::teardown(role, stream.socket_, ec);
  }

 private:
  tcp::socket socket_;
  std::uint64_t last_read_ns_ = 0;
};

template <typename Stream>
void tls_handshake(Stream& stream) {
  if (!SSL_set_tlsext_host_name(stream.native_handle(), kHost)) {
    throw std::runtime_error("SNI");
  }
  boost::certify::set_server_hostname(stream, kHost);
  stream.handshake(ssl::stream_base::client);
}

std::vector<std::string> split(const std::string& list) {
  std::vector<std::string> out;
  std::istringstream in(list);
  for (std::string item; std::getline(in, item, ',');) {
    if (!item.empty()) {
      out.push_back(item);
    }
  }
  return out;
}

// GET /v1/market/all, keeping the markets quoted in `quotes` (KRW, BTC, USDT).
std::vector<std::string> fetch_markets(net::io_context& ioc, ssl::context& ctx,
                                       const tcp::resolver::results_type& endpoints,
                                       const std::vector<std::string>& quotes) {
  tcp::socket socket(ioc);
  net::connect(socket, endpoints);
  ssl::stream<tcp::socket> stream(std::move(socket), ctx);
  tls_handshake(stream);
  http::request<http::empty_body> req(http::verb::get, "/v1/market/all", 11);
  req.set(http::field::host, kHost);
  req.set(http::field::accept, "application/json");
  req.set(http::field::user_agent, "websocket-client-bench");
  http::write(stream, req);
  beast::flat_buffer buffer;
  http::response<http::string_body> res;
  http::read(stream, buffer, res);
  if (res.result() != http::status::ok) {
    throw std::runtime_error("market/all: HTTP " + std::to_string(res.result_int()));
  }

  // [{"market":"KRW-BTC","korean_name":...},...]: the codes never contain escapes.
  std::vector<std::string> markets;
  const std::string& body = res.body();
  constexpr std::string_view kKey = "\"market\":\"";
  for (std::size_t pos = body.find(kKey); pos != std::string::npos; pos = body.find(kKey, pos)) {
    pos += kKey.size();
    std::string market = body.substr(pos, body.find('"', pos) - pos);
    if (std::find(quotes.begin(), quotes.end(), market.substr(0, market.find('-'))) != quotes.end()) {
      markets.push_back(std::move(market));
    }
  }
  if (markets.empty()) {
    throw std::runtime_error("market/all: no markets found");
  }
  return markets;
}

std::string subscription(const std::vector<std::string>& markets, const std::vector<std::string>& types,
                         unsigned int orderbook_unit) {
  std::string req = R"([{"ticket":"websocket-client-bench"})";
  for (const auto& type : types) {
    req += R"(,{"type":")" + type + R"(","codes":[)";
    for (std::size_t i = 0; i < markets.size(); ++i) {
      req += (i == 0 ? "\"" : ",\"") + markets[i];
      if (type == "orderbook") {
        req += '.' + std::to_string(orderbook_unit);
      }
      req += '"';
    }
    req += R"(],"is_only_realtime":true})";  // no initial snapshot of every market
  }
  return req + R"(,{"format":"SIMPLE"}])";
}

int run(int argc, const char* const argv[]) {
  std::string out;
  std::string quotes;
  std::string types;
  std::string only;
  std::string ip;
  unsigned int seconds = 0;
  unsigned int orderbook_unit = 0;
  argparse::ArgumentParser program(argv[0]);
  program.add_argument("--out").help("Recording to write").required().store_into(out);
  program.add_argument("--seconds")
      .help("How long to record")
      .default_value(300u)
      .scan<'u', unsigned int>()
      .store_into(seconds);
  program.add_argument("--quotes")
      .help("Quote currencies, comma separated")
      .default_value<std::string>("KRW,BTC,USDT")
      .store_into(quotes);
  program.add_argument("--markets")
      .help("Only these markets, comma separated (default: all markets of --quotes)")
      .default_value<std::string>("")
      .store_into(only);
  program.add_argument("--ip")
      .help("Connect the stream to this address instead of resolving the host name")
      .default_value<std::string>("")
      .store_into(ip);
  program.add_argument("--types")
      .help("Stream types, comma separated")
      .default_value<std::string>("orderbook,trade,ticker")
      .store_into(types);
  program.add_argument("--orderbook-unit")
      .help("Orderbook depth: 1, 5, 15 or 30")
      .default_value(30u)
      .scan<'u', unsigned int>()
      .store_into(orderbook_unit);
  try {
    program.parse_args(argc, argv);
  } catch (const std::exception& err) {
    std::fprintf(stderr, "%s\n%s", err.what(), program.help().str().c_str());
    return EXIT_FAILURE;
  }

  net::io_context ioc;
  ssl::context ctx(ssl::context::tls_client);
  ctx.set_verify_mode(ssl::verify_peer);
  ctx.set_default_verify_paths();  // system CAs; certify alone has no trust store on Linux
  boost::certify::enable_native_https_server_verification(ctx);
  const auto endpoints = tcp::resolver(ioc).resolve(kHost, "443");

  const auto markets = only.empty() ? fetch_markets(ioc, ctx, endpoints, split(quotes)) : split(only);
  const std::string request = subscription(markets, split(types), orderbook_unit);
  std::printf("%zu markets, subscription %zu bytes\n", markets.size(), request.size());

  tcp::socket socket(ioc);
  if (ip.empty()) {
    net::connect(socket, endpoints);
  } else {
    socket.connect(tcp::endpoint(net::ip::make_address(ip), 443));
  }
  socket.set_option(tcp::no_delay(true));
  const std::string peer = socket.remote_endpoint().address().to_string();
  websocket::stream<ssl::stream<StampedSocket>> ws(StampedSocket(std::move(socket)), ctx);
  tls_handshake(ws.next_layer());
  websocket::response_type response;
  ws.handshake(response, kHost, "/websocket/v1");
  // Upbit is behind CloudFront: this names the edge, not the server behind it.
  std::printf("connected to %s, edge %s\n", peer.c_str(), std::string(response["x-amz-cf-pop"]).c_str());
  std::fflush(stdout);
  ws.text(true);
  ws.write(net::buffer(request));

  timespec wall{};
  ::clock_gettime(CLOCK_REALTIME, &wall);
  bench::RecordingWriter writer(
      out, static_cast<std::uint64_t>(wall.tv_sec) * 1'000'000'000ull + static_cast<std::uint64_t>(wall.tv_nsec));

  struct sigaction sa{};
  sa.sa_handler = on_signal;
  ::sigaction(SIGINT, &sa, nullptr);
  ::sigaction(SIGTERM, &sa, nullptr);

  const std::uint64_t start = bench::now_ns();
  const std::uint64_t end = start + seconds * 1'000'000'000ull;
  std::uint64_t report_at = start + 10'000'000'000ull;
  std::uint64_t messages = 0;
  std::uint64_t bytes = 0;
  std::string problem;
  beast::flat_buffer buffer;
  while (g_stop == 0) {
    beast::error_code ec;
    ws.read(buffer, ec);
    if (ec) {
      problem = ec.message();
      break;
    }
    const auto data = buffer.data();
    const std::string_view payload(static_cast<const char*>(data.data()), data.size());
    if (payload.starts_with(R"({"error")")) {
      problem = std::string(payload);
      break;
    }
    const std::uint64_t recv_ns = ws.next_layer().next_layer().last_read_ns();
    writer.write(recv_ns, ws.got_text() ? 1 : 2, payload);
    buffer.consume(buffer.size());
    ++messages;
    bytes += payload.size();
    if (recv_ns >= report_at) {
      std::printf("%3llu s: %llu messages, %.1f MiB\n",
                  static_cast<unsigned long long>((recv_ns - start) / 1'000'000'000),
                  static_cast<unsigned long long>(messages), static_cast<double>(bytes) / (1 << 20));
      std::fflush(stdout);
      report_at += 10'000'000'000ull;
    }
    if (recv_ns >= end) {
      break;
    }
  }
  if (!writer.close()) {
    problem = "write to " + out + " failed";
  }
  std::printf("%s: %llu messages, %.1f MiB\n", out.c_str(), static_cast<unsigned long long>(messages),
              static_cast<double>(bytes) / (1 << 20));
  if (!problem.empty()) {
    std::fprintf(stderr, "ERROR stopped early: %s\n", problem.c_str());
    return 2;
  }
  return EXIT_SUCCESS;
}

}  // namespace

int main(int argc, const char* const argv[]) {
  try {
    return run(argc, argv);
  } catch (const std::exception& ex) {
    std::fprintf(stderr, "ERROR %s\n", ex.what());
    return EXIT_FAILURE;
  }
}
