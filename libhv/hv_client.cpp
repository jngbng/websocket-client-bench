#include <hv/Event.h>
#include <hv/EventLoop.h>
#include <hv/WebSocketClient.h>
#include <locale.h>

#include <deque>
#include <optional>

#include "common/cmd.h"
#include "common/latency.h"

namespace {

using namespace hv;

struct BenchData {
  int responses = 0;
  std::string_view url;
  std::string request_data;
  bench::LatencyRecorder* latency = nullptr;  // set in push mode
};

int init_client(WebSocketClient& ws, BenchData& config) {
  ws.onopen = [&]() {
    if (!config.latency) {
      ws.send(config.request_data);
    }
  };

  ws.onmessage = [&](const std::string& msg) {
    if (config.latency) {
      config.latency->on_message(msg);
      config.latency->after_message(ws.channel->fd());
      return;
    }
    ++config.responses;
    ws.send(config.request_data);
  };

  ws.onclose = [&]() {
    printf("onclose\n");
    if (config.latency) {
      // Otherwise libhv reconnects forever and the run never ends.
      config.latency->abort_run("connection closed");
    }
  };

  // reconnect: 1,2,4,8,10,10,10...
  reconn_setting_t reconn;
  reconn_setting_init(&reconn);
  reconn.min_delay = 1000;
  reconn.max_delay = 10000;
  reconn.delay_policy = 2;
  ws.setReconnect(&reconn);

  ws.open(config.url.data());

  return EXIT_SUCCESS;
}

int run(const CmdOpt& cmd) {
  auto url = get_ws_url(cmd);
  BenchData bench_data{
      .responses = 0,
      .url = url,
      .request_data = std::string(cmd.payload_size_bytes, 'a'),
  };

  std::optional<bench::LatencyRecorder> latency;
  if (cmd.mode == BenchMode::push) {
    bench_data.latency = &latency.emplace("libhv", cmd);
  }

  auto loop_thread = std::make_shared<EventLoopThread>();
  loop_thread->start();

  // In push mode the latency recorder prints its own report.
  if (!bench_data.latency) {
    loop_thread->loop()->setInterval(cmd.interval * 1000, [&](hv::TimerID timer_id) {
      std::cout << "Msg/sec: " << static_cast<float>(bench_data.responses) / static_cast<float>(cmd.interval) << " ("
                << bench_data.responses * bench_data.request_data.size() / (1024 * cmd.interval) << " KiB/sec)" << "\n";

      bench_data.responses = 0;
    });
  }

  std::deque<WebSocketClient> clients;
  for (int i = 0; i < cmd.connections; ++i) {
    auto& client = clients.emplace_back(loop_thread->loop());
    init_client(client, bench_data);
  }

  std::cout << "Running benchmark now...\n";

  loop_thread->join();

  return EXIT_SUCCESS;
}

}  // namespace

int main(int argc, const char* const argv[]) {
  auto cmd = parse_opt(argc, argv);
  if (!cmd) {
    return EXIT_FAILURE;
  }

  setlocale(LC_NUMERIC, "");

  if (cmd->busy_poll) {
    // EventLoop::run() -> hloop_run() always waits up to HLOOP_MAX_BLOCK_TIME (100 ms,
    // hard-coded in hloop.c), and a timer cannot shorten that below 1 ms. Calling the
    // exported hloop_process_events(loop, 0) ourselves would skip what hloop_run() sets
    // up (loop status, owner thread id, eventfds for runInLoop), which EventLoop and
    // WebSocketClient rely on. So libhv runs only in sleep mode.
    std::cerr << "libhv: --busy-poll is not supported\n";
    return EXIT_FAILURE;
  }

  return run(cmd.value());
}
