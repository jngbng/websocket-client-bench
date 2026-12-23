#include <libwebsockets.h>
#include <locale.h>
#include <signal.h>

#include <optional>

#include "common/cmd.h"
#include "common/latency.h"

namespace {

static const char* const PROTOCOL_NAME = "echo-ws-protocol";

struct send_buffer {
  unsigned char header[LWS_PRE];
  unsigned char payload[4096];
};

// Struct to store per-connection data
struct per_session_data__echo_ws {
  struct lws* wsi;
  int connection_index;
  send_buffer buffer;
  // push mode: the current message, which lws may deliver in several chunks
  bool in_message;
  std::uint64_t sent_ns;
  std::size_t message_bytes;
};

// Struct to store per-vhost, per-protocol data
struct vhd__echo_ws {
  struct lws_context* context;
  struct lws_vhost* vhost;
  struct lws* client_wsi;  // last wsi being created
  lws_sorted_usec_list_t sul;
  int* interrupted;
  const CmdOpt* cmd_opt;
  int connections_to_open;
  int responses;
  std::size_t response_bytes;
  bench::LatencyRecorder* latency;  // set in push mode
};

static void sul_stats_timer_cb(lws_sorted_usec_list_t* sul) {
  struct vhd__echo_ws* vhd = lws_container_of(sul, struct vhd__echo_ws, sul);

  // Do work here
  lwsl_user("Msg/sec: %f (%'ld Kib/sec)\n", ((float)vhd->responses) / vhd->cmd_opt->interval,
            vhd->response_bytes / (1024 * vhd->cmd_opt->interval));
  vhd->responses = 0;
  vhd->response_bytes = 0ul;

  // Reschedule if needed
  lws_sul_schedule(vhd->context, 0, &vhd->sul, sul_stats_timer_cb, vhd->cmd_opt->interval * LWS_USEC_PER_SEC);
}

static void next_connection(struct vhd__echo_ws* vhd) {
  if (vhd->connections_to_open--) {
    const CmdOpt* cmd_opt = vhd->cmd_opt;
    std::string host = cmd_opt->host + ':' + std::to_string(cmd_opt->port);

    struct lws_client_connect_info ccinfo;
    memset(&ccinfo, 0, sizeof(ccinfo));
    ccinfo.context = vhd->context;
    ccinfo.address = cmd_opt->host.c_str();
    ccinfo.port = (int)cmd_opt->port;
    ccinfo.path = "/";
    ccinfo.host = host.c_str();
    ccinfo.origin = ccinfo.host;
    ccinfo.ssl_connection = 0;
    if (cmd_opt->secure) {
      // Bench only: the push server uses a throwaway self-signed certificate.
      ccinfo.ssl_connection |= LCCSCF_USE_SSL | LCCSCF_ALLOW_SELFSIGNED | LCCSCF_SKIP_SERVER_CERT_HOSTNAME_CHECK |
                               LCCSCF_ALLOW_EXPIRED | LCCSCF_ALLOW_INSECURE;
    }
    ccinfo.vhost = vhd->vhost;
    // ccinfo.iface = *vhd->iface;
    ccinfo.protocol = PROTOCOL_NAME;
    ccinfo.pwsi = &vhd->client_wsi;

    auto* wsi = lws_client_connect_via_info(&ccinfo);
    if (wsi == nullptr) {
      *vhd->interrupted = 5;
    }
  } else if (vhd->latency == nullptr) {
    // In push mode the latency recorder prints its own report.
    lwsl_user("Running benchmark now...");
    lws_sul_schedule(vhd->context, 0, &vhd->sul, sul_stats_timer_cb, vhd->cmd_opt->interval * LWS_US_PER_SEC);
  }
}

static int callback_client(struct lws* wsi, enum lws_callback_reasons reason, void* user, void* in, size_t len) {
  struct per_session_data__echo_ws* pss = (struct per_session_data__echo_ws*)user;
  struct vhd__echo_ws* vhd = (struct vhd__echo_ws*)lws_protocol_vh_priv_get(lws_get_vhost(wsi), lws_get_protocol(wsi));

  switch (reason) {
    case LWS_CALLBACK_PROTOCOL_INIT: {
      vhd = (struct vhd__echo_ws*)lws_protocol_vh_priv_zalloc(lws_get_vhost(wsi), lws_get_protocol(wsi),
                                                              sizeof(struct vhd__echo_ws));
      if (!vhd) {
        return -1;
      }

      vhd->context = lws_get_context(wsi);
      vhd->vhost = lws_get_vhost(wsi);

      /* get the pointer to "interrupted" we were passed in pvo */
      vhd->interrupted = (int*)lws_pvo_search((const struct lws_protocol_vhost_options*)in, "interrupted")->value;

      vhd->cmd_opt = (const CmdOpt*)lws_pvo_search((const struct lws_protocol_vhost_options*)in, "cmd_opt")->value;

      vhd->latency =
          (bench::LatencyRecorder*)lws_pvo_search((const struct lws_protocol_vhost_options*)in, "latency")->value;

      vhd->connections_to_open = vhd->cmd_opt->connections;
      vhd->responses = 0;
      vhd->response_bytes = 0ul;

      next_connection(vhd);
    } break;

    case LWS_CALLBACK_PROTOCOL_DESTROY:
      lws_sul_cancel(&vhd->sul);
      break;

    case LWS_CALLBACK_CLIENT_ESTABLISHED:
      lwsl_user("Client established\n");
      next_connection(vhd);
      if (vhd->latency == nullptr) {
        lws_callback_on_writable(wsi);
      }
      break;

    case LWS_CALLBACK_CLIENT_WRITEABLE: {
      // lwsl_user("LWS_CALLBACK_CLIENT_WRITEABLE\n");
      // lws masks the payload in place, so the buffer must be refilled before every write.
      // This memset is the benchmark's cost, not the library's.
      size_t message_len = vhd->cmd_opt->payload_size_bytes;
      auto& buffer = pss->buffer;
      memset(buffer.payload, 'a', message_len);
      int sent_bytes = lws_write(wsi, buffer.payload, message_len, LWS_WRITE_TEXT);
      if (sent_bytes < (int)message_len) {
        lwsl_err("ERROR %d writing to ws socket\n", sent_bytes);
        return -1;
      }
    } break;

    case LWS_CALLBACK_CLIENT_RECEIVE:
      // lwsl_user("LWS_CALLBACK_CLIENT_RECEIVE: %4d (rpp %5d, first %d, last %d, bin %d)\n",
      //           (int)len, (int)lws_remaining_packet_payload(wsi),
      //           lws_is_first_fragment(wsi),
      //           lws_is_final_fragment(wsi),
      //           lws_frame_is_binary(wsi));

      if (vhd->latency) {
        // The stamp is at the start of the message; record once the last chunk arrives.
        if (!pss->in_message) {
          pss->in_message = true;
          pss->sent_ns = bench::decode_timestamp(std::string_view((const char*)in, len));
          pss->message_bytes = 0;
        }
        pss->message_bytes += len;
        if (lws_is_final_fragment(wsi) && lws_remaining_packet_payload(wsi) == 0) {
          pss->in_message = false;
          vhd->latency->record(pss->sent_ns, pss->message_bytes, bench::now_ns());
          vhd->latency->after_message(lws_get_socket_fd(wsi));
        }
        break;
      }

      vhd->response_bytes += len;

      // RECEIVE fires once per chunk, not per message. Count a response and send
      // the next request only after the last chunk of the final fragment.
      if (lws_is_final_fragment(wsi) && lws_remaining_packet_payload(wsi) == 0) {
        ++vhd->responses;
        lws_callback_on_writable(wsi);
      }
      break;

    case LWS_CALLBACK_CLIENT_CONNECTION_ERROR:
      lwsl_err("CLIENT_CONNECTION_ERROR: %s\n", in ? (char*)in : "(null)");
      vhd->client_wsi = NULL;
      if (*vhd->interrupted == 0) {
        *vhd->interrupted = 3;
      }
      lws_cancel_service(lws_get_context(wsi));
      break;

    case LWS_CALLBACK_CLIENT_CLOSED:
      lwsl_user("LWS_CALLBACK_CLIENT_CLOSED\n");

      vhd->client_wsi = NULL;
      if (*vhd->interrupted == 0) {
        *vhd->interrupted = 1;
      }
      lws_cancel_service(lws_get_context(wsi));
      break;

    default:
      break;
  }
  return 0;
}

// Define protocols
static struct lws_protocols protocols[] = {
    {
        .name = PROTOCOL_NAME,
        .callback = callback_client,
        .per_session_data_size = sizeof(struct per_session_data__echo_ws),
        .rx_buffer_size = 0,  // 0: pt_serv_buf_size (below); 1024 made lws read 1 KB per poll()
        .id = 0,
        .user = NULL,
        .tx_packet_size = 0,
    },
    LWS_PROTOCOL_LIST_TERM,
};

static int interrupted = 0;

void sigint_handler(int sig) {
  interrupted = 1;
}

int run(const CmdOpt& cmd) {
  if (cmd.payload_size_bytes > sizeof(send_buffer::payload)) {
    lwsl_err("payload %zu exceeds send buffer (%zu bytes)\n", cmd.payload_size_bytes, sizeof(send_buffer::payload));
    return EXIT_FAILURE;
  }

  lws_set_log_level(LLL_ERR | LLL_WARN | LLL_NOTICE | LLL_USER, NULL);

  std::optional<bench::LatencyRecorder> latency;
  if (cmd.mode == BenchMode::push) {
    latency.emplace("lws", cmd);
  }

  struct lws_protocol_vhost_options pvo_latency = {
      NULL,
      NULL,
      "latency",
      (const char*)(latency ? &*latency : nullptr),
  };

  struct lws_protocol_vhost_options pvo_cmd = {
      &pvo_latency,
      NULL,
      "cmd_opt",
      (const char*)&cmd,
  };

  struct lws_protocol_vhost_options pvo_interrupted = {
      &pvo_cmd,  // next linked-list
      NULL,  // child linked-list
      "interrupted", /* pvo name */
      (const char*)&interrupted /* pvo value */
  };

  struct lws_protocol_vhost_options pvo = {
      NULL, /* "next" pvo linked-list */
      &pvo_interrupted, /* "child" pvo linked-list */
      PROTOCOL_NAME, /* protocol name we belong to on this vhost */
      "" /* ignored */
  };

  struct lws_extension extensions[] = {
      {"permessage-deflate", lws_extension_callback_pm_deflate,
       "permessage-deflate"
       "; client_no_context_takeover"
       "; client_max_window_bits"},
      {NULL, NULL, NULL /* terminator */},
  };

  struct lws_context_creation_info info;

  memset(&info, 0, sizeof info); /* otherwise uninitialized garbage */
  info.port = CONTEXT_PORT_NO_LISTEN;
  info.protocols = protocols;
  info.pvo = &pvo;
  if (cmd.deflate) {
    info.extensions = extensions;
  }
  info.pt_serv_buf_size = 32 * 1024;
  info.options = LWS_SERVER_OPTION_DO_SSL_GLOBAL_INIT;
  /*
   * since we know this lws context is only ever going to be used with
   * one client wsis / fds / sockets at a time, let lws know it doesn't
   * have to use the default allocations for fd tables up to ulimit -n.
   * It will just allocate for 1 internal and 1 (+ 1 http2 nwsi) that we
   * will use.
   */
  info.fd_limit_per_thread = 1 + 1 + cmd.connections;

  signal(SIGINT, sigint_handler);

  struct lws_context* context = lws_create_context(&info);
  if (!context) {
    lwsl_err("lws init failed\n");
    return EXIT_FAILURE;
  }

  // Main loop to service connections
  // lws ignores a positive timeout and sleeps until an event; a negative one
  // makes the poll() non-blocking, which is what --busy-poll wants.
  const int service_timeout = cmd.busy_poll ? -1 : 0;
  while (lws_service(context, service_timeout) >= 0 && !interrupted) {
    ;
  }

  if (latency) {
    latency->abort_run("service loop ended (connection closed?)");
  }

  lws_context_destroy(context);

  return EXIT_SUCCESS;
}

}  // namespace

int main(int argc, const char* const argv[]) {
  auto cmd = parse_opt(argc, argv);
  if (!cmd) {
    return EXIT_FAILURE;
  }

  setlocale(LC_NUMERIC, "");

  return run(cmd.value());
}
