// exchange: the matching venue process.
//
//   gateway (binary TCP) -> risk -> sequencer -> matching engine
//        -> market data (UDP) / journal (append-only, replayed on start)
//
// Run `exchange --help` for options. While running, the console accepts
// admin commands (type `help`).

#include <atomic>
#include <csignal>
#include <cstdio>
#include <cstdlib>
#include <cstring>
#include <string_view>
#include <thread>

#include "core/types.h"
#include "exchange/config.h"
#include "exchange/exchange.h"

namespace {

std::atomic<bool> g_stop_requested{false};

void on_signal(int) { g_stop_requested.store(true, std::memory_order_release); }

void print_usage(const char *program) {
  std::printf(
      "usage: %s [options]\n"
      "\n"
      "gateway\n"
      "  --port <n>              TCP port for traders (default 9000)\n"
      "  --bind <ip>             bind address (default 127.0.0.1)\n"
      "  --gateway-poll-us <n>   max poll wait in microseconds; 0 = busy poll "
      "(default 0)\n"
      "\n"
      "instruments\n"
      "  --symbols A:px,B:px     comma list of SYMBOL:reference_price (e.g. "
      "AAPL:189.50)\n"
      "  --tick <px>             tick size for all symbols (default 0.01)\n"
      "  --lot <n>               lot size for all symbols (default 1)\n"
      "\n"
      "risk\n"
      "  --collar-bps <n>        price collar around reference/last trade "
      "(default 1000 = 10%%; 0 disables)\n"
      "  --max-qty <n>           max quantity per order (default 100000)\n"
      "  --max-notional <usd>    max notional per order (default 1e9)\n"
      "  --max-position <n>      max absolute net position per symbol "
      "(default 1000000)\n"
      "  --max-open <n>          max open orders per participant (default "
      "10000)\n"
      "  --rate <n>              max messages per second per participant "
      "(default 20000)\n"
      "\n"
      "journal\n"
      "  --journal <path>        journal file (default data/journal.bin)\n"
      "  --no-journal            disable journaling\n"
      "  --no-replay             do not replay the journal on start\n"
      "  --sync-ms <n>           fsync interval (default 20)\n"
      "\n"
      "market data\n"
      "  --md-bind <ip>          UDP bind/interface address (default 127.0.0.1)\n"
      "  --md-port <n>           request port (default 31003); incremental "
      "= port-2, snapshot = port-1\n"
      "  --md-multicast <group>  also publish to this multicast group\n"
      "  --snapshot-ms <n>       snapshot interval (default 1000)\n"
      "\n"
      "dashboard monitor\n"
      "  --monitor-port <n>      UDP stats/admin channel for web_dashboard "
      "(default 31010, on --md-bind)\n"
      "  --no-monitor            disable the monitor channel\n"
      "\n"
      "threads\n"
      "  --engine-core <n>       pin the engine thread to a core\n"
      "  --gateway-core <n>      pin the gateway thread to a core\n"
      "  --md-core <n>           pin the market data thread to a core\n"
      "  --no-spin               let idle threads back off instead of "
      "spinning\n"
      "  --low-power             idle threads sleep 1 ms at once (shared/cloud CPUs; "
      "adds up to ~1 ms)\n"
      "\n"
      "authentication\n"
      "  --participants <file>   'username password id' per line\n"
      "  --open-auth             accept any credentials\n",
      program);
}

bool parse_price(std::string_view text, exchange::core::Price &out) {
  // Decimal string -> PRICE_SCALE fixed point, without floating point.
  if (text.empty()) {
    return false;
  }
  exchange::core::Price whole = 0;
  exchange::core::Price fraction = 0;
  exchange::core::Price scale = exchange::core::PRICE_SCALE;
  std::size_t index = 0;
  bool seen_digit = false;
  for (; index < text.size() && text[index] != '.'; ++index) {
    if (text[index] < '0' || text[index] > '9') {
      return false;
    }
    whole = whole * 10 + (text[index] - '0');
    seen_digit = true;
  }
  if (index < text.size() && text[index] == '.') {
    ++index;
    for (; index < text.size(); ++index) {
      if (text[index] < '0' || text[index] > '9') {
        return false;
      }
      if (scale > 1) {
        scale /= 10;
        fraction += (text[index] - '0') * scale;
      }
      seen_digit = true;
    }
  }
  if (!seen_digit) {
    return false;
  }
  out = whole * exchange::core::PRICE_SCALE + fraction;
  return true;
}

bool parse_symbols(std::string_view list, exchange::ExchangeConfig &config,
                   exchange::core::Price tick, exchange::core::Quantity lot) {
  while (!list.empty()) {
    const std::size_t comma = list.find(',');
    const std::string_view item =
        comma == std::string_view::npos ? list : list.substr(0, comma);
    list = comma == std::string_view::npos ? std::string_view{}
                                           : list.substr(comma + 1U);
    if (item.empty()) {
      continue;
    }
    const std::size_t colon = item.find(':');
    const std::string_view symbol =
        colon == std::string_view::npos ? item : item.substr(0, colon);
    exchange::core::Price reference = 100 * exchange::core::PRICE_SCALE;
    if (colon != std::string_view::npos &&
        !parse_price(item.substr(colon + 1U), reference)) {
      std::fprintf(stderr, "invalid reference price in '%.*s'\n",
                   static_cast<int>(item.size()), item.data());
      return false;
    }
    if (!config.add_instrument(symbol, reference, tick, lot)) {
      std::fprintf(stderr, "invalid or duplicate symbol '%.*s'\n",
                   static_cast<int>(symbol.size()), symbol.data());
      return false;
    }
  }
  return true;
}

bool parse_args(int argc, char **argv, exchange::ExchangeConfig &config) {
  const char *symbols = nullptr;
  exchange::core::Price tick = 100;
  exchange::core::Quantity lot = 1;

  auto next_value = [&](int &index) -> const char * {
    if (index + 1 >= argc) {
      std::fprintf(stderr, "missing value for %s\n", argv[index]);
      return nullptr;
    }
    return argv[++index];
  };

  for (int index = 1; index < argc; ++index) {
    const std::string_view arg = argv[index];
    const char *value = nullptr;

    if (arg == "--help" || arg == "-h") {
      print_usage(argv[0]);
      return false;
    } else if (arg == "--port") {
      if ((value = next_value(index)) == nullptr) return false;
      config.gateway_port = static_cast<std::uint16_t>(std::atoi(value));
    } else if (arg == "--bind") {
      if ((value = next_value(index)) == nullptr) return false;
      exchange::copy_string(config.bind_address, sizeof(config.bind_address), value);
    } else if (arg == "--gateway-poll-us") {
      if ((value = next_value(index)) == nullptr) return false;
      config.gateway_poll_timeout_ns =
          static_cast<exchange::core::Timestamp>(std::atoll(value)) * 1'000ULL;
    } else if (arg == "--symbols") {
      if ((symbols = next_value(index)) == nullptr) return false;
    } else if (arg == "--tick") {
      if ((value = next_value(index)) == nullptr) return false;
      if (!parse_price(value, tick) || tick <= 0) {
        std::fprintf(stderr, "invalid tick\n");
        return false;
      }
    } else if (arg == "--lot") {
      if ((value = next_value(index)) == nullptr) return false;
      lot = static_cast<exchange::core::Quantity>(std::atoi(value));
    } else if (arg == "--collar-bps") {
      if ((value = next_value(index)) == nullptr) return false;
      config.limits.collar_bps = static_cast<std::uint32_t>(std::atoi(value));
    } else if (arg == "--max-qty") {
      if ((value = next_value(index)) == nullptr) return false;
      config.limits.max_order_qty = static_cast<std::uint32_t>(std::atoll(value));
    } else if (arg == "--max-notional") {
      if ((value = next_value(index)) == nullptr) return false;
      config.limits.max_order_notional =
          std::atoll(value) * exchange::core::PRICE_SCALE;
    } else if (arg == "--max-position") {
      if ((value = next_value(index)) == nullptr) return false;
      config.limits.max_position = std::atoll(value);
    } else if (arg == "--max-open") {
      if ((value = next_value(index)) == nullptr) return false;
      config.limits.max_open_orders = static_cast<std::uint32_t>(std::atoi(value));
    } else if (arg == "--rate") {
      if ((value = next_value(index)) == nullptr) return false;
      config.limits.max_messages_per_second =
          static_cast<std::uint32_t>(std::atoi(value));
    } else if (arg == "--journal") {
      if ((value = next_value(index)) == nullptr) return false;
      exchange::copy_string(config.journal_path, sizeof(config.journal_path), value);
    } else if (arg == "--no-journal") {
      config.journal_enabled = false;
    } else if (arg == "--no-replay") {
      config.replay_on_start = false;
    } else if (arg == "--sync-ms") {
      if ((value = next_value(index)) == nullptr) return false;
      config.journal_sync_interval_ns =
          static_cast<exchange::core::Timestamp>(std::atoll(value)) * 1'000'000ULL;
    } else if (arg == "--md-bind") {
      if ((value = next_value(index)) == nullptr) return false;
      exchange::copy_string(config.md_bind_address, sizeof(config.md_bind_address),
                            value);
    } else if (arg == "--md-port") {
      if ((value = next_value(index)) == nullptr) return false;
      const int port = std::atoi(value);
      config.md_request_port = static_cast<std::uint16_t>(port);
      config.md_incremental_port = static_cast<std::uint16_t>(port - 2);
      config.md_snapshot_port = static_cast<std::uint16_t>(port - 1);
    } else if (arg == "--md-multicast") {
      if ((value = next_value(index)) == nullptr) return false;
      exchange::copy_string(config.md_multicast_group,
                            sizeof(config.md_multicast_group), value);
    } else if (arg == "--snapshot-ms") {
      if ((value = next_value(index)) == nullptr) return false;
      config.md_snapshot_interval_ns =
          static_cast<exchange::core::Timestamp>(std::atoll(value)) * 1'000'000ULL;
    } else if (arg == "--monitor-port") {
      if ((value = next_value(index)) == nullptr) return false;
      config.monitor_port = static_cast<std::uint16_t>(std::atoi(value));
    } else if (arg == "--no-monitor") {
      config.monitor_enabled = false;
    } else if (arg == "--engine-core") {
      if ((value = next_value(index)) == nullptr) return false;
      config.engine_core = std::atoi(value);
    } else if (arg == "--gateway-core") {
      if ((value = next_value(index)) == nullptr) return false;
      config.gateway_core = std::atoi(value);
    } else if (arg == "--md-core") {
      if ((value = next_value(index)) == nullptr) return false;
      config.market_data_core = std::atoi(value);
    } else if (arg == "--no-spin") {
      config.busy_poll = false;
      if (config.gateway_poll_timeout_ns == 0) {
        config.gateway_poll_timeout_ns = 1'000'000ULL;
      }
    } else if (arg == "--low-power") {
      config.busy_poll = false;
      config.low_power = true;
      if (config.gateway_poll_timeout_ns == 0) {
        config.gateway_poll_timeout_ns = 1'000'000ULL;
      }
    } else if (arg == "--participants") {
      if ((value = next_value(index)) == nullptr) return false;
      exchange::copy_string(config.participants_path,
                            sizeof(config.participants_path), value);
    } else if (arg == "--open-auth") {
      config.open_auth = true;
    } else {
      std::fprintf(stderr, "unknown option '%s' (try --help)\n", argv[index]);
      return false;
    }
  }

  if (symbols != nullptr) {
    if (!parse_symbols(symbols, config, tick, lot)) {
      return false;
    }
  } else {
    config.add_default_instruments();
    for (std::size_t index = 0; index < config.instrument_count; ++index) {
      config.instruments[index].tick_size = tick;
      config.instruments[index].lot_size = lot;
    }
  }
  return config.instrument_count > 0;
}

void print_admin_help() {
  std::printf(
      "admin commands:\n"
      "  status                 counters for every stage\n"
      "  latency                engine latency histogram\n"
      "  book <SYM>             top of the aggregated book\n"
      "  participant <id>       open orders, positions, counters\n"
      "  halt | resume          exchange-wide kill switch (rejects new orders)\n"
      "  kill <id>              block participant and cancel all its orders\n"
      "  revive <id>            lift a participant kill\n"
      "  halt-symbol <SYM>      halt trading in one instrument\n"
      "  resume-symbol <SYM>    resume trading in one instrument\n"
      "  cancel-all [id]        cancel every open order (optionally of one "
      "participant)\n"
      "  collar <bps>           change the price collar\n"
      "  quit                   stop the exchange\n");
}

bool handle_console_line(exchange::Exchange &exchange, char *line) {
  char command[32] = {};
  char argument[32] = {};
  const int fields = std::sscanf(line, "%31s %31s", command, argument);
  if (fields < 1) {
    return true;
  }
  const std::string_view verb = command;
  exchange::AdminCommand admin{};

  if (verb == "quit" || verb == "exit") {
    return false;
  }
  if (verb == "help") {
    print_admin_help();
    return true;
  }
  if (verb == "status") {
    exchange.print_status(stdout);
    return true;
  }
  if (verb == "latency") {
    admin.action = exchange::AdminAction::PRINT_LATENCY;
  } else if (verb == "book" && fields == 2) {
    admin.action = exchange::AdminAction::PRINT_BOOK;
    admin.symbol = exchange::core::make_symbol(argument);
  } else if (verb == "participant" && fields == 2) {
    admin.action = exchange::AdminAction::PRINT_PARTICIPANT;
    admin.participant_id = static_cast<std::uint32_t>(std::atoi(argument));
  } else if (verb == "halt") {
    admin.action = exchange::AdminAction::HALT_EXCHANGE;
  } else if (verb == "resume") {
    admin.action = exchange::AdminAction::RESUME_EXCHANGE;
  } else if (verb == "kill" && fields == 2) {
    admin.action = exchange::AdminAction::KILL_PARTICIPANT;
    admin.participant_id = static_cast<std::uint32_t>(std::atoi(argument));
  } else if (verb == "revive" && fields == 2) {
    admin.action = exchange::AdminAction::REVIVE_PARTICIPANT;
    admin.participant_id = static_cast<std::uint32_t>(std::atoi(argument));
  } else if (verb == "halt-symbol" && fields == 2) {
    admin.action = exchange::AdminAction::HALT_SYMBOL;
    admin.symbol = exchange::core::make_symbol(argument);
  } else if (verb == "resume-symbol" && fields == 2) {
    admin.action = exchange::AdminAction::RESUME_SYMBOL;
    admin.symbol = exchange::core::make_symbol(argument);
  } else if (verb == "cancel-all") {
    if (fields == 2) {
      admin.action = exchange::AdminAction::CANCEL_PARTICIPANT;
      admin.participant_id = static_cast<std::uint32_t>(std::atoi(argument));
    } else {
      admin.action = exchange::AdminAction::CANCEL_ALL;
    }
  } else if (verb == "collar" && fields == 2) {
    admin.action = exchange::AdminAction::SET_COLLAR_BPS;
    admin.value = static_cast<std::uint32_t>(std::atoi(argument));
  } else {
    std::printf("unknown command (type help)\n");
    return true;
  }

  if (!exchange.submit_admin(admin)) {
    std::printf("admin queue full, try again\n");
  }
  return true;
}

} // namespace

int main(int argc, char **argv) {
  exchange::ExchangeConfig *config = new exchange::ExchangeConfig();
  if (!parse_args(argc, argv, *config)) {
    delete config;
    return 1;
  }

  std::signal(SIGINT, on_signal);
  std::signal(SIGTERM, on_signal);
#if !defined(_WIN32)
  std::signal(SIGPIPE, SIG_IGN);
#endif

  std::printf("exchange starting: %zu instruments", config->instrument_count);
  for (std::size_t index = 0; index < config->instrument_count; ++index) {
    const auto name =
        exchange::core::symbol_view(config->instruments[index].symbol);
    std::printf("%s %.*s@%.2f", index == 0 ? ":" : ",",
                static_cast<int>(name.size()), name.data(),
                static_cast<double>(config->instruments[index].reference_price) /
                    static_cast<double>(exchange::core::PRICE_SCALE));
  }
  std::printf("\n");

  // The exchange owns large fixed tables; keep it off the stack.
  exchange::Exchange *exchange = new exchange::Exchange(*config, stderr);
  if (!exchange->start()) {
    std::fprintf(stderr, "exchange failed to start\n");
    delete exchange;
    delete config;
    return 1;
  }

  std::printf("type 'help' for admin commands, 'quit' to stop\n");
  std::fflush(stdout);

  char line[256];
  while (!g_stop_requested.load(std::memory_order_acquire) && exchange->running()) {
    if (std::fgets(line, sizeof(line), stdin) == nullptr) {
      // stdin closed (e.g. running under a supervisor): keep serving until a
      // signal arrives.
      while (!g_stop_requested.load(std::memory_order_acquire) &&
             exchange->running()) {
        std::this_thread::sleep_for(std::chrono::milliseconds(200));
      }
      break;
    }
    if (!handle_console_line(*exchange, line)) {
      break;
    }
    std::fflush(stdout);
  }

  std::printf("exchange stopping...\n");
  exchange->stop();
  exchange->print_status(stdout);
  delete exchange;
  delete config;
  return 0;
}
