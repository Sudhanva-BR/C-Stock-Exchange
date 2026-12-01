#pragma once

// Compile-time capacities and the run-time configuration of the exchange
// process. Capacities are deliberately smaller than the matching engine's
// template defaults so that eight symbols fit comfortably in a few hundred
// megabytes; raise them for production-sized books.

#include <array>
#include <cstddef>
#include <cstdint>
#include <cstring>
#include <string_view>

#include "core/types.h"
#include "risk/risk_gateway.h"

namespace exchange {

inline constexpr std::size_t MAX_SYMBOLS = 64;
inline constexpr std::size_t MAX_PARTICIPANTS = 4'096;

// Every table below is allocated and touched at start-up so the order path
// never page-faults. EXCHANGE_COMPACT (CMake option, used by the Docker
// image) shrinks them for small cloud instances.
#if defined(EXCHANGE_COMPACT)
inline constexpr std::size_t BOOK_ORDER_CAPACITY = 16'384;
inline constexpr std::size_t RISK_ORDER_TRACK_CAPACITY = 1U << 17;
inline constexpr std::size_t MD_ORDER_TRACK_CAPACITY = 1U << 17;
inline constexpr std::size_t MD_RETRANSMIT_CAPACITY = 1U << 16;
#else
inline constexpr std::size_t BOOK_ORDER_CAPACITY = 65'536;
inline constexpr std::size_t RISK_ORDER_TRACK_CAPACITY = 1U << 20;
inline constexpr std::size_t MD_ORDER_TRACK_CAPACITY = 1U << 20;
inline constexpr std::size_t MD_RETRANSMIT_CAPACITY = 1U << 18;
#endif
inline constexpr std::size_t BOOK_LEVEL_CAPACITY = 4'096;
// A single sweep can touch every resting order; two events per fill plus the
// aggressor's own events must fit in one book's event buffer.
inline constexpr std::size_t BOOK_EVENT_CAPACITY = 2U * BOOK_ORDER_CAPACITY + 64U;
inline constexpr std::size_t BOOK_STOP_CAPACITY = 4'096;
inline constexpr std::size_t MD_QUEUE_CAPACITY = 65'536;

inline constexpr std::size_t MAX_PATH_LENGTH = 260;
inline constexpr std::size_t MAX_ADDRESS_LENGTH = 64;

struct InstrumentConfig {
  core::Symbol symbol{};
  core::Price reference_price{0};
  core::Price tick_size{100}; // 0.01 with PRICE_SCALE == 10'000
  core::Quantity lot_size{1};
};

struct ExchangeConfig {
  // ---- gateway (binary TCP)
  char bind_address[MAX_ADDRESS_LENGTH] = "127.0.0.1";
  std::uint16_t gateway_port{9000};
  // 0 => busy poll (lowest latency); e.g. 1'000'000 => wake at least every 1ms.
  core::Timestamp gateway_poll_timeout_ns{0};

  // ---- threads
  bool busy_poll{true};
  // Idle threads sleep immediately instead of spinning (cloud / shared CPUs).
  bool low_power{false};
  int engine_core{-1};
  int gateway_core{-1};
  int market_data_core{-1};

  // ---- journal
  bool journal_enabled{true};
  bool replay_on_start{true};
  char journal_path[MAX_PATH_LENGTH] = "data/journal.bin";
  core::Timestamp journal_sync_interval_ns{20'000'000ULL};

  // ---- market data (UDP)
  char md_bind_address[MAX_ADDRESS_LENGTH] = "127.0.0.1";
  char md_multicast_group[MAX_ADDRESS_LENGTH] = "";
  std::uint16_t md_incremental_port{31001};
  std::uint16_t md_snapshot_port{31002};
  std::uint16_t md_request_port{31003};
  core::Timestamp md_snapshot_interval_ns{1'000'000'000ULL};
  std::size_t md_snapshot_depth{10};

  // ---- monitor (dashboard side channel, served on md_bind_address)
  bool monitor_enabled{true};
  std::uint16_t monitor_port{31010};

  // ---- risk
  risk::RiskLimits limits{};

  // ---- authentication
  bool open_auth{false};
  char participants_path[MAX_PATH_LENGTH] = "";

  // ---- instruments
  std::array<InstrumentConfig, MAX_SYMBOLS> instruments{};
  std::size_t instrument_count{0};

  bool add_instrument(std::string_view symbol, core::Price reference_price,
                      core::Price tick_size = 100,
                      core::Quantity lot_size = 1) noexcept {
    if (instrument_count == MAX_SYMBOLS || symbol.empty() ||
        symbol.size() > 8) {
      return false;
    }
    const core::Symbol key = core::make_symbol(symbol);
    for (std::size_t index = 0; index < instrument_count; ++index) {
      if (instruments[index].symbol == key) {
        return false;
      }
    }
    instruments[instrument_count++] = InstrumentConfig{
        .symbol = key,
        .reference_price = reference_price,
        .tick_size = tick_size,
        .lot_size = lot_size,
    };
    return true;
  }

  void add_default_instruments() noexcept {
    add_instrument("AAPL", 189 * core::PRICE_SCALE + 5000);
    add_instrument("MSFT", 415 * core::PRICE_SCALE);
    add_instrument("GOOG", 172 * core::PRICE_SCALE + 2500);
    add_instrument("AMZN", 186 * core::PRICE_SCALE);
    add_instrument("TSLA", 248 * core::PRICE_SCALE + 7500);
    add_instrument("NVDA", 131 * core::PRICE_SCALE + 2000);
    add_instrument("META", 503 * core::PRICE_SCALE);
    add_instrument("NFLX", 681 * core::PRICE_SCALE + 5000);
  }
};

inline void copy_string(char *target, std::size_t capacity,
                        std::string_view source) noexcept {
  const std::size_t length =
      source.size() < capacity - 1U ? source.size() : capacity - 1U;
  std::memcpy(target, source.data(), length);
  target[length] = '\0';
}

} // namespace exchange
