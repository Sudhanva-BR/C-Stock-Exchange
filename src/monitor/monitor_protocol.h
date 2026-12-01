#pragma once

// Monitor channel: a low-rate UDP side channel for dashboards.
//
//   dashboard ──SUBSCRIBE / ADMIN──▶ exchange monitor port
//   dashboard ◀──STATS + TAPE (every 200 ms)── exchange
//
// It is served by the exchange's market data thread, never by the engine
// thread, so watching the exchange costs the order path nothing beyond a
// counter snapshot every 200 ms. Subscribers repeat SUBSCRIBE as a keep-alive
// and are dropped after 10 s of silence.
//
// ADMIN carries the same commands as the exchange console (halt, kill switch,
// symbol halts, mass cancel, collar). The port binds to the market data
// address, 127.0.0.1 by default; bind it to a private interface only.

#include <cstddef>
#include <cstdint>
#include <cstring>
#include <type_traits>

#include "risk/risk_gateway.h"

namespace exchange::monitor::protocol {

inline constexpr std::uint32_t MONITOR_MAGIC = 0x4E4F4D58U; // "XMON"

inline constexpr std::uint8_t MSG_SUBSCRIBE = 0x01;
inline constexpr std::uint8_t MSG_STATS = 0x02;
inline constexpr std::uint8_t MSG_TAPE = 0x03;
inline constexpr std::uint8_t MSG_ADMIN = 0x04;

inline constexpr std::uint8_t ADMIN_HALT = 1;
inline constexpr std::uint8_t ADMIN_RESUME = 2;
inline constexpr std::uint8_t ADMIN_KILL = 3;
inline constexpr std::uint8_t ADMIN_REVIVE = 4;
inline constexpr std::uint8_t ADMIN_HALT_SYMBOL = 5;
inline constexpr std::uint8_t ADMIN_RESUME_SYMBOL = 6;
inline constexpr std::uint8_t ADMIN_CANCEL_ALL = 7;
inline constexpr std::uint8_t ADMIN_CANCEL_PARTICIPANT = 8;
inline constexpr std::uint8_t ADMIN_SET_COLLAR = 9;

inline constexpr std::size_t MAX_TAPE_ENTRIES = 24;
inline constexpr std::size_t MAX_REPORTED_KILLED = 16;
inline constexpr std::size_t MAX_REPORTED_HALTED = 16;

inline constexpr std::uint8_t TAPE_SIDE_NONE = 0;
inline constexpr std::uint8_t TAPE_SIDE_BUY = 1;
inline constexpr std::uint8_t TAPE_SIDE_SELL = 2;

struct __attribute__((packed)) Header {
  std::uint32_t magic;
  std::uint8_t msg_type;
  std::uint16_t length;
};

struct __attribute__((packed)) SubscribeMsg {
  Header header;
};

struct __attribute__((packed)) StatsMsg {
  Header header;
  std::uint64_t uptime_ns;
  std::uint64_t sessions;
  std::uint64_t inbound_requests;
  std::uint64_t risk_rejects;
  std::uint64_t events;
  std::uint64_t trades;
  std::uint64_t global_sequence;
  std::uint64_t journal_records;
  std::uint64_t journal_bytes;
  std::uint64_t journal_syncs;
  std::uint64_t replayed_records;
  std::uint64_t md_sequence;
  std::uint64_t md_packets;
  std::uint64_t md_messages;
  std::uint64_t md_snapshots;
  std::uint64_t md_subscribers;
  std::uint64_t md_retransmit_requests;
  std::uint64_t md_retransmit_rejects;
  std::uint64_t latency_count;
  std::uint64_t latency_p50_ns;
  std::uint64_t latency_p90_ns;
  std::uint64_t latency_p99_ns;
  std::uint64_t latency_p999_ns;
  std::uint64_t latency_max_ns;
  std::uint64_t latency_mean_ns;
  std::uint32_t collar_bps;
  std::uint32_t reject_by_reason[risk::RISK_REJECT_REASON_COUNT];
  std::uint32_t killed[MAX_REPORTED_KILLED];
  char halted_symbols[MAX_REPORTED_HALTED][8];
  std::uint8_t killed_count;
  std::uint8_t halted_symbol_count;
  std::uint8_t exchange_halted;
  std::uint8_t journal_enabled;
  std::uint8_t instrument_count;
};

// One engine output event, in global sequence order. Fields an event type does
// not carry are zero. For REJECTED, `qty` holds the matching reject code; for
// PARTIALLY_FILLED, `other_id` holds the remaining quantity; for TRADE,
// `order_id` / `other_id` are the buy / sell order ids.
struct __attribute__((packed)) TapeEntry {
  std::uint64_t sequence;
  std::uint64_t order_id;
  std::uint64_t other_id;
  std::int64_t price;
  std::uint32_t qty;
  std::uint8_t event_type; // matching::EventType
  std::uint8_t side;
  char symbol[8];
};

struct __attribute__((packed)) TapeMsg {
  Header header;
  std::uint8_t count;
  TapeEntry entries[MAX_TAPE_ENTRIES];
};

struct __attribute__((packed)) AdminMsg {
  Header header;
  std::uint8_t action;
  std::uint32_t participant_id;
  char symbol[8];
  std::uint32_t value;
};

static_assert(std::is_trivially_copyable_v<StatsMsg>);
static_assert(std::is_trivially_copyable_v<TapeMsg>);
static_assert(std::is_trivially_copyable_v<AdminMsg>);
static_assert(sizeof(Header) == 7);
static_assert(sizeof(TapeEntry) == 46);
static_assert(sizeof(StatsMsg) <= 1'400, "stats must fit one datagram");
static_assert(sizeof(TapeMsg) <= 1'400, "tape must fit one datagram");

inline constexpr std::size_t tape_message_length(std::size_t count) noexcept {
  return sizeof(Header) + 1U + count * sizeof(TapeEntry);
}

template <typename Message>
[[nodiscard]] constexpr Header make_header(std::uint8_t msg_type) noexcept {
  return Header{
      .magic = MONITOR_MAGIC,
      .msg_type = msg_type,
      .length = static_cast<std::uint16_t>(sizeof(Message)),
  };
}

template <typename Message>
[[nodiscard]] inline Message decode(const std::uint8_t *buffer,
                                    std::size_t available) noexcept {
  static_assert(std::is_trivially_copyable_v<Message>);
  Message msg{};
  std::memcpy(&msg, buffer,
              available < sizeof(Message) ? available : sizeof(Message));
  return msg;
}

} // namespace exchange::monitor::protocol
