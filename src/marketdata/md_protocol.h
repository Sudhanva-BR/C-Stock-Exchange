#pragma once

// Market data wire protocol (UDP).
//
// Three outbound channels and one request port:
//
//   INCREMENTAL  sequenced level/trade/status messages, batched per packet
//   SNAPSHOT     periodic full top-of-book image + the incremental sequence
//                it corresponds to, so late joiners (or anyone who lost
//                packets) can resynchronise
//   RETRANSMIT   unicast replies to gap-fill requests
//   REQUEST      clients send SUBSCRIBE / RETRANSMIT_REQUEST /
//                SNAPSHOT_REQUEST datagrams here
//
// Packet = PacketHeader followed by `message_count` messages. Each message
// starts with a MessageHeader whose `length` covers the whole message. Every
// incremental message consumes one sequence number; a packet carries the
// sequence of its first message, so the receiver's next expected sequence is
// `first_sequence + message_count`. A packet with zero messages is a
// heartbeat and still announces the next sequence.

#include <cstddef>
#include <cstdint>
#include <cstring>
#include <type_traits>

namespace exchange::marketdata::protocol {

inline constexpr std::uint32_t MD_MAGIC = 0x314D4458U; // "XDM1"

inline constexpr std::size_t MAX_PACKET_BYTES = 1'400;
inline constexpr std::size_t MAX_MESSAGES_PER_PACKET = 255;
inline constexpr std::size_t MAX_SNAPSHOT_LEVELS_PER_SIDE = 20;

inline constexpr std::uint8_t CHANNEL_INCREMENTAL = 0x01;
inline constexpr std::uint8_t CHANNEL_SNAPSHOT = 0x02;
inline constexpr std::uint8_t CHANNEL_RETRANSMIT = 0x03;
inline constexpr std::uint8_t CHANNEL_REQUEST = 0x04;

// Subscription bit mask.
inline constexpr std::uint8_t SUBSCRIBE_INCREMENTAL = 0x01;
inline constexpr std::uint8_t SUBSCRIBE_SNAPSHOT = 0x02;

// Incremental (sequenced) messages.
inline constexpr std::uint8_t MSG_LEVEL_UPDATE = 0x01;
inline constexpr std::uint8_t MSG_TRADE = 0x02;
inline constexpr std::uint8_t MSG_INSTRUMENT_STATUS = 0x03;

// Snapshot messages (not sequenced).
inline constexpr std::uint8_t MSG_SNAPSHOT_BEGIN = 0x10;
inline constexpr std::uint8_t MSG_SNAPSHOT_SYMBOL = 0x11;
inline constexpr std::uint8_t MSG_SNAPSHOT_END = 0x12;

// Requests (client -> exchange request port).
inline constexpr std::uint8_t MSG_SUBSCRIBE = 0x20;
inline constexpr std::uint8_t MSG_UNSUBSCRIBE = 0x21;
inline constexpr std::uint8_t MSG_RETRANSMIT_REQUEST = 0x22;
inline constexpr std::uint8_t MSG_SNAPSHOT_REQUEST = 0x23;

// Replies.
inline constexpr std::uint8_t MSG_RETRANSMIT_REJECT = 0x24;

inline constexpr std::uint8_t MD_SIDE_BUY = 0x01;
inline constexpr std::uint8_t MD_SIDE_SELL = 0x02;

inline constexpr std::uint8_t STATUS_TRADING = 0x01;
inline constexpr std::uint8_t STATUS_HALTED = 0x02;

struct __attribute__((packed)) PacketHeader {
  std::uint32_t magic;
  std::uint8_t channel;
  std::uint8_t message_count;
  std::uint16_t payload_length;
  std::uint64_t first_sequence;
  std::uint64_t send_timestamp_ns;
};

struct __attribute__((packed)) MessageHeader {
  std::uint16_t length;
  std::uint8_t msg_type;
};

struct __attribute__((packed)) LevelUpdateMsg {
  MessageHeader header;
  char symbol[8];
  std::uint8_t side;
  std::int64_t price;
  std::uint32_t qty; // 0 => level removed
};

struct __attribute__((packed)) TradeMsg {
  MessageHeader header;
  char symbol[8];
  std::uint8_t aggressor_side;
  std::int64_t price;
  std::uint32_t qty;
  std::uint64_t match_id;
};

struct __attribute__((packed)) InstrumentStatusMsg {
  MessageHeader header;
  char symbol[8];
  std::uint8_t status;
};

struct __attribute__((packed)) SnapshotBeginMsg {
  MessageHeader header;
  std::uint64_t snapshot_id;
  std::uint64_t last_sequence;
  std::uint16_t symbol_count;
};

struct __attribute__((packed)) SnapshotLevel {
  std::int64_t price;
  std::uint32_t qty;
};

// Followed by `bid_levels` then `ask_levels` SnapshotLevel entries.
struct __attribute__((packed)) SnapshotSymbolMsg {
  MessageHeader header;
  char symbol[8];
  std::uint8_t status;
  std::int64_t reference_price;
  std::int64_t tick_size;
  std::uint32_t lot_size;
  std::int64_t last_trade_price;
  std::uint32_t last_trade_qty;
  std::uint8_t bid_levels;
  std::uint8_t ask_levels;
};

struct __attribute__((packed)) SnapshotEndMsg {
  MessageHeader header;
  std::uint64_t snapshot_id;
  std::uint64_t last_sequence;
};

struct __attribute__((packed)) SubscribeMsg {
  MessageHeader header;
  std::uint8_t channels;
};

struct __attribute__((packed)) UnsubscribeMsg {
  MessageHeader header;
};

struct __attribute__((packed)) RetransmitRequestMsg {
  MessageHeader header;
  std::uint64_t first_sequence;
  std::uint32_t count;
};

struct __attribute__((packed)) SnapshotRequestMsg {
  MessageHeader header;
};

struct __attribute__((packed)) RetransmitRejectMsg {
  MessageHeader header;
  std::uint64_t requested_first;
  std::uint64_t oldest_available;
  std::uint64_t newest_available;
};

static_assert(std::is_trivially_copyable_v<PacketHeader>);
static_assert(std::is_trivially_copyable_v<LevelUpdateMsg>);
static_assert(std::is_trivially_copyable_v<TradeMsg>);
static_assert(std::is_trivially_copyable_v<SnapshotSymbolMsg>);
static_assert(sizeof(PacketHeader) == 24);
static_assert(sizeof(MessageHeader) == 3);
static_assert(sizeof(LevelUpdateMsg) == 24);
static_assert(sizeof(TradeMsg) == 32);
static_assert(sizeof(InstrumentStatusMsg) == 12);
static_assert(sizeof(SnapshotBeginMsg) == 21);
static_assert(sizeof(SnapshotLevel) == 12);
static_assert(sizeof(SnapshotSymbolMsg) == 46);
static_assert(sizeof(SnapshotEndMsg) == 19);
static_assert(sizeof(SubscribeMsg) == 4);
static_assert(sizeof(RetransmitRequestMsg) == 15);
static_assert(sizeof(RetransmitRejectMsg) == 27);

// Largest sequenced message, used to size the retransmission ring slots.
inline constexpr std::size_t MAX_INCREMENTAL_MESSAGE_BYTES = sizeof(TradeMsg);

inline constexpr std::size_t MAX_SNAPSHOT_SYMBOL_BYTES =
    sizeof(SnapshotSymbolMsg) +
    2U * MAX_SNAPSHOT_LEVELS_PER_SIDE * sizeof(SnapshotLevel);

static_assert(MAX_SNAPSHOT_SYMBOL_BYTES + sizeof(PacketHeader) <=
              MAX_PACKET_BYTES);

template <typename Message>
[[nodiscard]] constexpr MessageHeader make_header(std::uint8_t msg_type) noexcept {
  static_assert(std::is_trivially_copyable_v<Message>);
  return MessageHeader{
      .length = static_cast<std::uint16_t>(sizeof(Message)),
      .msg_type = msg_type,
  };
}

template <typename Message>
[[nodiscard]] inline Message decode(const std::uint8_t *buffer) noexcept {
  static_assert(std::is_trivially_copyable_v<Message>);
  Message msg{};
  std::memcpy(&msg, buffer, sizeof(Message));
  return msg;
}

template <typename Message>
inline void encode(const Message &msg, std::uint8_t *buffer) noexcept {
  static_assert(std::is_trivially_copyable_v<Message>);
  std::memcpy(buffer, &msg, sizeof(Message));
}

[[nodiscard]] constexpr bool is_sequenced(std::uint8_t msg_type) noexcept {
  return msg_type == MSG_LEVEL_UPDATE || msg_type == MSG_TRADE ||
         msg_type == MSG_INSTRUMENT_STATUS;
}

} // namespace exchange::marketdata::protocol
