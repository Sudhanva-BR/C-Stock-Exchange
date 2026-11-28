#pragma once

#include <cstddef>
#include <cstdint>
#include <cstring>
#include <type_traits>

namespace exchange::gateway::protocol {
inline constexpr std::uint8_t MSG_LOGIN = 0x01;

inline constexpr std::uint8_t MSG_LOGIN_ACK = 0x02;

inline constexpr std::uint8_t MSG_HEARTBEAT = 0x03;

inline constexpr std::uint8_t MSG_NEW_ORDER = 0x10;

inline constexpr std::uint8_t MSG_NEW_STOP_ORDER = 0x13;

inline constexpr std::uint8_t MSG_CANCEL_ORDER = 0x11;

inline constexpr std::uint8_t MSG_MODIFY_ORDER = 0x12;

inline constexpr std::uint8_t MSG_ORDER_ACCEPTED = 0x20;

inline constexpr std::uint8_t MSG_ORDER_REJECTED = 0x21;

inline constexpr std::uint8_t MSG_ORDER_FILLED = 0x22;

inline constexpr std::uint8_t MSG_ORDER_CANCELED = 0x23;

inline constexpr std::uint8_t MSG_ORDER_REDUCED = 0x24;

inline constexpr std::uint8_t MSG_TRADE = 0x25;

inline constexpr std::uint8_t SIDE_BUY = 0x01;

inline constexpr std::uint8_t SIDE_SELL = 0x02;

inline constexpr std::uint8_t ORDER_TYPE_LIMIT = 0x01;

inline constexpr std::uint8_t ORDER_TYPE_MARKET = 0x02;

inline constexpr std::uint8_t ORDER_TYPE_ICEBERG = 0x03;

inline constexpr std::uint8_t ORDER_TYPE_POST_ONLY = 0x04;

inline constexpr std::uint8_t ORDER_TYPE_STOP = 0x05;

inline constexpr std::uint8_t ORDER_TYPE_STOP_LIMIT = 0x06;

inline constexpr std::uint8_t TIME_IN_FORCE_IOC = 0x01;

inline constexpr std::uint8_t TIME_IN_FORCE_FOK = 0x02;

inline constexpr std::uint8_t TIME_IN_FORCE_GTC = 0x03;

inline constexpr std::uint8_t REJECT_DOMAIN_GATEWAY = 0x01;

inline constexpr std::uint8_t REJECT_DOMAIN_MATCHING = 0x02;

inline constexpr std::uint8_t REJECT_DOMAIN_RISK = 0x03;

inline constexpr std::uint8_t SESSION_STATE_CONNECTED = 0x00;

inline constexpr std::uint8_t SESSION_STATE_ACTIVE = 0x02;

enum class GatewayRejectReason : std::uint16_t {
  INVALID_CREDENTIALS = 1,
  NOT_LOGGED_IN = 2,
  SEQUENCE_GAP = 3,
  UNKNOWN_MESSAGE_TYPE = 4,
  INVALID_MESSAGE_LENGTH = 5,
  INBOUND_QUEUE_FULL = 6,
  INVALID_SIDE = 7,
  INVALID_ORDER_TYPE = 8,
  INVALID_TIME_IN_FORCE = 9,
  RECEIVE_BUFFER_OVERFLOW = 10,
  SEND_BUFFER_OVERFLOW = 11,
  ALREADY_LOGGED_IN = 12,
};

static_assert(std::is_trivially_copyable_v<GatewayRejectReason>);

struct __attribute__((packed)) MessageHeader {
  std::uint16_t length;
  std::uint8_t msg_type;
  std::uint32_t sequence;
  std::uint64_t client_request_id;
};

struct __attribute__((packed)) LoginMsg {
  MessageHeader header;
  char username[16];
  char password[16];
};

struct __attribute__((packed)) LoginAckMsg {
  MessageHeader header;
  std::uint32_t participant_id;
  std::uint8_t session_state;
};

struct __attribute__((packed)) HeartbeatMsg {
  MessageHeader header;
};

struct __attribute__((packed)) NewOrderMsg {
  MessageHeader header;
  std::uint64_t order_id;
  char symbol[8];
  std::uint8_t side;
  std::int64_t price;
  std::uint32_t quantity;
  std::uint8_t order_type;
  std::uint8_t time_in_force;
  std::uint32_t display_qty;
};

struct __attribute__((packed)) NewStopOrderMsg {
  MessageHeader header;
  std::uint64_t order_id;
  char symbol[8];
  std::uint8_t side;
  std::int64_t price;
  std::uint32_t quantity;
  std::uint8_t order_type;
  std::uint8_t time_in_force;
  std::int64_t trigger_price;
};

struct __attribute__((packed)) CancelOrderMsg {
  MessageHeader header;
  std::uint64_t order_id;
  char symbol[8];
};

struct __attribute__((packed)) ModifyOrderMsg {
  MessageHeader header;
  std::uint64_t order_id;
  char symbol[8];
  std::int64_t new_price;
  std::uint32_t new_quantity;
};

struct __attribute__((packed)) OrderAcceptedMsg {
  MessageHeader header;
  std::uint64_t order_id;
  std::uint32_t participant_id;
  char symbol[8];
  std::uint8_t side;
  std::int64_t price;
  std::uint32_t quantity;
  std::uint8_t order_type;
};

struct __attribute__((packed)) OrderRejectedMsg {
  MessageHeader header;
  std::uint64_t order_id;
  std::uint8_t rejected_msg_type;
  std::uint8_t reason_domain;
  std::uint16_t reason_code;
};

struct __attribute__((packed)) OrderFilledMsg {
  MessageHeader header;
  std::uint64_t order_id;
  std::int64_t price;
  std::uint32_t fill_qty;
  std::uint32_t remaining_qty;
};

struct __attribute__((packed)) OrderCanceledMsg {
  MessageHeader header;
  std::uint64_t order_id;
  std::uint32_t canceled_qty;
};

struct __attribute__((packed)) OrderReducedMsg {
  MessageHeader header;
  std::uint64_t order_id;
  std::uint32_t new_quantity;
};

struct __attribute__((packed)) TradeMsg {
  MessageHeader header;
  std::uint64_t trade_id;
  char symbol[8];
  std::uint64_t buy_order_id;
  std::uint64_t sell_order_id;
  std::int64_t price;
  std::uint32_t quantity;
};

static_assert(std::is_trivially_copyable_v<MessageHeader>);
static_assert(std::is_trivially_copyable_v<LoginMsg>);
static_assert(std::is_trivially_copyable_v<LoginAckMsg>);
static_assert(std::is_trivially_copyable_v<HeartbeatMsg>);
static_assert(std::is_trivially_copyable_v<NewOrderMsg>);
static_assert(std::is_trivially_copyable_v<NewStopOrderMsg>);
static_assert(std::is_trivially_copyable_v<CancelOrderMsg>);
static_assert(std::is_trivially_copyable_v<ModifyOrderMsg>);
static_assert(std::is_trivially_copyable_v<OrderAcceptedMsg>);
static_assert(std::is_trivially_copyable_v<OrderRejectedMsg>);
static_assert(std::is_trivially_copyable_v<OrderFilledMsg>);
static_assert(std::is_trivially_copyable_v<OrderCanceledMsg>);
static_assert(std::is_trivially_copyable_v<OrderReducedMsg>);
static_assert(std::is_trivially_copyable_v<TradeMsg>);

static_assert(sizeof(MessageHeader) == 15);
static_assert(sizeof(LoginMsg) == 47);
static_assert(sizeof(LoginAckMsg) == 20);
static_assert(sizeof(HeartbeatMsg) == 15);
static_assert(sizeof(NewOrderMsg) == 50);
static_assert(sizeof(NewStopOrderMsg) == 54);
static_assert(sizeof(CancelOrderMsg) == 31);
static_assert(sizeof(ModifyOrderMsg) == 43);
static_assert(sizeof(OrderAcceptedMsg) == 49);
static_assert(sizeof(OrderRejectedMsg) == 27);
static_assert(sizeof(OrderFilledMsg) == 39);
static_assert(sizeof(OrderCanceledMsg) == 27);
static_assert(sizeof(OrderReducedMsg) == 27);
static_assert(sizeof(TradeMsg) == 59);

template <typename Message>
[[nodiscard]] constexpr MessageHeader
make_header(std::uint8_t msg_type, std::uint32_t sequence = 0,
            std::uint64_t client_request_id = 0) noexcept {
  static_assert(std::is_trivially_copyable_v<Message>,
                "Wire messages must stay trivially copyable.");
  return MessageHeader{
      .length = static_cast<std::uint16_t>(sizeof(Message)),
      .msg_type = msg_type,
      .sequence = sequence,
      .client_request_id = client_request_id,
  };
}

[[nodiscard]] constexpr std::uint16_t
expected_message_length(std::uint8_t msg_type) noexcept {
  switch (msg_type) {
  case MSG_LOGIN:
    return sizeof(LoginMsg);
  case MSG_LOGIN_ACK:
    return sizeof(LoginAckMsg);
  case MSG_HEARTBEAT:
    return sizeof(HeartbeatMsg);
  case MSG_NEW_ORDER:
    return sizeof(NewOrderMsg);
  case MSG_NEW_STOP_ORDER:
    return sizeof(NewStopOrderMsg);
  case MSG_CANCEL_ORDER:
    return sizeof(CancelOrderMsg);
  case MSG_MODIFY_ORDER:
    return sizeof(ModifyOrderMsg);
  case MSG_ORDER_ACCEPTED:
    return sizeof(OrderAcceptedMsg);
  case MSG_ORDER_REJECTED:
    return sizeof(OrderRejectedMsg);
  case MSG_ORDER_FILLED:
    return sizeof(OrderFilledMsg);
  case MSG_ORDER_CANCELED:
    return sizeof(OrderCanceledMsg);
  case MSG_ORDER_REDUCED:
    return sizeof(OrderReducedMsg);
  case MSG_TRADE:
    return sizeof(TradeMsg);
  default:
    return 0;
  }
}

[[nodiscard]] constexpr bool
is_known_message_type(std::uint8_t msg_type) noexcept {
  return expected_message_length(msg_type) != 0;
}

[[nodiscard]] constexpr bool
has_valid_length(const MessageHeader &header) noexcept {
  const std::uint16_t expected = expected_message_length(header.msg_type);
  return expected != 0 && header.length == expected;
}

template <typename Message>
inline void encode(const Message &msg, std::uint8_t *buffer) noexcept {
  static_assert(std::is_trivially_copyable_v<Message>,
                "Wire messages must stay trivially copyable.");
  std::memcpy(buffer, &msg, sizeof(Message));
}

template <typename Message>
[[nodiscard]] inline Message decode(const std::uint8_t *buffer) noexcept {
  static_assert(std::is_trivially_copyable_v<Message>,
                "Wire messages must stay trivially copyable.");
  Message msg{};
  std::memcpy(&msg, buffer, sizeof(Message));
  return msg;
}

template <typename Message>
[[nodiscard]] inline const Message *
view_message(const std::uint8_t *buffer) noexcept {
  static_assert(alignof(Message) == 1,
                "Packed wire messages must be byte aligned.");
  return reinterpret_cast<const Message *>(buffer);
}
} // namespace exchange::gateway::protocol