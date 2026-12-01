#pragma once

// Non-blocking client for the gateway's binary TCP protocol, shared by the
// trader terminal and the liquidity bot.
//
// Responsibilities: framing, outbound sequence numbers (the gateway expects
// them to start at 1 and increase by one per message), heartbeats, and
// decoding execution reports into typed callbacks. Fixed buffers only.

#include <array>
#include <cstddef>
#include <cstdint>
#include <cstring>
#include <string_view>

#include "core/clock.h"
#include "core/types.h"
#include "gateway/protocol.h"
#include "net/socket.h"

namespace exchange::client {

namespace protocol = exchange::gateway::protocol;

class ExchangeClientHandler {
public:
  virtual ~ExchangeClientHandler() = default;

  virtual void on_login_ack(const protocol::LoginAckMsg &msg) noexcept {
    (void)msg;
  }
  virtual void on_order_accepted(const protocol::OrderAcceptedMsg &msg) noexcept {
    (void)msg;
  }
  virtual void on_order_rejected(const protocol::OrderRejectedMsg &msg) noexcept {
    (void)msg;
  }
  virtual void on_order_filled(const protocol::OrderFilledMsg &msg) noexcept {
    (void)msg;
  }
  virtual void on_order_canceled(const protocol::OrderCanceledMsg &msg) noexcept {
    (void)msg;
  }
  virtual void on_order_reduced(const protocol::OrderReducedMsg &msg) noexcept {
    (void)msg;
  }
  virtual void on_trade(const protocol::TradeMsg &msg) noexcept { (void)msg; }
  virtual void on_disconnected() noexcept {}
};

class ExchangeClient {
public:
  static constexpr core::Timestamp HEARTBEAT_INTERVAL_NS = 2'500'000'000ULL;

  explicit ExchangeClient(ExchangeClientHandler *handler = nullptr) noexcept
      : handler_(handler) {}

  ExchangeClient(const ExchangeClient &) = delete;
  ExchangeClient &operator=(const ExchangeClient &) = delete;

  ~ExchangeClient() { disconnect(); }

  void set_handler(ExchangeClientHandler *handler) noexcept {
    handler_ = handler;
  }

  // Blocking connect (a client start-up step), non-blocking afterwards.
  [[nodiscard]] bool connect(std::string_view address, std::uint16_t port) noexcept {
    disconnect();
    if (!net::initialize()) {
      return false;
    }
    sockaddr_in remote{};
    if (!net::make_address(address, port, remote)) {
      return false;
    }
    fd_ = net::open_tcp_socket();
    if (fd_ < 0) {
      return false;
    }
    if (net::connect_socket(fd_, remote) == net::ConnectResult::FAILED) {
      disconnect();
      return false;
    }
    if (!net::set_non_blocking(fd_) || !net::set_tcp_no_delay(fd_)) {
      disconnect();
      return false;
    }
    (void)net::set_no_sigpipe(fd_);
    recv_size_ = 0;
    send_size_ = 0;
    send_offset_ = 0;
    send_seq_ = 1;
    recv_seq_ = 1;
    logged_in_ = false;
    participant_id_ = 0;
    last_send_ns_ = core::steady_timestamp_now();
    return true;
  }

  // Non-blocking connect for long-running clients that must not stall while
  // the exchange is down. Messages sent before the connection completes
  // (typically the login) are queued and flushed once it does. Returns false
  // only on immediate failure; a refused connection surfaces later through
  // on_disconnected().
  [[nodiscard]] bool start_connect(std::string_view address,
                                   std::uint16_t port) noexcept {
    disconnect();
    if (!net::initialize()) {
      return false;
    }
    sockaddr_in remote{};
    if (!net::make_address(address, port, remote)) {
      return false;
    }
    fd_ = net::open_tcp_socket();
    if (fd_ < 0) {
      return false;
    }
    if (!net::set_non_blocking(fd_)) {
      disconnect();
      return false;
    }
    (void)net::set_tcp_no_delay(fd_);
    (void)net::set_no_sigpipe(fd_);
    const net::ConnectResult result = net::connect_socket(fd_, remote);
    if (result == net::ConnectResult::FAILED) {
      disconnect();
      return false;
    }
    connecting_ = result == net::ConnectResult::IN_PROGRESS;
    recv_size_ = 0;
    send_size_ = 0;
    send_offset_ = 0;
    send_seq_ = 1;
    recv_seq_ = 1;
    logged_in_ = false;
    participant_id_ = 0;
    connect_started_ns_ = core::steady_timestamp_now();
    last_send_ns_ = connect_started_ns_;
    return true;
  }

  void disconnect() noexcept {
    if (fd_ >= 0) {
      net::close_socket(fd_);
      fd_ = -1;
    }
    logged_in_ = false;
    connecting_ = false;
  }

  [[nodiscard]] bool connected() const noexcept { return fd_ >= 0; }

  [[nodiscard]] bool connecting() const noexcept { return connecting_; }

  [[nodiscard]] bool logged_in() const noexcept { return logged_in_; }

  [[nodiscard]] core::ParticipantId participant_id() const noexcept {
    return participant_id_;
  }

  // ------------------------------------------------------------ requests

  std::uint64_t login(std::string_view username, std::string_view password) noexcept {
    protocol::LoginMsg msg{};
    msg.header = protocol::make_header<protocol::LoginMsg>(protocol::MSG_LOGIN, 0,
                                                           next_request_id());
    copy_field(msg.username, sizeof(msg.username), username);
    copy_field(msg.password, sizeof(msg.password), password);
    return send(&msg, sizeof(msg)) ? msg.header.client_request_id : 0;
  }

  std::uint64_t send_new_order(core::OrderId order_id, const core::Symbol &symbol,
                               core::Side side, core::Price price,
                               core::Quantity qty, std::uint8_t order_type,
                               std::uint8_t time_in_force,
                               core::Quantity display_qty = 0) noexcept {
    protocol::NewOrderMsg msg{};
    msg.header = protocol::make_header<protocol::NewOrderMsg>(
        protocol::MSG_NEW_ORDER, 0, next_request_id());
    msg.order_id = order_id;
    std::memcpy(msg.symbol, symbol.data(), symbol.size());
    msg.side = side == core::Side::BUY ? protocol::SIDE_BUY : protocol::SIDE_SELL;
    msg.price = price;
    msg.quantity = qty;
    msg.order_type = order_type;
    msg.time_in_force = time_in_force;
    msg.display_qty = display_qty;
    return send(&msg, sizeof(msg)) ? msg.header.client_request_id : 0;
  }

  std::uint64_t send_stop_order(core::OrderId order_id, const core::Symbol &symbol,
                                core::Side side, core::Price limit_price,
                                core::Quantity qty, core::Price trigger_price,
                                bool stop_limit) noexcept {
    protocol::NewStopOrderMsg msg{};
    msg.header = protocol::make_header<protocol::NewStopOrderMsg>(
        protocol::MSG_NEW_STOP_ORDER, 0, next_request_id());
    msg.order_id = order_id;
    std::memcpy(msg.symbol, symbol.data(), symbol.size());
    msg.side = side == core::Side::BUY ? protocol::SIDE_BUY : protocol::SIDE_SELL;
    msg.price = limit_price;
    msg.quantity = qty;
    msg.order_type = stop_limit ? protocol::ORDER_TYPE_STOP_LIMIT
                                : protocol::ORDER_TYPE_STOP;
    msg.time_in_force = protocol::TIME_IN_FORCE_GTC;
    msg.trigger_price = trigger_price;
    return send(&msg, sizeof(msg)) ? msg.header.client_request_id : 0;
  }

  std::uint64_t send_cancel(core::OrderId order_id,
                            const core::Symbol &symbol) noexcept {
    protocol::CancelOrderMsg msg{};
    msg.header = protocol::make_header<protocol::CancelOrderMsg>(
        protocol::MSG_CANCEL_ORDER, 0, next_request_id());
    msg.order_id = order_id;
    std::memcpy(msg.symbol, symbol.data(), symbol.size());
    return send(&msg, sizeof(msg)) ? msg.header.client_request_id : 0;
  }

  std::uint64_t send_modify(core::OrderId order_id, const core::Symbol &symbol,
                            core::Price new_price,
                            core::Quantity new_qty) noexcept {
    protocol::ModifyOrderMsg msg{};
    msg.header = protocol::make_header<protocol::ModifyOrderMsg>(
        protocol::MSG_MODIFY_ORDER, 0, next_request_id());
    msg.order_id = order_id;
    std::memcpy(msg.symbol, symbol.data(), symbol.size());
    msg.new_price = new_price;
    msg.new_quantity = new_qty;
    return send(&msg, sizeof(msg)) ? msg.header.client_request_id : 0;
  }

  void send_heartbeat() noexcept {
    protocol::HeartbeatMsg msg{
        .header = protocol::make_header<protocol::HeartbeatMsg>(
            protocol::MSG_HEARTBEAT, 0, next_request_id()),
    };
    (void)send(&msg, sizeof(msg));
  }

  // ---------------------------------------------------------------- poll

  // Flushes pending output, reads and dispatches input, keeps the heartbeat
  // alive. Call frequently.
  void poll(core::Timestamp now) noexcept {
    if (fd_ < 0) {
      return;
    }
    if (connecting_ && !finish_connect(now)) {
      return;
    }
    flush();
    receive();
    if (fd_ >= 0 && now - last_send_ns_ >= HEARTBEAT_INTERVAL_NS) {
      send_heartbeat();
      flush();
    }
  }

  [[nodiscard]] bool has_pending_output() const noexcept {
    return send_size_ > send_offset_;
  }

private:
  static constexpr std::size_t RECV_CAPACITY = 1U << 16;
  static constexpr std::size_t SEND_CAPACITY = 1U << 18;

  static void copy_field(char *target, std::size_t capacity,
                         std::string_view value) noexcept {
    std::memset(target, 0, capacity);
    const std::size_t length = value.size() < capacity ? value.size() : capacity;
    std::memcpy(target, value.data(), length);
  }

  [[nodiscard]] std::uint64_t next_request_id() noexcept { return ++request_id_; }

  static constexpr core::Timestamp CONNECT_TIMEOUT_NS = 3'000'000'000ULL;

  [[nodiscard]] bool finish_connect(core::Timestamp now) noexcept {
    const int ready = net::poll_writable(fd_);
    if (ready == 0) {
      if (now - connect_started_ns_ > CONNECT_TIMEOUT_NS) {
        handle_disconnect();
      }
      return false;
    }
    if (ready < 0 || !net::connect_completed(fd_)) {
      handle_disconnect();
      return false;
    }
    connecting_ = false;
    last_send_ns_ = now;
    return true;
  }

  bool send(const void *message, std::size_t length) noexcept {
    if (fd_ < 0) {
      return false;
    }
    if (send_offset_ > 0 && send_offset_ == send_size_) {
      send_offset_ = 0;
      send_size_ = 0;
    }
    if (send_size_ + length > send_buffer_.size()) {
      if (send_offset_ > 0) {
        std::memmove(send_buffer_.data(), send_buffer_.data() + send_offset_,
                     send_size_ - send_offset_);
        send_size_ -= send_offset_;
        send_offset_ = 0;
      }
      if (send_size_ + length > send_buffer_.size()) {
        return false;
      }
    }
    std::uint8_t *target = send_buffer_.data() + send_size_;
    std::memcpy(target, message, length);
    auto header = protocol::decode<protocol::MessageHeader>(target);
    header.sequence = send_seq_++;
    protocol::encode(header, target);
    send_size_ += length;
    flush();
    return true;
  }

  void flush() noexcept {
    if (connecting_) {
      return; // queued until the connection completes
    }
    while (fd_ >= 0 && send_offset_ < send_size_) {
      const net::ByteCount written = net::send_bytes(
          fd_, send_buffer_.data() + send_offset_, send_size_ - send_offset_);
      if (written > 0) {
        send_offset_ += static_cast<std::size_t>(written);
        last_send_ns_ = core::steady_timestamp_now();
        continue;
      }
      if (written < 0 && net::last_error_would_block()) {
        return;
      }
      handle_disconnect();
      return;
    }
    if (send_offset_ == send_size_) {
      send_offset_ = 0;
      send_size_ = 0;
    }
  }

  void receive() noexcept {
    for (int iteration = 0; iteration < 64 && fd_ >= 0; ++iteration) {
      const std::size_t available = recv_buffer_.size() - recv_size_;
      if (available == 0) {
        handle_disconnect(); // peer sent a frame larger than our buffer
        return;
      }
      const net::ByteCount received =
          net::recv_bytes(fd_, recv_buffer_.data() + recv_size_, available);
      if (received > 0) {
        recv_size_ += static_cast<std::size_t>(received);
        parse();
        continue;
      }
      if (received == 0) {
        handle_disconnect();
        return;
      }
      if (net::last_error_would_block()) {
        return;
      }
      handle_disconnect();
      return;
    }
  }

  void parse() noexcept {
    std::size_t offset = 0;
    while (recv_size_ - offset >= sizeof(protocol::MessageHeader)) {
      const auto header =
          protocol::decode<protocol::MessageHeader>(recv_buffer_.data() + offset);
      if (header.length < sizeof(protocol::MessageHeader)) {
        handle_disconnect();
        return;
      }
      if (recv_size_ - offset < header.length) {
        break;
      }
      dispatch(header, recv_buffer_.data() + offset);
      offset += header.length;
    }
    if (offset > 0) {
      if (offset < recv_size_) {
        std::memmove(recv_buffer_.data(), recv_buffer_.data() + offset,
                     recv_size_ - offset);
      }
      recv_size_ -= offset;
    }
  }

  void dispatch(const protocol::MessageHeader &header,
                const std::uint8_t *data) noexcept {
    recv_seq_ = header.sequence + 1U;
    if (handler_ == nullptr) {
      return;
    }
    switch (header.msg_type) {
    case protocol::MSG_LOGIN_ACK:
      if (header.length == sizeof(protocol::LoginAckMsg)) {
        const auto msg = protocol::decode<protocol::LoginAckMsg>(data);
        logged_in_ = msg.session_state == protocol::SESSION_STATE_ACTIVE;
        participant_id_ = msg.participant_id;
        handler_->on_login_ack(msg);
      }
      break;
    case protocol::MSG_HEARTBEAT:
      break;
    case protocol::MSG_ORDER_ACCEPTED:
      if (header.length == sizeof(protocol::OrderAcceptedMsg)) {
        handler_->on_order_accepted(
            protocol::decode<protocol::OrderAcceptedMsg>(data));
      }
      break;
    case protocol::MSG_ORDER_REJECTED:
      if (header.length == sizeof(protocol::OrderRejectedMsg)) {
        handler_->on_order_rejected(
            protocol::decode<protocol::OrderRejectedMsg>(data));
      }
      break;
    case protocol::MSG_ORDER_FILLED:
      if (header.length == sizeof(protocol::OrderFilledMsg)) {
        handler_->on_order_filled(protocol::decode<protocol::OrderFilledMsg>(data));
      }
      break;
    case protocol::MSG_ORDER_CANCELED:
      if (header.length == sizeof(protocol::OrderCanceledMsg)) {
        handler_->on_order_canceled(
            protocol::decode<protocol::OrderCanceledMsg>(data));
      }
      break;
    case protocol::MSG_ORDER_REDUCED:
      if (header.length == sizeof(protocol::OrderReducedMsg)) {
        handler_->on_order_reduced(
            protocol::decode<protocol::OrderReducedMsg>(data));
      }
      break;
    case protocol::MSG_TRADE:
      if (header.length == sizeof(protocol::TradeMsg)) {
        handler_->on_trade(protocol::decode<protocol::TradeMsg>(data));
      }
      break;
    default:
      break;
    }
  }

  void handle_disconnect() noexcept {
    if (fd_ < 0) {
      return;
    }
    net::close_socket(fd_);
    fd_ = -1;
    logged_in_ = false;
    connecting_ = false;
    if (handler_ != nullptr) {
      handler_->on_disconnected();
    }
  }

  ExchangeClientHandler *handler_{nullptr};
  int fd_{-1};
  bool logged_in_{false};
  bool connecting_{false};
  core::Timestamp connect_started_ns_{0};
  core::ParticipantId participant_id_{0};
  std::uint32_t send_seq_{1};
  std::uint32_t recv_seq_{1};
  std::uint64_t request_id_{0};
  core::Timestamp last_send_ns_{0};

  std::array<std::uint8_t, RECV_CAPACITY> recv_buffer_{};
  std::size_t recv_size_{0};
  std::array<std::uint8_t, SEND_CAPACITY> send_buffer_{};
  std::size_t send_size_{0};
  std::size_t send_offset_{0};
};

// Reject reason names for display.
[[nodiscard]] inline const char *
gateway_reject_name(std::uint16_t code) noexcept {
  switch (static_cast<protocol::GatewayRejectReason>(code)) {
  case protocol::GatewayRejectReason::INVALID_CREDENTIALS:
    return "INVALID_CREDENTIALS";
  case protocol::GatewayRejectReason::NOT_LOGGED_IN:
    return "NOT_LOGGED_IN";
  case protocol::GatewayRejectReason::SEQUENCE_GAP:
    return "SEQUENCE_GAP";
  case protocol::GatewayRejectReason::UNKNOWN_MESSAGE_TYPE:
    return "UNKNOWN_MESSAGE_TYPE";
  case protocol::GatewayRejectReason::INVALID_MESSAGE_LENGTH:
    return "INVALID_MESSAGE_LENGTH";
  case protocol::GatewayRejectReason::INBOUND_QUEUE_FULL:
    return "INBOUND_QUEUE_FULL";
  case protocol::GatewayRejectReason::INVALID_SIDE:
    return "INVALID_SIDE";
  case protocol::GatewayRejectReason::INVALID_ORDER_TYPE:
    return "INVALID_ORDER_TYPE";
  case protocol::GatewayRejectReason::INVALID_TIME_IN_FORCE:
    return "INVALID_TIME_IN_FORCE";
  case protocol::GatewayRejectReason::RECEIVE_BUFFER_OVERFLOW:
    return "RECEIVE_BUFFER_OVERFLOW";
  case protocol::GatewayRejectReason::SEND_BUFFER_OVERFLOW:
    return "SEND_BUFFER_OVERFLOW";
  case protocol::GatewayRejectReason::ALREADY_LOGGED_IN:
    return "ALREADY_LOGGED_IN";
  }
  return "UNKNOWN";
}

[[nodiscard]] inline const char *matching_reject_name(std::uint16_t code) noexcept {
  switch (code) {
  case 1:
    return "ZERO_QUANTITY";
  case 2:
    return "NEGATIVE_PRICE";
  case 3:
    return "BOOK_EMPTY";
  case 4:
    return "DUPLICATE_ORDER_ID";
  case 5:
    return "ORDER_NOT_FOUND";
  case 6:
    return "ORDER_NOT_ACTIVE";
  case 7:
    return "FOK_INSUFFICIENT_LIQUIDITY";
  case 8:
    return "POST_ONLY_WOULD_CROSS";
  case 9:
    return "INVALID_MODIFICATION";
  case 10:
    return "INVALID_ICEBERG_DISPLAY";
  case 11:
    return "ORDER_POOL_EXHAUSTED";
  default:
    return "UNKNOWN";
  }
}

} // namespace exchange::client
