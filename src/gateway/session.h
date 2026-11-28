#pragma once

#include <algorithm>
#include <array>
#include <cerrno>
#include <cstddef>
#include <cstdint>
#include <cstring>
#include <string_view>

#include "core/clock.h"
#include "core/spsc_queue.h"
#include "core/types.h"
#include "gateway/protocol.h"
#include "gateway/send_buffer_pool.h"
#include "matching/matching_engine.h"
#include "net/socket.h"

namespace exchange::gateway {
inline constexpr std::size_t DEFAULT_INBOUND_QUEUE_CAPACITY = 16'384;

using InboundOrderQueue =
    core::SPSCQueue<matching::InboundOrder, DEFAULT_INBOUND_QUEUE_CAPACITY>;

inline constexpr core::Timestamp HEARTBEAT_SEND_INTERVAL_NS = 5'000'000'000ULL;

inline constexpr core::Timestamp HEARTBEAT_DISCONNECT_INTERVAL_NS =
    15'000'000'000ULL;

class SessionEventSink {
public:
  virtual ~SessionEventSink() = default;

  [[nodiscard]] virtual std::uint32_t
  register_request(int socket_fd, const matching::InboundOrder &order,
                   std::uint8_t request_msg_type,
                   std::uint64_t client_request_id) noexcept = 0;

  virtual void cancel_request(std::uint32_t request_token) noexcept = 0;
};

class SessionAuthenticator {
public:
  virtual ~SessionAuthenticator() = default;

  virtual bool authenticate(std::string_view username,
                            std::string_view password,
                            core::ParticipantId &participant_id) noexcept = 0;
};

enum class SessionState : std::uint8_t {
  CONNECTED = protocol::SESSION_STATE_CONNECTED,
  ACTIVE = protocol::SESSION_STATE_ACTIVE,
  DISCONNECTED = 0x03,
};

enum class SendFlushResult : std::uint8_t {
  FLUSHED,
  WOULD_BLOCK,
  SOCKET_ERROR,
};

class Session {

public:
  Session(int socket_fd, InboundOrderQueue &inbound_queue,
          core::ParticipantId *next_participant_id,
          core::LogicalClock *inbound_clock,
          SessionEventSink *event_sink = nullptr,
          SessionAuthenticator *authenticator = nullptr,
          SendBufferBlockPool *send_block_pool = nullptr) noexcept
      : socket_fd_(socket_fd),
        last_heartbeat_recv_(core::steady_timestamp_now()),
        last_heartbeat_sent_(last_heartbeat_recv_),
        inbound_queue_(inbound_queue),
        next_participant_id_(next_participant_id),
        inbound_clock_(inbound_clock), event_sink_(event_sink),
        authenticator_(authenticator), send_block_pool_(send_block_pool) {}

  Session(const Session &) = delete;
  Session &operator=(const Session &) = delete;
  Session(Session &&) = delete;
  Session &operator=(Session &&) = delete;

  ~Session() { release_all_send_blocks(); }

  void on_data_received(const std::uint8_t *data, std::size_t len) noexcept {
    if (state_ == SessionState::DISCONNECTED) {
      return;
    }

    std::size_t copied = 0;
    while (copied < len) {
      if (recv_size_ == recv_buffer_.size()) [[unlikely]] {
        parse_messages();
        if (recv_size_ == recv_buffer_.size()) {
          send_gateway_reject(
              0, 0, protocol::GatewayRejectReason::RECEIVE_BUFFER_OVERFLOW, 0);
          disconnect_requested_ = true;
          state_ = SessionState::DISCONNECTED;
          return;
        }
      }

      const std::size_t available = recv_buffer_.size() - recv_size_;
      const std::size_t chunk = std::min(available, len - copied);
      std::memcpy(recv_buffer_.data() + recv_size_, data + copied, chunk);
      recv_size_ += chunk;
      copied += chunk;
      parse_messages();

      if (disconnect_requested_) {
        return;
      }
    }
  }

  void send_message(const protocol::MessageHeader *msg) noexcept {
    if (state_ == SessionState::DISCONNECTED) {
      return;
    }

    const std::size_t message_length = msg->length;
    compact_inline_send_buffer();

    if (message_length == 0 || message_length > SEND_BLOCK_PAYLOAD_BYTES)
        [[unlikely]] {
      disconnect_requested_ = true;
      state_ = SessionState::DISCONNECTED;
      return;
    }

    std::uint8_t *write_ptr = reserve_outbound_bytes(message_length);
    if (write_ptr == nullptr) [[unlikely]] {
      disconnect_requested_ = true;
      state_ = SessionState::DISCONNECTED;
      return;
    }

    std::memcpy(write_ptr, msg, message_length);

    auto outbound_header = protocol::decode<protocol::MessageHeader>(write_ptr);
    outbound_header.sequence = send_seq_++;
    protocol::encode(outbound_header, write_ptr);

    if (flush_send_buffer() == SendFlushResult::SOCKET_ERROR) {
      disconnect_requested_ = true;
      state_ = SessionState::DISCONNECTED;
    }
  }

  void on_login(const protocol::LoginMsg &msg) noexcept {
    if (state_ == SessionState::ACTIVE) {
      send_gateway_reject(0, protocol::MSG_LOGIN,
                          protocol::GatewayRejectReason::ALREADY_LOGGED_IN,
                          msg.header.client_request_id);
      return;
    }

    if (!has_non_empty_text(msg.username, sizeof(msg.username))) {
      send_gateway_reject(0, protocol::MSG_LOGIN,
                          protocol::GatewayRejectReason::INVALID_CREDENTIALS,
                          msg.header.client_request_id);
      return;
    }

    const std::string_view username =
        field_text_view(msg.username, sizeof(msg.username));
    const std::string_view password =
        field_text_view(msg.password, sizeof(msg.password));

    if (authenticator_ != nullptr) {
      if (!authenticator_->authenticate(username, password, participant_id_)) {
        send_gateway_reject(0, protocol::MSG_LOGIN,
                            protocol::GatewayRejectReason::INVALID_CREDENTIALS,
                            msg.header.client_request_id);
        return;
      }
    } else {
      participant_id_ = (*next_participant_id_)++;
    }

    protocol::LoginAckMsg ack{
        .header = protocol::make_header<protocol::LoginAckMsg>(
            protocol::MSG_LOGIN_ACK, 0, msg.header.client_request_id),
        .participant_id = participant_id_,
        .session_state = protocol::SESSION_STATE_ACTIVE,
    };

    state_ = SessionState::ACTIVE;
    send_message(&ack.header);
  }

  void check_heartbeat(core::Timestamp now) noexcept {
    if (state_ == SessionState::DISCONNECTED) {
      return;
    }

    const core::Timestamp silence = now - last_heartbeat_recv_;
    if (silence >= HEARTBEAT_DISCONNECT_INTERVAL_NS) {
      disconnect_requested_ = true;
      state_ = SessionState::DISCONNECTED;
      return;
    }

    const core::Timestamp since_last_heartbeat = now - last_heartbeat_sent_;
    if (silence >= HEARTBEAT_SEND_INTERVAL_NS &&
        since_last_heartbeat >= HEARTBEAT_SEND_INTERVAL_NS) {
      protocol::HeartbeatMsg heartbeat{
          .header = protocol::make_header<protocol::HeartbeatMsg>(
              protocol::MSG_HEARTBEAT),
      };
      last_heartbeat_sent_ = now;
      send_message(&heartbeat.header);
    }
  }

  [[nodiscard]] SendFlushResult flush_send_buffer() noexcept {
    while (inline_send_offset_ < inline_send_size_) {
      const auto *write_ptr = inline_send_buffer_.data() + inline_send_offset_;
      const std::size_t pending_bytes = inline_send_size_ - inline_send_offset_;
      const net::ByteCount written =
          net::send_bytes(socket_fd_, write_ptr, pending_bytes);

      if (written > 0) {
        inline_send_offset_ += static_cast<std::size_t>(written);
        continue;
      }

      if (written == -1 && net::last_error_would_block()) {
        return SendFlushResult::WOULD_BLOCK;
      }

      return SendFlushResult::SOCKET_ERROR;
    }

    inline_send_offset_ = 0;
    inline_send_size_ = 0;

    while (first_send_block_ != INVALID_SEND_BLOCK_INDEX) {
      if (send_block_pool_ == nullptr) [[unlikely]] {
        return SendFlushResult::SOCKET_ERROR;
      }

      SendBufferBlock &block = send_block_pool_->block(first_send_block_);
      while (block.offset < block.size) {
        const auto *write_ptr = block.bytes.data() + block.offset;
        const std::size_t pending_bytes = block.size - block.offset;
        const net::ByteCount written =
            net::send_bytes(socket_fd_, write_ptr, pending_bytes);

        if (written > 0) {
          block.offset = static_cast<std::uint16_t>(
              block.offset + static_cast<std::size_t>(written));
          continue;
        }

        if (written == -1 && net::last_error_would_block()) {
          return SendFlushResult::WOULD_BLOCK;
        }

        return SendFlushResult::SOCKET_ERROR;
      }

      release_front_send_block();
    }

    return SendFlushResult::FLUSHED;
  }

  [[nodiscard]] int socket_fd() const noexcept { return socket_fd_; }

  [[nodiscard]] core::ParticipantId participant_id() const noexcept {
    return participant_id_;
  }

  [[nodiscard]] bool has_pending_write() const noexcept {
    return inline_send_size_ > inline_send_offset_ ||
           first_send_block_ != INVALID_SEND_BLOCK_INDEX;
  }

  [[nodiscard]] bool disconnect_requested() const noexcept {
    return disconnect_requested_;
  }

private:
  static constexpr std::size_t RECV_BUFFER_CAPACITY = 16'384;
  static constexpr std::size_t INLINE_SEND_BUFFER_CAPACITY = 4'096;

  [[nodiscard]] static bool has_non_empty_text(const char *text,
                                               std::size_t length) noexcept {
    for (std::size_t index = 0; index < length; ++index) {
      if (text[index] != '\0') {
        return true;
      }
    }
    return false;
  }

  [[nodiscard]] static std::string_view
  field_text_view(const char *text, std::size_t length) noexcept {
    std::size_t used = 0;
    while (used < length && text[used] != '\0') {
      ++used;
    }
    return std::string_view(text, used);
  }

  [[nodiscard]] static core::Symbol
  decode_symbol(const char wire_symbol[8]) noexcept {
    core::Symbol symbol{};
    std::memcpy(symbol.data(), wire_symbol, symbol.size());
    return symbol;
  }

  [[nodiscard]] static bool decode_side(std::uint8_t side_code,
                                        core::Side &side) noexcept {
    switch (side_code) {
    case protocol::SIDE_BUY:
      side = core::Side::BUY;
      return true;
    case protocol::SIDE_SELL:
      side = core::Side::SELL;
      return true;
    default:
      return false;
    }
  }

  [[nodiscard]] static bool
  decode_order_type(std::uint8_t order_type, std::uint8_t time_in_force,
                    core::OrderType &translated_type) noexcept {
    switch (order_type) {
    case protocol::ORDER_TYPE_LIMIT:
      switch (time_in_force) {
      case protocol::TIME_IN_FORCE_IOC:
        translated_type = core::OrderType::IOC;
        return true;
      case protocol::TIME_IN_FORCE_FOK:
        translated_type = core::OrderType::FOK;
        return true;
      case protocol::TIME_IN_FORCE_GTC:
        translated_type = core::OrderType::GTC;
        return true;
      default:
        return false;
      }
    case protocol::ORDER_TYPE_MARKET:
      translated_type = core::OrderType::MARKET;
      return time_in_force == protocol::TIME_IN_FORCE_IOC ||
             time_in_force == protocol::TIME_IN_FORCE_FOK ||
             time_in_force == protocol::TIME_IN_FORCE_GTC;
    case protocol::ORDER_TYPE_ICEBERG:
      translated_type = core::OrderType::ICEBERG;
      return time_in_force == protocol::TIME_IN_FORCE_GTC;
    case protocol::ORDER_TYPE_POST_ONLY:
      translated_type = core::OrderType::POST_ONLY;
      return time_in_force == protocol::TIME_IN_FORCE_GTC;
    case protocol::ORDER_TYPE_STOP:
      translated_type = core::OrderType::STOP;
      return time_in_force == protocol::TIME_IN_FORCE_GTC;
    case protocol::ORDER_TYPE_STOP_LIMIT:
      translated_type = core::OrderType::STOP_LIMIT;
      return time_in_force == protocol::TIME_IN_FORCE_GTC;
    default:
      return false;
    }
  }

  void send_gateway_reject(core::OrderId order_id,
                           std::uint8_t rejected_msg_type,
                           protocol::GatewayRejectReason reason,
                           std::uint64_t client_request_id) noexcept {
    protocol::OrderRejectedMsg reject{
        .header = protocol::make_header<protocol::OrderRejectedMsg>(
            protocol::MSG_ORDER_REJECTED, 0, client_request_id),
        .order_id = order_id,
        .rejected_msg_type = rejected_msg_type,
        .reason_domain = protocol::REJECT_DOMAIN_GATEWAY,
        .reason_code = static_cast<std::uint16_t>(reason),
    };
    send_message(&reject.header);
  }

  [[nodiscard]] bool enqueue_order(matching::InboundOrder order,
                                   std::uint8_t request_msg_type,
                                   std::uint64_t client_request_id) noexcept {
    if (event_sink_ != nullptr) {
      order.request_token = event_sink_->register_request(
          socket_fd_, order, request_msg_type, client_request_id);
    }

    if (!inbound_queue_.push(order)) {
      if (event_sink_ != nullptr) {
        event_sink_->cancel_request(order.request_token);
      }
      send_gateway_reject(order.order_id, request_msg_type,
                          protocol::GatewayRejectReason::INBOUND_QUEUE_FULL,
                          client_request_id);
      return false;
    }

    return true;
  }

  void on_new_order(const protocol::NewOrderMsg &msg) noexcept {
    if (state_ != SessionState::ACTIVE) {
      send_gateway_reject(msg.order_id, protocol::MSG_NEW_ORDER,
                          protocol::GatewayRejectReason::NOT_LOGGED_IN,
                          msg.header.client_request_id);
      return;
    }

    core::Side side{};
    if (!decode_side(msg.side, side)) {
      send_gateway_reject(msg.order_id, protocol::MSG_NEW_ORDER,
                          protocol::GatewayRejectReason::INVALID_SIDE,
                          msg.header.client_request_id);
      return;
    }

    core::OrderType order_type{};
    if (!decode_order_type(msg.order_type, msg.time_in_force, order_type)) {
      send_gateway_reject(msg.order_id, protocol::MSG_NEW_ORDER,
                          protocol::GatewayRejectReason::INVALID_ORDER_TYPE,
                          msg.header.client_request_id);
      return;
    }

    const matching::InboundOrder order{
        .action = matching::RequestAction::ADD,
        .symbol = decode_symbol(msg.symbol),
        .order_id = msg.order_id,
        .side = side,
        .price = msg.price,
        .qty = msg.quantity,
        .order_type = order_type,
        .timestamp = inbound_clock_->next(),
        .participant_id = participant_id_,
        .trigger_price = 0,
        .display_qty = msg.display_qty,
    };

    (void)enqueue_order(order, protocol::MSG_NEW_ORDER,
                        msg.header.client_request_id);
  }

  void on_new_stop_order(const protocol::NewStopOrderMsg &msg) noexcept {
    if (state_ != SessionState::ACTIVE) {
      send_gateway_reject(msg.order_id, protocol::MSG_NEW_STOP_ORDER,
                          protocol::GatewayRejectReason::NOT_LOGGED_IN,
                          msg.header.client_request_id);
      return;
    }

    core::Side side{};
    if (!decode_side(msg.side, side)) {
      send_gateway_reject(msg.order_id, protocol::MSG_NEW_STOP_ORDER,
                          protocol::GatewayRejectReason::INVALID_SIDE,
                          msg.header.client_request_id);
      return;
    }

    core::OrderType order_type{};
    if (!decode_order_type(msg.order_type, msg.time_in_force, order_type) ||
        (order_type != core::OrderType::STOP &&
         order_type != core::OrderType::STOP_LIMIT)) {
      send_gateway_reject(msg.order_id, protocol::MSG_NEW_STOP_ORDER,
                          protocol::GatewayRejectReason::INVALID_ORDER_TYPE,
                          msg.header.client_request_id);
      return;
    }

    const matching::InboundOrder order{
        .action = matching::RequestAction::ADD,
        .symbol = decode_symbol(msg.symbol),
        .order_id = msg.order_id,
        .side = side,
        .price = msg.price,
        .qty = msg.quantity,
        .order_type = order_type,
        .timestamp = inbound_clock_->next(),
        .participant_id = participant_id_,
        .trigger_price = msg.trigger_price,
        .display_qty = 0,
    };

    (void)enqueue_order(order, protocol::MSG_NEW_STOP_ORDER,
                        msg.header.client_request_id);
  }

  void on_cancel_order(const protocol::CancelOrderMsg &msg) noexcept {
    if (state_ != SessionState::ACTIVE) {
      send_gateway_reject(msg.order_id, protocol::MSG_CANCEL_ORDER,
                          protocol::GatewayRejectReason::NOT_LOGGED_IN,
                          msg.header.client_request_id);
      return;
    }

    const matching::InboundOrder order{
        .action = matching::RequestAction::CANCEL,
        .symbol = decode_symbol(msg.symbol),
        .order_id = msg.order_id,
        .timestamp = inbound_clock_->next(),
        .participant_id = participant_id_,
    };

    (void)enqueue_order(order, protocol::MSG_CANCEL_ORDER,
                        msg.header.client_request_id);
  }

  void on_modify_order(const protocol::ModifyOrderMsg &msg) noexcept {
    if (state_ != SessionState::ACTIVE) {
      send_gateway_reject(msg.order_id, protocol::MSG_MODIFY_ORDER,
                          protocol::GatewayRejectReason::NOT_LOGGED_IN,
                          msg.header.client_request_id);
      return;
    }

    const matching::InboundOrder order{
        .action = matching::RequestAction::MODIFY,
        .symbol = decode_symbol(msg.symbol),
        .order_id = msg.order_id,
        .price = msg.new_price,
        .qty = msg.new_quantity,
        .timestamp = inbound_clock_->next(),
        .participant_id = participant_id_,
    };

    (void)enqueue_order(order, protocol::MSG_MODIFY_ORDER,
                        msg.header.client_request_id);
  }

  void dispatch_message(const protocol::MessageHeader &header,
                        const std::uint8_t *message) noexcept {
    last_heartbeat_recv_ = core::steady_timestamp_now();

    switch (header.msg_type) {
    case protocol::MSG_LOGIN:
      on_login(*protocol::view_message<protocol::LoginMsg>(message));
      break;
    case protocol::MSG_HEARTBEAT:
      break;
    case protocol::MSG_NEW_ORDER:
      on_new_order(*protocol::view_message<protocol::NewOrderMsg>(message));
      break;
    case protocol::MSG_NEW_STOP_ORDER:
      on_new_stop_order(
          *protocol::view_message<protocol::NewStopOrderMsg>(message));
      break;
    case protocol::MSG_CANCEL_ORDER:
      on_cancel_order(
          *protocol::view_message<protocol::CancelOrderMsg>(message));
      break;
    case protocol::MSG_MODIFY_ORDER:
      on_modify_order(
          *protocol::view_message<protocol::ModifyOrderMsg>(message));
      break;
    default:
      send_gateway_reject(0, header.msg_type,
                          protocol::GatewayRejectReason::UNKNOWN_MESSAGE_TYPE,
                          header.client_request_id);
      break;
    }
  }

  void parse_messages() noexcept {
    std::size_t offset = 0;

    while (recv_size_ - offset >= sizeof(protocol::MessageHeader)) {
      const auto header = protocol::decode<protocol::MessageHeader>(
          recv_buffer_.data() + offset);

      if (header.length < sizeof(protocol::MessageHeader) ||
          header.length > recv_buffer_.size()) {
        send_gateway_reject(
            0, header.msg_type,
            protocol::GatewayRejectReason::INVALID_MESSAGE_LENGTH,
            header.client_request_id);
        disconnect_requested_ = true;
        state_ = SessionState::DISCONNECTED;
        offset = recv_size_;
        break;
      }

      if (recv_size_ - offset < header.length) {
        break;
      }

      if (!protocol::is_known_message_type(header.msg_type)) {
        send_gateway_reject(0, header.msg_type,
                            protocol::GatewayRejectReason::UNKNOWN_MESSAGE_TYPE,
                            header.client_request_id);
        ++recv_seq_;
        offset += header.length;
        continue;
      }

      if (!protocol::has_valid_length(header)) {
        send_gateway_reject(
            0, header.msg_type,
            protocol::GatewayRejectReason::INVALID_MESSAGE_LENGTH,
            header.client_request_id);
        disconnect_requested_ = true;
        state_ = SessionState::DISCONNECTED;
        offset += header.length;
        break;
      }

      if (header.sequence != recv_seq_) {
        send_gateway_reject(0, header.msg_type,
                            protocol::GatewayRejectReason::SEQUENCE_GAP,
                            header.client_request_id);
        disconnect_requested_ = true;
        state_ = SessionState::DISCONNECTED;
        offset += header.length;
        break;
      }

      dispatch_message(header, recv_buffer_.data() + offset);
      ++recv_seq_;
      offset += header.length;

      if (disconnect_requested_) {
        break;
      }
    }

    if (offset == 0) {
      return;
    }

    if (offset < recv_size_) {
      std::memmove(recv_buffer_.data(), recv_buffer_.data() + offset,
                   recv_size_ - offset);
    }
    recv_size_ -= offset;
  }

  void compact_inline_send_buffer() noexcept {
    if (inline_send_offset_ == 0) {
      return;
    }

    if (inline_send_offset_ == inline_send_size_) {
      inline_send_offset_ = 0;
      inline_send_size_ = 0;
      return;
    }

    std::memmove(inline_send_buffer_.data(),
                 inline_send_buffer_.data() + inline_send_offset_,
                 inline_send_size_ - inline_send_offset_);
    inline_send_size_ -= inline_send_offset_;
    inline_send_offset_ = 0;
  }

  [[nodiscard]] std::uint8_t *
  reserve_outbound_bytes(std::size_t length) noexcept {
    if (first_send_block_ == INVALID_SEND_BLOCK_INDEX &&
        length <= inline_send_buffer_.size() - inline_send_size_) [[likely]] {
      std::uint8_t *write_ptr = inline_send_buffer_.data() + inline_send_size_;
      inline_send_size_ += length;
      return write_ptr;
    }

    if (send_block_pool_ == nullptr) [[unlikely]] {
      return nullptr;
    }

    const std::uint32_t block_index = send_block_pool_->allocate_block();
    if (block_index == INVALID_SEND_BLOCK_INDEX) [[unlikely]] {
      return nullptr;
    }

    SendBufferBlock &block = send_block_pool_->block(block_index);
    block.size = static_cast<std::uint16_t>(length);
    block.offset = 0;
    block.next = INVALID_SEND_BLOCK_INDEX;

    if (last_send_block_ == INVALID_SEND_BLOCK_INDEX) {
      first_send_block_ = block_index;
    } else {
      send_block_pool_->block(last_send_block_).next = block_index;
    }
    last_send_block_ = block_index;
    return block.bytes.data();
  }

  void release_front_send_block() noexcept {
    if (send_block_pool_ == nullptr ||
        first_send_block_ == INVALID_SEND_BLOCK_INDEX) {
      return;
    }

    const std::uint32_t released = first_send_block_;
    const std::uint32_t next = send_block_pool_->block(released).next;
    first_send_block_ = next;
    if (next == INVALID_SEND_BLOCK_INDEX) {
      last_send_block_ = INVALID_SEND_BLOCK_INDEX;
    }
    send_block_pool_->release_block(released);
  }

  void release_all_send_blocks() noexcept {
    while (first_send_block_ != INVALID_SEND_BLOCK_INDEX) {
      release_front_send_block();
    }
  }

  int socket_fd_{-1};
  SessionState state_{SessionState::CONNECTED};
  core::ParticipantId participant_id_{0};
  std::uint32_t recv_seq_{1};
  std::uint32_t send_seq_{1};
  std::array<std::uint8_t, RECV_BUFFER_CAPACITY> recv_buffer_{};
  std::array<std::uint8_t, INLINE_SEND_BUFFER_CAPACITY> inline_send_buffer_{};
  std::size_t recv_size_{0};
  std::size_t inline_send_size_{0};
  std::size_t inline_send_offset_{0};
  std::uint32_t first_send_block_{INVALID_SEND_BLOCK_INDEX};
  std::uint32_t last_send_block_{INVALID_SEND_BLOCK_INDEX};
  core::Timestamp last_heartbeat_recv_{0};
  core::Timestamp last_heartbeat_sent_{0};
  bool disconnect_requested_{false};
  InboundOrderQueue &inbound_queue_;
  core::ParticipantId *next_participant_id_{nullptr};
  core::LogicalClock *inbound_clock_{nullptr};
  SessionEventSink *event_sink_{nullptr};
  SessionAuthenticator *authenticator_{nullptr};
  SendBufferBlockPool *send_block_pool_{nullptr};
};

} // namespace exchange::gateway