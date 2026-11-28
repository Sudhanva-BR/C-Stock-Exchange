#pragma once

#include <array>
#include <atomic>
#include <cerrno>
#include <cstddef>
#include <cstdint>
#include <cstdlib>
#include <cstring>
#include <memory>
#include <new>
#include <span>
#include <string_view>
#include <vector>

#include "core/clock.h"
#include "core/spsc_queue.h"
#include "gateway/protocol.h"
#include "gateway/session.h"
#include "matching/events.h"
#include "net/poller.h"
#include "net/socket.h"
#include "risk/risk_gateway.h"

namespace exchange::gateway {

inline constexpr std::size_t DEFAULT_OUTBOUND_QUEUE_CAPACITY = 16'384;

inline constexpr std::size_t DEFAULT_PENDING_REQUEST_CAPACITY = 65'536;

using OutboundEventQueue =
    core::SPSCQueue<matching::Event, DEFAULT_OUTBOUND_QUEUE_CAPACITY>;

using RiskRejectQueue = risk::RiskRejectQueue;

inline constexpr std::size_t DEFAULT_ORDER_ROUTE_CAPACITY = 1'048'576;

inline constexpr std::size_t DEFAULT_SESSION_FD_CAPACITY = 65'536;

inline constexpr int DEFAULT_LISTEN_BACKLOG = 256;

inline constexpr std::size_t KQUEUE_EVENT_BATCH = 512;

inline constexpr std::size_t SOCKET_READ_CHUNK_BYTES = 8'192;

inline constexpr core::Timestamp DEFAULT_POLL_TIMEOUT_NS = 10'000'000;

class Gateway : public SessionEventSink {
public:
  Gateway()
      : sessions_by_fd_(DEFAULT_SESSION_FD_CAPACITY),
        active_fd_positions_(DEFAULT_SESSION_FD_CAPACITY,
                             INVALID_ACTIVE_FD_POSITION) {
    active_fds_.reserve(DEFAULT_SESSION_FD_CAPACITY);
  }

  Gateway(const Gateway &) = delete;
  Gateway &operator=(const Gateway &) = delete;
  Gateway(Gateway &&) = delete;
  Gateway &operator=(Gateway &&) = delete;

  ~Gateway() { shutdown(); }

  [[nodiscard]] bool
  start(std::uint16_t port,
        std::string_view bind_address = "127.0.0.1") noexcept {
    if (listen_fd_ != -1 || poller_.is_open()) {
      return false;
    }

    listen_fd_ = net::open_tcp_socket();
    if (listen_fd_ == -1) {
      return false;
    }

    if (!set_no_sigpipe(listen_fd_) || !set_non_blocking(listen_fd_)) {
      shutdown();
      return false;
    }

    if (!net::set_reuse_addr(listen_fd_)) {
      shutdown();
      return false;
    }

    sockaddr_in address{};
    if (!net::make_address(bind_address, port, address)) {
      shutdown();
      return false;
    }

    if (!net::bind_socket(listen_fd_, address)) {
      shutdown();
      return false;
    }

    if (!net::listen_socket(listen_fd_, DEFAULT_LISTEN_BACKLOG)) {
      shutdown();
      return false;
    }

    if (!poller_.open()) {
      shutdown();
      return false;
    }

    if (!poller_.add(listen_fd_)) {
      shutdown();
      return false;
    }

    listening_port_ = bound_port(listen_fd_);
    running_.store(true, std::memory_order_release);
    return true;
  }

  void run() noexcept {
    if (listen_fd_ == -1 || !poller_.is_open()) {
      return;
    }

    std::array<net::PollEvent, KQUEUE_EVENT_BATCH> events{};

    while (running_.load(std::memory_order_acquire)) {
      process_outbound_events();
      process_risk_rejects();

      const int ready =
          poller_.wait(events.data(), events.size(), poll_timeout_ns_);
      if (ready == -1) {
        if (net::last_error_interrupted()) {
          continue;
        }
        break;
      }

      for (int index = 0; index < ready; ++index) {
        const net::PollEvent &event = events[static_cast<std::size_t>(index)];
        const int fd = event.fd;

        if (fd == listen_fd_) {
          accept_connections();
          continue;
        }

        if (event.hangup) {
          close_session(fd);
          continue;
        }

        if (event.readable) {
          handle_readable(fd);
        }
        if (event.writable) {
          handle_writable(fd);
        }
      }

      process_outbound_events();
      process_risk_rejects();
      check_heartbeats(core::steady_timestamp_now());
    }
  }

  void stop() noexcept { running_.store(false, std::memory_order_release); }

  [[nodiscard]] InboundOrderQueue &inbound_queue() noexcept {
    return inbound_queue_;
  }

  [[nodiscard]] OutboundEventQueue &outbound_queue() noexcept {
    return outbound_queue_;
  }

  [[nodiscard]] RiskRejectQueue &risk_reject_queue() noexcept {
    return risk_reject_queue_;
  }

  [[nodiscard]] std::size_t session_count() const noexcept {
    return active_fds_.size();
  }

  [[nodiscard]] std::uint16_t listening_port() const noexcept {
    return listening_port_;
  }

  void set_authenticator(SessionAuthenticator *authenticator) noexcept {
    authenticator_ = authenticator;
  }

  // How long the event loop may block waiting for socket readiness before it
  // drains the outbound queues again. 0 turns the loop into a busy poll.
  void set_poll_timeout_ns(core::Timestamp timeout_ns) noexcept {
    poll_timeout_ns_ = timeout_ns;
  }

  [[nodiscard]] std::uint32_t
  register_request(int socket_fd, const matching::InboundOrder &order,
                   std::uint8_t request_msg_type,
                   std::uint64_t client_request_id) noexcept override {
    std::uint32_t request_token = 0;
    if (!pending_requests_.push(socket_fd, order.order_id, request_msg_type,
                                client_request_id, request_token)) {
      std::abort();
    }
    return request_token;
  }

  void cancel_request(std::uint32_t request_token) noexcept override {
    pending_requests_.complete(request_token);
  }

private:
  class PendingRequestQueue {
  public:
    struct Entry {
      int socket_fd{-1};
      core::OrderId order_id{0};
      std::uint8_t request_msg_type{0};
      std::uint64_t client_request_id{0};
      bool saw_intermediate_cancel{false};
      bool done{false};
    };

    [[nodiscard]] bool push(int socket_fd, core::OrderId order_id,
                            std::uint8_t request_msg_type,
                            std::uint64_t client_request_id,
                            std::uint32_t &request_token) noexcept {
      if (size_ == CAPACITY) [[unlikely]] {
        return false;
      }

      entries_[tail_] = Entry{
          .socket_fd = socket_fd,
          .order_id = order_id,
          .request_msg_type = request_msg_type,
          .client_request_id = client_request_id,
      };
      request_token = static_cast<std::uint32_t>(tail_);
      tail_ = (tail_ + 1U) & MASK;
      ++size_;
      return true;
    }

    [[nodiscard]] Entry *front() noexcept {
      discard_completed_front();
      return size_ == 0 ? nullptr : &entries_[head_];
    }

    [[nodiscard]] Entry *at(std::uint32_t request_token) noexcept {
      return &entries_[request_token & MASK];
    }

    void complete(std::uint32_t request_token) noexcept {
      entries_[request_token & MASK].done = true;
      discard_completed_front();
    }

    void pop() noexcept {
      if (size_ == 0) {
        return;
      }

      entries_[head_] = Entry{};
      head_ = (head_ + 1U) & MASK;
      --size_;
    }

  private:
    void discard_completed_front() noexcept {
      while (size_ != 0 && entries_[head_].done) {
        pop();
      }
    }

    static constexpr std::size_t CAPACITY = DEFAULT_PENDING_REQUEST_CAPACITY;
    static constexpr std::size_t MASK = CAPACITY - 1U;

    static_assert((CAPACITY & (CAPACITY - 1U)) == 0U,
                  "Pending-request capacity must be a power of two.");

    std::array<Entry, CAPACITY> entries_{};
    std::size_t head_{0};
    std::size_t tail_{0};
    std::size_t size_{0};
  };

  class OrderRouteTable {
  public:
    struct Entry {
      core::OrderId order_id{0};
      int socket_fd{-1};
      std::uint64_t client_request_id{0};
      bool occupied{false};
      bool tombstone{false};
    };

    [[nodiscard]] bool record_owner(core::OrderId order_id, int socket_fd,
                                    std::uint64_t client_request_id) noexcept {
      const std::size_t slot = find_slot_for_insert(order_id);
      if (slot == npos) {
        return false;
      }

      entries_[slot].occupied = true;
      entries_[slot].tombstone = false;
      entries_[slot].order_id = order_id;
      entries_[slot].socket_fd = socket_fd;
      entries_[slot].client_request_id = client_request_id;
      return true;
    }

    [[nodiscard]] Entry *find(core::OrderId order_id) noexcept {
      const std::size_t slot = find_slot_for_lookup(order_id);
      return slot == npos ? nullptr : &entries_[slot];
    }

    void erase(core::OrderId order_id) noexcept {
      const std::size_t slot = find_slot_for_lookup(order_id);
      if (slot == npos) {
        return;
      }

      entries_[slot].occupied = false;
      entries_[slot].tombstone = true;
      entries_[slot].socket_fd = -1;
      entries_[slot].client_request_id = 0;
    }

    void erase_by_socket(int socket_fd) noexcept {
      for (auto &entry : entries_) {
        if (entry.occupied && entry.socket_fd == socket_fd) {
          entry.occupied = false;
          entry.tombstone = true;
          entry.socket_fd = -1;
          entry.client_request_id = 0;
        }
      }
    }

  private:
    static constexpr std::size_t CAPACITY = DEFAULT_ORDER_ROUTE_CAPACITY;
    static constexpr std::size_t MASK = CAPACITY - 1U;
    static constexpr std::size_t npos = static_cast<std::size_t>(-1);

    static_assert((CAPACITY & (CAPACITY - 1U)) == 0U,
                  "Route-table capacity must be a power of two.");

    [[nodiscard]] static std::size_t hash(core::OrderId order_id) noexcept {
      const std::uint64_t mixed = order_id * 11400714819323198485ULL;
      return static_cast<std::size_t>(mixed) & MASK;
    }

    [[nodiscard]] std::size_t
    find_slot_for_lookup(core::OrderId order_id) const noexcept {
      const std::size_t start = hash(order_id);
      for (std::size_t probe = 0; probe < CAPACITY; ++probe) {
        const std::size_t slot = (start + probe) & MASK;
        const Entry &entry = entries_[slot];
        if (entry.occupied && entry.order_id == order_id) {
          return slot;
        }
        if (!entry.occupied && !entry.tombstone) {
          return npos;
        }
      }
      return npos;
    }

    [[nodiscard]] std::size_t
    find_slot_for_insert(core::OrderId order_id) const noexcept {
      const std::size_t start = hash(order_id);
      std::size_t first_tombstone = npos;

      for (std::size_t probe = 0; probe < CAPACITY; ++probe) {
        const std::size_t slot = (start + probe) & MASK;
        const Entry &entry = entries_[slot];

        if (entry.occupied) {
          if (entry.order_id == order_id) {
            return slot;
          }
          continue;
        }

        if (entry.tombstone) {
          if (first_tombstone == npos) {
            first_tombstone = slot;
          }
          continue;
        }

        return first_tombstone == npos ? slot : first_tombstone;
      }

      return first_tombstone;
    }

    std::array<Entry, CAPACITY> entries_{};
  };

  [[nodiscard]] static std::uint16_t bound_port(int fd) noexcept {
    return net::bound_port(fd);
  }

  [[nodiscard]] static bool set_non_blocking(int fd) noexcept {
    return net::set_non_blocking(fd);
  }

  [[nodiscard]] static bool set_no_sigpipe(int fd) noexcept {
    return net::set_no_sigpipe(fd);
  }

  [[nodiscard]] bool register_session(int fd) noexcept {
    return poller_.add(fd, false);
  }

  void set_write_interest(int fd, bool enabled) noexcept {
    (void)poller_.set_write_interest(fd, enabled);
  }

  void accept_connections() noexcept {
    for (;;) {
      sockaddr_in address{};
      const int client_fd = net::accept_connection(listen_fd_, address);

      if (client_fd == -1) {
        if (net::last_error_would_block()) {
          return;
        }
        return;
      }

      if (!set_non_blocking(client_fd) || !set_no_sigpipe(client_fd) ||
          !net::set_tcp_no_delay(client_fd)) {
        net::close_socket(client_fd);
        continue;
      }

      if (!is_trackable_fd(client_fd) || find_session(client_fd) != nullptr) {
        net::close_socket(client_fd);
        continue;
      }

      auto session = std::unique_ptr<Session>(new (std::nothrow) Session(
          client_fd, inbound_queue_, &next_participant_id_, &inbound_clock_,
          this, authenticator_, &send_block_pool_));

      if (session == nullptr) {
        net::close_socket(client_fd);
        continue;
      }

      sessions_by_fd_[static_cast<std::size_t>(client_fd)] = std::move(session);
      if (!register_session(client_fd) || !track_active_fd(client_fd)) {
        sessions_by_fd_[static_cast<std::size_t>(client_fd)].reset();
        net::close_socket(client_fd);
        continue;
      }
    }
  }

  void handle_readable(int fd) noexcept {
    Session *session = find_session(fd);
    if (session == nullptr) {
      return;
    }

    std::array<std::uint8_t, SOCKET_READ_CHUNK_BYTES> buffer{};

    for (;;) {
      const net::ByteCount read_bytes =
          net::recv_bytes(fd, buffer.data(), buffer.size());
      if (read_bytes > 0) {
        session->on_data_received(buffer.data(),
                                  static_cast<std::size_t>(read_bytes));
        if (session->has_pending_write()) {
          set_write_interest(fd, true);
        }
        if (session->disconnect_requested()) {
          close_session(fd);
          return;
        }
        continue;
      }

      if (read_bytes == 0) {
        close_session(fd);
        return;
      }

      if (net::last_error_would_block()) {
        return;
      }

      close_session(fd);
      return;
    }
  }

  void handle_writable(int fd) noexcept {
    Session *session = find_session(fd);
    if (session == nullptr) {
      return;
    }

    const SendFlushResult result = session->flush_send_buffer();
    if (result == SendFlushResult::SOCKET_ERROR ||
        session->disconnect_requested()) {
      close_session(fd);
      return;
    }

    if (result == SendFlushResult::FLUSHED) {
      set_write_interest(fd, false);
    }
  }

  void process_outbound_events() noexcept {
    matching::Event event{};
    while (outbound_queue_.pop(event)) {
      process_risk_rejects();
      route_event(event);
    }
  }

  void process_risk_rejects() noexcept {
    risk::RejectedOrder rejected{};
    while (risk_reject_queue_.pop(rejected)) {
      route_risk_reject(rejected);
    }
  }

  void route_event(const matching::Event &event) noexcept {
    PendingRequestQueue::Entry *pending_request = pending_requests_.front();

    switch (event.type) {
    case matching::EventType::ORDER_ACCEPTED: {
      const auto &accepted = event.payload.order_accepted;
      if (pending_request == nullptr) {
        return;
      }

      Session *session = find_session(pending_request->socket_fd);
      if (session == nullptr) {
        pending_requests_.pop();
        return;
      }

      protocol::OrderAcceptedMsg msg{
          .header = protocol::make_header<protocol::OrderAcceptedMsg>(
              protocol::MSG_ORDER_ACCEPTED, 0,
              pending_request->client_request_id),
          .order_id = accepted.order_id,
          .participant_id = session->participant_id(),
          .symbol = {},
          .side = encode_side(accepted.side),
          .price = accepted.price,
          .quantity = accepted.qty,
          .order_type = encode_order_type(accepted.order_type),
      };
      std::memcpy(msg.symbol, accepted.symbol.data(), accepted.symbol.size());
      session->send_message(&msg.header);
      if (!order_routes_.record_owner(
              accepted.order_id, pending_request->socket_fd,
              pending_request->client_request_id)) [[unlikely]] {
        std::abort();
      }
      pending_requests_.pop();
      if (session->has_pending_write()) {
        set_write_interest(session->socket_fd(), true);
      }
      break;
    }
    case matching::EventType::ORDER_REJECTED: {
      const auto &rejected = event.payload.order_rejected;
      if (pending_request == nullptr) {
        return;
      }

      Session *session = find_session(pending_request->socket_fd);
      if (session == nullptr) {
        if (pending_request->request_msg_type == protocol::MSG_MODIFY_ORDER &&
            pending_request->saw_intermediate_cancel) {
          order_routes_.erase(rejected.order_id);
        }
        pending_requests_.pop();
        return;
      }

      protocol::OrderRejectedMsg msg{
          .header = protocol::make_header<protocol::OrderRejectedMsg>(
              protocol::MSG_ORDER_REJECTED, 0,
              pending_request->client_request_id),
          .order_id = rejected.order_id,
          .rejected_msg_type = pending_request->request_msg_type,
          .reason_domain = protocol::REJECT_DOMAIN_MATCHING,
          .reason_code = static_cast<std::uint16_t>(rejected.reason_code),
      };
      session->send_message(&msg.header);
      if (pending_request->request_msg_type == protocol::MSG_MODIFY_ORDER &&
          pending_request->saw_intermediate_cancel) {
        order_routes_.erase(rejected.order_id);
      }
      pending_requests_.pop();
      if (session->has_pending_write()) {
        set_write_interest(session->socket_fd(), true);
      }
      break;
    }
    case matching::EventType::ORDER_RESTED:
      // These events exist for downstream market-data consumers. The
      // client gateway does not surface them as separate execution
      // reports, so it intentionally ignores them here.
      break;
    case matching::EventType::ORDER_REDUCED: {
      const auto &reduced = event.payload.order_reduced;
      auto *route = order_routes_.find(reduced.order_id);
      const bool matches_pending_modify =
          pending_request != nullptr &&
          pending_request->order_id == reduced.order_id &&
          pending_request->request_msg_type == protocol::MSG_MODIFY_ORDER;

      const int socket_fd = matches_pending_modify
                                ? pending_request->socket_fd
                                : (route == nullptr ? -1 : route->socket_fd);
      const std::uint64_t client_request_id =
          matches_pending_modify
              ? pending_request->client_request_id
              : (route == nullptr ? 0 : route->client_request_id);

      Session *session = find_session(socket_fd);
      if (session != nullptr) {
        protocol::OrderReducedMsg msg{
            .header = protocol::make_header<protocol::OrderReducedMsg>(
                protocol::MSG_ORDER_REDUCED, 0, client_request_id),
            .order_id = reduced.order_id,
            .new_quantity = reduced.new_qty,
        };
        session->send_message(&msg.header);
        if (session->has_pending_write()) {
          set_write_interest(session->socket_fd(), true);
        }
      }

      if (route != nullptr && matches_pending_modify) {
        route->socket_fd = pending_request->socket_fd;
        route->client_request_id = pending_request->client_request_id;
      }
      if (matches_pending_modify) {
        pending_requests_.pop();
      }
      break;
    }
    case matching::EventType::ORDER_PARTIALLY_FILLED: {
      const auto &fill = event.payload.order_partially_filled;
      auto *route = order_routes_.find(fill.order_id);
      if (route != nullptr) {
        Session *session = find_session(route->socket_fd);
        if (session == nullptr) {
          return;
        }

        protocol::OrderFilledMsg msg{
            .header = protocol::make_header<protocol::OrderFilledMsg>(
                protocol::MSG_ORDER_FILLED, 0, route->client_request_id),
            .order_id = fill.order_id,
            .price = fill.price,
            .fill_qty = fill.filled_qty,
            .remaining_qty = fill.remaining_qty,
        };
        session->send_message(&msg.header);
        if (session->has_pending_write()) {
          set_write_interest(session->socket_fd(), true);
        }
      }
      break;
    }
    case matching::EventType::ORDER_FILLED: {
      const auto &fill = event.payload.order_filled;
      auto *route = order_routes_.find(fill.order_id);
      if (route != nullptr) {
        Session *session = find_session(route->socket_fd);
        if (session == nullptr) {
          order_routes_.erase(fill.order_id);
          return;
        }

        protocol::OrderFilledMsg msg{
            .header = protocol::make_header<protocol::OrderFilledMsg>(
                protocol::MSG_ORDER_FILLED, 0, route->client_request_id),
            .order_id = fill.order_id,
            .price = fill.price,
            .fill_qty = fill.filled_qty,
            .remaining_qty = 0,
        };
        session->send_message(&msg.header);
        if (session->has_pending_write()) {
          set_write_interest(session->socket_fd(), true);
        }
      }
      order_routes_.erase(fill.order_id);
      break;
    }
    case matching::EventType::ORDER_CANCELED: {
      const auto &canceled = event.payload.order_canceled;
      const bool matches_pending_request =
          pending_request != nullptr &&
          pending_request->order_id == canceled.order_id &&
          (pending_request->request_msg_type == protocol::MSG_CANCEL_ORDER ||
           pending_request->request_msg_type == protocol::MSG_MODIFY_ORDER);

      if (matches_pending_request) {
        Session *session = find_session(pending_request->socket_fd);
        if (session != nullptr) {
          protocol::OrderCanceledMsg msg{
              .header = protocol::make_header<protocol::OrderCanceledMsg>(
                  protocol::MSG_ORDER_CANCELED, 0,
                  pending_request->client_request_id),
              .order_id = canceled.order_id,
              .canceled_qty = canceled.canceled_qty,
          };
          session->send_message(&msg.header);
          if (session->has_pending_write()) {
            set_write_interest(session->socket_fd(), true);
          }
        }

        if (pending_request->request_msg_type == protocol::MSG_CANCEL_ORDER) {
          order_routes_.erase(canceled.order_id);
          pending_requests_.pop();
        } else {
          pending_request->saw_intermediate_cancel = true;
        }
        break;
      }

      auto *route = order_routes_.find(canceled.order_id);
      if (route == nullptr) {
        return;
      }

      Session *session = find_session(route->socket_fd);
      if (session == nullptr) {
        order_routes_.erase(canceled.order_id);
        return;
      }

      protocol::OrderCanceledMsg msg{
          .header = protocol::make_header<protocol::OrderCanceledMsg>(
              protocol::MSG_ORDER_CANCELED, 0, route->client_request_id),
          .order_id = canceled.order_id,
          .canceled_qty = canceled.canceled_qty,
      };
      session->send_message(&msg.header);
      order_routes_.erase(canceled.order_id);
      if (session->has_pending_write()) {
        set_write_interest(session->socket_fd(), true);
      }
      break;
    }
    case matching::EventType::TRADE: {
      const auto &trade = event.payload.trade;
      auto *buy_route = order_routes_.find(trade.buy_order_id);
      auto *sell_route = order_routes_.find(trade.sell_order_id);

      if (buy_route != nullptr) {
        send_trade(trade, buy_route->socket_fd, buy_route->client_request_id);
      }
      if (sell_route != nullptr &&
          (buy_route == nullptr ||
           sell_route->socket_fd != buy_route->socket_fd)) {
        send_trade(trade, sell_route->socket_fd, sell_route->client_request_id);
      }
      break;
    }
    }
  }

  void route_risk_reject(const risk::RejectedOrder &rejected) noexcept {
    PendingRequestQueue::Entry *pending_request =
        pending_requests_.at(rejected.order.request_token);
    if (pending_request->done) [[unlikely]] {
      return;
    }

    const int socket_fd = pending_request->socket_fd;
    const std::uint8_t request_msg_type = pending_request->request_msg_type;
    const std::uint64_t client_request_id = pending_request->client_request_id;
    pending_requests_.complete(rejected.order.request_token);

    Session *session = find_session(socket_fd);
    if (session == nullptr) {
      return;
    }

    protocol::OrderRejectedMsg msg{
        .header = protocol::make_header<protocol::OrderRejectedMsg>(
            protocol::MSG_ORDER_REJECTED, 0, client_request_id),
        .order_id = rejected.order.order_id,
        .rejected_msg_type = request_msg_type,
        .reason_domain = protocol::REJECT_DOMAIN_RISK,
        .reason_code = static_cast<std::uint16_t>(rejected.reason),
    };
    session->send_message(&msg.header);
    if (session->has_pending_write()) {
      set_write_interest(session->socket_fd(), true);
    }
  }

  void send_trade(const matching::Trade &trade, int socket_fd,
                  std::uint64_t client_request_id) noexcept {
    if (socket_fd == -1) {
      return;
    }

    Session *session = find_session(socket_fd);
    if (session == nullptr) {
      return;
    }

    protocol::TradeMsg msg{
        .header = protocol::make_header<protocol::TradeMsg>(
            protocol::MSG_TRADE, 0, client_request_id),
        .trade_id = trade.match_id,
        .symbol = {},
        .buy_order_id = trade.buy_order_id,
        .sell_order_id = trade.sell_order_id,
        .price = trade.price,
        .quantity = trade.qty,
    };
    std::memcpy(msg.symbol, trade.symbol.data(), trade.symbol.size());
    session->send_message(&msg.header);
    if (session->has_pending_write()) {
      set_write_interest(socket_fd, true);
    }
  }

  [[nodiscard]] Session *find_session(int socket_fd) noexcept {
    if (!is_trackable_fd(socket_fd)) {
      return nullptr;
    }
    return sessions_by_fd_[static_cast<std::size_t>(socket_fd)].get();
  }

  [[nodiscard]] const Session *find_session(int socket_fd) const noexcept {
    if (!is_trackable_fd(socket_fd)) {
      return nullptr;
    }
    return sessions_by_fd_[static_cast<std::size_t>(socket_fd)].get();
  }

  [[nodiscard]] static bool is_trackable_fd(int socket_fd) noexcept {
    return socket_fd >= 0 &&
           static_cast<std::size_t>(socket_fd) < DEFAULT_SESSION_FD_CAPACITY;
  }

  [[nodiscard]] bool track_active_fd(int socket_fd) noexcept {
    if (!is_trackable_fd(socket_fd)) {
      return false;
    }

    std::size_t fd_index = static_cast<std::size_t>(socket_fd);
    if (active_fd_positions_[fd_index] != INVALID_ACTIVE_FD_POSITION) {
      return true;
    }

    if (active_fds_.size() == active_fds_.capacity()) [[unlikely]] {
      return false;
    }

    active_fd_positions_[fd_index] = active_fds_.size();
    active_fds_.push_back(socket_fd);
    return true;
  }

  void untrack_active_fd(int socket_fd) noexcept {
    if (!is_trackable_fd(socket_fd)) {
      return;
    }

    const std::size_t fd_index = static_cast<std::size_t>(socket_fd);
    const std::size_t position = active_fd_positions_[fd_index];
    if (position == INVALID_ACTIVE_FD_POSITION ||
        position >= active_fds_.size()) {
      return;
    }

    const int moved_fd = active_fds_.back();
    active_fds_[position] = moved_fd;
    active_fd_positions_[static_cast<std::size_t>(moved_fd)] = position;
    active_fds_.pop_back();
    active_fd_positions_[fd_index] = INVALID_ACTIVE_FD_POSITION;
  }

  void check_heartbeats(core::Timestamp now) noexcept {
    for (std::size_t index = 0; index < active_fds_.size();) {
      const int fd = active_fds_[index];
      Session *session = find_session(fd);
      if (session == nullptr) {
        untrack_active_fd(fd);
        continue;
      }

      session->check_heartbeat(now);
      if (session->has_pending_write()) {
        set_write_interest(fd, true);
      }
      if (session->disconnect_requested()) {
        close_session(fd);
        continue;
      }
      ++index;
    }
  }

  void close_session(int fd) noexcept {
    if (poller_.is_open()) {
      poller_.remove(fd);
    }

    order_routes_.erase_by_socket(fd);
    if (is_trackable_fd(fd)) {
      sessions_by_fd_[static_cast<std::size_t>(fd)].reset();
      untrack_active_fd(fd);
    }
    net::close_socket(fd);
  }

  void shutdown() noexcept {
    running_.store(false, std::memory_order_release);

    while (!active_fds_.empty()) {
      const int fd = active_fds_.back();
      if (is_trackable_fd(fd)) {
        sessions_by_fd_[static_cast<std::size_t>(fd)].reset();
        untrack_active_fd(fd);
      }
      net::close_socket(fd);
    }

    if (listen_fd_ != -1) {
      net::close_socket(listen_fd_);
      listen_fd_ = -1;
    }

    poller_.close();

    listening_port_ = 0;
  }

  [[nodiscard]] static std::uint8_t encode_side(core::Side side) noexcept {
    return side == core::Side::BUY ? protocol::SIDE_BUY : protocol::SIDE_SELL;
  }

  [[nodiscard]] static std::uint8_t
  encode_order_type(core::OrderType order_type) noexcept {
    switch (order_type) {
    case core::OrderType::MARKET:
      return protocol::ORDER_TYPE_MARKET;
    case core::OrderType::ICEBERG:
      return protocol::ORDER_TYPE_ICEBERG;
    case core::OrderType::POST_ONLY:
      return protocol::ORDER_TYPE_POST_ONLY;
    case core::OrderType::STOP:
      return protocol::ORDER_TYPE_STOP;
    case core::OrderType::STOP_LIMIT:
      return protocol::ORDER_TYPE_STOP_LIMIT;
    default:
      return protocol::ORDER_TYPE_LIMIT;
    }
  }

  int listen_fd_{-1};
  net::Poller poller_{};
  core::Timestamp poll_timeout_ns_{DEFAULT_POLL_TIMEOUT_NS};
  std::uint16_t listening_port_{0};
  std::atomic<bool> running_{false};

  static constexpr std::size_t INVALID_ACTIVE_FD_POSITION =
      static_cast<std::size_t>(-1);

  std::vector<std::unique_ptr<Session>> sessions_by_fd_;

  std::vector<int> active_fds_;

  std::vector<std::size_t> active_fd_positions_;

  SendBufferBlockPool send_block_pool_{};

  InboundOrderQueue inbound_queue_{};
  OutboundEventQueue outbound_queue_{};
  RiskRejectQueue risk_reject_queue_{};
  core::LogicalClock inbound_clock_{};
  core::ParticipantId next_participant_id_{1};
  PendingRequestQueue pending_requests_{};
  OrderRouteTable order_routes_{};
  SessionAuthenticator *authenticator_{nullptr};
};

} // namespace exchange::gateway
