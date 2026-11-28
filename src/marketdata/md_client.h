#pragma once

// Market data feed handler used by the trader terminal and the liquidity bot.
//
// Life cycle of a consumer:
//   1. subscribe (unicast mode) or join the multicast groups
//   2. request a snapshot; buffer incrementals that arrive meanwhile
//   3. apply the snapshot, then every buffered incremental newer than it
//   4. steady state: apply incrementals in sequence order
//   5. on a gap: buffer out-of-order packets, ask for a retransmission; if
//      the exchange no longer has the range (or the request times out), fall
//      back to a fresh snapshot
//
// All state is fixed-size; the only allocation is the constructor.

#include <algorithm>
#include <array>
#include <cstddef>
#include <cstdint>
#include <cstring>
#include <memory>
#include <string_view>

#include "core/clock.h"
#include "core/types.h"
#include "marketdata/l2_book.h"
#include "marketdata/md_protocol.h"
#include "net/socket.h"

namespace exchange::marketdata {

struct ClientConfig {
  std::string_view server_address{"127.0.0.1"};
  std::uint16_t request_port{31003};
  // Empty => unicast subscription; otherwise join this group.
  std::string_view multicast_group{};
  std::uint16_t incremental_port{31001};
  std::uint16_t snapshot_port{31002};
  std::string_view interface_address{"127.0.0.1"};
  core::Timestamp subscribe_interval_ns{5'000'000'000ULL};
  core::Timestamp gap_timeout_ns{300'000'000ULL};
  core::Timestamp snapshot_timeout_ns{2'000'000'000ULL};
};

class MarketDataListener {
public:
  virtual ~MarketDataListener() = default;

  virtual void on_snapshot(std::size_t symbol_count) noexcept {
    (void)symbol_count;
  }

  virtual void on_level_update(std::size_t symbol_index) noexcept {
    (void)symbol_index;
  }

  virtual void on_market_trade(std::size_t symbol_index, core::Price price,
                               core::Quantity qty, core::Side aggressor,
                               std::uint64_t match_id) noexcept {
    (void)symbol_index;
    (void)price;
    (void)qty;
    (void)aggressor;
    (void)match_id;
  }

  virtual void on_status(std::size_t symbol_index, std::uint8_t status) noexcept {
    (void)symbol_index;
    (void)status;
  }

  virtual void on_gap(std::uint64_t expected, std::uint64_t received) noexcept {
    (void)expected;
    (void)received;
  }
};

struct ClientStats {
  std::uint64_t packets_received{0};
  std::uint64_t messages_applied{0};
  std::uint64_t gaps_detected{0};
  std::uint64_t retransmits_requested{0};
  std::uint64_t retransmit_rejects{0};
  std::uint64_t snapshots_applied{0};
  std::uint64_t snapshot_requests{0};
  std::uint64_t packets_buffered{0};
  std::uint64_t packets_dropped{0};
  std::uint64_t simulated_losses{0};
};

template <std::size_t MaxSymbols = 64, std::size_t MaxLevels = 4'096,
          std::size_t PendingPackets = 512>
class MarketDataClient {
public:
  using Book = L2Book<MaxLevels>;

  enum class State : std::uint8_t {
    CLOSED,
    UNSYNCED, // waiting for a snapshot
    SYNCED,
    GAP, // waiting for a retransmission
  };

  MarketDataClient()
      : books_(std::make_unique<Book[]>(MaxSymbols)),
        pending_(std::make_unique<PendingPacket[]>(PendingPackets)) {}

  MarketDataClient(const MarketDataClient &) = delete;
  MarketDataClient &operator=(const MarketDataClient &) = delete;

  ~MarketDataClient() { close(); }

  [[nodiscard]] bool open(const ClientConfig &config,
                          MarketDataListener *listener = nullptr) noexcept {
    close();
    config_ = config;
    listener_ = listener;

    if (!net::make_address(config.server_address, config.request_port,
                           server_address_)) {
      return false;
    }

    sockaddr_in interface_address{};
    if (!net::make_address(config.interface_address, 0, interface_address)) {
      return false;
    }

    multicast_ = !config.multicast_group.empty();
    if (!multicast_) {
      data_fd_ = net::open_udp_socket();
      if (data_fd_ < 0 || !net::set_non_blocking(data_fd_) ||
          !net::bind_socket(data_fd_, interface_address)) {
        close();
        return false;
      }
      (void)net::set_receive_buffer(data_fd_, 4 * 1024 * 1024);
      request_fd_ = data_fd_;
    } else {
      sockaddr_in group_incremental{};
      sockaddr_in group_snapshot{};
      if (!net::make_address(config.multicast_group, config.incremental_port,
                             group_incremental) ||
          !net::make_address(config.multicast_group, config.snapshot_port,
                             group_snapshot)) {
        return false;
      }
      incremental_fd_ = open_multicast_socket(group_incremental, interface_address);
      snapshot_fd_ = open_multicast_socket(group_snapshot, interface_address);
      request_fd_ = net::open_udp_socket();
      if (incremental_fd_ < 0 || snapshot_fd_ < 0 || request_fd_ < 0 ||
          !net::set_non_blocking(request_fd_) ||
          !net::bind_socket(request_fd_, interface_address)) {
        close();
        return false;
      }
    }

    state_ = State::UNSYNCED;
    expected_sequence_ = 0;
    pending_count_ = 0;
    last_subscribe_ns_ = 0;
    last_snapshot_request_ns_ = 0;
    return true;
  }

  void close() noexcept {
    if (data_fd_ >= 0) {
      send_simple(protocol::MSG_UNSUBSCRIBE);
    }
    if (data_fd_ >= 0) {
      net::close_socket(data_fd_);
    }
    if (incremental_fd_ >= 0) {
      net::close_socket(incremental_fd_);
    }
    if (snapshot_fd_ >= 0) {
      net::close_socket(snapshot_fd_);
    }
    if (multicast_ && request_fd_ >= 0) {
      net::close_socket(request_fd_);
    }
    data_fd_ = incremental_fd_ = snapshot_fd_ = request_fd_ = -1;
    state_ = State::CLOSED;
  }

  // Drops every n-th incremental packet before processing it; 0 disables.
  // Exists purely to demonstrate gap recovery.
  void set_simulated_loss(std::uint32_t every_n) noexcept {
    simulated_loss_every_ = every_n;
  }

  void poll(core::Timestamp now) noexcept {
    if (state_ == State::CLOSED) {
      return;
    }

    if (!multicast_ && now - last_subscribe_ns_ >= config_.subscribe_interval_ns) {
      last_subscribe_ns_ = now;
      send_subscribe();
    }

    if (state_ == State::UNSYNCED &&
        now - last_snapshot_request_ns_ >= config_.snapshot_timeout_ns) {
      last_snapshot_request_ns_ = now;
      ++stats_.snapshot_requests;
      send_simple(protocol::MSG_SNAPSHOT_REQUEST);
    }

    if (state_ == State::GAP && now - gap_started_ns_ >= config_.gap_timeout_ns) {
      begin_snapshot_recovery(now);
    }

    drain_socket(multicast_ ? incremental_fd_ : data_fd_, now);
    if (multicast_) {
      drain_socket(snapshot_fd_, now);
      drain_socket(request_fd_, now);
    }
  }

  // --------------------------------------------------------- introspection

  [[nodiscard]] State state() const noexcept { return state_; }

  [[nodiscard]] bool synchronized() const noexcept {
    return state_ == State::SYNCED;
  }

  [[nodiscard]] std::uint64_t expected_sequence() const noexcept {
    return expected_sequence_;
  }

  [[nodiscard]] std::size_t symbol_count() const noexcept {
    return symbol_count_;
  }

  [[nodiscard]] const Book &book(std::size_t index) const noexcept {
    return books_[index];
  }

  [[nodiscard]] std::size_t find_symbol(const core::Symbol &symbol) const noexcept {
    for (std::size_t index = 0; index < symbol_count_; ++index) {
      if (books_[index].symbol == symbol) {
        return index;
      }
    }
    return INVALID_SYMBOL;
  }

  [[nodiscard]] const ClientStats &stats() const noexcept { return stats_; }

  static constexpr std::size_t INVALID_SYMBOL = static_cast<std::size_t>(-1);

private:
  struct PendingPacket {
    std::array<std::uint8_t, protocol::MAX_PACKET_BYTES> bytes{};
    std::size_t size{0};
    std::uint64_t first_sequence{0};
    std::uint32_t count{0};
    bool used{false};
  };

  // ------------------------------------------------------------- sockets

  [[nodiscard]] static int
  open_multicast_socket(const sockaddr_in &group,
                        const sockaddr_in &interface_address) noexcept {
    const int fd = net::open_udp_socket();
    if (fd < 0) {
      return -1;
    }
    sockaddr_in bind_address{};
    std::memset(&bind_address, 0, sizeof(bind_address));
#if defined(__APPLE__)
    bind_address.sin_len = sizeof(sockaddr_in);
#endif
    bind_address.sin_family = AF_INET;
    bind_address.sin_port = group.sin_port;
#if defined(_WIN32)
    bind_address.sin_addr.s_addr = htonl(INADDR_ANY);
#else
    bind_address.sin_addr = group.sin_addr;
#endif
    if (!net::set_shared_udp_port(fd) || !net::set_non_blocking(fd) ||
        !net::bind_socket(fd, bind_address) ||
        !net::join_multicast(fd, group, interface_address)) {
      net::close_socket(fd);
      return -1;
    }
    (void)net::set_receive_buffer(fd, 4 * 1024 * 1024);
    return fd;
  }

  void drain_socket(int fd, core::Timestamp now) noexcept {
    if (fd < 0) {
      return;
    }
    std::array<std::uint8_t, protocol::MAX_PACKET_BYTES + 64> buffer{};
    for (int iteration = 0; iteration < 1024; ++iteration) {
      sockaddr_in from{};
      const net::ByteCount received =
          net::recv_from(fd, buffer.data(), buffer.size(), from);
      if (received <= 0) {
        return;
      }
      process_packet(buffer.data(), static_cast<std::size_t>(received), now);
    }
  }

  void send_subscribe() noexcept {
    protocol::SubscribeMsg msg{
        .header = protocol::make_header<protocol::SubscribeMsg>(
            protocol::MSG_SUBSCRIBE),
        .channels = static_cast<std::uint8_t>(protocol::SUBSCRIBE_INCREMENTAL |
                                              protocol::SUBSCRIBE_SNAPSHOT),
    };
    (void)net::send_to(request_fd_, &msg, sizeof(msg), server_address_);
  }

  void send_simple(std::uint8_t msg_type) noexcept {
    protocol::MessageHeader header{
        .length = static_cast<std::uint16_t>(sizeof(protocol::MessageHeader)),
        .msg_type = msg_type,
    };
    (void)net::send_to(request_fd_, &header, sizeof(header), server_address_);
  }

  void send_retransmit_request(std::uint64_t first, std::uint32_t count) noexcept {
    protocol::RetransmitRequestMsg msg{
        .header = protocol::make_header<protocol::RetransmitRequestMsg>(
            protocol::MSG_RETRANSMIT_REQUEST),
        .first_sequence = first,
        .count = count,
    };
    ++stats_.retransmits_requested;
    (void)net::send_to(request_fd_, &msg, sizeof(msg), server_address_);
  }

  // ------------------------------------------------------------- packets

  void process_packet(const std::uint8_t *data, std::size_t size,
                      core::Timestamp now) noexcept {
    if (size < sizeof(protocol::PacketHeader)) {
      return;
    }
    const auto header = protocol::decode<protocol::PacketHeader>(data);
    if (header.magic != protocol::MD_MAGIC ||
        sizeof(protocol::PacketHeader) + header.payload_length > size) {
      return;
    }
    ++stats_.packets_received;

    const std::uint8_t *payload = data + sizeof(protocol::PacketHeader);
    const std::size_t payload_length = header.payload_length;

    switch (header.channel) {
    case protocol::CHANNEL_INCREMENTAL:
      if (simulated_loss_every_ != 0 && header.message_count != 0 &&
          ++loss_counter_ % simulated_loss_every_ == 0) {
        ++stats_.simulated_losses;
        return;
      }
      [[fallthrough]];
    case protocol::CHANNEL_RETRANSMIT:
      if (header.first_sequence == 0 && header.message_count == 1) {
        handle_retransmit_reject(payload, payload_length, now);
        return;
      }
      handle_sequenced(header.first_sequence, header.message_count, payload,
                       payload_length, now);
      break;
    case protocol::CHANNEL_SNAPSHOT:
      handle_snapshot(payload, payload_length, now);
      break;
    default:
      break;
    }
  }

  void handle_sequenced(std::uint64_t first, std::uint32_t count,
                        const std::uint8_t *payload, std::size_t length,
                        core::Timestamp now) noexcept {
    if (state_ == State::UNSYNCED) {
      if (count != 0) {
        buffer_packet(first, count, payload, length);
      }
      return;
    }

    if (count == 0) { // heartbeat announces the next sequence
      if (first > expected_sequence_ && state_ == State::SYNCED) {
        open_gap(first, now);
      }
      return;
    }

    if (first + count <= expected_sequence_) {
      return; // duplicate / already applied
    }

    if (first <= expected_sequence_) {
      apply_messages(first, count, payload, length);
      if (state_ == State::GAP) {
        state_ = State::SYNCED; // drain_pending may open the next gap
      }
      drain_pending(now);
      return;
    }

    buffer_packet(first, count, payload, length);
    if (state_ == State::SYNCED) {
      open_gap(first, now);
    }
  }

  void open_gap(std::uint64_t received_first, core::Timestamp now) noexcept {
    ++stats_.gaps_detected;
    state_ = State::GAP;
    gap_started_ns_ = now;
    if (listener_ != nullptr) {
      listener_->on_gap(expected_sequence_, received_first);
    }
    const std::uint64_t missing = received_first - expected_sequence_;
    send_retransmit_request(expected_sequence_,
                            static_cast<std::uint32_t>(std::min<std::uint64_t>(
                                missing, 0xFFFFFFFFULL)));
  }

  void begin_snapshot_recovery(core::Timestamp now) noexcept {
    state_ = State::UNSYNCED;
    last_snapshot_request_ns_ = now;
    ++stats_.snapshot_requests;
    send_simple(protocol::MSG_SNAPSHOT_REQUEST);
  }

  void handle_retransmit_reject(const std::uint8_t *payload, std::size_t length,
                                core::Timestamp now) noexcept {
    if (length < sizeof(protocol::RetransmitRejectMsg)) {
      return;
    }
    const auto header = protocol::decode<protocol::MessageHeader>(payload);
    if (header.msg_type != protocol::MSG_RETRANSMIT_REJECT) {
      return;
    }
    ++stats_.retransmit_rejects;
    if (state_ == State::GAP) {
      begin_snapshot_recovery(now);
    }
  }

  // Applies the messages of a packet starting at `first`, skipping any that
  // precede `expected_sequence_`.
  void apply_messages(std::uint64_t first, std::uint32_t count,
                      const std::uint8_t *payload, std::size_t length) noexcept {
    std::size_t offset = 0;
    std::uint64_t seq = first;
    for (std::uint32_t index = 0; index < count; ++index, ++seq) {
      if (offset + sizeof(protocol::MessageHeader) > length) {
        break;
      }
      const auto header = protocol::decode<protocol::MessageHeader>(payload + offset);
      if (header.length < sizeof(protocol::MessageHeader) ||
          offset + header.length > length) {
        break;
      }
      if (seq >= expected_sequence_) {
        apply_message(header.msg_type, payload + offset, header.length);
        expected_sequence_ = seq + 1U;
        ++stats_.messages_applied;
      }
      offset += header.length;
    }
  }

  void apply_message(std::uint8_t msg_type, const std::uint8_t *data,
                     std::size_t length) noexcept {
    switch (msg_type) {
    case protocol::MSG_LEVEL_UPDATE: {
      if (length < sizeof(protocol::LevelUpdateMsg)) {
        return;
      }
      const auto msg = protocol::decode<protocol::LevelUpdateMsg>(data);
      const std::size_t index = ensure_symbol(msg.symbol);
      if (index == INVALID_SYMBOL) {
        return;
      }
      Book &book = books_[index];
      if (msg.side == protocol::MD_SIDE_BUY) {
        book.bids.set(msg.price, msg.qty);
      } else {
        book.asks.set(msg.price, msg.qty);
      }
      if (listener_ != nullptr) {
        listener_->on_level_update(index);
      }
      break;
    }
    case protocol::MSG_TRADE: {
      if (length < sizeof(protocol::TradeMsg)) {
        return;
      }
      const auto msg = protocol::decode<protocol::TradeMsg>(data);
      const std::size_t index = ensure_symbol(msg.symbol);
      if (index == INVALID_SYMBOL) {
        return;
      }
      Book &book = books_[index];
      book.last_trade_price = msg.price;
      book.last_trade_qty = msg.qty;
      ++book.trade_count;
      book.traded_volume += msg.qty;
      if (listener_ != nullptr) {
        listener_->on_market_trade(index, msg.price, msg.qty,
                                   msg.aggressor_side == protocol::MD_SIDE_BUY
                                       ? core::Side::BUY
                                       : core::Side::SELL,
                                   msg.match_id);
      }
      break;
    }
    case protocol::MSG_INSTRUMENT_STATUS: {
      if (length < sizeof(protocol::InstrumentStatusMsg)) {
        return;
      }
      const auto msg = protocol::decode<protocol::InstrumentStatusMsg>(data);
      const std::size_t index = ensure_symbol(msg.symbol);
      if (index == INVALID_SYMBOL) {
        return;
      }
      books_[index].status = msg.status;
      if (listener_ != nullptr) {
        listener_->on_status(index, msg.status);
      }
      break;
    }
    default:
      break;
    }
  }

  // ------------------------------------------------------------ snapshot

  void handle_snapshot(const std::uint8_t *payload, std::size_t length,
                       core::Timestamp now) noexcept {
    if (state_ != State::UNSYNCED && !snapshot_in_progress_) {
      return; // periodic snapshot while synced: nothing to do
    }

    std::size_t offset = 0;
    while (offset + sizeof(protocol::MessageHeader) <= length) {
      const auto header = protocol::decode<protocol::MessageHeader>(payload + offset);
      if (header.length < sizeof(protocol::MessageHeader) ||
          offset + header.length > length) {
        break;
      }
      const std::uint8_t *message = payload + offset;

      switch (header.msg_type) {
      case protocol::MSG_SNAPSHOT_BEGIN: {
        if (header.length >= sizeof(protocol::SnapshotBeginMsg)) {
          const auto msg = protocol::decode<protocol::SnapshotBeginMsg>(message);
          snapshot_in_progress_ = true;
          snapshot_id_ = msg.snapshot_id;
          snapshot_last_sequence_ = msg.last_sequence;
        }
        break;
      }
      case protocol::MSG_SNAPSHOT_SYMBOL:
        if (snapshot_in_progress_) {
          apply_snapshot_symbol(message, header.length);
        }
        break;
      case protocol::MSG_SNAPSHOT_END: {
        if (header.length >= sizeof(protocol::SnapshotEndMsg) && snapshot_in_progress_) {
          const auto msg = protocol::decode<protocol::SnapshotEndMsg>(message);
          if (msg.snapshot_id == snapshot_id_) {
            finish_snapshot(msg.last_sequence, now);
          }
        }
        break;
      }
      default:
        break;
      }
      offset += header.length;
    }
  }

  void apply_snapshot_symbol(const std::uint8_t *message, std::size_t length) noexcept {
    if (length < sizeof(protocol::SnapshotSymbolMsg)) {
      return;
    }
    const auto msg = protocol::decode<protocol::SnapshotSymbolMsg>(message);
    const std::size_t index = ensure_symbol(msg.symbol);
    if (index == INVALID_SYMBOL) {
      return;
    }
    Book &book = books_[index];
    book.clear();
    book.status = msg.status;
    book.reference_price = msg.reference_price;
    book.tick_size = msg.tick_size;
    book.lot_size = msg.lot_size;
    book.last_trade_price = msg.last_trade_price;
    book.last_trade_qty = msg.last_trade_qty;

    std::size_t offset = sizeof(protocol::SnapshotSymbolMsg);
    const std::size_t levels =
        static_cast<std::size_t>(msg.bid_levels) + msg.ask_levels;
    if (offset + levels * sizeof(protocol::SnapshotLevel) > length) {
      return;
    }
    for (std::size_t level = 0; level < msg.bid_levels; ++level) {
      const auto entry = protocol::decode<protocol::SnapshotLevel>(message + offset);
      book.bids.set(entry.price, entry.qty);
      offset += sizeof(entry);
    }
    for (std::size_t level = 0; level < msg.ask_levels; ++level) {
      const auto entry = protocol::decode<protocol::SnapshotLevel>(message + offset);
      book.asks.set(entry.price, entry.qty);
      offset += sizeof(entry);
    }
  }

  void finish_snapshot(std::uint64_t last_sequence, core::Timestamp now) noexcept {
    snapshot_in_progress_ = false;
    ++stats_.snapshots_applied;
    expected_sequence_ = last_sequence + 1U;
    state_ = State::SYNCED;
    if (listener_ != nullptr) {
      listener_->on_snapshot(symbol_count_);
    }
    drain_pending(now);
  }

  // ------------------------------------------------------ pending packets

  void buffer_packet(std::uint64_t first, std::uint32_t count,
                     const std::uint8_t *payload, std::size_t length) noexcept {
    if (length > protocol::MAX_PACKET_BYTES) {
      return;
    }
    PendingPacket *slot = nullptr;
    PendingPacket *oldest = nullptr;
    for (std::size_t index = 0; index < PendingPackets; ++index) {
      PendingPacket &candidate = pending_[index];
      if (!candidate.used) {
        slot = &candidate;
        break;
      }
      if (candidate.first_sequence == first) {
        return; // duplicate
      }
      if (oldest == nullptr || candidate.first_sequence < oldest->first_sequence) {
        oldest = &candidate;
      }
    }
    if (slot == nullptr) {
      slot = oldest; // overwrite the oldest buffered packet
      ++stats_.packets_dropped;
    } else {
      ++pending_count_;
    }
    slot->used = true;
    slot->first_sequence = first;
    slot->count = count;
    slot->size = length;
    std::memcpy(slot->bytes.data(), payload, length);
    ++stats_.packets_buffered;
  }

  // Applies buffered packets that are now in order and discards stale ones.
  void drain_pending(core::Timestamp now) noexcept {
    bool progressed = true;
    while (progressed && pending_count_ > 0) {
      progressed = false;
      std::uint64_t lowest_future = UINT64_MAX;
      for (std::size_t index = 0; index < PendingPackets; ++index) {
        PendingPacket &packet = pending_[index];
        if (!packet.used) {
          continue;
        }
        if (packet.first_sequence + packet.count <= expected_sequence_) {
          packet.used = false;
          --pending_count_;
          continue;
        }
        if (packet.first_sequence <= expected_sequence_) {
          apply_messages(packet.first_sequence, packet.count, packet.bytes.data(),
                         packet.size);
          packet.used = false;
          --pending_count_;
          progressed = true;
          continue;
        }
        lowest_future = std::min(lowest_future, packet.first_sequence);
      }

      if (!progressed && pending_count_ > 0 && lowest_future != UINT64_MAX &&
          state_ == State::SYNCED) {
        open_gap(lowest_future, now);
      }
    }
  }

  // ------------------------------------------------------------- symbols

  [[nodiscard]] std::size_t ensure_symbol(const char wire_symbol[8]) noexcept {
    core::Symbol symbol{};
    std::memcpy(symbol.data(), wire_symbol, symbol.size());
    const std::size_t existing = find_symbol(symbol);
    if (existing != INVALID_SYMBOL) {
      return existing;
    }
    if (symbol_count_ == MaxSymbols) {
      return INVALID_SYMBOL;
    }
    const std::size_t index = symbol_count_++;
    books_[index].symbol = symbol;
    books_[index].clear();
    return index;
  }

  ClientConfig config_{};
  MarketDataListener *listener_{nullptr};
  bool multicast_{false};
  int data_fd_{-1};
  int incremental_fd_{-1};
  int snapshot_fd_{-1};
  int request_fd_{-1};
  sockaddr_in server_address_{};

  State state_{State::CLOSED};
  std::uint64_t expected_sequence_{0};
  core::Timestamp gap_started_ns_{0};
  core::Timestamp last_subscribe_ns_{0};
  core::Timestamp last_snapshot_request_ns_{0};

  bool snapshot_in_progress_{false};
  std::uint64_t snapshot_id_{0};
  std::uint64_t snapshot_last_sequence_{0};

  std::unique_ptr<Book[]> books_;
  std::size_t symbol_count_{0};

  std::unique_ptr<PendingPacket[]> pending_;
  std::size_t pending_count_{0};

  std::uint32_t simulated_loss_every_{0};
  std::uint32_t loss_counter_{0};

  ClientStats stats_{};
};

} // namespace exchange::marketdata
