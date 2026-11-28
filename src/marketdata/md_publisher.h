#pragma once

// Market data publisher: matching-engine events in, UDP packets out.
//
//   engine thread ──▶ SPSC<Event> ──▶ MarketDataPublisher (own thread)
//                                          │
//                                          ├─▶ INCREMENTAL   level updates, trades, status
//                                          ├─▶ SNAPSHOT      periodic / on request
//                                          └─▶ RETRANSMIT    gap fills from a ring buffer
//
// The publisher keeps its own order map and aggregated L2 book per symbol so
// it can translate order-level engine events into anonymous price-level
// updates (what a real venue's public feed shows). Everything is fixed-size
// and allocated once in the constructor.
//
// Delivery: optional multicast group plus unicast fan-out to every client that
// sent a SUBSCRIBE datagram to the request port (clients re-subscribe
// periodically as a keep-alive). Unicast works on every OS including loopback
// on Windows, so it is the default; multicast is opt-in.

#include <algorithm>
#include <array>
#include <atomic>
#include <cstddef>
#include <cstdint>
#include <cstring>
#include <memory>
#include <string_view>

#include "core/clock.h"
#include "core/types.h"
#include "marketdata/l2_book.h"
#include "marketdata/md_protocol.h"
#include "matching/events.h"
#include "net/socket.h"

namespace exchange::marketdata {

struct PublisherConfig {
  std::string_view bind_address{"127.0.0.1"};
  std::uint16_t request_port{31003};
  // Empty disables multicast; e.g. "239.255.0.1" enables it.
  std::string_view multicast_group{};
  std::uint16_t incremental_port{31001};
  std::uint16_t snapshot_port{31002};
  int multicast_ttl{1};
  core::Timestamp snapshot_interval_ns{1'000'000'000ULL};
  core::Timestamp heartbeat_interval_ns{1'000'000'000ULL};
  core::Timestamp subscriber_timeout_ns{30'000'000'000ULL};
  std::size_t snapshot_depth{10};
};

struct PublisherStats {
  std::atomic<std::uint64_t> packets_sent{0};
  std::atomic<std::uint64_t> messages_sent{0};
  std::atomic<std::uint64_t> bytes_sent{0};
  std::atomic<std::uint64_t> snapshots_sent{0};
  std::atomic<std::uint64_t> retransmit_requests{0};
  std::atomic<std::uint64_t> retransmit_rejects{0};
  std::atomic<std::uint64_t> send_errors{0};
  std::atomic<std::uint64_t> subscribers{0};
  std::atomic<std::uint64_t> last_sequence{0};
};

template <std::size_t MaxSymbols = 64, std::size_t MaxLevels = 4'096,
          std::size_t OrderCapacity = 262'144,
          std::size_t RetransmitCapacity = 262'144,
          std::size_t MaxSubscribers = 64>
class MarketDataPublisher {
  static_assert((OrderCapacity & (OrderCapacity - 1U)) == 0U);
  static_assert((RetransmitCapacity & (RetransmitCapacity - 1U)) == 0U);
  static_assert(MaxSymbols <= 65'535);

public:
  using Book = L2Book<MaxLevels>;

  MarketDataPublisher()
      : books_(std::make_unique<Book[]>(MaxSymbols)),
        orders_(std::make_unique<TrackedOrder[]>(OrderCapacity)),
        retransmit_ring_(std::make_unique<RetransmitSlot[]>(RetransmitCapacity)) {
    symbol_slots_.fill(INVALID_SYMBOL);
  }

  MarketDataPublisher(const MarketDataPublisher &) = delete;
  MarketDataPublisher &operator=(const MarketDataPublisher &) = delete;

  ~MarketDataPublisher() { close(); }

  // ---------------------------------------------------------------- setup

  [[nodiscard]] bool add_instrument(const core::Symbol &symbol,
                                    core::Price reference_price,
                                    core::Price tick_size,
                                    core::Quantity lot_size) noexcept {
    if (symbol_count_ == MaxSymbols || find_symbol(symbol) != INVALID_SYMBOL) {
      return false;
    }
    const std::size_t index = symbol_count_++;
    Book &book = books_[index];
    book.symbol = symbol;
    book.reference_price = reference_price;
    book.tick_size = tick_size;
    book.lot_size = lot_size;
    book.status = protocol::STATUS_TRADING;
    insert_symbol_slot(symbol, index);
    return true;
  }

  [[nodiscard]] bool open(const PublisherConfig &config) noexcept {
    close();
    config_ = config;

    fd_ = net::open_udp_socket();
    if (fd_ < 0) {
      return false;
    }

    sockaddr_in bind_address{};
    if (!net::make_address(config.bind_address, config.request_port,
                           bind_address) ||
        !net::set_non_blocking(fd_) || !net::bind_socket(fd_, bind_address)) {
      close();
      return false;
    }
    (void)net::set_send_buffer(fd_, 4 * 1024 * 1024);
    (void)net::set_receive_buffer(fd_, 1024 * 1024);

    multicast_enabled_ = false;
    if (!config.multicast_group.empty()) {
      if (!net::make_address(config.multicast_group, config.incremental_port,
                             multicast_incremental_) ||
          !net::make_address(config.multicast_group, config.snapshot_port,
                             multicast_snapshot_) ||
          !net::is_multicast_address(multicast_incremental_)) {
        close();
        return false;
      }
      sockaddr_in interface_address{};
      (void)net::make_address(config.bind_address, 0, interface_address);
      if (interface_address.sin_addr.s_addr != htonl(INADDR_ANY)) {
        (void)net::set_multicast_interface(fd_, interface_address);
      }
      (void)net::set_multicast_ttl(fd_, config.multicast_ttl);
      (void)net::set_multicast_loop(fd_, true);
      multicast_enabled_ = true;
    }

    const core::Timestamp now = core::steady_timestamp_now();
    last_incremental_send_ns_ = now;
    last_snapshot_ns_ = now;
    return true;
  }

  void close() noexcept {
    if (fd_ >= 0) {
      net::close_socket(fd_);
      fd_ = -1;
    }
  }

  [[nodiscard]] bool is_open() const noexcept { return fd_ >= 0; }

  // Actual UDP request port (useful when configured with port 0).
  [[nodiscard]] std::uint16_t request_port() const noexcept {
    return fd_ >= 0 ? net::bound_port(fd_) : 0;
  }

  // During journal replay the books are rebuilt without emitting anything.
  void set_replay_mode(bool enabled) noexcept { replay_mode_ = enabled; }

  // ----------------------------------------------------------- hot path

  void apply_event(const matching::Event &event) noexcept {
    switch (event.type) {
    case matching::EventType::ORDER_RESTED:
      on_rested(event.payload.order_rested);
      break;
    case matching::EventType::ORDER_PARTIALLY_FILLED: {
      const auto &fill = event.payload.order_partially_filled;
      on_passive_fill(fill.order_id, fill.filled_qty);
      break;
    }
    case matching::EventType::ORDER_FILLED:
      on_order_gone(event.payload.order_filled.order_id);
      break;
    case matching::EventType::ORDER_CANCELED:
      on_order_gone(event.payload.order_canceled.order_id);
      break;
    case matching::EventType::ORDER_REDUCED: {
      const auto &reduced = event.payload.order_reduced;
      on_reduced(reduced.order_id, reduced.new_qty);
      break;
    }
    case matching::EventType::TRADE:
      on_trade(event.payload.trade);
      break;
    case matching::EventType::ORDER_ACCEPTED:
    case matching::EventType::ORDER_REJECTED:
      break;
    }
  }

  // Sends whatever incremental messages are batched so far.
  void flush() noexcept {
    if (incremental_.count == 0) {
      return;
    }
    send_incremental(incremental_);
    incremental_.reset();
  }

  // Publishes an instrument status change (halt / resume).
  void publish_status(const core::Symbol &symbol, std::uint8_t status) noexcept {
    const std::size_t index = find_symbol(symbol);
    if (index == INVALID_SYMBOL) {
      return;
    }
    books_[index].status = status;
    if (replay_mode_) {
      return;
    }
    protocol::InstrumentStatusMsg msg{
        .header = protocol::make_header<protocol::InstrumentStatusMsg>(
            protocol::MSG_INSTRUMENT_STATUS),
        .symbol = {},
        .status = status,
    };
    std::memcpy(msg.symbol, symbol.data(), symbol.size());
    append_incremental(&msg, sizeof(msg));
  }

  // Handles requests, heartbeats, subscriber expiry and periodic snapshots.
  void poll(core::Timestamp now) noexcept {
    if (fd_ < 0) {
      return;
    }

    service_requests(now);

    if (now - last_incremental_send_ns_ >= config_.heartbeat_interval_ns) {
      flush();
      send_heartbeat();
    }

    if (config_.snapshot_interval_ns != 0 &&
        now - last_snapshot_ns_ >= config_.snapshot_interval_ns) {
      last_snapshot_ns_ = now;
      if (multicast_enabled_ || subscriber_count_for(protocol::SUBSCRIBE_SNAPSHOT) > 0) {
        flush();
        publish_snapshot(nullptr);
      }
    }

    expire_subscribers(now);
  }

  // --------------------------------------------------------- introspection

  [[nodiscard]] std::size_t symbol_count() const noexcept {
    return symbol_count_;
  }

  [[nodiscard]] const Book &book(std::size_t index) const noexcept {
    return books_[index];
  }

  [[nodiscard]] std::size_t find_symbol(const core::Symbol &symbol) const noexcept {
    const std::uint64_t key = symbol_key(symbol);
    std::size_t slot = symbol_hash(key);
    for (std::size_t probe = 0; probe < SYMBOL_SLOTS; ++probe) {
      const std::size_t index = symbol_slots_[slot];
      if (index == INVALID_SYMBOL) {
        return INVALID_SYMBOL;
      }
      if (books_[index].symbol == symbol) {
        return index;
      }
      slot = (slot + 1U) & (SYMBOL_SLOTS - 1U);
    }
    return INVALID_SYMBOL;
  }

  [[nodiscard]] std::uint64_t sequence() const noexcept { return sequence_; }

  [[nodiscard]] const PublisherStats &stats() const noexcept { return stats_; }

  [[nodiscard]] std::size_t tracked_orders() const noexcept {
    return tracked_count_;
  }

  static constexpr std::size_t INVALID_SYMBOL = static_cast<std::size_t>(-1);

private:
  struct TrackedOrder {
    core::OrderId order_id{0};
    core::Price price{0};
    core::Quantity qty{0};
    std::uint16_t symbol_index{0};
    core::Side side{core::Side::BUY};
    bool occupied{false};
    bool tombstone{false};
  };

  struct Subscriber {
    sockaddr_in address{};
    core::Timestamp last_seen_ns{0};
    std::uint8_t channels{0};
    bool active{false};
  };

  struct RetransmitSlot {
    std::uint64_t sequence{0};
    std::uint8_t length{0};
    std::array<std::uint8_t, protocol::MAX_INCREMENTAL_MESSAGE_BYTES> bytes{};
  };

  struct PacketBuilder {
    std::array<std::uint8_t, protocol::MAX_PACKET_BYTES> buffer{};
    std::size_t size{sizeof(protocol::PacketHeader)};
    std::size_t count{0};
    std::uint64_t first_sequence{0};
    std::uint8_t channel{0};

    void reset() noexcept {
      size = sizeof(protocol::PacketHeader);
      count = 0;
      first_sequence = 0;
    }

    [[nodiscard]] bool fits(std::size_t length) const noexcept {
      return size + length <= buffer.size() &&
             count < protocol::MAX_MESSAGES_PER_PACKET;
    }

    void append(const void *message, std::size_t length) noexcept {
      std::memcpy(buffer.data() + size, message, length);
      size += length;
      ++count;
    }

    [[nodiscard]] std::size_t finalize(std::uint64_t now_ns) noexcept {
      protocol::PacketHeader header{
          .magic = protocol::MD_MAGIC,
          .channel = channel,
          .message_count = static_cast<std::uint8_t>(count),
          .payload_length =
              static_cast<std::uint16_t>(size - sizeof(protocol::PacketHeader)),
          .first_sequence = first_sequence,
          .send_timestamp_ns = now_ns,
      };
      protocol::encode(header, buffer.data());
      return size;
    }
  };

  static constexpr std::size_t SYMBOL_SLOTS = 256;
  static constexpr std::size_t ORDER_MASK = OrderCapacity - 1U;
  static constexpr std::size_t RETRANSMIT_MASK = RetransmitCapacity - 1U;
  static constexpr std::size_t MAX_RETRANSMIT_PER_REQUEST = 4'096;

  // ------------------------------------------------------------- symbols

  [[nodiscard]] static std::uint64_t symbol_key(const core::Symbol &symbol) noexcept {
    std::uint64_t key = 0;
    std::memcpy(&key, symbol.data(), sizeof(key));
    return key;
  }

  [[nodiscard]] static std::size_t symbol_hash(std::uint64_t key) noexcept {
    return static_cast<std::size_t>((key * 11400714819323198485ULL) >> 56) &
           (SYMBOL_SLOTS - 1U);
  }

  void insert_symbol_slot(const core::Symbol &symbol, std::size_t index) noexcept {
    std::size_t slot = symbol_hash(symbol_key(symbol));
    while (symbol_slots_[slot] != INVALID_SYMBOL) {
      slot = (slot + 1U) & (SYMBOL_SLOTS - 1U);
    }
    symbol_slots_[slot] = index;
  }

  // ------------------------------------------------------- order tracking

  [[nodiscard]] static std::size_t order_hash(core::OrderId order_id) noexcept {
    return static_cast<std::size_t>((order_id * 11400714819323198485ULL) >> 20) &
           ORDER_MASK;
  }

  [[nodiscard]] TrackedOrder *find_order(core::OrderId order_id) noexcept {
    const std::size_t start = order_hash(order_id);
    for (std::size_t probe = 0; probe < OrderCapacity; ++probe) {
      TrackedOrder &entry = orders_[(start + probe) & ORDER_MASK];
      if (entry.occupied && entry.order_id == order_id) {
        return &entry;
      }
      if (!entry.occupied && !entry.tombstone) {
        return nullptr;
      }
    }
    return nullptr;
  }

  [[nodiscard]] TrackedOrder *insert_order(core::OrderId order_id) noexcept {
    const std::size_t start = order_hash(order_id);
    TrackedOrder *target = nullptr;
    for (std::size_t probe = 0; probe < OrderCapacity; ++probe) {
      TrackedOrder &entry = orders_[(start + probe) & ORDER_MASK];
      if (entry.occupied) {
        if (entry.order_id == order_id) {
          return &entry;
        }
        continue;
      }
      if (target == nullptr) {
        target = &entry;
      }
      if (!entry.tombstone) {
        break;
      }
    }
    if (target == nullptr) {
      return nullptr;
    }
    target->occupied = true;
    target->tombstone = false;
    target->order_id = order_id;
    ++tracked_count_;
    return target;
  }

  void erase_order(TrackedOrder *entry) noexcept {
    entry->occupied = false;
    entry->tombstone = true;
    --tracked_count_;
  }

  // ---------------------------------------------------- event translation

  void on_rested(const matching::OrderRested &rested) noexcept {
    const std::size_t symbol = find_symbol(rested.symbol);
    if (symbol == INVALID_SYMBOL) {
      return;
    }

    TrackedOrder *entry = find_order(rested.order_id);
    std::int64_t delta = static_cast<std::int64_t>(rested.qty);
    if (entry != nullptr) {
      // Iceberg replenishment re-rests the same order id with a new display
      // quantity at the same price.
      delta -= static_cast<std::int64_t>(entry->qty);
      if (entry->price != rested.price || entry->side != rested.side) {
        apply_level_delta(entry->symbol_index, entry->side, entry->price,
                          -static_cast<std::int64_t>(entry->qty));
        delta = static_cast<std::int64_t>(rested.qty);
      }
    } else {
      entry = insert_order(rested.order_id);
      if (entry == nullptr) {
        return;
      }
    }

    entry->symbol_index = static_cast<std::uint16_t>(symbol);
    entry->side = rested.side;
    entry->price = rested.price;
    entry->qty = rested.qty;
    apply_level_delta(symbol, rested.side, rested.price, delta);
  }

  void on_passive_fill(core::OrderId order_id, core::Quantity filled) noexcept {
    TrackedOrder *entry = find_order(order_id);
    if (entry == nullptr) {
      return; // aggressor summary, not part of the visible book
    }
    const core::Quantity removed = std::min(filled, entry->qty);
    entry->qty -= removed;
    apply_level_delta(entry->symbol_index, entry->side, entry->price,
                      -static_cast<std::int64_t>(removed));
  }

  void on_order_gone(core::OrderId order_id) noexcept {
    TrackedOrder *entry = find_order(order_id);
    if (entry == nullptr) {
      return;
    }
    apply_level_delta(entry->symbol_index, entry->side, entry->price,
                      -static_cast<std::int64_t>(entry->qty));
    erase_order(entry);
  }

  void on_reduced(core::OrderId order_id, core::Quantity new_qty) noexcept {
    TrackedOrder *entry = find_order(order_id);
    if (entry == nullptr) {
      return;
    }
    const std::int64_t delta = static_cast<std::int64_t>(new_qty) -
                               static_cast<std::int64_t>(entry->qty);
    entry->qty = new_qty;
    apply_level_delta(entry->symbol_index, entry->side, entry->price, delta);
  }

  void on_trade(const matching::Trade &trade) noexcept {
    const std::size_t symbol = find_symbol(trade.symbol);
    if (symbol == INVALID_SYMBOL) {
      return;
    }
    Book &book = books_[symbol];
    book.last_trade_price = trade.price;
    book.last_trade_qty = trade.qty;
    ++book.trade_count;
    book.traded_volume += trade.qty;

    if (replay_mode_) {
      return;
    }

    // The resting side is the one we track; the other side was the aggressor.
    const bool buy_was_resting = find_order(trade.buy_order_id) != nullptr;
    protocol::TradeMsg msg{
        .header = protocol::make_header<protocol::TradeMsg>(protocol::MSG_TRADE),
        .symbol = {},
        .aggressor_side = buy_was_resting ? protocol::MD_SIDE_SELL
                                          : protocol::MD_SIDE_BUY,
        .price = trade.price,
        .qty = trade.qty,
        .match_id = trade.match_id,
    };
    std::memcpy(msg.symbol, trade.symbol.data(), trade.symbol.size());
    append_incremental(&msg, sizeof(msg));
  }

  void apply_level_delta(std::size_t symbol, core::Side side, core::Price price,
                         std::int64_t delta) noexcept {
    if (delta == 0 || symbol >= symbol_count_) {
      return;
    }
    Book &book = books_[symbol];
    const core::Quantity level_qty = side == core::Side::BUY
                                         ? book.bids.add(price, delta)
                                         : book.asks.add(price, delta);
    if (replay_mode_) {
      return;
    }

    protocol::LevelUpdateMsg msg{
        .header = protocol::make_header<protocol::LevelUpdateMsg>(
            protocol::MSG_LEVEL_UPDATE),
        .symbol = {},
        .side = side == core::Side::BUY ? protocol::MD_SIDE_BUY
                                        : protocol::MD_SIDE_SELL,
        .price = price,
        .qty = level_qty,
    };
    std::memcpy(msg.symbol, book.symbol.data(), book.symbol.size());
    append_incremental(&msg, sizeof(msg));
  }

  // ------------------------------------------------------- incremental

  void append_incremental(const void *message, std::size_t length) noexcept {
    const std::uint64_t seq = ++sequence_;
    stats_.last_sequence.store(seq, std::memory_order_relaxed);

    RetransmitSlot &slot = retransmit_ring_[seq & RETRANSMIT_MASK];
    slot.sequence = seq;
    slot.length = static_cast<std::uint8_t>(length);
    std::memcpy(slot.bytes.data(), message, length);

    if (!incremental_.fits(length)) {
      flush();
    }
    if (incremental_.count == 0) {
      incremental_.first_sequence = seq;
      incremental_.channel = protocol::CHANNEL_INCREMENTAL;
    }
    incremental_.append(message, length);
  }

  void send_incremental(PacketBuilder &packet) noexcept {
    const core::Timestamp now = core::steady_timestamp_now();
    const std::size_t size = packet.finalize(now);
    if (multicast_enabled_) {
      send_packet(packet.buffer.data(), size, multicast_incremental_);
    }
    for (Subscriber &subscriber : subscribers_) {
      if (subscriber.active &&
          (subscriber.channels & protocol::SUBSCRIBE_INCREMENTAL) != 0U) {
        send_packet(packet.buffer.data(), size, subscriber.address);
      }
    }
    stats_.messages_sent.fetch_add(packet.count, std::memory_order_relaxed);
    last_incremental_send_ns_ = now;
  }

  void send_heartbeat() noexcept {
    PacketBuilder &packet = scratch_;
    packet.reset();
    packet.channel = protocol::CHANNEL_INCREMENTAL;
    packet.first_sequence = sequence_ + 1U;
    send_incremental(packet);
  }

  // ------------------------------------------------------------ snapshot

  void publish_snapshot(const sockaddr_in *target) noexcept {
    ++snapshot_id_;
    PacketBuilder &packet = scratch_;
    packet.reset();
    packet.channel = protocol::CHANNEL_SNAPSHOT;
    packet.first_sequence = sequence_;

    protocol::SnapshotBeginMsg begin{
        .header = protocol::make_header<protocol::SnapshotBeginMsg>(
            protocol::MSG_SNAPSHOT_BEGIN),
        .snapshot_id = snapshot_id_,
        .last_sequence = sequence_,
        .symbol_count = static_cast<std::uint16_t>(symbol_count_),
    };
    packet.append(&begin, sizeof(begin));

    std::array<std::uint8_t, protocol::MAX_SNAPSHOT_SYMBOL_BYTES> scratch{};
    for (std::size_t index = 0; index < symbol_count_; ++index) {
      const std::size_t length = encode_snapshot_symbol(books_[index], scratch);
      if (!packet.fits(length)) {
        send_snapshot_packet(packet, target);
        packet.reset();
        packet.channel = protocol::CHANNEL_SNAPSHOT;
        packet.first_sequence = sequence_;
      }
      packet.append(scratch.data(), length);
    }

    protocol::SnapshotEndMsg end{
        .header = protocol::make_header<protocol::SnapshotEndMsg>(
            protocol::MSG_SNAPSHOT_END),
        .snapshot_id = snapshot_id_,
        .last_sequence = sequence_,
    };
    if (!packet.fits(sizeof(end))) {
      send_snapshot_packet(packet, target);
      packet.reset();
      packet.channel = protocol::CHANNEL_SNAPSHOT;
      packet.first_sequence = sequence_;
    }
    packet.append(&end, sizeof(end));
    send_snapshot_packet(packet, target);
    stats_.snapshots_sent.fetch_add(1, std::memory_order_relaxed);
  }

  [[nodiscard]] std::size_t encode_snapshot_symbol(
      const Book &book,
      std::array<std::uint8_t, protocol::MAX_SNAPSHOT_SYMBOL_BYTES> &out)
      const noexcept {
    const std::size_t depth =
        std::min(config_.snapshot_depth, protocol::MAX_SNAPSHOT_LEVELS_PER_SIDE);
    const std::size_t bid_levels = std::min(depth, book.bids.depth());
    const std::size_t ask_levels = std::min(depth, book.asks.depth());
    const std::size_t total =
        sizeof(protocol::SnapshotSymbolMsg) +
        (bid_levels + ask_levels) * sizeof(protocol::SnapshotLevel);

    protocol::SnapshotSymbolMsg msg{
        .header = {.length = static_cast<std::uint16_t>(total),
                   .msg_type = protocol::MSG_SNAPSHOT_SYMBOL},
        .symbol = {},
        .status = book.status,
        .reference_price = book.reference_price,
        .tick_size = book.tick_size,
        .lot_size = book.lot_size,
        .last_trade_price = book.last_trade_price,
        .last_trade_qty = book.last_trade_qty,
        .bid_levels = static_cast<std::uint8_t>(bid_levels),
        .ask_levels = static_cast<std::uint8_t>(ask_levels),
    };
    std::memcpy(msg.symbol, book.symbol.data(), book.symbol.size());
    std::memcpy(out.data(), &msg, sizeof(msg));

    std::size_t offset = sizeof(msg);
    for (std::size_t index = 0; index < bid_levels; ++index) {
      const protocol::SnapshotLevel level{.price = book.bids.at(index).price,
                                          .qty = book.bids.at(index).qty};
      std::memcpy(out.data() + offset, &level, sizeof(level));
      offset += sizeof(level);
    }
    for (std::size_t index = 0; index < ask_levels; ++index) {
      const protocol::SnapshotLevel level{.price = book.asks.at(index).price,
                                          .qty = book.asks.at(index).qty};
      std::memcpy(out.data() + offset, &level, sizeof(level));
      offset += sizeof(level);
    }
    return total;
  }

  void send_snapshot_packet(PacketBuilder &packet,
                            const sockaddr_in *target) noexcept {
    const std::size_t size = packet.finalize(core::steady_timestamp_now());
    if (target != nullptr) {
      send_packet(packet.buffer.data(), size, *target);
      return;
    }
    if (multicast_enabled_) {
      send_packet(packet.buffer.data(), size, multicast_snapshot_);
    }
    for (Subscriber &subscriber : subscribers_) {
      if (subscriber.active &&
          (subscriber.channels & protocol::SUBSCRIBE_SNAPSHOT) != 0U) {
        send_packet(packet.buffer.data(), size, subscriber.address);
      }
    }
  }

  // ------------------------------------------------------------ requests

  void service_requests(core::Timestamp now) noexcept {
    std::array<std::uint8_t, 512> buffer{};
    for (int iteration = 0; iteration < 256; ++iteration) {
      sockaddr_in from{};
      const net::ByteCount received =
          net::recv_from(fd_, buffer.data(), buffer.size(), from);
      if (received < static_cast<net::ByteCount>(sizeof(protocol::MessageHeader))) {
        return;
      }
      const auto header = protocol::decode<protocol::MessageHeader>(buffer.data());
      if (header.length > received) {
        continue;
      }
      switch (header.msg_type) {
      case protocol::MSG_SUBSCRIBE:
        if (header.length >= sizeof(protocol::SubscribeMsg)) {
          const auto msg = protocol::decode<protocol::SubscribeMsg>(buffer.data());
          on_subscribe(from, msg.channels, now);
        }
        break;
      case protocol::MSG_UNSUBSCRIBE:
        on_unsubscribe(from);
        break;
      case protocol::MSG_SNAPSHOT_REQUEST:
        flush();
        publish_snapshot(&from);
        break;
      case protocol::MSG_RETRANSMIT_REQUEST:
        if (header.length >= sizeof(protocol::RetransmitRequestMsg)) {
          const auto msg =
              protocol::decode<protocol::RetransmitRequestMsg>(buffer.data());
          on_retransmit_request(from, msg.first_sequence, msg.count);
        }
        break;
      default:
        break;
      }
    }
  }

  void on_subscribe(const sockaddr_in &from, std::uint8_t channels,
                    core::Timestamp now) noexcept {
    Subscriber *free_slot = nullptr;
    for (Subscriber &subscriber : subscribers_) {
      if (subscriber.active && net::same_endpoint(subscriber.address, from)) {
        subscriber.last_seen_ns = now;
        subscriber.channels = channels;
        return;
      }
      if (!subscriber.active && free_slot == nullptr) {
        free_slot = &subscriber;
      }
    }
    if (free_slot == nullptr) {
      return;
    }
    free_slot->active = true;
    free_slot->address = from;
    free_slot->channels = channels;
    free_slot->last_seen_ns = now;
    stats_.subscribers.fetch_add(1, std::memory_order_relaxed);

    // A fresh subscriber gets an immediate private snapshot so it can start
    // applying incrementals right away.
    flush();
    publish_snapshot(&from);
  }

  void on_unsubscribe(const sockaddr_in &from) noexcept {
    for (Subscriber &subscriber : subscribers_) {
      if (subscriber.active && net::same_endpoint(subscriber.address, from)) {
        subscriber.active = false;
        stats_.subscribers.fetch_sub(1, std::memory_order_relaxed);
        return;
      }
    }
  }

  void expire_subscribers(core::Timestamp now) noexcept {
    for (Subscriber &subscriber : subscribers_) {
      if (subscriber.active &&
          now - subscriber.last_seen_ns > config_.subscriber_timeout_ns) {
        subscriber.active = false;
        stats_.subscribers.fetch_sub(1, std::memory_order_relaxed);
      }
    }
  }

  [[nodiscard]] std::size_t subscriber_count_for(std::uint8_t channel) const noexcept {
    std::size_t count = 0;
    for (const Subscriber &subscriber : subscribers_) {
      if (subscriber.active && (subscriber.channels & channel) != 0U) {
        ++count;
      }
    }
    return count;
  }

  void on_retransmit_request(const sockaddr_in &from, std::uint64_t first,
                             std::uint32_t count) noexcept {
    stats_.retransmit_requests.fetch_add(1, std::memory_order_relaxed);
    flush();

    const std::uint64_t newest = sequence_;
    const std::uint64_t oldest =
        newest > RetransmitCapacity ? newest - RetransmitCapacity + 1U : 1U;

    if (count == 0 || first == 0 || first < oldest || first > newest) {
      send_retransmit_reject(from, first, oldest, newest);
      return;
    }

    std::uint64_t last = first + std::min<std::uint64_t>(
                                     count, MAX_RETRANSMIT_PER_REQUEST) - 1U;
    if (last > newest) {
      last = newest;
    }

    PacketBuilder &packet = scratch_;
    packet.reset();
    packet.channel = protocol::CHANNEL_RETRANSMIT;
    for (std::uint64_t seq = first; seq <= last; ++seq) {
      const RetransmitSlot &slot = retransmit_ring_[seq & RETRANSMIT_MASK];
      if (slot.sequence != seq) {
        break;
      }
      if (!packet.fits(slot.length)) {
        const std::size_t size = packet.finalize(core::steady_timestamp_now());
        send_packet(packet.buffer.data(), size, from);
        packet.reset();
        packet.channel = protocol::CHANNEL_RETRANSMIT;
      }
      if (packet.count == 0) {
        packet.first_sequence = seq;
      }
      packet.append(slot.bytes.data(), slot.length);
    }
    if (packet.count > 0) {
      const std::size_t size = packet.finalize(core::steady_timestamp_now());
      send_packet(packet.buffer.data(), size, from);
    }
  }

  void send_retransmit_reject(const sockaddr_in &from, std::uint64_t requested,
                              std::uint64_t oldest, std::uint64_t newest) noexcept {
    stats_.retransmit_rejects.fetch_add(1, std::memory_order_relaxed);
    PacketBuilder &packet = scratch_;
    packet.reset();
    packet.channel = protocol::CHANNEL_RETRANSMIT;
    packet.first_sequence = 0;
    protocol::RetransmitRejectMsg msg{
        .header = protocol::make_header<protocol::RetransmitRejectMsg>(
            protocol::MSG_RETRANSMIT_REJECT),
        .requested_first = requested,
        .oldest_available = oldest,
        .newest_available = newest,
    };
    packet.append(&msg, sizeof(msg));
    const std::size_t size = packet.finalize(core::steady_timestamp_now());
    send_packet(packet.buffer.data(), size, from);
  }

  // --------------------------------------------------------------- send

  void send_packet(const std::uint8_t *data, std::size_t size,
                   const sockaddr_in &to) noexcept {
    const net::ByteCount sent = net::send_to(fd_, data, size, to);
    if (sent < 0) {
      stats_.send_errors.fetch_add(1, std::memory_order_relaxed);
      return;
    }
    stats_.packets_sent.fetch_add(1, std::memory_order_relaxed);
    stats_.bytes_sent.fetch_add(static_cast<std::uint64_t>(sent),
                                std::memory_order_relaxed);
  }

  PublisherConfig config_{};
  int fd_{-1};
  bool multicast_enabled_{false};
  bool replay_mode_{false};
  sockaddr_in multicast_incremental_{};
  sockaddr_in multicast_snapshot_{};

  std::unique_ptr<Book[]> books_;
  std::size_t symbol_count_{0};
  std::array<std::size_t, SYMBOL_SLOTS> symbol_slots_{};

  std::unique_ptr<TrackedOrder[]> orders_;
  std::size_t tracked_count_{0};

  std::unique_ptr<RetransmitSlot[]> retransmit_ring_;
  std::uint64_t sequence_{0};
  std::uint64_t snapshot_id_{0};

  PacketBuilder incremental_{};
  PacketBuilder scratch_{};

  std::array<Subscriber, MaxSubscribers> subscribers_{};

  core::Timestamp last_incremental_send_ns_{0};
  core::Timestamp last_snapshot_ns_{0};

  PublisherStats stats_{};
};

} // namespace exchange::marketdata
