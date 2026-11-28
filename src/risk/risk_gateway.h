#pragma once

// Pre-trade risk gateway: the box between the TCP gateway and the sequencer.
//
//   gateway ──▶ risk ──▶ sequencer ──▶ matching engine
//                 │
//                 └──▶ RiskRejectQueue ──▶ gateway (reject back to the client)
//
// Every check runs on the engine thread with a handful of array lookups and no
// heap allocation. All tables are sized once at start-up.
//
// Checks performed on every inbound request:
//   * exchange-wide kill switch (halt) and per-participant kill switch
//   * instrument exists and is not halted
//   * price collar around the reference price (last trade, else opening ref)
//   * tick size / lot size
//   * maximum order quantity and notional
//   * maximum open orders and net position per participant
//   * per-participant message rate limit
//   * cancel / modify requests must come from the order's owner
//
// Post-trade bookkeeping (fed with the matching engine's events) maintains
// order ownership, open-order counts, positions and the reference price.

#include <array>
#include <atomic>
#include <cstddef>
#include <cstdint>
#include <cstring>
#include <limits>
#include <memory>
#include <span>
#include <type_traits>

#include "core/spsc_queue.h"
#include "core/types.h"
#include "matching/events.h"
#include "matching/matching_engine.h"

namespace exchange::risk {

inline constexpr std::size_t DEFAULT_RISK_REJECT_QUEUE_CAPACITY = 16'384;

enum class RiskRejectReason : std::uint16_t {
  NONE = 0,
  EXCHANGE_HALTED = 1,
  PARTICIPANT_KILLED = 2,
  UNKNOWN_PARTICIPANT = 3,
  UNKNOWN_SYMBOL = 4,
  SYMBOL_HALTED = 5,
  PRICE_OUTSIDE_COLLAR = 6,
  INVALID_TICK = 7,
  INVALID_LOT = 8,
  ORDER_QTY_TOO_LARGE = 9,
  NOTIONAL_TOO_LARGE = 10,
  TOO_MANY_OPEN_ORDERS = 11,
  POSITION_LIMIT = 12,
  MESSAGE_RATE_EXCEEDED = 13,
  NOT_ORDER_OWNER = 14,
  ORDER_TRACKING_FULL = 15,
  INVALID_REQUEST = 16,
  UNKNOWN_ORDER = 17,
  ICEBERG_DISPLAY_TOO_SMALL = 18,
};

inline constexpr std::size_t RISK_REJECT_REASON_COUNT = 19;

// An iceberg may replenish at most this many times; each replenishment costs
// the matching engine a trade + fill + rest event out of a fixed buffer.
inline constexpr core::Quantity MAX_ICEBERG_SLICES = 100;

[[nodiscard]] constexpr const char *
reject_reason_name(RiskRejectReason reason) noexcept {
  switch (reason) {
  case RiskRejectReason::NONE:
    return "NONE";
  case RiskRejectReason::EXCHANGE_HALTED:
    return "EXCHANGE_HALTED";
  case RiskRejectReason::PARTICIPANT_KILLED:
    return "PARTICIPANT_KILLED";
  case RiskRejectReason::UNKNOWN_PARTICIPANT:
    return "UNKNOWN_PARTICIPANT";
  case RiskRejectReason::UNKNOWN_SYMBOL:
    return "UNKNOWN_SYMBOL";
  case RiskRejectReason::SYMBOL_HALTED:
    return "SYMBOL_HALTED";
  case RiskRejectReason::PRICE_OUTSIDE_COLLAR:
    return "PRICE_OUTSIDE_COLLAR";
  case RiskRejectReason::INVALID_TICK:
    return "INVALID_TICK";
  case RiskRejectReason::INVALID_LOT:
    return "INVALID_LOT";
  case RiskRejectReason::ORDER_QTY_TOO_LARGE:
    return "ORDER_QTY_TOO_LARGE";
  case RiskRejectReason::NOTIONAL_TOO_LARGE:
    return "NOTIONAL_TOO_LARGE";
  case RiskRejectReason::TOO_MANY_OPEN_ORDERS:
    return "TOO_MANY_OPEN_ORDERS";
  case RiskRejectReason::POSITION_LIMIT:
    return "POSITION_LIMIT";
  case RiskRejectReason::MESSAGE_RATE_EXCEEDED:
    return "MESSAGE_RATE_EXCEEDED";
  case RiskRejectReason::NOT_ORDER_OWNER:
    return "NOT_ORDER_OWNER";
  case RiskRejectReason::ORDER_TRACKING_FULL:
    return "ORDER_TRACKING_FULL";
  case RiskRejectReason::INVALID_REQUEST:
    return "INVALID_REQUEST";
  case RiskRejectReason::UNKNOWN_ORDER:
    return "UNKNOWN_ORDER";
  case RiskRejectReason::ICEBERG_DISPLAY_TOO_SMALL:
    return "ICEBERG_DISPLAY_TOO_SMALL";
  }
  return "UNKNOWN";
}

struct RejectedOrder {
  matching::InboundOrder order{};
  RiskRejectReason reason{RiskRejectReason::NONE};
};

static_assert(std::is_trivially_copyable_v<RiskRejectReason>);
static_assert(std::is_trivially_copyable_v<RejectedOrder>);

using RiskRejectQueue =
    core::SPSCQueue<RejectedOrder, DEFAULT_RISK_REJECT_QUEUE_CAPACITY>;

struct RiskLimits {
  // Width of the price collar on each side of the reference price, in basis
  // points (1'000 = 10%). 0 disables the collar.
  std::uint32_t collar_bps{1'000};
  core::Quantity max_order_qty{100'000};
  // Price is scaled by core::PRICE_SCALE, so notional = price * qty keeps the
  // same scale. 1'000'000'000 * PRICE_SCALE == $1bn.
  std::int64_t max_order_notional{1'000'000'000LL * core::PRICE_SCALE};
  std::int64_t max_position{1'000'000};
  std::uint32_t max_open_orders{10'000};
  std::uint32_t max_messages_per_second{20'000};
};

struct Instrument {
  core::Symbol symbol{};
  core::Price reference_price{0};
  core::Price tick_size{1};
  core::Quantity lot_size{1};
  core::Price last_trade_price{0};
  bool halted{false};
  bool active{false};
};

struct ParticipantState {
  std::uint32_t open_orders{0};
  std::uint32_t window_messages{0};
  core::Timestamp window_start_ns{0};
  std::uint64_t accepted{0};
  std::uint64_t rejected{0};
  std::uint64_t trades{0};
};

struct OrderTrack {
  core::OrderId order_id{0};
  core::ParticipantId participant_id{0};
  core::Quantity qty{0};
  std::uint16_t symbol_index{0};
  core::Side side{core::Side::BUY};
  bool occupied{false};
  bool tombstone{false};
};

static_assert(std::is_trivially_copyable_v<OrderTrack>);

template <std::size_t MaxParticipants = 4'096, std::size_t MaxSymbols = 64,
          std::size_t OrderTrackCapacity = 1'048'576>
class RiskGateway {
  static_assert((OrderTrackCapacity & (OrderTrackCapacity - 1U)) == 0U,
                "Order tracking capacity must be a power of two.");
  static_assert(MaxSymbols <= std::numeric_limits<std::uint16_t>::max());

public:
  static constexpr std::size_t INVALID_SYMBOL = static_cast<std::size_t>(-1);

  explicit RiskGateway(RiskLimits limits = {})
      : limits_(limits),
        participants_(std::make_unique<ParticipantState[]>(MaxParticipants)),
        positions_(std::make_unique<std::int64_t[]>(MaxParticipants *
                                                    MaxSymbols)),
        tracks_(std::make_unique<OrderTrack[]>(OrderTrackCapacity)) {
    for (auto &flag : participant_killed_) {
      flag.store(false, std::memory_order_relaxed);
    }
    for (auto &count : reject_counts_) {
      count = 0;
    }
  }

  RiskGateway(const RiskGateway &) = delete;
  RiskGateway &operator=(const RiskGateway &) = delete;
  RiskGateway(RiskGateway &&) = delete;
  RiskGateway &operator=(RiskGateway &&) = delete;

  // ---------------------------------------------------------------- setup

  [[nodiscard]] bool add_instrument(const core::Symbol &symbol,
                                    core::Price reference_price,
                                    core::Price tick_size = 1,
                                    core::Quantity lot_size = 1) noexcept {
    if (instrument_count_ == MaxSymbols || tick_size <= 0 || lot_size == 0) {
      return false;
    }
    if (symbol_index(symbol) != INVALID_SYMBOL) {
      return false;
    }
    Instrument &instrument = instruments_[instrument_count_++];
    instrument.symbol = symbol;
    instrument.reference_price = reference_price;
    instrument.tick_size = tick_size;
    instrument.lot_size = lot_size;
    instrument.last_trade_price = 0;
    instrument.halted = false;
    instrument.active = true;
    return true;
  }

  [[nodiscard]] std::size_t
  symbol_index(const core::Symbol &symbol) const noexcept {
    for (std::size_t index = 0; index < instrument_count_; ++index) {
      if (instruments_[index].symbol == symbol) {
        return index;
      }
    }
    return INVALID_SYMBOL;
  }

  [[nodiscard]] std::size_t instrument_count() const noexcept {
    return instrument_count_;
  }

  [[nodiscard]] const Instrument &instrument(std::size_t index) const noexcept {
    return instruments_[index];
  }

  [[nodiscard]] const RiskLimits &limits() const noexcept { return limits_; }

  void set_limits(const RiskLimits &limits) noexcept { limits_ = limits; }

  void set_collar_bps(std::uint32_t collar_bps) noexcept {
    limits_.collar_bps = collar_bps;
  }

  // ---------------------------------------------------------- kill switch

  void halt_exchange() noexcept {
    exchange_halted_.store(true, std::memory_order_release);
  }

  void resume_exchange() noexcept {
    exchange_halted_.store(false, std::memory_order_release);
  }

  [[nodiscard]] bool exchange_halted() const noexcept {
    return exchange_halted_.load(std::memory_order_acquire);
  }

  bool kill_participant(core::ParticipantId participant_id) noexcept {
    if (participant_id >= MaxParticipants) {
      return false;
    }
    participant_killed_[participant_id].store(true, std::memory_order_release);
    return true;
  }

  bool revive_participant(core::ParticipantId participant_id) noexcept {
    if (participant_id >= MaxParticipants) {
      return false;
    }
    participant_killed_[participant_id].store(false, std::memory_order_release);
    return true;
  }

  [[nodiscard]] bool
  participant_killed(core::ParticipantId participant_id) const noexcept {
    return participant_id < MaxParticipants &&
           participant_killed_[participant_id].load(std::memory_order_acquire);
  }

  bool halt_symbol(const core::Symbol &symbol, bool halted) noexcept {
    const std::size_t index = symbol_index(symbol);
    if (index == INVALID_SYMBOL) {
      return false;
    }
    instruments_[index].halted = halted;
    return true;
  }

  // ------------------------------------------------------------ pre-trade

  // Returns NONE when the request may proceed to the sequencer.
  [[nodiscard]] RiskRejectReason check(const matching::InboundOrder &order,
                                       core::Timestamp now_ns) noexcept {
    const RiskRejectReason reason = evaluate(order, now_ns);
    if (reason != RiskRejectReason::NONE) {
      ++reject_counts_[static_cast<std::size_t>(reason)];
      if (order.participant_id < MaxParticipants) {
        ++participants_[order.participant_id].rejected;
      }
    } else if (order.participant_id < MaxParticipants) {
      ++participants_[order.participant_id].accepted;
    }
    return reason;
  }

  // ----------------------------------------------------------- post-trade

  // Feeds the matching engine's events back so ownership, open orders,
  // positions and reference prices stay current. `cause` is the request that
  // produced the events.
  void on_events(const matching::InboundOrder &cause,
                 std::span<const matching::Event> events) noexcept {
    const std::size_t cause_symbol = symbol_index(cause.symbol);

    for (const matching::Event &event : events) {
      switch (event.type) {
      case matching::EventType::ORDER_ACCEPTED: {
        const auto &accepted = event.payload.order_accepted;
        if (cause.action == matching::RequestAction::ADD ||
            cause.action == matching::RequestAction::MODIFY) {
          track_order(accepted.order_id, cause.participant_id, cause_symbol,
                      accepted.side, accepted.qty);
        }
        break;
      }
      case matching::EventType::ORDER_FILLED:
        untrack_order(event.payload.order_filled.order_id);
        break;
      case matching::EventType::ORDER_CANCELED:
        untrack_order(event.payload.order_canceled.order_id);
        break;
      case matching::EventType::ORDER_PARTIALLY_FILLED: {
        const auto &fill = event.payload.order_partially_filled;
        OrderTrack *track = find_track(fill.order_id);
        if (track != nullptr) {
          track->qty = fill.remaining_qty;
        }
        break;
      }
      case matching::EventType::ORDER_REDUCED: {
        const auto &reduced = event.payload.order_reduced;
        OrderTrack *track = find_track(reduced.order_id);
        if (track != nullptr) {
          track->qty = reduced.new_qty;
        }
        break;
      }
      case matching::EventType::TRADE:
        on_trade(event.payload.trade);
        break;
      case matching::EventType::ORDER_RESTED:
      case matching::EventType::ORDER_REJECTED:
        break;
      }
    }
  }

  // --------------------------------------------------------- introspection

  [[nodiscard]] const ParticipantState *
  participant(core::ParticipantId participant_id) const noexcept {
    return participant_id < MaxParticipants ? &participants_[participant_id]
                                            : nullptr;
  }

  [[nodiscard]] std::int64_t position(core::ParticipantId participant_id,
                                      std::size_t symbol_index) const noexcept {
    if (participant_id >= MaxParticipants || symbol_index >= MaxSymbols) {
      return 0;
    }
    return positions_[participant_id * MaxSymbols + symbol_index];
  }

  [[nodiscard]] std::uint64_t
  reject_count(RiskRejectReason reason) const noexcept {
    return reject_counts_[static_cast<std::size_t>(reason)];
  }

  [[nodiscard]] std::size_t tracked_orders() const noexcept {
    return tracked_count_;
  }

  [[nodiscard]] const OrderTrack *
  find_order(core::OrderId order_id) const noexcept {
    return const_cast<RiskGateway *>(this)->find_track(order_id);
  }

  // Invokes `callback(const OrderTrack&)` for each open order owned by the
  // participant. Linear in the table size; used by the kill switch (rare).
  template <typename Callback>
  void for_each_open_order(core::ParticipantId participant_id,
                           Callback &&callback) const {
    for (std::size_t slot = 0; slot < OrderTrackCapacity; ++slot) {
      const OrderTrack &track = tracks_[slot];
      if (track.occupied && track.participant_id == participant_id) {
        callback(track);
      }
    }
  }

  template <typename Callback>
  void for_each_open_order(Callback &&callback) const {
    for (std::size_t slot = 0; slot < OrderTrackCapacity; ++slot) {
      const OrderTrack &track = tracks_[slot];
      if (track.occupied) {
        callback(track);
      }
    }
  }

private:
  static constexpr core::Timestamp RATE_WINDOW_NS = 1'000'000'000ULL;

  [[nodiscard]] static bool has_limit_price(core::OrderType type) noexcept {
    return type == core::OrderType::LIMIT || type == core::OrderType::IOC ||
           type == core::OrderType::FOK || type == core::OrderType::GTC ||
           type == core::OrderType::STOP_LIMIT ||
           type == core::OrderType::ICEBERG ||
           type == core::OrderType::POST_ONLY;
  }

  [[nodiscard]] RiskRejectReason
  evaluate(const matching::InboundOrder &order,
           core::Timestamp now_ns) noexcept {
    if (order.participant_id >= MaxParticipants) {
      return RiskRejectReason::UNKNOWN_PARTICIPANT;
    }

    ParticipantState &participant = participants_[order.participant_id];
    if (!within_rate_limit(participant, now_ns)) {
      return RiskRejectReason::MESSAGE_RATE_EXCEEDED;
    }

    const std::size_t symbol = symbol_index(order.symbol);
    if (symbol == INVALID_SYMBOL) {
      return RiskRejectReason::UNKNOWN_SYMBOL;
    }
    const Instrument &instrument = instruments_[symbol];

    switch (order.action) {
    case matching::RequestAction::CANCEL:
      return check_cancel(order);
    case matching::RequestAction::MODIFY:
      return check_modify(order, participant, instrument);
    case matching::RequestAction::ADD:
      return check_add(order, participant, instrument, symbol);
    }
    return RiskRejectReason::INVALID_REQUEST;
  }

  [[nodiscard]] RiskRejectReason
  check_cancel(const matching::InboundOrder &order) const noexcept {
    // Cancels are always allowed, even during a halt or after a kill: taking
    // liquidity away never adds risk. Only ownership and existence are
    // enforced. Rejecting unknown orders here (instead of letting the book
    // do it) keeps the gateway's request bookkeeping exact when an order was
    // already removed by the kill switch.
    const OrderTrack *track =
        const_cast<RiskGateway *>(this)->find_track(order.order_id);
    if (track == nullptr) {
      return RiskRejectReason::UNKNOWN_ORDER;
    }
    if (track->participant_id != order.participant_id) {
      return RiskRejectReason::NOT_ORDER_OWNER;
    }
    return RiskRejectReason::NONE;
  }

  [[nodiscard]] RiskRejectReason
  check_modify(const matching::InboundOrder &order,
               const ParticipantState &participant,
               const Instrument &instrument) const noexcept {
    (void)participant;
    if (exchange_halted()) {
      return RiskRejectReason::EXCHANGE_HALTED;
    }
    if (participant_killed(order.participant_id)) {
      return RiskRejectReason::PARTICIPANT_KILLED;
    }
    if (instrument.halted) {
      return RiskRejectReason::SYMBOL_HALTED;
    }

    const OrderTrack *track =
        const_cast<RiskGateway *>(this)->find_track(order.order_id);
    if (track == nullptr) {
      return RiskRejectReason::UNKNOWN_ORDER;
    }
    if (track->participant_id != order.participant_id) {
      return RiskRejectReason::NOT_ORDER_OWNER;
    }

    if (order.qty == 0) {
      return RiskRejectReason::INVALID_REQUEST;
    }
    if (order.qty > limits_.max_order_qty) {
      return RiskRejectReason::ORDER_QTY_TOO_LARGE;
    }
    if (order.qty % instrument.lot_size != 0) {
      return RiskRejectReason::INVALID_LOT;
    }
    if (order.price <= 0) {
      return RiskRejectReason::INVALID_REQUEST;
    }
    if (order.price % instrument.tick_size != 0) {
      return RiskRejectReason::INVALID_TICK;
    }
    if (!within_collar(instrument, order.price)) {
      return RiskRejectReason::PRICE_OUTSIDE_COLLAR;
    }
    if (!within_notional(order.price, order.qty)) {
      return RiskRejectReason::NOTIONAL_TOO_LARGE;
    }
    return RiskRejectReason::NONE;
  }

  [[nodiscard]] RiskRejectReason
  check_add(const matching::InboundOrder &order,
            const ParticipantState &participant, const Instrument &instrument,
            std::size_t symbol) const noexcept {
    if (exchange_halted()) {
      return RiskRejectReason::EXCHANGE_HALTED;
    }
    if (participant_killed(order.participant_id)) {
      return RiskRejectReason::PARTICIPANT_KILLED;
    }
    if (instrument.halted) {
      return RiskRejectReason::SYMBOL_HALTED;
    }
    if (order.qty == 0) {
      return RiskRejectReason::INVALID_REQUEST;
    }
    if (order.qty > limits_.max_order_qty) {
      return RiskRejectReason::ORDER_QTY_TOO_LARGE;
    }
    if (order.qty % instrument.lot_size != 0) {
      return RiskRejectReason::INVALID_LOT;
    }

    const bool limit_priced = has_limit_price(order.order_type);
    if (limit_priced) {
      if (order.price <= 0) {
        return RiskRejectReason::INVALID_REQUEST;
      }
      if (order.price % instrument.tick_size != 0) {
        return RiskRejectReason::INVALID_TICK;
      }
      if (!within_collar(instrument, order.price)) {
        return RiskRejectReason::PRICE_OUTSIDE_COLLAR;
      }
    }

    if (order.order_type == core::OrderType::STOP ||
        order.order_type == core::OrderType::STOP_LIMIT) {
      if (order.trigger_price <= 0 ||
          order.trigger_price % instrument.tick_size != 0) {
        return RiskRejectReason::INVALID_TICK;
      }
    }

    if (order.order_type == core::OrderType::ICEBERG) {
      if (order.display_qty == 0 || order.display_qty > order.qty) {
        return RiskRejectReason::INVALID_REQUEST;
      }
      if (order.qty / order.display_qty > MAX_ICEBERG_SLICES) {
        return RiskRejectReason::ICEBERG_DISPLAY_TOO_SMALL;
      }
    }

    const core::Price notional_price =
        limit_priced ? order.price : effective_reference(instrument);
    if (!within_notional(notional_price, order.qty)) {
      return RiskRejectReason::NOTIONAL_TOO_LARGE;
    }

    if (participant.open_orders >= limits_.max_open_orders) {
      return RiskRejectReason::TOO_MANY_OPEN_ORDERS;
    }

    const std::int64_t current =
        positions_[order.participant_id * MaxSymbols + symbol];
    const std::int64_t projected =
        order.side == core::Side::BUY
            ? current + static_cast<std::int64_t>(order.qty)
            : current - static_cast<std::int64_t>(order.qty);
    if (projected > limits_.max_position || -projected > limits_.max_position) {
      return RiskRejectReason::POSITION_LIMIT;
    }

    return RiskRejectReason::NONE;
  }

  [[nodiscard]] bool within_rate_limit(ParticipantState &participant,
                                       core::Timestamp now_ns) noexcept {
    if (limits_.max_messages_per_second == 0) {
      return true;
    }
    if (now_ns - participant.window_start_ns >= RATE_WINDOW_NS) {
      participant.window_start_ns = now_ns;
      participant.window_messages = 0;
    }
    if (participant.window_messages >= limits_.max_messages_per_second) {
      return false;
    }
    ++participant.window_messages;
    return true;
  }

  [[nodiscard]] static core::Price
  effective_reference(const Instrument &instrument) noexcept {
    return instrument.last_trade_price != 0 ? instrument.last_trade_price
                                            : instrument.reference_price;
  }

  [[nodiscard]] bool within_collar(const Instrument &instrument,
                                   core::Price price) const noexcept {
    if (limits_.collar_bps == 0) {
      return true;
    }
    const core::Price reference = effective_reference(instrument);
    if (reference <= 0) {
      return true;
    }
    const core::Price delta = price > reference ? price - reference
                                                : reference - price;
    // delta / reference <= collar_bps / 10'000  (integer form)
    return delta * 10'000 <= reference * static_cast<core::Price>(limits_.collar_bps);
  }

  [[nodiscard]] bool within_notional(core::Price price,
                                     core::Quantity qty) const noexcept {
    if (price <= 0 || qty == 0) {
      return true;
    }
    // price * qty <= max_notional, written without overflow.
    return price <= limits_.max_order_notional / static_cast<std::int64_t>(qty);
  }

  void on_trade(const matching::Trade &trade) noexcept {
    const std::size_t symbol = symbol_index(trade.symbol);
    if (symbol == INVALID_SYMBOL) {
      return;
    }
    instruments_[symbol].last_trade_price = trade.price;

    const OrderTrack *buy = find_track(trade.buy_order_id);
    const OrderTrack *sell = find_track(trade.sell_order_id);
    const std::int64_t qty = static_cast<std::int64_t>(trade.qty);

    if (buy != nullptr && buy->participant_id < MaxParticipants) {
      positions_[buy->participant_id * MaxSymbols + symbol] += qty;
      ++participants_[buy->participant_id].trades;
    }
    if (sell != nullptr && sell->participant_id < MaxParticipants) {
      positions_[sell->participant_id * MaxSymbols + symbol] -= qty;
      ++participants_[sell->participant_id].trades;
    }
  }

  // ------------------------------------------------- order ownership table

  static constexpr std::size_t TRACK_MASK = OrderTrackCapacity - 1U;

  [[nodiscard]] static std::size_t hash(core::OrderId order_id) noexcept {
    const std::uint64_t mixed = order_id * 11400714819323198485ULL;
    return static_cast<std::size_t>(mixed >> 17) & TRACK_MASK;
  }

  [[nodiscard]] OrderTrack *find_track(core::OrderId order_id) noexcept {
    const std::size_t start = hash(order_id);
    for (std::size_t probe = 0; probe < OrderTrackCapacity; ++probe) {
      OrderTrack &track = tracks_[(start + probe) & TRACK_MASK];
      if (track.occupied && track.order_id == order_id) {
        return &track;
      }
      if (!track.occupied && !track.tombstone) {
        return nullptr;
      }
    }
    return nullptr;
  }

  void track_order(core::OrderId order_id, core::ParticipantId participant_id,
                   std::size_t symbol, core::Side side,
                   core::Quantity qty) noexcept {
    const std::size_t start = hash(order_id);
    OrderTrack *target = nullptr;
    for (std::size_t probe = 0; probe < OrderTrackCapacity; ++probe) {
      OrderTrack &track = tracks_[(start + probe) & TRACK_MASK];
      if (track.occupied) {
        if (track.order_id == order_id) {
          target = &track;
          break;
        }
        continue;
      }
      if (target == nullptr) {
        target = &track;
      }
      if (!track.tombstone) {
        break;
      }
    }
    if (target == nullptr) {
      return;
    }
    if (!target->occupied) {
      ++tracked_count_;
      if (participant_id < MaxParticipants) {
        ++participants_[participant_id].open_orders;
      }
    }
    target->occupied = true;
    target->tombstone = false;
    target->order_id = order_id;
    target->participant_id = participant_id;
    target->symbol_index = static_cast<std::uint16_t>(
        symbol == INVALID_SYMBOL ? 0 : symbol);
    target->side = side;
    target->qty = qty;
  }

  void untrack_order(core::OrderId order_id) noexcept {
    OrderTrack *track = find_track(order_id);
    if (track == nullptr) {
      return;
    }
    if (track->participant_id < MaxParticipants &&
        participants_[track->participant_id].open_orders > 0) {
      --participants_[track->participant_id].open_orders;
    }
    track->occupied = false;
    track->tombstone = true;
    --tracked_count_;
  }

  RiskLimits limits_{};
  std::array<Instrument, MaxSymbols> instruments_{};
  std::size_t instrument_count_{0};

  std::unique_ptr<ParticipantState[]> participants_;
  std::unique_ptr<std::int64_t[]> positions_;
  std::unique_ptr<OrderTrack[]> tracks_;
  std::size_t tracked_count_{0};

  std::atomic<bool> exchange_halted_{false};
  std::array<std::atomic<bool>, MaxParticipants> participant_killed_{};

  std::array<std::uint64_t, RISK_REJECT_REASON_COUNT> reject_counts_{};
};

} // namespace exchange::risk
