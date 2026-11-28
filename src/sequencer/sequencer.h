#pragma once

// The sequencer: one global order.
//
// Every request admitted by risk receives the next number from a single
// monotonically increasing counter. The matching engine's books are bound to
// the *same* counter (see OrderBook::bind_sequence), so inbound requests and
// the events they cause interleave in one total order:
//
//     17  NEW_ORDER  (inbound)
//     18  ORDER_ACCEPTED
//     19  TRADE
//     20  ORDER_FILLED
//     21  CANCEL     (inbound)
//     22  ORDER_CANCELED
//
// The sequenced inbound stream is what the journal persists; replaying it in
// order through the deterministic matching engine reproduces every event with
// the same sequence numbers.

#include <cstdint>
#include <type_traits>

#include "core/types.h"
#include "matching/matching_engine.h"

namespace exchange::sequencer {

struct SequencedOrder {
  core::SequenceNumber sequence{0};
  core::Timestamp ingress_ns{0};
  matching::InboundOrder order{};
};

static_assert(std::is_trivially_copyable_v<SequencedOrder>);

class Sequencer {
public:
  Sequencer() = default;

  Sequencer(const Sequencer &) = delete;
  Sequencer &operator=(const Sequencer &) = delete;
  Sequencer(Sequencer &&) = delete;
  Sequencer &operator=(Sequencer &&) = delete;

  // Stamps an admitted request with the next global sequence number.
  [[nodiscard]] SequencedOrder sequence(const matching::InboundOrder &order,
                                        core::Timestamp ingress_ns) noexcept {
    ++inbound_count_;
    return SequencedOrder{
        .sequence = ++sequence_,
        .ingress_ns = ingress_ns,
        .order = order,
    };
  }

  // Allocates a sequence number for an event synthesized outside a book.
  [[nodiscard]] core::SequenceNumber next() noexcept { return ++sequence_; }

  // Shared with every order book so that events draw from the same counter.
  [[nodiscard]] core::SequenceNumber *counter() noexcept { return &sequence_; }

  [[nodiscard]] core::SequenceNumber current() const noexcept {
    return sequence_;
  }

  [[nodiscard]] std::uint64_t inbound_count() const noexcept {
    return inbound_count_;
  }

  // Used by journal replay: positions the counter exactly where it was when
  // the journaled request was originally sequenced.
  void restore(core::SequenceNumber sequence) noexcept {
    sequence_ = sequence;
    ++inbound_count_;
  }

private:
  core::SequenceNumber sequence_{0};
  std::uint64_t inbound_count_{0};
};

} // namespace exchange::sequencer
