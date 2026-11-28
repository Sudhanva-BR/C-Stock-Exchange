#pragma once

// Position and P&L bookkeeping shared by the terminal and the bot.
// Average-cost method, integer arithmetic in PRICE_SCALE units.

#include <array>
#include <cstddef>
#include <cstdint>
#include <cstdio>

#include "core/types.h"

namespace exchange::client {

struct Position {
  core::Symbol symbol{};
  std::int64_t qty{0};         // signed net position
  std::int64_t cost_basis{0};  // |qty| * average price (PRICE_SCALE units)
  std::int64_t realized{0};    // PRICE_SCALE units
  std::uint64_t fills{0};
  std::uint64_t volume{0};
  bool used{false};

  [[nodiscard]] std::int64_t average_price() const noexcept {
    const std::int64_t size = qty < 0 ? -qty : qty;
    return size == 0 ? 0 : cost_basis / size;
  }

  [[nodiscard]] std::int64_t unrealized(core::Price mark) const noexcept {
    if (qty == 0 || mark <= 0) {
      return 0;
    }
    return (mark - average_price()) * qty;
  }

  void apply_fill(core::Side side, core::Price price, core::Quantity quantity) noexcept {
    std::int64_t remaining = static_cast<std::int64_t>(quantity);
    ++fills;
    volume += quantity;

    const bool buying = side == core::Side::BUY;
    // Close an opposite position first.
    if ((buying && qty < 0) || (!buying && qty > 0)) {
      const std::int64_t open = qty < 0 ? -qty : qty;
      const std::int64_t closing = remaining < open ? remaining : open;
      const std::int64_t average = cost_basis / open;
      realized += buying ? (average - price) * closing : (price - average) * closing;
      cost_basis -= average * closing;
      qty += buying ? closing : -closing;
      remaining -= closing;
      if (qty == 0) {
        cost_basis = 0;
      }
    }
    if (remaining > 0) {
      cost_basis += price * remaining;
      qty += buying ? remaining : -remaining;
    }
  }
};

template <std::size_t MaxSymbols = 64> class Portfolio {
public:
  [[nodiscard]] Position *find(const core::Symbol &symbol) noexcept {
    for (std::size_t index = 0; index < count_; ++index) {
      if (positions_[index].symbol == symbol) {
        return &positions_[index];
      }
    }
    return nullptr;
  }

  [[nodiscard]] Position *find_or_add(const core::Symbol &symbol) noexcept {
    Position *existing = find(symbol);
    if (existing != nullptr) {
      return existing;
    }
    if (count_ == MaxSymbols) {
      return nullptr;
    }
    Position &position = positions_[count_++];
    position = Position{};
    position.symbol = symbol;
    position.used = true;
    return &position;
  }

  [[nodiscard]] std::size_t size() const noexcept { return count_; }

  [[nodiscard]] const Position &at(std::size_t index) const noexcept {
    return positions_[index];
  }

private:
  std::array<Position, MaxSymbols> positions_{};
  std::size_t count_{0};
};

// Formats a PRICE_SCALE fixed-point price with 2 decimals (4 when needed).
inline void format_price(core::Price price, char *out, std::size_t capacity) noexcept {
  const bool negative = price < 0;
  const std::int64_t magnitude = negative ? -price : price;
  const std::int64_t whole = magnitude / core::PRICE_SCALE;
  const std::int64_t fraction = magnitude % core::PRICE_SCALE;
  if (fraction % 100 == 0) {
    std::snprintf(out, capacity, "%s%lld.%02lld", negative ? "-" : "",
                  static_cast<long long>(whole),
                  static_cast<long long>(fraction / 100));
  } else {
    std::snprintf(out, capacity, "%s%lld.%04lld", negative ? "-" : "",
                  static_cast<long long>(whole),
                  static_cast<long long>(fraction));
  }
}

} // namespace exchange::client
