#pragma once

// Aggregated price-level ("L2") book kept in flat sorted arrays.
//
// Used in two places:
//   * the market data publisher builds it from matching-engine events
//     (`add` with signed deltas)
//   * feed consumers rebuild it from LEVEL_UPDATE messages (`set`)
//
// Index 0 is always the best level. Insert/remove shift the tail with memmove;
// in practice activity concentrates near the top of book so the shifted span
// is short. No allocation after construction.

#include <algorithm>
#include <array>
#include <cstddef>
#include <cstdint>
#include <cstring>

#include "core/types.h"

namespace exchange::marketdata {

struct L2Level {
  core::Price price{0};
  core::Quantity qty{0};
};

template <std::size_t MaxLevels> class L2Side {
public:
  explicit L2Side(core::Side side = core::Side::BUY) noexcept : side_(side) {}

  void set_side(core::Side side) noexcept { side_ = side; }

  [[nodiscard]] core::Side side() const noexcept { return side_; }

  [[nodiscard]] std::size_t depth() const noexcept { return count_; }

  [[nodiscard]] bool empty() const noexcept { return count_ == 0; }

  [[nodiscard]] const L2Level &at(std::size_t index) const noexcept {
    return levels_[index];
  }

  [[nodiscard]] const L2Level *best() const noexcept {
    return count_ == 0 ? nullptr : &levels_[0];
  }

  [[nodiscard]] core::Quantity qty_at(core::Price price) const noexcept {
    const std::size_t index = lower_bound(price);
    if (index < count_ && levels_[index].price == price) {
      return levels_[index].qty;
    }
    return 0;
  }

  // Sets the aggregate quantity at `price` (0 removes the level). Returns the
  // resulting quantity.
  core::Quantity set(core::Price price, core::Quantity qty) noexcept {
    const std::size_t index = lower_bound(price);
    const bool exists = index < count_ && levels_[index].price == price;

    if (qty == 0) {
      if (exists) {
        erase_at(index);
      }
      return 0;
    }

    if (exists) {
      levels_[index].qty = qty;
      return qty;
    }

    if (count_ == MaxLevels) {
      // Book deeper than we can hold: drop the worst level to make room. The
      // publisher sizes MaxLevels to the matching engine's level pool, so this
      // branch is only reachable for undersized consumers.
      if (index == count_) {
        return 0;
      }
      --count_;
    }

    insert_at(index, price, qty);
    return qty;
  }

  // Applies a signed delta to the level at `price`; removes it at zero.
  core::Quantity add(core::Price price, std::int64_t delta) noexcept {
    const std::size_t index = lower_bound(price);
    const bool exists = index < count_ && levels_[index].price == price;
    const std::int64_t current =
        exists ? static_cast<std::int64_t>(levels_[index].qty) : 0;
    std::int64_t updated = current + delta;
    if (updated < 0) {
      updated = 0;
    }
    return set(price, static_cast<core::Quantity>(updated));
  }

  void clear() noexcept { count_ = 0; }

  [[nodiscard]] std::uint64_t total_qty(std::size_t max_levels) const noexcept {
    std::uint64_t total = 0;
    const std::size_t limit = std::min(max_levels, count_);
    for (std::size_t index = 0; index < limit; ++index) {
      total += levels_[index].qty;
    }
    return total;
  }

private:
  [[nodiscard]] bool better(core::Price lhs, core::Price rhs) const noexcept {
    return side_ == core::Side::BUY ? lhs > rhs : lhs < rhs;
  }

  // First index whose price is not better than `price`.
  [[nodiscard]] std::size_t lower_bound(core::Price price) const noexcept {
    std::size_t low = 0;
    std::size_t high = count_;
    while (low < high) {
      const std::size_t mid = low + (high - low) / 2U;
      if (better(levels_[mid].price, price)) {
        low = mid + 1U;
      } else {
        high = mid;
      }
    }
    return low;
  }

  void insert_at(std::size_t index, core::Price price,
                 core::Quantity qty) noexcept {
    if (index < count_) {
      std::memmove(&levels_[index + 1U], &levels_[index],
                   (count_ - index) * sizeof(L2Level));
    }
    levels_[index] = L2Level{.price = price, .qty = qty};
    ++count_;
  }

  void erase_at(std::size_t index) noexcept {
    if (index + 1U < count_) {
      std::memmove(&levels_[index], &levels_[index + 1U],
                   (count_ - index - 1U) * sizeof(L2Level));
    }
    --count_;
  }

  core::Side side_{core::Side::BUY};
  std::size_t count_{0};
  std::array<L2Level, MaxLevels> levels_{};
};

template <std::size_t MaxLevels> struct L2Book {
  core::Symbol symbol{};
  L2Side<MaxLevels> bids{core::Side::BUY};
  L2Side<MaxLevels> asks{core::Side::SELL};
  core::Price reference_price{0};
  core::Price tick_size{1};
  core::Quantity lot_size{1};
  core::Price last_trade_price{0};
  core::Quantity last_trade_qty{0};
  std::uint8_t status{1};
  std::uint64_t trade_count{0};
  std::uint64_t traded_volume{0};

  [[nodiscard]] const L2Level *best_bid() const noexcept { return bids.best(); }

  [[nodiscard]] const L2Level *best_ask() const noexcept { return asks.best(); }

  // Mid price in PRICE_SCALE units; falls back to last trade / reference.
  [[nodiscard]] core::Price mark_price() const noexcept {
    const L2Level *bid = best_bid();
    const L2Level *ask = best_ask();
    if (bid != nullptr && ask != nullptr) {
      return (bid->price + ask->price) / 2;
    }
    if (last_trade_price != 0) {
      return last_trade_price;
    }
    if (bid != nullptr) {
      return bid->price;
    }
    if (ask != nullptr) {
      return ask->price;
    }
    return reference_price;
  }

  void clear() noexcept {
    bids.clear();
    asks.clear();
  }
};

} // namespace exchange::marketdata
