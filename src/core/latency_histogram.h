#pragma once

// Fixed-memory log-linear latency histogram (nanoseconds). Recording is a few
// integer operations; percentiles are computed on demand by whoever prints
// statistics, never on the hot path.

#include <array>
#include <bit>
#include <cstdint>
#include <cstdio>

namespace exchange::core {

class LatencyHistogram {
public:
  void record(std::uint64_t nanos) noexcept {
    buckets_[index_for(nanos)] += 1;
    ++count_;
    total_ += nanos;
    if (nanos < min_) {
      min_ = nanos;
    }
    if (nanos > max_) {
      max_ = nanos;
    }
  }

  void reset() noexcept {
    buckets_.fill(0);
    count_ = 0;
    total_ = 0;
    min_ = UINT64_MAX;
    max_ = 0;
  }

  [[nodiscard]] std::uint64_t count() const noexcept { return count_; }

  [[nodiscard]] std::uint64_t min() const noexcept {
    return count_ == 0 ? 0 : min_;
  }

  [[nodiscard]] std::uint64_t max() const noexcept { return max_; }

  [[nodiscard]] std::uint64_t mean() const noexcept {
    return count_ == 0 ? 0 : total_ / count_;
  }

  // Upper bound of the bucket containing the requested percentile (0-100).
  [[nodiscard]] std::uint64_t percentile(double pct) const noexcept {
    if (count_ == 0) {
      return 0;
    }
    const std::uint64_t target =
        static_cast<std::uint64_t>(pct / 100.0 * static_cast<double>(count_));
    std::uint64_t seen = 0;
    for (std::size_t index = 0; index < buckets_.size(); ++index) {
      seen += buckets_[index];
      if (seen >= target && seen != 0) {
        return upper_bound(index);
      }
    }
    return max_;
  }

  void print(std::FILE *out, const char *label) const noexcept {
    std::fprintf(out,
                 "%-18s n=%llu min=%lluns p50=%lluns p90=%lluns p99=%lluns "
                 "p99.9=%lluns max=%lluns mean=%lluns\n",
                 label, static_cast<unsigned long long>(count()),
                 static_cast<unsigned long long>(min()),
                 static_cast<unsigned long long>(percentile(50.0)),
                 static_cast<unsigned long long>(percentile(90.0)),
                 static_cast<unsigned long long>(percentile(99.0)),
                 static_cast<unsigned long long>(percentile(99.9)),
                 static_cast<unsigned long long>(max()),
                 static_cast<unsigned long long>(mean()));
  }

private:
  static constexpr std::size_t SUB_BUCKET_BITS = 4;
  static constexpr std::size_t SUB_BUCKETS = 1U << SUB_BUCKET_BITS;
  static constexpr std::size_t MAJOR_BUCKETS = 64;

  [[nodiscard]] static std::size_t index_for(std::uint64_t value) noexcept {
    if (value < SUB_BUCKETS) {
      return static_cast<std::size_t>(value);
    }
    const std::size_t magnitude =
        static_cast<std::size_t>(63 - std::countl_zero(value));
    const std::size_t shift = magnitude - SUB_BUCKET_BITS;
    const std::size_t sub = static_cast<std::size_t>((value >> shift) &
                                                     (SUB_BUCKETS - 1U));
    return (magnitude - SUB_BUCKET_BITS + 1U) * SUB_BUCKETS + sub;
  }

  [[nodiscard]] static std::uint64_t upper_bound(std::size_t index) noexcept {
    if (index < SUB_BUCKETS) {
      return index;
    }
    const std::size_t magnitude = index / SUB_BUCKETS + SUB_BUCKET_BITS - 1U;
    const std::size_t sub = index % SUB_BUCKETS;
    const std::size_t shift = magnitude - SUB_BUCKET_BITS;
    return ((static_cast<std::uint64_t>(SUB_BUCKETS) | sub) + 1U) << shift;
  }

  std::array<std::uint64_t, MAJOR_BUCKETS * SUB_BUCKETS> buckets_{};
  std::uint64_t count_{0};
  std::uint64_t total_{0};
  std::uint64_t min_{UINT64_MAX};
  std::uint64_t max_{0};
};

} // namespace exchange::core
