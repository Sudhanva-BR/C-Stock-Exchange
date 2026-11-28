#pragma once

#include <array>
#include <cstddef>
#include <cstdint>
#include <limits>
#include <type_traits>
#include <vector>

namespace exchange::gateway {
inline constexpr std::uint32_t INVALID_SEND_BLOCK_INDEX =
    std::numeric_limits<std::uint32_t>::max();

inline constexpr std::size_t SEND_BLOCK_PAYLOAD_BYTES = 4'096;

inline constexpr std::size_t DEFAULT_SEND_BLOCK_POOL_CAPACITY = 8'192;

struct SendBufferBlock {
  std::array<std::uint8_t, SEND_BLOCK_PAYLOAD_BYTES> bytes{};
  std::uint16_t size{0};
  std::uint16_t offset{0};
  std::uint32_t next{INVALID_SEND_BLOCK_INDEX};
};

static_assert(std::is_trivially_copyable_v<SendBufferBlock>);

class SendBufferBlockPool {
public:
  explicit SendBufferBlockPool(
      std::size_t capacity = DEFAULT_SEND_BLOCK_POOL_CAPACITY)
      : blocks_(capacity) {
    for (std::size_t index = 0; index < blocks_.size(); ++index) {
      blocks_[index].next = index + 1U < blocks_.size()
                                ? static_cast<std::uint32_t>(index + 1U)
                                : INVALID_SEND_BLOCK_INDEX;
    }
    free_head_ = blocks_.empty() ? INVALID_SEND_BLOCK_INDEX : 0U;
  }

  SendBufferBlockPool(const SendBufferBlockPool &) = delete;
  SendBufferBlockPool &operator=(const SendBufferBlockPool &) = delete;
  SendBufferBlockPool(SendBufferBlockPool &&) = delete;
  SendBufferBlockPool &operator=(SendBufferBlockPool &&) = delete;

  [[nodiscard]] std::uint32_t allocate_block() noexcept {
    if (free_head_ == INVALID_SEND_BLOCK_INDEX) [[unlikely]] {
      return INVALID_SEND_BLOCK_INDEX;
    }

    const std::uint32_t index = free_head_;
    SendBufferBlock &block = blocks_[index];
    free_head_ = block.next;
    block.size = 0;
    block.offset = 0;
    block.next = INVALID_SEND_BLOCK_INDEX;
    return index;
  }

  void release_block(std::uint32_t index) noexcept {
    if (index >= blocks_.size()) [[unlikely]] {
      return;
    }

    SendBufferBlock &block = blocks_[index];
    block.size = 0;
    block.offset = 0;
    block.next = free_head_;
    free_head_ = index;
  }

  [[nodiscard]] SendBufferBlock &block(std::uint32_t index) noexcept {
    return blocks_[index];
  }

private:
  std::vector<SendBufferBlock> blocks_;
  std::uint32_t free_head_{INVALID_SEND_BLOCK_INDEX};
};

} // namespace exchange::gateway
