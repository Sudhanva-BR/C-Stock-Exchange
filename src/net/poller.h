#pragma once

// Readiness poller used by the gateway event loop.
//
//   * macOS / BSD : kqueue (the original implementation, call for call)
//   * Linux       : epoll
//   * Windows     : WSAPoll
//
// The interface is deliberately tiny: register a descriptor for reads (with
// write interest toggled on demand), wait for a batch of readiness events, and
// remove descriptors on close. No allocations happen after `open()`.

#include <algorithm>
#include <array>
#include <cstddef>
#include <cstdint>
#include <vector>

#include "core/types.h"
#include "net/socket.h"

#if defined(__APPLE__) || defined(__FreeBSD__) || defined(__OpenBSD__) ||     \
    defined(__NetBSD__)
#define EXCHANGE_POLLER_KQUEUE 1
#include <sys/event.h>
#include <sys/time.h>
#elif defined(__linux__)
#define EXCHANGE_POLLER_EPOLL 1
#include <sys/epoll.h>
#elif defined(_WIN32)
#define EXCHANGE_POLLER_WSAPOLL 1
#else
#error "No poller backend for this platform."
#endif

namespace exchange::net {

struct PollEvent {
  int fd{INVALID_SOCKET_FD};
  bool readable{false};
  bool writable{false};
  bool hangup{false};
};

inline constexpr std::size_t DEFAULT_POLLER_FD_CAPACITY = 65'536;

class Poller {
public:
  Poller() = default;

  Poller(const Poller &) = delete;
  Poller &operator=(const Poller &) = delete;
  Poller(Poller &&) = delete;
  Poller &operator=(Poller &&) = delete;

  ~Poller() { close(); }

  [[nodiscard]] bool open() noexcept {
    if (is_open()) {
      return false;
    }
#if defined(EXCHANGE_POLLER_KQUEUE)
    handle_ = ::kqueue();
    return handle_ != -1;
#elif defined(EXCHANGE_POLLER_EPOLL)
    handle_ = ::epoll_create1(EPOLL_CLOEXEC);
    return handle_ != -1;
#else
    poll_fds_.reserve(DEFAULT_POLLER_FD_CAPACITY);
    positions_.assign(DEFAULT_POLLER_FD_CAPACITY, INVALID_POSITION);
    open_ = true;
    return true;
#endif
  }

  void close() noexcept {
#if defined(EXCHANGE_POLLER_KQUEUE) || defined(EXCHANGE_POLLER_EPOLL)
    if (handle_ != -1) {
      ::close(handle_);
      handle_ = -1;
    }
#else
    poll_fds_.clear();
    open_ = false;
#endif
  }

  [[nodiscard]] bool is_open() const noexcept {
#if defined(EXCHANGE_POLLER_KQUEUE) || defined(EXCHANGE_POLLER_EPOLL)
    return handle_ != -1;
#else
    return open_;
#endif
  }

  // Registers `fd` for read readiness; write readiness starts disabled unless
  // `write_enabled` is set.
  [[nodiscard]] bool add(int fd, bool write_enabled = false) noexcept {
#if defined(EXCHANGE_POLLER_KQUEUE)
    std::array<struct kevent, 2> changes{};
    EV_SET(&changes[0], static_cast<uintptr_t>(fd), EVFILT_READ,
           EV_ADD | EV_ENABLE, 0, 0, nullptr);
    EV_SET(&changes[1], static_cast<uintptr_t>(fd), EVFILT_WRITE,
           EV_ADD | (write_enabled ? EV_ENABLE : EV_DISABLE), 0, 0, nullptr);
    return ::kevent(handle_, changes.data(), static_cast<int>(changes.size()),
                    nullptr, 0, nullptr) == 0;
#elif defined(EXCHANGE_POLLER_EPOLL)
    epoll_event event{};
    event.events = EPOLLIN | (write_enabled ? EPOLLOUT : 0U);
    event.data.fd = fd;
    return ::epoll_ctl(handle_, EPOLL_CTL_ADD, fd, &event) == 0;
#else
    if (fd < 0 || static_cast<std::size_t>(fd) >= positions_.size()) {
      return false;
    }
    if (positions_[static_cast<std::size_t>(fd)] != INVALID_POSITION) {
      return set_write_interest(fd, write_enabled);
    }
    if (poll_fds_.size() == poll_fds_.capacity()) {
      return false;
    }
    WSAPOLLFD entry{};
    entry.fd = to_native(fd);
    entry.events = POLLRDNORM | (write_enabled ? POLLWRNORM : 0);
    positions_[static_cast<std::size_t>(fd)] = poll_fds_.size();
    poll_fds_.push_back(entry);
    return true;
#endif
  }

  bool set_write_interest(int fd, bool enabled) noexcept {
#if defined(EXCHANGE_POLLER_KQUEUE)
    struct kevent change{};
    EV_SET(&change, static_cast<uintptr_t>(fd), EVFILT_WRITE,
           enabled ? EV_ENABLE : EV_DISABLE, 0, 0, nullptr);
    return ::kevent(handle_, &change, 1, nullptr, 0, nullptr) == 0;
#elif defined(EXCHANGE_POLLER_EPOLL)
    epoll_event event{};
    event.events = EPOLLIN | (enabled ? EPOLLOUT : 0U);
    event.data.fd = fd;
    return ::epoll_ctl(handle_, EPOLL_CTL_MOD, fd, &event) == 0;
#else
    if (fd < 0 || static_cast<std::size_t>(fd) >= positions_.size()) {
      return false;
    }
    const std::size_t position = positions_[static_cast<std::size_t>(fd)];
    if (position == INVALID_POSITION) {
      return false;
    }
    poll_fds_[position].events =
        static_cast<SHORT>(POLLRDNORM | (enabled ? POLLWRNORM : 0));
    return true;
#endif
  }

  void remove(int fd) noexcept {
#if defined(EXCHANGE_POLLER_KQUEUE)
    std::array<struct kevent, 2> changes{};
    EV_SET(&changes[0], static_cast<uintptr_t>(fd), EVFILT_READ, EV_DELETE, 0,
           0, nullptr);
    EV_SET(&changes[1], static_cast<uintptr_t>(fd), EVFILT_WRITE, EV_DELETE, 0,
           0, nullptr);
    (void)::kevent(handle_, changes.data(), static_cast<int>(changes.size()),
                   nullptr, 0, nullptr);
#elif defined(EXCHANGE_POLLER_EPOLL)
    (void)::epoll_ctl(handle_, EPOLL_CTL_DEL, fd, nullptr);
#else
    if (fd < 0 || static_cast<std::size_t>(fd) >= positions_.size()) {
      return;
    }
    const std::size_t position = positions_[static_cast<std::size_t>(fd)];
    if (position == INVALID_POSITION) {
      return;
    }
    const std::size_t last = poll_fds_.size() - 1U;
    if (position != last) {
      poll_fds_[position] = poll_fds_[last];
      const int moved_fd = to_fd(poll_fds_[position].fd);
      if (moved_fd >= 0) {
        positions_[static_cast<std::size_t>(moved_fd)] = position;
      }
    }
    poll_fds_.pop_back();
    positions_[static_cast<std::size_t>(fd)] = INVALID_POSITION;
#endif
  }

  // Waits up to `timeout_ns` (0 = poll and return immediately). Returns the
  // number of events written to `out`, or -1 on error.
  [[nodiscard]] int wait(PollEvent *out, std::size_t capacity,
                         core::Timestamp timeout_ns) noexcept {
#if defined(EXCHANGE_POLLER_KQUEUE)
    const timespec timeout{
        .tv_sec = static_cast<time_t>(timeout_ns / 1'000'000'000ULL),
        .tv_nsec = static_cast<long>(timeout_ns % 1'000'000'000ULL),
    };
    const int ready = ::kevent(handle_, nullptr, 0, scratch_.data(),
                               static_cast<int>(std::min(capacity, scratch_.size())),
                               &timeout);
    if (ready <= 0) {
      return ready;
    }
    for (int index = 0; index < ready; ++index) {
      const struct kevent &event = scratch_[static_cast<std::size_t>(index)];
      PollEvent &target = out[index];
      target.fd = static_cast<int>(event.ident);
      target.readable = event.filter == EVFILT_READ;
      target.writable = event.filter == EVFILT_WRITE;
      target.hangup = (event.flags & EV_EOF) != 0U;
    }
    return ready;
#elif defined(EXCHANGE_POLLER_EPOLL)
    const int ready = ::epoll_wait(handle_, scratch_.data(),
                                   static_cast<int>(std::min(capacity, scratch_.size())),
                                   to_milliseconds(timeout_ns));
    if (ready <= 0) {
      return ready;
    }
    for (int index = 0; index < ready; ++index) {
      const epoll_event &event = scratch_[static_cast<std::size_t>(index)];
      PollEvent &target = out[index];
      target.fd = event.data.fd;
      target.readable = (event.events & (EPOLLIN | EPOLLRDHUP)) != 0U;
      target.writable = (event.events & EPOLLOUT) != 0U;
      target.hangup = (event.events & (EPOLLHUP | EPOLLERR)) != 0U;
    }
    return ready;
#else
    if (poll_fds_.empty()) {
      if (timeout_ns != 0) {
        ::Sleep(static_cast<DWORD>(to_milliseconds(timeout_ns)));
      }
      return 0;
    }
    const int ready =
        ::WSAPoll(poll_fds_.data(), static_cast<ULONG>(poll_fds_.size()),
                  to_milliseconds(timeout_ns));
    if (ready <= 0) {
      return ready < 0 ? -1 : 0;
    }
    int written = 0;
    for (std::size_t index = 0;
         index < poll_fds_.size() && written < ready &&
         static_cast<std::size_t>(written) < capacity;
         ++index) {
      const WSAPOLLFD &entry = poll_fds_[index];
      if (entry.revents == 0) {
        continue;
      }
      PollEvent &target = out[written++];
      target.fd = to_fd(entry.fd);
      target.readable = (entry.revents & (POLLRDNORM | POLLIN)) != 0;
      target.writable = (entry.revents & (POLLWRNORM | POLLOUT)) != 0;
      target.hangup = (entry.revents & (POLLHUP | POLLERR | POLLNVAL)) != 0;
    }
    return written;
#endif
  }

private:
  static constexpr std::size_t SCRATCH_CAPACITY = 512;

  [[nodiscard]] static int to_milliseconds(core::Timestamp timeout_ns) noexcept {
    if (timeout_ns == 0) {
      return 0;
    }
    const core::Timestamp ms = (timeout_ns + 999'999ULL) / 1'000'000ULL;
    return ms > 60'000ULL ? 60'000 : static_cast<int>(ms);
  }

#if defined(EXCHANGE_POLLER_KQUEUE)
  int handle_{-1};
  std::array<struct kevent, SCRATCH_CAPACITY> scratch_{};
#elif defined(EXCHANGE_POLLER_EPOLL)
  int handle_{-1};
  std::array<epoll_event, SCRATCH_CAPACITY> scratch_{};
#else
  static constexpr std::size_t INVALID_POSITION = static_cast<std::size_t>(-1);
  bool open_{false};
  std::vector<WSAPOLLFD> poll_fds_;
  std::vector<std::size_t> positions_;
#endif
};

} // namespace exchange::net
