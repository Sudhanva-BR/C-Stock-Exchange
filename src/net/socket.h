#pragma once

// Allocation-free platform shim over BSD sockets (macOS / Linux) and Winsock.
//
// Every component that touches a socket (gateway, market data, tools) goes
// through this header so the rest of the code base can keep using plain `int`
// descriptors and POSIX-style return values on every platform.

#if defined(_WIN32)
#ifndef WIN32_LEAN_AND_MEAN
#define WIN32_LEAN_AND_MEAN
#endif
#ifndef NOMINMAX
#define NOMINMAX
#endif
#include <winsock2.h>
#include <ws2tcpip.h>
#include <windows.h>
#else
#include <arpa/inet.h>
#include <cerrno>
#include <fcntl.h>
#include <netinet/in.h>
#include <netinet/tcp.h>
#include <poll.h>
#include <sys/socket.h>
#include <sys/types.h>
#include <unistd.h>
#endif

#include <climits>
#include <cstddef>
#include <cstdint>
#include <cstdio>
#include <cstring>
#include <string_view>

namespace exchange::net {

using ByteCount = std::ptrdiff_t;

inline constexpr int INVALID_SOCKET_FD = -1;

#if defined(_WIN32)
using NativeSocket = SOCKET;
using AddressLength = int;
#else
using NativeSocket = int;
using AddressLength = socklen_t;
#endif

[[nodiscard]] inline bool initialize() noexcept {
#if defined(_WIN32)
  static bool initialized = false;
  if (initialized) {
    return true;
  }
  WSADATA data{};
  if (::WSAStartup(MAKEWORD(2, 2), &data) != 0) {
    return false;
  }
  initialized = true;
  return true;
#else
  return true;
#endif
}

[[nodiscard]] inline int last_error() noexcept {
#if defined(_WIN32)
  return ::WSAGetLastError();
#else
  return errno;
#endif
}

[[nodiscard]] inline bool last_error_would_block() noexcept {
#if defined(_WIN32)
  const int error = ::WSAGetLastError();
  return error == WSAEWOULDBLOCK || error == WSAEINPROGRESS;
#else
  return errno == EAGAIN || errno == EWOULDBLOCK;
#endif
}

[[nodiscard]] inline bool last_error_interrupted() noexcept {
#if defined(_WIN32)
  return ::WSAGetLastError() == WSAEINTR;
#else
  return errno == EINTR;
#endif
}

[[nodiscard]] inline bool last_error_in_progress() noexcept {
#if defined(_WIN32)
  const int error = ::WSAGetLastError();
  return error == WSAEWOULDBLOCK || error == WSAEINPROGRESS;
#else
  return errno == EINPROGRESS;
#endif
}

[[nodiscard]] inline int to_fd(NativeSocket native) noexcept {
#if defined(_WIN32)
  if (native == INVALID_SOCKET || native > static_cast<SOCKET>(INT_MAX)) {
    return INVALID_SOCKET_FD;
  }
  return static_cast<int>(native);
#else
  return native;
#endif
}

[[nodiscard]] inline NativeSocket to_native(int fd) noexcept {
#if defined(_WIN32)
  return fd < 0 ? INVALID_SOCKET : static_cast<SOCKET>(fd);
#else
  return fd;
#endif
}

[[nodiscard]] inline int open_tcp_socket() noexcept {
  return to_fd(::socket(AF_INET, SOCK_STREAM, IPPROTO_TCP));
}

[[nodiscard]] inline int open_udp_socket() noexcept {
  const int fd = to_fd(::socket(AF_INET, SOCK_DGRAM, IPPROTO_UDP));
#if defined(_WIN32)
#ifndef SIO_UDP_CONNRESET
#define SIO_UDP_CONNRESET _WSAIOW(IOC_VENDOR, 12)
#endif
  if (fd >= 0) {
    // Without this, an ICMP "port unreachable" (from sending to a subscriber
    // that went away) makes the next recvfrom fail with WSAECONNRESET.
    BOOL report = FALSE;
    DWORD returned = 0;
    (void)::WSAIoctl(to_native(fd), SIO_UDP_CONNRESET, &report, sizeof(report),
                     nullptr, 0, &returned, nullptr, nullptr);
  }
#endif
  return fd;
}

// Non-blocking readiness check used to finish a non-blocking connect:
// 1 = writable, 0 = not yet, -1 = error.
[[nodiscard]] inline int poll_writable(int fd) noexcept {
#if defined(_WIN32)
  WSAPOLLFD entry{};
  entry.fd = static_cast<SOCKET>(fd);
  entry.events = POLLWRNORM;
  const int ready = ::WSAPoll(&entry, 1, 0);
#else
  pollfd entry{};
  entry.fd = fd;
  entry.events = POLLOUT;
  const int ready = ::poll(&entry, 1, 0);
#endif
  if (ready < 0) {
    return -1;
  }
  if (ready == 0) {
    return 0;
  }
  if ((entry.revents & (POLLERR | POLLHUP | POLLNVAL)) != 0) {
    return -1;
  }
  return 1;
}

inline void close_socket(int fd) noexcept {
  if (fd < 0) {
    return;
  }
#if defined(_WIN32)
  ::closesocket(to_native(fd));
#else
  ::close(fd);
#endif
}

[[nodiscard]] inline bool set_non_blocking(int fd) noexcept {
#if defined(_WIN32)
  u_long enabled = 1;
  return ::ioctlsocket(to_native(fd), FIONBIO, &enabled) == 0;
#else
  const int flags = ::fcntl(fd, F_GETFL, 0);
  if (flags == -1) {
    return false;
  }
  return ::fcntl(fd, F_SETFL, flags | O_NONBLOCK) == 0;
#endif
}

template <typename Value>
[[nodiscard]] inline bool set_option(int fd, int level, int option,
                                     const Value &value) noexcept {
#if defined(_WIN32)
  return ::setsockopt(to_native(fd), level, option,
                      reinterpret_cast<const char *>(&value),
                      static_cast<int>(sizeof(value))) == 0;
#else
  return ::setsockopt(fd, level, option, &value,
                      static_cast<socklen_t>(sizeof(value))) == 0;
#endif
}

[[nodiscard]] inline bool set_no_sigpipe(int fd) noexcept {
#if defined(SO_NOSIGPIPE)
  const int enabled = 1;
  return set_option(fd, SOL_SOCKET, SO_NOSIGPIPE, enabled);
#else
  // Linux passes MSG_NOSIGNAL on every send instead; Windows never raises
  // SIGPIPE.
  (void)fd;
  return true;
#endif
}

[[nodiscard]] inline bool set_reuse_addr(int fd) noexcept {
#if defined(_WIN32)
  // SO_REUSEADDR on Windows allows port hijacking; exclusive use is the
  // closest safe equivalent for a listener that is restarted frequently.
  const int enabled = 1;
  return set_option(fd, SOL_SOCKET, SO_EXCLUSIVEADDRUSE, enabled);
#else
  const int enabled = 1;
  return set_option(fd, SOL_SOCKET, SO_REUSEADDR, enabled);
#endif
}

[[nodiscard]] inline bool set_shared_udp_port(int fd) noexcept {
  const int enabled = 1;
  bool ok = set_option(fd, SOL_SOCKET, SO_REUSEADDR, enabled);
#if defined(SO_REUSEPORT)
  ok = set_option(fd, SOL_SOCKET, SO_REUSEPORT, enabled) && ok;
#endif
  return ok;
}

[[nodiscard]] inline bool set_tcp_no_delay(int fd) noexcept {
  const int enabled = 1;
  return set_option(fd, IPPROTO_TCP, TCP_NODELAY, enabled);
}

[[nodiscard]] inline bool set_receive_buffer(int fd, int bytes) noexcept {
  return set_option(fd, SOL_SOCKET, SO_RCVBUF, bytes);
}

[[nodiscard]] inline bool set_send_buffer(int fd, int bytes) noexcept {
  return set_option(fd, SOL_SOCKET, SO_SNDBUF, bytes);
}

[[nodiscard]] inline ByteCount send_bytes(int fd, const void *data,
                                          std::size_t length) noexcept {
#if defined(_WIN32)
  const int sent = ::send(to_native(fd), static_cast<const char *>(data),
                          static_cast<int>(length), 0);
  return sent == SOCKET_ERROR ? -1 : static_cast<ByteCount>(sent);
#elif defined(MSG_NOSIGNAL)
  return ::send(fd, data, length, MSG_NOSIGNAL);
#else
  return ::send(fd, data, length, 0);
#endif
}

[[nodiscard]] inline ByteCount recv_bytes(int fd, void *data,
                                          std::size_t length) noexcept {
#if defined(_WIN32)
  const int received = ::recv(to_native(fd), static_cast<char *>(data),
                              static_cast<int>(length), 0);
  return received == SOCKET_ERROR ? -1 : static_cast<ByteCount>(received);
#else
  return ::recv(fd, data, length, 0);
#endif
}

[[nodiscard]] inline ByteCount send_to(int fd, const void *data,
                                       std::size_t length,
                                       const sockaddr_in &address) noexcept {
#if defined(_WIN32)
  const int sent = ::sendto(to_native(fd), static_cast<const char *>(data),
                            static_cast<int>(length), 0,
                            reinterpret_cast<const sockaddr *>(&address),
                            static_cast<int>(sizeof(address)));
  return sent == SOCKET_ERROR ? -1 : static_cast<ByteCount>(sent);
#else
  return ::sendto(fd, data, length, 0,
                  reinterpret_cast<const sockaddr *>(&address),
                  static_cast<socklen_t>(sizeof(address)));
#endif
}

[[nodiscard]] inline ByteCount recv_from(int fd, void *data,
                                         std::size_t length,
                                         sockaddr_in &address) noexcept {
  AddressLength address_length = static_cast<AddressLength>(sizeof(address));
#if defined(_WIN32)
  const int received =
      ::recvfrom(to_native(fd), static_cast<char *>(data),
                 static_cast<int>(length), 0,
                 reinterpret_cast<sockaddr *>(&address), &address_length);
  return received == SOCKET_ERROR ? -1 : static_cast<ByteCount>(received);
#else
  return ::recvfrom(fd, data, length, 0,
                    reinterpret_cast<sockaddr *>(&address), &address_length);
#endif
}

[[nodiscard]] inline int accept_connection(int listen_fd,
                                           sockaddr_in &address) noexcept {
  AddressLength address_length = static_cast<AddressLength>(sizeof(address));
  return to_fd(::accept(to_native(listen_fd),
                        reinterpret_cast<sockaddr *>(&address),
                        &address_length));
}

[[nodiscard]] inline bool make_address(std::string_view ip, std::uint16_t port,
                                       sockaddr_in &address) noexcept {
  char text[64];
  if (ip.size() >= sizeof(text)) {
    return false;
  }
  std::memcpy(text, ip.data(), ip.size());
  text[ip.size()] = '\0';

  std::memset(&address, 0, sizeof(address));
#if defined(__APPLE__)
  address.sin_len = sizeof(sockaddr_in);
#endif
  address.sin_family = AF_INET;
  address.sin_port = htons(port);
  if (ip.empty()) {
    address.sin_addr.s_addr = htonl(INADDR_ANY);
    return true;
  }
  return ::inet_pton(AF_INET, text, &address.sin_addr) == 1;
}

[[nodiscard]] inline bool bind_socket(int fd,
                                      const sockaddr_in &address) noexcept {
  return ::bind(to_native(fd), reinterpret_cast<const sockaddr *>(&address),
                static_cast<AddressLength>(sizeof(address))) == 0;
}

[[nodiscard]] inline bool listen_socket(int fd, int backlog) noexcept {
  return ::listen(to_native(fd), backlog) == 0;
}

enum class ConnectResult : std::uint8_t {
  CONNECTED,
  IN_PROGRESS,
  FAILED,
};

[[nodiscard]] inline ConnectResult
connect_socket(int fd, const sockaddr_in &address) noexcept {
  const int result =
      ::connect(to_native(fd), reinterpret_cast<const sockaddr *>(&address),
                static_cast<AddressLength>(sizeof(address)));
  if (result == 0) {
    return ConnectResult::CONNECTED;
  }
  if (last_error_in_progress() || last_error_would_block()) {
    return ConnectResult::IN_PROGRESS;
  }
  return ConnectResult::FAILED;
}

[[nodiscard]] inline bool connect_completed(int fd) noexcept {
  int error = 0;
  AddressLength length = static_cast<AddressLength>(sizeof(error));
#if defined(_WIN32)
  if (::getsockopt(to_native(fd), SOL_SOCKET, SO_ERROR,
                   reinterpret_cast<char *>(&error), &length) != 0) {
    return false;
  }
#else
  if (::getsockopt(fd, SOL_SOCKET, SO_ERROR, &error, &length) != 0) {
    return false;
  }
#endif
  return error == 0;
}

[[nodiscard]] inline std::uint16_t bound_port(int fd) noexcept {
  sockaddr_in address{};
  AddressLength length = static_cast<AddressLength>(sizeof(address));
  if (::getsockname(to_native(fd), reinterpret_cast<sockaddr *>(&address),
                    &length) != 0) {
    return 0;
  }
  return ntohs(address.sin_port);
}

[[nodiscard]] inline bool same_endpoint(const sockaddr_in &lhs,
                                        const sockaddr_in &rhs) noexcept {
  return lhs.sin_addr.s_addr == rhs.sin_addr.s_addr &&
         lhs.sin_port == rhs.sin_port;
}

[[nodiscard]] inline bool
is_multicast_address(const sockaddr_in &address) noexcept {
  const std::uint32_t host = ntohl(address.sin_addr.s_addr);
  return (host & 0xF0000000U) == 0xE0000000U;
}

[[nodiscard]] inline bool
join_multicast(int fd, const sockaddr_in &group,
               const sockaddr_in &interface_address) noexcept {
  ip_mreq request{};
  request.imr_multiaddr = group.sin_addr;
  request.imr_interface = interface_address.sin_addr;
  return set_option(fd, IPPROTO_IP, IP_ADD_MEMBERSHIP, request);
}

[[nodiscard]] inline bool
set_multicast_interface(int fd, const sockaddr_in &interface_address) noexcept {
  return set_option(fd, IPPROTO_IP, IP_MULTICAST_IF,
                    interface_address.sin_addr);
}

[[nodiscard]] inline bool set_multicast_ttl(int fd, int ttl) noexcept {
#if defined(_WIN32)
  const DWORD value = static_cast<DWORD>(ttl);
#else
  const unsigned char value = static_cast<unsigned char>(ttl);
#endif
  return set_option(fd, IPPROTO_IP, IP_MULTICAST_TTL, value);
}

[[nodiscard]] inline bool set_multicast_loop(int fd, bool enabled) noexcept {
#if defined(_WIN32)
  const DWORD value = enabled ? 1U : 0U;
#else
  const unsigned char value = enabled ? 1U : 0U;
#endif
  return set_option(fd, IPPROTO_IP, IP_MULTICAST_LOOP, value);
}

// Formats an IPv4 endpoint as "a.b.c.d:port" into a caller-provided buffer.
// Returns the number of characters written (excluding the terminator).
inline std::size_t format_endpoint(const sockaddr_in &address, char *buffer,
                                   std::size_t capacity) noexcept {
  if (capacity == 0) {
    return 0;
  }
  const std::uint32_t host = ntohl(address.sin_addr.s_addr);
  const unsigned port = ntohs(address.sin_port);
  const int written = std::snprintf(
      buffer, capacity, "%u.%u.%u.%u:%u", (host >> 24) & 0xFFU,
      (host >> 16) & 0xFFU, (host >> 8) & 0xFFU, host & 0xFFU, port);
  if (written < 0) {
    buffer[0] = '\0';
    return 0;
  }
  return static_cast<std::size_t>(written) < capacity
             ? static_cast<std::size_t>(written)
             : capacity - 1U;
}

} // namespace exchange::net

#if defined(_WIN32)
// Winsock's SOCKET_ERROR macro would otherwise collide with enumerators of
// the same name in the gateway (SendFlushResult::SOCKET_ERROR). Everything
// in this header that needs it has already been compiled above.
#undef SOCKET_ERROR
#endif
