// web_dashboard: a browser dashboard for the exchange.
//
// It is an ordinary client of the exchange, like the trader terminal:
//   * subscribes to the UDP market data feed (books, trades, gap recovery)
//   * subscribes to the exchange's monitor channel (pipeline counters,
//     latency, risk rejects, the sequenced event tape) and forwards admin
//     commands over it
//   * logs into the gateway as one trader so orders can be placed from the page
//
// and serves all of that to a browser:
//   GET  /             the page (web/index.html)
//   GET  /events       Server-Sent Events: a JSON state snapshot every 150 ms
//   GET  /api/state    the same snapshot once (handy with curl)
//   POST /api/order    ?side=buy&symbol=AAPL&qty=100&price=189.40&type=limit&tif=gtc
//   POST /api/cancel   ?id=<order id>        POST /api/cancel_all
//   POST /api/admin    ?action=halt|resume|kill|revive|halt_symbol|resume_symbol|
//                              cancel_all|collar&participant=&symbol=&value=
//   POST /api/feed_loss ?every=<n>           drop every n-th feed packet (0 = off)
//
// Single thread, non-blocking sockets, fixed buffers allocated at start-up.

#include <array>
#include <atomic>
#include <chrono>
#include <csignal>
#include <cstdarg>
#include <cstdint>
#include <cstdio>
#include <cstdlib>
#include <cstring>
#include <memory>
#include <string_view>
#include <thread>

#include "client/exchange_client.h"
#include "client/pnl.h"
#include "core/clock.h"
#include "core/types.h"
#include "gateway/protocol.h"
#include "marketdata/md_client.h"
#include "matching/events.h"
#include "monitor/monitor_protocol.h"
#include "net/socket.h"
#include "risk/risk_gateway.h"

namespace {

using exchange::core::OrderId;
using exchange::core::Price;
using exchange::core::PRICE_SCALE;
using exchange::core::Quantity;
using exchange::core::Side;
using exchange::core::Symbol;
using exchange::core::Timestamp;
namespace gw = exchange::gateway::protocol;
namespace mp = exchange::monitor::protocol;

constexpr std::size_t MAX_SYMBOLS = 64;
constexpr std::size_t MAX_HTTP_CLIENTS = 32;
constexpr std::size_t HTTP_RECV_BYTES = 8 * 1024;
constexpr std::size_t HTTP_SEND_BYTES = 512 * 1024;
constexpr std::size_t JSON_BYTES = 256 * 1024;
constexpr std::size_t TRADE_RING = 256;
constexpr std::size_t HISTORY_POINTS = 300;
constexpr std::size_t TAPE_RING = 128;
constexpr std::size_t LOG_RING = 64;
constexpr std::size_t MAX_ORDERS = 512;
constexpr std::size_t FILL_RING = 64;
constexpr std::size_t BOOK_DEPTH = 10;

constexpr Timestamp PUSH_INTERVAL_NS = 150'000'000ULL;
constexpr Timestamp RECONNECT_INTERVAL_NS = 2'000'000'000ULL;
constexpr Timestamp MONITOR_SUBSCRIBE_INTERVAL_NS = 2'000'000'000ULL;
constexpr Timestamp MONITOR_STALE_NS = 3'000'000'000ULL;

using Feed = exchange::marketdata::MarketDataClient<MAX_SYMBOLS, 4'096, 256>;

std::atomic<bool> g_stop{false};

void on_signal(int) { g_stop.store(true, std::memory_order_release); }

std::uint64_t wall_ms() {
  return static_cast<std::uint64_t>(
      std::chrono::duration_cast<std::chrono::milliseconds>(
          std::chrono::system_clock::now().time_since_epoch())
          .count());
}

bool parse_price(std::string_view text, Price &out) {
  if (text.empty()) {
    return false;
  }
  Price whole = 0;
  Price fraction = 0;
  Price scale = PRICE_SCALE;
  std::size_t index = 0;
  bool digits = false;
  for (; index < text.size() && text[index] != '.'; ++index) {
    if (text[index] < '0' || text[index] > '9') {
      return false;
    }
    whole = whole * 10 + (text[index] - '0');
    digits = true;
  }
  if (index < text.size()) {
    for (++index; index < text.size(); ++index) {
      if (text[index] < '0' || text[index] > '9') {
        return false;
      }
      if (scale > 1) {
        scale /= 10;
        fraction += (text[index] - '0') * scale;
      }
      digits = true;
    }
  }
  out = whole * PRICE_SCALE + fraction;
  return digits;
}

bool parse_u64(std::string_view text, std::uint64_t &out) {
  if (text.empty() || text.size() > 19) {
    return false;
  }
  std::uint64_t value = 0;
  for (char character : text) {
    if (character < '0' || character > '9') {
      return false;
    }
    value = value * 10U + static_cast<std::uint64_t>(character - '0');
  }
  out = value;
  return true;
}

int hex_value(char character) {
  if (character >= '0' && character <= '9') return character - '0';
  if (character >= 'a' && character <= 'f') return character - 'a' + 10;
  if (character >= 'A' && character <= 'F') return character - 'A' + 10;
  return -1;
}

// Finds `name` in the query string of `target` and URL-decodes it into `out`.
std::string_view query_param(std::string_view target, std::string_view name,
                             char *out, std::size_t capacity) {
  const std::size_t question = target.find('?');
  if (question == std::string_view::npos || capacity == 0) {
    return {};
  }
  std::string_view query = target.substr(question + 1U);
  while (!query.empty()) {
    const std::size_t amp = query.find('&');
    const std::string_view item =
        amp == std::string_view::npos ? query : query.substr(0, amp);
    query = amp == std::string_view::npos ? std::string_view{} : query.substr(amp + 1U);
    const std::size_t eq = item.find('=');
    const std::string_view key = eq == std::string_view::npos ? item : item.substr(0, eq);
    if (key != name) {
      continue;
    }
    const std::string_view raw =
        eq == std::string_view::npos ? std::string_view{} : item.substr(eq + 1U);
    std::size_t length = 0;
    for (std::size_t index = 0; index < raw.size() && length + 1U < capacity; ++index) {
      char character = raw[index];
      if (character == '+') {
        character = ' ';
      } else if (character == '%' && index + 2U < raw.size() &&
                 hex_value(raw[index + 1U]) >= 0 && hex_value(raw[index + 2U]) >= 0) {
        character = static_cast<char>(hex_value(raw[index + 1U]) * 16 +
                                      hex_value(raw[index + 2U]));
        index += 2U;
      }
      out[length++] = character;
    }
    out[length] = '\0';
    return std::string_view(out, length);
  }
  return {};
}

Symbol to_symbol(std::string_view text) {
  Symbol symbol = exchange::core::make_symbol(text);
  for (char &character : symbol) {
    if (character >= 'a' && character <= 'z') {
      character = static_cast<char>(character - 'a' + 'A');
    }
  }
  return symbol;
}

const char *event_type_name(std::uint8_t type) {
  switch (static_cast<exchange::matching::EventType>(type)) {
  case exchange::matching::EventType::ORDER_ACCEPTED:
    return "ACCEPTED";
  case exchange::matching::EventType::ORDER_RESTED:
    return "RESTED";
  case exchange::matching::EventType::ORDER_REJECTED:
    return "REJECTED";
  case exchange::matching::EventType::ORDER_REDUCED:
    return "REDUCED";
  case exchange::matching::EventType::ORDER_PARTIALLY_FILLED:
    return "PARTIAL_FILL";
  case exchange::matching::EventType::ORDER_FILLED:
    return "FILLED";
  case exchange::matching::EventType::ORDER_CANCELED:
    return "CANCELED";
  case exchange::matching::EventType::TRADE:
    return "TRADE";
  }
  return "UNKNOWN";
}

// ------------------------------------------------------------------ JSON

// Streaming JSON writer over a caller-owned buffer; tracks commas itself.
class Json {
public:
  Json(char *buffer, std::size_t capacity) noexcept
      : buffer_(buffer), capacity_(capacity) {}

  void reset() noexcept {
    size_ = 0;
    depth_ = 0;
    after_key_ = false;
    overflow_ = false;
  }

  [[nodiscard]] std::size_t size() const noexcept { return size_; }
  [[nodiscard]] bool overflow() const noexcept { return overflow_; }
  [[nodiscard]] const char *data() const noexcept { return buffer_; }

  void begin_object() noexcept { open('{'); }
  void end_object() noexcept { close('}'); }
  void begin_array() noexcept { open('['); }
  void end_array() noexcept { close(']'); }

  void key(std::string_view name) noexcept {
    separator();
    quoted(name);
    put(':');
    after_key_ = true;
  }

  void str(std::string_view value) noexcept {
    separator();
    quoted(value);
  }

  void u64(std::uint64_t value) noexcept {
    separator();
    char text[24];
    const int length = std::snprintf(text, sizeof(text), "%llu",
                                     static_cast<unsigned long long>(value));
    raw(std::string_view(text, static_cast<std::size_t>(length)));
  }

  void i64(std::int64_t value) noexcept {
    separator();
    char text[24];
    const int length =
        std::snprintf(text, sizeof(text), "%lld", static_cast<long long>(value));
    raw(std::string_view(text, static_cast<std::size_t>(length)));
  }

  void boolean(bool value) noexcept {
    separator();
    raw(value ? "true" : "false");
  }

  void null() noexcept {
    separator();
    raw("null");
  }

  // Fixed-point price (PRICE_SCALE) as a JSON number.
  void price(std::int64_t value) noexcept {
    separator();
    char text[32];
    exchange::client::format_price(value, text, sizeof(text));
    raw(text);
  }

  void field(std::string_view name, std::uint64_t value) noexcept {
    key(name);
    u64(value);
  }
  void field_str(std::string_view name, std::string_view value) noexcept {
    key(name);
    str(value);
  }
  void field_price(std::string_view name, std::int64_t value) noexcept {
    key(name);
    price(value);
  }
  void field_bool(std::string_view name, bool value) noexcept {
    key(name);
    boolean(value);
  }

  void raw(std::string_view text) noexcept {
    if (size_ + text.size() > capacity_) {
      overflow_ = true;
      return;
    }
    std::memcpy(buffer_ + size_, text.data(), text.size());
    size_ += text.size();
  }

private:
  void put(char character) noexcept {
    if (size_ + 1U > capacity_) {
      overflow_ = true;
      return;
    }
    buffer_[size_++] = character;
  }

  void separator() noexcept {
    if (after_key_) {
      after_key_ = false;
      return;
    }
    if (depth_ > 0) {
      if (!first_[depth_]) {
        put(',');
      }
      first_[depth_] = false;
    }
  }

  void open(char character) noexcept {
    separator();
    put(character);
    if (depth_ + 1U < first_.size()) {
      ++depth_;
      first_[depth_] = true;
    }
  }

  void close(char character) noexcept {
    if (depth_ > 0) {
      --depth_;
    }
    put(character);
  }

  void quoted(std::string_view text) noexcept {
    put('"');
    for (char character : text) {
      const auto byte = static_cast<unsigned char>(character);
      if (character == '"' || character == '\\') {
        put('\\');
        put(character);
      } else if (byte < 0x20U) {
        char escape[8];
        std::snprintf(escape, sizeof(escape), "\\u%04x", byte);
        raw(escape);
      } else {
        put(character);
      }
    }
    put('"');
  }

  char *buffer_;
  std::size_t capacity_;
  std::size_t size_{0};
  std::size_t depth_{0};
  bool after_key_{false};
  bool overflow_{false};
  std::array<bool, 32> first_{};
};

// ------------------------------------------------------------- dashboard

struct Options {
  const char *http_bind{"127.0.0.1"};
  std::uint16_t http_port{8080};
  const char *host{"127.0.0.1"};
  std::uint16_t port{9000};
  const char *user{"trader9"};
  const char *password{"pass"};
  const char *md_host{"127.0.0.1"};
  std::uint16_t md_port{31003};
  std::uint16_t monitor_port{31010};
  const char *web_root{nullptr};
  // Public deployments: the page can watch but not trade or send admin
  // commands; every POST /api/... is refused.
  bool read_only{false};
};

struct HttpClient {
  int fd{-1};
  bool sse{false};
  bool close_after_flush{false};
  std::size_t recv_size{0};
  std::size_t send_size{0};
  std::size_t send_offset{0};
  std::unique_ptr<char[]> recv;
  std::unique_ptr<char[]> send;
};

struct TradePrint {
  std::uint64_t match_id{0};
  std::uint64_t time_ms{0};
  std::size_t symbol_index{0};
  Price price{0};
  Quantity qty{0};
  Side aggressor{Side::BUY};
};

struct HistoryPoint {
  std::uint64_t time_ms{0};
  Price price{0};
};

struct SymbolHistory {
  std::array<HistoryPoint, HISTORY_POINTS> points{};
  std::size_t count{0};
};

enum class OrderState : std::uint8_t { PENDING, LIVE, DONE };

struct OrderRecord {
  OrderId id{0};
  Symbol symbol{};
  Side side{Side::BUY};
  Price price{0};
  Quantity qty{0};
  Quantity remaining{0};
  char type[12]{};
  OrderState state{OrderState::PENDING};
  bool used{false};
};

struct FillRecord {
  std::uint64_t time_ms{0};
  OrderId order_id{0};
  std::uint64_t trade_id{0};
  Symbol symbol{};
  Side side{Side::BUY};
  Price price{0};
  Quantity qty{0};
};

struct LogLine {
  std::uint64_t number{0};
  std::uint64_t time_ms{0};
  std::uint8_t level{0}; // 0 info, 1 good, 2 bad
  char text[200]{};
};

class Dashboard final : public exchange::client::ExchangeClientHandler,
                        public exchange::marketdata::MarketDataListener {
public:
  Dashboard(const Options &options, const char *web_root)
      : options_(options), web_root_(web_root), client_(this),
        feed_(std::make_unique<Feed>()),
        clients_(std::make_unique<HttpClient[]>(MAX_HTTP_CLIENTS)),
        json_buffer_(std::make_unique<char[]>(JSON_BYTES)),
        json_(json_buffer_.get(), JSON_BYTES),
        history_(std::make_unique<SymbolHistory[]>(MAX_SYMBOLS)),
        orders_(std::make_unique<OrderRecord[]>(MAX_ORDERS)) {
    for (std::size_t index = 0; index < MAX_HTTP_CLIENTS; ++index) {
      clients_[index].recv = std::make_unique<char[]>(HTTP_RECV_BYTES);
      clients_[index].send = std::make_unique<char[]>(HTTP_SEND_BYTES);
    }
  }

  int run() {
    if (!exchange::net::initialize()) {
      std::fprintf(stderr, "network initialisation failed\n");
      return 1;
    }
    if (!open_http()) {
      std::fprintf(stderr, "cannot listen on http://%s:%u (port in use?)\n",
                   options_.http_bind, options_.http_port);
      return 1;
    }

    exchange::marketdata::ClientConfig md_config{
        .server_address = options_.md_host,
        .request_port = options_.md_port,
        .multicast_group = {},
        .incremental_port = static_cast<std::uint16_t>(options_.md_port - 2),
        .snapshot_port = static_cast<std::uint16_t>(options_.md_port - 1),
        .interface_address = "0.0.0.0",
    };
    if (!feed_->open(md_config, this)) {
      std::fprintf(stderr, "cannot open market data socket\n");
      return 1;
    }
    open_monitor();

    std::printf("dashboard: http://%s:%u  (gateway %s:%u as %s, market data :%u, "
                "monitor :%u, files from %s%s)\n",
                options_.http_bind, options_.http_port, options_.host,
                options_.port, options_.user, options_.md_port,
                options_.monitor_port, web_root_,
                options_.read_only ? ", read-only" : "");
    std::fflush(stdout);
    log(0, "dashboard started, connecting to the exchange");

    while (!g_stop.load(std::memory_order_acquire)) {
      const Timestamp now = exchange::core::steady_timestamp_now();
      feed_->poll(now);
      service_gateway(now);
      service_monitor(now);
      accept_clients();
      service_clients();
      if (now - last_push_ns_ >= PUSH_INTERVAL_NS) {
        last_push_ns_ = now;
        broadcast_state();
      }
      std::this_thread::sleep_for(std::chrono::milliseconds(1));
    }

    client_.disconnect();
    feed_->close();
    for (std::size_t index = 0; index < MAX_HTTP_CLIENTS; ++index) {
      close_client(clients_[index]);
    }
    exchange::net::close_socket(listen_fd_);
    exchange::net::close_socket(monitor_fd_);
    return 0;
  }

  // ------------------------------------------------ gateway callbacks

  void on_login_ack(const gw::LoginAckMsg &msg) noexcept override {
    participant_id_ = msg.participant_id;
    const std::uint64_t seconds = wall_ms() / 1'000U;
    order_id_base_ = (static_cast<std::uint64_t>(participant_id_) << 40) |
                     ((seconds & 0xFFFFULL) << 24);
    log(1, "logged in to the gateway as %s (participant %u)", options_.user,
        participant_id_);
  }

  void on_order_accepted(const gw::OrderAcceptedMsg &msg) noexcept override {
    OrderRecord *order = find_order(msg.order_id);
    if (order != nullptr && order->state == OrderState::PENDING) {
      order->state = OrderState::LIVE;
    }
    char price[32];
    exchange::client::format_price(msg.price, price, sizeof(price));
    log(0, "ACCEPTED #%llu %s %u %.8s @ %s",
        static_cast<unsigned long long>(msg.order_id),
        msg.side == gw::SIDE_BUY ? "BUY" : "SELL", msg.quantity, msg.symbol, price);
  }

  void on_order_rejected(const gw::OrderRejectedMsg &msg) noexcept override {
    const char *domain = "gateway";
    const char *reason = exchange::client::gateway_reject_name(msg.reason_code);
    if (msg.reason_domain == gw::REJECT_DOMAIN_MATCHING) {
      domain = "matching engine";
      reason = exchange::client::matching_reject_name(msg.reason_code);
    } else if (msg.reason_domain == gw::REJECT_DOMAIN_RISK) {
      domain = "risk";
      reason = exchange::risk::reject_reason_name(
          static_cast<exchange::risk::RiskRejectReason>(msg.reason_code));
    }
    OrderRecord *order = find_order(msg.order_id);
    if (order != nullptr && (msg.rejected_msg_type == gw::MSG_NEW_ORDER ||
                             msg.rejected_msg_type == gw::MSG_NEW_STOP_ORDER)) {
      order->state = OrderState::DONE;
    }
    log(2, "REJECTED #%llu by %s: %s", static_cast<unsigned long long>(msg.order_id),
        domain, reason);
  }

  void on_order_filled(const gw::OrderFilledMsg &msg) noexcept override {
    OrderRecord *order = find_order(msg.order_id);
    if (order != nullptr) {
      order->remaining = msg.remaining_qty;
      if (msg.remaining_qty == 0) {
        order->state = OrderState::DONE;
      }
    }
    char price[32];
    exchange::client::format_price(msg.price, price, sizeof(price));
    if (msg.remaining_qty == 0) {
      log(1, "FILLED #%llu complete, last @ %s",
          static_cast<unsigned long long>(msg.order_id), price);
    } else {
      log(1, "PARTIAL #%llu %u left", static_cast<unsigned long long>(msg.order_id),
          msg.remaining_qty);
    }
  }

  void on_order_canceled(const gw::OrderCanceledMsg &msg) noexcept override {
    OrderRecord *order = find_order(msg.order_id);
    if (order != nullptr) {
      order->state = OrderState::DONE;
      order->remaining = 0;
    }
    log(0, "CANCELED #%llu (%u)", static_cast<unsigned long long>(msg.order_id),
        msg.canceled_qty);
  }

  void on_order_reduced(const gw::OrderReducedMsg &msg) noexcept override {
    OrderRecord *order = find_order(msg.order_id);
    if (order != nullptr) {
      order->remaining = msg.new_quantity;
      order->qty = msg.new_quantity;
    }
    log(0, "REDUCED #%llu to %u", static_cast<unsigned long long>(msg.order_id),
        msg.new_quantity);
  }

  void on_trade(const gw::TradeMsg &msg) noexcept override {
    Symbol symbol{};
    std::memcpy(symbol.data(), msg.symbol, symbol.size());
    record_fill(msg.buy_order_id, msg.trade_id, symbol, Side::BUY, msg.price,
                msg.quantity);
    record_fill(msg.sell_order_id, msg.trade_id, symbol, Side::SELL, msg.price,
                msg.quantity);
  }

  void on_disconnected() noexcept override {
    if (was_logged_in_) {
      log(2, "lost the gateway connection, reconnecting");
    }
    was_logged_in_ = false;
    for (std::size_t index = 0; index < MAX_ORDERS; ++index) {
      orders_[index].used = false;
    }
  }

  // ------------------------------------------- market data callbacks

  void on_market_trade(std::size_t symbol_index, Price price, Quantity qty,
                       Side aggressor, std::uint64_t match_id) noexcept override {
    const std::uint64_t now = wall_ms();
    trades_[trade_count_ % TRADE_RING] = TradePrint{
        .match_id = match_id,
        .time_ms = now,
        .symbol_index = symbol_index,
        .price = price,
        .qty = qty,
        .aggressor = aggressor,
    };
    ++trade_count_;
    if (symbol_index < MAX_SYMBOLS) {
      SymbolHistory &history = history_[symbol_index];
      history.points[history.count % HISTORY_POINTS] =
          HistoryPoint{.time_ms = now, .price = price};
      ++history.count;
    }
  }

  void on_gap(std::uint64_t expected, std::uint64_t received) noexcept override {
    ++feed_gap_events_;
    if (feed_gap_events_ <= 3U || feed_gap_events_ % 25U == 0U) {
      log(0, "feed gap: expected seq %llu, got %llu, asking for a retransmit",
          static_cast<unsigned long long>(expected),
          static_cast<unsigned long long>(received));
    }
  }

  void on_snapshot(std::size_t symbol_count) noexcept override {
    log(0, "market data snapshot applied (%llu symbols)",
        static_cast<unsigned long long>(symbol_count));
  }

private:
  // ----------------------------------------------------------- gateway

  void service_gateway(Timestamp now) noexcept {
    if (!client_.connected()) {
      if (now >= next_connect_ns_) {
        next_connect_ns_ = now + RECONNECT_INTERVAL_NS;
        if (client_.start_connect(options_.host, options_.port)) {
          (void)client_.login(options_.user, options_.password);
        }
      }
      return;
    }
    client_.poll(now);
    if (client_.logged_in()) {
      was_logged_in_ = true;
    }
  }

  // ----------------------------------------------------------- monitor

  void open_monitor() noexcept {
    monitor_fd_ = exchange::net::open_udp_socket();
    sockaddr_in local{};
    if (monitor_fd_ < 0 || !exchange::net::make_address("0.0.0.0", 0, local) ||
        !exchange::net::set_non_blocking(monitor_fd_) ||
        !exchange::net::bind_socket(monitor_fd_, local) ||
        !exchange::net::make_address(options_.md_host, options_.monitor_port,
                                     monitor_address_)) {
      exchange::net::close_socket(monitor_fd_);
      monitor_fd_ = -1;
    }
  }

  void service_monitor(Timestamp now) noexcept {
    if (monitor_fd_ < 0) {
      return;
    }
    if (now - last_monitor_subscribe_ns_ >= MONITOR_SUBSCRIBE_INTERVAL_NS) {
      last_monitor_subscribe_ns_ = now;
      mp::SubscribeMsg subscribe{.header = mp::make_header<mp::SubscribeMsg>(
                                     mp::MSG_SUBSCRIBE)};
      (void)exchange::net::send_to(monitor_fd_, &subscribe, sizeof(subscribe),
                                   monitor_address_);
    }

    std::array<std::uint8_t, 2'048> buffer{};
    for (int iteration = 0; iteration < 64; ++iteration) {
      sockaddr_in from{};
      const exchange::net::ByteCount received =
          exchange::net::recv_from(monitor_fd_, buffer.data(), buffer.size(), from);
      if (received < static_cast<exchange::net::ByteCount>(sizeof(mp::Header))) {
        break;
      }
      const auto length = static_cast<std::size_t>(received);
      const auto header = mp::decode<mp::Header>(buffer.data(), length);
      if (header.magic != mp::MONITOR_MAGIC) {
        continue;
      }
      if (header.msg_type == mp::MSG_STATS && length >= sizeof(mp::StatsMsg)) {
        const bool was_alive = monitor_alive(now);
        stats_ = mp::decode<mp::StatsMsg>(buffer.data(), length);
        have_stats_ = true;
        last_monitor_rx_ns_ = now;
        if (!was_alive) {
          log(1, "receiving exchange statistics on the monitor channel");
        }
      } else if (header.msg_type == mp::MSG_TAPE && length > sizeof(mp::Header)) {
        const auto tape = mp::decode<mp::TapeMsg>(buffer.data(), length);
        const std::size_t count =
            tape.count < mp::MAX_TAPE_ENTRIES ? tape.count : mp::MAX_TAPE_ENTRIES;
        for (std::size_t index = 0; index < count; ++index) {
          const mp::TapeEntry &entry = tape.entries[index];
          if (entry.sequence <= last_tape_sequence_ && last_tape_sequence_ != 0 &&
              entry.sequence + 1'000'000U > last_tape_sequence_) {
            continue; // duplicate
          }
          tape_[tape_count_ % TAPE_RING] = entry;
          ++tape_count_;
          last_tape_sequence_ = entry.sequence;
        }
      }
    }
  }

  [[nodiscard]] bool monitor_alive(Timestamp now) const noexcept {
    return have_stats_ && now - last_monitor_rx_ns_ < MONITOR_STALE_NS;
  }

  bool send_admin(std::uint8_t action, std::uint32_t participant,
                  const Symbol &symbol, std::uint32_t value) noexcept {
    if (monitor_fd_ < 0) {
      return false;
    }
    mp::AdminMsg msg{};
    msg.header = mp::make_header<mp::AdminMsg>(mp::MSG_ADMIN);
    msg.action = action;
    msg.participant_id = participant;
    std::memcpy(msg.symbol, symbol.data(), sizeof(msg.symbol));
    msg.value = value;
    return exchange::net::send_to(monitor_fd_, &msg, sizeof(msg), monitor_address_) ==
           static_cast<exchange::net::ByteCount>(sizeof(msg));
  }

  // -------------------------------------------------------------- http

  bool open_http() noexcept {
    listen_fd_ = exchange::net::open_tcp_socket();
    sockaddr_in address{};
    return listen_fd_ >= 0 && exchange::net::set_reuse_addr(listen_fd_) &&
           exchange::net::make_address(options_.http_bind, options_.http_port,
                                       address) &&
           exchange::net::bind_socket(listen_fd_, address) &&
           exchange::net::listen_socket(listen_fd_, 64) &&
           exchange::net::set_non_blocking(listen_fd_);
  }

  void accept_clients() noexcept {
    for (int iteration = 0; iteration < 16; ++iteration) {
      sockaddr_in from{};
      const int fd = exchange::net::accept_connection(listen_fd_, from);
      if (fd < 0) {
        return;
      }
      HttpClient *slot = nullptr;
      for (std::size_t index = 0; index < MAX_HTTP_CLIENTS; ++index) {
        if (clients_[index].fd < 0) {
          slot = &clients_[index];
          break;
        }
      }
      if (slot == nullptr || !exchange::net::set_non_blocking(fd)) {
        exchange::net::close_socket(fd);
        continue;
      }
      (void)exchange::net::set_tcp_no_delay(fd);
      (void)exchange::net::set_no_sigpipe(fd);
      slot->fd = fd;
      slot->sse = false;
      slot->close_after_flush = false;
      slot->recv_size = 0;
      slot->send_size = 0;
      slot->send_offset = 0;
    }
  }

  void close_client(HttpClient &client) noexcept {
    if (client.fd >= 0) {
      exchange::net::close_socket(client.fd);
    }
    client.fd = -1;
    client.sse = false;
    client.recv_size = 0;
    client.send_size = 0;
    client.send_offset = 0;
  }

  void service_clients() noexcept {
    for (std::size_t index = 0; index < MAX_HTTP_CLIENTS; ++index) {
      HttpClient &client = clients_[index];
      if (client.fd < 0) {
        continue;
      }
      read_client(client);
      if (client.fd >= 0) {
        flush_client(client);
      }
    }
  }

  void read_client(HttpClient &client) noexcept {
    for (;;) {
      if (client.recv_size == HTTP_RECV_BYTES) {
        if (client.sse) {
          client.recv_size = 0; // SSE clients send nothing useful
          continue;
        }
        respond_text(client, 431, "request too large");
        return;
      }
      const exchange::net::ByteCount received = exchange::net::recv_bytes(
          client.fd, client.recv.get() + client.recv_size,
          HTTP_RECV_BYTES - client.recv_size);
      if (received > 0) {
        client.recv_size += static_cast<std::size_t>(received);
        if (!client.sse && !client.close_after_flush) {
          const std::string_view data(client.recv.get(), client.recv_size);
          if (data.find("\r\n\r\n") != std::string_view::npos) {
            handle_request(client, data);
          }
        }
        continue;
      }
      if (received == 0) {
        close_client(client);
        return;
      }
      if (!exchange::net::last_error_would_block()) {
        close_client(client);
      }
      return;
    }
  }

  void flush_client(HttpClient &client) noexcept {
    while (client.send_offset < client.send_size) {
      const exchange::net::ByteCount sent = exchange::net::send_bytes(
          client.fd, client.send.get() + client.send_offset,
          client.send_size - client.send_offset);
      if (sent > 0) {
        client.send_offset += static_cast<std::size_t>(sent);
        continue;
      }
      if (sent < 0 && exchange::net::last_error_would_block()) {
        return;
      }
      close_client(client);
      return;
    }
    client.send_offset = 0;
    client.send_size = 0;
    if (client.close_after_flush) {
      close_client(client);
    }
  }

  // Appends to the client's send buffer; drops clients that cannot keep up.
  bool queue(HttpClient &client, const char *data, std::size_t length) noexcept {
    if (client.fd < 0) {
      return false;
    }
    if (client.send_offset > 0 && client.send_size + length > HTTP_SEND_BYTES) {
      std::memmove(client.send.get(), client.send.get() + client.send_offset,
                   client.send_size - client.send_offset);
      client.send_size -= client.send_offset;
      client.send_offset = 0;
    }
    if (client.send_size + length > HTTP_SEND_BYTES) {
      close_client(client);
      return false;
    }
    std::memcpy(client.send.get() + client.send_size, data, length);
    client.send_size += length;
    return true;
  }

  bool queue(HttpClient &client, std::string_view text) noexcept {
    return queue(client, text.data(), text.size());
  }

  void respond(HttpClient &client, int status, const char *content_type,
               const char *body, std::size_t length) noexcept {
    const char *reason = status == 200   ? "OK"
                         : status == 400 ? "Bad Request"
                         : status == 403 ? "Forbidden"
                         : status == 404 ? "Not Found"
                         : status == 405 ? "Method Not Allowed"
                         : status == 431 ? "Request Header Fields Too Large"
                         : status == 503 ? "Service Unavailable"
                                         : "Error";
    char header[256];
    const int header_length = std::snprintf(
        header, sizeof(header),
        "HTTP/1.1 %d %s\r\nContent-Type: %s\r\nContent-Length: %zu\r\n"
        "Cache-Control: no-store\r\nConnection: close\r\n\r\n",
        status, reason, content_type, length);
    if (queue(client, header, static_cast<std::size_t>(header_length))) {
      (void)queue(client, body, length);
    }
    client.close_after_flush = true;
  }

  void respond_text(HttpClient &client, int status, const char *text) noexcept {
    respond(client, status, "text/plain; charset=utf-8", text, std::strlen(text));
  }

  void respond_json_ok(HttpClient &client, std::uint64_t id = 0) noexcept {
    char body[96];
    const int length =
        id == 0 ? std::snprintf(body, sizeof(body), "{\"ok\":true}")
                : std::snprintf(body, sizeof(body), "{\"ok\":true,\"id\":%llu}",
                                static_cast<unsigned long long>(id));
    respond(client, 200, "application/json", body, static_cast<std::size_t>(length));
  }

  void respond_json_error(HttpClient &client, int status, const char *message) noexcept {
    char body[256];
    const int length =
        std::snprintf(body, sizeof(body), "{\"ok\":false,\"error\":\"%s\"}", message);
    respond(client, status, "application/json", body, static_cast<std::size_t>(length));
  }

  void handle_request(HttpClient &client, std::string_view request) noexcept {
    const std::size_t line_end = request.find("\r\n");
    const std::string_view line = request.substr(0, line_end);
    const std::size_t first_space = line.find(' ');
    const std::size_t second_space =
        first_space == std::string_view::npos ? std::string_view::npos
                                              : line.find(' ', first_space + 1U);
    if (second_space == std::string_view::npos) {
      respond_text(client, 400, "bad request");
      return;
    }
    const std::string_view method = line.substr(0, first_space);
    const std::string_view target =
        line.substr(first_space + 1U, second_space - first_space - 1U);
    const std::size_t question = target.find('?');
    const std::string_view path =
        question == std::string_view::npos ? target : target.substr(0, question);

    if (path.substr(0, 5) == "/api/") {
      if (path == "/api/state" && method == "GET") {
        build_state();
        respond(client, 200, "application/json", json_.data(), json_.size());
        return;
      }
      if (method != "POST") {
        respond_json_error(client, 405, "use POST");
        return;
      }
      if (options_.read_only) {
        respond_json_error(client, 403, "this dashboard is read-only");
        return;
      }
      if (path == "/api/order") {
        api_order(client, target);
      } else if (path == "/api/cancel") {
        api_cancel(client, target);
      } else if (path == "/api/cancel_all") {
        api_cancel_all(client);
      } else if (path == "/api/admin") {
        api_admin(client, target);
      } else if (path == "/api/feed_loss") {
        api_feed_loss(client, target);
      } else {
        respond_json_error(client, 404, "unknown endpoint");
      }
      return;
    }

    if (method != "GET") {
      respond_text(client, 405, "method not allowed");
      return;
    }
    if (path == "/events") {
      start_event_stream(client);
      return;
    }
    serve_file(client, path);
  }

  // ------------------------------------------------------------ static

  static const char *content_type_for(std::string_view path) noexcept {
    const auto ends_with = [path](std::string_view suffix) {
      return path.size() >= suffix.size() &&
             path.substr(path.size() - suffix.size()) == suffix;
    };
    if (ends_with(".html")) return "text/html; charset=utf-8";
    if (ends_with(".js")) return "text/javascript; charset=utf-8";
    if (ends_with(".css")) return "text/css; charset=utf-8";
    if (ends_with(".svg")) return "image/svg+xml";
    if (ends_with(".json")) return "application/json";
    if (ends_with(".png")) return "image/png";
    if (ends_with(".ico")) return "image/x-icon";
    return "application/octet-stream";
  }

  void serve_file(HttpClient &client, std::string_view path) noexcept {
    if (path == "/") {
      path = "/index.html";
    }
    if (path.size() > 128 || path.find("..") != std::string_view::npos) {
      respond_text(client, 404, "not found");
      return;
    }
    for (char character : path) {
      const bool allowed = (character >= 'a' && character <= 'z') ||
                           (character >= 'A' && character <= 'Z') ||
                           (character >= '0' && character <= '9') ||
                           character == '/' || character == '.' ||
                           character == '-' || character == '_';
      if (!allowed) {
        respond_text(client, 404, "not found");
        return;
      }
    }
    char full_path[640];
    std::snprintf(full_path, sizeof(full_path), "%s%.*s", web_root_,
                  static_cast<int>(path.size()), path.data());
    std::FILE *file = std::fopen(full_path, "rb");
    if (file == nullptr) {
      respond_text(client, 404, "not found");
      return;
    }
    std::fseek(file, 0, SEEK_END);
    const long size = std::ftell(file);
    std::fseek(file, 0, SEEK_SET);
    if (size < 0 || static_cast<std::size_t>(size) + 512U > HTTP_SEND_BYTES) {
      std::fclose(file);
      respond_text(client, 404, "file too large");
      return;
    }
    char header[256];
    const int header_length = std::snprintf(
        header, sizeof(header),
        "HTTP/1.1 200 OK\r\nContent-Type: %s\r\nContent-Length: %ld\r\n"
        "Cache-Control: no-store\r\nConnection: close\r\n\r\n",
        content_type_for(path), size);
    if (queue(client, header, static_cast<std::size_t>(header_length))) {
      const std::size_t read =
          std::fread(client.send.get() + client.send_size, 1,
                     static_cast<std::size_t>(size), file);
      client.send_size += read;
    }
    std::fclose(file);
    client.close_after_flush = true;
  }

  // ------------------------------------------------------------ events

  void start_event_stream(HttpClient &client) noexcept {
    client.sse = true;
    client.recv_size = 0;
    (void)queue(client,
                "HTTP/1.1 200 OK\r\nContent-Type: text/event-stream\r\n"
                "Cache-Control: no-store\r\nConnection: keep-alive\r\n\r\n"
                "retry: 1000\n\n");
    build_history();
    if (!json_.overflow()) {
      (void)queue(client, "event: history\ndata: ");
      (void)queue(client, json_.data(), json_.size());
      (void)queue(client, "\n\n");
    }
    build_state();
    if (!json_.overflow()) {
      (void)queue(client, "data: ");
      (void)queue(client, json_.data(), json_.size());
      (void)queue(client, "\n\n");
    }
  }

  void broadcast_state() noexcept {
    bool any = false;
    for (std::size_t index = 0; index < MAX_HTTP_CLIENTS; ++index) {
      any = any || (clients_[index].fd >= 0 && clients_[index].sse);
    }
    if (!any) {
      return;
    }
    build_state();
    if (json_.overflow()) {
      return;
    }
    for (std::size_t index = 0; index < MAX_HTTP_CLIENTS; ++index) {
      HttpClient &client = clients_[index];
      if (client.fd < 0 || !client.sse) {
        continue;
      }
      if (queue(client, "data: ") && queue(client, json_.data(), json_.size())) {
        (void)queue(client, "\n\n");
      }
    }
  }

  void build_history() noexcept {
    json_.reset();
    json_.begin_object();
    json_.key("symbols");
    json_.begin_object();
    for (std::size_t index = 0; index < feed_->symbol_count() && index < MAX_SYMBOLS;
         ++index) {
      const SymbolHistory &history = history_[index];
      json_.key(exchange::core::symbol_view(feed_->book(index).symbol));
      json_.begin_array();
      const std::size_t count =
          history.count < HISTORY_POINTS ? history.count : HISTORY_POINTS;
      for (std::size_t back = count; back > 0; --back) {
        const HistoryPoint &point =
            history.points[(history.count - back) % HISTORY_POINTS];
        json_.begin_array();
        json_.u64(point.time_ms);
        json_.price(point.price);
        json_.end_array();
      }
      json_.end_array();
    }
    json_.end_object();
    json_.end_object();
  }

  const char *feed_state_name() const noexcept {
    switch (feed_->state()) {
    case Feed::State::SYNCED:
      return "synced";
    case Feed::State::GAP:
      return "recovering";
    case Feed::State::UNSYNCED:
      return "syncing";
    case Feed::State::CLOSED:
      return "closed";
    }
    return "closed";
  }

  void build_state() noexcept {
    const Timestamp now = exchange::core::steady_timestamp_now();
    json_.reset();
    json_.begin_object();
    json_.field("now", wall_ms());
    json_.field_bool("read_only", options_.read_only);

    json_.key("user");
    json_.begin_object();
    json_.field_str("name", options_.user);
    json_.field("participant", participant_id_);
    json_.field_bool("logged_in", client_.logged_in());
    json_.end_object();

    json_.key("links");
    json_.begin_object();
    json_.field_bool("gateway", client_.logged_in());
    json_.field_str("feed", feed_state_name());
    json_.field_bool("monitor", monitor_alive(now));
    json_.end_object();

    write_exchange_stats(now);
    write_feed();
    write_symbols();
    write_trades();
    write_tape();
    write_orders();
    write_fills();
    write_positions();
    write_log();
    json_.end_object();
  }

  void write_exchange_stats(Timestamp now) noexcept {
    json_.key("exchange");
    if (!have_stats_) {
      json_.null();
      return;
    }
    const mp::StatsMsg &s = stats_;
    json_.begin_object();
    json_.field_bool("stale", !monitor_alive(now));
    json_.field("uptime_ms", s.uptime_ns / 1'000'000U);
    json_.field("sessions", s.sessions);
    json_.field("inbound", s.inbound_requests);
    json_.field("risk_rejects", s.risk_rejects);
    json_.field("events", s.events);
    json_.field("trades", s.trades);
    json_.field("sequence", s.global_sequence);
    json_.field_bool("halted", s.exchange_halted != 0);
    json_.field("collar_bps", s.collar_bps);
    json_.field("instruments", s.instrument_count);

    json_.key("journal");
    json_.begin_object();
    json_.field_bool("enabled", s.journal_enabled != 0);
    json_.field("records", s.journal_records);
    json_.field("bytes", s.journal_bytes);
    json_.field("syncs", s.journal_syncs);
    json_.field("replayed", s.replayed_records);
    json_.end_object();

    json_.key("md");
    json_.begin_object();
    json_.field("sequence", s.md_sequence);
    json_.field("packets", s.md_packets);
    json_.field("messages", s.md_messages);
    json_.field("snapshots", s.md_snapshots);
    json_.field("subscribers", s.md_subscribers);
    json_.field("retransmit_requests", s.md_retransmit_requests);
    json_.field("retransmit_rejects", s.md_retransmit_rejects);
    json_.end_object();

    json_.key("latency");
    json_.begin_object();
    json_.field("count", s.latency_count);
    json_.field("p50", s.latency_p50_ns);
    json_.field("p90", s.latency_p90_ns);
    json_.field("p99", s.latency_p99_ns);
    json_.field("p999", s.latency_p999_ns);
    json_.field("max", s.latency_max_ns);
    json_.field("mean", s.latency_mean_ns);
    json_.end_object();

    json_.key("rejects");
    json_.begin_object();
    for (std::size_t reason = 1; reason < exchange::risk::RISK_REJECT_REASON_COUNT;
         ++reason) {
      const std::uint32_t count = s.reject_by_reason[reason];
      if (count != 0) {
        json_.field(exchange::risk::reject_reason_name(
                        static_cast<exchange::risk::RiskRejectReason>(reason)),
                    count);
      }
    }
    json_.end_object();

    json_.key("halted_symbols");
    json_.begin_array();
    for (std::size_t index = 0; index < s.halted_symbol_count && index < 16; ++index) {
      Symbol symbol{};
      std::memcpy(symbol.data(), s.halted_symbols[index], symbol.size());
      json_.str(exchange::core::symbol_view(symbol));
    }
    json_.end_array();

    json_.key("killed");
    json_.begin_array();
    for (std::size_t index = 0; index < s.killed_count && index < 16; ++index) {
      json_.u64(s.killed[index]);
    }
    json_.end_array();
    json_.end_object();
  }

  void write_feed() noexcept {
    const exchange::marketdata::ClientStats &stats = feed_->stats();
    json_.key("feed");
    json_.begin_object();
    json_.field_str("state", feed_state_name());
    json_.field("next_seq", feed_->expected_sequence());
    json_.field("packets", stats.packets_received);
    json_.field("messages", stats.messages_applied);
    json_.field("gaps", stats.gaps_detected);
    json_.field("retransmits", stats.retransmits_requested);
    json_.field("retransmit_rejects", stats.retransmit_rejects);
    json_.field("snapshots", stats.snapshots_applied);
    json_.field("losses", stats.simulated_losses);
    json_.field("loss_every", loss_every_);
    json_.end_object();
  }

  void write_levels(const exchange::marketdata::L2Side<4'096> &side) noexcept {
    json_.begin_array();
    for (std::size_t level = 0; level < side.depth() && level < BOOK_DEPTH; ++level) {
      json_.begin_array();
      json_.price(side.at(level).price);
      json_.u64(side.at(level).qty);
      json_.end_array();
    }
    json_.end_array();
  }

  void write_symbols() noexcept {
    json_.key("symbols");
    json_.begin_array();
    for (std::size_t index = 0; index < feed_->symbol_count(); ++index) {
      const Feed::Book &book = feed_->book(index);
      json_.begin_object();
      json_.field_str("s", exchange::core::symbol_view(book.symbol));
      json_.field_str("status",
                      book.status == exchange::marketdata::protocol::STATUS_HALTED
                          ? "halted"
                          : "trading");
      json_.field_price("ref", book.reference_price);
      json_.field_price("tick", book.tick_size);
      json_.field_price("last", book.last_trade_price);
      json_.field("last_qty", book.last_trade_qty);
      json_.field("trades", book.trade_count);
      json_.field("volume", book.traded_volume);
      json_.key("bids");
      write_levels(book.bids);
      json_.key("asks");
      write_levels(book.asks);
      json_.end_object();
    }
    json_.end_array();
  }

  void write_trades() noexcept {
    json_.key("trades");
    json_.begin_array();
    const std::size_t count = trade_count_ < 60U ? trade_count_ : 60U;
    for (std::size_t back = count; back > 0; --back) {
      const TradePrint &trade = trades_[(trade_count_ - back) % TRADE_RING];
      if (trade.symbol_index >= feed_->symbol_count()) {
        continue;
      }
      json_.begin_object();
      json_.field("id", trade.match_id);
      json_.field("t", trade.time_ms);
      json_.field_str("s", exchange::core::symbol_view(
                               feed_->book(trade.symbol_index).symbol));
      json_.field_price("p", trade.price);
      json_.field("q", trade.qty);
      json_.field_str("side", trade.aggressor == Side::BUY ? "buy" : "sell");
      json_.end_object();
    }
    json_.end_array();
  }

  void write_tape() noexcept {
    json_.key("tape");
    json_.begin_array();
    const std::size_t count = tape_count_ < 48U ? tape_count_ : 48U;
    for (std::size_t back = count; back > 0; --back) {
      const mp::TapeEntry &entry = tape_[(tape_count_ - back) % TAPE_RING];
      Symbol symbol{};
      std::memcpy(symbol.data(), entry.symbol, symbol.size());
      json_.begin_object();
      json_.field("seq", entry.sequence);
      json_.field_str("type", event_type_name(entry.event_type));
      json_.field("order", entry.order_id);
      json_.field("other", entry.other_id);
      json_.field_price("p", entry.price);
      json_.field("q", entry.qty);
      json_.field_str("side", entry.side == mp::TAPE_SIDE_BUY    ? "buy"
                              : entry.side == mp::TAPE_SIDE_SELL ? "sell"
                                                                 : "");
      json_.field_str("s", exchange::core::symbol_view(symbol));
      if (entry.event_type ==
          static_cast<std::uint8_t>(exchange::matching::EventType::ORDER_REJECTED)) {
        json_.field_str("reason", exchange::client::matching_reject_name(
                                      static_cast<std::uint16_t>(entry.qty)));
      }
      json_.end_object();
    }
    json_.end_array();
  }

  void write_orders() noexcept {
    json_.key("orders");
    json_.begin_array();
    for (std::size_t index = 0; index < MAX_ORDERS; ++index) {
      const OrderRecord &order = orders_[index];
      if (!order.used || order.state == OrderState::DONE) {
        continue;
      }
      json_.begin_object();
      json_.field("id", order.id);
      json_.field_str("s", exchange::core::symbol_view(order.symbol));
      json_.field_str("side", order.side == Side::BUY ? "buy" : "sell");
      json_.field_str("type", order.type);
      json_.field_price("p", order.price);
      json_.field("q", order.qty);
      json_.field("left", order.remaining);
      json_.field_str("state", order.state == OrderState::LIVE ? "live" : "pending");
      json_.end_object();
    }
    json_.end_array();
  }

  void write_fills() noexcept {
    json_.key("fills");
    json_.begin_array();
    const std::size_t count = fill_count_ < 30U ? fill_count_ : 30U;
    for (std::size_t back = count; back > 0; --back) {
      const FillRecord &fill = fills_[(fill_count_ - back) % FILL_RING];
      json_.begin_object();
      json_.field("t", fill.time_ms);
      json_.field("id", fill.order_id);
      json_.field("trade", fill.trade_id);
      json_.field_str("s", exchange::core::symbol_view(fill.symbol));
      json_.field_str("side", fill.side == Side::BUY ? "buy" : "sell");
      json_.field_price("p", fill.price);
      json_.field("q", fill.qty);
      json_.end_object();
    }
    json_.end_array();
  }

  void write_positions() noexcept {
    std::int64_t realized = 0;
    std::int64_t unrealized = 0;
    json_.key("positions");
    json_.begin_array();
    for (std::size_t index = 0; index < portfolio_.size(); ++index) {
      const exchange::client::Position &position = portfolio_.at(index);
      const std::size_t feed_index = feed_->find_symbol(position.symbol);
      const Price mark =
          feed_index == Feed::INVALID_SYMBOL ? 0 : feed_->book(feed_index).mark_price();
      const std::int64_t open_pnl = position.unrealized(mark);
      realized += position.realized;
      unrealized += open_pnl;
      json_.begin_object();
      json_.field_str("s", exchange::core::symbol_view(position.symbol));
      json_.key("qty");
      json_.i64(position.qty);
      json_.field_price("avg", position.average_price());
      json_.field_price("mark", mark);
      json_.field_price("realized", position.realized);
      json_.field_price("unrealized", open_pnl);
      json_.field("fills", position.fills);
      json_.end_object();
    }
    json_.end_array();
    json_.key("pnl");
    json_.begin_object();
    json_.field_price("realized", realized);
    json_.field_price("unrealized", unrealized);
    json_.end_object();
  }

  void write_log() noexcept {
    json_.key("log");
    json_.begin_array();
    const std::size_t count = log_count_ < 40U ? log_count_ : 40U;
    for (std::size_t back = count; back > 0; --back) {
      const LogLine &line = log_[(log_count_ - back) % LOG_RING];
      json_.begin_object();
      json_.field("n", line.number);
      json_.field("t", line.time_ms);
      json_.field_str("level", line.level == 1   ? "good"
                               : line.level == 2 ? "bad"
                                                 : "info");
      json_.field_str("text", line.text);
      json_.end_object();
    }
    json_.end_array();
  }

  // --------------------------------------------------------------- api

  void api_order(HttpClient &client, std::string_view target) noexcept {
    if (!client_.logged_in()) {
      respond_json_error(client, 503, "not logged in to the gateway yet");
      return;
    }
    char side_text[8];
    char symbol_text[16];
    char qty_text[16];
    char price_text[24];
    char type_text[16];
    char tif_text[8];
    char display_text[16];
    char trigger_text[24];
    const std::string_view side = query_param(target, "side", side_text, sizeof(side_text));
    const std::string_view symbol_name =
        query_param(target, "symbol", symbol_text, sizeof(symbol_text));
    const std::string_view qty_value = query_param(target, "qty", qty_text, sizeof(qty_text));
    const std::string_view price_value =
        query_param(target, "price", price_text, sizeof(price_text));
    std::string_view type = query_param(target, "type", type_text, sizeof(type_text));
    const std::string_view tif = query_param(target, "tif", tif_text, sizeof(tif_text));
    const std::string_view display_value =
        query_param(target, "display", display_text, sizeof(display_text));
    const std::string_view trigger_value =
        query_param(target, "trigger", trigger_text, sizeof(trigger_text));

    if (side != "buy" && side != "sell") {
      respond_json_error(client, 400, "side must be buy or sell");
      return;
    }
    if (symbol_name.empty() || symbol_name.size() > 8) {
      respond_json_error(client, 400, "symbol is required");
      return;
    }
    std::uint64_t qty = 0;
    if (!parse_u64(qty_value, qty) || qty == 0 || qty > 0xFFFFFFFFULL) {
      respond_json_error(client, 400, "quantity must be a positive whole number");
      return;
    }
    if (type.empty()) {
      type = "limit";
    }
    const Side order_side = side == "buy" ? Side::BUY : Side::SELL;
    const Symbol symbol = to_symbol(symbol_name);
    const auto quantity = static_cast<Quantity>(qty);
    Price price = 0;
    Price trigger = 0;
    const bool needs_price = type == "limit" || type == "postonly" ||
                             type == "iceberg" || type == "stoplimit";
    if (needs_price && (!parse_price(price_value, price) || price <= 0)) {
      respond_json_error(client, 400, "price must be a positive number");
      return;
    }
    if ((type == "stop" || type == "stoplimit") &&
        (!parse_price(trigger_value, trigger) || trigger <= 0)) {
      respond_json_error(client, 400, "trigger price is required for stop orders");
      return;
    }

    const OrderId id = next_order_id();
    if (type == "limit") {
      std::uint8_t time_in_force = gw::TIME_IN_FORCE_GTC;
      const char *label = "LIMIT";
      if (tif == "ioc") {
        time_in_force = gw::TIME_IN_FORCE_IOC;
        label = "IOC";
      } else if (tif == "fok") {
        time_in_force = gw::TIME_IN_FORCE_FOK;
        label = "FOK";
      }
      track(id, symbol, order_side, price, quantity, label);
      (void)client_.send_new_order(id, symbol, order_side, price, quantity,
                                   gw::ORDER_TYPE_LIMIT, time_in_force);
    } else if (type == "market") {
      track(id, symbol, order_side, 0, quantity, "MARKET");
      (void)client_.send_new_order(id, symbol, order_side, 0, quantity,
                                   gw::ORDER_TYPE_MARKET, gw::TIME_IN_FORCE_IOC);
    } else if (type == "postonly") {
      track(id, symbol, order_side, price, quantity, "POST_ONLY");
      (void)client_.send_new_order(id, symbol, order_side, price, quantity,
                                   gw::ORDER_TYPE_POST_ONLY, gw::TIME_IN_FORCE_GTC);
    } else if (type == "iceberg") {
      std::uint64_t display = 0;
      if (!parse_u64(display_value, display) || display == 0 || display > qty) {
        respond_json_error(client, 400, "display quantity must be between 1 and the order quantity");
        return;
      }
      track(id, symbol, order_side, price, quantity, "ICEBERG");
      (void)client_.send_new_order(id, symbol, order_side, price, quantity,
                                   gw::ORDER_TYPE_ICEBERG, gw::TIME_IN_FORCE_GTC,
                                   static_cast<Quantity>(display));
    } else if (type == "stop") {
      track(id, symbol, order_side, trigger, quantity, "STOP");
      (void)client_.send_stop_order(id, symbol, order_side, 0, quantity, trigger, false);
    } else if (type == "stoplimit") {
      track(id, symbol, order_side, price, quantity, "STOP_LIMIT");
      (void)client_.send_stop_order(id, symbol, order_side, price, quantity, trigger,
                                    true);
    } else {
      respond_json_error(client, 400, "unknown order type");
      return;
    }
    char price_shown[32];
    exchange::client::format_price(needs_price ? price : trigger, price_shown,
                                   sizeof(price_shown));
    log(0, "SENT #%llu %s %s %llu %.8s%s%s",
        static_cast<unsigned long long>(id), side == "buy" ? "BUY" : "SELL",
        type_text[0] != '\0' ? type_text : "limit", static_cast<unsigned long long>(qty),
        symbol.data(), (needs_price || trigger != 0) ? " @ " : "",
        (needs_price || trigger != 0) ? price_shown : "");
    respond_json_ok(client, id);
  }

  void api_cancel(HttpClient &client, std::string_view target) noexcept {
    char id_text[24];
    std::uint64_t id = 0;
    if (!parse_u64(query_param(target, "id", id_text, sizeof(id_text)), id)) {
      respond_json_error(client, 400, "id is required");
      return;
    }
    OrderRecord *order = find_order(id);
    if (order == nullptr || order->state == OrderState::DONE) {
      respond_json_error(client, 404, "no open order with that id");
      return;
    }
    (void)client_.send_cancel(id, order->symbol);
    respond_json_ok(client, id);
  }

  void api_cancel_all(HttpClient &client) noexcept {
    std::size_t sent = 0;
    for (std::size_t index = 0; index < MAX_ORDERS; ++index) {
      OrderRecord &order = orders_[index];
      if (order.used && order.state != OrderState::DONE) {
        (void)client_.send_cancel(order.id, order.symbol);
        ++sent;
      }
    }
    log(0, "sent %llu cancels", static_cast<unsigned long long>(sent));
    respond_json_ok(client);
  }

  void api_admin(HttpClient &client, std::string_view target) noexcept {
    if (!monitor_alive(exchange::core::steady_timestamp_now())) {
      respond_json_error(client, 503, "the exchange monitor channel is not reachable");
      return;
    }
    char action_text[24];
    char participant_text[16];
    char symbol_text[16];
    char value_text[16];
    const std::string_view action =
        query_param(target, "action", action_text, sizeof(action_text));
    const std::string_view participant_value =
        query_param(target, "participant", participant_text, sizeof(participant_text));
    const std::string_view symbol_value =
        query_param(target, "symbol", symbol_text, sizeof(symbol_text));
    const std::string_view value_value =
        query_param(target, "value", value_text, sizeof(value_text));

    std::uint64_t participant = 0;
    std::uint64_t value = 0;
    const bool has_participant = parse_u64(participant_value, participant) &&
                                 participant < 0xFFFFFFFFULL;
    const bool has_value = parse_u64(value_value, value) && value < 0xFFFFFFFFULL;
    const Symbol symbol = to_symbol(symbol_value);

    std::uint8_t code = 0;
    if (action == "halt") {
      code = mp::ADMIN_HALT;
    } else if (action == "resume") {
      code = mp::ADMIN_RESUME;
    } else if (action == "kill" || action == "revive" || action == "cancel_participant") {
      if (!has_participant) {
        respond_json_error(client, 400, "participant id is required");
        return;
      }
      code = action == "kill"     ? mp::ADMIN_KILL
             : action == "revive" ? mp::ADMIN_REVIVE
                                  : mp::ADMIN_CANCEL_PARTICIPANT;
    } else if (action == "halt_symbol" || action == "resume_symbol") {
      if (symbol_value.empty()) {
        respond_json_error(client, 400, "symbol is required");
        return;
      }
      code = action == "halt_symbol" ? mp::ADMIN_HALT_SYMBOL : mp::ADMIN_RESUME_SYMBOL;
    } else if (action == "cancel_all") {
      code = mp::ADMIN_CANCEL_ALL;
    } else if (action == "collar") {
      if (!has_value) {
        respond_json_error(client, 400, "collar value in bps is required");
        return;
      }
      code = mp::ADMIN_SET_COLLAR;
    } else {
      respond_json_error(client, 400, "unknown admin action");
      return;
    }
    if (!send_admin(code, static_cast<std::uint32_t>(participant), symbol,
                    static_cast<std::uint32_t>(value))) {
      respond_json_error(client, 503, "could not reach the exchange");
      return;
    }
    const std::string_view detail = !participant_value.empty() ? participant_value
                                    : !symbol_value.empty()    ? symbol_value
                                                               : value_value;
    log(0, "admin sent: %.*s %.*s", static_cast<int>(action.size()), action.data(),
        static_cast<int>(detail.size()), detail.data());
    respond_json_ok(client);
  }

  void api_feed_loss(HttpClient &client, std::string_view target) noexcept {
    char every_text[16];
    std::uint64_t every = 0;
    if (!parse_u64(query_param(target, "every", every_text, sizeof(every_text)), every) ||
        every > 100'000U) {
      respond_json_error(client, 400, "every must be 0 (off) or a packet interval");
      return;
    }
    loss_every_ = static_cast<std::uint32_t>(every);
    feed_->set_simulated_loss(loss_every_);
    if (loss_every_ == 0) {
      log(0, "simulated feed packet loss off");
    } else {
      log(0, "simulating feed packet loss: dropping 1 in %u packets", loss_every_);
    }
    respond_json_ok(client);
  }

  // ------------------------------------------------------------- state

  OrderId next_order_id() noexcept {
    return order_id_base_ | (++order_counter_ & 0xFFFFFFULL);
  }

  void track(OrderId id, const Symbol &symbol, Side side, Price price, Quantity qty,
             const char *type) noexcept {
    OrderRecord *slot = nullptr;
    for (std::size_t index = 0; index < MAX_ORDERS; ++index) {
      OrderRecord &candidate = orders_[(order_cursor_ + index) % MAX_ORDERS];
      if (!candidate.used || candidate.state == OrderState::DONE) {
        slot = &candidate;
        order_cursor_ = (order_cursor_ + index + 1U) % MAX_ORDERS;
        break;
      }
    }
    if (slot == nullptr) {
      return;
    }
    *slot = OrderRecord{};
    slot->used = true;
    slot->id = id;
    slot->symbol = symbol;
    slot->side = side;
    slot->price = price;
    slot->qty = qty;
    slot->remaining = qty;
    std::snprintf(slot->type, sizeof(slot->type), "%s", type);
  }

  OrderRecord *find_order(OrderId id) noexcept {
    for (std::size_t index = 0; index < MAX_ORDERS; ++index) {
      if (orders_[index].used && orders_[index].id == id) {
        return &orders_[index];
      }
    }
    return nullptr;
  }

  void record_fill(OrderId order_id, std::uint64_t trade_id, const Symbol &symbol,
                   Side side, Price price, Quantity qty) noexcept {
    if (find_order(order_id) == nullptr) {
      return; // the other side of the trade
    }
    exchange::client::Position *position = portfolio_.find_or_add(symbol);
    if (position != nullptr) {
      position->apply_fill(side, price, qty);
    }
    fills_[fill_count_ % FILL_RING] = FillRecord{
        .time_ms = wall_ms(),
        .order_id = order_id,
        .trade_id = trade_id,
        .symbol = symbol,
        .side = side,
        .price = price,
        .qty = qty,
    };
    ++fill_count_;
    char price_text[32];
    exchange::client::format_price(price, price_text, sizeof(price_text));
    log(1, "FILL #%llu %s %u %.8s @ %s (trade %llu)",
        static_cast<unsigned long long>(order_id), side == Side::BUY ? "BUY" : "SELL",
        qty, symbol.data(), price_text, static_cast<unsigned long long>(trade_id));
  }

  void log(std::uint8_t level, const char *format, ...) noexcept
      __attribute__((format(printf, 3, 4))) {
    LogLine &line = log_[log_count_ % LOG_RING];
    line.number = ++log_number_;
    line.time_ms = wall_ms();
    line.level = level;
    va_list arguments;
    va_start(arguments, format);
    std::vsnprintf(line.text, sizeof(line.text), format, arguments);
    va_end(arguments);
    ++log_count_;
  }

  Options options_;
  const char *web_root_;
  exchange::client::ExchangeClient client_;
  std::unique_ptr<Feed> feed_;
  std::unique_ptr<HttpClient[]> clients_;
  std::unique_ptr<char[]> json_buffer_;
  Json json_;

  int listen_fd_{-1};
  int monitor_fd_{-1};
  sockaddr_in monitor_address_{};
  Timestamp last_push_ns_{0};
  Timestamp next_connect_ns_{0};
  Timestamp last_monitor_subscribe_ns_{0};
  Timestamp last_monitor_rx_ns_{0};
  bool have_stats_{false};
  bool was_logged_in_{false};
  mp::StatsMsg stats_{};

  std::array<mp::TapeEntry, TAPE_RING> tape_{};
  std::uint64_t tape_count_{0};
  std::uint64_t last_tape_sequence_{0};

  std::array<TradePrint, TRADE_RING> trades_{};
  std::uint64_t trade_count_{0};
  std::unique_ptr<SymbolHistory[]> history_;

  std::unique_ptr<OrderRecord[]> orders_;
  std::size_t order_cursor_{0};
  std::array<FillRecord, FILL_RING> fills_{};
  std::uint64_t fill_count_{0};
  exchange::client::Portfolio<MAX_SYMBOLS> portfolio_{};
  exchange::core::ParticipantId participant_id_{0};
  std::uint64_t order_id_base_{0};
  std::uint64_t order_counter_{0};

  std::array<LogLine, LOG_RING> log_{};
  std::uint64_t log_count_{0};
  std::uint64_t log_number_{0};

  std::uint32_t loss_every_{0};
  std::uint64_t feed_gap_events_{0};
};

bool file_exists(const char *path) {
  std::FILE *file = std::fopen(path, "rb");
  if (file == nullptr) {
    return false;
  }
  std::fclose(file);
  return true;
}

// Looks for web/index.html next to the working directory or the executable.
bool find_web_root(const char *explicit_root, const char *argv0, char *out,
                   std::size_t capacity) {
  char probe[700];
  if (explicit_root != nullptr) {
    std::snprintf(out, capacity, "%s", explicit_root);
    std::snprintf(probe, sizeof(probe), "%s/index.html", out);
    return file_exists(probe);
  }
  const char *candidates[] = {"web", "../web", "../../web"};
  for (const char *candidate : candidates) {
    std::snprintf(probe, sizeof(probe), "%s/index.html", candidate);
    if (file_exists(probe)) {
      std::snprintf(out, capacity, "%s", candidate);
      return true;
    }
  }
  // Relative to the executable: build/tools/web_dashboard -> ../../web
  std::string_view exe = argv0 == nullptr ? std::string_view{} : std::string_view(argv0);
  const std::size_t slash = exe.find_last_of("/\\");
  if (slash != std::string_view::npos) {
    const std::string_view dir = exe.substr(0, slash);
    const char *suffixes[] = {"/../../web", "/../web", "/web"};
    for (const char *suffix : suffixes) {
      std::snprintf(out, capacity, "%.*s%s", static_cast<int>(dir.size()), dir.data(),
                    suffix);
      std::snprintf(probe, sizeof(probe), "%s/index.html", out);
      if (file_exists(probe)) {
        return true;
      }
    }
  }
  return false;
}

void print_usage(const char *program) {
  std::printf(
      "usage: %s [options]\n"
      "  --http-port n        dashboard port (default 8080)\n"
      "  --http-bind ip       dashboard address (default 127.0.0.1)\n"
      "  --host ip --port n   gateway (default 127.0.0.1:9000)\n"
      "  --user name          trader the page trades as (default trader9)\n"
      "  --pass secret        password (default pass)\n"
      "  --md-host ip         exchange market data / monitor host (default 127.0.0.1)\n"
      "  --md-port n          market data request port (default 31003)\n"
      "  --monitor-port n     exchange monitor port (default 31010)\n"
      "  --web-root dir       folder containing index.html (default: auto)\n"
      "  --read-only          watch only: no orders or admin commands from the page\n",
      program);
}

} // namespace

int main(int argc, char **argv) {
  Options options;
  for (int index = 1; index < argc; ++index) {
    const std::string_view arg = argv[index];
    if (arg == "--help" || arg == "-h") {
      print_usage(argv[0]);
      return 0;
    }
    if (arg == "--read-only") {
      options.read_only = true;
      continue;
    }
    if (index + 1 >= argc) {
      print_usage(argv[0]);
      return 1;
    }
    const char *value = argv[++index];
    if (arg == "--http-port") {
      options.http_port = static_cast<std::uint16_t>(std::atoi(value));
    } else if (arg == "--http-bind") {
      options.http_bind = value;
    } else if (arg == "--host") {
      options.host = value;
    } else if (arg == "--port") {
      options.port = static_cast<std::uint16_t>(std::atoi(value));
    } else if (arg == "--user") {
      options.user = value;
    } else if (arg == "--pass") {
      options.password = value;
    } else if (arg == "--md-host") {
      options.md_host = value;
    } else if (arg == "--md-port") {
      options.md_port = static_cast<std::uint16_t>(std::atoi(value));
    } else if (arg == "--monitor-port") {
      options.monitor_port = static_cast<std::uint16_t>(std::atoi(value));
    } else if (arg == "--web-root") {
      options.web_root = value;
    } else {
      print_usage(argv[0]);
      return 1;
    }
  }

  static char web_root[600];
  if (!find_web_root(options.web_root, argc > 0 ? argv[0] : nullptr, web_root,
                     sizeof(web_root))) {
    std::fprintf(stderr,
                 "cannot find web/index.html; run from the project folder or pass "
                 "--web-root <dir>\n");
    return 1;
  }

  std::signal(SIGINT, on_signal);
  std::signal(SIGTERM, on_signal);
#if !defined(_WIN32)
  std::signal(SIGPIPE, SIG_IGN);
#endif

  auto dashboard = std::make_unique<Dashboard>(options, web_root);
  return dashboard->run();
}
