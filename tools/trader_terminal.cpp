// trader_terminal: an interactive trading console.
//
//   * logs into the gateway over the binary TCP protocol
//   * subscribes to the UDP market data feed (book, trades, snapshots)
//   * shows execution reports as they arrive, tracks open orders, fills and
//     P&L marked at the market data mid price
//
// Type `help` once connected.

#include <array>
#include <atomic>
#include <chrono>
#include <cstdio>
#include <cstdlib>
#include <cstring>
#include <memory>
#include <string_view>
#include <thread>

#include "client/exchange_client.h"
#include "client/pnl.h"
#include "core/clock.h"
#include "core/spsc_queue.h"
#include "core/types.h"
#include "gateway/protocol.h"
#include "marketdata/md_client.h"
#include "risk/risk_gateway.h"

namespace {

using exchange::core::OrderId;
using exchange::core::Price;
using exchange::core::PRICE_SCALE;
using exchange::core::Quantity;
using exchange::core::Side;
using exchange::core::Symbol;
namespace protocol = exchange::gateway::protocol;

constexpr std::size_t MAX_ORDERS = 8'192;
constexpr std::size_t FILL_LOG = 256;

struct Line {
  char text[160];
};

using LineQueue = exchange::core::SPSCQueue<Line, 64>;
using FeedClient = exchange::marketdata::MarketDataClient<64, 4'096, 256>;

enum class OrderState : std::uint8_t { PENDING, LIVE, DONE };

struct OrderRecord {
  OrderId id{0};
  Symbol symbol{};
  Side side{Side::BUY};
  Price price{0};
  Quantity qty{0};
  Quantity remaining{0};
  std::uint8_t type{0};
  OrderState state{OrderState::PENDING};
  bool used{false};
  char label[12]{};
};

struct FillRecord {
  OrderId order_id{0};
  std::uint64_t trade_id{0};
  Symbol symbol{};
  Side side{Side::BUY};
  Price price{0};
  Quantity qty{0};
};

struct Options {
  const char *host{"127.0.0.1"};
  std::uint16_t port{9000};
  const char *user{"trader1"};
  const char *password{"pass"};
  const char *md_host{"127.0.0.1"};
  std::uint16_t md_port{31003};
  const char *md_multicast{""};
  std::uint32_t md_loss{0};
};

const char *side_name(Side side) { return side == Side::BUY ? "BUY" : "SELL"; }

const char *type_name(std::uint8_t type) {
  switch (type) {
  case protocol::ORDER_TYPE_MARKET:
    return "MKT";
  case protocol::ORDER_TYPE_ICEBERG:
    return "ICE";
  case protocol::ORDER_TYPE_POST_ONLY:
    return "PO";
  case protocol::ORDER_TYPE_STOP:
    return "STP";
  case protocol::ORDER_TYPE_STOP_LIMIT:
    return "STL";
  default:
    return "LMT";
  }
}

void stdin_reader(LineQueue *queue, std::atomic<bool> *running) {
  Line line{};
  while (running->load(std::memory_order_acquire) &&
         std::fgets(line.text, sizeof(line.text), stdin) != nullptr) {
    while (!queue->push(line)) {
      std::this_thread::sleep_for(std::chrono::milliseconds(5));
    }
  }
  Line quit{};
  std::snprintf(quit.text, sizeof(quit.text), "quit\n");
  (void)queue->push(quit);
}

bool parse_price(std::string_view text, Price &out) {
  if (text.empty()) {
    return false;
  }
  Price whole = 0;
  Price fraction = 0;
  Price scale = PRICE_SCALE;
  std::size_t index = 0;
  for (; index < text.size() && text[index] != '.'; ++index) {
    if (text[index] < '0' || text[index] > '9') {
      return false;
    }
    whole = whole * 10 + (text[index] - '0');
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
    }
  }
  out = whole * PRICE_SCALE + fraction;
  return true;
}

class Terminal final : public exchange::client::ExchangeClientHandler,
                       public exchange::marketdata::MarketDataListener {
public:
  explicit Terminal(const Options &options)
      : options_(options), client_(this),
        orders_(std::make_unique<OrderRecord[]>(MAX_ORDERS)),
        feed_(std::make_unique<FeedClient>()) {}

  int run() {
    if (!exchange::net::initialize()) {
      std::fprintf(stderr, "network initialisation failed\n");
      return 1;
    }

    exchange::marketdata::ClientConfig md_config{
        .server_address = options_.md_host,
        .request_port = options_.md_port,
        .multicast_group = options_.md_multicast,
        .incremental_port = static_cast<std::uint16_t>(options_.md_port - 2),
        .snapshot_port = static_cast<std::uint16_t>(options_.md_port - 1),
        .interface_address = "0.0.0.0",
    };
    if (!feed_->open(md_config, this)) {
      std::fprintf(stderr, "cannot open market data socket\n");
      return 1;
    }
    feed_->set_simulated_loss(options_.md_loss);

    if (!client_.connect(options_.host, options_.port)) {
      std::fprintf(stderr, "cannot connect to %s:%u\n", options_.host,
                   options_.port);
      return 1;
    }
    std::printf("connected to %s:%u, logging in as %s...\n", options_.host,
                options_.port, options_.user);
    (void)client_.login(options_.user, options_.password);

    running_.store(true, std::memory_order_release);
    std::thread reader(stdin_reader, &lines_, &running_);

    Line line{};
    while (running_.load(std::memory_order_acquire)) {
      const auto now = exchange::core::steady_timestamp_now();
      client_.poll(now);
      feed_->poll(now);

      if (!client_.connected()) {
        std::printf("disconnected from gateway\n");
        break;
      }

      if (client_.logged_in() && lines_.pop(line)) {
        if (!handle_line(line.text)) {
          break;
        }
        std::fflush(stdout);
      }

      std::this_thread::sleep_for(std::chrono::microseconds(200));
    }

    running_.store(false, std::memory_order_release);
    client_.disconnect();
    feed_->close();
    reader.detach(); // blocked in fgets; process exit reaps it
    return 0;
  }

  // ------------------------------------------------ gateway callbacks

  void on_login_ack(const protocol::LoginAckMsg &msg) noexcept override {
    participant_id_ = msg.participant_id;
    const std::uint64_t seconds =
        static_cast<std::uint64_t>(std::chrono::duration_cast<std::chrono::seconds>(
                                       std::chrono::system_clock::now().time_since_epoch())
                                       .count());
    order_id_base_ = (static_cast<std::uint64_t>(participant_id_) << 40) |
                     ((seconds & 0xFFFFULL) << 24);
    std::printf("logged in: participant %u. type 'help' for commands.\n",
                participant_id_);
    std::fflush(stdout);
  }

  void on_order_accepted(const protocol::OrderAcceptedMsg &msg) noexcept override {
    OrderRecord *order = find_order(msg.order_id);
    if (order != nullptr) {
      order->state = OrderState::LIVE;
    }
    char price[32];
    exchange::client::format_price(msg.price, price, sizeof(price));
    std::printf("ACK      #%llu %s %u %.8s @ %s (%s)\n",
                static_cast<unsigned long long>(msg.order_id),
                msg.side == protocol::SIDE_BUY ? "BUY" : "SELL", msg.quantity,
                msg.symbol, price, type_name(msg.order_type));
  }

  void on_order_rejected(const protocol::OrderRejectedMsg &msg) noexcept override {
    const char *domain = "gateway";
    const char *reason = exchange::client::gateway_reject_name(msg.reason_code);
    if (msg.reason_domain == protocol::REJECT_DOMAIN_MATCHING) {
      domain = "matching";
      reason = exchange::client::matching_reject_name(msg.reason_code);
    } else if (msg.reason_domain == protocol::REJECT_DOMAIN_RISK) {
      domain = "risk";
      reason = exchange::risk::reject_reason_name(
          static_cast<exchange::risk::RiskRejectReason>(msg.reason_code));
    }
    std::printf("REJECT   #%llu by %s: %s\n",
                static_cast<unsigned long long>(msg.order_id), domain, reason);
    OrderRecord *order = find_order(msg.order_id);
    if (order != nullptr && msg.rejected_msg_type == protocol::MSG_NEW_ORDER) {
      order->state = OrderState::DONE;
    }
    if (order != nullptr && msg.rejected_msg_type == protocol::MSG_NEW_STOP_ORDER) {
      order->state = OrderState::DONE;
    }
  }

  void on_order_filled(const protocol::OrderFilledMsg &msg) noexcept override {
    OrderRecord *order = find_order(msg.order_id);
    if (order != nullptr) {
      order->remaining = msg.remaining_qty;
      if (msg.remaining_qty == 0) {
        order->state = OrderState::DONE;
      }
    }
    if (msg.remaining_qty == 0) {
      std::printf("FILLED   #%llu complete\n",
                  static_cast<unsigned long long>(msg.order_id));
    } else {
      std::printf("PARTIAL  #%llu %u remaining\n",
                  static_cast<unsigned long long>(msg.order_id), msg.remaining_qty);
    }
  }

  void on_order_canceled(const protocol::OrderCanceledMsg &msg) noexcept override {
    OrderRecord *order = find_order(msg.order_id);
    if (order != nullptr) {
      order->state = OrderState::DONE;
      order->remaining = 0;
    }
    std::printf("CANCELED #%llu (%u canceled)\n",
                static_cast<unsigned long long>(msg.order_id), msg.canceled_qty);
  }

  void on_order_reduced(const protocol::OrderReducedMsg &msg) noexcept override {
    OrderRecord *order = find_order(msg.order_id);
    if (order != nullptr) {
      order->remaining = msg.new_quantity;
      order->qty = msg.new_quantity;
      order->state = OrderState::LIVE;
    }
    std::printf("REDUCED  #%llu to %u\n",
                static_cast<unsigned long long>(msg.order_id), msg.new_quantity);
  }

  void on_trade(const protocol::TradeMsg &msg) noexcept override {
    Symbol symbol{};
    std::memcpy(symbol.data(), msg.symbol, symbol.size());
    record_fill(msg.buy_order_id, msg.trade_id, symbol, Side::BUY, msg.price,
                msg.quantity);
    record_fill(msg.sell_order_id, msg.trade_id, symbol, Side::SELL, msg.price,
                msg.quantity);
  }

  void on_disconnected() noexcept override {
    std::printf("gateway closed the connection\n");
  }

  // ---------------------------------------------- market data callbacks

  void on_snapshot(std::size_t symbol_count) noexcept override {
    if (!announced_feed_) {
      announced_feed_ = true;
      std::printf("market data synchronised: %zu symbols\n", symbol_count);
    }
  }

  void on_gap(std::uint64_t expected, std::uint64_t received) noexcept override {
    std::printf("market data gap: expected %llu got %llu, requesting retransmit\n",
                static_cast<unsigned long long>(expected),
                static_cast<unsigned long long>(received));
  }

private:
  // --------------------------------------------------------- commands

  bool handle_line(char *text) {
    char *words[8] = {};
    int count = 0;
    for (char *token = std::strtok(text, " \t\r\n"); token != nullptr && count < 8;
         token = std::strtok(nullptr, " \t\r\n")) {
      words[count++] = token;
    }
    if (count == 0) {
      return true;
    }
    const std::string_view verb = words[0];

    if (verb == "quit" || verb == "exit") {
      return false;
    }
    if (verb == "help") {
      print_help();
    } else if ((verb == "buy" || verb == "sell") && count >= 4) {
      submit_limit(verb == "buy" ? Side::BUY : Side::SELL, words, count);
    } else if (verb == "market" && count >= 4) {
      submit_market(words, count);
    } else if (verb == "iceberg" && count >= 6) {
      submit_iceberg(words);
    } else if (verb == "postonly" && count >= 5) {
      submit_post_only(words);
    } else if (verb == "stop" && count >= 5) {
      submit_stop(words, false, count);
    } else if (verb == "stoplimit" && count >= 6) {
      submit_stop(words, true, count);
    } else if (verb == "cancel" && count >= 2) {
      cancel(words[1]);
    } else if (verb == "modify" && count >= 4) {
      modify(words);
    } else if (verb == "orders") {
      print_orders();
    } else if (verb == "fills") {
      print_fills(count >= 2 ? std::atoi(words[1]) : 20);
    } else if (verb == "pos" || verb == "pnl") {
      print_positions();
    } else if (verb == "book" && count >= 2) {
      print_book(words[1], count >= 3 ? std::atoi(words[2]) : 5);
    } else if (verb == "top") {
      print_top();
    } else if (verb == "md") {
      print_feed_stats();
    } else {
      std::printf("unknown command (type help)\n");
    }
    return true;
  }

  void print_help() const {
    std::printf(
        "orders\n"
        "  buy|sell SYM QTY PRICE [gtc|ioc|fok]     limit order (default gtc)\n"
        "  market buy|sell SYM QTY                   market order\n"
        "  iceberg buy|sell SYM QTY PRICE DISPLAY    iceberg (shows DISPLAY)\n"
        "  postonly buy|sell SYM QTY PRICE           post-only limit\n"
        "  stop buy|sell SYM QTY TRIGGER             stop (market when triggered)\n"
        "  stoplimit buy|sell SYM QTY PRICE TRIGGER  stop-limit\n"
        "  cancel ID | cancel all                    cancel\n"
        "  modify ID QTY PRICE                       modify quantity/price\n"
        "views\n"
        "  orders        open orders        fills [n]   recent fills\n"
        "  pos | pnl     positions and P&L  book SYM [n] depth\n"
        "  top           top of book, all symbols\n"
        "  md            feed statistics     quit\n");
  }

  bool parse_side(const char *text, Side &side) const {
    const std::string_view value = text;
    if (value == "buy" || value == "b") {
      side = Side::BUY;
      return true;
    }
    if (value == "sell" || value == "s") {
      side = Side::SELL;
      return true;
    }
    std::printf("expected buy or sell\n");
    return false;
  }

  bool parse_symbol(const char *text, Symbol &symbol) const {
    const std::string_view value = text;
    if (value.empty() || value.size() > 8) {
      std::printf("invalid symbol\n");
      return false;
    }
    symbol = exchange::core::make_symbol(value);
    for (char &character : symbol) {
      if (character >= 'a' && character <= 'z') {
        character = static_cast<char>(character - 'a' + 'A');
      }
    }
    return true;
  }

  bool parse_qty(const char *text, Quantity &qty) const {
    const long long value = std::atoll(text);
    if (value <= 0 || value > 0xFFFFFFFFLL) {
      std::printf("invalid quantity\n");
      return false;
    }
    qty = static_cast<Quantity>(value);
    return true;
  }

  bool parse_price_arg(const char *text, Price &price) const {
    if (!parse_price(text, price) || price <= 0) {
      std::printf("invalid price\n");
      return false;
    }
    return true;
  }

  std::uint8_t parse_tif(const char *text) const {
    if (text == nullptr) {
      return protocol::TIME_IN_FORCE_GTC;
    }
    const std::string_view value = text;
    if (value == "ioc") {
      return protocol::TIME_IN_FORCE_IOC;
    }
    if (value == "fok") {
      return protocol::TIME_IN_FORCE_FOK;
    }
    return protocol::TIME_IN_FORCE_GTC;
  }

  void submit_limit(Side side, char **words, int count) {
    Symbol symbol{};
    Quantity qty = 0;
    Price price = 0;
    if (!parse_symbol(words[1], symbol) || !parse_qty(words[2], qty) ||
        !parse_price_arg(words[3], price)) {
      return;
    }
    const std::uint8_t tif = parse_tif(count >= 5 ? words[4] : nullptr);
    const OrderId id = next_order_id();
    track(id, symbol, side, price, qty, protocol::ORDER_TYPE_LIMIT);
    client_.send_new_order(id, symbol, side, price, qty, protocol::ORDER_TYPE_LIMIT, tif);
    std::printf("sent     #%llu\n", static_cast<unsigned long long>(id));
  }

  void submit_market(char **words, int count) {
    (void)count;
    Side side{};
    Symbol symbol{};
    Quantity qty = 0;
    if (!parse_side(words[1], side) || !parse_symbol(words[2], symbol) ||
        !parse_qty(words[3], qty)) {
      return;
    }
    const OrderId id = next_order_id();
    track(id, symbol, side, 0, qty, protocol::ORDER_TYPE_MARKET);
    client_.send_new_order(id, symbol, side, 0, qty, protocol::ORDER_TYPE_MARKET,
                           protocol::TIME_IN_FORCE_IOC);
    std::printf("sent     #%llu\n", static_cast<unsigned long long>(id));
  }

  void submit_iceberg(char **words) {
    Side side{};
    Symbol symbol{};
    Quantity qty = 0;
    Quantity display = 0;
    Price price = 0;
    if (!parse_side(words[1], side) || !parse_symbol(words[2], symbol) ||
        !parse_qty(words[3], qty) || !parse_price_arg(words[4], price) ||
        !parse_qty(words[5], display)) {
      return;
    }
    const OrderId id = next_order_id();
    track(id, symbol, side, price, qty, protocol::ORDER_TYPE_ICEBERG);
    client_.send_new_order(id, symbol, side, price, qty, protocol::ORDER_TYPE_ICEBERG,
                           protocol::TIME_IN_FORCE_GTC, display);
    std::printf("sent     #%llu\n", static_cast<unsigned long long>(id));
  }

  void submit_post_only(char **words) {
    Side side{};
    Symbol symbol{};
    Quantity qty = 0;
    Price price = 0;
    if (!parse_side(words[1], side) || !parse_symbol(words[2], symbol) ||
        !parse_qty(words[3], qty) || !parse_price_arg(words[4], price)) {
      return;
    }
    const OrderId id = next_order_id();
    track(id, symbol, side, price, qty, protocol::ORDER_TYPE_POST_ONLY);
    client_.send_new_order(id, symbol, side, price, qty, protocol::ORDER_TYPE_POST_ONLY,
                           protocol::TIME_IN_FORCE_GTC);
    std::printf("sent     #%llu\n", static_cast<unsigned long long>(id));
  }

  void submit_stop(char **words, bool stop_limit, int count) {
    (void)count;
    Side side{};
    Symbol symbol{};
    Quantity qty = 0;
    Price limit = 0;
    Price trigger = 0;
    if (!parse_side(words[1], side) || !parse_symbol(words[2], symbol) ||
        !parse_qty(words[3], qty)) {
      return;
    }
    if (stop_limit) {
      if (!parse_price_arg(words[4], limit) || !parse_price_arg(words[5], trigger)) {
        return;
      }
    } else if (!parse_price_arg(words[4], trigger)) {
      return;
    }
    const OrderId id = next_order_id();
    track(id, symbol, side, stop_limit ? limit : trigger, qty,
          stop_limit ? protocol::ORDER_TYPE_STOP_LIMIT : protocol::ORDER_TYPE_STOP);
    client_.send_stop_order(id, symbol, side, limit, qty, trigger, stop_limit);
    std::printf("sent     #%llu\n", static_cast<unsigned long long>(id));
  }

  void cancel(const char *argument) {
    if (std::string_view(argument) == "all") {
      std::size_t sent = 0;
      for (std::size_t index = 0; index < MAX_ORDERS; ++index) {
        OrderRecord &order = orders_[index];
        if (order.used && order.state != OrderState::DONE) {
          client_.send_cancel(order.id, order.symbol);
          ++sent;
        }
      }
      std::printf("sent %zu cancels\n", sent);
      return;
    }
    const OrderId id = static_cast<OrderId>(std::strtoull(argument, nullptr, 10));
    OrderRecord *order = find_order(id);
    if (order == nullptr) {
      std::printf("unknown order id\n");
      return;
    }
    client_.send_cancel(id, order->symbol);
  }

  void modify(char **words) {
    const OrderId id = static_cast<OrderId>(std::strtoull(words[1], nullptr, 10));
    OrderRecord *order = find_order(id);
    if (order == nullptr) {
      std::printf("unknown order id\n");
      return;
    }
    Quantity qty = 0;
    Price price = 0;
    if (!parse_qty(words[2], qty) || !parse_price_arg(words[3], price)) {
      return;
    }
    client_.send_modify(id, order->symbol, price, qty);
  }

  // ------------------------------------------------------------ views

  void print_orders() const {
    std::printf("%-22s %-8s %-4s %10s %8s %8s %-4s %s\n", "ID", "SYMBOL", "SIDE",
                "PRICE", "QTY", "LEFT", "TYPE", "STATE");
    std::size_t shown = 0;
    for (std::size_t index = 0; index < MAX_ORDERS; ++index) {
      const OrderRecord &order = orders_[index];
      if (!order.used || order.state == OrderState::DONE) {
        continue;
      }
      char price[32];
      exchange::client::format_price(order.price, price, sizeof(price));
      std::printf("%-22llu %-8.8s %-4s %10s %8u %8u %-4s %s\n",
                  static_cast<unsigned long long>(order.id),
                  order.symbol.data(), side_name(order.side), price, order.qty,
                  order.remaining, type_name(order.type),
                  order.state == OrderState::LIVE ? "live" : "pending");
      ++shown;
    }
    if (shown == 0) {
      std::printf("no open orders\n");
    }
  }

  void print_fills(int limit) const {
    if (fill_count_ == 0) {
      std::printf("no fills yet\n");
      return;
    }
    const std::size_t available = fill_count_ < FILL_LOG ? fill_count_ : FILL_LOG;
    const std::size_t count =
        limit <= 0 ? available
                   : (static_cast<std::size_t>(limit) < available
                          ? static_cast<std::size_t>(limit)
                          : available);
    for (std::size_t back = count; back > 0; --back) {
      const FillRecord &fill = fills_[(fill_count_ - back) % FILL_LOG];
      char price[32];
      exchange::client::format_price(fill.price, price, sizeof(price));
      std::printf("trade %-8llu #%-20llu %-4s %8u %-8.8s @ %s\n",
                  static_cast<unsigned long long>(fill.trade_id),
                  static_cast<unsigned long long>(fill.order_id),
                  side_name(fill.side), fill.qty, fill.symbol.data(), price);
    }
  }

  void print_positions() const {
    std::printf("%-8s %10s %12s %12s %14s %14s %6s\n", "SYMBOL", "POS", "AVG",
                "MARK", "REALIZED", "UNREALIZED", "FILLS");
    std::int64_t total_realized = 0;
    std::int64_t total_unrealized = 0;
    for (std::size_t index = 0; index < portfolio_.size(); ++index) {
      const exchange::client::Position &position = portfolio_.at(index);
      const std::size_t feed_index = feed_->find_symbol(position.symbol);
      const Price mark = feed_index == FeedClient::INVALID_SYMBOL
                             ? 0
                             : feed_->book(feed_index).mark_price();
      const std::int64_t unrealized = position.unrealized(mark);
      total_realized += position.realized;
      total_unrealized += unrealized;
      char average[32];
      char mark_text[32];
      char realized[32];
      char unrealized_text[32];
      exchange::client::format_price(position.average_price(), average, sizeof(average));
      exchange::client::format_price(mark, mark_text, sizeof(mark_text));
      exchange::client::format_price(position.realized, realized, sizeof(realized));
      exchange::client::format_price(unrealized, unrealized_text, sizeof(unrealized_text));
      std::printf("%-8.8s %10lld %12s %12s %14s %14s %6llu\n",
                  position.symbol.data(), static_cast<long long>(position.qty),
                  average, mark_text, realized, unrealized_text,
                  static_cast<unsigned long long>(position.fills));
    }
    char realized[32];
    char unrealized[32];
    exchange::client::format_price(total_realized, realized, sizeof(realized));
    exchange::client::format_price(total_unrealized, unrealized, sizeof(unrealized));
    std::printf("total realized %s  unrealized %s\n", realized, unrealized);
  }

  void print_book(const char *symbol_text, int depth) const {
    Symbol symbol{};
    if (!parse_symbol(symbol_text, symbol)) {
      return;
    }
    const std::size_t index = feed_->find_symbol(symbol);
    if (index == FeedClient::INVALID_SYMBOL) {
      std::printf("no market data for %.8s yet\n", symbol.data());
      return;
    }
    const FeedClient::Book &book = feed_->book(index);
    char last[32];
    exchange::client::format_price(book.last_trade_price, last, sizeof(last));
    std::printf("%.8s  last %s x %u  status %s\n", book.symbol.data(), last,
                book.last_trade_qty,
                book.status == exchange::marketdata::protocol::STATUS_HALTED
                    ? "HALTED"
                    : "trading");
    std::printf("%12s %12s | %-12s %-12s\n", "BID QTY", "BID", "ASK", "ASK QTY");
    const std::size_t rows = static_cast<std::size_t>(depth <= 0 ? 5 : depth);
    for (std::size_t level = 0; level < rows; ++level) {
      char bid_qty[16] = "";
      char bid_price[32] = "";
      char ask_price[32] = "";
      char ask_qty[16] = "";
      if (level < book.bids.depth()) {
        std::snprintf(bid_qty, sizeof(bid_qty), "%u", book.bids.at(level).qty);
        exchange::client::format_price(book.bids.at(level).price, bid_price,
                                       sizeof(bid_price));
      }
      if (level < book.asks.depth()) {
        exchange::client::format_price(book.asks.at(level).price, ask_price,
                                       sizeof(ask_price));
        std::snprintf(ask_qty, sizeof(ask_qty), "%u", book.asks.at(level).qty);
      }
      if (bid_qty[0] == '\0' && ask_qty[0] == '\0') {
        break;
      }
      std::printf("%12s %12s | %-12s %-12s\n", bid_qty, bid_price, ask_price, ask_qty);
    }
  }

  void print_top() const {
    if (feed_->symbol_count() == 0) {
      std::printf("no market data yet (feed %s)\n",
                  feed_->synchronized() ? "synced" : "syncing");
      return;
    }
    std::printf("%-8s %10s %10s | %-10s %-10s %10s %8s\n", "SYMBOL", "BID QTY",
                "BID", "ASK", "ASK QTY", "LAST", "TRADES");
    for (std::size_t index = 0; index < feed_->symbol_count(); ++index) {
      const FeedClient::Book &book = feed_->book(index);
      char bid[32] = "-";
      char ask[32] = "-";
      char last[32];
      unsigned bid_qty = 0;
      unsigned ask_qty = 0;
      if (book.best_bid() != nullptr) {
        exchange::client::format_price(book.best_bid()->price, bid, sizeof(bid));
        bid_qty = book.best_bid()->qty;
      }
      if (book.best_ask() != nullptr) {
        exchange::client::format_price(book.best_ask()->price, ask, sizeof(ask));
        ask_qty = book.best_ask()->qty;
      }
      exchange::client::format_price(book.last_trade_price, last, sizeof(last));
      std::printf("%-8.8s %10u %10s | %-10s %-10u %10s %8llu\n", book.symbol.data(),
                  bid_qty, bid, ask, ask_qty, last,
                  static_cast<unsigned long long>(book.trade_count));
    }
  }

  void print_feed_stats() const {
    const exchange::marketdata::ClientStats &stats = feed_->stats();
    std::printf("feed: %s, next seq %llu, packets %llu, messages %llu, gaps %llu, "
                "retransmit requests %llu (rejected %llu), snapshots %llu, "
                "simulated losses %llu\n",
                feed_->synchronized() ? "synced" : "syncing",
                static_cast<unsigned long long>(feed_->expected_sequence()),
                static_cast<unsigned long long>(stats.packets_received),
                static_cast<unsigned long long>(stats.messages_applied),
                static_cast<unsigned long long>(stats.gaps_detected),
                static_cast<unsigned long long>(stats.retransmits_requested),
                static_cast<unsigned long long>(stats.retransmit_rejects),
                static_cast<unsigned long long>(stats.snapshots_applied),
                static_cast<unsigned long long>(stats.simulated_losses));
  }

  // ----------------------------------------------------------- state

  OrderId next_order_id() noexcept { return order_id_base_ | (++order_counter_ & 0xFFFFFF); }

  void track(OrderId id, const Symbol &symbol, Side side, Price price, Quantity qty,
             std::uint8_t type) noexcept {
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
    slot->type = type;
    slot->state = OrderState::PENDING;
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
    OrderRecord *order = find_order(order_id);
    if (order == nullptr) {
      return; // the other side of the trade
    }
    exchange::client::Position *position = portfolio_.find_or_add(symbol);
    if (position != nullptr) {
      position->apply_fill(side, price, qty);
    }
    fills_[fill_count_ % FILL_LOG] = FillRecord{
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
    std::printf("FILL     #%llu %s %u %.8s @ %s (trade %llu)\n",
                static_cast<unsigned long long>(order_id), side_name(side), qty,
                symbol.data(), price_text, static_cast<unsigned long long>(trade_id));
  }

  Options options_;
  exchange::client::ExchangeClient client_;
  std::unique_ptr<OrderRecord[]> orders_;
  std::size_t order_cursor_{0};
  std::unique_ptr<FeedClient> feed_;
  LineQueue lines_{};
  std::atomic<bool> running_{false};
  exchange::core::ParticipantId participant_id_{0};
  std::uint64_t order_id_base_{0};
  std::uint64_t order_counter_{0};
  exchange::client::Portfolio<64> portfolio_{};
  std::array<FillRecord, FILL_LOG> fills_{};
  std::size_t fill_count_{0};
  bool announced_feed_{false};
};

void print_usage(const char *program) {
  std::printf("usage: %s [--host ip] [--port n] [--user name] [--pass secret]\n"
              "          [--md-host ip] [--md-port n] [--md-multicast group] "
              "[--md-loss n]\n"
              "  --md-loss n   drop every n-th feed packet to demonstrate gap "
              "recovery\n",
              program);
}

} // namespace

int main(int argc, char **argv) {
  Options options;
  for (int index = 1; index < argc; ++index) {
    const std::string_view arg = argv[index];
    const bool has_value = index + 1 < argc;
    if (arg == "--help" || arg == "-h") {
      print_usage(argv[0]);
      return 0;
    }
    if (!has_value) {
      print_usage(argv[0]);
      return 1;
    }
    const char *value = argv[++index];
    if (arg == "--host") {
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
    } else if (arg == "--md-multicast") {
      options.md_multicast = value;
    } else if (arg == "--md-loss") {
      options.md_loss = static_cast<std::uint32_t>(std::atoi(value));
    } else {
      print_usage(argv[0]);
      return 1;
    }
  }

  Terminal *terminal = new Terminal(options);
  const int result = terminal->run();
  delete terminal;
  return result;
}
