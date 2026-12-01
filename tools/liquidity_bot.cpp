// liquidity_bot: an automated market maker that keeps the market moving.
//
//   * logs in like any trader and listens to the public UDP feed
//   * keeps a fair value per symbol (random walk anchored to the last trade)
//   * quotes several price levels on both sides, re-quoting when its fair
//     value drifts, skewing quotes against its inventory
//   * occasionally crosses the spread with an IOC order so trades print
//
// Several bots with different users and seeds trade against each other.

#include <algorithm>
#include <atomic>
#include <chrono>
#include <csignal>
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
#include "risk/risk_gateway.h"

namespace {

using exchange::core::OrderId;
using exchange::core::Price;
using exchange::core::PRICE_SCALE;
using exchange::core::Quantity;
using exchange::core::Side;
using exchange::core::Symbol;
using exchange::core::Timestamp;
namespace protocol = exchange::gateway::protocol;

constexpr std::size_t MAX_SYMBOLS = 64;
constexpr std::size_t MAX_LEVELS = 5;
constexpr std::size_t MAX_TAKER_ORDERS = 256;

using FeedClient = exchange::marketdata::MarketDataClient<MAX_SYMBOLS, 4'096, 256>;

std::atomic<bool> g_stop{false};

void on_signal(int) { g_stop.store(true, std::memory_order_release); }

struct Options {
  const char *host{"127.0.0.1"};
  std::uint16_t port{9000};
  const char *user{"bot1"};
  const char *password{"pass"};
  const char *md_host{"127.0.0.1"};
  std::uint16_t md_port{31003};
  const char *md_multicast{""};
  const char *symbols{""};
  std::uint32_t rate{200};        // messages per second
  std::uint32_t levels{3};
  std::uint32_t base_size{100};
  std::uint32_t spread_bps{10};
  std::uint32_t aggress_permille{40}; // chance per tick to cross the spread
  std::uint32_t volatility_bps{3};    // fair value step per tick
  std::int64_t max_position{5'000};
  std::uint64_t seed{0};
  bool quiet{false};
};

class Random {
public:
  explicit Random(std::uint64_t seed) noexcept : state_(seed == 0 ? 0x9E3779B97F4A7C15ULL : seed) {}

  std::uint64_t next() noexcept {
    state_ ^= state_ >> 12;
    state_ ^= state_ << 25;
    state_ ^= state_ >> 27;
    return state_ * 0x2545F4914F6CDD1DULL;
  }

  std::uint32_t below(std::uint32_t bound) noexcept {
    return bound == 0 ? 0 : static_cast<std::uint32_t>(next() % bound);
  }

  // Uniform in [-1, 1] scaled by 1'000.
  std::int64_t signed_permille() noexcept {
    return static_cast<std::int64_t>(next() % 2'001) - 1'000;
  }

private:
  std::uint64_t state_;
};

enum class QuoteState : std::uint8_t { EMPTY, PENDING, LIVE, CANCELING };

struct Quote {
  OrderId id{0};
  Price price{0};
  Quantity qty{0};
  QuoteState state{QuoteState::EMPTY};
};

struct SymbolState {
  Symbol symbol{};
  std::size_t feed_index{FeedClient::INVALID_SYMBOL};
  Price fair{0};
  Price tick{100};
  Quantity lot{1};
  bool active{false};
  std::array<std::array<Quote, MAX_LEVELS>, 2> quotes{}; // [side][level]
  std::uint64_t rejects{0};
};

struct TakerOrder {
  OrderId id{0};
  bool used{false};
};

class Bot final : public exchange::client::ExchangeClientHandler,
                  public exchange::marketdata::MarketDataListener {
public:
  explicit Bot(const Options &options)
      : options_(options), client_(this), feed_(std::make_unique<FeedClient>()),
        random_(options.seed != 0
                    ? options.seed
                    : static_cast<std::uint64_t>(
                          std::chrono::steady_clock::now().time_since_epoch().count())) {}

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

    const Timestamp tick_interval_ns =
        options_.rate == 0 ? 5'000'000ULL : 1'000'000'000ULL / options_.rate;
    Timestamp next_action_ns = exchange::core::steady_timestamp_now();
    Timestamp next_report_ns = next_action_ns + 10'000'000'000ULL;
    Timestamp next_connect_ns = 0;
    // Wake about four times per action (between 0.1 and 5 ms); slower
    // bots therefore cost proportionally less CPU.
    const auto idle_sleep = std::chrono::microseconds(
        std::clamp<std::int64_t>(static_cast<std::int64_t>(tick_interval_ns / 4'000U),
                                 100, 5'000));

    while (!g_stop.load(std::memory_order_acquire)) {
      const Timestamp now = exchange::core::steady_timestamp_now();
      feed_->poll(now);

      if (!client_.connected()) {
        if (now >= next_connect_ns) {
          next_connect_ns = now + 1'000'000'000ULL;
          connect();
        }
      } else {
        client_.poll(now);
        if (client_.logged_in() && feed_->synchronized() && now >= next_action_ns) {
          next_action_ns = now + tick_interval_ns;
          act();
        }
      }

      if (now >= next_report_ns) {
        next_report_ns = now + 10'000'000'000ULL;
        report();
      }

      std::this_thread::sleep_for(idle_sleep);
    }

    if (client_.logged_in()) {
      cancel_everything();
      const Timestamp deadline = exchange::core::steady_timestamp_now() + 500'000'000ULL;
      while (exchange::core::steady_timestamp_now() < deadline) {
        client_.poll(exchange::core::steady_timestamp_now());
        std::this_thread::sleep_for(std::chrono::milliseconds(5));
      }
    }
    client_.disconnect();
    feed_->close();
    report();
    return 0;
  }

  // ----------------------------------------------- gateway callbacks

  void on_login_ack(const protocol::LoginAckMsg &msg) noexcept override {
    participant_id_ = msg.participant_id;
    const std::uint64_t seconds =
        static_cast<std::uint64_t>(std::chrono::duration_cast<std::chrono::seconds>(
                                       std::chrono::system_clock::now().time_since_epoch())
                                       .count());
    order_id_base_ = (static_cast<std::uint64_t>(participant_id_) << 40) |
                     ((seconds & 0xFFFFULL) << 24);
    std::printf("[%s] logged in as participant %u\n", options_.user, participant_id_);
    // Quotes from a previous session may still rest in the book.
    cancel_everything();
  }

  void on_order_accepted(const protocol::OrderAcceptedMsg &msg) noexcept override {
    Quote *quote = find_quote(msg.order_id);
    if (quote != nullptr && quote->state == QuoteState::PENDING) {
      quote->state = QuoteState::LIVE;
    }
  }

  void on_order_rejected(const protocol::OrderRejectedMsg &msg) noexcept override {
    ++rejects_;
    SymbolState *symbol = nullptr;
    Quote *quote = find_quote(msg.order_id, &symbol);
    if (quote != nullptr) {
      if (msg.rejected_msg_type == protocol::MSG_NEW_ORDER) {
        quote->state = QuoteState::EMPTY;
      } else if (msg.rejected_msg_type == protocol::MSG_CANCEL_ORDER) {
        quote->state = QuoteState::EMPTY; // already gone
      }
    } else {
      release_taker(msg.order_id);
    }
    if (msg.reason_domain == protocol::REJECT_DOMAIN_RISK) {
      const auto reason = static_cast<exchange::risk::RiskRejectReason>(msg.reason_code);
      if (reason == exchange::risk::RiskRejectReason::PRICE_OUTSIDE_COLLAR &&
          symbol != nullptr) {
        ++symbol->rejects;
        re_anchor(*symbol);
      }
      if (!options_.quiet && msg.reason_code != 0 && (rejects_ % 50) == 1) {
        std::printf("[%s] risk reject: %s\n", options_.user,
                    exchange::risk::reject_reason_name(reason));
      }
    }
  }

  void on_order_filled(const protocol::OrderFilledMsg &msg) noexcept override {
    Quote *quote = find_quote(msg.order_id);
    if (quote != nullptr) {
      if (msg.remaining_qty == 0) {
        quote->state = QuoteState::EMPTY;
      } else {
        quote->qty = msg.remaining_qty;
      }
    } else if (msg.remaining_qty == 0) {
      release_taker(msg.order_id);
    }
  }

  void on_order_canceled(const protocol::OrderCanceledMsg &msg) noexcept override {
    Quote *quote = find_quote(msg.order_id);
    if (quote != nullptr) {
      quote->state = QuoteState::EMPTY;
    } else {
      release_taker(msg.order_id);
    }
  }

  void on_trade(const protocol::TradeMsg &msg) noexcept override {
    Symbol symbol{};
    std::memcpy(symbol.data(), msg.symbol, symbol.size());
    if (is_mine(msg.buy_order_id)) {
      apply_fill(symbol, Side::BUY, msg.price, msg.quantity);
    }
    if (is_mine(msg.sell_order_id)) {
      apply_fill(symbol, Side::SELL, msg.price, msg.quantity);
    }
  }

  void on_disconnected() noexcept override {
    std::printf("[%s] disconnected, will reconnect\n", options_.user);
    for (SymbolState &symbol : symbols_) {
      for (auto &side : symbol.quotes) {
        for (Quote &quote : side) {
          quote.state = quote.state == QuoteState::EMPTY ? QuoteState::EMPTY
                                                         : QuoteState::LIVE;
        }
      }
    }
  }

  // --------------------------------------------- market data callbacks

  void on_snapshot(std::size_t) noexcept override { sync_symbols(); }

  void on_market_trade(std::size_t symbol_index, Price price, Quantity, Side,
                       std::uint64_t) noexcept override {
    for (SymbolState &symbol : symbols_) {
      if (symbol.active && symbol.feed_index == symbol_index) {
        // Drift the fair value a quarter of the way to the print.
        symbol.fair += (price - symbol.fair) / 4;
      }
    }
  }

private:
  // ------------------------------------------------------- lifecycle

  void connect() {
    if (!client_.connect(options_.host, options_.port)) {
      if (!options_.quiet) {
        std::printf("[%s] cannot reach %s:%u, retrying\n", options_.user,
                    options_.host, options_.port);
      }
      return;
    }
    (void)client_.login(options_.user, options_.password);
  }

  void sync_symbols() {
    for (std::size_t index = 0; index < feed_->symbol_count(); ++index) {
      const FeedClient::Book &book = feed_->book(index);
      if (!wants_symbol(book.symbol)) {
        continue;
      }
      SymbolState *state = find_symbol(book.symbol);
      if (state == nullptr) {
        if (symbol_count_ == MAX_SYMBOLS) {
          continue;
        }
        state = &symbols_[symbol_count_++];
        state->symbol = book.symbol;
        state->active = true;
        state->fair = 0;
      }
      state->feed_index = index;
      state->tick = book.tick_size > 0 ? book.tick_size : 100;
      state->lot = book.lot_size > 0 ? book.lot_size : 1;
      if (state->fair == 0) {
        state->fair = book.last_trade_price != 0 ? book.last_trade_price
                                                 : book.reference_price;
      }
    }
  }

  bool wants_symbol(const Symbol &symbol) const {
    if (options_.symbols[0] == '\0') {
      return true;
    }
    const std::string_view name = exchange::core::symbol_view(symbol);
    std::string_view list = options_.symbols;
    while (!list.empty()) {
      const std::size_t comma = list.find(',');
      const std::string_view item =
          comma == std::string_view::npos ? list : list.substr(0, comma);
      if (item == name) {
        return true;
      }
      list = comma == std::string_view::npos ? std::string_view{} : list.substr(comma + 1U);
    }
    return false;
  }

  // ------------------------------------------------------------ brain

  void act() {
    if (symbol_count_ == 0) {
      return;
    }
    SymbolState &symbol = symbols_[cursor_ % symbol_count_];
    ++cursor_;
    if (!symbol.active || symbol.fair <= 0) {
      return;
    }
    const FeedClient::Book &book = feed_->book(symbol.feed_index);
    if (book.status == exchange::marketdata::protocol::STATUS_HALTED) {
      return;
    }

    // Random walk the fair value.
    const std::int64_t step = symbol.fair * options_.volatility_bps / 10'000;
    symbol.fair += step * random_.signed_permille() / 1'000;
    if (book.reference_price > 0) {
      // Gentle mean reversion towards the reference so quotes stay inside the
      // exchange's collar even without prints.
      symbol.fair += (book.reference_price - symbol.fair) / 400;
    }
    if (symbol.fair < symbol.tick * 10) {
      symbol.fair = symbol.tick * 10;
    }

    // Inventory skew: long => quote lower, short => quote higher.
    const exchange::client::Position *position = portfolio_.find(symbol.symbol);
    const std::int64_t inventory = position == nullptr ? 0 : position->qty;
    const std::int64_t half_spread = symbol.fair * options_.spread_bps / 20'000 + symbol.tick;
    const std::int64_t skew = options_.max_position == 0
                                  ? 0
                                  : -(inventory * half_spread) / options_.max_position;
    const Price center = symbol.fair + skew;

    // Occasionally take liquidity to generate prints.
    if (random_.below(1'000) < options_.aggress_permille) {
      take(symbol, book, inventory);
      return;
    }

    // Refresh one quote slot per tick.
    const std::size_t slot = quote_cursor_++ % (2U * options_.levels);
    const Side side = (slot % 2U) == 0 ? Side::BUY : Side::SELL;
    const std::size_t level = slot / 2U;
    refresh_quote(symbol, side, level, center, half_spread, inventory);
  }

  void refresh_quote(SymbolState &symbol, Side side, std::size_t level, Price center,
                     std::int64_t half_spread, std::int64_t inventory) {
    Quote &quote = symbol.quotes[side == Side::BUY ? 0 : 1][level];
    const std::int64_t offset = half_spread * static_cast<std::int64_t>(1 + 2 * level);
    Price desired = side == Side::BUY ? center - offset : center + offset;
    desired = round_to_tick(desired, symbol.tick, side);
    if (desired <= 0) {
      return;
    }

    switch (quote.state) {
    case QuoteState::PENDING:
    case QuoteState::CANCELING:
      return; // wait for the exchange
    case QuoteState::LIVE: {
      const Price drift = quote.price > desired ? quote.price - desired : desired - quote.price;
      if (drift <= symbol.tick * static_cast<Price>(1 + level)) {
        return; // close enough, leave it resting (preserves queue priority)
      }
      quote.state = QuoteState::CANCELING;
      client_.send_cancel(quote.id, symbol.symbol);
      return;
    }
    case QuoteState::EMPTY:
      break;
    }

    // Do not add to a position that is already at the limit.
    if ((side == Side::BUY && inventory >= options_.max_position) ||
        (side == Side::SELL && inventory <= -options_.max_position)) {
      return;
    }

    Quantity qty = options_.base_size * static_cast<Quantity>(1 + level) +
                   random_.below(options_.base_size);
    qty = (qty / symbol.lot) * symbol.lot;
    if (qty == 0) {
      qty = symbol.lot;
    }
    quote.id = next_order_id();
    quote.price = desired;
    quote.qty = qty;
    quote.state = QuoteState::PENDING;
    client_.send_new_order(quote.id, symbol.symbol, side, desired, qty,
                           protocol::ORDER_TYPE_LIMIT, protocol::TIME_IN_FORCE_GTC);
    ++messages_;
  }

  void take(SymbolState &symbol, const FeedClient::Book &book, std::int64_t inventory) {
    const bool buy = inventory < 0 ? random_.below(100) < 65 : random_.below(100) < 35;
    const Side side = buy ? Side::BUY : Side::SELL;
    const exchange::marketdata::L2Level *touch = buy ? book.best_ask() : book.best_bid();
    if (touch == nullptr) {
      return;
    }
    if ((buy && inventory >= options_.max_position) ||
        (!buy && inventory <= -options_.max_position)) {
      return;
    }
    // Self-trade prevention: never lift or hit our own quote.
    for (const Quote &quote : symbol.quotes[buy ? 1 : 0]) {
      if (quote.state != QuoteState::EMPTY && quote.price == touch->price) {
        return;
      }
    }
    Quantity qty = options_.base_size / 2 + random_.below(options_.base_size);
    qty = (qty / symbol.lot) * symbol.lot;
    if (qty == 0) {
      qty = symbol.lot;
    }
    const OrderId id = next_order_id();
    if (!reserve_taker(id)) {
      return;
    }
    client_.send_new_order(id, symbol.symbol, side, touch->price, qty,
                           protocol::ORDER_TYPE_LIMIT, protocol::TIME_IN_FORCE_IOC);
    ++messages_;
    ++taker_orders_;
  }

  void re_anchor(SymbolState &symbol) {
    const FeedClient::Book &book = feed_->book(symbol.feed_index);
    const Price mark = book.mark_price();
    if (mark > 0) {
      symbol.fair = mark;
    }
  }

  void cancel_everything() {
    for (SymbolState &symbol : symbols_) {
      for (auto &side : symbol.quotes) {
        for (Quote &quote : side) {
          if (quote.state == QuoteState::LIVE || quote.state == QuoteState::PENDING) {
            quote.state = QuoteState::CANCELING;
            client_.send_cancel(quote.id, symbol.symbol);
          }
        }
      }
    }
  }

  static Price round_to_tick(Price price, Price tick, Side side) {
    if (tick <= 1) {
      return price;
    }
    const Price down = (price / tick) * tick;
    if (down == price) {
      return price;
    }
    return side == Side::BUY ? down : down + tick;
  }

  // ------------------------------------------------------------ state

  OrderId next_order_id() noexcept { return order_id_base_ | (++order_counter_ & 0xFFFFFF); }

  bool is_mine(OrderId id) const noexcept {
    return (id & ~0xFFFFFFULL) == order_id_base_ || find_quote_const(id) != nullptr;
  }

  const Quote *find_quote_const(OrderId id) const noexcept {
    for (std::size_t index = 0; index < symbol_count_; ++index) {
      for (const auto &side : symbols_[index].quotes) {
        for (const Quote &quote : side) {
          if (quote.state != QuoteState::EMPTY && quote.id == id) {
            return &quote;
          }
        }
      }
    }
    return nullptr;
  }

  Quote *find_quote(OrderId id, SymbolState **owner = nullptr) noexcept {
    for (std::size_t index = 0; index < symbol_count_; ++index) {
      for (auto &side : symbols_[index].quotes) {
        for (Quote &quote : side) {
          if (quote.state != QuoteState::EMPTY && quote.id == id) {
            if (owner != nullptr) {
              *owner = &symbols_[index];
            }
            return &quote;
          }
        }
      }
    }
    return nullptr;
  }

  SymbolState *find_symbol(const Symbol &symbol) noexcept {
    for (std::size_t index = 0; index < symbol_count_; ++index) {
      if (symbols_[index].symbol == symbol) {
        return &symbols_[index];
      }
    }
    return nullptr;
  }

  bool reserve_taker(OrderId id) noexcept {
    for (TakerOrder &taker : takers_) {
      if (!taker.used) {
        taker.used = true;
        taker.id = id;
        return true;
      }
    }
    return false;
  }

  void release_taker(OrderId id) noexcept {
    for (TakerOrder &taker : takers_) {
      if (taker.used && taker.id == id) {
        taker.used = false;
        return;
      }
    }
  }

  void apply_fill(const Symbol &symbol, Side side, Price price, Quantity qty) noexcept {
    exchange::client::Position *position = portfolio_.find_or_add(symbol);
    if (position != nullptr) {
      position->apply_fill(side, price, qty);
    }
    ++fills_;
    volume_ += qty;
  }

  void report() const {
    std::int64_t realized = 0;
    std::int64_t unrealized = 0;
    std::size_t live = 0;
    for (std::size_t index = 0; index < symbol_count_; ++index) {
      for (const auto &side : symbols_[index].quotes) {
        for (const Quote &quote : side) {
          live += quote.state == QuoteState::LIVE ? 1U : 0U;
        }
      }
    }
    for (std::size_t index = 0; index < portfolio_.size(); ++index) {
      const exchange::client::Position &position = portfolio_.at(index);
      const std::size_t feed_index = feed_->find_symbol(position.symbol);
      const Price mark = feed_index == FeedClient::INVALID_SYMBOL
                             ? 0
                             : feed_->book(feed_index).mark_price();
      realized += position.realized;
      unrealized += position.unrealized(mark);
    }
    char realized_text[32];
    char unrealized_text[32];
    exchange::client::format_price(realized, realized_text, sizeof(realized_text));
    exchange::client::format_price(unrealized, unrealized_text, sizeof(unrealized_text));
    std::printf("[%s] %s | symbols %zu | live quotes %zu | sent %llu | fills %llu "
                "(%llu shares) | rejects %llu | pnl realized %s unrealized %s | "
                "feed gaps %llu\n",
                options_.user, client_.logged_in() ? "online" : "offline",
                symbol_count_, live, static_cast<unsigned long long>(messages_),
                static_cast<unsigned long long>(fills_),
                static_cast<unsigned long long>(volume_),
                static_cast<unsigned long long>(rejects_), realized_text,
                unrealized_text,
                static_cast<unsigned long long>(feed_->stats().gaps_detected));
    std::fflush(stdout);
  }

  Options options_;
  exchange::client::ExchangeClient client_;
  std::unique_ptr<FeedClient> feed_;
  Random random_;
  exchange::core::ParticipantId participant_id_{0};
  std::uint64_t order_id_base_{0};
  std::uint64_t order_counter_{0};
  std::array<SymbolState, MAX_SYMBOLS> symbols_{};
  std::size_t symbol_count_{0};
  std::size_t cursor_{0};
  std::size_t quote_cursor_{0};
  std::array<TakerOrder, MAX_TAKER_ORDERS> takers_{};
  exchange::client::Portfolio<MAX_SYMBOLS> portfolio_{};
  std::uint64_t messages_{0};
  std::uint64_t fills_{0};
  std::uint64_t volume_{0};
  std::uint64_t rejects_{0};
  std::uint64_t taker_orders_{0};
};

void print_usage(const char *program) {
  std::printf(
      "usage: %s [options]\n"
      "  --host ip --port n          gateway (default 127.0.0.1:9000)\n"
      "  --user name --pass secret   credentials (default bot1/pass)\n"
      "  --md-host ip --md-port n    market data request port (default 31003)\n"
      "  --md-multicast group        join a multicast feed instead of unicast\n"
      "  --symbols A,B               quote only these symbols (default all)\n"
      "  --rate n                    actions per second (default 200)\n"
      "  --levels n                  quoted levels per side, max 5 (default 3)\n"
      "  --size n                    base quote size (default 100)\n"
      "  --spread-bps n              quoted spread in bps (default 10)\n"
      "  --aggress n                 per-mille chance to cross the spread "
      "(default 40)\n"
      "  --vol-bps n                 fair value step per action in bps "
      "(default 3)\n"
      "  --max-position n            inventory limit per symbol (default 5000)\n"
      "  --seed n                    random seed\n"
      "  --quiet                     fewer log lines\n",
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
    if (arg == "--quiet") {
      options.quiet = true;
      continue;
    }
    if (index + 1 >= argc) {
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
    } else if (arg == "--symbols") {
      options.symbols = value;
    } else if (arg == "--rate") {
      options.rate = static_cast<std::uint32_t>(std::atoi(value));
    } else if (arg == "--levels") {
      const int levels = std::atoi(value);
      options.levels = static_cast<std::uint32_t>(
          levels < 1 ? 1 : (levels > static_cast<int>(MAX_LEVELS) ? MAX_LEVELS : levels));
    } else if (arg == "--size") {
      options.base_size = static_cast<std::uint32_t>(std::atoi(value));
    } else if (arg == "--spread-bps") {
      options.spread_bps = static_cast<std::uint32_t>(std::atoi(value));
    } else if (arg == "--aggress") {
      options.aggress_permille = static_cast<std::uint32_t>(std::atoi(value));
    } else if (arg == "--vol-bps") {
      options.volatility_bps = static_cast<std::uint32_t>(std::atoi(value));
    } else if (arg == "--max-position") {
      options.max_position = std::atoll(value);
    } else if (arg == "--seed") {
      options.seed = std::strtoull(value, nullptr, 10);
    } else {
      print_usage(argv[0]);
      return 1;
    }
  }
  if (options.base_size == 0) {
    options.base_size = 1;
  }

  std::signal(SIGINT, on_signal);
  std::signal(SIGTERM, on_signal);

  Bot *bot = new Bot(options);
  const int result = bot->run();
  delete bot;
  return result;
}
