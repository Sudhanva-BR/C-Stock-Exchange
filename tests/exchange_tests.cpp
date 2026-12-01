// Self-contained test suite (no framework): unit tests for every stage plus
// an end-to-end run of the whole exchange over loopback, including a crash /
// replay cycle.
//
//   ctest --test-dir build --output-on-failure
//   or run build/tests/exchange_tests directly

#include <chrono>
#include <cstdio>
#include <cstdlib>
#include <cstring>
#include <memory>
#include <thread>

#include "client/exchange_client.h"
#include "client/pnl.h"
#include "core/latency_histogram.h"
#include "core/spsc_queue.h"
#include "exchange/exchange.h"
#include "journal/journal.h"
#include "marketdata/l2_book.h"
#include "marketdata/md_client.h"
#include "marketdata/md_protocol.h"
#include "marketdata/md_publisher.h"
#include "matching/matching_engine.h"
#include "risk/risk_gateway.h"
#include "sequencer/sequencer.h"

namespace {

using namespace exchange;
using core::OrderId;
using core::Price;
using core::PRICE_SCALE;
using core::Quantity;
using core::Side;
using core::Symbol;

int g_failures = 0;
int g_checks = 0;

#define CHECK(condition)                                                        \
  do {                                                                          \
    ++g_checks;                                                                 \
    if (!(condition)) {                                                         \
      ++g_failures;                                                             \
      std::printf("  FAIL %s:%d: %s\n", __FILE__, __LINE__, #condition);         \
    }                                                                           \
  } while (0)

#define SECTION(name) std::printf("[test] %s\n", name)

const Symbol AAPL = core::make_symbol("AAPL");
const Symbol MSFT = core::make_symbol("MSFT");

constexpr Price px(double value) {
  return static_cast<Price>(value * static_cast<double>(PRICE_SCALE) + 0.5);
}

using TestEngine = matching::MatchingEngine<1'024, 64, 4'096, 64>;

matching::InboundOrder new_order(OrderId id, const Symbol &symbol, Side side,
                                 Price price, Quantity qty,
                                 core::OrderType type = core::OrderType::GTC,
                                 core::ParticipantId participant = 1,
                                 Price trigger = 0, Quantity display = 0) {
  return matching::InboundOrder{
      .action = matching::RequestAction::ADD,
      .symbol = symbol,
      .order_id = id,
      .side = side,
      .price = price,
      .qty = qty,
      .order_type = type,
      .timestamp = id,
      .participant_id = participant,
      .trigger_price = trigger,
      .display_qty = display,
  };
}

matching::InboundOrder cancel_order(OrderId id, const Symbol &symbol,
                                    core::ParticipantId participant = 1) {
  return matching::InboundOrder{
      .action = matching::RequestAction::CANCEL,
      .symbol = symbol,
      .order_id = id,
      .timestamp = id,
      .participant_id = participant,
  };
}

std::size_t count_type(std::span<const matching::Event> events,
                       matching::EventType type) {
  std::size_t count = 0;
  for (const matching::Event &event : events) {
    count += event.type == type ? 1U : 0U;
  }
  return count;
}

// ------------------------------------------------------------------ units

void test_protocol_sizes() {
  SECTION("protocol layouts");
  CHECK(sizeof(gateway::protocol::NewOrderMsg) == 50);
  CHECK(sizeof(marketdata::protocol::PacketHeader) == 24);
  CHECK(sizeof(marketdata::protocol::LevelUpdateMsg) == 24);
  CHECK(sizeof(marketdata::protocol::TradeMsg) == 32);
  CHECK(sizeof(journal::FileHeader) == 16);
}

void test_spsc_and_histogram() {
  SECTION("spsc queue + latency histogram");
  core::SPSCQueue<int, 4> queue;
  CHECK(queue.push(1) && queue.push(2) && queue.push(3) && queue.push(4));
  CHECK(!queue.push(5));
  int value = 0;
  CHECK(queue.pop(value) && value == 1);
  CHECK(queue.push(5));
  CHECK(queue.pop(value) && value == 2);
  CHECK(queue.pop(value) && value == 3);
  CHECK(queue.pop(value) && value == 4);
  CHECK(queue.pop(value) && value == 5);
  CHECK(!queue.pop(value));

  core::LatencyHistogram histogram;
  for (std::uint64_t sample = 1; sample <= 1'000; ++sample) {
    histogram.record(sample);
  }
  CHECK(histogram.count() == 1'000);
  CHECK(histogram.min() == 1);
  CHECK(histogram.max() == 1'000);
  CHECK(histogram.percentile(50.0) >= 480 && histogram.percentile(50.0) <= 576);
  CHECK(histogram.percentile(99.0) >= 990);
}

void test_l2_side() {
  SECTION("L2 book side ordering");
  marketdata::L2Side<8> bids(Side::BUY);
  bids.set(px(10.0), 100);
  bids.set(px(12.0), 50);
  bids.set(px(11.0), 75);
  CHECK(bids.depth() == 3);
  CHECK(bids.best()->price == px(12.0));
  CHECK(bids.at(2).price == px(10.0));
  CHECK(bids.add(px(11.0), -75) == 0);
  CHECK(bids.depth() == 2);
  CHECK(bids.qty_at(px(10.0)) == 100);
  bids.set(px(12.0), 0);
  CHECK(bids.best()->price == px(10.0));

  marketdata::L2Side<8> asks(Side::SELL);
  asks.set(px(10.0), 1);
  asks.set(px(9.0), 2);
  CHECK(asks.best()->price == px(9.0));
}

void test_matching_with_global_sequence() {
  SECTION("matching engine bound to the sequencer");
  sequencer::Sequencer sequencer;
  TestEngine engine;
  const std::array<Symbol, 2> symbols{AAPL, MSFT};
  engine.prepare_symbols(symbols);
  engine.bind_sequence(sequencer.counter());

  auto events = engine.process_order(new_order(1, AAPL, Side::BUY, px(100.0), 100));
  CHECK(events.size() == 2); // accepted + rested
  CHECK(events[0].type == matching::EventType::ORDER_ACCEPTED);
  CHECK(events[0].payload.order_accepted.sequence_number == 1);
  CHECK(events[1].payload.order_rested.sequence_number == 2);

  events = engine.process_order(new_order(2, MSFT, Side::SELL, px(50.0), 10));
  CHECK(events.size() == 2);
  // A different book continues the same global sequence.
  CHECK(events[0].payload.order_accepted.sequence_number == 3);

  events = engine.process_order(new_order(3, AAPL, Side::SELL, px(99.0), 40));
  CHECK(count_type(events, matching::EventType::TRADE) == 1);
  CHECK(count_type(events, matching::EventType::ORDER_FILLED) == 1);
  CHECK(count_type(events, matching::EventType::ORDER_PARTIALLY_FILLED) == 1);
  const auto *book = engine.find_book(AAPL);
  CHECK(book != nullptr && book->best_bid() != nullptr &&
        book->best_bid()->total_qty == 60);
  CHECK(book->last_trade_price() == px(100.0));

  // IOC remainder is canceled, not rested.
  events = engine.process_order(
      new_order(4, AAPL, Side::SELL, px(100.0), 100, core::OrderType::IOC));
  CHECK(count_type(events, matching::EventType::TRADE) == 1);
  CHECK(count_type(events, matching::EventType::ORDER_CANCELED) == 1);
  CHECK(book->best_bid() == nullptr);

  // Iceberg shows only the display quantity.
  events = engine.process_order(new_order(5, AAPL, Side::BUY, px(100.0), 300,
                                          core::OrderType::ICEBERG, 1, 0, 100));
  CHECK(events.size() == 2);
  CHECK(events[1].payload.order_rested.qty == 100);
  events = engine.process_order(
      new_order(6, AAPL, Side::SELL, px(100.0), 150, core::OrderType::IOC));
  CHECK(count_type(events, matching::EventType::TRADE) == 2);
  CHECK(count_type(events, matching::EventType::ORDER_RESTED) >= 1); // replenish

  // Stop order triggers on the next trade through its price.
  events = engine.process_order(new_order(7, AAPL, Side::SELL, px(0.0), 10,
                                          core::OrderType::STOP, 1, px(99.0)));
  CHECK(events.size() == 1 && events[0].type == matching::EventType::ORDER_ACCEPTED);
  events = engine.process_order(new_order(8, AAPL, Side::BUY, px(98.0), 500));
  events = engine.process_order(
      new_order(9, AAPL, Side::SELL, px(98.0), 200, core::OrderType::IOC));
  // 9 sweeps the iceberg remainder (150 @ 100) and 50 of #8 @ 98, which
  // triggers the stop (#7) that then sells 10 more against #8.
  CHECK(count_type(events, matching::EventType::TRADE) >= 2);
  CHECK(engine.find_book(AAPL)->last_trade_price() == px(98.0));

  // Cancel.
  events = engine.process_order(cancel_order(8, AAPL));
  CHECK(count_type(events, matching::EventType::ORDER_CANCELED) == 1);
  events = engine.process_order(cancel_order(8, AAPL));
  CHECK(count_type(events, matching::EventType::ORDER_REJECTED) == 1);
  CHECK(sequencer.current() > 20);
}

void test_risk_gateway() {
  SECTION("risk gateway");
  risk::RiskLimits limits{};
  limits.collar_bps = 1'000;
  limits.max_order_qty = 1'000;
  limits.max_order_notional = 60'000LL * PRICE_SCALE;
  limits.max_position = 700;
  limits.max_open_orders = 2;
  limits.max_messages_per_second = 100;
  risk::RiskGateway<16, 4, 1'024> risk(limits);
  CHECK(risk.add_instrument(AAPL, px(100.0), px(0.01), 1));
  CHECK(!risk.add_instrument(AAPL, px(100.0)));
  const core::Timestamp now = 1'000'000'000ULL;

  CHECK(risk.check(new_order(1, AAPL, Side::BUY, px(100.0), 10), now) ==
        risk::RiskRejectReason::NONE);
  CHECK(risk.check(new_order(2, MSFT, Side::BUY, px(100.0), 10), now) ==
        risk::RiskRejectReason::UNKNOWN_SYMBOL);
  CHECK(risk.check(new_order(3, AAPL, Side::BUY, px(111.0), 10), now) ==
        risk::RiskRejectReason::PRICE_OUTSIDE_COLLAR);
  CHECK(risk.check(new_order(4, AAPL, Side::BUY, px(109.0), 10), now) ==
        risk::RiskRejectReason::NONE);
  CHECK(risk.check(new_order(5, AAPL, Side::BUY, px(100.0) + 1, 10), now) ==
        risk::RiskRejectReason::INVALID_TICK);
  CHECK(risk.check(new_order(6, AAPL, Side::BUY, px(100.0), 1'001), now) ==
        risk::RiskRejectReason::ORDER_QTY_TOO_LARGE);
  CHECK(risk.check(new_order(7, AAPL, Side::BUY, px(100.0), 700), now) ==
        risk::RiskRejectReason::NOTIONAL_TOO_LARGE);
  CHECK(risk.check(new_order(8, AAPL, Side::BUY, px(100.0), 1), now) ==
        risk::RiskRejectReason::NONE);

  // Rate limit: every message counts, per participant, per one-second window.
  for (int index = 0; index < 100; ++index) {
    CHECK(risk.check(new_order(500 + index, AAPL, Side::BUY, px(100.0), 1,
                               core::OrderType::GTC, 9),
                     now) == risk::RiskRejectReason::NONE);
  }
  CHECK(risk.check(new_order(700, AAPL, Side::BUY, px(100.0), 1,
                             core::OrderType::GTC, 9),
                   now) == risk::RiskRejectReason::MESSAGE_RATE_EXCEEDED);
  const core::Timestamp later = now + 2'000'000'000ULL;
  CHECK(risk.check(new_order(701, AAPL, Side::BUY, px(100.0), 1,
                             core::OrderType::GTC, 9),
                   later) == risk::RiskRejectReason::NONE);

  // Ownership and open-order tracking through events.
  sequencer::Sequencer sequencer;
  TestEngine engine;
  engine.bind_sequence(sequencer.counter());
  const auto order_a = new_order(100, AAPL, Side::BUY, px(100.0), 100, core::OrderType::GTC, 1);
  risk.on_events(order_a, engine.process_order(order_a));
  CHECK(risk.participant(1)->open_orders == 1);
  CHECK(risk.find_order(100) != nullptr);
  CHECK(risk.check(cancel_order(100, AAPL, 2), later) ==
        risk::RiskRejectReason::NOT_ORDER_OWNER);
  CHECK(risk.check(cancel_order(999, AAPL, 1), later) ==
        risk::RiskRejectReason::UNKNOWN_ORDER);
  CHECK(risk.check(cancel_order(100, AAPL, 1), later) == risk::RiskRejectReason::NONE);

  const auto order_b = new_order(101, AAPL, Side::BUY, px(100.0), 100, core::OrderType::GTC, 1);
  risk.on_events(order_b, engine.process_order(order_b));
  CHECK(risk.participant(1)->open_orders == 2);
  CHECK(risk.check(new_order(102, AAPL, Side::BUY, px(100.0), 1, core::OrderType::GTC, 1),
                   later + 1) == risk::RiskRejectReason::TOO_MANY_OPEN_ORDERS);

  // A trade updates positions on both sides and the reference price.
  const auto order_c = new_order(200, AAPL, Side::SELL, px(100.0), 150, core::OrderType::GTC, 2);
  risk.on_events(order_c, engine.process_order(order_c));
  CHECK(risk.position(2, 0) == -150);
  CHECK(risk.position(1, 0) == 150);
  CHECK(risk.participant(1)->open_orders == 1);
  // -150 - 600 = -750 breaches the 700 position limit (notional 54k is fine).
  CHECK(risk.check(new_order(201, AAPL, Side::SELL, px(90.0), 600, core::OrderType::GTC, 2),
                   later + 2) == risk::RiskRejectReason::POSITION_LIMIT);

  // Kill switch.
  risk.halt_exchange();
  CHECK(risk.check(new_order(300, AAPL, Side::BUY, px(100.0), 1, core::OrderType::GTC, 3),
                   later + 3) == risk::RiskRejectReason::EXCHANGE_HALTED);
  CHECK(risk.check(cancel_order(101, AAPL, 1), later + 3) == risk::RiskRejectReason::NONE);
  risk.resume_exchange();
  CHECK(risk.kill_participant(3));
  CHECK(risk.check(new_order(301, AAPL, Side::BUY, px(100.0), 1, core::OrderType::GTC, 3),
                   later + 4) == risk::RiskRejectReason::PARTICIPANT_KILLED);
  CHECK(risk.revive_participant(3));
  CHECK(risk.check(new_order(302, AAPL, Side::BUY, px(100.0), 1, core::OrderType::GTC, 3),
                   later + 5) == risk::RiskRejectReason::NONE);
}

void test_journal_roundtrip() {
  SECTION("journal append / replay / torn tail");
  const char *path = "exchange_tests_journal.bin";
  std::remove(path);

  {
    journal::JournalWriter writer;
    CHECK(writer.open(path, 0));
    sequencer::Sequencer sequencer;
    for (OrderId id = 1; id <= 1'000; ++id) {
      writer.append(sequencer.sequence(
          new_order(id, AAPL, Side::BUY, px(10.0) + static_cast<Price>(id), 1), id));
    }
    CHECK(writer.flush());
    CHECK(writer.sync());
    CHECK(writer.records_written() == 1'000);
  }

  // Append garbage to simulate a torn write.
  {
    std::FILE *file = std::fopen(path, "ab");
    CHECK(file != nullptr);
    if (file != nullptr) {
      const char garbage[13] = "torn-record!";
      std::fwrite(garbage, 1, sizeof(garbage), file);
      std::fclose(file);
    }
  }

  journal::JournalReader reader;
  journal::JournalReader::Result result{};
  std::uint64_t seen = 0;
  core::SequenceNumber last = 0;
  CHECK(reader.replay(
      path,
      [&](const sequencer::SequencedOrder &entry) {
        ++seen;
        CHECK(entry.sequence == last + 1);
        last = entry.sequence;
        CHECK(entry.order.order_id == seen);
        return true;
      },
      result));
  CHECK(result.header_ok);
  CHECK(result.records == 1'000);
  CHECK(result.truncated_tail);
  CHECK(result.valid_bytes ==
        sizeof(journal::FileHeader) + 1'000 * sizeof(journal::JournalRecord));

  // Re-opening truncates the tail and appends cleanly.
  {
    journal::JournalWriter writer;
    CHECK(writer.open(path, result.valid_bytes));
    sequencer::Sequencer sequencer;
    sequencer.restore(1'000);
    writer.append(sequencer.sequence(new_order(1'001, AAPL, Side::SELL, px(10.0), 1), 1));
    writer.close();
  }
  journal::JournalReader::Result second{};
  std::uint64_t count = 0;
  CHECK(reader.replay(
      path, [&](const sequencer::SequencedOrder &) { ++count; return true; }, second));
  CHECK(second.records == 1'001);
  CHECK(!second.truncated_tail);
  std::remove(path);
}

void test_market_data_translation() {
  SECTION("market data publisher builds L2 from engine events");
  using Publisher = marketdata::MarketDataPublisher<4, 64, 1'024, 1'024, 4>;
  auto publisher = std::make_unique<Publisher>();
  CHECK(publisher->add_instrument(AAPL, px(100.0), px(0.01), 1));

  sequencer::Sequencer sequencer;
  TestEngine engine;
  engine.bind_sequence(sequencer.counter());
  auto feed = [&](const matching::InboundOrder &order) {
    for (const matching::Event &event : engine.process_order(order)) {
      publisher->apply_event(event);
    }
  };

  feed(new_order(1, AAPL, Side::BUY, px(100.0), 100));
  feed(new_order(2, AAPL, Side::BUY, px(100.0), 50));
  feed(new_order(3, AAPL, Side::BUY, px(99.0), 10));
  feed(new_order(4, AAPL, Side::SELL, px(101.0), 70));
  const Publisher::Book &book = publisher->book(0);
  CHECK(book.bids.depth() == 2);
  CHECK(book.bids.best()->price == px(100.0) && book.bids.best()->qty == 150);
  CHECK(book.asks.best()->qty == 70);
  const std::uint64_t sequence_before = publisher->sequence();
  CHECK(sequence_before == 4); // one level update per resting order

  feed(new_order(5, AAPL, Side::SELL, px(100.0), 120, core::OrderType::IOC));
  CHECK(book.bids.best()->price == px(100.0) && book.bids.best()->qty == 30);
  CHECK(book.last_trade_price == px(100.0));
  CHECK(book.trade_count == 2);
  CHECK(publisher->sequence() > sequence_before);

  feed(cancel_order(2, AAPL));
  CHECK(book.bids.best()->price == px(99.0));
  CHECK(publisher->tracked_orders() == 2);
}

void test_pnl() {
  SECTION("average-cost P&L");
  client::Position position{};
  position.apply_fill(Side::BUY, px(10.0), 100);
  position.apply_fill(Side::BUY, px(12.0), 100);
  CHECK(position.qty == 200);
  CHECK(position.average_price() == px(11.0));
  position.apply_fill(Side::SELL, px(13.0), 150);
  CHECK(position.qty == 50);
  CHECK(position.realized == px(2.0) * 150);
  position.apply_fill(Side::SELL, px(9.0), 100);
  CHECK(position.qty == -50);
  CHECK(position.realized == px(2.0) * 150 - px(2.0) * 50);
  CHECK(position.average_price() == px(9.0));
  CHECK(position.unrealized(px(8.0)) == px(1.0) * 50);
}

// ------------------------------------------------------------ end to end

struct RecordingHandler final : client::ExchangeClientHandler {
  std::uint64_t accepted{0};
  std::uint64_t rejected{0};
  std::uint64_t filled{0};
  std::uint64_t canceled{0};
  std::uint64_t trades{0};
  gateway::protocol::OrderRejectedMsg last_reject{};
  gateway::protocol::OrderFilledMsg last_fill{};
  gateway::protocol::TradeMsg last_trade{};
  gateway::protocol::OrderCanceledMsg last_cancel{};

  void on_order_accepted(const gateway::protocol::OrderAcceptedMsg &) noexcept override {
    ++accepted;
  }
  void on_order_rejected(const gateway::protocol::OrderRejectedMsg &msg) noexcept override {
    ++rejected;
    last_reject = msg;
  }
  void on_order_filled(const gateway::protocol::OrderFilledMsg &msg) noexcept override {
    ++filled;
    last_fill = msg;
  }
  void on_order_canceled(const gateway::protocol::OrderCanceledMsg &msg) noexcept override {
    ++canceled;
    last_cancel = msg;
  }
  void on_trade(const gateway::protocol::TradeMsg &msg) noexcept override {
    ++trades;
    last_trade = msg;
  }
};

using Feed = marketdata::MarketDataClient<8, 64, 32>;

struct Harness {
  client::ExchangeClient *a{nullptr};
  client::ExchangeClient *b{nullptr};
  Feed *feed{nullptr};

  template <typename Predicate> bool wait_for(Predicate &&predicate, int timeout_ms = 5'000) {
    const auto deadline =
        std::chrono::steady_clock::now() + std::chrono::milliseconds(timeout_ms);
    for (;;) {
      const core::Timestamp now = core::steady_timestamp_now();
      if (a != nullptr) a->poll(now);
      if (b != nullptr) b->poll(now);
      if (feed != nullptr) feed->poll(now);
      if (predicate()) {
        return true;
      }
      if (std::chrono::steady_clock::now() > deadline) {
        return false;
      }
      std::this_thread::sleep_for(std::chrono::milliseconds(1));
    }
  }
};

ExchangeConfig make_config(const char *journal_path) {
  ExchangeConfig config;
  config.gateway_port = 0;
  config.md_request_port = 0;
  config.monitor_port = 0;
  config.busy_poll = false;
  config.gateway_poll_timeout_ns = 1'000'000ULL;
  config.md_snapshot_interval_ns = 200'000'000ULL;
  copy_string(config.journal_path, sizeof(config.journal_path), journal_path);
  config.add_instrument("AAPL", px(189.5));
  config.add_instrument("MSFT", px(415.0));
  return config;
}

void test_end_to_end() {
  SECTION("end to end over loopback (gateway, risk, matching, market data, kill switch)");
  const char *journal_path = "exchange_tests_e2e_journal.bin";
  std::remove(journal_path);

  auto config = std::make_unique<ExchangeConfig>(make_config(journal_path));
  auto exchange_process = std::make_unique<Exchange>(*config, stdout);
  CHECK(exchange_process->start());
  const std::uint16_t port = exchange_process->gateway_port();
  const std::uint16_t md_port = exchange_process->market_data_port();
  CHECK(port != 0 && md_port != 0);

  RecordingHandler handler_a;
  RecordingHandler handler_b;
  // The clients carry large fixed buffers: keep them off the (1 MB on Windows) stack.
  auto client_a_owner = std::make_unique<client::ExchangeClient>(&handler_a);
  auto client_b_owner = std::make_unique<client::ExchangeClient>(&handler_b);
  client::ExchangeClient &client_a = *client_a_owner;
  client::ExchangeClient &client_b = *client_b_owner;
  auto feed = std::make_unique<Feed>();
  Harness harness{&client_a, &client_b, feed.get()};

  CHECK(client_a.connect("127.0.0.1", port));
  CHECK(client_b.connect("127.0.0.1", port));
  client_a.login("trader1", "pass");
  client_b.login("trader2", "pass");
  CHECK(harness.wait_for([&] { return client_a.logged_in() && client_b.logged_in(); }));
  CHECK(client_a.participant_id() == 1 && client_b.participant_id() == 2);

  marketdata::ClientConfig md_config{};
  md_config.request_port = md_port;
  md_config.subscribe_interval_ns = 500'000'000ULL;
  CHECK(feed->open(md_config));
  CHECK(harness.wait_for([&] { return feed->synchronized(); }));

  // Resting bid, then a smaller offer that trades against it.
  client_a.send_new_order(1'001, AAPL, Side::BUY, px(189.0), 100,
                          gateway::protocol::ORDER_TYPE_LIMIT,
                          gateway::protocol::TIME_IN_FORCE_GTC);
  CHECK(harness.wait_for([&] { return handler_a.accepted == 1; }));
  client_b.send_new_order(2'001, AAPL, Side::SELL, px(189.0), 40,
                          gateway::protocol::ORDER_TYPE_LIMIT,
                          gateway::protocol::TIME_IN_FORCE_GTC);
  CHECK(harness.wait_for([&] {
    return handler_b.trades == 1 && handler_a.trades == 1 && handler_b.filled == 1 &&
           handler_a.filled == 1;
  }));
  CHECK(handler_b.last_fill.remaining_qty == 0);
  CHECK(handler_a.last_fill.remaining_qty == 60);
  CHECK(handler_a.last_trade.price == px(189.0) && handler_a.last_trade.quantity == 40);

  // Risk rejects: collar, unknown symbol, ownership.
  client_a.send_new_order(1'002, AAPL, Side::BUY, px(300.0), 10,
                          gateway::protocol::ORDER_TYPE_LIMIT,
                          gateway::protocol::TIME_IN_FORCE_GTC);
  CHECK(harness.wait_for([&] { return handler_a.rejected == 1; }));
  CHECK(handler_a.last_reject.reason_domain == gateway::protocol::REJECT_DOMAIN_RISK);
  CHECK(handler_a.last_reject.reason_code ==
        static_cast<std::uint16_t>(risk::RiskRejectReason::PRICE_OUTSIDE_COLLAR));

  client_a.send_new_order(1'003, core::make_symbol("ZZZZ"), Side::BUY, px(10.0), 10,
                          gateway::protocol::ORDER_TYPE_LIMIT,
                          gateway::protocol::TIME_IN_FORCE_GTC);
  CHECK(harness.wait_for([&] { return handler_a.rejected == 2; }));
  CHECK(handler_a.last_reject.reason_code ==
        static_cast<std::uint16_t>(risk::RiskRejectReason::UNKNOWN_SYMBOL));

  client_b.send_cancel(1'001, AAPL);
  CHECK(harness.wait_for([&] { return handler_b.rejected == 1; }));
  CHECK(handler_b.last_reject.reason_code ==
        static_cast<std::uint16_t>(risk::RiskRejectReason::NOT_ORDER_OWNER));

  // Matching-engine reject still reaches the right client (duplicate id).
  client_b.send_new_order(2'001, AAPL, Side::SELL, px(190.0), 1,
                          gateway::protocol::ORDER_TYPE_LIMIT,
                          gateway::protocol::TIME_IN_FORCE_GTC);
  CHECK(harness.wait_for([&] { return handler_b.rejected == 2; }));
  CHECK(handler_b.last_reject.reason_domain == gateway::protocol::REJECT_DOMAIN_MATCHING);

  // Market data reflects the remaining bid and the trade.
  CHECK(harness.wait_for([&] {
    const std::size_t index = feed->find_symbol(AAPL);
    if (index == Feed::INVALID_SYMBOL) return false;
    const Feed::Book &book = feed->book(index);
    return book.best_bid() != nullptr && book.best_bid()->price == px(189.0) &&
           book.best_bid()->qty == 60 && book.trade_count >= 1;
  }));

  // Kill switch: trader1 is blocked and its resting order canceled.
  CHECK(exchange_process->submit_admin(AdminCommand{
      .action = AdminAction::KILL_PARTICIPANT, .participant_id = 1}));
  CHECK(harness.wait_for([&] { return handler_a.canceled == 1; }));
  CHECK(handler_a.last_cancel.order_id == 1'001 && handler_a.last_cancel.canceled_qty == 60);
  CHECK(harness.wait_for([&] {
    const std::size_t index = feed->find_symbol(AAPL);
    return index != Feed::INVALID_SYMBOL && feed->book(index).best_bid() == nullptr;
  }));
  client_a.send_new_order(1'004, AAPL, Side::BUY, px(189.0), 10,
                          gateway::protocol::ORDER_TYPE_LIMIT,
                          gateway::protocol::TIME_IN_FORCE_GTC);
  CHECK(harness.wait_for([&] { return handler_a.rejected == 3; }));
  CHECK(handler_a.last_reject.reason_code ==
        static_cast<std::uint16_t>(risk::RiskRejectReason::PARTICIPANT_KILLED));
  CHECK(exchange_process->submit_admin(AdminCommand{
      .action = AdminAction::REVIVE_PARTICIPANT, .participant_id = 1}));

  // Monitor channel: statistics arrive, and an admin halt round-trips.
  {
    namespace mp = monitor::protocol;
    const int monitor_fd = net::open_udp_socket();
    sockaddr_in local{};
    sockaddr_in remote{};
    CHECK(monitor_fd >= 0 && net::make_address("127.0.0.1", 0, local) &&
          net::set_non_blocking(monitor_fd) && net::bind_socket(monitor_fd, local) &&
          net::make_address("127.0.0.1", exchange_process->monitor_port(), remote));
    const mp::SubscribeMsg subscribe{
        .header = mp::make_header<mp::SubscribeMsg>(mp::MSG_SUBSCRIBE)};
    CHECK(net::send_to(monitor_fd, &subscribe, sizeof(subscribe), remote) ==
          static_cast<net::ByteCount>(sizeof(subscribe)));

    mp::StatsMsg stats{};
    bool saw_tape = false;
    const auto receive_stats = [&](auto &&predicate) {
      return harness.wait_for([&] {
        std::array<std::uint8_t, 2'048> buffer{};
        sockaddr_in from{};
        for (;;) {
          const net::ByteCount received =
              net::recv_from(monitor_fd, buffer.data(), buffer.size(), from);
          if (received < static_cast<net::ByteCount>(sizeof(mp::Header))) {
            return false;
          }
          const auto header = mp::decode<mp::Header>(
              buffer.data(), static_cast<std::size_t>(received));
          if (header.msg_type == mp::MSG_TAPE) {
            saw_tape = true;
          }
          if (header.msg_type == mp::MSG_STATS) {
            stats = mp::decode<mp::StatsMsg>(buffer.data(),
                                             static_cast<std::size_t>(received));
            if (predicate()) {
              return true;
            }
          }
        }
      });
    };
    CHECK(receive_stats([&] { return stats.trades >= 1 && stats.inbound_requests >= 5; }));
    CHECK(stats.instrument_count == 2);
    CHECK(stats.latency_count >= 1);
    CHECK(stats.reject_by_reason[static_cast<std::size_t>(
              risk::RiskRejectReason::PRICE_OUTSIDE_COLLAR)] >= 1);

    mp::AdminMsg halt{};
    halt.header = mp::make_header<mp::AdminMsg>(mp::MSG_ADMIN);
    halt.action = mp::ADMIN_HALT;
    CHECK(net::send_to(monitor_fd, &halt, sizeof(halt), remote) ==
          static_cast<net::ByteCount>(sizeof(halt)));
    CHECK(receive_stats([&] { return stats.exchange_halted == 1; }));
    halt.action = mp::ADMIN_RESUME;
    (void)net::send_to(monitor_fd, &halt, sizeof(halt), remote);
    CHECK(receive_stats([&] { return stats.exchange_halted == 0; }));
    // The tape follows the first stats packet sent to a new subscriber.
    CHECK(saw_tape);
    net::close_socket(monitor_fd);
  }

  // Leave a resting offer in MSFT, then "crash".
  client_b.send_new_order(2'002, MSFT, Side::SELL, px(416.0), 50,
                          gateway::protocol::ORDER_TYPE_LIMIT,
                          gateway::protocol::TIME_IN_FORCE_GTC);
  CHECK(harness.wait_for([&] { return handler_b.accepted == 2; }));

  feed->close();
  client_a.disconnect();
  client_b.disconnect();
  exchange_process->stop();
  exchange_process.reset();

  // Restart: the journal is replayed and the MSFT offer is back.
  SECTION("restart with journal replay");
  exchange_process = std::make_unique<Exchange>(*config, stdout);
  CHECK(exchange_process->start());
  const std::uint16_t port2 = exchange_process->gateway_port();
  const std::uint16_t md_port2 = exchange_process->market_data_port();

  RecordingHandler handler_c;
  auto client_c_owner = std::make_unique<client::ExchangeClient>(&handler_c);
  client::ExchangeClient &client_c = *client_c_owner;
  auto feed2 = std::make_unique<Feed>();
  Harness harness2{&client_c, nullptr, feed2.get()};
  CHECK(client_c.connect("127.0.0.1", port2));
  client_c.login("trader1", "pass");
  CHECK(harness2.wait_for([&] { return client_c.logged_in(); }));

  marketdata::ClientConfig md_config2{};
  md_config2.request_port = md_port2;
  CHECK(feed2->open(md_config2));
  CHECK(harness2.wait_for([&] {
    if (!feed2->synchronized()) return false;
    const std::size_t index = feed2->find_symbol(MSFT);
    if (index == Feed::INVALID_SYMBOL) return false;
    const Feed::Book &book = feed2->book(index);
    return book.best_ask() != nullptr && book.best_ask()->price == px(416.0) &&
           book.best_ask()->qty == 50;
  }));

  // Trading against the replayed order proves the book itself was restored.
  client_c.send_new_order(3'001, MSFT, Side::BUY, px(416.0), 50,
                          gateway::protocol::ORDER_TYPE_LIMIT,
                          gateway::protocol::TIME_IN_FORCE_GTC);
  CHECK(harness2.wait_for([&] { return handler_c.trades == 1 && handler_c.filled == 1; }));
  CHECK(handler_c.last_trade.sell_order_id == 2'002);
  CHECK(handler_c.last_fill.remaining_qty == 0);

  feed2->close();
  client_c.disconnect();
  exchange_process->stop();
  exchange_process.reset();
  std::remove(journal_path);
}

} // namespace

int main() {
  test_protocol_sizes();
  test_spsc_and_histogram();
  test_l2_side();
  test_matching_with_global_sequence();
  test_risk_gateway();
  test_journal_roundtrip();
  test_market_data_translation();
  test_pnl();
  test_end_to_end();

  std::printf("%d checks, %d failures\n", g_checks, g_failures);
  return g_failures == 0 ? 0 : 1;
}
