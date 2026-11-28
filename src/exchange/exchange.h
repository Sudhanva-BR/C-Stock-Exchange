#pragma once

// The exchange process: wires every box of the architecture together.
//
//   traders ──TCP──▶ gateway thread ──SPSC──▶ engine thread ──SPSC──▶ gateway
//                                               │  risk              (exec reports)
//                                               │  sequencer ──SPSC──▶ journal thread
//                                               │  matching
//                                               └──SPSC──▶ market data thread ──UDP──▶ terminal / bot
//
// Thread model (four threads, every hand-off is a single-producer /
// single-consumer ring, no locks, no allocation after start-up):
//
//   gateway      accepts sessions, parses the binary protocol, sends reports
//   engine       risk check -> global sequence -> journal queue -> matching
//                -> fan-out of events to gateway + market data queues
//   journal      drains the sequenced inbound stream to an append-only file
//   market data  rebuilds the L2 book from events, publishes UDP packets
//
// Crash recovery: on start the journal is replayed through the matching
// engine (risk/positions and market data books are rebuilt from the same
// events) before any socket is opened.

#include <algorithm>
#include <array>
#include <atomic>
#include <cstddef>
#include <cstdint>
#include <cstdio>
#include <cstring>
#include <ctime>
#include <memory>
#include <span>
#include <string_view>
#include <thread>

#include "core/clock.h"
#include "core/latency_histogram.h"
#include "core/spsc_queue.h"
#include "core/thread_utils.h"
#include "core/types.h"
#include "exchange/authenticator.h"
#include "exchange/config.h"
#include "gateway/gateway.h"
#include "journal/journal.h"
#include "marketdata/md_publisher.h"
#include "matching/matching_engine.h"
#include "risk/risk_gateway.h"
#include "sequencer/sequencer.h"

namespace exchange {

enum class AdminAction : std::uint8_t {
  HALT_EXCHANGE,
  RESUME_EXCHANGE,
  KILL_PARTICIPANT,
  REVIVE_PARTICIPANT,
  HALT_SYMBOL,
  RESUME_SYMBOL,
  CANCEL_ALL,
  CANCEL_PARTICIPANT,
  SET_COLLAR_BPS,
  PRINT_LATENCY,
  PRINT_BOOK,
  PRINT_PARTICIPANT,
};

struct AdminCommand {
  AdminAction action{AdminAction::PRINT_LATENCY};
  core::ParticipantId participant_id{0};
  core::Symbol symbol{};
  std::uint32_t value{0};
};

struct StatusChange {
  core::Symbol symbol{};
  std::uint8_t status{0};
};

static_assert(std::is_trivially_copyable_v<AdminCommand>);
static_assert(std::is_trivially_copyable_v<StatusChange>);

class Exchange {
public:
  using Engine = matching::MatchingEngine<BOOK_ORDER_CAPACITY, BOOK_LEVEL_CAPACITY,
                                          BOOK_EVENT_CAPACITY, BOOK_STOP_CAPACITY>;
  using Risk = risk::RiskGateway<MAX_PARTICIPANTS, MAX_SYMBOLS,
                                 RISK_ORDER_TRACK_CAPACITY>;
  using Publisher =
      marketdata::MarketDataPublisher<MAX_SYMBOLS, BOOK_LEVEL_CAPACITY,
                                      MD_ORDER_TRACK_CAPACITY,
                                      MD_RETRANSMIT_CAPACITY>;
  using MdQueue = core::SPSCQueue<matching::Event, MD_QUEUE_CAPACITY>;
  using AdminQueue = core::SPSCQueue<AdminCommand, 256>;
  using StatusQueue = core::SPSCQueue<StatusChange, 256>;

  explicit Exchange(const ExchangeConfig &config, std::FILE *log = stderr)
      : config_(config), log_(log), gateway_(std::make_unique<gateway::Gateway>()),
        authenticator_(std::make_unique<StaticAuthenticator<MAX_PARTICIPANTS>>(
            config.open_auth)),
        risk_(std::make_unique<Risk>(config.limits)),
        engine_(std::make_unique<Engine>()),
        journal_queue_(std::make_unique<journal::JournalQueue>()),
        md_queue_(std::make_unique<MdQueue>()),
        publisher_(std::make_unique<Publisher>()),
        cancel_scratch_(std::make_unique<CancelTarget[]>(CANCEL_SCRATCH_CAPACITY)) {}

  Exchange(const Exchange &) = delete;
  Exchange &operator=(const Exchange &) = delete;

  ~Exchange() { stop(); }

  [[nodiscard]] bool start() {
    if (running_.load(std::memory_order_acquire)) {
      return false;
    }
    if (!net::initialize()) {
      log("network initialisation failed");
      return false;
    }

    // Instruments.
    std::array<core::Symbol, MAX_SYMBOLS> symbols{};
    for (std::size_t index = 0; index < config_.instrument_count; ++index) {
      const InstrumentConfig &instrument = config_.instruments[index];
      symbols[index] = instrument.symbol;
      if (!risk_->add_instrument(instrument.symbol, instrument.reference_price,
                                 instrument.tick_size, instrument.lot_size) ||
          !publisher_->add_instrument(instrument.symbol,
                                      instrument.reference_price,
                                      instrument.tick_size,
                                      instrument.lot_size)) {
        log("failed to register instrument");
        return false;
      }
    }
    engine_->prepare_symbols(
        std::span<const core::Symbol>(symbols.data(), config_.instrument_count));
    engine_->bind_sequence(sequencer_.counter());

    // Authentication.
    authenticator_->add_defaults();
    if (config_.participants_path[0] != '\0' &&
        !authenticator_->load_file(config_.participants_path)) {
      log("warning: participants file could not be read, using defaults");
    }
    gateway_->set_authenticator(authenticator_.get());
    gateway_->set_poll_timeout_ns(config_.gateway_poll_timeout_ns);

    // Journal replay + open.
    std::uint64_t valid_bytes = 0;
    if (config_.journal_enabled) {
      if (config_.replay_on_start) {
        replay_journal(valid_bytes);
      } else {
        rotate_journal();
      }
      if (!journal_.open(config_.journal_path, valid_bytes)) {
        std::fprintf(log_, "[exchange] cannot open journal '%s'\n",
                     config_.journal_path);
        return false;
      }
    }

    // Market data.
    marketdata::PublisherConfig md_config{
        .bind_address = config_.md_bind_address,
        .request_port = config_.md_request_port,
        .multicast_group = config_.md_multicast_group,
        .incremental_port = config_.md_incremental_port,
        .snapshot_port = config_.md_snapshot_port,
        .multicast_ttl = 1,
        .snapshot_interval_ns = config_.md_snapshot_interval_ns,
        .heartbeat_interval_ns = 1'000'000'000ULL,
        .subscriber_timeout_ns = 30'000'000'000ULL,
        .snapshot_depth = config_.md_snapshot_depth,
    };
    if (!publisher_->open(md_config)) {
      std::fprintf(log_, "[exchange] cannot open market data socket %s:%u\n",
                   config_.md_bind_address, config_.md_request_port);
      return false;
    }

    // Gateway.
    if (!gateway_->start(config_.gateway_port, config_.bind_address)) {
      std::fprintf(log_, "[exchange] cannot listen on %s:%u\n",
                   config_.bind_address, config_.gateway_port);
      return false;
    }

    running_.store(true, std::memory_order_release);
    journal_thread_ = std::thread([this] { journal_loop(); });
    market_data_thread_ = std::thread([this] { market_data_loop(); });
    engine_thread_ = std::thread([this] { engine_loop(); });
    gateway_thread_ = std::thread([this] { gateway_loop(); });

    std::fprintf(log_,
                 "[exchange] listening on %s:%u | market data %s:%u (request) "
                 "| %zu instruments | journal %s\n",
                 config_.bind_address, gateway_->listening_port(),
                 config_.md_bind_address, config_.md_request_port,
                 config_.instrument_count,
                 config_.journal_enabled ? config_.journal_path : "disabled");
    return true;
  }

  void stop() {
    if (!running_.exchange(false, std::memory_order_acq_rel)) {
      return;
    }
    gateway_->stop();
    if (gateway_thread_.joinable()) {
      gateway_thread_.join();
    }
    if (engine_thread_.joinable()) {
      engine_thread_.join();
    }
    if (market_data_thread_.joinable()) {
      market_data_thread_.join();
    }
    if (journal_thread_.joinable()) {
      journal_thread_.join();
    }
    publisher_->close();
    journal_.close();
  }

  [[nodiscard]] bool running() const noexcept {
    return running_.load(std::memory_order_acquire);
  }

  // Called from the admin console thread.
  bool submit_admin(const AdminCommand &command) noexcept {
    return admin_queue_.push(command);
  }

  void print_status(std::FILE *out) const noexcept {
    std::fprintf(out, "--- exchange status ---\n");
    std::fprintf(out, "sessions          %zu\n", gateway_->session_count());
    std::fprintf(out, "inbound requests  %llu\n",
                 static_cast<unsigned long long>(
                     inbound_count_.load(std::memory_order_relaxed)));
    std::fprintf(out, "risk rejects      %llu\n",
                 static_cast<unsigned long long>(
                     risk_reject_count_.load(std::memory_order_relaxed)));
    std::fprintf(out, "events            %llu\n",
                 static_cast<unsigned long long>(
                     event_count_.load(std::memory_order_relaxed)));
    std::fprintf(out, "trades            %llu\n",
                 static_cast<unsigned long long>(
                     trade_count_.load(std::memory_order_relaxed)));
    std::fprintf(out, "global sequence   %llu\n",
                 static_cast<unsigned long long>(
                     last_sequence_.load(std::memory_order_relaxed)));
    std::fprintf(out, "exchange halted   %s\n",
                 risk_->exchange_halted() ? "YES" : "no");
    std::fprintf(out, "journal           %llu records, %llu bytes, %llu syncs\n",
                 static_cast<unsigned long long>(journal_.records_written()),
                 static_cast<unsigned long long>(journal_.bytes_written()),
                 static_cast<unsigned long long>(journal_.syncs()));
    const marketdata::PublisherStats &md = publisher_->stats();
    std::fprintf(out,
                 "market data       seq %llu, %llu packets, %llu msgs, %llu "
                 "snapshots, %llu subscribers, %llu retransmit reqs (%llu "
                 "rejected)\n",
                 static_cast<unsigned long long>(md.last_sequence.load()),
                 static_cast<unsigned long long>(md.packets_sent.load()),
                 static_cast<unsigned long long>(md.messages_sent.load()),
                 static_cast<unsigned long long>(md.snapshots_sent.load()),
                 static_cast<unsigned long long>(md.subscribers.load()),
                 static_cast<unsigned long long>(md.retransmit_requests.load()),
                 static_cast<unsigned long long>(md.retransmit_rejects.load()));
    std::fprintf(out, "replayed          %llu records on start\n",
                 static_cast<unsigned long long>(replayed_records_));
  }

  [[nodiscard]] const Risk &risk() const noexcept { return *risk_; }

  [[nodiscard]] std::uint16_t gateway_port() const noexcept {
    return gateway_->listening_port();
  }

  [[nodiscard]] std::uint16_t market_data_port() const noexcept {
    return publisher_->request_port();
  }

private:
  struct CancelTarget {
    core::OrderId order_id{0};
    core::ParticipantId participant_id{0};
    std::uint16_t symbol_index{0};
  };

  static constexpr std::size_t CANCEL_SCRATCH_CAPACITY = 65'536;

  void log(const char *message) const noexcept {
    std::fprintf(log_, "[exchange] %s\n", message);
  }

  // ------------------------------------------------------------- replay

  void replay_journal(std::uint64_t &valid_bytes) {
    journal::JournalReader reader;
    journal::JournalReader::Result result{};
    publisher_->set_replay_mode(true);

    const bool opened = reader.replay(
        config_.journal_path,
        [this](const sequencer::SequencedOrder &entry) {
          return replay_record(entry);
        },
        result);

    publisher_->set_replay_mode(false);
    valid_bytes = result.valid_bytes;
    replayed_records_ = result.records;

    if (!opened) {
      std::fprintf(log_, "[exchange] no journal at '%s', starting fresh\n",
                   config_.journal_path);
      return;
    }
    std::fprintf(log_,
                 "[exchange] replayed %llu journal records (sequence now %llu)%s\n",
                 static_cast<unsigned long long>(result.records),
                 static_cast<unsigned long long>(sequencer_.current()),
                 result.truncated_tail ? " - torn tail truncated" : "");
  }

  // --no-replay: keep the old journal as a backup instead of overwriting it,
  // since a fresh sequence would make the old records unreplayable anyway.
  void rotate_journal() {
    std::FILE *probe = std::fopen(config_.journal_path, "rb");
    if (probe == nullptr) {
      return;
    }
    std::fclose(probe);
    char backup[MAX_PATH_LENGTH + 32];
    std::snprintf(backup, sizeof(backup), "%s.%llu.bak", config_.journal_path,
                  static_cast<unsigned long long>(std::time(nullptr)));
    if (std::rename(config_.journal_path, backup) == 0) {
      std::fprintf(log_, "[exchange] replay disabled; previous journal moved to %s\n",
                   backup);
    } else {
      std::fprintf(log_, "[exchange] warning: could not move previous journal aside; "
                         "it will be overwritten\n");
    }
  }

  bool replay_record(const sequencer::SequencedOrder &entry) {
    if (entry.sequence <= sequencer_.current()) {
      return false; // out of order => corrupt tail
    }
    if (risk_->symbol_index(entry.order.symbol) == Risk::INVALID_SYMBOL) {
      return true; // instrument no longer configured; skip
    }
    sequencer_.restore(entry.sequence);
    const std::span<const matching::Event> events =
        engine_->process_order(entry.order);
    risk_->on_events(entry.order, events);
    for (const matching::Event &event : events) {
      publisher_->apply_event(event);
      if (event.type == matching::EventType::TRADE) {
        trade_count_.fetch_add(1, std::memory_order_relaxed);
      }
    }
    event_count_.fetch_add(events.size(), std::memory_order_relaxed);
    last_sequence_.store(sequencer_.current(), std::memory_order_relaxed);
    return true;
  }

  // ------------------------------------------------------------- engine

  void engine_loop() noexcept {
    core::set_current_thread_name("engine");
    if (config_.engine_core >= 0) {
      (void)core::pin_current_thread(config_.engine_core);
    }

    core::Backoff backoff(config_.busy_poll);
    matching::InboundOrder order{};
    gateway::InboundOrderQueue &inbound = gateway_->inbound_queue();

    while (running_.load(std::memory_order_relaxed)) {
      if (!admin_queue_.empty()) {
        AdminCommand command{};
        while (admin_queue_.pop(command)) {
          handle_admin(command);
        }
      }

      if (!inbound.pop(order)) {
        backoff();
        continue;
      }
      backoff.reset();

      const core::Timestamp started = core::steady_timestamp_now();
      process_inbound(order, started);
      engine_latency_.record(core::steady_timestamp_now() - started);
    }
  }

  void process_inbound(const matching::InboundOrder &order,
                       core::Timestamp now) noexcept {
    inbound_count_.fetch_add(1, std::memory_order_relaxed);

    const risk::RiskRejectReason reason = risk_->check(order, now);
    if (reason != risk::RiskRejectReason::NONE) {
      risk_reject_count_.fetch_add(1, std::memory_order_relaxed);
      push_blocking(gateway_->risk_reject_queue(),
                    risk::RejectedOrder{.order = order, .reason = reason});
      return;
    }

    process_admitted(order, now, false);
  }

  // Sequence -> journal -> match -> fan out. `synthetic` requests originate
  // from the kill switch rather than a client session: their events still go
  // to clients (owners learn about the cancel) except for rejects, which
  // would otherwise be attributed to an unrelated pending client request.
  void process_admitted(const matching::InboundOrder &order,
                        core::Timestamp now, bool synthetic) noexcept {
    const sequencer::SequencedOrder sequenced = sequencer_.sequence(order, now);
    if (config_.journal_enabled) {
      push_blocking(*journal_queue_, sequenced);
    }

    const std::span<const matching::Event> events = engine_->process_order(order);
    risk_->on_events(order, events);

    if (events.empty()) {
      // Only a no-op MODIFY (same price and quantity, or an iceberg reduce
      // that touched hidden quantity only) produces no event. The gateway is
      // still waiting for an answer, so acknowledge the request explicitly.
      if (order.action == matching::RequestAction::MODIFY && !synthetic) {
        const matching::Event ack = matching::Event::make(matching::OrderReduced{
            .sequence_number = sequencer_.next(),
            .timestamp = order.timestamp,
            .order_id = order.order_id,
            .new_qty = order.qty,
        });
        fan_out(std::span<const matching::Event>(&ack, 1), true, false);
      }
    } else {
      fan_out(events, true, synthetic);
    }

    last_sequence_.store(sequencer_.current(), std::memory_order_relaxed);
  }

  void fan_out(std::span<const matching::Event> events, bool to_gateway,
               bool drop_rejects) noexcept {
    gateway::OutboundEventQueue &outbound = gateway_->outbound_queue();
    for (const matching::Event &event : events) {
      if (event.type == matching::EventType::TRADE) {
        trade_count_.fetch_add(1, std::memory_order_relaxed);
      }
      const bool reject = event.type == matching::EventType::ORDER_REJECTED;
      if (to_gateway && !(drop_rejects && reject)) {
        push_blocking(outbound, event);
      }
      push_blocking(*md_queue_, event);
    }
    event_count_.fetch_add(events.size(), std::memory_order_relaxed);
  }

  template <typename Queue, typename Value>
  void push_blocking(Queue &queue, const Value &value) noexcept {
    while (!queue.push(value)) {
      if (!running_.load(std::memory_order_relaxed)) {
        return;
      }
      core::cpu_relax();
    }
  }

  // -------------------------------------------------------------- admin

  void handle_admin(const AdminCommand &command) noexcept {
    switch (command.action) {
    case AdminAction::HALT_EXCHANGE:
      risk_->halt_exchange();
      std::fprintf(log_, "[admin] exchange HALTED: new orders are rejected\n");
      break;
    case AdminAction::RESUME_EXCHANGE:
      risk_->resume_exchange();
      std::fprintf(log_, "[admin] exchange resumed\n");
      break;
    case AdminAction::KILL_PARTICIPANT:
      if (risk_->kill_participant(command.participant_id)) {
        const std::size_t canceled = mass_cancel(false, command.participant_id);
        std::fprintf(log_,
                     "[admin] participant %u killed, %zu open orders canceled\n",
                     command.participant_id, canceled);
      }
      break;
    case AdminAction::REVIVE_PARTICIPANT:
      if (risk_->revive_participant(command.participant_id)) {
        std::fprintf(log_, "[admin] participant %u revived\n",
                     command.participant_id);
      }
      break;
    case AdminAction::HALT_SYMBOL:
    case AdminAction::RESUME_SYMBOL: {
      const bool halt = command.action == AdminAction::HALT_SYMBOL;
      if (risk_->halt_symbol(command.symbol, halt)) {
        (void)status_queue_.push(StatusChange{
            .symbol = command.symbol,
            .status = halt ? marketdata::protocol::STATUS_HALTED
                           : marketdata::protocol::STATUS_TRADING,
        });
        std::fprintf(log_, "[admin] %.*s %s\n",
                     static_cast<int>(core::symbol_view(command.symbol).size()),
                     core::symbol_view(command.symbol).data(),
                     halt ? "halted" : "resumed");
      } else {
        std::fprintf(log_, "[admin] unknown symbol\n");
      }
      break;
    }
    case AdminAction::CANCEL_ALL: {
      const std::size_t canceled = mass_cancel(true, 0);
      std::fprintf(log_, "[admin] canceled %zu open orders\n", canceled);
      break;
    }
    case AdminAction::CANCEL_PARTICIPANT: {
      const std::size_t canceled = mass_cancel(false, command.participant_id);
      std::fprintf(log_, "[admin] canceled %zu open orders of participant %u\n",
                   canceled, command.participant_id);
      break;
    }
    case AdminAction::SET_COLLAR_BPS:
      risk_->set_collar_bps(command.value);
      std::fprintf(log_, "[admin] price collar set to %u bps\n", command.value);
      break;
    case AdminAction::PRINT_LATENCY:
      engine_latency_.print(log_, "engine latency");
      break;
    case AdminAction::PRINT_BOOK:
      print_book_request_.store(symbol_to_key(command.symbol),
                                std::memory_order_release);
      break;
    case AdminAction::PRINT_PARTICIPANT:
      print_participant(command.participant_id);
      break;
    }
  }

  [[nodiscard]] std::size_t mass_cancel(bool all,
                                        core::ParticipantId participant_id) noexcept {
    std::size_t total = 0;
    for (;;) {
      std::size_t count = 0;
      const auto collect = [&](const risk::OrderTrack &track) {
        if (count < CANCEL_SCRATCH_CAPACITY) {
          cancel_scratch_[count++] = CancelTarget{
              .order_id = track.order_id,
              .participant_id = track.participant_id,
              .symbol_index = track.symbol_index,
          };
        }
      };
      if (all) {
        risk_->for_each_open_order(collect);
      } else {
        risk_->for_each_open_order(participant_id, collect);
      }
      if (count == 0) {
        break;
      }

      const core::Timestamp now = core::steady_timestamp_now();
      for (std::size_t index = 0; index < count; ++index) {
        const CancelTarget &target = cancel_scratch_[index];
        const matching::InboundOrder cancel{
            .action = matching::RequestAction::CANCEL,
            .symbol = risk_->instrument(target.symbol_index).symbol,
            .order_id = target.order_id,
            .timestamp = 0,
            .participant_id = target.participant_id,
        };
        process_admitted(cancel, now, true);
      }
      total += count;
      if (count < CANCEL_SCRATCH_CAPACITY) {
        break;
      }
    }
    return total;
  }

  void print_participant(core::ParticipantId participant_id) const noexcept {
    const risk::ParticipantState *state = risk_->participant(participant_id);
    if (state == nullptr) {
      std::fprintf(log_, "[admin] unknown participant\n");
      return;
    }
    std::fprintf(log_,
                 "[admin] participant %u: open orders %u, accepted %llu, "
                 "rejected %llu, trades %llu, killed %s\n",
                 participant_id, state->open_orders,
                 static_cast<unsigned long long>(state->accepted),
                 static_cast<unsigned long long>(state->rejected),
                 static_cast<unsigned long long>(state->trades),
                 risk_->participant_killed(participant_id) ? "yes" : "no");
    for (std::size_t index = 0; index < risk_->instrument_count(); ++index) {
      const std::int64_t position = risk_->position(participant_id, index);
      if (position != 0) {
        const std::string_view name =
            core::symbol_view(risk_->instrument(index).symbol);
        std::fprintf(log_, "        %.*s position %lld\n",
                     static_cast<int>(name.size()), name.data(),
                     static_cast<long long>(position));
      }
    }
  }

  [[nodiscard]] static std::uint64_t symbol_to_key(const core::Symbol &symbol) noexcept {
    std::uint64_t key = 0;
    std::memcpy(&key, symbol.data(), sizeof(key));
    return key;
  }

  // ------------------------------------------------------------ gateway

  void gateway_loop() noexcept {
    core::set_current_thread_name("gateway");
    if (config_.gateway_core >= 0) {
      (void)core::pin_current_thread(config_.gateway_core);
    }
    gateway_->run();
  }

  // ------------------------------------------------------------ journal

  void journal_loop() noexcept {
    core::set_current_thread_name("journal");
    if (!config_.journal_enabled) {
      return;
    }
    core::Backoff backoff(false);
    journal_.run(*journal_queue_, running_, config_.journal_sync_interval_ns,
                 [&backoff] { backoff(); });
  }

  // -------------------------------------------------------- market data

  void market_data_loop() noexcept {
    core::set_current_thread_name("marketdata");
    if (config_.market_data_core >= 0) {
      (void)core::pin_current_thread(config_.market_data_core);
    }

    core::Backoff backoff(false);
    matching::Event event{};
    StatusChange status{};
    core::Timestamp last_poll_ns = 0;

    while (running_.load(std::memory_order_relaxed)) {
      bool busy = false;
      for (std::size_t drained = 0; drained < 4'096 && md_queue_->pop(event);
           ++drained) {
        publisher_->apply_event(event);
        busy = true;
      }
      while (status_queue_.pop(status)) {
        publisher_->publish_status(status.symbol, status.status);
        busy = true;
      }
      if (busy) {
        publisher_->flush();
        backoff.reset();
      }

      // Requests, heartbeats and snapshots are not latency critical: service
      // them at most every 100us while idle instead of on every spin.
      const core::Timestamp now = core::steady_timestamp_now();
      if (busy || now - last_poll_ns >= 100'000ULL) {
        last_poll_ns = now;
        publisher_->poll(now);
      }

      const std::uint64_t book_request =
          print_book_request_.exchange(0, std::memory_order_acq_rel);
      if (book_request != 0) {
        print_book(book_request);
      }

      if (!busy) {
        backoff();
      }
    }

    while (md_queue_->pop(event)) {
      publisher_->apply_event(event);
    }
    publisher_->flush();
  }

  void print_book(std::uint64_t key) const noexcept {
    core::Symbol symbol{};
    std::memcpy(symbol.data(), &key, sizeof(key));
    const std::size_t index = publisher_->find_symbol(symbol);
    if (index == Publisher::INVALID_SYMBOL) {
      std::fprintf(log_, "[book] unknown symbol\n");
      return;
    }
    const Publisher::Book &book = publisher_->book(index);
    const std::string_view name = core::symbol_view(book.symbol);
    std::fprintf(log_, "[book] %.*s  last %.4f x %u  (%llu trades)\n",
                 static_cast<int>(name.size()), name.data(),
                 static_cast<double>(book.last_trade_price) /
                     static_cast<double>(core::PRICE_SCALE),
                 book.last_trade_qty,
                 static_cast<unsigned long long>(book.trade_count));
    std::fprintf(log_, "        %12s %10s | %-10s %-12s\n", "BID QTY", "BID",
                 "ASK", "ASK QTY");
    const std::size_t depth = std::max(book.bids.depth(), book.asks.depth());
    for (std::size_t level = 0; level < depth && level < 10; ++level) {
      char bid_qty[16] = "";
      char bid_price[16] = "";
      char ask_price[16] = "";
      char ask_qty[16] = "";
      if (level < book.bids.depth()) {
        std::snprintf(bid_qty, sizeof(bid_qty), "%u", book.bids.at(level).qty);
        std::snprintf(bid_price, sizeof(bid_price), "%.4f",
                      static_cast<double>(book.bids.at(level).price) /
                          static_cast<double>(core::PRICE_SCALE));
      }
      if (level < book.asks.depth()) {
        std::snprintf(ask_price, sizeof(ask_price), "%.4f",
                      static_cast<double>(book.asks.at(level).price) /
                          static_cast<double>(core::PRICE_SCALE));
        std::snprintf(ask_qty, sizeof(ask_qty), "%u", book.asks.at(level).qty);
      }
      std::fprintf(log_, "        %12s %10s | %-10s %-12s\n", bid_qty, bid_price,
                   ask_price, ask_qty);
    }
  }

  ExchangeConfig config_;
  std::FILE *log_;

  std::unique_ptr<gateway::Gateway> gateway_;
  std::unique_ptr<StaticAuthenticator<MAX_PARTICIPANTS>> authenticator_;
  std::unique_ptr<Risk> risk_;
  sequencer::Sequencer sequencer_;
  std::unique_ptr<Engine> engine_;
  journal::JournalWriter journal_;
  std::unique_ptr<journal::JournalQueue> journal_queue_;
  std::unique_ptr<MdQueue> md_queue_;
  std::unique_ptr<Publisher> publisher_;
  AdminQueue admin_queue_{};
  StatusQueue status_queue_{};
  std::unique_ptr<CancelTarget[]> cancel_scratch_;

  std::atomic<bool> running_{false};
  std::thread gateway_thread_;
  std::thread engine_thread_;
  std::thread journal_thread_;
  std::thread market_data_thread_;

  std::atomic<std::uint64_t> inbound_count_{0};
  std::atomic<std::uint64_t> risk_reject_count_{0};
  std::atomic<std::uint64_t> event_count_{0};
  std::atomic<std::uint64_t> trade_count_{0};
  std::atomic<std::uint64_t> last_sequence_{0};
  std::atomic<std::uint64_t> print_book_request_{0};
  std::uint64_t replayed_records_{0};
  core::LatencyHistogram engine_latency_{};
};

} // namespace exchange
