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
#include "monitor/monitor_protocol.h"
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
    open_monitor();
    start_ns_ = core::steady_timestamp_now();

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
    if (monitor_fd_ >= 0) {
      net::close_socket(monitor_fd_);
      monitor_fd_ = -1;
    }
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

  [[nodiscard]] std::uint16_t monitor_port() const noexcept {
    return monitor_fd_ >= 0 ? net::bound_port(monitor_fd_) : 0;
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

    core::Backoff backoff(config_.busy_poll, config_.low_power);
    matching::InboundOrder order{};
    gateway::InboundOrderQueue &inbound = gateway_->inbound_queue();
    publish_engine_snapshot();

    while (running_.load(std::memory_order_relaxed)) {
      if (!admin_queue_.empty() || !monitor_admin_queue_.empty()) {
        AdminCommand command{};
        while (admin_queue_.pop(command)) {
          handle_admin(command);
        }
        while (monitor_admin_queue_.pop(command)) {
          handle_admin(command);
        }
        publish_engine_snapshot();
      }

      if (!inbound.pop(order)) {
        backoff();
        continue;
      }
      backoff.reset();

      const core::Timestamp started = core::steady_timestamp_now();
      process_inbound(order, started);
      engine_latency_.record(core::steady_timestamp_now() - started);

      // Reuses the timestamp already taken for the latency measurement, so
      // the dashboard snapshot adds no clock read to the order path.
      if (started - last_engine_snapshot_ns_ >= ENGINE_SNAPSHOT_INTERVAL_NS) {
        last_engine_snapshot_ns_ = started;
        publish_engine_snapshot();
      }
    }
  }

  // Copies engine-owned statistics into atomics that the market data thread
  // reads for the monitor channel. Runs at most every 200 ms.
  void publish_engine_snapshot() noexcept {
    constexpr auto relaxed = std::memory_order_relaxed;
    latency_count_.store(engine_latency_.count(), relaxed);
    latency_p50_.store(engine_latency_.percentile(50.0), relaxed);
    latency_p90_.store(engine_latency_.percentile(90.0), relaxed);
    latency_p99_.store(engine_latency_.percentile(99.0), relaxed);
    latency_p999_.store(engine_latency_.percentile(99.9), relaxed);
    latency_max_.store(engine_latency_.max(), relaxed);
    latency_mean_.store(engine_latency_.mean(), relaxed);
    collar_bps_.store(risk_->limits().collar_bps, relaxed);
    for (std::size_t reason = 0; reason < risk::RISK_REJECT_REASON_COUNT;
         ++reason) {
      reject_by_reason_[reason].store(
          risk_->reject_count(static_cast<risk::RiskRejectReason>(reason)),
          relaxed);
    }
    std::uint64_t mask = 0;
    for (std::size_t index = 0; index < risk_->instrument_count(); ++index) {
      if (risk_->instrument(index).halted) {
        mask |= 1ULL << index;
      }
    }
    halted_symbols_mask_.store(mask, relaxed);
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
    core::Backoff backoff(false, config_.low_power);
    journal_.run(*journal_queue_, running_, config_.journal_sync_interval_ns,
                 [&backoff] { backoff(); });
  }

  // -------------------------------------------------------- market data

  void market_data_loop() noexcept {
    core::set_current_thread_name("marketdata");
    if (config_.market_data_core >= 0) {
      (void)core::pin_current_thread(config_.market_data_core);
    }

    core::Backoff backoff(false, config_.low_power);
    matching::Event event{};
    StatusChange status{};
    core::Timestamp last_poll_ns = 0;

    while (running_.load(std::memory_order_relaxed)) {
      bool busy = false;
      for (std::size_t drained = 0; drained < 4'096 && md_queue_->pop(event);
           ++drained) {
        publisher_->apply_event(event);
        record_tape(event);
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
        service_monitor(now);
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

  // ------------------------------------------------------------ monitor

  static constexpr core::Timestamp ENGINE_SNAPSHOT_INTERVAL_NS = 200'000'000ULL;
  static constexpr core::Timestamp MONITOR_INTERVAL_NS = 200'000'000ULL;
  static constexpr core::Timestamp MONITOR_SUBSCRIBER_TIMEOUT_NS =
      10'000'000'000ULL;
  static constexpr std::size_t TAPE_RING = 256;
  static constexpr std::size_t MAX_MONITOR_SUBSCRIBERS = 16;

  struct MonitorSubscriber {
    sockaddr_in address{};
    core::Timestamp last_seen_ns{0};
    bool active{false};
  };

  void open_monitor() noexcept {
    if (!config_.monitor_enabled) {
      return;
    }
    const int fd = net::open_udp_socket();
    sockaddr_in address{};
    if (fd < 0 ||
        !net::make_address(config_.md_bind_address, config_.monitor_port,
                           address) ||
        !net::set_non_blocking(fd) || !net::bind_socket(fd, address)) {
      net::close_socket(fd);
      std::fprintf(log_,
                   "[exchange] warning: monitor port %s:%u unavailable, "
                   "dashboard statistics disabled\n",
                   config_.md_bind_address, config_.monitor_port);
      return;
    }
    monitor_fd_ = fd;
  }

  // Market data thread: remembers recent engine events for the dashboard.
  void record_tape(const matching::Event &event) noexcept {
    namespace mp = monitor::protocol;
    mp::TapeEntry &entry = tape_[tape_count_ % TAPE_RING];
    entry = mp::TapeEntry{};
    entry.event_type = static_cast<std::uint8_t>(event.type);
    const auto side_code = [](core::Side side) {
      return side == core::Side::BUY ? mp::TAPE_SIDE_BUY : mp::TAPE_SIDE_SELL;
    };
    switch (event.type) {
    case matching::EventType::ORDER_ACCEPTED: {
      const auto &value = event.payload.order_accepted;
      entry.sequence = value.sequence_number;
      entry.order_id = value.order_id;
      entry.price = value.price;
      entry.qty = value.qty;
      entry.side = side_code(value.side);
      std::memcpy(entry.symbol, value.symbol.data(), sizeof(entry.symbol));
      break;
    }
    case matching::EventType::ORDER_RESTED: {
      const auto &value = event.payload.order_rested;
      entry.sequence = value.sequence_number;
      entry.order_id = value.order_id;
      entry.price = value.price;
      entry.qty = value.qty;
      entry.side = side_code(value.side);
      std::memcpy(entry.symbol, value.symbol.data(), sizeof(entry.symbol));
      break;
    }
    case matching::EventType::ORDER_REJECTED: {
      const auto &value = event.payload.order_rejected;
      entry.sequence = value.sequence_number;
      entry.order_id = value.order_id;
      entry.qty = static_cast<std::uint32_t>(value.reason_code);
      break;
    }
    case matching::EventType::ORDER_REDUCED: {
      const auto &value = event.payload.order_reduced;
      entry.sequence = value.sequence_number;
      entry.order_id = value.order_id;
      entry.qty = value.new_qty;
      break;
    }
    case matching::EventType::ORDER_PARTIALLY_FILLED: {
      const auto &value = event.payload.order_partially_filled;
      entry.sequence = value.sequence_number;
      entry.order_id = value.order_id;
      entry.qty = value.filled_qty;
      entry.other_id = value.remaining_qty;
      entry.price = value.price;
      break;
    }
    case matching::EventType::ORDER_FILLED: {
      const auto &value = event.payload.order_filled;
      entry.sequence = value.sequence_number;
      entry.order_id = value.order_id;
      entry.qty = value.filled_qty;
      entry.price = value.price;
      break;
    }
    case matching::EventType::ORDER_CANCELED: {
      const auto &value = event.payload.order_canceled;
      entry.sequence = value.sequence_number;
      entry.order_id = value.order_id;
      entry.qty = value.canceled_qty;
      break;
    }
    case matching::EventType::TRADE: {
      const auto &value = event.payload.trade;
      entry.sequence = value.sequence_number;
      entry.order_id = value.buy_order_id;
      entry.other_id = value.sell_order_id;
      entry.price = value.price;
      entry.qty = value.qty;
      std::memcpy(entry.symbol, value.symbol.data(), sizeof(entry.symbol));
      break;
    }
    }
    ++tape_count_;
  }

  [[nodiscard]] static bool to_admin_command(const monitor::protocol::AdminMsg &msg,
                                             AdminCommand &command) noexcept {
    namespace mp = monitor::protocol;
    command = AdminCommand{};
    command.participant_id = msg.participant_id;
    std::memcpy(command.symbol.data(), msg.symbol, command.symbol.size());
    command.value = msg.value;
    switch (msg.action) {
    case mp::ADMIN_HALT:
      command.action = AdminAction::HALT_EXCHANGE;
      return true;
    case mp::ADMIN_RESUME:
      command.action = AdminAction::RESUME_EXCHANGE;
      return true;
    case mp::ADMIN_KILL:
      command.action = AdminAction::KILL_PARTICIPANT;
      return true;
    case mp::ADMIN_REVIVE:
      command.action = AdminAction::REVIVE_PARTICIPANT;
      return true;
    case mp::ADMIN_HALT_SYMBOL:
      command.action = AdminAction::HALT_SYMBOL;
      return true;
    case mp::ADMIN_RESUME_SYMBOL:
      command.action = AdminAction::RESUME_SYMBOL;
      return true;
    case mp::ADMIN_CANCEL_ALL:
      command.action = AdminAction::CANCEL_ALL;
      return true;
    case mp::ADMIN_CANCEL_PARTICIPANT:
      command.action = AdminAction::CANCEL_PARTICIPANT;
      return true;
    case mp::ADMIN_SET_COLLAR:
      command.action = AdminAction::SET_COLLAR_BPS;
      return true;
    default:
      return false;
    }
  }

  // Market data thread: answers subscriptions and admin requests, and sends
  // statistics plus the newest tape entries every 200 ms.
  void service_monitor(core::Timestamp now) noexcept {
    namespace mp = monitor::protocol;
    if (monitor_fd_ < 0) {
      return;
    }

    std::array<std::uint8_t, 256> buffer{};
    for (int iteration = 0; iteration < 64; ++iteration) {
      sockaddr_in from{};
      const net::ByteCount received =
          net::recv_from(monitor_fd_, buffer.data(), buffer.size(), from);
      if (received < static_cast<net::ByteCount>(sizeof(mp::Header))) {
        break;
      }
      const auto header = mp::decode<mp::Header>(
          buffer.data(), static_cast<std::size_t>(received));
      if (header.magic != mp::MONITOR_MAGIC) {
        continue;
      }
      if (header.msg_type == mp::MSG_SUBSCRIBE) {
        add_monitor_subscriber(from, now);
      } else if (header.msg_type == mp::MSG_ADMIN &&
                 received >= static_cast<net::ByteCount>(sizeof(mp::AdminMsg))) {
        AdminCommand command{};
        if (to_admin_command(mp::decode<mp::AdminMsg>(
                                 buffer.data(), static_cast<std::size_t>(received)),
                             command)) {
          (void)monitor_admin_queue_.push(command);
        }
      }
    }

    if (now - last_monitor_send_ns_ < MONITOR_INTERVAL_NS) {
      return;
    }
    last_monitor_send_ns_ = now;

    bool any_subscriber = false;
    for (MonitorSubscriber &subscriber : monitor_subscribers_) {
      if (subscriber.active &&
          now - subscriber.last_seen_ns > MONITOR_SUBSCRIBER_TIMEOUT_NS) {
        subscriber.active = false;
      }
      any_subscriber = any_subscriber || subscriber.active;
    }
    if (!any_subscriber) {
      tape_sent_ = tape_count_;
      return;
    }

    const mp::StatsMsg stats = build_stats(now);
    std::uint64_t first = tape_sent_;
    if (tape_count_ - first > mp::MAX_TAPE_ENTRIES) {
      first = tape_count_ - mp::MAX_TAPE_ENTRIES;
    }
    mp::TapeMsg tape{};
    std::size_t count = 0;
    for (std::uint64_t index = first; index < tape_count_; ++index) {
      tape.entries[count++] = tape_[index % TAPE_RING];
    }
    tape_sent_ = tape_count_;
    tape.count = static_cast<std::uint8_t>(count);
    tape.header = mp::make_header<mp::TapeMsg>(mp::MSG_TAPE);
    tape.header.length = static_cast<std::uint16_t>(mp::tape_message_length(count));

    for (const MonitorSubscriber &subscriber : monitor_subscribers_) {
      if (!subscriber.active) {
        continue;
      }
      (void)net::send_to(monitor_fd_, &stats, sizeof(stats), subscriber.address);
      if (count > 0) {
        (void)net::send_to(monitor_fd_, &tape, tape.header.length,
                           subscriber.address);
      }
    }
  }

  void add_monitor_subscriber(const sockaddr_in &from,
                              core::Timestamp now) noexcept {
    MonitorSubscriber *free_slot = nullptr;
    for (MonitorSubscriber &subscriber : monitor_subscribers_) {
      if (subscriber.active && net::same_endpoint(subscriber.address, from)) {
        subscriber.last_seen_ns = now;
        return;
      }
      if (!subscriber.active && free_slot == nullptr) {
        free_slot = &subscriber;
      }
    }
    if (free_slot != nullptr) {
      free_slot->active = true;
      free_slot->address = from;
      free_slot->last_seen_ns = now;
      // Give a new dashboard the most recent events instead of an empty tape.
      const std::uint64_t backlog = monitor::protocol::MAX_TAPE_ENTRIES;
      tape_sent_ = tape_count_ > backlog ? tape_count_ - backlog : 0;
    }
  }

  [[nodiscard]] monitor::protocol::StatsMsg build_stats(core::Timestamp now) const noexcept {
    namespace mp = monitor::protocol;
    constexpr auto relaxed = std::memory_order_relaxed;
    mp::StatsMsg stats{};
    stats.header = mp::make_header<mp::StatsMsg>(mp::MSG_STATS);
    stats.uptime_ns = now - start_ns_;
    stats.sessions = gateway_->session_count();
    stats.inbound_requests = inbound_count_.load(relaxed);
    stats.risk_rejects = risk_reject_count_.load(relaxed);
    stats.events = event_count_.load(relaxed);
    stats.trades = trade_count_.load(relaxed);
    stats.global_sequence = last_sequence_.load(relaxed);
    stats.journal_records = journal_.records_written();
    stats.journal_bytes = journal_.bytes_written();
    stats.journal_syncs = journal_.syncs();
    stats.replayed_records = replayed_records_;
    const marketdata::PublisherStats &md = publisher_->stats();
    stats.md_sequence = md.last_sequence.load(relaxed);
    stats.md_packets = md.packets_sent.load(relaxed);
    stats.md_messages = md.messages_sent.load(relaxed);
    stats.md_snapshots = md.snapshots_sent.load(relaxed);
    stats.md_subscribers = md.subscribers.load(relaxed);
    stats.md_retransmit_requests = md.retransmit_requests.load(relaxed);
    stats.md_retransmit_rejects = md.retransmit_rejects.load(relaxed);
    stats.latency_count = latency_count_.load(relaxed);
    stats.latency_p50_ns = latency_p50_.load(relaxed);
    stats.latency_p90_ns = latency_p90_.load(relaxed);
    stats.latency_p99_ns = latency_p99_.load(relaxed);
    stats.latency_p999_ns = latency_p999_.load(relaxed);
    stats.latency_max_ns = latency_max_.load(relaxed);
    stats.latency_mean_ns = latency_mean_.load(relaxed);
    stats.collar_bps = collar_bps_.load(relaxed);
    for (std::size_t reason = 0; reason < risk::RISK_REJECT_REASON_COUNT;
         ++reason) {
      const std::uint64_t value = reject_by_reason_[reason].load(relaxed);
      stats.reject_by_reason[reason] =
          static_cast<std::uint32_t>(value > 0xFFFFFFFFULL ? 0xFFFFFFFFULL : value);
    }
    std::uint8_t killed = 0;
    for (core::ParticipantId id = 0;
         id < MAX_PARTICIPANTS && killed < mp::MAX_REPORTED_KILLED; ++id) {
      if (risk_->participant_killed(id)) {
        stats.killed[killed++] = id;
      }
    }
    stats.killed_count = killed;
    const std::uint64_t mask = halted_symbols_mask_.load(relaxed);
    std::uint8_t halted = 0;
    for (std::size_t index = 0;
         index < risk_->instrument_count() && halted < mp::MAX_REPORTED_HALTED;
         ++index) {
      if ((mask & (1ULL << index)) != 0U) {
        std::memcpy(stats.halted_symbols[halted++],
                    risk_->instrument(index).symbol.data(), 8);
      }
    }
    stats.halted_symbol_count = halted;
    stats.exchange_halted = risk_->exchange_halted() ? 1U : 0U;
    stats.journal_enabled = config_.journal_enabled ? 1U : 0U;
    stats.instrument_count = static_cast<std::uint8_t>(risk_->instrument_count());
    return stats;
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

  // Monitor: engine-thread snapshot (written by the engine, read by the
  // market data thread).
  core::Timestamp last_engine_snapshot_ns_{0};
  std::atomic<std::uint64_t> latency_count_{0};
  std::atomic<std::uint64_t> latency_p50_{0};
  std::atomic<std::uint64_t> latency_p90_{0};
  std::atomic<std::uint64_t> latency_p99_{0};
  std::atomic<std::uint64_t> latency_p999_{0};
  std::atomic<std::uint64_t> latency_max_{0};
  std::atomic<std::uint64_t> latency_mean_{0};
  std::atomic<std::uint32_t> collar_bps_{0};
  std::atomic<std::uint64_t> halted_symbols_mask_{0};
  std::array<std::atomic<std::uint64_t>, risk::RISK_REJECT_REASON_COUNT>
      reject_by_reason_{};

  // Monitor: market-data-thread state.
  int monitor_fd_{-1};
  core::Timestamp start_ns_{0};
  core::Timestamp last_monitor_send_ns_{0};
  std::array<MonitorSubscriber, MAX_MONITOR_SUBSCRIBERS> monitor_subscribers_{};
  std::array<monitor::protocol::TapeEntry, TAPE_RING> tape_{};
  std::uint64_t tape_count_{0};
  std::uint64_t tape_sent_{0};
  AdminQueue monitor_admin_queue_{};
};

} // namespace exchange
