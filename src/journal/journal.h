#pragma once

// Append-only journal of the sequenced inbound stream, plus replay.
//
//   sequencer ──▶ JournalQueue ──▶ JournalWriter thread ──▶ journal file
//
// Layout on disk:
//   FileHeader                          (16 bytes)
//   JournalRecord * N                   (fixed size, CRC32 protected)
//
// The writer thread drains the queue into a large pre-allocated buffer, writes
// it with one syscall per batch and fsyncs on a timer. A crash can therefore
// lose at most `flush_interval` worth of requests that were already
// acknowledged; everything before that is reproducible by replaying the file
// through the (deterministic) matching engine. A torn tail record fails its
// CRC, replay stops there, and the writer truncates the file back to the last
// good record before appending again.

#include <atomic>
#include <cstddef>
#include <cstdint>
#include <cstdio>
#include <cstring>
#include <memory>
#include <type_traits>

#if defined(_WIN32)
#include <io.h>
#else
#include <unistd.h>
#endif

#include "core/clock.h"
#include "core/spsc_queue.h"
#include "sequencer/sequencer.h"

namespace exchange::journal {

inline constexpr std::uint32_t JOURNAL_MAGIC = 0x4C4E524AU; // "JRNL"
inline constexpr std::uint16_t JOURNAL_VERSION = 1;
inline constexpr std::size_t DEFAULT_JOURNAL_QUEUE_CAPACITY = 65'536;
inline constexpr std::size_t JOURNAL_WRITE_BUFFER_BYTES = 1U << 20;

struct FileHeader {
  std::uint32_t magic{JOURNAL_MAGIC};
  std::uint16_t version{JOURNAL_VERSION};
  std::uint16_t record_size{0};
  std::uint64_t created_ns{0};
};

struct JournalRecord {
  sequencer::SequencedOrder entry{};
  std::uint32_t crc32{0};
  std::uint32_t reserved{0};
};

static_assert(std::is_trivially_copyable_v<FileHeader>);
static_assert(std::is_trivially_copyable_v<JournalRecord>);
static_assert(sizeof(FileHeader) == 16);

using JournalQueue =
    core::SPSCQueue<sequencer::SequencedOrder, DEFAULT_JOURNAL_QUEUE_CAPACITY>;

class Crc32 {
public:
  [[nodiscard]] static std::uint32_t compute(const void *data,
                                             std::size_t length) noexcept {
    static const Table table = make_table();
    const auto *bytes = static_cast<const std::uint8_t *>(data);
    std::uint32_t crc = 0xFFFFFFFFU;
    for (std::size_t index = 0; index < length; ++index) {
      crc = table.values[(crc ^ bytes[index]) & 0xFFU] ^ (crc >> 8);
    }
    return crc ^ 0xFFFFFFFFU;
  }

private:
  struct Table {
    std::uint32_t values[256];
  };

  [[nodiscard]] static Table make_table() noexcept {
    Table table{};
    for (std::uint32_t index = 0; index < 256; ++index) {
      std::uint32_t value = index;
      for (int bit = 0; bit < 8; ++bit) {
        value = (value & 1U) != 0U ? (0xEDB88320U ^ (value >> 1)) : (value >> 1);
      }
      table.values[index] = value;
    }
    return table;
  }
};

[[nodiscard]] inline std::uint32_t
record_checksum(const sequencer::SequencedOrder &entry) noexcept {
  return Crc32::compute(&entry, sizeof(entry));
}

namespace detail {

inline int file_descriptor(std::FILE *file) noexcept {
#if defined(_WIN32)
  return ::_fileno(file);
#else
  return ::fileno(file);
#endif
}

inline bool sync_file(std::FILE *file) noexcept {
#if defined(_WIN32)
  return ::_commit(file_descriptor(file)) == 0;
#elif defined(__APPLE__)
  return ::fsync(file_descriptor(file)) == 0;
#else
  return ::fdatasync(file_descriptor(file)) == 0;
#endif
}

inline bool truncate_file(std::FILE *file, std::uint64_t length) noexcept {
#if defined(_WIN32)
  return ::_chsize_s(file_descriptor(file), static_cast<long long>(length)) == 0;
#else
  return ::ftruncate(file_descriptor(file), static_cast<off_t>(length)) == 0;
#endif
}

inline bool seek_to(std::FILE *file, std::uint64_t offset) noexcept {
#if defined(_WIN32)
  return ::_fseeki64(file, static_cast<long long>(offset), SEEK_SET) == 0;
#else
  return ::fseeko(file, static_cast<off_t>(offset), SEEK_SET) == 0;
#endif
}

} // namespace detail

// Sequential reader used for replay and for finding the last good record.
class JournalReader {
public:
  struct Result {
    std::uint64_t records{0};
    std::uint64_t valid_bytes{sizeof(FileHeader)};
    bool header_ok{false};
    bool truncated_tail{false};
  };

  JournalReader()
      : buffer_(std::make_unique<std::uint8_t[]>(JOURNAL_WRITE_BUFFER_BYTES)) {}

  JournalReader(const JournalReader &) = delete;
  JournalReader &operator=(const JournalReader &) = delete;

  // Calls `on_record(const sequencer::SequencedOrder&) -> bool` for each valid
  // record in order; a false return stops the replay (the record is then
  // treated as the start of the invalid tail). Stops at the first CRC
  // mismatch or short record. Returns false only when the file cannot be
  // opened.
  template <typename Callback>
  [[nodiscard]] bool replay(const char *path, Callback &&on_record,
                            Result &result) noexcept {
    result = Result{};
    std::FILE *file = std::fopen(path, "rb");
    if (file == nullptr) {
      return false;
    }

    FileHeader header{};
    if (std::fread(&header, sizeof(header), 1, file) != 1 ||
        header.magic != JOURNAL_MAGIC || header.version != JOURNAL_VERSION ||
        header.record_size != sizeof(JournalRecord)) {
      std::fclose(file);
      result.valid_bytes = 0;
      return true;
    }
    result.header_ok = true;

    std::size_t buffered = 0;
    for (;;) {
      const std::size_t read = std::fread(buffer_.get() + buffered, 1,
                                          JOURNAL_WRITE_BUFFER_BYTES - buffered,
                                          file);
      buffered += read;

      std::size_t consumed = 0;
      while (buffered - consumed >= sizeof(JournalRecord)) {
        JournalRecord record{};
        std::memcpy(&record, buffer_.get() + consumed, sizeof(record));
        if (record.crc32 != record_checksum(record.entry) ||
            !on_record(record.entry)) {
          result.truncated_tail = true;
          std::fclose(file);
          return true;
        }
        ++result.records;
        result.valid_bytes += sizeof(JournalRecord);
        consumed += sizeof(JournalRecord);
      }

      if (consumed > 0 && consumed < buffered) {
        std::memmove(buffer_.get(), buffer_.get() + consumed,
                     buffered - consumed);
      }
      buffered -= consumed;

      if (read == 0) {
        break;
      }
    }

    if (buffered != 0) {
      result.truncated_tail = true;
    }
    std::fclose(file);
    return true;
  }

private:
  std::unique_ptr<std::uint8_t[]> buffer_;
};

// Owns the journal file and the background write loop.
class JournalWriter {
public:
  JournalWriter()
      : buffer_(std::make_unique<std::uint8_t[]>(JOURNAL_WRITE_BUFFER_BYTES)) {}

  JournalWriter(const JournalWriter &) = delete;
  JournalWriter &operator=(const JournalWriter &) = delete;

  ~JournalWriter() { close(); }

  // Opens (or creates) the journal and positions the write cursor at
  // `valid_bytes`, truncating any torn tail beyond it.
  [[nodiscard]] bool open(const char *path, std::uint64_t valid_bytes) noexcept {
    close();

    std::FILE *file = std::fopen(path, "r+b");
    const bool fresh = file == nullptr || valid_bytes < sizeof(FileHeader);
    if (file == nullptr) {
      file = std::fopen(path, "w+b");
      if (file == nullptr) {
        return false;
      }
    }
    std::setvbuf(file, nullptr, _IONBF, 0);

    if (fresh) {
      FileHeader header{};
      header.record_size = static_cast<std::uint16_t>(sizeof(JournalRecord));
      header.created_ns = core::steady_timestamp_now();
      if (!detail::truncate_file(file, 0) || !detail::seek_to(file, 0) ||
          std::fwrite(&header, sizeof(header), 1, file) != 1 ||
          !detail::sync_file(file)) {
        std::fclose(file);
        return false;
      }
      valid_bytes = sizeof(FileHeader);
    } else if (!detail::truncate_file(file, valid_bytes)) {
      std::fclose(file);
      return false;
    }

    if (!detail::seek_to(file, valid_bytes)) {
      std::fclose(file);
      return false;
    }

    file_ = file;
    bytes_written_.store(valid_bytes, std::memory_order_relaxed);
    return true;
  }

  [[nodiscard]] bool is_open() const noexcept { return file_ != nullptr; }

  // Appends one record to the in-memory batch. Flushes the batch when full.
  void append(const sequencer::SequencedOrder &entry) noexcept {
    if (file_ == nullptr) {
      return;
    }
    if (buffered_ + sizeof(JournalRecord) > JOURNAL_WRITE_BUFFER_BYTES) {
      flush();
    }
    JournalRecord record{};
    record.entry = entry;
    record.crc32 = record_checksum(entry);
    std::memcpy(buffer_.get() + buffered_, &record, sizeof(record));
    buffered_ += sizeof(record);
    ++pending_records_;
  }

  // Writes the batch to the OS. Returns false on I/O error.
  bool flush() noexcept {
    if (file_ == nullptr || buffered_ == 0) {
      return true;
    }
    const std::size_t written = std::fwrite(buffer_.get(), 1, buffered_, file_);
    const bool ok = written == buffered_;
    bytes_written_.fetch_add(written, std::memory_order_relaxed);
    records_written_.fetch_add(pending_records_, std::memory_order_relaxed);
    buffered_ = 0;
    pending_records_ = 0;
    dirty_ = true;
    if (!ok) {
      ++write_errors_;
    }
    return ok;
  }

  // Forces the written bytes onto stable storage.
  bool sync() noexcept {
    if (file_ == nullptr || !dirty_) {
      return true;
    }
    dirty_ = false;
    syncs_.fetch_add(1, std::memory_order_relaxed);
    return detail::sync_file(file_);
  }

  // Background loop: drains `queue` until `running` clears, then drains what
  // is left, flushes and syncs.
  template <typename IdleHook>
  void run(JournalQueue &queue, const std::atomic<bool> &running,
           core::Timestamp sync_interval_ns, IdleHook &&idle) noexcept {
    sequencer::SequencedOrder entry{};
    core::Timestamp last_sync = core::steady_timestamp_now();

    while (running.load(std::memory_order_acquire)) {
      bool drained_any = false;
      while (queue.pop(entry)) {
        append(entry);
        drained_any = true;
      }

      if (drained_any) {
        flush();
      }

      const core::Timestamp now = core::steady_timestamp_now();
      if (dirty_ && now - last_sync >= sync_interval_ns) {
        sync();
        last_sync = now;
      }

      if (!drained_any) {
        idle();
      }
    }

    while (queue.pop(entry)) {
      append(entry);
    }
    flush();
    sync();
  }

  void close() noexcept {
    if (file_ == nullptr) {
      return;
    }
    flush();
    sync();
    std::fclose(file_);
    file_ = nullptr;
  }

  [[nodiscard]] std::uint64_t records_written() const noexcept {
    return records_written_.load(std::memory_order_relaxed);
  }

  [[nodiscard]] std::uint64_t bytes_written() const noexcept {
    return bytes_written_.load(std::memory_order_relaxed);
  }

  [[nodiscard]] std::uint64_t syncs() const noexcept {
    return syncs_.load(std::memory_order_relaxed);
  }

  [[nodiscard]] std::uint64_t write_errors() const noexcept {
    return write_errors_;
  }

private:
  std::FILE *file_{nullptr};
  std::unique_ptr<std::uint8_t[]> buffer_;
  std::size_t buffered_{0};
  std::uint64_t pending_records_{0};
  bool dirty_{false};
  std::uint64_t write_errors_{0};

  std::atomic<std::uint64_t> records_written_{0};
  std::atomic<std::uint64_t> bytes_written_{0};
  std::atomic<std::uint64_t> syncs_{0};
};

} // namespace exchange::journal
