#pragma once

// Static credential table for gateway logins.
//
// Entries come from a participants file ("username password id" per line)
// or the built-in demo set. In open mode any username is accepted and gets a
// stable participant id for the lifetime of the process, which is convenient
// for demos with many bots.

#include <array>
#include <cstddef>
#include <cstdint>
#include <cstdio>
#include <cstring>
#include <string_view>

#include "core/types.h"
#include "gateway/session.h"

namespace exchange {

template <std::size_t MaxEntries = 4'096>
class StaticAuthenticator final : public gateway::SessionAuthenticator {
public:
  static constexpr std::size_t FIELD_LENGTH = 16;

  explicit StaticAuthenticator(bool open_mode = false) noexcept
      : open_mode_(open_mode) {}

  void set_open_mode(bool enabled) noexcept { open_mode_ = enabled; }

  bool add(std::string_view username, std::string_view password,
           core::ParticipantId participant_id) noexcept {
    if (username.empty() || username.size() > FIELD_LENGTH ||
        password.size() > FIELD_LENGTH || count_ == MaxEntries ||
        participant_id >= MaxEntries) {
      return false;
    }
    if (find(username) != nullptr) {
      return false;
    }
    Entry &entry = entries_[count_++];
    entry.username_length = static_cast<std::uint8_t>(username.size());
    entry.password_length = static_cast<std::uint8_t>(password.size());
    std::memcpy(entry.username, username.data(), username.size());
    std::memcpy(entry.password, password.data(), password.size());
    entry.participant_id = participant_id;
    if (participant_id >= next_dynamic_id_) {
      next_dynamic_id_ = participant_id + 1U;
    }
    return true;
  }

  // Lines of "username password participant_id"; '#' starts a comment.
  bool load_file(const char *path) noexcept {
    std::FILE *file = std::fopen(path, "r");
    if (file == nullptr) {
      return false;
    }
    char line[256];
    while (std::fgets(line, sizeof(line), file) != nullptr) {
      char username[64] = {};
      char password[64] = {};
      unsigned participant_id = 0;
      if (line[0] == '#' || line[0] == '\n' || line[0] == '\r') {
        continue;
      }
      if (std::sscanf(line, "%63s %63s %u", username, password,
                      &participant_id) == 3) {
        (void)add(username, password, participant_id);
      }
    }
    std::fclose(file);
    return true;
  }

  void add_defaults() noexcept {
    char name[FIELD_LENGTH + 1];
    for (unsigned index = 1; index <= 10; ++index) {
      std::snprintf(name, sizeof(name), "trader%u", index);
      (void)add(name, "pass", index);
    }
    for (unsigned index = 1; index <= 8; ++index) {
      std::snprintf(name, sizeof(name), "bot%u", index);
      (void)add(name, "pass", 100U + index);
    }
  }

  bool authenticate(std::string_view username, std::string_view password,
                    core::ParticipantId &participant_id) noexcept override {
    Entry *entry = find(username);
    if (entry != nullptr) {
      if (std::string_view(entry->password, entry->password_length) != password) {
        return false;
      }
      participant_id = entry->participant_id;
      return true;
    }
    if (!open_mode_ || next_dynamic_id_ >= MaxEntries) {
      return false;
    }
    const core::ParticipantId assigned = next_dynamic_id_;
    if (!add(username, password, assigned)) {
      return false;
    }
    participant_id = assigned;
    return true;
  }

  [[nodiscard]] std::size_t size() const noexcept { return count_; }

private:
  struct Entry {
    char username[FIELD_LENGTH]{};
    char password[FIELD_LENGTH]{};
    std::uint8_t username_length{0};
    std::uint8_t password_length{0};
    core::ParticipantId participant_id{0};
  };

  [[nodiscard]] Entry *find(std::string_view username) noexcept {
    for (std::size_t index = 0; index < count_; ++index) {
      Entry &entry = entries_[index];
      if (std::string_view(entry.username, entry.username_length) == username) {
        return &entry;
      }
    }
    return nullptr;
  }

  bool open_mode_{false};
  std::size_t count_{0};
  core::ParticipantId next_dynamic_id_{1'000};
  std::array<Entry, MaxEntries> entries_{};
};

} // namespace exchange
