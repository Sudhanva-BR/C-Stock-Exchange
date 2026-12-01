#pragma once

// Small portable helpers for latency-sensitive threads: CPU pinning, thread
// naming, pause instructions and a bounded spin/yield backoff.

#include <chrono>
#include <cstddef>
#include <cstdint>
#include <thread>

#if defined(_WIN32)
#ifndef WIN32_LEAN_AND_MEAN
#define WIN32_LEAN_AND_MEAN
#endif
#ifndef NOMINMAX
#define NOMINMAX
#endif
#include <windows.h>
#elif defined(__APPLE__)
#include <mach/mach.h>
#include <mach/thread_policy.h>
#include <pthread.h>
#else
#include <pthread.h>
#include <sched.h>
#endif

#if defined(__x86_64__) || defined(_M_X64) || defined(__i386__)
#include <immintrin.h>
#endif

namespace exchange::core {

inline void cpu_relax() noexcept {
#if defined(__x86_64__) || defined(_M_X64) || defined(__i386__)
  _mm_pause();
#elif defined(__aarch64__) || defined(_M_ARM64)
  asm volatile("isb" ::: "memory");
#else
  std::this_thread::yield();
#endif
}

// Pins the calling thread to one logical core. Returns false when the
// platform refuses (macOS only honours this as an affinity *hint*).
inline bool pin_current_thread(int core) noexcept {
  if (core < 0) {
    return false;
  }
#if defined(_WIN32)
  const DWORD_PTR mask = static_cast<DWORD_PTR>(1) << core;
  return ::SetThreadAffinityMask(::GetCurrentThread(), mask) != 0;
#elif defined(__APPLE__)
  thread_affinity_policy_data_t policy{core + 1};
  return ::thread_policy_set(::pthread_mach_thread_np(::pthread_self()),
                             THREAD_AFFINITY_POLICY,
                             reinterpret_cast<thread_policy_t>(&policy),
                             THREAD_AFFINITY_POLICY_COUNT) == KERN_SUCCESS;
#else
  cpu_set_t set;
  CPU_ZERO(&set);
  CPU_SET(static_cast<std::size_t>(core), &set);
  return ::pthread_setaffinity_np(::pthread_self(), sizeof(set), &set) == 0;
#endif
}

inline void set_current_thread_name(const char *name) noexcept {
#if defined(_WIN32)
  // Resolved at run time so the binary also links/runs with toolchains or
  // Windows versions that predate SetThreadDescription.
  using SetDescriptionFn = HRESULT(WINAPI *)(HANDLE, PCWSTR);
  static const SetDescriptionFn set_description = [] {
    const HMODULE kernel = ::GetModuleHandleW(L"kernel32.dll");
    return kernel == nullptr
               ? nullptr
               : reinterpret_cast<SetDescriptionFn>(reinterpret_cast<void *>(
                     ::GetProcAddress(kernel, "SetThreadDescription")));
  }();
  if (set_description == nullptr) {
    return;
  }
  wchar_t wide[64];
  std::size_t index = 0;
  for (; index < 63 && name[index] != '\0'; ++index) {
    wide[index] = static_cast<wchar_t>(name[index]);
  }
  wide[index] = L'\0';
  (void)set_description(::GetCurrentThread(), wide);
#elif defined(__APPLE__)
  (void)::pthread_setname_np(name);
#else
  (void)::pthread_setname_np(::pthread_self(), name);
#endif
}

// Spin for a while, then yield, then sleep briefly. Hot threads call
// `reset()` whenever they do useful work so they stay in the spin phase.
class Backoff {
public:
  explicit Backoff(bool busy_spin = false, bool low_power = false) noexcept
      : busy_spin_(busy_spin), low_power_(low_power && !busy_spin) {}

  void reset() noexcept { count_ = 0; }

  void operator()() noexcept {
    if (busy_spin_) {
      cpu_relax();
      return;
    }
    if (low_power_) {
      // Shared or tiny CPUs (cloud demos): never spin, nap straight away.
      std::this_thread::sleep_for(std::chrono::milliseconds(1));
      return;
    }
    if (count_ < SPIN_LIMIT) {
      cpu_relax();
    } else if (count_ < YIELD_LIMIT) {
      std::this_thread::yield();
    } else if (count_ < SHORT_SLEEP_LIMIT) {
      // Recently busy: short naps keep wake-up latency low.
      std::this_thread::sleep_for(std::chrono::microseconds(50));
    } else {
      // Idle for a while (roughly 0.1-0.2 s): nap longer so an idle
      // process costs almost no CPU. Adds at most ~1 ms to the first
      // request after a quiet period; busy-spin mode never gets here.
      std::this_thread::sleep_for(std::chrono::milliseconds(1));
      return;
    }
    ++count_;
  }

private:
  static constexpr std::uint32_t SPIN_LIMIT = 2'000;
  static constexpr std::uint32_t YIELD_LIMIT = 2'200;
  static constexpr std::uint32_t SHORT_SLEEP_LIMIT = 4'200;

  bool busy_spin_{false};
  bool low_power_{false};
  std::uint32_t count_{0};
};

} // namespace exchange::core
