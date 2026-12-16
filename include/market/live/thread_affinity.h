#pragma once

#include <cerrno>
#include <cstdlib>
#include <cstring>
#include <dirent.h>
#include <sched.h>
#include <sys/syscall.h>
#include <unistd.h>

#include <atomic>
#include <iostream>
#include <stdexcept>
#include <string>
#include <thread>

namespace live {

inline int parse_cpu_env(const char* name, const char* value) {
  if (value == nullptr || *value == '\0') {
    throw std::runtime_error(std::string(name) + " is empty");
  }
  char* end = nullptr;
  errno = 0;
  const long parsed = std::strtol(value, &end, 10);
  if (errno != 0 || end == value || *end != '\0' || parsed < 0 || parsed >= CPU_SETSIZE) {
    throw std::runtime_error(std::string("invalid ") + name + ": " + value);
  }
  return static_cast<int>(parsed);
}

inline void pin_tid(int tid, int cpu) {
  cpu_set_t set;
  CPU_ZERO(&set);
  CPU_SET(static_cast<size_t>(cpu), &set);
  if (::sched_setaffinity(tid, sizeof(set), &set) != 0) {
    if (errno == ESRCH) return;
    throw std::runtime_error("sched_setaffinity(cpu=" + std::to_string(cpu) +
                             ") failed: " + std::strerror(errno));
  }
}

inline int pin_other_threads(int cpu) {
  DIR* dir = ::opendir("/proc/self/task");
  if (dir == nullptr) throw std::runtime_error("cannot open /proc/self/task");
  const int self = static_cast<int>(::syscall(SYS_gettid));
  int pinned = 0;
  while (dirent* entry = ::readdir(dir)) {
    const char* name = entry->d_name;
    if (name[0] < '0' || name[0] > '9') continue;
    const int tid = std::atoi(name);
    if (tid == self) continue;
    pin_tid(tid, cpu);
    ++pinned;
  }
  ::closedir(dir);
  return pinned;
}

inline void start_sdk_core_keeper(int cpu) {
  std::thread([cpu] {
    cpu_set_t set;
    CPU_ZERO(&set);
    CPU_SET(static_cast<size_t>(cpu), &set);
    if (::sched_setaffinity(0, sizeof(set), &set) != 0) {
      std::clog << "[affinity] sdk keeper cpu=" << cpu
                << " affinity failed: " << std::strerror(errno) << std::endl;
      return;
    }
    struct sched_param param {};
    if (::sched_setscheduler(0, SCHED_IDLE, &param) != 0) {
      std::clog << "[affinity] sdk keeper cpu=" << cpu
                << " SCHED_IDLE failed: " << std::strerror(errno) << std::endl;
      return;
    }
    std::clog << "[affinity] sdk keeper spinning on cpu=" << cpu << std::endl;
    for (;;) {
#if defined(__x86_64__) || defined(__i386__)
      __builtin_ia32_pause();
#else
      std::atomic_signal_fence(std::memory_order_seq_cst);
#endif
    }
  }).detach();
}

// Live processes are started inside a two-CPU mask so that every thread stays on
// the isolated cores. This narrows each thread further: the calling thread keeps
// the hot core, while SDK-created threads are moved to the second core. Call it
// after the SDK has created its threads (Init/connect), not before.
inline void apply_thread_affinity_from_env() {
  const char* app_value = std::getenv("LIVE_APP_CPU");
  if (app_value == nullptr || *app_value == '\0') return;
  const int app_cpu = parse_cpu_env("LIVE_APP_CPU", app_value);
  pin_tid(0, app_cpu);

  const char* sdk_value = std::getenv("LIVE_SDK_CPU");
  const char* keeper_value = std::getenv("LIVE_SDK_KEEPER");
  const bool keeper_enabled = !(keeper_value != nullptr && std::strcmp(keeper_value, "0") == 0);
  int sdk_threads = 0;
  if (sdk_value != nullptr && *sdk_value != '\0') {
    const int sdk_cpu = parse_cpu_env("LIVE_SDK_CPU", sdk_value);
    sdk_threads = pin_other_threads(sdk_cpu);
    if (keeper_enabled) start_sdk_core_keeper(sdk_cpu);
  }

  std::clog << "[affinity] main_cpu=" << app_cpu;
  if (sdk_value != nullptr && *sdk_value != '\0') {
    std::clog << " sdk_cpu=" << sdk_value << " sdk_threads=" << sdk_threads
              << " sdk_keeper=" << (keeper_enabled ? "on" : "off");
  }
  std::clog << std::endl;
}

}  // namespace live
