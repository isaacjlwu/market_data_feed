#pragma once

#include "market/event.h"
#include "sim/event_source.h"

#include <cstdint>
#include <memory>
#include <string>

namespace md {

// Optional normalized Quote/Trade publisher. Existing in-process and disk
// paths remain independent; readers never modify or unlink the shared area.
class ShmJournalPublisher {
 public:
  ShmJournalPublisher(const std::string& name, std::uint64_t slots);
  bool publish(const MarketEvent& event);
  void close();
  std::uint64_t committed_sequence() const;
  const std::string& error() const { return error_; }

 private:
  sim::ShmJournalWriter writer_;
  std::string error_;
};

}  // namespace md
