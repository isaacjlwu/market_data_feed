#pragma once

#include "market/event.h"

#include <cstdint>
#include <functional>
#include <memory>
#include <string>
#include <string_view>
#include <vector>

namespace md::ingest {

struct AdapterConfig {
  std::string name;
  std::vector<std::uint32_t> instruments;
};

class ISourceAdapter {
 public:
  virtual ~ISourceAdapter() = default;
  virtual Protocol protocol() const noexcept = 0;
  virtual bool init(const AdapterConfig& config) = 0;
  virtual bool start() = 0;
  virtual bool subscribe(const std::vector<std::uint32_t>& instruments) = 0;
  virtual bool connect() = 0;
  virtual void stop() noexcept = 0;
  virtual SessionState state() const noexcept = 0;
  virtual std::string last_error() const = 0;
};

using AdapterFactory = std::function<std::unique_ptr<ISourceAdapter>()>;

struct AdapterDescriptor {
  Protocol protocol{Protocol::Custom};
  std::string name;
  bool external_dependency_required{false};
};

class AdapterRegistry {
 public:
  AdapterRegistry();

  void register_factory(Protocol protocol, AdapterFactory factory);
  std::unique_ptr<ISourceAdapter> create(Protocol protocol) const;
  const AdapterDescriptor* find(Protocol protocol) const noexcept;
  const std::vector<AdapterDescriptor>& descriptors() const noexcept;

 private:
  std::vector<AdapterDescriptor> descriptors_;
  std::vector<AdapterFactory> factories_;
};

}  // namespace md::ingest
