#include "market/ingest/adapter.h"

#include <algorithm>

namespace md::ingest {

AdapterRegistry::AdapterRegistry() {
  descriptors_ = {
      {Protocol::Custom, "custom", false},
      {Protocol::Ctp, "ctp", true},
      {Protocol::OpenCtp, "openctp", true},
      {Protocol::Xtp, "xtp", true},
      {Protocol::Itch, "itch", false},
      {Protocol::Fix, "fix", true},
      {Protocol::CmeMdp, "cme-mdp", true},
      {Protocol::NyseArca, "nyse-arca", true},
      {Protocol::Femas, "femas", true},
      {Protocol::Esunny, "esunny", true},
      {Protocol::WebSocket, "websocket", true},
      {Protocol::Http, "http", true},
  };
  factories_.resize(descriptors_.size());
}

void AdapterRegistry::register_factory(Protocol protocol, AdapterFactory factory) {
  const auto it = std::find_if(descriptors_.begin(), descriptors_.end(),
                               [&](const auto& item) { return item.protocol == protocol; });
  if (it == descriptors_.end()) {
    return;
  }
  factories_[static_cast<std::size_t>(std::distance(descriptors_.begin(), it))] = std::move(factory);
}

std::unique_ptr<ISourceAdapter> AdapterRegistry::create(Protocol protocol) const {
  const auto it = std::find_if(descriptors_.begin(), descriptors_.end(),
                               [&](const auto& item) { return item.protocol == protocol; });
  if (it == descriptors_.end()) {
    return nullptr;
  }
  const auto& factory = factories_[static_cast<std::size_t>(std::distance(descriptors_.begin(), it))];
  return factory ? factory() : nullptr;
}

const AdapterDescriptor* AdapterRegistry::find(Protocol protocol) const noexcept {
  const auto it = std::find_if(descriptors_.begin(), descriptors_.end(),
                               [&](const auto& item) { return item.protocol == protocol; });
  return it == descriptors_.end() ? nullptr : &*it;
}

const std::vector<AdapterDescriptor>& AdapterRegistry::descriptors() const noexcept {
  return descriptors_;
}

}  // namespace md::ingest
