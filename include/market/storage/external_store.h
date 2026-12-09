#pragma once

#include "market/event.h"

#include <cstddef>
#include <cstdint>
#include <limits>
#include <memory>
#include <optional>
#include <span>
#include <string>
#include <vector>

namespace md::storage {

struct TransportRequest {
  std::string method{};
  std::string url{};
  std::string content_type{};
  std::string body{};
};

struct TransportResponse {
  int status_code{0};
  std::string body{};
  std::string error{};
};

// Caller-owned HTTP/native transports implement this boundary. No network
// transport is constructed implicitly by the storage adapters.
class Transport {
 public:
  virtual ~Transport() = default;
  virtual TransportResponse execute(const TransportRequest& request) = 0;
};

enum class StoreStatus : std::uint8_t {
  Ok = 0,
  Unavailable = 1,
  InvalidRequest = 2,
  TransportError = 3,
  InvalidResponse = 4,
};

struct StoreResult {
  StoreStatus status{StoreStatus::Ok};
  std::size_t rows{0};
  std::string message{};
  bool ok() const noexcept { return status == StoreStatus::Ok; }
};

struct ExternalQuery {
  std::uint64_t from_sequence{1};
  std::uint64_t to_sequence{std::numeric_limits<std::uint64_t>::max()};
  std::int64_t from_time_ns{std::numeric_limits<std::int64_t>::min()};
  std::int64_t to_time_ns{std::numeric_limits<std::int64_t>::max()};
  std::optional<std::uint32_t> instrument_id{};
  std::size_t limit{1000};
};

struct ExternalQueryResult {
  StoreStatus status{StoreStatus::Ok};
  std::string message{};
  std::vector<MarketEvent> events{};
  bool ok() const noexcept { return status == StoreStatus::Ok; }
};

struct ExternalStoreConfig {
  std::string endpoint{};
  std::string database{"market_data"};
  std::string table{"market_events"};
  std::string session_id{"0"};
  std::size_t batch_size{1000};
};

class ExternalStore {
 public:
  virtual ~ExternalStore() = default;
  virtual StoreResult insert(std::span<const MarketEvent> events) = 0;
  virtual ExternalQueryResult query(const ExternalQuery& query) = 0;

 protected:
  ExternalStore(ExternalStoreConfig config, std::shared_ptr<Transport> transport);

  bool available() const noexcept;
  StoreResult unavailable() const;
  ExternalQueryResult unavailable_query() const;

  ExternalStoreConfig config_{};
  std::shared_ptr<Transport> transport_{};
};

// ClickHouse HTTP POST with JSONEachRow insert/query bodies.
class ClickHouseStore final : public ExternalStore {
 public:
  ClickHouseStore(ExternalStoreConfig config,
                  std::shared_ptr<Transport> transport = {});
  StoreResult insert(std::span<const MarketEvent> events) override;
  ExternalQueryResult query(const ExternalQuery& query) override;
};

// DolphinDB HTTP executeScript requests. Query results accept the native table
// column-array representation (and row objects for transport gateways).
class DolphinDbStore final : public ExternalStore {
 public:
  DolphinDbStore(ExternalStoreConfig config,
                 std::shared_ptr<Transport> transport = {});
  StoreResult insert(std::span<const MarketEvent> events) override;
  ExternalQueryResult query(const ExternalQuery& query) override;
};

}  // namespace md::storage
