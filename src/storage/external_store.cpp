#include "market/storage/external_store.h"

#include <algorithm>
#include <array>
#include <charconv>
#include <cctype>
#include <cstdint>
#include <exception>
#include <limits>
#include <map>
#include <string_view>
#include <type_traits>
#include <utility>

namespace md::storage {
namespace {

#define MD_EXTERNAL_SCALAR_FIELDS(F) \
  F(protocol)                        \
  F(kind)                            \
  F(continuity)                      \
  F(session_state)                   \
  F(source_id)                       \
  F(flags)                           \
  F(instrument_id)                   \
  F(channel_id)                      \
  F(price_scale)                     \
  F(quantity_scale)                  \
  F(amount_scale)                    \
  F(session_id)                      \
  F(local_sequence)                  \
  F(source_sequence)                 \
  F(exchange_time_ns)                \
  F(receive_time_ns)                 \
  F(send_mono_ns)                    \
  F(preprocess_time_ns)              \
  F(dispatch_time_ns)                \
  F(consume_time_ns)                 \
  F(record_offset)                   \
  F(record_index)                    \
  F(last_price)                      \
  F(open_price)                      \
  F(high_price)                      \
  F(low_price)                       \
  F(pre_close_price)                 \
  F(upper_limit_price)               \
  F(lower_limit_price)               \
  F(total_volume)                    \
  F(total_turnover)                  \
  F(open_interest)                   \
  F(depth)                           \
  F(side)                            \
  F(order_action)                    \
  F(update_action)                   \
  F(trade_price)                     \
  F(trade_quantity)                  \
  F(order_price)                     \
  F(order_quantity)                  \
  F(order_reference)                 \
  F(new_order_reference)             \
  F(bid_order_reference)             \
  F(ask_order_reference)             \
  F(tracking_number)                 \
  F(stock_locate)                    \
  F(state_code)                      \
  F(entry_type)

#define MD_EXTERNAL_ARRAY_FIELDS(F) \
  F(bid_prices)                     \
  F(ask_prices)                     \
  F(bid_quantities)                 \
  F(ask_quantities)                 \
  F(queue_volumes)                  \
  F(flags_code)

const std::array<std::string_view, 54>& columns() {
  static constexpr std::array<std::string_view, 54> value{{
#define MD_COLUMN_NAME(field) std::string_view{#field},
      MD_EXTERNAL_SCALAR_FIELDS(MD_COLUMN_NAME)
      MD_EXTERNAL_ARRAY_FIELDS(MD_COLUMN_NAME)
#undef MD_COLUMN_NAME
  }};
  return value;
}

struct JsonValue {
  enum class Type { Null, Bool, Number, String, Array, Object };
  Type type{Type::Null};
  bool boolean{false};
  std::string text{};
  std::vector<JsonValue> array{};
  std::map<std::string, JsonValue> object{};
};

class JsonParser {
 public:
  explicit JsonParser(std::string_view input) : input_(input) {}

  bool parse(JsonValue& value) {
    skip_space();
    if (!parse_value(value, 0)) {
      return false;
    }
    skip_space();
    return position_ == input_.size();
  }

 private:
  void skip_space() {
    while (position_ < input_.size() &&
           (input_[position_] == ' ' || input_[position_] == '\t' ||
            input_[position_] == '\r' || input_[position_] == '\n')) {
      ++position_;
    }
  }

  bool consume(char expected) {
    if (position_ >= input_.size() || input_[position_] != expected) {
      return false;
    }
    ++position_;
    return true;
  }

  bool literal(std::string_view expected) {
    if (input_.substr(position_, expected.size()) != expected) {
      return false;
    }
    position_ += expected.size();
    return true;
  }

  bool parse_value(JsonValue& value, std::size_t depth) {
    if (depth > 64 || position_ >= input_.size()) {
      return false;
    }
    switch (input_[position_]) {
      case 'n':
        value.type = JsonValue::Type::Null;
        return literal("null");
      case 't':
        value.type = JsonValue::Type::Bool;
        value.boolean = true;
        return literal("true");
      case 'f':
        value.type = JsonValue::Type::Bool;
        value.boolean = false;
        return literal("false");
      case '"':
        value.type = JsonValue::Type::String;
        return parse_string(value.text);
      case '[':
        return parse_array(value, depth);
      case '{':
        return parse_object(value, depth);
      default:
        value.type = JsonValue::Type::Number;
        return parse_number(value.text);
    }
  }

  bool parse_array(JsonValue& value, std::size_t depth) {
    if (!consume('[')) {
      return false;
    }
    value.type = JsonValue::Type::Array;
    skip_space();
    if (consume(']')) {
      return true;
    }
    for (;;) {
      skip_space();
      JsonValue element;
      if (!parse_value(element, depth + 1)) {
        return false;
      }
      value.array.push_back(std::move(element));
      skip_space();
      if (consume(']')) {
        return true;
      }
      if (!consume(',')) {
        return false;
      }
    }
  }

  bool parse_object(JsonValue& value, std::size_t depth) {
    if (!consume('{')) {
      return false;
    }
    value.type = JsonValue::Type::Object;
    skip_space();
    if (consume('}')) {
      return true;
    }
    for (;;) {
      skip_space();
      std::string key;
      if (!parse_string(key)) {
        return false;
      }
      skip_space();
      if (!consume(':')) {
        return false;
      }
      skip_space();
      JsonValue element;
      if (!parse_value(element, depth + 1)) {
        return false;
      }
      if (!value.object.emplace(std::move(key), std::move(element)).second) {
        return false;
      }
      skip_space();
      if (consume('}')) {
        return true;
      }
      if (!consume(',')) {
        return false;
      }
    }
  }

  bool hex4(std::uint32_t& value) {
    if (input_.size() - position_ < 4) {
      return false;
    }
    value = 0;
    for (int index = 0; index < 4; ++index) {
      const char digit = input_[position_++];
      value <<= 4U;
      if (digit >= '0' && digit <= '9') {
        value |= static_cast<std::uint32_t>(digit - '0');
      } else if (digit >= 'a' && digit <= 'f') {
        value |= static_cast<std::uint32_t>(digit - 'a' + 10);
      } else if (digit >= 'A' && digit <= 'F') {
        value |= static_cast<std::uint32_t>(digit - 'A' + 10);
      } else {
        return false;
      }
    }
    return true;
  }

  static void append_utf8(std::string& output, std::uint32_t codepoint) {
    if (codepoint <= 0x7fU) {
      output.push_back(static_cast<char>(codepoint));
    } else if (codepoint <= 0x7ffU) {
      output.push_back(static_cast<char>(0xc0U | (codepoint >> 6U)));
      output.push_back(static_cast<char>(0x80U | (codepoint & 0x3fU)));
    } else if (codepoint <= 0xffffU) {
      output.push_back(static_cast<char>(0xe0U | (codepoint >> 12U)));
      output.push_back(static_cast<char>(0x80U | ((codepoint >> 6U) & 0x3fU)));
      output.push_back(static_cast<char>(0x80U | (codepoint & 0x3fU)));
    } else {
      output.push_back(static_cast<char>(0xf0U | (codepoint >> 18U)));
      output.push_back(static_cast<char>(0x80U | ((codepoint >> 12U) & 0x3fU)));
      output.push_back(static_cast<char>(0x80U | ((codepoint >> 6U) & 0x3fU)));
      output.push_back(static_cast<char>(0x80U | (codepoint & 0x3fU)));
    }
  }

  bool parse_string(std::string& output) {
    if (!consume('"')) {
      return false;
    }
    output.clear();
    while (position_ < input_.size()) {
      const char current = input_[position_++];
      if (current == '"') {
        return true;
      }
      if (static_cast<unsigned char>(current) < 0x20U) {
        return false;
      }
      if (current != '\\') {
        output.push_back(current);
        continue;
      }
      if (position_ == input_.size()) {
        return false;
      }
      const char escaped = input_[position_++];
      switch (escaped) {
        case '"': output.push_back('"'); break;
        case '\\': output.push_back('\\'); break;
        case '/': output.push_back('/'); break;
        case 'b': output.push_back('\b'); break;
        case 'f': output.push_back('\f'); break;
        case 'n': output.push_back('\n'); break;
        case 'r': output.push_back('\r'); break;
        case 't': output.push_back('\t'); break;
        case 'u': {
          std::uint32_t codepoint = 0;
          if (!hex4(codepoint)) {
            return false;
          }
          if (codepoint >= 0xd800U && codepoint <= 0xdbffU) {
            if (!consume('\\') || !consume('u')) {
              return false;
            }
            std::uint32_t low = 0;
            if (!hex4(low) || low < 0xdc00U || low > 0xdfffU) {
              return false;
            }
            codepoint = 0x10000U + ((codepoint - 0xd800U) << 10U) +
                        (low - 0xdc00U);
          } else if (codepoint >= 0xdc00U && codepoint <= 0xdfffU) {
            return false;
          }
          append_utf8(output, codepoint);
          break;
        }
        default: return false;
      }
    }
    return false;
  }

  bool parse_number(std::string& output) {
    const std::size_t start = position_;
    if (position_ < input_.size() && input_[position_] == '-') {
      ++position_;
    }
    if (position_ == input_.size()) {
      return false;
    }
    if (input_[position_] == '0') {
      ++position_;
      if (position_ < input_.size() && std::isdigit(static_cast<unsigned char>(input_[position_]))) {
        return false;
      }
    } else {
      if (input_[position_] < '1' || input_[position_] > '9') {
        return false;
      }
      while (position_ < input_.size() &&
             std::isdigit(static_cast<unsigned char>(input_[position_]))) {
        ++position_;
      }
    }
    // MarketEvent has an integer-only schema; reject fractional/exponent forms.
    if (position_ < input_.size() &&
        (input_[position_] == '.' || input_[position_] == 'e' ||
         input_[position_] == 'E')) {
      return false;
    }
    output = std::string(input_.substr(start, position_ - start));
    return true;
  }

  std::string_view input_{};
  std::size_t position_{0};
};

const JsonValue* member(const JsonValue& value, std::string_view name) {
  if (value.type != JsonValue::Type::Object) {
    return nullptr;
  }
  const auto found = value.object.find(std::string(name));
  return found == value.object.end() ? nullptr : &found->second;
}

template <typename T>
bool decode_scalar(const JsonValue& value, T& output) {
  if constexpr (std::is_enum_v<T>) {
    std::underlying_type_t<T> decoded{};
    if (!decode_scalar(value, decoded)) {
      return false;
    }
    output = static_cast<T>(decoded);
    return true;
  } else {
    if (value.type != JsonValue::Type::Number) {
      return false;
    }
    if constexpr (std::is_signed_v<T>) {
      std::int64_t decoded = 0;
      const auto result = std::from_chars(value.text.data(),
                                          value.text.data() + value.text.size(),
                                          decoded);
      if (result.ec != std::errc{} || result.ptr != value.text.data() + value.text.size() ||
          decoded < static_cast<std::int64_t>((std::numeric_limits<T>::min)()) ||
          decoded > static_cast<std::int64_t>((std::numeric_limits<T>::max)())) {
        return false;
      }
      output = static_cast<T>(decoded);
    } else {
      std::uint64_t decoded = 0;
      const auto result = std::from_chars(value.text.data(),
                                          value.text.data() + value.text.size(),
                                          decoded);
      if (result.ec != std::errc{} || result.ptr != value.text.data() + value.text.size() ||
          decoded > static_cast<std::uint64_t>((std::numeric_limits<T>::max)())) {
        return false;
      }
      output = static_cast<T>(decoded);
    }
    return true;
  }
}

template <typename T>
void append_scalar(std::string& output, T value) {
  if constexpr (std::is_enum_v<T>) {
    append_scalar(output, static_cast<std::underlying_type_t<T>>(value));
  } else if constexpr (std::is_signed_v<T>) {
    output += std::to_string(static_cast<std::int64_t>(value));
  } else {
    output += std::to_string(static_cast<std::uint64_t>(value));
  }
}

template <typename T, std::size_t Size>
bool decode_array(const JsonValue& value, T (&output)[Size]) {
  if (value.type != JsonValue::Type::Array || value.array.size() != Size) {
    return false;
  }
  for (std::size_t index = 0; index < Size; ++index) {
    if (!decode_scalar(value.array[index], output[index])) {
      return false;
    }
  }
  return true;
}

template <typename T, std::size_t Size>
bool decode_array(const JsonValue& value, std::array<T, Size>& output) {
  if (value.type != JsonValue::Type::Array || value.array.size() != Size) {
    return false;
  }
  for (std::size_t index = 0; index < Size; ++index) {
    if (!decode_scalar(value.array[index], output[index])) {
      return false;
    }
  }
  return true;
}

template <typename T, std::size_t Size>
void append_array(std::string& output, const T (&values)[Size]) {
  output.push_back('[');
  for (std::size_t index = 0; index < Size; ++index) {
    if (index != 0) {
      output.push_back(',');
    }
    append_scalar(output, values[index]);
  }
  output.push_back(']');
}

template <typename T, std::size_t Size>
void append_array(std::string& output, const std::array<T, Size>& values) {
  output.push_back('[');
  for (std::size_t index = 0; index < Size; ++index) {
    if (index != 0) {
      output.push_back(',');
    }
    append_scalar(output, values[index]);
  }
  output.push_back(']');
}

bool decode_event(const JsonValue& value, MarketEvent& event) {
  if (value.type != JsonValue::Type::Object) {
    return false;
  }
  MarketEvent decoded{};
#define MD_DECODE_FIELD(field)                                      \
  const JsonValue* field##_value = member(value, #field);           \
  if (field##_value == nullptr ||                                   \
      !decode_scalar(*field##_value, decoded.field)) {              \
    return false;                                                   \
  }
  MD_EXTERNAL_SCALAR_FIELDS(MD_DECODE_FIELD)
#undef MD_DECODE_FIELD
#define MD_DECODE_ARRAY(field)                                      \
  const JsonValue* field##_value = member(value, #field);           \
  if (field##_value == nullptr ||                                   \
      !decode_array(*field##_value, decoded.field)) {               \
    return false;                                                   \
  }
  MD_EXTERNAL_ARRAY_FIELDS(MD_DECODE_ARRAY)
#undef MD_DECODE_ARRAY
  event = decoded;
  return true;
}

std::string event_json(const MarketEvent& event) {
  std::string output;
  output.reserve(2048);
  output.push_back('{');
  bool first = true;
#define MD_WRITE_FIELD(field)       \
  if (!first) {                     \
    output.push_back(',');          \
  }                                 \
  first = false;                    \
  output += "\"" #field "\":";    \
  append_scalar(output, event.field);
  MD_EXTERNAL_SCALAR_FIELDS(MD_WRITE_FIELD)
#undef MD_WRITE_FIELD
#define MD_WRITE_ARRAY(field)       \
  if (!first) {                     \
    output.push_back(',');          \
  }                                 \
  first = false;                    \
  output += "\"" #field "\":";    \
  append_array(output, event.field);
  MD_EXTERNAL_ARRAY_FIELDS(MD_WRITE_ARRAY)
#undef MD_WRITE_ARRAY
  output.push_back('}');
  return output;
}

std::string json_escape(std::string_view input) {
  std::string output;
  for (const char value : input) {
    switch (value) {
      case '"': output += "\\\""; break;
      case '\\': output += "\\\\"; break;
      case '\b': output += "\\b"; break;
      case '\f': output += "\\f"; break;
      case '\n': output += "\\n"; break;
      case '\r': output += "\\r"; break;
      case '\t': output += "\\t"; break;
      default:
        if (static_cast<unsigned char>(value) < 0x20U) {
          constexpr char kHex[] = "0123456789abcdef";
          const auto byte = static_cast<unsigned char>(value);
          output += "\\u00";
          output.push_back(kHex[(byte >> 4U) & 0x0fU]);
          output.push_back(kHex[byte & 0x0fU]);
        } else {
          output.push_back(value);
        }
    }
  }
  return output;
}

bool valid_identifier(std::string_view value) {
  if (value.empty() || !(std::isalpha(static_cast<unsigned char>(value.front())) ||
                         value.front() == '_')) {
    return false;
  }
  for (const char character : value) {
    if (!(std::isalnum(static_cast<unsigned char>(character)) || character == '_')) {
      return false;
    }
  }
  return true;
}

bool valid_config(const ExternalStoreConfig& config) {
  return valid_identifier(config.database) && valid_identifier(config.table) &&
         config.batch_size != 0;
}

StoreResult error_result(StoreStatus status, std::string message) {
  return StoreResult{status, 0, std::move(message)};
}

ExternalQueryResult query_error(StoreStatus status, std::string message) {
  return ExternalQueryResult{status, std::move(message), {}};
}

StoreResult execute_checked(const std::shared_ptr<Transport>& transport,
                            const TransportRequest& request,
                            TransportResponse& response) {
  try {
    response = transport->execute(request);
  } catch (const std::exception& error) {
    return error_result(StoreStatus::TransportError, error.what());
  } catch (...) {
    return error_result(StoreStatus::TransportError, "transport threw an unknown error");
  }
  if (!response.error.empty()) {
    return error_result(StoreStatus::TransportError, response.error);
  }
  if (response.status_code < 200 || response.status_code >= 300) {
    return error_result(StoreStatus::TransportError,
                        "external store returned HTTP status " +
                            std::to_string(response.status_code));
  }
  return {};
}

std::string clickhouse_url(const ExternalStoreConfig& config) {
  std::string url = config.endpoint;
  if (url.empty() || url.back() != '/') {
    url.push_back('/');
  }
  url += "?database=" + config.database;
  return url;
}

std::string column_list() {
  std::string output;
  for (const auto column : columns()) {
    if (!output.empty()) {
      output.push_back(',');
    }
    output += column;
  }
  return output;
}

std::string make_clickhouse_insert(const ExternalStoreConfig& config,
                                   std::span<const MarketEvent> events) {
  std::string body = "INSERT INTO " + config.database + "." + config.table + " (" +
                     column_list() + ") FORMAT JSONEachRow\n";
  for (const auto& event : events) {
    body += event_json(event);
    body.push_back('\n');
  }
  return body;
}

std::string make_clickhouse_query(const ExternalStoreConfig& config,
                                  const ExternalQuery& query) {
  const std::string event_time =
      "(CASE WHEN exchange_time_ns = -1 THEN receive_time_ns ELSE exchange_time_ns END)";
  std::string body = "SELECT " + column_list() + " FROM " + config.database + "." +
                     config.table + " WHERE local_sequence >= " +
                     std::to_string(query.from_sequence) +
                     " AND local_sequence <= " + std::to_string(query.to_sequence) +
                     " AND " + event_time + " >= " + std::to_string(query.from_time_ns) +
                     " AND " + event_time + " <= " + std::to_string(query.to_time_ns);
  if (query.instrument_id.has_value()) {
    body += " AND instrument_id = " + std::to_string(*query.instrument_id);
  }
  body += " ORDER BY local_sequence ASC LIMIT " + std::to_string(query.limit) +
          " FORMAT JSONEachRow";
  return body;
}

std::string dolphin_table_literal(std::span<const MarketEvent> events) {
  std::string script = "table(";
  bool first = true;
#define MD_DOLPHIN_COLUMN(field)     \
  if (!first) {                      \
    script.push_back(',');           \
  }                                  \
  first = false;                     \
  script.push_back('[');             \
  for (std::size_t index = 0; index < events.size(); ++index) { \
    if (index != 0) {                \
      script.push_back(',');         \
    }                                \
    append_scalar(script, events[index].field); \
  }                                  \
  script += "] as " #field;
  MD_EXTERNAL_SCALAR_FIELDS(MD_DOLPHIN_COLUMN)
#undef MD_DOLPHIN_COLUMN
#define MD_DOLPHIN_ARRAY(field)      \
  if (!first) {                      \
    script.push_back(',');           \
  }                                  \
  first = false;                     \
  script.push_back('[');             \
  for (std::size_t index = 0; index < events.size(); ++index) { \
    if (index != 0) {                \
      script.push_back(',');         \
    }                                \
    append_array(script, events[index].field); \
  }                                  \
  script += "] as " #field;
  MD_EXTERNAL_ARRAY_FIELDS(MD_DOLPHIN_ARRAY)
#undef MD_DOLPHIN_ARRAY
  script.push_back(')');
  return script;
}

std::string dolphin_insert_script(const ExternalStoreConfig& config,
                                  std::span<const MarketEvent> events) {
  return "t=" + dolphin_table_literal(events) + ";loadTable(\"dfs://" +
         config.database + "\",\"" + config.table + "\").tableInsert(t)";
}

std::string dolphin_query_script(const ExternalStoreConfig& config,
                                 const ExternalQuery& query) {
  const std::string event_time = "iif(exchange_time_ns == -1,receive_time_ns,exchange_time_ns)";
  std::string script = "select top " + std::to_string(query.limit) + " " +
                       column_list() + " from loadTable(\"dfs://" + config.database +
                       "\",\"" + config.table + "\") where local_sequence >= " +
                       std::to_string(query.from_sequence) + " and local_sequence <= " +
                       std::to_string(query.to_sequence) + " and " + event_time + " >= " +
                       std::to_string(query.from_time_ns) + " and " + event_time +
                       " <= " + std::to_string(query.to_time_ns);
  if (query.instrument_id.has_value()) {
    script += " and instrument_id = " + std::to_string(*query.instrument_id);
  }
  script += " order by local_sequence";
  return script;
}

TransportRequest dolphin_request(const ExternalStoreConfig& config,
                                 const std::string& script) {
  const std::string escaped_script = json_escape(script);
  const std::string escaped_session = json_escape(config.session_id);
  return TransportRequest{
      "POST", config.endpoint, "application/json; charset=utf-8",
      "{\"sessionID\":\"" + escaped_session +
          "\",\"functionName\":\"executeScript\",\"params\":[\"" +
          escaped_script + "\"]}"};
}

const JsonValue* dolphin_value(const JsonValue& root, StoreStatus& status,
                               std::string& message) {
  const JsonValue* code = member(root, "resultCode");
  std::int64_t decoded_code = -1;
  if (code == nullptr || !decode_scalar(*code, decoded_code)) {
    status = StoreStatus::InvalidResponse;
    message = "DolphinDB response is missing resultCode";
    return nullptr;
  }
  if (decoded_code != 0) {
    status = StoreStatus::TransportError;
    const JsonValue* text = member(root, "msg");
    message = "DolphinDB returned resultCode " + std::to_string(decoded_code);
    if (text != nullptr && text->type == JsonValue::Type::String) {
      message += ": " + text->text;
    }
    return nullptr;
  }
  const JsonValue* object = member(root, "object");
  if (object == nullptr || object->type != JsonValue::Type::Array ||
      object->array.empty()) {
    status = StoreStatus::InvalidResponse;
    message = "DolphinDB response has no result object";
    return nullptr;
  }
  const JsonValue* value = member(object->array.front(), "value");
  if (value == nullptr) {
    status = StoreStatus::InvalidResponse;
    message = "DolphinDB result object has no value";
    return nullptr;
  }
  status = StoreStatus::Ok;
  return value;
}

bool parse_json(const std::string& input, JsonValue& value) {
  return JsonParser(input).parse(value);
}

ExternalQueryResult parse_clickhouse_rows(const std::string& body) {
  ExternalQueryResult result;
  std::size_t position = 0;
  while (position < body.size()) {
    const auto end = body.find('\n', position);
    const auto length = (end == std::string::npos ? body.size() : end) - position;
    std::string_view line(body.data() + position, length);
    if (!line.empty() && line.back() == '\r') {
      line.remove_suffix(1);
    }
    position = end == std::string::npos ? body.size() : end + 1;
    if (line.empty()) {
      continue;
    }
    JsonValue row;
    MarketEvent event{};
    if (!JsonParser(line).parse(row) || !decode_event(row, event)) {
      return query_error(StoreStatus::InvalidResponse,
                         "invalid ClickHouse JSONEachRow event");
    }
    result.events.push_back(event);
  }
  return result;
}

ExternalQueryResult parse_dolphin_rows(const JsonValue& value) {
  ExternalQueryResult result;
  if (value.type == JsonValue::Type::Array) {
    for (const auto& row : value.array) {
      MarketEvent event{};
      if (!decode_event(row, event)) {
        return query_error(StoreStatus::InvalidResponse,
                           "invalid DolphinDB row event");
      }
      result.events.push_back(event);
    }
    return result;
  }
  if (value.type != JsonValue::Type::Object) {
    return query_error(StoreStatus::InvalidResponse,
                       "DolphinDB query value is not a table");
  }
  const JsonValue* sequences = member(value, "local_sequence");
  if (sequences == nullptr || sequences->type != JsonValue::Type::Array) {
    return query_error(StoreStatus::InvalidResponse,
                       "DolphinDB table has no local_sequence column");
  }
  const std::size_t row_count = sequences->array.size();
  for (const auto column : columns()) {
    const JsonValue* data = member(value, column);
    if (data == nullptr || data->type != JsonValue::Type::Array ||
        data->array.size() != row_count) {
      return query_error(StoreStatus::InvalidResponse,
                         "DolphinDB table columns have inconsistent lengths");
    }
  }
  for (std::size_t index = 0; index < row_count; ++index) {
    JsonValue row;
    row.type = JsonValue::Type::Object;
    for (const auto column : columns()) {
      const JsonValue* data = member(value, column);
      row.object.emplace(std::string(column), data->array[index]);
    }
    MarketEvent event{};
    if (!decode_event(row, event)) {
      return query_error(StoreStatus::InvalidResponse,
                         "invalid DolphinDB column value");
    }
    result.events.push_back(event);
  }
  return result;
}

bool empty_query(const ExternalQuery& query) {
  return query.from_sequence > query.to_sequence ||
         query.from_time_ns > query.to_time_ns || query.limit == 0;
}

}  // namespace

ExternalStore::ExternalStore(ExternalStoreConfig config,
                             std::shared_ptr<Transport> transport)
    : config_(std::move(config)), transport_(std::move(transport)) {}

bool ExternalStore::available() const noexcept {
  return !config_.endpoint.empty() && transport_ != nullptr;
}

StoreResult ExternalStore::unavailable() const {
  return error_result(StoreStatus::Unavailable,
                      "external store is unavailable: endpoint or transport is not configured");
}

ExternalQueryResult ExternalStore::unavailable_query() const {
  return query_error(StoreStatus::Unavailable,
                     "external store is unavailable: endpoint or transport is not configured");
}

ClickHouseStore::ClickHouseStore(ExternalStoreConfig config,
                                 std::shared_ptr<Transport> transport)
    : ExternalStore(std::move(config), std::move(transport)) {}

StoreResult ClickHouseStore::insert(std::span<const MarketEvent> events) {
  if (!available()) {
    return unavailable();
  }
  if (!valid_config(config_)) {
    return error_result(StoreStatus::InvalidRequest,
                        "invalid database, table, or batch size");
  }
  std::size_t completed = 0;
  while (completed < events.size()) {
    const auto count = std::min(config_.batch_size, events.size() - completed);
    const auto batch = events.subspan(completed, count);
    const TransportRequest request{"POST", clickhouse_url(config_),
                                   "application/json; charset=utf-8",
                                   make_clickhouse_insert(config_, batch)};
    TransportResponse response;
    auto status = execute_checked(transport_, request, response);
    if (!status.ok()) {
      status.rows = completed;
      return status;
    }
    completed += count;
  }
  return StoreResult{StoreStatus::Ok, completed, {}};
}

ExternalQueryResult ClickHouseStore::query(const ExternalQuery& query) {
  if (!available()) {
    return unavailable_query();
  }
  if (!valid_config(config_)) {
    return query_error(StoreStatus::InvalidRequest,
                       "invalid database, table, or batch size");
  }
  if (empty_query(query)) {
    return {};
  }
  const TransportRequest request{"POST", clickhouse_url(config_),
                                 "application/json; charset=utf-8",
                                 make_clickhouse_query(config_, query)};
  TransportResponse response;
  const auto status = execute_checked(transport_, request, response);
  if (!status.ok()) {
    return query_error(status.status, status.message);
  }
  return parse_clickhouse_rows(response.body);
}

DolphinDbStore::DolphinDbStore(ExternalStoreConfig config,
                               std::shared_ptr<Transport> transport)
    : ExternalStore(std::move(config), std::move(transport)) {}

StoreResult DolphinDbStore::insert(std::span<const MarketEvent> events) {
  if (!available()) {
    return unavailable();
  }
  if (!valid_config(config_)) {
    return error_result(StoreStatus::InvalidRequest,
                        "invalid database, table, or batch size");
  }
  std::size_t completed = 0;
  while (completed < events.size()) {
    const auto count = std::min(config_.batch_size, events.size() - completed);
    const auto batch = events.subspan(completed, count);
    const auto request = dolphin_request(config_, dolphin_insert_script(config_, batch));
    TransportResponse response;
    auto status = execute_checked(transport_, request, response);
    if (!status.ok()) {
      status.rows = completed;
      return status;
    }
    JsonValue root;
    StoreStatus parse_status = StoreStatus::Ok;
    std::string message;
    const JsonValue* value = nullptr;
    if (parse_json(response.body, root)) {
      value = dolphin_value(root, parse_status, message);
    } else {
      parse_status = StoreStatus::InvalidResponse;
      message = "invalid DolphinDB JSON response";
    }
    std::uint64_t inserted = 0;
    if (value == nullptr || !decode_scalar(*value, inserted) || inserted != count) {
      if (value == nullptr && parse_status != StoreStatus::Ok) {
        status = error_result(parse_status, std::move(message));
      } else {
        status = error_result(StoreStatus::InvalidResponse,
                              "DolphinDB insert count does not match the batch");
      }
      status.rows = completed;
      return status;
    }
    completed += count;
  }
  return StoreResult{StoreStatus::Ok, completed, {}};
}

ExternalQueryResult DolphinDbStore::query(const ExternalQuery& query) {
  if (!available()) {
    return unavailable_query();
  }
  if (!valid_config(config_)) {
    return query_error(StoreStatus::InvalidRequest,
                       "invalid database, table, or batch size");
  }
  if (empty_query(query)) {
    return {};
  }
  const auto request = dolphin_request(config_, dolphin_query_script(config_, query));
  TransportResponse response;
  const auto status = execute_checked(transport_, request, response);
  if (!status.ok()) {
    return query_error(status.status, status.message);
  }
  JsonValue root;
  if (!parse_json(response.body, root)) {
    return query_error(StoreStatus::InvalidResponse, "invalid DolphinDB JSON response");
  }
  StoreStatus parse_status = StoreStatus::Ok;
  std::string message;
  const JsonValue* value = dolphin_value(root, parse_status, message);
  if (value == nullptr) {
    return query_error(parse_status, std::move(message));
  }
  return parse_dolphin_rows(*value);
}

}  // namespace md::storage
