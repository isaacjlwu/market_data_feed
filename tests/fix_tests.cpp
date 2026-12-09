#include "market/ingest/fix.h"

#include <algorithm>
#include <cstdint>
#include <exception>
#include <iostream>
#include <numeric>
#include <stdexcept>
#include <string>
#include <string_view>
#include <vector>

#ifndef FIX44_XML_PATH
#define FIX44_XML_PATH "spec/FIX44.xml"
#endif

namespace {

int failures = 0;
std::uint64_t checks = 0;
std::string dictionary_path = FIX44_XML_PATH;

#define CHECK(expression)                                               \
  do {                                                                  \
    ++checks;                                                           \
    if (!(expression)) {                                                \
      ++failures;                                                       \
      std::cerr << __FILE__ << ':' << __LINE__ << ": CHECK failed: "  \
                << #expression << '\n';                                 \
    }                                                                   \
  } while (false)

constexpr char kSoh = '\x01';

std::string wire(std::string_view fields) {
  std::string result(fields);
  for (char& c : result) {
    if (c == '|') {
      c = kSoh;
    }
  }
  return result;
}

std::string message(std::string_view type, std::string body = {},
                    std::uint64_t sequence = 7, std::string extra_header = {}) {
  std::string payload = "35=" + std::string(type) +
                        "|49=CLIENT|56=SERVER|34=" + std::to_string(sequence) + "|";
  payload += extra_header;
  payload += "52=20240102-03:04:05.123|";
  payload += body;
  const std::string prefix = "8=FIX.4.4|9=" + std::to_string(wire(payload).size()) +
                             "|" + payload;
  const std::string prefix_wire = wire(prefix);
  unsigned checksum = 0;
  for (const unsigned char c : prefix_wire) {
    checksum = (checksum + c) % 256;
  }
  std::string sum = std::to_string(checksum);
  sum.insert(sum.begin(), 3 - sum.size(), '0');
  return prefix_wire + wire("10=" + sum + "|");
}

std::string snapshot(std::string body = {}) {
  if (body.empty()) {
    body = "55=ABC|207=TEST|268=3|"
           "269=0|270=12.3456|271=100|299=101|"
           "269=1|270=12.3500|271=200|299=102|"
           "269=2|270=12.3400|271=1.25|37=103|";
  }
  return message("W", std::move(body));
}

std::string incremental(std::string body = {}) {
  if (body.empty()) {
    body = "268=2|"
           "279=0|269=0|278=12345|55=ABC|207=TEST|270=12.3400|271=1.25|"
           "279=2|269=1|280=67890|55=ABC|207=TEST|270=12.3500|271=2.50|";
  }
  return message("X", std::move(body), 8);
}

struct Harness {
  Harness() {
    id = registry.register_instrument("TEST", "ABC", 10000, 100);
    other_id = registry.register_instrument("TEST", "OTHER", 100, 100);
    exact_id = registry.register_instrument("TEST", "EXACT", 100, 100);
    overflow_id = registry.register_instrument("TEST", "OVERFLOW", 1, 1);
    decoder = std::make_unique<md::FixDecoder>(
        registry, dictionary_path,
        [this](const md::MarketEvent& event) { events.push_back(event); },
        [this](const md::FixError& error) { errors.push_back(error); });
  }

  md::InstrumentRegistry registry;
  std::uint32_t id{0};
  std::uint32_t other_id{0};
  std::uint32_t exact_id{0};
  std::uint32_t overflow_id{0};
  std::vector<md::MarketEvent> events;
  std::vector<md::FixError> errors;
  std::unique_ptr<md::FixDecoder> decoder;
};

void test_snapshot_projection() {
  Harness h;
  const std::string raw = snapshot();
  CHECK(h.decoder->feed(raw.data(), raw.size()) == raw.size());
  CHECK(h.decoder->finish());
  CHECK(h.decoder->buffered_bytes() == 0);
  CHECK(h.errors.empty());
  CHECK(h.decoder->stats().bytes == raw.size());
  CHECK(h.decoder->stats().messages == 1);
  CHECK(h.decoder->stats().events == 3);
  CHECK(h.decoder->stats().count("W") == 1);
  CHECK(h.events.size() == 3);
  if (h.events.size() != 3) {
    return;
  }
  const auto& bid = h.events[0];
  CHECK(bid.protocol == md::Protocol::Fix);
  CHECK(bid.kind == md::EventKind::Quote);
  CHECK(bid.continuity == md::Continuity::Session);
  CHECK(bid.instrument_id == h.id);
  CHECK(bid.source_sequence == 7);
  CHECK(bid.exchange_time_ns == 1704164645123000000LL);
  CHECK(bid.receive_time_ns > 0);
  CHECK(bid.record_offset == 0);
  CHECK(bid.record_index == 0);
  CHECK(bid.local_sequence == 0);
  CHECK(bid.price_scale == 10000);
  CHECK(bid.quantity_scale == 100);
  CHECK(bid.side == md::Side::Buy);
  CHECK(bid.entry_type == '0');
  CHECK(bid.bid_prices[0] == 123456);
  CHECK(bid.bid_quantities[0] == 10000);
  CHECK(bid.order_reference == 101);
  CHECK(h.events[1].ask_prices[0] == 123500);
  CHECK(h.events[1].ask_quantities[0] == 20000);
  CHECK(h.events[1].order_reference == 102);
  CHECK(h.events[2].kind == md::EventKind::Trade);
  CHECK(h.events[2].trade_price == 123400);
  CHECK(h.events[2].trade_quantity == 125);
  CHECK(h.events[2].order_reference == 103);
  CHECK(h.events[2].local_sequence == 2);
}

void test_incremental_projection() {
  Harness h;
  const std::string raw = incremental();
  h.decoder->feed(raw.data(), raw.size());
  CHECK(h.errors.empty());
  CHECK(h.events.size() == 2);
  CHECK(h.decoder->stats().messages == 1);
  CHECK(h.decoder->stats().events == 2);
  CHECK(h.decoder->stats().count("X") == 1);
  if (h.events.size() != 2) {
    return;
  }
  CHECK(h.events[0].kind == md::EventKind::OrderBookDelta);
  CHECK(h.events[0].continuity == md::Continuity::Strict);
  CHECK(h.events[0].update_action == md::UpdateAction::New);
  CHECK(h.events[0].source_sequence == 8);
  CHECK(h.events[0].order_reference == 12345);
  CHECK(h.events[0].order_price == 123400);
  CHECK(h.events[0].order_quantity == 125);
  CHECK(h.events[0].bid_prices[0] == 123400);
  CHECK(h.events[0].bid_quantities[0] == 125);
  CHECK(h.events[1].update_action == md::UpdateAction::Delete);
  CHECK(h.events[1].order_reference == 67890);
  CHECK(h.events[1].ask_prices[0] == 123500);
  CHECK(h.events[1].ask_quantities[0] == 250);
}

void test_admin_projection_and_coalescing() {
  Harness h;
  const std::string raw = message("A", "98=0|108=30|", 1) + message("0", {}, 2) +
                          message("1", "112=PING|", 3) + message("5", "58=BYE|", 4);
  h.decoder->feed(raw.data(), raw.size());
  CHECK(h.errors.empty());
  CHECK(h.events.size() == 4);
  CHECK(h.decoder->stats().messages == 4);
  CHECK(h.decoder->stats().count("A") == 1);
  CHECK(h.decoder->stats().count("0") == 1);
  CHECK(h.decoder->stats().count("1") == 1);
  CHECK(h.decoder->stats().count("5") == 1);
  if (h.events.size() != 4) {
    return;
  }
  CHECK(h.events[0].kind == md::EventKind::Session);
  CHECK(h.events[0].session_state == md::SessionState::Synchronizing);
  CHECK(h.events[1].kind == md::EventKind::Heartbeat);
  CHECK(h.events[1].continuity == md::Continuity::HeartbeatOnly);
  CHECK(h.events[2].kind == md::EventKind::Session);
  CHECK(h.events[2].session_state == md::SessionState::Streaming);
  CHECK(h.events[3].kind == md::EventKind::Session);
  CHECK(h.events[3].session_state == md::SessionState::Closed);
  CHECK(h.events[3].source_sequence == 4);
}

void same_market_event(const md::MarketEvent& a, const md::MarketEvent& b) {
  CHECK(a.protocol == b.protocol);
  CHECK(a.kind == b.kind);
  CHECK(a.continuity == b.continuity);
  CHECK(a.session_state == b.session_state);
  CHECK(a.flags == b.flags);
  CHECK(a.instrument_id == b.instrument_id);
  CHECK(a.price_scale == b.price_scale);
  CHECK(a.quantity_scale == b.quantity_scale);
  CHECK(a.local_sequence == b.local_sequence);
  CHECK(a.source_sequence == b.source_sequence);
  CHECK(a.exchange_time_ns == b.exchange_time_ns);
  CHECK(a.record_offset == b.record_offset);
  CHECK(a.record_index == b.record_index);
  CHECK(a.side == b.side);
  CHECK(a.update_action == b.update_action);
  CHECK(a.bid_prices == b.bid_prices);
  CHECK(a.ask_prices == b.ask_prices);
  CHECK(a.bid_quantities == b.bid_quantities);
  CHECK(a.ask_quantities == b.ask_quantities);
  CHECK(a.trade_price == b.trade_price);
  CHECK(a.trade_quantity == b.trade_quantity);
  CHECK(a.order_price == b.order_price);
  CHECK(a.order_quantity == b.order_quantity);
  CHECK(a.order_reference == b.order_reference);
  CHECK(a.entry_type == b.entry_type);
}

void test_every_split_and_bytewise() {
  const std::string raw = snapshot() + incremental();
  for (std::size_t split = 0; split <= raw.size(); ++split) {
    Harness h;
    h.decoder->feed(raw.data(), split);
    h.decoder->feed(raw.data() + split, raw.size() - split);
    CHECK(h.errors.empty());
    CHECK(h.events.size() == 5);
    CHECK(h.decoder->finish());
    if (!h.errors.empty() || h.events.size() != 5) {
      std::cerr << "split failure at " << split << "/" << raw.size() << '\n';
      return;
    }
  }

  Harness coalesced;
  Harness bytewise;
  coalesced.decoder->feed(raw.data(), raw.size());
  for (const char c : raw) {
    bytewise.decoder->feed(&c, 1);
  }
  CHECK(coalesced.events.size() == bytewise.events.size());
  CHECK(coalesced.decoder->stats().messages == bytewise.decoder->stats().messages);
  CHECK(coalesced.decoder->stats().bytes == bytewise.decoder->stats().bytes);
  if (coalesced.events.size() == bytewise.events.size()) {
    for (std::size_t i = 0; i < coalesced.events.size(); ++i) {
      same_market_event(coalesced.events[i], bytewise.events[i]);
    }
  }
}

void expect_error(const std::string& raw, md::FixErrorCode code) {
  static int case_id = 0;
  ++case_id;
  Harness h;
  const std::string good = message("0", {}, 99);
  const std::string input = raw + good;
  for (std::size_t offset = 0; offset < input.size();) {
    const std::size_t amount = std::min<std::size_t>(11, input.size() - offset);
    h.decoder->feed(input.data() + offset, amount);
    offset += amount;
  }
  CHECK(!h.errors.empty());
  if (!h.errors.empty()) {
    CHECK(h.errors.front().code == code);
  }
  CHECK(h.decoder->stats().rejected >= 1);
  CHECK(h.decoder->stats().messages == 1);
  CHECK(h.events.size() == 1);
  if (!h.events.empty()) {
    CHECK(h.events.back().source_sequence == 99);
  }
  if (h.errors.empty() || h.errors.front().code != code ||
      h.decoder->stats().messages != 1 || h.events.size() != 1) {
    std::cerr << "error case " << case_id << ": expected="
              << static_cast<int>(code) << " errors=" << h.errors.size()
              << " messages=" << h.decoder->stats().messages
              << " events=" << h.events.size()
              << " buffered=" << h.decoder->buffered_bytes() << '\n';
    for (const auto& error : h.errors) {
      std::cerr << "  code=" << static_cast<int>(error.code)
                << " type=" << error.msg_type << " detail=" << error.detail << '\n';
    }
  }
}

void test_error_paths() {
  std::string bad_checksum = snapshot();
  const auto checksum = bad_checksum.rfind("10=");
  CHECK(checksum != std::string::npos);
  bad_checksum[checksum + 3] = bad_checksum[checksum + 3] == '0' ? '1' : '0';
  expect_error(bad_checksum, md::FixErrorCode::Parse);

  std::string bad_length = snapshot();
  const auto length = bad_length.find("9=");
  const auto delimiter = bad_length.find(kSoh, length);
  const auto declared = std::stoul(bad_length.substr(length + 2, delimiter - length - 2));
  bad_length.replace(length + 2, delimiter - length - 2, std::to_string(declared + 1));
  expect_error(bad_length, md::FixErrorCode::Parse);

  std::string nonnumeric_length = snapshot();
  const auto length_pos = nonnumeric_length.find("9=");
  const auto length_end = nonnumeric_length.find(kSoh, length_pos);
  nonnumeric_length.replace(length_pos + 2, length_end - length_pos - 2, "BAD");
  expect_error(nonnumeric_length, md::FixErrorCode::Parse);

  expect_error(snapshot("207=TEST|268=1|269=0|270=1|271=1|"),
               md::FixErrorCode::Dictionary);
  expect_error(message("A", "98=0|"), md::FixErrorCode::Dictionary);
  expect_error(snapshot("55=ABC|207=TEST|268=1|269=Z|270=1|271=1|"),
               md::FixErrorCode::Dictionary);
  expect_error(snapshot("55=ABC|207=TEST|268=2|269=0|270=1|271=1|"),
               md::FixErrorCode::Dictionary);
  expect_error(message("ZZ", {}, 9), md::FixErrorCode::UnknownMessage);
  expect_error(snapshot("55=UNKNOWN|207=TEST|268=1|269=0|270=1|271=1|"),
               md::FixErrorCode::Mapping);
  expect_error(incremental("268=1|279=0|269=0|207=TEST|270=1|271=1|"),
               md::FixErrorCode::Mapping);
  expect_error(incremental("268=1|279=0|278=1|55=ABC|207=TEST|270=1|271=1|"),
               md::FixErrorCode::Mapping);
  expect_error(snapshot("55=EXACT|207=TEST|268=1|269=0|270=12.345|271=1|"),
               md::FixErrorCode::Mapping);
  expect_error(snapshot("55=OVERFLOW|207=TEST|268=1|269=0|270=9223372036854775808|271=1|"),
               md::FixErrorCode::Mapping);
}

void test_exact_scaling_and_poss_dup() {
  Harness h;
  const std::string raw = snapshot(
      "55=EXACT|207=TEST|268=1|269=0|270=12.3400|271=1.2300|");
  h.decoder->feed(raw.data(), raw.size());
  CHECK(h.errors.empty());
  CHECK(h.events.size() == 1);
  if (!h.events.empty()) {
    CHECK(h.events[0].instrument_id == h.exact_id);
    CHECK(h.events[0].bid_prices[0] == 1234);
    CHECK(h.events[0].bid_quantities[0] == 123);
  }

  Harness duplicate;
  const std::string repeated = message(
      "W", "55=ABC|207=TEST|268=1|269=2|270=-12.34|271=2|", 42,
      "43=Y|122=20240102-03:04:04.999|");
  duplicate.decoder->feed(repeated.data(), repeated.size());
  CHECK(duplicate.errors.empty());
  CHECK(duplicate.events.size() == 1);
  if (!duplicate.events.empty()) {
    CHECK((duplicate.events[0].flags & md::kFixPossDupFlag) != 0);
    CHECK(duplicate.events[0].source_sequence == 42);
    CHECK(duplicate.events[0].trade_price == -123400);
    CHECK(duplicate.events[0].trade_quantity == 200);
  }
}

void test_finish_reset_and_callback_exceptions() {
  Harness h;
  const std::string raw = snapshot();
  h.decoder->feed(raw.data(), raw.size() / 2);
  CHECK(h.decoder->buffered_bytes() == raw.size() / 2);
  CHECK(!h.decoder->finish());
  CHECK(h.decoder->stats().truncated == 1);
  CHECK(h.decoder->stats().trailing == raw.size() / 2);
  CHECK(h.decoder->buffered_bytes() == 0);
  CHECK(h.decoder->finish());
  h.decoder->reset();
  CHECK(h.decoder->stats().bytes == 0);
  CHECK(h.decoder->stats().rejected == 0);
  h.decoder->feed(raw.data(), raw.size());
  CHECK(h.events.size() == 3);
  CHECK(h.events[0].record_index == 0);
  CHECK(h.events[0].record_offset == 0);

  md::InstrumentRegistry registry;
  registry.register_instrument("TEST", "ABC", 10000, 100);
  std::size_t error_count = 0;
  md::FixDecoder decoder(
      registry, dictionary_path,
      [](const md::MarketEvent&) { throw std::runtime_error("consumer failure"); },
      [&error_count](const md::FixError&) { ++error_count; });
  bool caught = false;
  try {
    decoder.feed(raw.data(), raw.size());
  } catch (const std::runtime_error&) {
    caught = true;
  }
  CHECK(caught);
  CHECK(error_count == 0);
  CHECK(decoder.stats().parse == 0);
  CHECK(decoder.stats().messages == 1);
  CHECK(decoder.stats().events == 3);
  CHECK(decoder.feed(nullptr, 10) == 0);
}

}  // namespace

int main(int argc, char** argv) {
  if (argc > 1) {
    dictionary_path = argv[1];
  }
  try {
    test_snapshot_projection();
    test_incremental_projection();
    test_admin_projection_and_coalescing();
    test_every_split_and_bytewise();
    test_error_paths();
    test_exact_scaling_and_poss_dup();
    test_finish_reset_and_callback_exceptions();
  } catch (const std::exception& error) {
    ++failures;
    std::cerr << "unexpected exception: " << error.what() << '\n';
  }
  std::cout << "fix_tests: " << checks << " checks, " << failures << " failures\n";
  return failures == 0 ? 0 : 1;
}
