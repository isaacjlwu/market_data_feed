#pragma once

// Streaming reader for raw NASDAQ ITCH 5.0 files: each record is a 2-byte
// big-endian length prefix followed by the message body. Shared by the
// itch_to_moldudp_pcap converter and the DPDK decode correctness test so both
// parse the source file identically.

#include <market/dpdk/moldudp_codec.h>
#include <market/ingest/itch.h>

#include <cstdint>
#include <cstring>
#include <istream>
#include <vector>

namespace md::dpdk {

class ItchRecordReader {
 public:
  explicit ItchRecordReader(std::istream& in) : in_(in) {}

  // Read the next record body into `out` (cleared first). Returns true on a
  // complete record, false on clean EOF. On a truncated final record returns
  // false and leaves `truncated` true. When `validate` is set, a record whose
  // length disagrees with the ITCH spec increments `bad_length` but is still
  // returned (so the caller can decide whether to drop it).
  bool next(std::vector<std::uint8_t>& out, bool validate, bool& truncated,
            std::uint64_t& bad_length) {
    out.clear();
    truncated = false;
    while (true) {
      if (carry_.size() >= 2) {
        const std::uint16_t len = md::moldudp::read_u16_be(carry_.data());
        if (len == 0) {
          carry_.erase(carry_.begin(), carry_.begin() + 2);
          continue;
        }
        if (carry_.size() >= 2 + len) {
          if (validate) {
            const std::uint16_t expected = md::ItchParser::expected_message_size(
                static_cast<char>(carry_[2]));
            if (expected != 0 && expected != len) ++bad_length;
          }
          out.assign(carry_.begin() + 2, carry_.begin() + 2 + len);
          carry_.erase(carry_.begin(), carry_.begin() + 2 + len);
          return true;
        }
        // Incomplete record: need more bytes.
      }
      if (!in_) {
        // No more data; if >= 2 bytes remain it's a truncated final record.
        if (carry_.size() >= 2) {
          const std::uint16_t len = md::moldudp::read_u16_be(carry_.data());
          truncated = (len != 0 && 2 + len > carry_.size());
        }
        return false;
      }
      refill();
    }
  }

 private:
  void refill() {
    buffer_.resize(1 << 20);
    in_.read(reinterpret_cast<char*>(buffer_.data()),
             static_cast<std::streamsize>(buffer_.size()));
    const std::streamsize got = in_.gcount();
    if (got > 0) carry_.insert(carry_.end(), buffer_.begin(), buffer_.begin() + got);
  }

  std::istream& in_;
  std::vector<std::uint8_t> buffer_;
  std::vector<std::uint8_t> carry_;
};

}  // namespace md::dpdk
