#include "Application.h"
#include "FixFields.h"
#include "Message.h"
#include "MessageStore.h"
#include "Session.h"
#include "SessionSettings.h"
#include "SocketAcceptor.h"
#include "SocketInitiator.h"
#include "Utility.h"

#include <algorithm>
#include <chrono>
#include <cstddef>
#include <cstdint>
#include <iostream>
#include <mutex>
#include <sstream>
#include <string>
#include <thread>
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

struct AdminRecord {
  std::string type;
  std::uint64_t sequence{0};
  bool incoming{false};
  std::string test_req_id;
};

class RecordingApplication : public FIX::Application {
 public:
  void onCreate(const FIX::SessionID&) override {
    std::lock_guard<std::mutex> lock(mutex_);
    ++created_;
  }

  void onLogon(const FIX::SessionID&) override {
    std::lock_guard<std::mutex> lock(mutex_);
    ++logons_;
  }

  void onLogout(const FIX::SessionID&) override {
    std::lock_guard<std::mutex> lock(mutex_);
    ++logouts_;
  }

  void toAdmin(FIX::Message& message, const FIX::SessionID&) override {
    record(message, false);
  }

  void toApp(FIX::Message&, const FIX::SessionID&) override EXCEPT(FIX::DoNotSend) {}

  void fromAdmin(const FIX::Message& message, const FIX::SessionID&) override
      EXCEPT(FIX::FieldNotFound, FIX::IncorrectDataFormat, FIX::IncorrectTagValue,
             FIX::RejectLogon) {
    record(message, true);
  }

  void fromApp(const FIX::Message&, const FIX::SessionID&) override
      EXCEPT(FIX::FieldNotFound, FIX::IncorrectDataFormat, FIX::IncorrectTagValue,
             FIX::UnsupportedMessageType) {}

  std::size_t logons() const {
    std::lock_guard<std::mutex> lock(mutex_);
    return logons_;
  }

  std::size_t logouts() const {
    std::lock_guard<std::mutex> lock(mutex_);
    return logouts_;
  }

  std::size_t admin_count(const std::string& type, bool incoming) const {
    std::lock_guard<std::mutex> lock(mutex_);
    return static_cast<std::size_t>(std::count_if(
        admin_.begin(), admin_.end(), [&](const AdminRecord& record) {
          return record.type == type && record.incoming == incoming;
        }));
  }

  std::uint64_t last_sequence(const std::string& type, bool incoming) const {
    std::lock_guard<std::mutex> lock(mutex_);
    for (auto it = admin_.rbegin(); it != admin_.rend(); ++it) {
      if (it->type == type && it->incoming == incoming) {
        return it->sequence;
      }
    }
    return 0;
  }

  std::uint64_t max_outgoing_sequence() const {
    std::lock_guard<std::mutex> lock(mutex_);
    std::uint64_t maximum = 0;
    for (const auto& record : admin_) {
      if (!record.incoming) {
        maximum = std::max(maximum, record.sequence);
      }
    }
    return maximum;
  }

  std::string last_heartbeat_test_id() const {
    std::lock_guard<std::mutex> lock(mutex_);
    for (auto it = admin_.rbegin(); it != admin_.rend(); ++it) {
      if (it->incoming && it->type == "0") {
        return it->test_req_id;
      }
    }
    return {};
  }

  bool outgoing_sequences_increase() const {
    std::lock_guard<std::mutex> lock(mutex_);
    std::uint64_t previous = 0;
    for (const auto& record : admin_) {
      if (!record.incoming) {
        if (record.sequence <= previous) {
          return false;
        }
        previous = record.sequence;
      }
    }
    return true;
  }

 private:
  void record(const FIX::Message& message, bool incoming) {
    AdminRecord item;
    item.incoming = incoming;
    item.type = message.getHeader().getField(35);
    item.sequence = std::stoull(message.getHeader().getField(34));
    if (message.isSetField(112)) {
      item.test_req_id = message.getField(112);
    }
    std::lock_guard<std::mutex> lock(mutex_);
    admin_.push_back(std::move(item));
  }

  mutable std::mutex mutex_;
  std::vector<AdminRecord> admin_;
  std::size_t created_{0};
  std::size_t logons_{0};
  std::size_t logouts_{0};
};

template <typename Predicate>
bool wait_for(Predicate predicate,
              std::chrono::milliseconds timeout = std::chrono::milliseconds(6000)) {
  const auto deadline = std::chrono::steady_clock::now() + timeout;
  while (std::chrono::steady_clock::now() < deadline) {
    if (predicate()) {
      return true;
    }
    std::this_thread::sleep_for(std::chrono::milliseconds(10));
  }
  return predicate();
}

FIX::SessionSettings acceptor_settings(std::uint16_t port) {
  std::istringstream text(
      std::string("[DEFAULT]\n") +
      "ConnectionType=acceptor\n"
      "SocketAcceptPort=" + std::to_string(port) + "\n"
      "SocketReuseAddress=Y\n"
      "AllowedRemoteAddresses=127.0.0.1\n"
      "HeartBtInt=1\n"
      "ReconnectInterval=1\n"
      "LogonTimeout=2\n"
      "LogoutTimeout=2\n"
      "NonStopSession=Y\n"
      "UseDataDictionary=Y\n"
      "DataDictionary=" + dictionary_path + "\n"
      "CheckLatency=N\n"
      "ResetOnLogon=N\n"
      "ResetOnLogout=N\n"
      "ResetOnDisconnect=N\n"
      "PersistMessages=Y\n"
      "[SESSION]\n"
      "BeginString=FIX.4.4\n"
      "SenderCompID=SERVER\n"
      "TargetCompID=CLIENT\n");
  return FIX::SessionSettings(text);
}

FIX::SessionSettings initiator_settings(std::uint16_t port) {
  std::istringstream text(
      std::string("[DEFAULT]\n") +
      "ConnectionType=initiator\n"
      "SocketConnectHost=127.0.0.1\n"
      "SocketConnectPort=" + std::to_string(port) + "\n"
      "SocketNodelay=Y\n"
      "HeartBtInt=1\n"
      "ReconnectInterval=1\n"
      "LogonTimeout=2\n"
      "LogoutTimeout=2\n"
      "NonStopSession=Y\n"
      "UseDataDictionary=Y\n"
      "DataDictionary=" + dictionary_path + "\n"
      "CheckLatency=N\n"
      "ResetOnLogon=N\n"
      "ResetOnLogout=N\n"
      "ResetOnDisconnect=N\n"
      "PersistMessages=Y\n"
      "[SESSION]\n"
      "BeginString=FIX.4.4\n"
      "SenderCompID=CLIENT\n"
      "TargetCompID=SERVER\n");
  return FIX::SessionSettings(text);
}

template <typename Engine>
struct StopGuard {
  ~StopGuard() {
    if (engine != nullptr && !engine->isStopped()) {
      engine->stop(true);
    }
  }
  Engine* engine{nullptr};
};

void run_session_test() {
  const FIX::SessionID server_id(FIX::BeginString_FIX44, "SERVER", "CLIENT");
  const FIX::SessionID client_id(FIX::BeginString_FIX44, "CLIENT", "SERVER");
  RecordingApplication server_application;
  RecordingApplication client_application;
  FIX::MemoryStoreFactory server_store;
  FIX::MemoryStoreFactory client_store;
  const FIX::socket_handle probe = FIX::socket_createAcceptor(0, true);
  CHECK(probe != INVALID_SOCKET_HANDLE);
  if (probe == INVALID_SOCKET_HANDLE) {
    return;
  }
  const std::uint16_t port = static_cast<std::uint16_t>(FIX::socket_hostport(probe));
  FIX::socket_close(probe);
  CHECK(port != 0);
  FIX::SocketAcceptor acceptor(server_application, server_store, acceptor_settings(port));
  StopGuard<FIX::SocketAcceptor> acceptor_guard{&acceptor};
  CHECK(FIX::Session::doesSessionExist(server_id));
  CHECK(FIX::Session::lookupSession(server_id) != nullptr);
  acceptor.start();
  CHECK(!acceptor.sessionToPort().empty());
  if (!acceptor.sessionToPort().empty()) {
    CHECK(acceptor.sessionToPort().begin()->second == port);
  }

  FIX::SocketInitiator initiator(client_application, client_store, initiator_settings(port));
  StopGuard<FIX::SocketInitiator> initiator_guard{&initiator};
  initiator.start();

  CHECK(wait_for([&] {
    return server_application.logons() >= 1 && client_application.logons() >= 1 &&
           server_application.admin_count("A", true) >= 1 &&
           client_application.admin_count("A", true) >= 1;
  }));
  CHECK(client_application.last_sequence("A", false) == 1);
  CHECK(server_application.last_sequence("A", false) == 1);
  CHECK(acceptor.isLoggedOn());
  CHECK(initiator.isLoggedOn());

  CHECK(wait_for([&] {
    return server_application.admin_count("0", true) >= 1 &&
           client_application.admin_count("0", true) >= 1;
  }));

  FIX::Message test_request;
  test_request.getHeader().setField(FIX::MsgType(FIX::MsgType_TestRequest));
  test_request.setField(FIX::TestReqID("LOCAL-TEST"));
  CHECK(FIX::Session::sendToTarget(test_request, client_id));
  CHECK(wait_for([&] {
    return server_application.admin_count("1", true) >= 1 &&
           client_application.last_heartbeat_test_id() == "LOCAL-TEST";
  }));

  const auto client_before_disconnect = client_application.max_outgoing_sequence();
  const auto server_before_disconnect = server_application.max_outgoing_sequence();
  const auto client_logons_before = client_application.logons();
  const auto server_logons_before = server_application.logons();
  FIX::Session* server_session = FIX::Session::lookupSession(server_id);
  CHECK(server_session != nullptr);
  if (server_session == nullptr) {
    return;
  }
  server_session->disconnect();
  CHECK(wait_for([&] {
    return client_application.logons() > client_logons_before &&
           server_application.logons() > server_logons_before &&
           client_application.admin_count("A", false) >= 2 &&
           server_application.admin_count("A", false) >= 2;
  }));
  CHECK(client_application.last_sequence("A", false) > client_before_disconnect);
  CHECK(server_application.last_sequence("A", false) > server_before_disconnect);
  CHECK(client_application.logouts() >= 1);
  CHECK(server_application.logouts() >= 1);

  FIX::Session* client_session = FIX::Session::lookupSession(client_id);
  CHECK(client_session != nullptr);
  if (client_session == nullptr) {
    return;
  }
  client_session->logout("local test complete");
  CHECK(wait_for([&] {
    return client_application.admin_count("5", false) >= 1 &&
           server_application.admin_count("5", true) >= 1 &&
           server_application.admin_count("5", false) >= 1 &&
           client_application.admin_count("5", true) >= 1;
  }));
  CHECK(client_application.last_sequence("5", false) >
        client_application.last_sequence("A", false));
  CHECK(client_application.outgoing_sequences_increase());
  CHECK(server_application.outgoing_sequences_increase());

  initiator.stop(true);
  acceptor.stop(true);
}

}  // namespace

int main(int argc, char** argv) {
  if (argc > 1) {
    dictionary_path = argv[1];
  }
  try {
    run_session_test();
  } catch (const std::exception& error) {
    ++failures;
    std::cerr << "unexpected exception: " << error.what() << '\n';
  }
  std::cout << "fix_session_tests: " << checks << " checks, " << failures << " failures\n";
  return failures == 0 ? 0 : 1;
}
