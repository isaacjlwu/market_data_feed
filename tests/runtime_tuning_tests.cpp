#include "market/distribution/runtime_tuning.h"

#include <iostream>
#include <sched.h>
#include <stdexcept>

#define CHECK(expression) do { if (!(expression)) throw std::runtime_error(#expression); } while (false)

int main() {
  try {
    const int cpu = ::sched_getcpu();
    CHECK(cpu >= 0);
    const auto pinned = md::distribution::pin_current_thread(static_cast<unsigned int>(cpu));
    CHECK(pinned.applied);
    CHECK(::sched_getcpu() == cpu);

    const auto fifo = md::distribution::set_current_thread_fifo(1);
    std::cout << "fifo applied=" << fifo.applied << " detail=" << fifo.error << '\n';

    md::distribution::HugePageMapping mapping;
    const auto result = mapping.create(2 * 1024 * 1024);
    CHECK(mapping.data() != nullptr);
    CHECK(mapping.huge_pages() == result.applied);
    std::cout << "huge_pages=" << mapping.huge_pages() << " detail=" << result.error << '\n';
    mapping.destroy();
    CHECK(mapping.data() == nullptr);
    std::cout << "runtime_tuning_tests: PASS\n";
    return 0;
  } catch (const std::exception& error) {
    std::cerr << "runtime_tuning_tests: FAIL: " << error.what() << '\n';
    return 1;
  }
}
