// Benchmark: concurrent insert throughput of the lock-free skip list
// MemTable vs. a naive mutex-guarded std::map doing the same workload.
// This is the evidence for the proposal's core claim -- "eliminates
// traditional mutex contention" -- so it's worth having as a standalone,
// runnable artifact rather than just an assertion in the design doc.
#include <atomic>
#include <chrono>
#include <cstdio>
#include <map>
#include <mutex>
#include <string>
#include <thread>
#include <vector>

#include "memtable/memtable.h"

using Clock = std::chrono::steady_clock;

namespace {

struct BenchResult {
  double seconds;
  double ops_per_sec;
};

BenchResult RunLockFree(int num_threads, int ops_per_thread) {
  engine::MemTable table(/*flush_threshold_bytes=*/SIZE_MAX);
  std::atomic<uint64_t> seq_counter{1};

  auto start = Clock::now();
  std::vector<std::thread> threads;
  for (int t = 0; t < num_threads; ++t) {
    threads.emplace_back([&, t] {
      for (int i = 0; i < ops_per_thread; ++i) {
        std::string key = "t" + std::to_string(t) + "-k" + std::to_string(i);
        uint64_t seq = seq_counter.fetch_add(1, std::memory_order_relaxed);
        table.Put(key, "value-" + std::to_string(i), seq);
      }
    });
  }
  for (auto& th : threads) th.join();
  auto end = Clock::now();

  double seconds = std::chrono::duration<double>(end - start).count();
  double total_ops = static_cast<double>(num_threads) * ops_per_thread;
  return {seconds, total_ops / seconds};
}

BenchResult RunMutexMap(int num_threads, int ops_per_thread) {
  std::map<std::string, std::string> table;
  std::mutex mu;

  auto start = Clock::now();
  std::vector<std::thread> threads;
  for (int t = 0; t < num_threads; ++t) {
    threads.emplace_back([&, t] {
      for (int i = 0; i < ops_per_thread; ++i) {
        std::string key = "t" + std::to_string(t) + "-k" + std::to_string(i);
        std::lock_guard<std::mutex> lock(mu);
        table[key] = "value-" + std::to_string(i);
      }
    });
  }
  for (auto& th : threads) th.join();
  auto end = Clock::now();

  double seconds = std::chrono::duration<double>(end - start).count();
  double total_ops = static_cast<double>(num_threads) * ops_per_thread;
  return {seconds, total_ops / seconds};
}

}  // namespace

int main(int argc, char** argv) {
  int ops_per_thread = (argc > 1) ? std::atoi(argv[1]) : 20000;
  std::vector<int> thread_counts = {1, 2, 4, 8};

  std::printf("%-10s %-22s %-22s %s\n", "threads", "lock-free (ops/s)", "mutex-map (ops/s)",
              "speedup");
  for (int nt : thread_counts) {
    unsigned hw = std::thread::hardware_concurrency();
    if (hw > 0 && static_cast<unsigned>(nt) > hw * 4) continue;

    BenchResult lf = RunLockFree(nt, ops_per_thread);
    BenchResult mm = RunMutexMap(nt, ops_per_thread);
    std::printf("%-10d %-22.0f %-22.0f %.2fx\n", nt, lf.ops_per_sec, mm.ops_per_sec,
                lf.ops_per_sec / mm.ops_per_sec);
  }
  return 0;
}
