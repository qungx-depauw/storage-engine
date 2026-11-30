// Three scenarios over the same workload (N client threads issuing a mix of
// PUT and GET through random entry nodes, so most operations cross the network):
//
//   1. single node        -- the decoupled engine alone, no cluster hop (baseline)
//   2. 3-node cluster     -- consistent-hash routing + RPC forwarding, no faults
//   3. 3-node + faults    -- the same, with random dropped requests / lost replies
//                            on the cluster network AND random object-store failures
//
// For each: throughput, latency percentiles, success rate, how many injected
// faults were absorbed by exponential-backoff retries, how keys spread over the
// nodes, the Buffer Pool hit ratio, and SSTables flushed to the object store.
// It finishes with the ring property the proposal calls out: adding a 4th node
// remaps only ~1/4 of the keys.
//
//   bench_cluster [--threads 16] [--ops 30000] [--read-ratio 0.5] [--keys 5000]
//                 [--value-size 256] [--transport tcp|grpc] [--rpc-faults 0.05]
//                 [--store-faults 0.10] [--json out.json]
#include <algorithm>
#include <atomic>
#include <chrono>
#include <cstdio>
#include <fstream>
#include <iomanip>
#include <iostream>
#include <map>
#include <random>
#include <sstream>
#include <thread>
#include <vector>

#include "cluster/hash_ring.h"
#include "cluster/local_cluster.h"
#include "common/logger.h"

using namespace engine;
using Clock = std::chrono::steady_clock;

namespace {

struct Config {
  int threads = 16;
  int ops = 30000;
  double read_ratio = 0.5;
  int keys = 5000;
  int value_size = 256;
  std::string transport = GrpcAvailable() ? "grpc" : "tcp";
  double rpc_faults = 0.05;
  double store_faults = 0.25;
  std::string json_path;
};

struct Result {
  std::string name;
  int nodes = 0;
  double rpc_fault_rate = 0, store_fault_rate = 0;
  uint64_t ops = 0, ok = 0, failed = 0;
  double seconds = 0, ops_per_sec = 0;
  double p50_us = 0, p95_us = 0, p99_us = 0, max_us = 0, mean_us = 0;
  uint64_t rpc_faults_injected = 0, store_faults_injected = 0, retries_absorbed = 0, forwards = 0;
  uint64_t cache_hits = 0, cache_misses = 0, sstables = 0;
  std::map<std::string, uint64_t> keys_per_node;
};

double Pct(const std::vector<double>& sorted, double p) {
  if (sorted.empty()) return 0;
  size_t i = static_cast<size_t>(p * static_cast<double>(sorted.size() - 1));
  return sorted[i];
}

Result RunScenario(const std::string& name, int nodes, double rpc_f, double store_f,
                   const Config& cfg) {
  LocalCluster::Options o;
  o.nodes = nodes;
  o.transport = cfg.transport;
  o.base_dir =
      "/tmp/engine_bench_cluster_" + std::to_string(nodes) + (rpc_f > 0 ? "_faulty" : "_clean");
  o.memtable_flush_threshold_bytes =
      64 * 1024;  // small, so the run really flushes SSTables to the object store
  o.buffer_pool_capacity = 4;
  o.rpc_timeout = std::chrono::milliseconds(2000);
  LocalCluster c(o);
  Status st = c.Start();
  if (!st.ok()) {
    std::cerr << "cluster start failed: " << st.ToString() << "\n";
    std::exit(1);
  }
  const std::string value(static_cast<size_t>(cfg.value_size), 'v');

  // Object-store faults are on from the start so the SSTable uploads triggered while the data
  // loads are exposed to them too; network faults only start with the measured run, so the read
  // mix always finds its data.
  c.SetStoreFaultRate(store_f);
  for (int i = 0; i < cfg.keys; ++i)
    c.node(static_cast<size_t>(i) % c.size()).Put("key-" + std::to_string(i), value);

  c.SetRpcFaultRate(rpc_f);

  const int per_thread = cfg.ops / cfg.threads;
  std::vector<std::vector<double>> lat(static_cast<size_t>(cfg.threads));
  std::atomic<uint64_t> ok{0}, failed{0};
  auto t0 = Clock::now();
  std::vector<std::thread> ts;
  for (int t = 0; t < cfg.threads; ++t) {
    ts.emplace_back([&, t] {
      std::mt19937_64 rng(1234 + static_cast<uint64_t>(t));
      std::uniform_real_distribution<double> coin(0.0, 1.0);
      std::uniform_int_distribution<int> pick(0, cfg.keys - 1);
      auto& l = lat[static_cast<size_t>(t)];
      l.reserve(static_cast<size_t>(per_thread));
      for (int i = 0; i < per_thread; ++i) {
        ClusterNode& entry = c.node(rng() % c.size());  // random entry node => cross-node traffic
        const std::string key = "key-" + std::to_string(pick(rng));
        auto a = Clock::now();
        RpcReply r = coin(rng) < cfg.read_ratio ? entry.Get(key) : entry.Put(key, value);
        double us = std::chrono::duration<double, std::micro>(Clock::now() - a).count();
        l.push_back(us);
        (r.status.ok() ? ok : failed).fetch_add(1, std::memory_order_relaxed);
        if (!r.status.ok() && std::getenv("BENCH_DEBUG"))
          std::fprintf(stderr, "FAIL %s: %s\n", key.c_str(), r.status.ToString().c_str());
      }
    });
  }
  for (auto& th : ts) th.join();
  double secs = std::chrono::duration<double>(Clock::now() - t0).count();

  std::vector<double> all;
  for (auto& l : lat) all.insert(all.end(), l.begin(), l.end());
  std::sort(all.begin(), all.end());
  Result r;
  r.name = name;
  r.nodes = nodes;
  r.rpc_fault_rate = rpc_f;
  r.store_fault_rate = store_f;
  r.ops = all.size();
  r.ok = ok;
  r.failed = failed;
  r.seconds = secs;
  r.ops_per_sec = static_cast<double>(r.ops) / secs;
  double sum = 0;
  for (double v : all) sum += v;
  r.mean_us = all.empty() ? 0 : sum / static_cast<double>(all.size());
  r.p50_us = Pct(all, 0.50);
  r.p95_us = Pct(all, 0.95);
  r.p99_us = Pct(all, 0.99);
  r.max_us = all.empty() ? 0 : all.back();
  r.rpc_faults_injected = c.injected_rpc_faults();
  r.store_faults_injected = c.injected_store_faults();
  for (size_t n = 0; n < c.size(); ++n) {
    NodeInfo ni = c.node(n).Info();
    r.retries_absorbed += ni.forward_retries;
    r.forwards += ni.forwarded_out;
    r.cache_hits += ni.cache_hits;
    r.cache_misses += ni.cache_misses;
    r.sstables += ni.sstables;
    r.keys_per_node[c.id(n)] = 0;
  }
  // Where the keys really live: ask each node's own engine (bypassing routing).
  for (int i = 0; i < cfg.keys; ++i) {
    const std::string key = "key-" + std::to_string(i);
    for (size_t n = 0; n < c.size(); ++n) {
      std::string v;
      if (c.node(n).db().Get(key, &v).ok()) ++r.keys_per_node[c.id(n)];
    }
  }
  c.StopAll();
  return r;
}

double RingRemapPercent(int keys) {
  ConsistentHashRing before;
  for (auto n : {"n1", "n2", "n3"}) before.AddNode(n);
  ConsistentHashRing after = before;
  after.AddNode("n4");
  int moved = 0;
  for (int i = 0; i < keys; ++i) {
    std::string k = "key-" + std::to_string(i);
    if (before.Route(k) != after.Route(k)) ++moved;
  }
  return 100.0 * moved / keys;
}

void PrintResult(const Result& r) {
  std::cout << "\n== " << r.name << " ==\n";
  std::cout << std::fixed << std::setprecision(1);
  std::cout << "  operations        " << r.ops << " in " << std::setprecision(2) << r.seconds
            << " s\n";
  std::cout << "  throughput        " << std::setprecision(0) << r.ops_per_sec << " ops/s\n";
  std::cout << "  latency (ms)      p50 " << std::setprecision(2) << r.p50_us / 1000 << "   p95 "
            << r.p95_us / 1000 << "   p99 " << r.p99_us / 1000 << "   max " << r.max_us / 1000
            << "\n";
  std::cout << "  success           " << std::setprecision(3)
            << (r.ops ? 100.0 * static_cast<double>(r.ok) / static_cast<double>(r.ops) : 0)
            << "%  (" << r.failed << " failed)\n";
  if (r.rpc_fault_rate > 0 || r.store_fault_rate > 0) {
    std::cout << "  faults injected   " << r.rpc_faults_injected << " network ("
              << std::setprecision(0) << r.rpc_fault_rate * 100 << "% of forwards), "
              << r.store_faults_injected << " object-store (" << r.store_fault_rate * 100
              << "% of calls)\n";
    std::cout << "  absorbed by retry " << r.retries_absorbed
              << " forward retries (exponential backoff + jitter)\n";
  }
  std::cout << "  forwarded hops    " << r.forwards << "\n";
  std::cout << "  buffer pool       " << r.cache_hits << " hits / " << r.cache_misses << " misses";
  if (r.cache_hits + r.cache_misses > 0)
    std::cout << " (" << std::setprecision(1)
              << 100.0 * static_cast<double>(r.cache_hits) /
                     static_cast<double>(r.cache_hits + r.cache_misses)
              << "% hit)";
  std::cout << "\n  SSTables flushed  " << r.sstables << "\n  keys per node    ";
  uint64_t tot = 0;
  for (auto& [id, n] : r.keys_per_node) tot += n;
  for (auto& [id, n] : r.keys_per_node)
    std::cout << " " << id << "=" << n << " (" << std::setprecision(0)
              << (tot ? 100.0 * static_cast<double>(n) / static_cast<double>(tot) : 0) << "%)";
  std::cout << "\n";
}

void WriteJson(const std::string& path, const Config& cfg, const std::vector<Result>& rs,
               double remap) {
  std::ofstream f(path);
  f << "{\n  \"transport\": \"" << cfg.transport << "\", \"threads\": " << cfg.threads
    << ", \"ops\": " << cfg.ops << ", \"read_ratio\": " << cfg.read_ratio
    << ", \"keys\": " << cfg.keys << ", \"value_size\": " << cfg.value_size
    << ",\n  \"ring_remap_percent_adding_4th_node\": " << remap << ",\n  \"scenarios\": [\n";
  for (size_t i = 0; i < rs.size(); ++i) {
    const auto& r = rs[i];
    f << "    {\"name\": \"" << r.name << "\", \"nodes\": " << r.nodes << ", \"ops\": " << r.ops
      << ", \"ok\": " << r.ok << ", \"failed\": " << r.failed << ", \"seconds\": " << r.seconds
      << ", \"ops_per_sec\": " << r.ops_per_sec << ", \"p50_ms\": " << r.p50_us / 1000
      << ", \"p95_ms\": " << r.p95_us / 1000 << ", \"p99_ms\": " << r.p99_us / 1000
      << ", \"max_ms\": " << r.max_us / 1000 << ", \"rpc_faults\": " << r.rpc_faults_injected
      << ", \"store_faults\": " << r.store_faults_injected
      << ", \"retries\": " << r.retries_absorbed << ", \"cache_hits\": " << r.cache_hits
      << ", \"cache_misses\": " << r.cache_misses << ", \"sstables\": " << r.sstables
      << ", \"keys_per_node\": {";
    size_t k = 0;
    for (auto& [id, n] : r.keys_per_node) f << (k++ ? ", " : "") << "\"" << id << "\": " << n;
    f << "}}" << (i + 1 < rs.size() ? "," : "") << "\n";
  }
  f << "  ]\n}\n";
}

}  // namespace

int main(int argc, char** argv) {
  Config cfg;
  for (int i = 1; i < argc; ++i) {
    std::string a = argv[i];
    auto val = [&]() -> std::string { return i + 1 < argc ? argv[++i] : ""; };
    if (a == "--threads")
      cfg.threads = std::stoi(val());
    else if (a == "--ops")
      cfg.ops = std::stoi(val());
    else if (a == "--read-ratio")
      cfg.read_ratio = std::stod(val());
    else if (a == "--keys")
      cfg.keys = std::stoi(val());
    else if (a == "--value-size")
      cfg.value_size = std::stoi(val());
    else if (a == "--transport")
      cfg.transport = val();
    else if (a == "--rpc-faults")
      cfg.rpc_faults = std::stod(val());
    else if (a == "--store-faults")
      cfg.store_faults = std::stod(val());
    else if (a == "--json")
      cfg.json_path = val();
    else {
      std::cerr << "unknown option " << a << "\n";
      return 2;
    }
  }
  Logger::Instance().SetEnabled(false);  // thousands of per-op log lines would distort the numbers

  std::cout << "Checkpoint 4 benchmark -- transport: " << cfg.transport << ", " << cfg.threads
            << " client threads, " << cfg.ops << " ops, " << static_cast<int>(cfg.read_ratio * 100)
            << "% reads, " << cfg.keys << " keys, " << cfg.value_size << "-byte values\n";
  std::vector<Result> results;
  results.push_back(RunScenario("1 node (no cluster hop)", 1, 0, 0, cfg));
  PrintResult(results.back());
  results.push_back(RunScenario("3-node cluster", 3, 0, 0, cfg));
  PrintResult(results.back());
  results.push_back(
      RunScenario("3-node cluster + fault injection", 3, cfg.rpc_faults, cfg.store_faults, cfg));
  PrintResult(results.back());

  double remap = RingRemapPercent(20000);
  std::cout << "\n== consistent hashing: adding a 4th node ==\n  " << std::fixed
            << std::setprecision(1) << remap
            << "% of keys remapped (ideal 25%; a modulo-N scheme would remap ~75%), all of them to "
               "the new node\n\n";
  if (!cfg.json_path.empty()) {
    WriteJson(cfg.json_path, cfg, results, remap);
    std::cout << "wrote " << cfg.json_path << "\n";
  }
  return 0;
}
