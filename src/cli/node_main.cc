// One node of the Checkpoint 4 cluster.
//
//   engine_node --id n1 --listen 127.0.0.1:7001
//               --members n1=127.0.0.1:7001,n2=127.0.0.1:7002,n3=127.0.0.1:7003
//
// Start one process per node (the demo uses one terminal window each). Every
// node is told the full member list, so all of them build the same
// consistent-hash ring and agree on which node owns which key. Clients
// (engine_client) can talk to any node; a node that doesn't own a key
// forwards the request to the one that does, and logs each hop in colour.
//
// Options:
//   --id <name>            this node's id (must appear in --members)
//   --members id=host:port,id=host:port,...   the whole cluster, this node included
//   --listen host:port     defaults to this node's address in --members
//   --data <dir>           engine data directory (default ./cluster_data/<id>)
//   --transport grpc|tcp   cluster RPC transport (default: grpc if built in, else tcp)
//   --buffer-pool <n>      Buffer Pool capacity in SSTables (default 3, like Checkpoint 3)
//   --heartbeat-ms <n>     heartbeat interval (default 500)
//   --flush-kb <n>         MemTable size that triggers a flush to an SSTable + upload
//                          (default: the engine's; use 4 in the demo so a few
//                          dozen keys visibly land in the object-store bucket)
//   --quiet                don't log every routed request (benchmark-style runs)
//
// Environment: ENGINE_USE_MINIO=1 (+ ENGINE_MINIO_*) sends this node's SSTables
// to a real MinIO / RustFS bucket, exactly as engine_cli does; otherwise they go
// to a local-disk object store under the data directory.
#include <atomic>
#include <chrono>
#include <csignal>
#include <iostream>
#include <map>
#include <sstream>
#include <string>
#include <thread>
#include <vector>

#include "cli/object_store_env.h"
#include "cluster/cluster_node.h"
#include "cluster/transport_factory.h"
#include "common/logger.h"

namespace {

constexpr const char* kTag = "engine_node";

volatile std::sig_atomic_t g_stop = 0;
void OnSignal(int) { g_stop = 1; }

void Usage() {
  std::cerr << "usage: engine_node --id <name> --members id=host:port,id=host:port,... [--listen host:port]\n"
               "                   [--data <dir>] [--transport grpc|tcp] [--buffer-pool <n>]\n"
               "                   [--heartbeat-ms <n>] [--flush-kb <n>] [--quiet]\n";
}

bool ParseMembers(const std::string& spec, std::vector<std::string>* ids, std::map<std::string, std::string>* addrs) {
  std::stringstream ss(spec);
  std::string item;
  while (std::getline(ss, item, ',')) {
    size_t eq = item.find('=');
    if (eq == std::string::npos || eq == 0 || eq + 1 >= item.size()) return false;
    std::string id = item.substr(0, eq);
    (*addrs)[id] = item.substr(eq + 1);
    ids->push_back(id);
  }
  return !ids->empty();
}

}  // namespace

int main(int argc, char** argv) {
  using namespace engine;

  std::string id, members_spec, listen, data_dir;
  std::string transport = GrpcAvailable() ? "grpc" : "tcp";
  size_t buffer_pool = static_cast<size_t>(std::stoul(EnvOrDefault("ENGINE_BUFFER_POOL_CAPACITY", "3")));
  int heartbeat_ms = 500;
  size_t flush_kb = 0;
  bool quiet = false;

  for (int i = 1; i < argc; ++i) {
    std::string a = argv[i];
    auto next = [&](std::string* out) {
      if (i + 1 >= argc) return false;
      *out = argv[++i];
      return true;
    };
    std::string v;
    if (a == "--id") {
      if (!next(&id)) return Usage(), 2;
    } else if (a == "--members") {
      if (!next(&members_spec)) return Usage(), 2;
    } else if (a == "--listen") {
      if (!next(&listen)) return Usage(), 2;
    } else if (a == "--data") {
      if (!next(&data_dir)) return Usage(), 2;
    } else if (a == "--transport") {
      if (!next(&transport)) return Usage(), 2;
    } else if (a == "--buffer-pool") {
      if (!next(&v)) return Usage(), 2;
      buffer_pool = static_cast<size_t>(std::stoul(v));
    } else if (a == "--heartbeat-ms") {
      if (!next(&v)) return Usage(), 2;
      heartbeat_ms = std::stoi(v);
    } else if (a == "--flush-kb") {
      if (!next(&v)) return Usage(), 2;
      flush_kb = static_cast<size_t>(std::stoul(v));
    } else if (a == "--quiet") {
      quiet = true;
    } else if (a == "--help" || a == "-h") {
      Usage();
      return 0;
    } else {
      std::cerr << "unknown option '" << a << "'\n";
      Usage();
      return 2;
    }
  }

  std::vector<std::string> member_ids;
  std::map<std::string, std::string> member_addrs;
  if (id.empty() || !ParseMembers(members_spec, &member_ids, &member_addrs) || !member_addrs.count(id)) {
    std::cerr << "error: --id and --members are required, and --id must appear in --members\n";
    Usage();
    return 2;
  }
  if (listen.empty()) listen = member_addrs[id];
  if (data_dir.empty()) data_dir = "./cluster_data/" + id;

  std::string err;
  auto server = MakeServerTransport(transport, &err);
  auto client = MakeClientTransport(transport, &err);
  if (!server || !client) {
    std::cerr << "error: " << err << "\n";
    return 2;
  }

  ClusterNodeOptions opts;
  opts.node_id = id;
  opts.listen_addr = listen;
  opts.member_ids = member_ids;
  opts.member_addrs = member_addrs;
  opts.db.data_dir = data_dir;
  opts.db.buffer_pool_capacity = buffer_pool;
  if (flush_kb > 0) opts.db.memtable_flush_threshold_bytes = flush_kb * 1024;
  opts.heartbeat_interval = std::chrono::milliseconds(heartbeat_ms);
  opts.log_requests = !quiet;

  ObjectStoreSetup store = MakeObjectStoreFromEnv(data_dir, opts.db.object_store_bucket, kTag);
  opts.db.object_store = store.retrying.get();

  ClusterNode node(std::move(opts), std::move(server), std::move(client));
  Status s = node.Start();
  if (!s.ok()) {
    LOG_ERROR(kTag, "failed to start node " << id << ": " << s.ToString());
    return 1;
  }
  LOG_INFO(kTag, "node " << id << " is up (transport: " << transport << ", data: " << data_dir
                          << "). Press Ctrl-C to stop it gracefully.");

  std::signal(SIGINT, OnSignal);
  std::signal(SIGTERM, OnSignal);
  while (!g_stop) std::this_thread::sleep_for(std::chrono::milliseconds(100));

  LOG_INFO(kTag, "shutting down node " << id << "...");
  node.Stop();
  LOG_INFO(kTag, "node " << id << " stopped cleanly");
  return 0;
}
