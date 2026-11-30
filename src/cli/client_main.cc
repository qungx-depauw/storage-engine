// Client REPL for the Checkpoint 4 cluster -- the "CLI that connects to the
// cluster and executes PUT, GET and DELETE, and shows cluster health" from the
// proposal's user-interface section.
//
//   engine_client --node 127.0.0.1:7001 [--transport grpc|tcp]
//
// You point it at ANY one node (the "entry node"); that node routes each
// request to the key's owner via the consistent-hash ring. Commands:
//
//   PUT <key> <value...>   store a key; says which node ended up holding it
//   GET <key>              read a key back (from whichever node owns it)
//   DELETE <key>
//   ROUTE <key>            show where a key hashes on the ring and which node owns it
//   FILL <n> [prefix]      write n keys (~110-byte values, so a node started with a
//                          small --flush-kb really flushes SSTables to the bucket)
//                          and show how they were partitioned across nodes
//   HEALTH                 cluster health: every node's state, key counts and traffic
//   HELP / EXIT
//
// The client builds its own copy of the ring from the entry node's member list
// (the hash is a fixed function of the key bytes, so it matches the nodes
// exactly), which is what lets ROUTE and FILL explain *why* a key lands where
// it does -- and the reply's `served_by` field then confirms it really did.
#include <algorithm>
#include <chrono>
#include <iomanip>
#include <iostream>
#include <map>
#include <sstream>
#include <string>
#include <vector>

#include "cluster/cluster_rpc.h"
#include "cluster/hash_ring.h"
#include "cluster/transport_factory.h"

namespace {

using engine::ConsistentHashRing;
using engine::NodeInfo;
using engine::RpcReply;
using engine::Status;

constexpr auto kTimeout = std::chrono::milliseconds(2000);

const char* kReset = "\033[0m";
const char* kGreen = "\033[32m";
const char* kRed = "\033[31m";
const char* kCyan = "\033[36m";
const char* kGray = "\033[90m";
const char* kYellow = "\033[33m";

std::vector<std::string> Tokenize(const std::string& line) {
  std::istringstream iss(line);
  std::vector<std::string> t;
  std::string tok;
  while (iss >> tok) t.push_back(tok);
  return t;
}

std::string HexHash(uint64_t h) {
  std::ostringstream o;
  o << "0x" << std::hex << std::setw(16) << std::setfill('0') << h;
  return o.str();
}

struct Session {
  std::shared_ptr<engine::ClusterClientTransport> transport;
  std::string entry_addr;
  NodeInfo entry_info;   // member list as seen by the entry node
  ConsistentHashRing ring;
};

bool Refresh(Session* s, std::string* err) {
  NodeInfo info;
  Status st = s->transport->Info(s->entry_addr, &info, kTimeout);
  if (!st.ok()) {
    *err = st.ToString();
    return false;
  }
  s->entry_info = info;
  s->ring = ConsistentHashRing(static_cast<int>(info.virtual_nodes));
  for (const auto& m : info.members) s->ring.AddNode(m.node_id);
  return true;
}

std::string AddressOf(const Session& s, const std::string& node_id) {
  for (const auto& m : s.entry_info.members) {
    if (m.node_id == node_id) return m.address;
  }
  return "";
}

void PrintHelp() {
  std::cout << "Commands: PUT <key> <value...> | GET <key> | DELETE <key> | ROUTE <key> |\n"
               "          FILL <n> [prefix] | HEALTH | HELP | EXIT\n";
}

void PrintReply(const Session& s, const char* op, const std::string& key, const RpcReply& r) {
  const std::string owner = s.ring.Route(key);
  if (r.status.IsNetworkError()) {
    std::cout << kRed << "ERROR" << kReset << "  " << r.status.message() << "\n"
              << kGray << "      (key '" << key << "' belongs to " << owner
              << "; the entry node could not reach it)" << kReset << "\n";
    return;
  }
  if (!r.status.ok() && !r.status.IsNotFound()) {
    std::cout << kRed << "ERROR" << kReset << "  " << r.status.ToString() << "\n";
    return;
  }
  if (r.status.IsNotFound()) {
    std::cout << kYellow << "(not found)" << kReset << kGray << "   checked on " << r.served_by << kReset << "\n";
    return;
  }
  std::string op_s = op;
  if (op_s == "GET") std::cout << r.value << "\n";
  else std::cout << kGreen << "OK" << kReset << "\n";
  std::cout << kGray << "      key '" << key << "' -> hash " << HexHash(ConsistentHashRing::HashKey(key)) << " -> owner "
            << kCyan << owner << kReset << kGray << ", executed on " << kCyan << r.served_by << kReset << kGray
            << " (entry node: " << s.entry_info.node_id << ")" << kReset << "\n";
}

void Health(Session* s) {
  std::string err;
  if (!Refresh(s, &err)) {
    std::cout << kRed << "cannot reach entry node: " << err << kReset << "\n";
    return;
  }
  std::cout << "\nCluster as seen by entry node " << kCyan << s->entry_info.node_id << kReset << " ("
            << s->entry_info.members.size() << " members, " << s->entry_info.virtual_nodes
            << " virtual nodes each, transport " << s->transport->Name() << ")\n\n";
  std::cout << std::left << std::setw(8) << "NODE" << std::setw(22) << "ADDRESS" << std::setw(10) << "STATE"
            << std::right << std::setw(8) << "KEYS" << std::setw(10) << "SSTABLES" << std::setw(10) << "SERVED"
            << std::setw(11) << "FORWARDED" << std::setw(10) << "RECEIVED" << std::setw(9) << "RETRIES"
            << std::setw(10) << "CACHE H/M" << "\n";
  std::cout << std::string(108, '-') << "\n";
  for (const auto& m : s->entry_info.members) {
    NodeInfo ni;
    Status st = s->transport->Info(m.address, &ni, kTimeout);
    const bool reachable = st.ok();
    const std::string state = reachable ? (m.state == "DOWN" ? "UP*" : "UP") : "DOWN";
    const char* color = reachable ? kGreen : kRed;
    std::cout << std::left << std::setw(8) << m.node_id << std::setw(22) << m.address << color << std::setw(10)
              << state << kReset << std::right;
    if (reachable) {
      std::cout << std::setw(8) << ni.memtable_keys << std::setw(10) << ni.sstables << std::setw(10) << ni.served_locally
                << std::setw(11) << ni.forwarded_out << std::setw(10) << ni.received_forwarded << std::setw(9)
                << ni.forward_retries << std::setw(10) << (std::to_string(ni.cache_hits) + "/" + std::to_string(ni.cache_misses));
    } else {
      std::cout << kGray << "      -         -         -          -         -        -         -" << kReset;
    }
    std::cout << "\n";
  }
  std::cout << "\n" << kGray << "KEYS = keys currently in the node's MemTable.  SERVED = operations the node ran on its own\n"
            << "engine.  FORWARDED/RECEIVED = operations it routed to / was handed by a peer.  RETRIES =\n"
            << "forwards recovered by exponential backoff + jitter." << kReset << "\n\n";
}

void Fill(Session* s, int n, const std::string& prefix) {
  std::string err;
  if (!Refresh(s, &err)) {
    std::cout << kRed << "cannot reach entry node: " << err << kReset << "\n";
    return;
  }
  std::map<std::string, int> per_node;
  for (const auto& m : s->entry_info.members) per_node[m.node_id] = 0;
  int failed = 0;
  std::cout << "\n" << std::left << std::setw(16) << "KEY" << std::setw(20) << "RING POSITION" << std::setw(8) << "OWNER"
            << "RESULT\n" << std::string(60, '-') << "\n";
  for (int i = 1; i <= n; ++i) {
    const std::string key = prefix + std::to_string(i);
    const std::string owner = s->ring.Route(key);
    RpcReply r = s->transport->Put(s->entry_addr, key, "value-" + std::to_string(i) + std::string(100, '.'), "", kTimeout);
    const bool ok = r.status.ok();
    if (ok) {
      ++per_node[r.served_by];
    } else {
      ++failed;
    }
    std::cout << std::left << std::setw(16) << key << std::setw(20) << HexHash(ConsistentHashRing::HashKey(key))
              << kCyan << std::setw(8) << owner << kReset << (ok ? (std::string(kGreen) + "stored on " + r.served_by + kReset)
                                                                  : (std::string(kRed) + r.status.message() + kReset))
              << "\n";
  }
  std::cout << "\nPartitioning of " << n << " keys across the cluster:\n\n";
  int max_count = 1;
  for (const auto& [id, c] : per_node) max_count = std::max(max_count, c);
  for (const auto& [id, c] : per_node) {
    std::cout << "  " << kCyan << std::left << std::setw(6) << id << kReset << std::string(static_cast<size_t>(c * 40 / max_count), '#')
              << " " << c << " (" << (n > 0 ? c * 100 / n : 0) << "%)\n";
  }
  if (failed > 0) std::cout << "\n" << kRed << failed << " write(s) failed (owner node unreachable?)" << kReset << "\n";
  std::cout << "\n";
}

}  // namespace

int main(int argc, char** argv) {
  std::string node_addr = "127.0.0.1:7001";
  std::string transport = engine::GrpcAvailable() ? "grpc" : "tcp";
  for (int i = 1; i < argc; ++i) {
    std::string a = argv[i];
    if ((a == "--node" || a == "--transport") && i + 1 < argc) {
      (a == "--node" ? node_addr : transport) = argv[++i];
    } else {
      std::cerr << "usage: engine_client [--node host:port] [--transport grpc|tcp]\n";
      return a == "--help" || a == "-h" ? 0 : 2;
    }
  }

  std::string err;
  Session session;
  session.transport = engine::MakeClientTransport(transport, &err);
  if (!session.transport) {
    std::cerr << "error: " << err << "\n";
    return 2;
  }
  session.entry_addr = node_addr;
  if (!Refresh(&session, &err)) {
    std::cerr << kRed << "could not connect to a cluster node at " << node_addr << ": " << err << kReset << "\n"
              << "start the nodes first (see README: 'Checkpoint 4 -- running the cluster').\n";
    return 1;
  }

  std::cout << "Decoupled Cloud-Native Storage Engine -- Checkpoint 4 cluster client\n"
            << "Connected to node " << kCyan << session.entry_info.node_id << kReset << " at " << node_addr << " via "
            << session.transport->Name() << "; cluster has " << session.entry_info.members.size() << " nodes:";
  for (const auto& m : session.entry_info.members) std::cout << " " << m.node_id;
  std::cout << "\n";
  PrintHelp();

  std::string line;
  std::cout << "> " << std::flush;
  while (std::getline(std::cin, line)) {
    auto t = Tokenize(line);
    if (!t.empty()) {
      std::string cmd = t[0];
      for (auto& c : cmd) c = static_cast<char>(std::toupper(static_cast<unsigned char>(c)));
      if (cmd == "EXIT" || cmd == "QUIT") {
        break;
      } else if (cmd == "HELP") {
        PrintHelp();
      } else if (cmd == "PUT") {
        if (t.size() < 3) {
          std::cout << "usage: PUT <key> <value...>\n";
        } else {
          std::string value = line.substr(line.find(t[2]));
          PrintReply(session, "PUT", t[1], session.transport->Put(session.entry_addr, t[1], value, "", kTimeout));
        }
      } else if (cmd == "GET") {
        if (t.size() != 2) std::cout << "usage: GET <key>\n";
        else PrintReply(session, "GET", t[1], session.transport->Get(session.entry_addr, t[1], "", kTimeout));
      } else if (cmd == "DELETE" || cmd == "DEL") {
        if (t.size() != 2) std::cout << "usage: DELETE <key>\n";
        else PrintReply(session, "DELETE", t[1], session.transport->Delete(session.entry_addr, t[1], "", kTimeout));
      } else if (cmd == "ROUTE") {
        if (t.size() != 2) {
          std::cout << "usage: ROUTE <key>\n";
        } else {
          std::cout << "key '" << t[1] << "' -> ring position " << HexHash(ConsistentHashRing::HashKey(t[1])) << " -> owner "
                    << kCyan << session.ring.Route(t[1]) << kReset << " (" << AddressOf(session, session.ring.Route(t[1])) << ")\n";
        }
      } else if (cmd == "FILL") {
        int n = 0;
        try {
          n = t.size() >= 2 ? std::stoi(t[1]) : 0;
        } catch (...) {
          n = 0;
        }
        if (n <= 0 || n > 100000) std::cout << "usage: FILL <n> [prefix]   (n between 1 and 100000)\n";
        else Fill(&session, n, t.size() >= 3 ? t[2] : "user:");
      } else if (cmd == "HEALTH" || cmd == "STATUS") {
        Health(&session);
      } else {
        std::cout << "unknown command '" << t[0] << "', try HELP\n";
      }
    }
    std::cout << "> " << std::flush;
  }
  std::cout << "\nbye\n";
  return 0;
}
