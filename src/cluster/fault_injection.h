#pragma once

#include <atomic>
#include <chrono>
#include <memory>
#include <random>
#include <string>
#include <thread>

#include "cluster/cluster_rpc.h"
#include "storage/object_store.h"

namespace engine {

// Fault injection for the Checkpoint 4 benchmark and tests -- the
// cluster-level counterpart of Checkpoint 2's FlakyObjectStore. Both
// wrappers fail a configurable *fraction* of calls with Status::NetworkError
// (rather than "the first N calls") so a benchmark running thousands of
// concurrent operations sees faults scattered through the whole run, the way
// a flaky network behaves.

// Thread-safe Bernoulli sampler: Roll() is true with probability `rate`.
class FaultDice {
 public:
  explicit FaultDice(double rate = 0.0) : rate_(rate) {}
  void set_rate(double r) { rate_.store(r, std::memory_order_relaxed); }
  double rate() const { return rate_.load(std::memory_order_relaxed); }

  bool Roll() {
    const double r = rate_.load(std::memory_order_relaxed);
    if (r <= 0.0) return false;
    thread_local std::mt19937_64 rng{std::random_device{}()};
    return std::uniform_real_distribution<double>(0.0, 1.0)(rng) < r;
  }

 private:
  std::atomic<double> rate_;
};

// Wraps a cluster client transport and injects faults into the DATA plane
// only (Put / Get / Delete -- the node-to-node forwarding path). Heartbeat
// and Info are passed through untouched so injected faults exercise the
// retry logic rather than making the failure detector flap.
//
// Half of the injected faults drop the request before it is sent; the other
// half let the call execute on the peer and then throw the reply away. The
// second kind is the nasty one -- the caller can't tell whether the write
// happened -- and it only stays correct because PUT/GET/DELETE are
// idempotent, so the retry is safe.
class FlakyClientTransport : public ClusterClientTransport {
 public:
  FlakyClientTransport(std::shared_ptr<ClusterClientTransport> inner, double failure_rate,
                       std::chrono::milliseconds max_extra_latency = std::chrono::milliseconds(0))
      : inner_(std::move(inner)), dice_(failure_rate), max_extra_latency_(max_extra_latency) {}

  std::string Name() const override { return inner_->Name(); }
  void set_failure_rate(double r) { dice_.set_rate(r); }
  uint64_t injected_failures() const { return injected_.load(std::memory_order_relaxed); }

  RpcReply Put(const std::string& addr, const std::string& key, const std::string& value,
               const std::string& forwarded_from, std::chrono::milliseconds timeout) override {
    RpcReply out;
    if (Disturb(&out, [&] { return inner_->Put(addr, key, value, forwarded_from, timeout); })) return out;
    return inner_->Put(addr, key, value, forwarded_from, timeout);
  }
  RpcReply Get(const std::string& addr, const std::string& key, const std::string& forwarded_from,
               std::chrono::milliseconds timeout) override {
    RpcReply out;
    if (Disturb(&out, [&] { return inner_->Get(addr, key, forwarded_from, timeout); })) return out;
    return inner_->Get(addr, key, forwarded_from, timeout);
  }
  RpcReply Delete(const std::string& addr, const std::string& key, const std::string& forwarded_from,
                  std::chrono::milliseconds timeout) override {
    RpcReply out;
    if (Disturb(&out, [&] { return inner_->Delete(addr, key, forwarded_from, timeout); })) return out;
    return inner_->Delete(addr, key, forwarded_from, timeout);
  }
  RpcReply Heartbeat(const std::string& addr, const std::string& from_node_id,
                     std::chrono::milliseconds timeout) override {
    return inner_->Heartbeat(addr, from_node_id, timeout);
  }
  Status Info(const std::string& addr, NodeInfo* out, std::chrono::milliseconds timeout) override {
    return inner_->Info(addr, out, timeout);
  }

 private:
  // Returns true if a fault was injected (and fills *out with the failure).
  // `execute` performs the real call, for the "reply lost" kind of fault.
  template <typename Exec>
  bool Disturb(RpcReply* out, Exec&& execute) {
    if (max_extra_latency_.count() > 0) {
      thread_local std::mt19937_64 rng{std::random_device{}()};
      std::this_thread::sleep_for(
          std::chrono::microseconds(std::uniform_int_distribution<int64_t>(
              0, std::chrono::duration_cast<std::chrono::microseconds>(max_extra_latency_).count())(rng)));
    }
    if (!dice_.Roll()) return false;
    injected_.fetch_add(1, std::memory_order_relaxed);
    thread_local std::mt19937_64 coin{std::random_device{}()};
    if (std::uniform_int_distribution<int>(0, 1)(coin) == 0) {
      out->status = Status::NetworkError("injected fault: request dropped");
    } else {
      execute();  // the peer really does the work...
      out->status = Status::NetworkError("injected fault: reply lost");  // ...but we never hear back
    }
    return true;
  }

  std::shared_ptr<ClusterClientTransport> inner_;
  FaultDice dice_;
  std::chrono::milliseconds max_extra_latency_;
  std::atomic<uint64_t> injected_{0};
};

// Wraps an ObjectStoreClient and fails a fraction of calls with NetworkError:
// the cloud side of the same benchmark. Put it *under* a RetryingObjectStore
// so the retries it triggers are the real exponential-backoff-and-jitter path
// that protects SSTable uploads.
class ProbabilisticFlakyObjectStore : public ObjectStoreClient {
 public:
  ProbabilisticFlakyObjectStore(ObjectStoreClient* inner, double failure_rate)
      : inner_(inner), dice_(failure_rate) {}

  void set_failure_rate(double r) { dice_.set_rate(r); }
  uint64_t injected_failures() const { return injected_.load(std::memory_order_relaxed); }
  uint64_t calls() const { return calls_.load(std::memory_order_relaxed); }

  Status PutObject(const std::string& bucket, const std::string& key, const std::string& data) override {
    if (Fault()) return Status::NetworkError("injected fault: object store PUT failed");
    return inner_->PutObject(bucket, key, data);
  }
  Status GetObject(const std::string& bucket, const std::string& key, std::string* out_data) override {
    if (Fault()) return Status::NetworkError("injected fault: object store GET failed");
    return inner_->GetObject(bucket, key, out_data);
  }
  Status DeleteObject(const std::string& bucket, const std::string& key) override {
    if (Fault()) return Status::NetworkError("injected fault: object store DELETE failed");
    return inner_->DeleteObject(bucket, key);
  }

 private:
  bool Fault() {
    calls_.fetch_add(1, std::memory_order_relaxed);
    if (!dice_.Roll()) return false;
    injected_.fetch_add(1, std::memory_order_relaxed);
    return true;
  }

  ObjectStoreClient* inner_;
  FaultDice dice_;
  std::atomic<uint64_t> injected_{0};
  std::atomic<uint64_t> calls_{0};
};

}  // namespace engine
