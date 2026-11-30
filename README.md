# Decoupled Cloud-Native Storage Engine

My senior project (CSC498 A), Quang Nguyen, Fall 2026.
A distributed, high-throughput key-value engine that decouples local compute from cloud object storage:
local writes go through a WAL + lock-free skip-list MemTable, and
background compaction flushes immutable SSTables out to an
S3-compatible object store (MinIO).

## Requirements

- C++17 compiler (gcc or clang)
- CMake >= 3.16, Ninja (or Make)
- Internet access on first configure (CMake `FetchContent` pulls
  GoogleTest v1.15.2 from GitHub)
- OpenSSL dev headers/libs (`libssl-dev` on Debian/Ubuntu, `openssl` via
  Homebrew on macOS) — used for AWS SigV4 request signing in
  `MinioObjectStore`
- Docker + Docker Compose, only needed if you want to flush to a real
  local MinIO instead of the default local-disk object store

## Build & test

```bash
./scripts/setup.sh
```

or manually:

```bash
cmake -S . -B build -G Ninja -DCMAKE_BUILD_TYPE=Release
cmake --build build -j$(nproc)
ctest --test-dir build --output-on-failure
```

## Run the CLI

```bash
./build/engine_cli ./data
> PUT hello world
OK
> GET hello
world
> DELETE hello
OK
> GET hello
(not found)
> PUT order-42 shipped
OK
> FLUSH
OK (1 SSTable(s) flushed so far)
> GET order-42
shipped
> GET order-42
shipped
> STATUS
memtable: 0 key(s), 0 bytes (flush threshold 4194304 bytes)
sstables: 1 flushed (local disk only; set ENGINE_USE_MINIO=1 for MinIO)
buffer pool: 1/3 block(s) cached, 1 hit(s), 1 miss(es)
> EXIT
```

Restart the CLI against the same data directory and previously-written
keys are recovered from the WAL automatically. `FLUSH` forces the
background compaction thread to serialize the current MemTable into an
SSTable immediately (it also runs on its own once the 4 MiB flush
threshold is crossed); the SSTable count survives restarts via
`<data_dir>/sst/MANIFEST`.

`GET` after a `FLUSH` is the Checkpoint 3 read path: the first `GET
order-42` above misses the Buffer Pool (nothing cached yet), fetches
`1.sst` from the object store, and logs it; the second `GET order-42` is
a cache **hit** served straight from RAM, no fetch. `STATUS`'s "buffer
pool" line tracks the running hit/miss counts and how full the pool is.
Buffer Pool capacity defaults to 3 blocks (override with
`ENGINE_BUFFER_POOL_CAPACITY`) specifically so a handful of `FLUSH`/`GET`
cycles is enough to force a real CLOCK eviction live, instead of needing
hundreds of keys to fill the pool.

By default SSTables are flushed to `<data_dir>/objectstore` on local disk
(wrapped in the same `RetryingObjectStore` backoff+jitter path that would
hit a real network) so the demo works without Docker. Set
`ENGINE_USE_MINIO=1` (and optionally `ENGINE_MINIO_HOST`/`_PORT`/
`_ACCESS_KEY`/`_SECRET_KEY`) to flush to a real local MinIO instead -- see
the next section.

## Benchmark: lock-free skip list vs. mutex-guarded map

```bash
./build/bench_skiplist
```

Runs the same concurrent-insert workload against the engine's lock-free
MemTable and a `std::map` behind a single `std::mutex`, at 1/2/4/8
threads, and prints throughput + speedup. This is the empirical backing
for the proposal's claim that the lock-free design "eliminates traditional
mutex contention."

## Concurrency correctness: run under ThreadSanitizer

The skip list is the hardest-to-get-right part of this project (per the
proposal's own risk assessment), so it's worth verifying with TSAN, not
just eyeballing the CAS logic:

```bash
cmake -S . -B build-tsan -G Ninja -DCMAKE_BUILD_TYPE=Debug -DENGINE_ENABLE_TSAN=ON
cmake --build build-tsan -j$(nproc)
./build-tsan/engine_tests --gtest_filter='SkipListTest.*:DBTest.Concurrent*'
```

`tests/test_skiplist.cc` includes stress tests for: concurrent inserts of
distinct keys, concurrent updates racing on the _same_ key (verifying
highest-sequence-number-wins), and concurrent readers running alongside
writers.

An AddressSanitizer/UBSan build is also available via
`-DENGINE_ENABLE_ASAN=ON`.

## Local object store

```bash
docker compose -f docker/docker-compose.yml up -d
# Console: http://localhost:9001  (engine-admin / engine-secret-key)
ENGINE_USE_MINIO=1 ./build/engine_cli ./data
```

`src/storage/object_store.h` defines the `ObjectStoreClient` interface;
`src/storage/minio_object_store.{h,cc}` is the real implementation --
`HttpClient` (`src/net/http_client.{h,cc}`) is a from-scratch HTTP/1.1
client over a raw TCP socket (no libcurl, no AWS SDK), and every request
is signed by hand following the full AWS Signature Version 4 algorithm
(canonical request -> string-to-sign -> derived signing key ->
`Authorization` header) using OpenSSL's SHA-256/HMAC primitives directly.
`LocalFsObjectStore` and `RetryingObjectStore` (backoff/jitter decorator)
work the same way against local disk, which is what the CLI and tests use
by default so the demo doesn't require Docker.

Note: this repo was developed in a network-sandboxed container without
Docker Hub access, so the real-upload path is implemented and
unit-tested against fault-injected stubs (`tests/test_object_store.cc`,
`tests/test_compaction.cc`) but has **not** been exercised against a real,
running container in that environment -- do that verification once
locally with `docker compose up` before the Checkpoint 2 demo.

## The multi-node cluster

**How it works.** Start one `engine_node` process per node. Each is told the
full member list, so every node (and the client) builds the _same_
consistent-hash ring. A client may talk to **any** node: that node hashes the
key (FNV-1a + splitmix64, 150 virtual nodes per node), executes the operation on
its own engine if it owns the key, and otherwise forwards it to the owner over
gRPC and relays the answer. A forwarded request is always executed locally by
the owner (never re-routed), so forwarding loops are impossible. A forward that
fails with a network error is retried with exponential backoff + jitter; a
heartbeat thread marks peers UP/DOWN, and requests for a DOWN owner fail fast.

**limits** (also said out loud in the demo): no replication (a DOWN
node's keys are unavailable until it restarts; its WAL restores everything it
had acknowledged), static membership, and no automatic data migration when a
node is added -- the ring's _minimal-movement_ property is demonstrated by the
benchmark and tests, but moving the data is future work.

### Build with gRPC

gRPC is optional at build time so the project still compiles anywhere.

```bash
# macOS
brew install grpc protobuf cmake ninja openssl@3
cmake -S . -B build -G Ninja -DCMAKE_BUILD_TYPE=Release \
      -DCMAKE_PREFIX_PATH="$(brew --prefix)"
cmake --build build -j
ctest --test-dir build --output-on-failure

# Debian/Ubuntu
sudo apt install libgrpc++-dev libprotobuf-dev protobuf-compiler-grpc
```

CMake prints `gRPC found: building the gRPC cluster transport` when it works.
`-DENGINE_GRPC=ON` makes gRPC mandatory (configure fails loudly if missing);
`-DENGINE_GRPC=OFF` builds only the TCP transport. Both transports sit behind
the same interface (`src/cluster/cluster_rpc.h`) and the test-suite runs the
whole cluster test-matrix against each one that is built.

### Run a 3-node cluster (one terminal each)

```bash
# 0. (optional but recommended) real object storage, so SSTables land in a bucket:
docker compose -f docker/docker-compose.yml up -d     # console: http://localhost:9001
export ENGINE_USE_MINIO=1                              # in every node terminal

M=n1=127.0.0.1:7001,n2=127.0.0.1:7002,n3=127.0.0.1:7003

./build/engine_node --id n1 --members $M      # terminal 1
./build/engine_node --id n2 --members $M      # terminal 2
./build/engine_node --id n3 --members $M      # terminal 3

./build/engine_client --node 127.0.0.1:7001   # terminal 4
```

Shortcut: `./scripts/demo_cluster.sh` opens the three node windows for you on macOS (`--bg` runs them in the background on any OS; `--stop` stops them).

`--transport tcp` forces the fallback transport (the default is gRPC when built
in). Client commands: `PUT k v`, `GET k`, `DELETE k`, `ROUTE k` (where does it
hash, who owns it), `FILL n` (write n keys and show the partitioning),
`HEALTH` (every node's state, key counts, forwarded/served/retry counters).
Each node prints a colour-coded line per request showing the key's hash, its
owner, and whether it ran locally or was forwarded.

### Final fault-injection benchmark

```bash
./build/bench_cluster                                   # defaults: 16 threads, 30000 ops
./build/bench_cluster --ops 100000 --threads 32 --rpc-faults 0.05 --store-faults 0.25 --json bench.json
```

Runs the same mixed read/write workload against (1) a single node, (2) a
3-node cluster, (3) a 3-node cluster with random dropped requests / lost replies
on the cluster network _and_ random object-store failures, and reports
throughput, p50/p95/p99 latency, success rate, retries absorbed, key spread
across nodes, Buffer-Pool hit ratio and SSTables flushed -- plus the ring's
keys-remapped percentage when a 4th node joins.

## Project layout

```
src/
  common/    Status, Logger, CRC32
  util/      Exponential backoff + jitter
  wal/       Write-ahead log (append + replay)
  memtable/  Lock-free skip list + MemTable wrapper
  storage/   SSTable format, ObjectStoreClient (local-FS/retry/MinIO), BufferPool (Checkpoint 3)
  net/       Hand-rolled HTTP/1.1-over-TCP client (Checkpoint 2)
  cluster/   Consistent hash ring, cluster node (routing/forwarding/heartbeat), gRPC + TCP transports, fault injection, in-process LocalCluster
  db/        DB: WAL + MemTable + background compaction thread + Buffer-Pool-backed SSTable read path, recovery
  cli/       engine_cli (single-node REPL), engine_node (cluster node), engine_client (cluster REPL)
bench/       Lock-free vs. mutex-map benchmark; bench_cluster (Checkpoint 4 fault-injection benchmark)
tests/       GoogleTest suite (CRC32, backoff, WAL, skip list, memtable,
             DB, hash ring, buffer pool, SSTable, object store
             fault-injection, compaction/manifest, Checkpoint-3 read path,
             Checkpoint-4 cluster over every built transport)
proto/       gRPC service definition for the cluster (Checkpoint 4)
docker/      docker-compose.yml for local MinIO
scripts/     setup.sh
```
