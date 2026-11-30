cmake_minimum_required(VERSION 3.16)
project(decoupled_storage_engine CXX)

set(CMAKE_CXX_STANDARD 17)
set(CMAKE_CXX_STANDARD_REQUIRED ON)
set(CMAKE_EXPORT_COMPILE_COMMANDS ON)

if(NOT CMAKE_BUILD_TYPE)
  set(CMAKE_BUILD_TYPE Release)
endif()

option(ENGINE_ENABLE_TSAN "Build with ThreadSanitizer" OFF)
option(ENGINE_ENABLE_ASAN "Build with AddressSanitizer + UndefinedBehaviorSanitizer" OFF)
option(ENGINE_BUILD_TESTS "Build unit tests" ON)
option(ENGINE_BUILD_BENCH "Build benchmarks" ON)
# Checkpoint 4: gRPC cluster transport. AUTO builds it if gRPC + protobuf are
# installed (macOS: `brew install grpc protobuf`), ON makes that mandatory,
# OFF skips it. Without it the cluster still works over the plain-TCP
# transport behind the same interface.
set(ENGINE_GRPC "AUTO" CACHE STRING "Build the gRPC cluster transport: AUTO, ON or OFF")
set_property(CACHE ENGINE_GRPC PROPERTY STRINGS AUTO ON OFF)

add_compile_options(-Wall -Wextra -Wpedantic)

if(ENGINE_ENABLE_TSAN)
  add_compile_options(-fsanitize=thread -g -O1)
  add_link_options(-fsanitize=thread)
endif()

if(ENGINE_ENABLE_ASAN)
  add_compile_options(-fsanitize=address,undefined -g -O1 -fno-omit-frame-pointer)
  add_link_options(-fsanitize=address,undefined)
endif()

find_package(Threads REQUIRED)
find_package(OpenSSL REQUIRED)

# ---------------------------------------------------------------------------
# Optional gRPC (Checkpoint 4). Looks for the CMake packages that `brew install
# grpc protobuf` (or a from-source install) provides.
# ---------------------------------------------------------------------------
set(ENGINE_HAVE_GRPC OFF)
if(NOT ENGINE_GRPC STREQUAL "OFF")
  find_package(Protobuf CONFIG QUIET)
  find_package(gRPC CONFIG QUIET)
  if(Protobuf_FOUND AND gRPC_FOUND)
    set(ENGINE_HAVE_GRPC ON)
    message(STATUS "gRPC found: building the gRPC cluster transport")
  elseif(ENGINE_GRPC STREQUAL "ON")
    message(FATAL_ERROR "ENGINE_GRPC=ON but gRPC/protobuf were not found. "
                        "Install them (macOS: brew install grpc protobuf) and pass "
                        "-DCMAKE_PREFIX_PATH=$(brew --prefix), or use -DENGINE_GRPC=OFF.")
  else()
    message(STATUS "gRPC/protobuf not found: building the TCP cluster transport only "
                   "(install grpc + protobuf and re-run cmake to enable gRPC)")
  endif()
endif()

# ---------------------------------------------------------------------------
# engine_core: Checkpoint 1 (WAL + lock-free MemTable + local DB) + Checkpoint
# 2 (background compaction + MinIO object store + hand-rolled HTTP/SigV4
# client) + Checkpoint 3 (Buffer Pool Manager wired into the read path) +
# Checkpoint 4 (multi-node cluster: consistent-hash routing over gRPC, with a
# plain-TCP fallback transport).
# ---------------------------------------------------------------------------
add_library(engine_core
  src/common/status.cc
  src/common/logger.cc
  src/common/crc32.cc
  src/util/backoff.cc
  src/wal/wal.cc
  src/memtable/memtable.cc
  src/storage/sstable.cc
  src/storage/object_store.cc
  src/storage/minio_object_store.cc
  src/storage/buffer_pool.cc
  src/net/http_client.cc
  src/cluster/hash_ring.cc
  src/cluster/tcp_transport.cc
  src/cluster/transport_factory.cc
  src/cluster/cluster_node.cc
  src/db/db.cc
)
target_include_directories(engine_core PUBLIC ${CMAKE_CURRENT_SOURCE_DIR}/src)
target_link_libraries(engine_core PUBLIC Threads::Threads OpenSSL::SSL OpenSSL::Crypto)

if(ENGINE_HAVE_GRPC)
  set(GRPC_GEN_DIR ${CMAKE_CURRENT_BINARY_DIR}/generated)
  file(MAKE_DIRECTORY ${GRPC_GEN_DIR})
  set(GRPC_GEN_SRCS
    ${GRPC_GEN_DIR}/cluster.pb.cc
    ${GRPC_GEN_DIR}/cluster.grpc.pb.cc)
  add_custom_command(
    OUTPUT ${GRPC_GEN_SRCS} ${GRPC_GEN_DIR}/cluster.pb.h ${GRPC_GEN_DIR}/cluster.grpc.pb.h
    COMMAND $<TARGET_FILE:protobuf::protoc>
    ARGS --proto_path=${CMAKE_CURRENT_SOURCE_DIR}/proto
         --cpp_out=${GRPC_GEN_DIR}
         --grpc_out=${GRPC_GEN_DIR}
         --plugin=protoc-gen-grpc=$<TARGET_FILE:gRPC::grpc_cpp_plugin>
         ${CMAKE_CURRENT_SOURCE_DIR}/proto/cluster.proto
    DEPENDS ${CMAKE_CURRENT_SOURCE_DIR}/proto/cluster.proto protobuf::protoc gRPC::grpc_cpp_plugin
    COMMENT "Generating C++ from proto/cluster.proto")
  # Generated code isn't ours to keep warning-clean.
  set_source_files_properties(${GRPC_GEN_SRCS} PROPERTIES COMPILE_FLAGS "-w")
  target_sources(engine_core PRIVATE ${GRPC_GEN_SRCS} src/cluster/grpc_transport.cc)
  target_include_directories(engine_core PUBLIC ${GRPC_GEN_DIR})
  target_link_libraries(engine_core PUBLIC gRPC::grpc++ protobuf::libprotobuf)
  target_compile_definitions(engine_core PUBLIC ENGINE_HAVE_GRPC=1)
endif()

add_executable(engine_cli src/cli/main.cc)
target_link_libraries(engine_cli PRIVATE engine_core)

# Checkpoint 4: one cluster node (a full engine + hash-ring routing + RPC server)
# and a client REPL that talks to any node of the cluster.
add_executable(engine_node src/cli/node_main.cc)
target_link_libraries(engine_node PRIVATE engine_core)
add_executable(engine_client src/cli/client_main.cc)
target_link_libraries(engine_client PRIVATE engine_core)

# ---------------------------------------------------------------------------
# Tests (GoogleTest, fetched from GitHub)
# ---------------------------------------------------------------------------
if(ENGINE_BUILD_TESTS)
  include(FetchContent)
  set(gtest_force_shared_crt ON CACHE BOOL "" FORCE)
  FetchContent_Declare(
    googletest
    GIT_REPOSITORY https://github.com/google/googletest.git
    GIT_TAG        v1.15.2
  )
  FetchContent_MakeAvailable(googletest)

  enable_testing()
  add_executable(engine_tests
    tests/test_crc32.cc
    tests/test_backoff.cc
    tests/test_wal.cc
    tests/test_skiplist.cc
    tests/test_memtable.cc
    tests/test_db.cc
    tests/test_hash_ring.cc
    tests/test_buffer_pool.cc
    tests/test_sstable.cc
    tests/test_object_store.cc
    tests/test_compaction.cc
    tests/test_read_path.cc
    tests/test_cluster.cc
  )
  target_link_libraries(engine_tests PRIVATE engine_core gtest_main gmock)
  include(GoogleTest)
  # The gRPC-linked test binary loads ~150 shared libraries; the first launch of a
  # freshly built binary on macOS (Gatekeeper/XProtect scan) can take well over
  # gtest_discover_tests' default 5 s, which fails the build. Give it room.
  gtest_discover_tests(engine_tests DISCOVERY_TIMEOUT 120)
endif()

# ---------------------------------------------------------------------------
# Benchmarks
# ---------------------------------------------------------------------------
if(ENGINE_BUILD_BENCH)
  add_executable(bench_skiplist bench/bench_skiplist.cc)
  target_link_libraries(bench_skiplist PRIVATE engine_core)

  # Checkpoint 4: the final fault-injection benchmark (thousands of concurrent
  # reads/writes across a multi-node cluster, with injected network faults).
  add_executable(bench_cluster bench/bench_cluster.cc)
  target_link_libraries(bench_cluster PRIVATE engine_core)
endif()
