#include "wal/wal.h"

#include <gtest/gtest.h>

#include <cstdio>
#include <filesystem>
#include <fstream>
#include <vector>

using engine::OpType;
using engine::WriteAheadLog;

namespace {
std::string TempWalPath(const std::string& name) {
  auto dir = std::filesystem::temp_directory_path() / "engine_wal_tests";
  std::filesystem::create_directories(dir);
  return (dir / name).string();
}
}  // namespace

TEST(WalTest, AppendAndReplayRoundTrips) {
  std::string path = TempWalPath("roundtrip.wal");
  std::filesystem::remove(path);

  {
    WriteAheadLog wal;
    ASSERT_TRUE(wal.Open(path).ok());
    ASSERT_TRUE(wal.Append(1, OpType::kPut, "a", "1").ok());
    ASSERT_TRUE(wal.Append(2, OpType::kPut, "b", "2").ok());
    ASSERT_TRUE(wal.Append(3, OpType::kDelete, "a", "").ok());
  }

  struct Rec {
    uint64_t seq;
    OpType op;
    std::string key, value;
  };
  std::vector<Rec> records;
  auto s = WriteAheadLog::Replay(path, [&](uint64_t seq, OpType op, const std::string& k,
                                            const std::string& v) {
    records.push_back({seq, op, k, v});
  });
  ASSERT_TRUE(s.ok());
  ASSERT_EQ(records.size(), 3u);
  EXPECT_EQ(records[0].key, "a");
  EXPECT_EQ(records[0].value, "1");
  EXPECT_EQ(records[1].key, "b");
  EXPECT_EQ(records[2].op, OpType::kDelete);
}

TEST(WalTest, ReplayOfMissingFileIsNotAnError) {
  std::string path = TempWalPath("does_not_exist.wal");
  std::filesystem::remove(path);
  int calls = 0;
  auto s = WriteAheadLog::Replay(path, [&](uint64_t, OpType, const std::string&,
                                            const std::string&) { ++calls; });
  EXPECT_TRUE(s.ok());
  EXPECT_EQ(calls, 0);
}

TEST(WalTest, TornLastRecordIsSkippedNotFatal) {
  std::string path = TempWalPath("torn.wal");
  std::filesystem::remove(path);
  {
    WriteAheadLog wal;
    ASSERT_TRUE(wal.Open(path).ok());
    ASSERT_TRUE(wal.Append(1, OpType::kPut, "good", "value").ok());
  }
  // Simulate a crash mid-write by appending a truncated/garbage record.
  {
    std::ofstream out(path, std::ios::binary | std::ios::app);
    char garbage[7] = {1, 2, 3, 4, 5, 6, 7};
    out.write(garbage, sizeof(garbage));
  }

  int calls = 0;
  std::string last_key;
  auto s = WriteAheadLog::Replay(path, [&](uint64_t, OpType, const std::string& k,
                                            const std::string&) {
    ++calls;
    last_key = k;
  });
  ASSERT_TRUE(s.ok());  // Torn tail is tolerated, not a fatal error.
  EXPECT_EQ(calls, 1);
  EXPECT_EQ(last_key, "good");
}

TEST(WalTest, CorruptedCrcStopsReplayAtThatRecord) {
  std::string path = TempWalPath("corrupt_crc.wal");
  std::filesystem::remove(path);
  {
    WriteAheadLog wal;
    ASSERT_TRUE(wal.Open(path).ok());
    ASSERT_TRUE(wal.Append(1, OpType::kPut, "first", "ok").ok());
    ASSERT_TRUE(wal.Append(2, OpType::kPut, "second", "corrupted-later").ok());
  }
  // Flip a byte inside the second record's value to corrupt its CRC.
  {
    std::fstream f(path, std::ios::binary | std::ios::in | std::ios::out);
    f.seekp(0, std::ios::end);
    std::streamoff size = f.tellp();
    f.seekp(size - 3);
    char c;
    f.read(&c, 1);
    f.seekp(size - 3);
    char flipped = c ^ 0x1;
    f.write(&flipped, 1);
  }

  int calls = 0;
  auto s = WriteAheadLog::Replay(path, [&](uint64_t, OpType, const std::string&,
                                            const std::string&) { ++calls; });
  ASSERT_TRUE(s.ok());
  EXPECT_EQ(calls, 1);  // only "first" survives; corrupted record halts replay
}
