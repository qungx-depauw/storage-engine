#include "storage/sstable.h"

#include <gtest/gtest.h>

#include <filesystem>
#include <fstream>

using engine::SSTable;
using engine::SSTableEntry;

namespace {
std::string TempPath(const std::string& name) {
  auto dir = std::filesystem::temp_directory_path() / "engine_sstable_tests";
  std::filesystem::create_directories(dir);
  return (dir / name).string();
}
}  // namespace

TEST(SSTableTest, WriteThenLoadRoundTrips) {
  std::string path = TempPath("basic.sst");
  std::vector<SSTableEntry> entries = {
      {"apple", "red", false, 1},
      {"banana", "yellow", false, 2},
      {"cherry", "", true, 3},
  };
  ASSERT_TRUE(SSTable::Write(path, entries).ok());

  std::vector<SSTableEntry> loaded;
  ASSERT_TRUE(SSTable::Load(path, &loaded).ok());
  ASSERT_EQ(loaded.size(), 3u);
  EXPECT_EQ(loaded[0].key, "apple");
  EXPECT_EQ(loaded[0].value, "red");
  EXPECT_FALSE(loaded[0].tombstone);
  EXPECT_TRUE(loaded[2].tombstone);
}

TEST(SSTableTest, GetFindsExistingKey) {
  std::string path = TempPath("get.sst");
  std::vector<SSTableEntry> entries = {
      {"a", "1", false, 1}, {"b", "2", false, 2}, {"c", "3", false, 3}};
  ASSERT_TRUE(SSTable::Write(path, entries).ok());

  std::string value;
  bool tombstone = false;
  ASSERT_TRUE(SSTable::Get(path, "b", &value, &tombstone).ok());
  EXPECT_EQ(value, "2");
  EXPECT_FALSE(tombstone);
}

TEST(SSTableTest, GetMissingKeyReturnsNotFound) {
  std::string path = TempPath("get_missing.sst");
  std::vector<SSTableEntry> entries = {{"a", "1", false, 1}};
  ASSERT_TRUE(SSTable::Write(path, entries).ok());

  std::string value;
  bool tombstone = false;
  EXPECT_TRUE(SSTable::Get(path, "zzz", &value, &tombstone).IsNotFound());
}

TEST(SSTableTest, LoadDetectsCorruption) {
  std::string path = TempPath("corrupt.sst");
  std::vector<SSTableEntry> entries = {{"a", "1", false, 1}};
  ASSERT_TRUE(SSTable::Write(path, entries).ok());

  // Flip a byte in the middle of the file to corrupt a record's CRC.
  {
    std::fstream f(path, std::ios::binary | std::ios::in | std::ios::out);
    f.seekp(15);
    char c;
    f.read(&c, 1);
    f.seekp(15);
    char flipped = c ^ 0x1;
    f.write(&flipped, 1);
  }

  std::vector<SSTableEntry> loaded;
  EXPECT_TRUE(SSTable::Load(path, &loaded).IsCorruption());
}
