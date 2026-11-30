#include "common/crc32.h"

#include <gtest/gtest.h>

TEST(Crc32Test, EmptyInput) { EXPECT_EQ(engine::Crc32("", 0), 0u); }

TEST(Crc32Test, KnownVector) {
  // "123456789" is the standard CRC-32/ISO-HDLC test vector.
  const char* data = "123456789";
  EXPECT_EQ(engine::Crc32(data, 9), 0xCBF43926u);
}

TEST(Crc32Test, DetectsSingleBitFlip) {
  std::string a = "the quick brown fox";
  std::string b = a;
  b[3] ^= 0x01;
  EXPECT_NE(engine::Crc32(a.data(), a.size()), engine::Crc32(b.data(), b.size()));
}

TEST(Crc32Test, ExtendChainedOverTwoChunksMatchesWholeBuffer) {
  // Crc32Extend(Crc32(A), B) should equal Crc32(A + B): feeding the
  // finalized CRC of the first chunk back in as the starting state for the
  // second chunk must produce the same result as checksumming the
  // concatenation in one shot.
  std::string part1 = "hello ";
  std::string part2 = "world";
  std::string whole = part1 + part2;

  uint32_t crc_part1 = engine::Crc32(part1.data(), part1.size());
  uint32_t extended = engine::Crc32Extend(crc_part1, part2.data(), part2.size());

  EXPECT_EQ(extended, engine::Crc32(whole.data(), whole.size()));
}
