#pragma once

#include <cstddef>
#include <cstdint>

namespace engine {

// CRC32 (Castagnoli-independent, standard IEEE 802.3 polynomial) used to
// checksum WAL records and SSTable blocks so corruption from a crash mid-
// write or a torn NVMe sector can be detected on replay/read.
uint32_t Crc32(const void* data, size_t len);
uint32_t Crc32Extend(uint32_t initial_crc, const void* data, size_t len);

}  // namespace engine
