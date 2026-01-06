#pragma once

#include "storage/BloomFilter.h"
#include "storage/SSTableWriter.h"
#include <fstream>
#include <map>
#include <memory>
#include <optional>
#include <string>
#include <vector>

namespace vertex {

/**
 * Reads an SSTable from disk.
 *
 * Supports point lookups (using bloom filter and binary search on index)
 * and range scans.
 */
class SSTableReader {
public:
  explicit SSTableReader(const std::string &path);
  ~SSTableReader();

  // Point lookup - returns nullopt if key doesn't exist
  std::optional<SSTableEntry> get(const std::string &key);

  // Range scan - returns all entries with keys in [startKey, endKey)
  std::vector<SSTableEntry> scan(const std::string &startKey,
                                 const std::string &endKey);

  // Metadata access
  std::string path() const { return path_; }
  uint32_t entryCount() const { return footer_.numEntries; }
  uint64_t minSequence() const { return footer_.minSequence; }
  uint64_t maxSequence() const { return footer_.maxSequence; }

  // Check if key might exist (bloom filter check)
  bool mightContain(const std::string &key) const;

  // Iterator support for compaction
  class Iterator {
  public:
    Iterator(SSTableReader *reader, size_t blockIdx, size_t entryIdx);

    bool valid() const;
    void next();
    SSTableEntry entry() const;

  private:
    SSTableReader *reader_;
    size_t blockIdx_;
    size_t entryIdx_;
    std::vector<SSTableEntry> currentBlock_;

    void loadBlock();
  };

  Iterator begin();
  Iterator end();

private:
  bool loadFooter();
  bool loadIndex();
  bool loadBloomFilter();
  std::vector<SSTableEntry> readBlock(const BlockHandle &handle);
  size_t findBlockForKey(const std::string &key);

  std::string path_;
  std::ifstream file_;
  SSTableFooter footer_;
  std::vector<IndexEntry> index_;
  std::unique_ptr<BloomFilter> bloom_;

  // Block cache (simple LRU could be added later)
  std::map<uint64_t, std::vector<SSTableEntry>> blockCache_;
};

} // namespace vertex
