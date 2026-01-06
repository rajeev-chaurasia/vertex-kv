#pragma once

#include <cstdint>
#include <fstream>
#include <mutex>
#include <string>
#include <vector>

namespace vertex {

/**
 * WAL entry types for recovery
 */
enum class WALEntryType : uint8_t { PUT = 0x01, DELETE = 0x02 };

/**
 * Single entry in the Write-Ahead Log
 */
struct WALEntry {
  WALEntryType type;
  uint64_t sequenceNumber;
  std::string key;
  std::string value; // Empty for DELETE

  // Serialization
  std::string serialize() const;
  static bool deserialize(const std::string &data, WALEntry &entry);
};

/**
 * Write-Ahead Log for durability.
 *
 * Every mutation is written to the WAL before being applied to the MemTable.
 * On crash recovery, the WAL is replayed to restore the MemTable state.
 *
 * WAL format per entry:
 * [4 bytes: entry length][4 bytes: CRC32][entry data]
 */
class WAL {
public:
  explicit WAL(const std::string &directory);
  ~WAL();

  // Append operations to log (syncs to disk)
  void appendPut(const std::string &key, const std::string &value,
                 uint64_t seqNum);
  void appendDelete(const std::string &key, uint64_t seqNum);

  // Recovery: replay all entries from current log
  std::vector<WALEntry> recover();

  // Called after successful MemTable flush to SSTable
  void rotate();

  // Force sync to disk
  void sync();

  // Get the current sequence number
  uint64_t currentSequence() const { return sequenceNumber_; }

private:
  void append(const WALEntry &entry);
  void openNewSegment();
  std::string currentSegmentPath() const;
  std::vector<std::string> listSegments() const;

  std::string directory_;
  std::ofstream currentFile_;
  uint64_t segmentId_ = 0;
  uint64_t sequenceNumber_ = 0;
  std::mutex mutex_;
};

} // namespace vertex
