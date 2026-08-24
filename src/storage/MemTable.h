#pragma once

#include <cstdint>
#include <map>
#include <memory>
#include <mutex>
#include <optional>
#include <string>
#include <vector>

namespace vertex {

/**
 * Entry in the MemTable representing a key-value pair or a deletion tombstone.
 */
struct MemTableEntry {
  std::string value;
  uint64_t sequenceNumber;
  bool deleted;

  MemTableEntry() : sequenceNumber(0), deleted(false) {}
  MemTableEntry(const std::string &v, uint64_t seq, bool del = false)
      : value(v), sequenceNumber(seq), deleted(del) {}
};

/**
 * In-memory sorted key-value structure using a skip list (std::map).
 *
 * All writes go here first, providing fast write performance.
 * When the MemTable reaches its size threshold, it's converted to an
 * immutable table and flushed to disk as an SSTable.
 */
class MemTable {
public:
  explicit MemTable(size_t maxSizeBytes);

  // Core operations
  void put(const std::string &key, const std::string &value, uint64_t seqNum);
  void remove(const std::string &key, uint64_t seqNum);
  std::optional<MemTableEntry> get(const std::string &key) const;

  // Check if table should be flushed
  bool shouldFlush() const;
  size_t approximateSize() const { return currentSize_; }
  size_t entryCount() const;

  /**
   * Iterator access for flushing to SSTable.
   *
   * These are NOT synchronized. They are only safe on a frozen table, where no
   * writer can mutate the tree underneath the walk. For any table that might
   * still be written, use forEach().
   */
  using Iterator = std::map<std::string, MemTableEntry>::const_iterator;
  Iterator begin() const { return entries_.begin(); }
  Iterator end() const { return entries_.end(); }

  /**
   * Visit every entry in key order while holding the table's lock.
   *
   * Range scans over the *active* table must use this. Walking begin()/end()
   * on a live table races with put()/remove() rebalancing the red-black tree,
   * which ThreadSanitizer reports as a write/read race on the tree nodes.
   *
   * `fn` runs under the lock, so it must not call back into this MemTable.
   */
  template <typename Fn> void forEach(Fn &&fn) const {
    std::lock_guard<std::mutex> lock(mutex_);
    for (const auto &kv : entries_) {
      fn(kv.first, kv.second);
    }
  }

  // Make immutable before flush (prevents further writes)
  void freeze();
  bool isFrozen() const { return frozen_; }

  // Clear all entries (after successful flush)
  void clear();

private:
  std::map<std::string, MemTableEntry> entries_;
  size_t maxSizeBytes_;
  size_t currentSize_ = 0;
  bool frozen_ = false;
  mutable std::mutex mutex_;
};

} // namespace vertex
