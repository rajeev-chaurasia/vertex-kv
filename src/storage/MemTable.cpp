#include "storage/MemTable.h"
#include "util/Logger.h"
#include <stdexcept>

namespace vertex {

MemTable::MemTable(size_t maxSizeBytes) : maxSizeBytes_(maxSizeBytes) {}

void MemTable::put(const std::string &key, const std::string &value,
                   uint64_t seqNum) {
  std::lock_guard<std::mutex> lock(mutex_);

  if (frozen_) {
    throw std::runtime_error("Cannot write to frozen MemTable");
  }

  auto it = entries_.find(key);
  if (it != entries_.end()) {
    // Never let an older version overwrite a newer one. WAL replay and
    // concurrent writers can both deliver entries out of sequence order, and
    // without this guard the stale value wins permanently.
    if (seqNum < it->second.sequenceNumber) {
      return;
    }
    // Update existing entry - adjust size delta
    size_t oldSize = it->second.value.size();
    size_t newSize = value.size();
    currentSize_ = currentSize_ - oldSize + newSize;
    it->second = MemTableEntry(value, seqNum, false);
  } else {
    // New entry
    currentSize_ += key.size() + value.size() + sizeof(MemTableEntry);
    entries_[key] = MemTableEntry(value, seqNum, false);
  }
}

void MemTable::remove(const std::string &key, uint64_t seqNum) {
  std::lock_guard<std::mutex> lock(mutex_);

  if (frozen_) {
    throw std::runtime_error("Cannot write to frozen MemTable");
  }

  auto it = entries_.find(key);
  if (it != entries_.end()) {
    // Same ordering guard as put(): an older tombstone must not mask a newer
    // write.
    if (seqNum < it->second.sequenceNumber) {
      return;
    }
    // Mark as deleted with tombstone
    currentSize_ -= it->second.value.size();
    it->second = MemTableEntry("", seqNum, true);
  } else {
    // Create tombstone for key that might exist in SSTables
    currentSize_ += key.size() + sizeof(MemTableEntry);
    entries_[key] = MemTableEntry("", seqNum, true);
  }
}

std::optional<MemTableEntry> MemTable::get(const std::string &key) const {
  std::lock_guard<std::mutex> lock(mutex_);

  auto it = entries_.find(key);
  if (it != entries_.end()) {
    return it->second;
  }
  return std::nullopt;
}

bool MemTable::shouldFlush() const {
  std::lock_guard<std::mutex> lock(mutex_);
  return currentSize_ >= maxSizeBytes_;
}

size_t MemTable::entryCount() const {
  std::lock_guard<std::mutex> lock(mutex_);
  return entries_.size();
}

void MemTable::freeze() {
  std::lock_guard<std::mutex> lock(mutex_);
  frozen_ = true;
  LOG_DEBUG << "MemTable frozen with " << entries_.size() << " entries, "
            << currentSize_ << " bytes";
}

void MemTable::clear() {
  std::lock_guard<std::mutex> lock(mutex_);
  entries_.clear();
  currentSize_ = 0;
  frozen_ = false;
}

} // namespace vertex
