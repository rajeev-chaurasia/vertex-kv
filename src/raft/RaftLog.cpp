#include "raft/RaftLog.h"
#include "util/Logger.h"
#include <fstream>

namespace vertex {

RaftLog::RaftLog() {}

RaftLog::~RaftLog() {}

uint64_t RaftLog::append(uint64_t term, const std::string &command) {
  std::lock_guard<std::mutex> lock(mutex_);

  uint64_t newIndex = snapshotLastIndex_ + entries_.size() + 1;
  entries_.emplace_back(term, newIndex, command);

  return newIndex;
}

void RaftLog::appendEntries(const std::vector<RaftLogEntry> &entries) {
  std::lock_guard<std::mutex> lock(mutex_);

  for (const auto &entry : entries) {
    // Calculate position in our local vector
    if (entry.index <= snapshotLastIndex_) {
      continue; // Already in snapshot
    }

    size_t localIdx = entry.index - snapshotLastIndex_ - 1;

    if (localIdx < entries_.size()) {
      // Check for conflict
      if (entries_[localIdx].term != entry.term) {
        // Conflict - truncate from here
        entries_.resize(localIdx);
        entries_.push_back(entry);
      }
      // If terms match, entry is already there, skip
    } else if (localIdx == entries_.size()) {
      // Append new entry
      entries_.push_back(entry);
    }
    // If localIdx > size, there's a gap - shouldn't happen in correct Raft
  }
}

std::optional<RaftLogEntry> RaftLog::getEntry(uint64_t index) const {
  std::lock_guard<std::mutex> lock(mutex_);

  if (index <= snapshotLastIndex_ ||
      index > snapshotLastIndex_ + entries_.size()) {
    return std::nullopt;
  }

  size_t localIdx = index - snapshotLastIndex_ - 1;
  return entries_[localIdx];
}

std::vector<RaftLogEntry> RaftLog::getEntriesFrom(uint64_t startIndex) const {
  std::lock_guard<std::mutex> lock(mutex_);

  std::vector<RaftLogEntry> result;

  if (startIndex <= snapshotLastIndex_) {
    startIndex = snapshotLastIndex_ + 1;
  }

  for (uint64_t i = startIndex; i <= snapshotLastIndex_ + entries_.size();
       ++i) {
    size_t localIdx = i - snapshotLastIndex_ - 1;
    result.push_back(entries_[localIdx]);
  }

  return result;
}

uint64_t RaftLog::getTerm(uint64_t index) const {
  std::lock_guard<std::mutex> lock(mutex_);

  if (index == 0)
    return 0;
  if (index == snapshotLastIndex_)
    return snapshotLastTerm_;
  if (index < snapshotLastIndex_ ||
      index > snapshotLastIndex_ + entries_.size()) {
    return 0;
  }

  size_t localIdx = index - snapshotLastIndex_ - 1;
  return entries_[localIdx].term;
}

uint64_t RaftLog::lastIndex() const {
  std::lock_guard<std::mutex> lock(mutex_);
  return snapshotLastIndex_ + entries_.size();
}

uint64_t RaftLog::lastTerm() const {
  std::lock_guard<std::mutex> lock(mutex_);

  if (entries_.empty()) {
    return snapshotLastTerm_;
  }
  return entries_.back().term;
}

size_t RaftLog::size() const {
  std::lock_guard<std::mutex> lock(mutex_);
  return entries_.size();
}

bool RaftLog::isEmpty() const {
  std::lock_guard<std::mutex> lock(mutex_);
  return entries_.empty() && snapshotLastIndex_ == 0;
}

void RaftLog::truncateFrom(uint64_t index) {
  std::lock_guard<std::mutex> lock(mutex_);

  if (index <= snapshotLastIndex_) {
    LOG_WARN << "Cannot truncate entries in snapshot";
    return;
  }

  size_t localIdx = index - snapshotLastIndex_ - 1;
  if (localIdx < entries_.size()) {
    entries_.resize(localIdx);
    LOG_DEBUG << "Truncated log from index " << index;
  }
}

bool RaftLog::isAtLeastAsUpToDate(uint64_t candidateLastTerm,
                                  uint64_t candidateLastIndex) const {
  std::lock_guard<std::mutex> lock(mutex_);

  uint64_t myLastTerm =
      entries_.empty() ? snapshotLastTerm_ : entries_.back().term;
  uint64_t myLastIndex = snapshotLastIndex_ + entries_.size();

  // Our log is STRICTLY more up-to-date if:
  // 1. Our last term is greater, OR
  // 2. Terms are equal but our index is STRICTLY greater
  // If logs are equal (same term AND same index), we should allow voting
  if (myLastTerm != candidateLastTerm) {
    return myLastTerm > candidateLastTerm;
  }
  // Same term - only reject if OUR log is STRICTLY longer
  return myLastIndex > candidateLastIndex;
}

void RaftLog::persist(const std::string &path) {
  std::lock_guard<std::mutex> lock(mutex_);

  std::ofstream file(path, std::ios::binary | std::ios::trunc);
  if (!file.is_open()) {
    LOG_ERROR << "Failed to open log file for persistence: " << path;
    return;
  }

  // Write snapshot metadata
  file.write(reinterpret_cast<const char *>(&snapshotLastIndex_), 8);
  file.write(reinterpret_cast<const char *>(&snapshotLastTerm_), 8);

  // Write number of entries
  uint64_t numEntries = entries_.size();
  file.write(reinterpret_cast<const char *>(&numEntries), 8);

  // Write each entry
  for (const auto &entry : entries_) {
    file.write(reinterpret_cast<const char *>(&entry.term), 8);
    file.write(reinterpret_cast<const char *>(&entry.index), 8);

    uint64_t cmdLen = entry.command.size();
    file.write(reinterpret_cast<const char *>(&cmdLen), 8);
    file.write(entry.command.data(), cmdLen);
  }

  file.flush();
  LOG_DEBUG << "Persisted " << entries_.size() << " log entries to " << path;
}

void RaftLog::loadFrom(const std::string &path) {
  std::lock_guard<std::mutex> lock(mutex_);

  std::ifstream file(path, std::ios::binary);
  if (!file.is_open()) {
    LOG_DEBUG << "No existing log file, starting fresh";
    return;
  }

  // Read snapshot metadata
  file.read(reinterpret_cast<char *>(&snapshotLastIndex_), 8);
  file.read(reinterpret_cast<char *>(&snapshotLastTerm_), 8);

  // Read number of entries
  uint64_t numEntries = 0;
  file.read(reinterpret_cast<char *>(&numEntries), 8);

  entries_.clear();
  entries_.reserve(numEntries);

  // Read each entry
  for (uint64_t i = 0; i < numEntries; ++i) {
    RaftLogEntry entry;
    file.read(reinterpret_cast<char *>(&entry.term), 8);
    file.read(reinterpret_cast<char *>(&entry.index), 8);

    uint64_t cmdLen = 0;
    file.read(reinterpret_cast<char *>(&cmdLen), 8);
    entry.command.resize(cmdLen);
    file.read(&entry.command[0], cmdLen);

    entries_.push_back(entry);
  }

  LOG_INFO << "Loaded " << entries_.size() << " log entries from " << path;
}

} // namespace vertex
