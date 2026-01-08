#include "storage/Compaction.h"
#include "storage/SSTableWriter.h"
#include "util/Logger.h"
#include <algorithm>
#include <filesystem>
#include <queue>
#include <thread>

namespace fs = std::filesystem;

namespace vertex {

Compaction::Compaction(const std::string &dataDir, int sizeMultiplier)
    : dataDir_(dataDir), sizeMultiplier_(sizeMultiplier) {
  fs::create_directories(dataDir);

  // Ensure at least one level exists
  levels_.resize(1);

  // Scan for existing SSTables
  for (const auto &entry : fs::directory_iterator(dataDir)) {
    if (entry.path().extension() == ".sst") {
      std::string filename = entry.path().stem().string();

      // Parse level from filename (format: level_id.sst)
      size_t underscore = filename.find('_');
      int level = 0;
      uint64_t fileId = 0;

      if (underscore != std::string::npos) {
        level = std::stoi(filename.substr(0, underscore));
        fileId = std::stoull(filename.substr(underscore + 1));
      } else {
        fileId = std::stoull(filename);
      }

      // Track highest file ID
      nextFileId_ = std::max(nextFileId_.load(), fileId + 1);

      // Ensure level vector is large enough
      while (levels_.size() <= static_cast<size_t>(level)) {
        levels_.push_back({});
      }

      try {
        auto reader = std::make_shared<SSTableReader>(entry.path().string());
        levels_[level].push_back(reader);
      } catch (const std::exception &e) {
        LOG_WARN << "Failed to load SSTable " << entry.path() << ": "
                 << e.what();
      }
    }
  }

  LOG_INFO << "Compaction initialized with " << totalSSTables()
           << " existing SSTables";
}

Compaction::~Compaction() { stopBackgroundCompaction(); }

void Compaction::addSSTable(std::shared_ptr<SSTableReader> sst, int level) {
  std::lock_guard<std::mutex> lock(mutex_);

  while (levels_.size() <= static_cast<size_t>(level)) {
    levels_.push_back({});
  }

  levels_[level].push_back(sst);
  LOG_DEBUG << "Added SSTable to level " << level
            << ", total: " << levels_[level].size();
}

std::vector<std::shared_ptr<SSTableReader>> Compaction::getAllSSTables() const {
  std::lock_guard<std::mutex> lock(mutex_);

  std::vector<std::shared_ptr<SSTableReader>> result;

  // Return in order from level 0 (newest) to highest level (oldest)
  for (const auto &level : levels_) {
    for (const auto &sst : level) {
      result.push_back(sst);
    }
  }

  return result;
}

std::vector<std::shared_ptr<SSTableReader>>
Compaction::getLevel(int level) const {
  std::lock_guard<std::mutex> lock(mutex_);

  if (static_cast<size_t>(level) >= levels_.size()) {
    return {};
  }

  return levels_[level];
}

bool Compaction::needsCompaction() const {
  std::lock_guard<std::mutex> lock(mutex_);

  // Check level 0 count threshold
  if (!levels_.empty() && levels_[0].size() >= kLevel0Threshold) {
    return true;
  }

  // Check size thresholds for other levels
  for (size_t i = 1; i < levels_.size(); ++i) {
    size_t levelSize = 0;
    for (const auto &sst : levels_[i]) {
      levelSize += fs::file_size(sst->path());
    }

    if (levelSize > maxLevelSize(static_cast<int>(i))) {
      return true;
    }
  }

  return false;
}

void Compaction::runCompaction() {
  // Find which level needs compaction
  int levelToCompact = -1;

  {
    std::lock_guard<std::mutex> lock(mutex_);

    if (!levels_.empty() && levels_[0].size() >= kLevel0Threshold) {
      levelToCompact = 0;
    } else {
      for (size_t i = 1; i < levels_.size(); ++i) {
        size_t levelSize = 0;
        for (const auto &sst : levels_[i]) {
          levelSize += fs::file_size(sst->path());
        }

        if (levelSize > maxLevelSize(static_cast<int>(i))) {
          levelToCompact = static_cast<int>(i);
          break;
        }
      }
    }
  }

  if (levelToCompact >= 0) {
    compactLevel(levelToCompact);
  }
}

void Compaction::compactLevel(int level) {
  LOG_INFO << "Starting compaction of level " << level;

  std::vector<std::shared_ptr<SSTableReader>> inputs;
  std::vector<std::shared_ptr<SSTableReader>> targetLevelInputs;

  {
    std::lock_guard<std::mutex> lock(mutex_);

    if (static_cast<size_t>(level) >= levels_.size() ||
        levels_[level].empty()) {
      return;
    }

    // For level 0, compact all SSTables
    // For higher levels, pick an SSTable and merge with overlapping ones in
    // next level
    inputs = levels_[level];

    if (static_cast<size_t>(level + 1) < levels_.size()) {
      targetLevelInputs = levels_[level + 1];
    }
  }

  // Merge all inputs
  std::vector<std::shared_ptr<SSTableReader>> allInputs;
  allInputs.insert(allInputs.end(), inputs.begin(), inputs.end());
  allInputs.insert(allInputs.end(), targetLevelInputs.begin(),
                   targetLevelInputs.end());

  if (allInputs.empty())
    return;

  // Create merged SSTable
  std::string outputPath = mergeSSTablesFiles(allInputs, level + 1);

  if (outputPath.empty()) {
    LOG_ERROR << "Compaction failed for level " << level;
    return;
  }

  // Update level structure
  {
    std::lock_guard<std::mutex> lock(mutex_);

    // Clear compacted levels
    levels_[level].clear();
    if (static_cast<size_t>(level + 1) < levels_.size()) {
      levels_[level + 1].clear();
    } else {
      levels_.push_back({});
    }

    // Add new SSTable to target level
    try {
      auto newReader = std::make_shared<SSTableReader>(outputPath);
      levels_[level + 1].push_back(newReader);
    } catch (const std::exception &e) {
      LOG_ERROR << "Failed to open compacted SSTable: " << e.what();
      return;
    }
  }

  // Delete old SSTables
  for (const auto &sst : allInputs) {
    std::error_code ec;
    fs::remove(sst->path(), ec);
    if (ec) {
      LOG_WARN << "Failed to delete old SSTable: " << sst->path();
    }
  }

  LOG_INFO << "Compaction of level " << level << " complete";
}

std::string Compaction::mergeSSTablesFiles(
    const std::vector<std::shared_ptr<SSTableReader>> &inputs,
    int targetLevel) {
  if (inputs.empty())
    return "";

  std::string outputPath = nextSSTablePath(targetLevel);
  SSTableWriter writer(outputPath);

  // Use a priority queue to merge sorted sequences
  // Store index and entry instead of iterator to avoid default ctor issue
  struct HeapEntry {
    SSTableEntry entry;
    size_t sourceIdx;
    size_t entryIdx;

    bool operator>(const HeapEntry &other) const {
      if (entry.key != other.entry.key) {
        return entry.key > other.entry.key;
      }
      // For same key, prefer higher sequence number (newer)
      return entry.sequenceNumber < other.entry.sequenceNumber;
    }
  };

  // Read all entries from all SSTables into memory for merging
  std::vector<std::vector<SSTableEntry>> allEntries;
  allEntries.reserve(inputs.size());

  for (const auto &sst : inputs) {
    std::vector<SSTableEntry> entries;
    for (auto iter = sst->begin(); iter.valid(); iter.next()) {
      entries.push_back(iter.entry());
    }
    allEntries.push_back(std::move(entries));
  }

  std::priority_queue<HeapEntry, std::vector<HeapEntry>,
                      std::greater<HeapEntry>>
      heap;

  // Initialize heap with first entry from each SSTable
  for (size_t i = 0; i < allEntries.size(); ++i) {
    if (!allEntries[i].empty()) {
      HeapEntry he;
      he.entry = allEntries[i][0];
      he.sourceIdx = i;
      he.entryIdx = 0;
      heap.push(he);
    }
  }

  std::string lastKey;

  while (!heap.empty()) {
    HeapEntry top = heap.top();
    heap.pop();

    // Skip duplicate keys (keep only newest version)
    if (top.entry.key != lastKey) {
      // Skip tombstones in higher levels (they can be garbage collected)
      if (!top.entry.deleted || targetLevel < 2) {
        writer.add(top.entry.key, top.entry.value, top.entry.sequenceNumber,
                   top.entry.deleted);
      }
      lastKey = top.entry.key;
    }

    // Advance to next entry and re-add to heap
    size_t nextIdx = top.entryIdx + 1;
    if (nextIdx < allEntries[top.sourceIdx].size()) {
      HeapEntry nextEntry;
      nextEntry.entry = allEntries[top.sourceIdx][nextIdx];
      nextEntry.sourceIdx = top.sourceIdx;
      nextEntry.entryIdx = nextIdx;
      heap.push(nextEntry);
    }
  }

  writer.finish();
  return outputPath;
}

std::string Compaction::nextSSTablePath(int level) {
  uint64_t fileId = nextFileId_.fetch_add(1);
  char filename[64];
  snprintf(filename, sizeof(filename), "%d_%08llu.sst", level,
           static_cast<unsigned long long>(fileId));
  return dataDir_ + "/" + filename;
}

size_t Compaction::maxLevelSize(int level) const {
  if (level == 0)
    return 0; // Level 0 uses count threshold, not size

  size_t size = kBaseLevelSize;
  for (int i = 1; i < level; ++i) {
    size *= sizeMultiplier_;
  }
  return size;
}

size_t Compaction::totalSSTables() const {
  std::lock_guard<std::mutex> lock(mutex_);

  size_t count = 0;
  for (const auto &level : levels_) {
    count += level.size();
  }
  return count;
}

void Compaction::startBackgroundCompaction() {
  if (running_.exchange(true))
    return; // Already running

  compactionPool_ = std::make_unique<ThreadPool>(1);

  compactionPool_->submit([this]() {
    while (running_) {
      if (needsCompaction()) {
        runCompaction();
      }
      std::this_thread::sleep_for(std::chrono::seconds(1));
    }
  });

  LOG_INFO << "Background compaction started";
}

void Compaction::stopBackgroundCompaction() {
  running_ = false;
  if (compactionPool_) {
    compactionPool_->shutdown();
    compactionPool_.reset();
  }
}

} // namespace vertex
