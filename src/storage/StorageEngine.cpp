#include "storage/StorageEngine.h"
#include "config/Config.h"
#include "storage/SSTableWriter.h"
#include "util/Logger.h"
#include <filesystem>
#include <set>

namespace fs = std::filesystem;

namespace vertex {

StorageEngine::StorageEngine(const std::string &dataDir,
                             const std::string &walDir)
    : dataDir_(dataDir), walDir_(walDir) {
  fs::create_directories(dataDir);
  fs::create_directories(walDir);

  auto &config = Config::instance();

  // Initialize components
  memtable_ = std::make_unique<MemTable>(config.memtableSizeBytes());
  wal_ = std::make_unique<WAL>(walDir, parseSyncMode(config.walSyncMode()));
  compaction_ =
      std::make_unique<Compaction>(dataDir, config.levelSizeMultiplier());

  // Recover from WAL
  recover();

  // Start background compaction if enabled
  if (config.compactionEnabled()) {
    compaction_->startBackgroundCompaction();
  }

  LOG_INFO << "Storage engine initialized at " << dataDir;
}

StorageEngine::~StorageEngine() {
  // Stop background tasks
  compaction_->stopBackgroundCompaction();

  // Flush any remaining data
  try {
    flush();
  } catch (const std::exception &e) {
    LOG_ERROR << "Error during shutdown flush: " << e.what();
  }
}

void StorageEngine::put(const std::string &key, const std::string &value) {
  uint64_t seqNum = ++sequenceNumber_;

  {
    std::unique_lock<std::shared_mutex> lock(mutex_);

    // Write to WAL first (durability)
    wal_->appendPut(key, value, seqNum);

    // Then to MemTable
    memtable_->put(key, value, seqNum);
  }

  maybeFlush();
}

std::optional<std::string> StorageEngine::get(const std::string &key) {
  std::shared_lock<std::shared_mutex> lock(mutex_);

  // Check active MemTable first (newest data)
  auto memResult = memtable_->get(key);
  if (memResult.has_value()) {
    if (memResult->deleted) {
      return std::nullopt; // Tombstone
    }
    return memResult->value;
  }

  // Check immutable MemTable (being flushed)
  if (immutableMemtable_) {
    auto immResult = immutableMemtable_->get(key);
    if (immResult.has_value()) {
      if (immResult->deleted) {
        return std::nullopt;
      }
      return immResult->value;
    }
  }

  // Check SSTables (from newest to oldest)
  auto sstables = compaction_->getAllSSTables();
  for (const auto &sst : sstables) {
    // Use bloom filter for quick rejection
    if (!sst->mightContain(key)) {
      continue;
    }

    auto sstResult = sst->get(key);
    if (sstResult.has_value()) {
      if (sstResult->deleted) {
        return std::nullopt;
      }
      return sstResult->value;
    }
  }

  return std::nullopt;
}

void StorageEngine::remove(const std::string &key) {
  uint64_t seqNum = ++sequenceNumber_;

  {
    std::unique_lock<std::shared_mutex> lock(mutex_);

    // Write tombstone to WAL
    wal_->appendDelete(key, seqNum);

    // Write tombstone to MemTable
    memtable_->remove(key, seqNum);
  }

  maybeFlush();
}

std::vector<std::pair<std::string, std::string>>
StorageEngine::scan(const std::string &startKey, const std::string &endKey) {
  std::shared_lock<std::shared_mutex> lock(mutex_);

  // Merge results from all sources, keeping newest version of each key
  std::map<std::string, std::pair<std::string, uint64_t>> merged;
  std::set<std::string> deleted;

  // Helper to add entries, tracking newest version
  auto addEntry = [&](const std::string &key, const std::string &value,
                      uint64_t seq, bool isDel) {
    if (key < startKey || key >= endKey)
      return;

    auto it = merged.find(key);
    if (it == merged.end() || seq > it->second.second) {
      if (isDel) {
        deleted.insert(key);
        merged.erase(key);
      } else {
        deleted.erase(key);
        merged[key] = {value, seq};
      }
    }
  };

  // Scan active MemTable
  for (auto it = memtable_->begin(); it != memtable_->end(); ++it) {
    addEntry(it->first, it->second.value, it->second.sequenceNumber,
             it->second.deleted);
  }

  // Scan immutable MemTable
  if (immutableMemtable_) {
    for (auto it = immutableMemtable_->begin(); it != immutableMemtable_->end();
         ++it) {
      addEntry(it->first, it->second.value, it->second.sequenceNumber,
               it->second.deleted);
    }
  }

  // Scan SSTables
  auto sstables = compaction_->getAllSSTables();
  for (const auto &sst : sstables) {
    auto entries = sst->scan(startKey, endKey);
    for (const auto &entry : entries) {
      addEntry(entry.key, entry.value, entry.sequenceNumber, entry.deleted);
    }
  }

  // Convert to output format
  std::vector<std::pair<std::string, std::string>> result;
  result.reserve(merged.size());

  for (const auto &[key, valueSeq] : merged) {
    result.emplace_back(key, valueSeq.first);
  }

  return result;
}

void StorageEngine::flush() {
  std::lock_guard<std::mutex> flushLock(flushMutex_);

  {
    std::unique_lock<std::shared_mutex> lock(mutex_);

    if (memtable_->entryCount() == 0) {
      return; // Nothing to flush
    }

    // Swap active MemTable with a new one
    memtable_->freeze();
    immutableMemtable_ = std::move(memtable_);
    memtable_ =
        std::make_unique<MemTable>(Config::instance().memtableSizeBytes());
  }

  flushMemTable();
}

void StorageEngine::maybeFlush() {
  if (memtable_->shouldFlush()) {
    flush();
  }
}

void StorageEngine::flushMemTable() {
  if (!immutableMemtable_)
    return;

  LOG_INFO << "Flushing MemTable with " << immutableMemtable_->entryCount()
           << " entries";

  // Generate SSTable path
  char filename[64];
  snprintf(filename, sizeof(filename), "0_%08llu.sst",
           static_cast<unsigned long long>(sequenceNumber_.load()));
  std::string sstPath = dataDir_ + "/" + filename;

  // Write SSTable
  SSTableWriter writer(sstPath);

  for (auto it = immutableMemtable_->begin(); it != immutableMemtable_->end();
       ++it) {
    writer.add(it->first, it->second.value, it->second.sequenceNumber,
               it->second.deleted);
  }

  writer.finish();

  // Register with compaction manager
  auto reader = std::make_shared<SSTableReader>(sstPath);
  compaction_->addSSTable(reader, 0);

  // Rotate WAL (old entries are now persisted in SSTable)
  wal_->rotate();

  // Clear immutable table
  {
    std::unique_lock<std::shared_mutex> lock(mutex_);
    immutableMemtable_.reset();
  }

  LOG_INFO << "MemTable flushed to " << sstPath;
}

void StorageEngine::recover() {
  LOG_INFO << "Recovering from WAL...";

  auto entries = wal_->recover();

  for (const auto &entry : entries) {
    if (entry.type == WALEntryType::PUT) {
      memtable_->put(entry.key, entry.value, entry.sequenceNumber);
    } else if (entry.type == WALEntryType::DELETE) {
      memtable_->remove(entry.key, entry.sequenceNumber);
    }

    sequenceNumber_ = std::max(sequenceNumber_.load(), entry.sequenceNumber);
  }

  LOG_INFO << "Recovered " << entries.size() << " entries, sequence at "
           << sequenceNumber_.load();
}

void StorageEngine::compact() { compaction_->runCompaction(); }

size_t StorageEngine::memtableSize() const {
  std::shared_lock<std::shared_mutex> lock(mutex_);
  return memtable_->approximateSize();
}

} // namespace vertex
