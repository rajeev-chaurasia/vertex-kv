#include "storage/SSTableReader.h"
#include "util/Crc32.h"
#include "util/Logger.h"

namespace vertex {

SSTableReader::SSTableReader(const std::string &path) : path_(path) {
  file_.open(path, std::ios::binary);
  if (!file_.is_open()) {
    throw std::runtime_error("Failed to open SSTable: " + path);
  }

  if (!loadFooter()) {
    throw std::runtime_error("Invalid SSTable footer: " + path);
  }

  if (!loadIndex()) {
    throw std::runtime_error("Failed to load SSTable index: " + path);
  }

  if (!loadBloomFilter()) {
    throw std::runtime_error("Failed to load bloom filter: " + path);
  }

  LOG_DEBUG << "Opened SSTable: " << path << " with " << footer_.numEntries
            << " entries";
}

SSTableReader::~SSTableReader() {
  if (file_.is_open()) {
    file_.close();
  }
}

bool SSTableReader::loadFooter() {
  // Seek to footer (last kSSTableFooterSize bytes)
  file_.seekg(-static_cast<std::streamoff>(kSSTableFooterSize), std::ios::end);

  char footerBytes[kSSTableFooterSize];
  file_.read(footerBytes, kSSTableFooterSize);
  if (static_cast<size_t>(file_.gcount()) != kSSTableFooterSize)
    return false;

  size_t pos = 0;

  auto read64 = [&]() -> uint64_t {
    uint64_t val = 0;
    for (int i = 0; i < 8; ++i) {
      val = (val << 8) | static_cast<uint8_t>(footerBytes[pos++]);
    }
    return val;
  };

  auto read32 = [&]() -> uint32_t {
    uint32_t val = 0;
    for (int i = 0; i < 4; ++i) {
      val = (val << 8) | static_cast<uint8_t>(footerBytes[pos++]);
    }
    return val;
  };

  footer_.indexHandle.offset = read64();
  footer_.indexHandle.size = read64();
  footer_.bloomHandle.offset = read64();
  footer_.bloomHandle.size = read64();
  footer_.numEntries = read32();
  footer_.numBlocks = read32();
  footer_.minSequence = read64();
  footer_.maxSequence = read64();
  footer_.magic = read32();
  footer_.bloomNumHashes = read32();

  // Validate magic number
  if (footer_.magic != 0x56455254) {
    LOG_ERROR << "Invalid SSTable magic: " << std::hex << footer_.magic;
    return false;
  }

  return true;
}

bool SSTableReader::loadIndex() {
  file_.seekg(footer_.indexHandle.offset);

  // Read number of entries
  char numEntriesBytes[4];
  file_.read(numEntriesBytes, 4);

  uint32_t numEntries = 0;
  for (int i = 0; i < 4; ++i) {
    numEntries = (numEntries << 8) | static_cast<uint8_t>(numEntriesBytes[i]);
  }

  index_.reserve(numEntries);

  for (uint32_t i = 0; i < numEntries; ++i) {
    IndexEntry entry;

    // Read key length
    char keyLenBytes[4];
    file_.read(keyLenBytes, 4);
    uint32_t keyLen = 0;
    for (int j = 0; j < 4; ++j) {
      keyLen = (keyLen << 8) | static_cast<uint8_t>(keyLenBytes[j]);
    }

    // Read key
    entry.lastKey.resize(keyLen);
    file_.read(&entry.lastKey[0], keyLen);

    // Read offset and size
    char handleBytes[16];
    file_.read(handleBytes, 16);

    entry.handle.offset = 0;
    for (int j = 0; j < 8; ++j) {
      entry.handle.offset =
          (entry.handle.offset << 8) | static_cast<uint8_t>(handleBytes[j]);
    }

    entry.handle.size = 0;
    for (int j = 0; j < 8; ++j) {
      entry.handle.size =
          (entry.handle.size << 8) | static_cast<uint8_t>(handleBytes[8 + j]);
    }

    index_.push_back(entry);
  }

  return true;
}

bool SSTableReader::loadBloomFilter() {
  file_.seekg(footer_.bloomHandle.offset);

  std::vector<uint8_t> bloomData(footer_.bloomHandle.size);
  file_.read(reinterpret_cast<char *>(bloomData.data()),
             footer_.bloomHandle.size);

  if (static_cast<size_t>(file_.gcount()) != footer_.bloomHandle.size) {
    return false;
  }

  // numHashes comes from the footer we already parsed. It used to be re-read
  // from the last 4 bytes of the file, which are the magic number -- yielding a
  // bloom filter that claimed 0x56455254 hash rounds.
  if (footer_.bloomNumHashes == 0) {
    LOG_ERROR << "SSTable bloom filter reports zero hash rounds: " << path_;
    return false;
  }

  bloom_ = std::make_unique<BloomFilter>(bloomData, footer_.bloomNumHashes);
  return true;
}

bool SSTableReader::mightContain(const std::string &key) const {
  return bloom_->mightContain(key);
}

std::vector<SSTableEntry> SSTableReader::readBlock(const BlockHandle &handle) {
  std::vector<SSTableEntry> entries;

  file_.seekg(handle.offset);

  // Read header
  char header[8];
  file_.read(header, 8);

  uint32_t size = 0;
  for (int i = 0; i < 4; ++i) {
    size = (size << 8) | static_cast<uint8_t>(header[i]);
  }

  uint32_t expectedCrc = 0;
  for (int i = 0; i < 4; ++i) {
    expectedCrc = (expectedCrc << 8) | static_cast<uint8_t>(header[4 + i]);
  }

  // Read block data
  std::string blockData(size, '\0');
  file_.read(&blockData[0], size);

  // Verify CRC
  uint32_t actualCrc = Crc32::compute(blockData);
  if (actualCrc != expectedCrc) {
    LOG_ERROR << "Block CRC mismatch at offset " << handle.offset;
    return entries;
  }

  // Parse entries
  size_t pos = 0;
  while (pos < blockData.size()) {
    SSTableEntry entry;

    // Key length and key
    if (pos + 4 > blockData.size())
      break;
    uint32_t keyLen = 0;
    for (int i = 0; i < 4; ++i) {
      keyLen = (keyLen << 8) | static_cast<uint8_t>(blockData[pos++]);
    }

    if (pos + keyLen > blockData.size())
      break;
    entry.key = blockData.substr(pos, keyLen);
    pos += keyLen;

    // Value length and value
    if (pos + 4 > blockData.size())
      break;
    uint32_t valLen = 0;
    for (int i = 0; i < 4; ++i) {
      valLen = (valLen << 8) | static_cast<uint8_t>(blockData[pos++]);
    }

    if (pos + valLen > blockData.size())
      break;
    entry.value = blockData.substr(pos, valLen);
    pos += valLen;

    // Sequence number
    if (pos + 8 > blockData.size())
      break;
    entry.sequenceNumber = 0;
    for (int i = 0; i < 8; ++i) {
      entry.sequenceNumber =
          (entry.sequenceNumber << 8) | static_cast<uint8_t>(blockData[pos++]);
    }

    // Deleted flag
    if (pos + 1 > blockData.size())
      break;
    entry.deleted = blockData[pos++] != 0;

    entries.push_back(entry);
  }

  return entries;
}

size_t SSTableReader::findBlockForKey(const std::string &key) {
  // Binary search on index to find the right block
  size_t left = 0;
  size_t right = index_.size();

  while (left < right) {
    size_t mid = left + (right - left) / 2;
    if (index_[mid].lastKey < key) {
      left = mid + 1;
    } else {
      right = mid;
    }
  }

  return left;
}

std::optional<SSTableEntry> SSTableReader::get(const std::string &key) {
  // Quick bloom filter check
  if (!bloom_->mightContain(key)) {
    return std::nullopt;
  }

  // Find the block that might contain this key
  size_t blockIdx = findBlockForKey(key);
  if (blockIdx >= index_.size()) {
    return std::nullopt;
  }

  // Read and search the block
  auto entries = readBlock(index_[blockIdx].handle);

  // Binary search within block
  size_t left = 0;
  size_t right = entries.size();

  while (left < right) {
    size_t mid = left + (right - left) / 2;
    if (entries[mid].key < key) {
      left = mid + 1;
    } else if (entries[mid].key > key) {
      right = mid;
    } else {
      return entries[mid];
    }
  }

  return std::nullopt;
}

std::vector<SSTableEntry> SSTableReader::scan(const std::string &startKey,
                                              const std::string &endKey) {
  std::vector<SSTableEntry> results;

  size_t startBlock = findBlockForKey(startKey);

  for (size_t i = startBlock; i < index_.size(); ++i) {
    auto entries = readBlock(index_[i].handle);

    for (const auto &entry : entries) {
      if (entry.key >= endKey) {
        return results;
      }
      if (entry.key >= startKey) {
        results.push_back(entry);
      }
    }
  }

  return results;
}

// Iterator implementation
SSTableReader::Iterator::Iterator(SSTableReader *reader, size_t blockIdx,
                                  size_t entryIdx)
    : reader_(reader), blockIdx_(blockIdx), entryIdx_(entryIdx) {
  if (valid()) {
    loadBlock();
  }
}

bool SSTableReader::Iterator::valid() const {
  return blockIdx_ < reader_->index_.size();
}

void SSTableReader::Iterator::next() {
  entryIdx_++;
  if (entryIdx_ >= currentBlock_.size()) {
    blockIdx_++;
    entryIdx_ = 0;
    if (valid()) {
      loadBlock();
    }
  }
}

SSTableEntry SSTableReader::Iterator::entry() const {
  return currentBlock_[entryIdx_];
}

void SSTableReader::Iterator::loadBlock() {
  currentBlock_ = reader_->readBlock(reader_->index_[blockIdx_].handle);
}

SSTableReader::Iterator SSTableReader::begin() { return Iterator(this, 0, 0); }

SSTableReader::Iterator SSTableReader::end() {
  return Iterator(this, index_.size(), 0);
}

} // namespace vertex
