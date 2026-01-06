#include "storage/WAL.h"
#include "util/Crc32.h"
#include "util/Logger.h"
#include <algorithm>
#include <cstring>
#include <filesystem>

namespace fs = std::filesystem;

namespace vertex {

std::string WALEntry::serialize() const {
  std::string result;

  // Type (1 byte)
  result.push_back(static_cast<char>(type));

  // Sequence number (8 bytes, big-endian)
  for (int i = 7; i >= 0; --i) {
    result.push_back(static_cast<char>((sequenceNumber >> (i * 8)) & 0xFF));
  }

  // Key length (4 bytes) + key
  uint32_t keyLen = static_cast<uint32_t>(key.size());
  for (int i = 3; i >= 0; --i) {
    result.push_back(static_cast<char>((keyLen >> (i * 8)) & 0xFF));
  }
  result.append(key);

  // Value length (4 bytes) + value
  uint32_t valLen = static_cast<uint32_t>(value.size());
  for (int i = 3; i >= 0; --i) {
    result.push_back(static_cast<char>((valLen >> (i * 8)) & 0xFF));
  }
  result.append(value);

  return result;
}

bool WALEntry::deserialize(const std::string &data, WALEntry &entry) {
  if (data.size() < 17)
    return false; // Minimum: 1 + 8 + 4 + 4

  size_t offset = 0;

  // Type
  entry.type = static_cast<WALEntryType>(data[offset++]);

  // Sequence number
  entry.sequenceNumber = 0;
  for (int i = 0; i < 8; ++i) {
    entry.sequenceNumber =
        (entry.sequenceNumber << 8) | static_cast<uint8_t>(data[offset++]);
  }

  // Key
  if (offset + 4 > data.size())
    return false;
  uint32_t keyLen = 0;
  for (int i = 0; i < 4; ++i) {
    keyLen = (keyLen << 8) | static_cast<uint8_t>(data[offset++]);
  }
  if (offset + keyLen > data.size())
    return false;
  entry.key = data.substr(offset, keyLen);
  offset += keyLen;

  // Value
  if (offset + 4 > data.size())
    return false;
  uint32_t valLen = 0;
  for (int i = 0; i < 4; ++i) {
    valLen = (valLen << 8) | static_cast<uint8_t>(data[offset++]);
  }
  if (offset + valLen > data.size())
    return false;
  entry.value = data.substr(offset, valLen);

  return true;
}

WAL::WAL(const std::string &directory) : directory_(directory) {
  // Create directory if it doesn't exist
  fs::create_directories(directory);

  // Find the latest segment
  auto segments = listSegments();
  if (!segments.empty()) {
    std::sort(segments.begin(), segments.end());
    // Extract the segment ID from the last file
    std::string last = segments.back();
    size_t pos = last.find_last_of('/');
    std::string filename =
        (pos != std::string::npos) ? last.substr(pos + 1) : last;
    segmentId_ = std::stoull(filename.substr(0, filename.find('.')));
  }

  openNewSegment();
  LOG_INFO << "WAL initialized at " << directory << ", segment " << segmentId_;
}

WAL::~WAL() {
  if (currentFile_.is_open()) {
    currentFile_.flush();
    currentFile_.close();
  }
}

void WAL::appendPut(const std::string &key, const std::string &value,
                    uint64_t seqNum) {
  WALEntry entry;
  entry.type = WALEntryType::PUT;
  entry.sequenceNumber = seqNum;
  entry.key = key;
  entry.value = value;
  append(entry);
}

void WAL::appendDelete(const std::string &key, uint64_t seqNum) {
  WALEntry entry;
  entry.type = WALEntryType::DELETE;
  entry.sequenceNumber = seqNum;
  entry.key = key;
  append(entry);
}

void WAL::append(const WALEntry &entry) {
  std::lock_guard<std::mutex> lock(mutex_);

  std::string data = entry.serialize();
  uint32_t crc = Crc32::compute(data);
  uint32_t len = static_cast<uint32_t>(data.size());

  // Write: [length][crc][data]
  char header[8];
  for (int i = 3; i >= 0; --i) {
    header[3 - i] = static_cast<char>((len >> (i * 8)) & 0xFF);
  }
  for (int i = 3; i >= 0; --i) {
    header[7 - i] = static_cast<char>((crc >> (i * 8)) & 0xFF);
  }

  currentFile_.write(header, 8);
  currentFile_.write(data.data(), data.size());
  currentFile_.flush(); // Ensure durability

  sequenceNumber_ = std::max(sequenceNumber_, entry.sequenceNumber);
}

std::vector<WALEntry> WAL::recover() {
  std::vector<WALEntry> entries;

  auto segments = listSegments();
  std::sort(segments.begin(), segments.end());

  for (const auto &segmentPath : segments) {
    std::ifstream file(segmentPath, std::ios::binary);
    if (!file.is_open()) {
      LOG_WARN << "Could not open WAL segment: " << segmentPath;
      continue;
    }

    while (file.good() && !file.eof()) {
      // Read header
      char header[8];
      file.read(header, 8);
      if (file.gcount() != 8)
        break;

      uint32_t len = 0;
      for (int i = 0; i < 4; ++i) {
        len = (len << 8) | static_cast<uint8_t>(header[i]);
      }

      uint32_t expectedCrc = 0;
      for (int i = 0; i < 4; ++i) {
        expectedCrc = (expectedCrc << 8) | static_cast<uint8_t>(header[4 + i]);
      }

      // Read data
      std::string data(len, '\0');
      file.read(&data[0], len);
      if (static_cast<uint32_t>(file.gcount()) != len) {
        LOG_WARN << "Truncated WAL entry in " << segmentPath;
        break;
      }

      // Verify CRC
      uint32_t actualCrc = Crc32::compute(data);
      if (actualCrc != expectedCrc) {
        LOG_ERROR << "CRC mismatch in WAL entry, skipping segment";
        break;
      }

      // Deserialize entry
      WALEntry entry;
      if (WALEntry::deserialize(data, entry)) {
        entries.push_back(entry);
        sequenceNumber_ = std::max(sequenceNumber_, entry.sequenceNumber);
      }
    }
  }

  LOG_INFO << "Recovered " << entries.size() << " entries from WAL";
  return entries;
}

void WAL::rotate() {
  std::lock_guard<std::mutex> lock(mutex_);

  if (currentFile_.is_open()) {
    currentFile_.close();
  }

  // Delete old segment
  std::string oldPath = currentSegmentPath();

  segmentId_++;
  openNewSegment();

  // Remove old segment after new one is opened
  std::error_code ec;
  fs::remove(oldPath, ec);
  if (ec) {
    LOG_WARN << "Failed to remove old WAL segment: " << ec.message();
  }

  LOG_DEBUG << "WAL rotated to segment " << segmentId_;
}

void WAL::sync() {
  std::lock_guard<std::mutex> lock(mutex_);
  currentFile_.flush();
}

void WAL::openNewSegment() {
  std::string path = currentSegmentPath();
  currentFile_.open(path, std::ios::binary | std::ios::app);
  if (!currentFile_.is_open()) {
    throw std::runtime_error("Failed to open WAL segment: " + path);
  }
}

std::string WAL::currentSegmentPath() const {
  char filename[32];
  snprintf(filename, sizeof(filename), "%08llu.wal",
           static_cast<unsigned long long>(segmentId_));
  return directory_ + "/" + filename;
}

std::vector<std::string> WAL::listSegments() const {
  std::vector<std::string> segments;

  for (const auto &entry : fs::directory_iterator(directory_)) {
    if (entry.path().extension() == ".wal") {
      segments.push_back(entry.path().string());
    }
  }

  return segments;
}

} // namespace vertex
