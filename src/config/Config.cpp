#include "config/Config.h"
#include <cstdlib>
#include <sstream>

namespace vertex {

Config &Config::instance() {
  static Config instance;
  return instance;
}

Config::Config() {
  // Node identity
  nodeId_ = static_cast<uint32_t>(getEnvInt("VERTEX_NODE_ID", 1));
  listenAddr_ = getEnv("VERTEX_LISTEN_ADDR", "0.0.0.0:7070");

  std::string peersStr = getEnv("VERTEX_PEERS", "");
  peers_ = parseCommaSeparated(peersStr);

  // Storage paths
  dataDir_ = getEnv("VERTEX_DATA_DIR", "/var/vertex/data");
  walDir_ = getEnv("VERTEX_WAL_DIR", "/var/vertex/wal");

  // MemTable
  memtableSizeMB_ =
      static_cast<size_t>(getEnvInt("VERTEX_MEMTABLE_SIZE_MB", 64));

  // Bloom filter
  bloomFpRate_ = getEnvDouble("VERTEX_BLOOM_FP_RATE", 0.01);

  // Durable by default. "none" trades crash safety for throughput and is
  // intended for benchmarking only.
  walSyncMode_ = getEnv("VERTEX_WAL_SYNC", "group");
  commitTimeoutMs_ = getEnvInt("VERTEX_COMMIT_TIMEOUT_MS", 5000);

  // Linearizable by default; stale reads are opt-in.
  allowStaleReads_ = getEnvBool("VERTEX_ALLOW_STALE_READS", false);

  // Compaction
  compactionEnabled_ = getEnvBool("VERTEX_COMPACTION_ENABLED", true);
  levelSizeMultiplier_ = getEnvInt("VERTEX_LEVEL_SIZE_MULTIPLIER", 10);

  // Raft timeouts
  // Raft wants the election timeout an order of magnitude above the heartbeat
  // interval, so ordinary jitter never looks like a dead leader. The previous
  // 150-300ms against a 50ms heartbeat was a 3-6x ratio, tight enough that a
  // scheduling hiccup could unseat a healthy leader.
  electionTimeoutMinMs_ = getEnvInt("VERTEX_ELECTION_TIMEOUT_MIN_MS", 500);
  electionTimeoutMaxMs_ = getEnvInt("VERTEX_ELECTION_TIMEOUT_MAX_MS", 1000);
  heartbeatMs_ = getEnvInt("VERTEX_HEARTBEAT_MS", 50);
  rpcTimeoutMs_ = getEnvInt("VERTEX_RPC_TIMEOUT_MS", 100);

  // Logging
  logLevel_ = getEnv("VERTEX_LOG_LEVEL", "INFO");
}

std::string Config::getEnv(const char *name, const char *defaultVal) {
  const char *val = std::getenv(name);
  return val ? std::string(val) : std::string(defaultVal);
}

int Config::getEnvInt(const char *name, int defaultVal) {
  const char *val = std::getenv(name);
  if (!val)
    return defaultVal;

  try {
    return std::stoi(val);
  } catch (...) {
    return defaultVal;
  }
}

double Config::getEnvDouble(const char *name, double defaultVal) {
  const char *val = std::getenv(name);
  if (!val)
    return defaultVal;

  try {
    return std::stod(val);
  } catch (...) {
    return defaultVal;
  }
}

bool Config::getEnvBool(const char *name, bool defaultVal) {
  const char *val = std::getenv(name);
  if (!val)
    return defaultVal;

  std::string s(val);
  return (s == "true" || s == "1" || s == "yes" || s == "on");
}

std::vector<std::string> Config::parseCommaSeparated(const std::string &input) {
  std::vector<std::string> result;
  if (input.empty())
    return result;

  std::stringstream ss(input);
  std::string item;

  while (std::getline(ss, item, ',')) {
    // Trim whitespace
    size_t start = item.find_first_not_of(" \t");
    size_t end = item.find_last_not_of(" \t");
    if (start != std::string::npos) {
      result.push_back(item.substr(start, end - start + 1));
    }
  }

  return result;
}

} // namespace vertex
