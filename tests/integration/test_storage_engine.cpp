#include "storage/StorageEngine.h"
#include <filesystem>
#include <gtest/gtest.h>
#include <thread>

namespace fs = std::filesystem;
using namespace vertex;

class StorageEngineTest : public ::testing::Test {
protected:
  void SetUp() override {
    // Create unique test directories
    auto timestamp =
        std::chrono::system_clock::now().time_since_epoch().count();
    dataDir = "vertex_test_data_" + std::to_string(timestamp);
    walDir = "vertex_test_wal_" + std::to_string(timestamp);

    fs::create_directories(dataDir);
    fs::create_directories(walDir);

    // Set environment variables for config
    setenv("VERTEX_DATA_DIR", dataDir.c_str(), 1);
    setenv("VERTEX_WAL_DIR", walDir.c_str(), 1);
    setenv("VERTEX_MEMTABLE_SIZE_MB", "1", 1);       // 1 MB for testing
    setenv("VERTEX_COMPACTION_ENABLED", "false", 1); // Disable for tests
  }

  void TearDown() override {
    fs::remove_all(dataDir);
    fs::remove_all(walDir);
  }

  std::string dataDir;
  std::string walDir;
};

TEST_F(StorageEngineTest, BasicPutGet) {
  StorageEngine engine(dataDir, walDir);

  engine.put("key1", "value1");
  engine.put("key2", "value2");

  auto val1 = engine.get("key1");
  ASSERT_TRUE(val1.has_value());
  EXPECT_EQ(val1.value(), "value1");

  auto val2 = engine.get("key2");
  ASSERT_TRUE(val2.has_value());
  EXPECT_EQ(val2.value(), "value2");
}

TEST_F(StorageEngineTest, UpdateKey) {
  StorageEngine engine(dataDir, walDir);

  engine.put("key", "value1");
  engine.put("key", "value2");

  auto val = engine.get("key");
  ASSERT_TRUE(val.has_value());
  EXPECT_EQ(val.value(), "value2");
}

TEST_F(StorageEngineTest, DeleteKey) {
  StorageEngine engine(dataDir, walDir);

  engine.put("key", "value");
  EXPECT_TRUE(engine.get("key").has_value());

  engine.remove("key");
  EXPECT_FALSE(engine.get("key").has_value());
}

TEST_F(StorageEngineTest, NonExistentKey) {
  StorageEngine engine(dataDir, walDir);

  auto val = engine.get("nonexistent");
  EXPECT_FALSE(val.has_value());
}

TEST_F(StorageEngineTest, Scan) {
  StorageEngine engine(dataDir, walDir);

  engine.put("a", "1");
  engine.put("b", "2");
  engine.put("c", "3");
  engine.put("d", "4");

  auto results = engine.scan("b", "d");

  ASSERT_EQ(results.size(), 2);
  EXPECT_EQ(results[0].first, "b");
  EXPECT_EQ(results[0].second, "2");
  EXPECT_EQ(results[1].first, "c");
  EXPECT_EQ(results[1].second, "3");
}

TEST_F(StorageEngineTest, FlushAndRecover) {
  {
    StorageEngine engine(dataDir, walDir);
    engine.put("key1", "value1");
    engine.put("key2", "value2");
    engine.flush(); // Force flush to SSTable
  }

  // Reopen and verify data persisted
  StorageEngine engine2(dataDir, walDir);

  auto val1 = engine2.get("key1");
  ASSERT_TRUE(val1.has_value());
  EXPECT_EQ(val1.value(), "value1");

  auto val2 = engine2.get("key2");
  ASSERT_TRUE(val2.has_value());
  EXPECT_EQ(val2.value(), "value2");
}

TEST_F(StorageEngineTest, WALRecovery) {
  {
    StorageEngine engine(dataDir, walDir);
    engine.put("key", "value");
    // Don't flush - data only in WAL
  }

  // Reopen - should recover from WAL
  StorageEngine engine2(dataDir, walDir);

  auto val = engine2.get("key");
  ASSERT_TRUE(val.has_value());
  EXPECT_EQ(val.value(), "value");
}

TEST_F(StorageEngineTest, ConcurrentWrites) {
  StorageEngine engine(dataDir, walDir);

  std::vector<std::thread> threads;
  const int numThreads = 4;
  const int numOps = 100;

  for (int t = 0; t < numThreads; ++t) {
    threads.emplace_back([&engine, t, numOps]() {
      for (int i = 0; i < numOps; ++i) {
        std::string key = "key_" + std::to_string(t) + "_" + std::to_string(i);
        engine.put(key, "value");
      }
    });
  }

  for (auto &t : threads) {
    t.join();
  }

  // Verify all keys written
  for (int t = 0; t < numThreads; ++t) {
    for (int i = 0; i < numOps; ++i) {
      std::string key = "key_" + std::to_string(t) + "_" + std::to_string(i);
      auto val = engine.get(key);
      EXPECT_TRUE(val.has_value()) << "Missing key: " << key;
    }
  }
}

int main(int argc, char **argv) {
  ::testing::InitGoogleTest(&argc, argv);
  return RUN_ALL_TESTS();
}
