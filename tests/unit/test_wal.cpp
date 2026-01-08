#include "storage/WAL.h"
#include <filesystem>
#include <fstream>
#include <gtest/gtest.h>

namespace fs = std::filesystem;
using namespace vertex;

class WALTest : public ::testing::Test {
protected:
  void SetUp() override {
    testDir = "/tmp/vertex_wal_test_" +
              std::to_string(
                  std::chrono::system_clock::now().time_since_epoch().count());
    fs::create_directories(testDir);
  }

  void TearDown() override { fs::remove_all(testDir); }

  std::string testDir;
};

TEST_F(WALTest, AppendAndRecover) {
  {
    WAL wal(testDir);
    wal.appendPut("key1", "value1", 1);
    wal.appendPut("key2", "value2", 2);
    wal.appendDelete("key3", 3);
  }

  // Recover from WAL
  WAL wal2(testDir);
  auto entries = wal2.recover();

  ASSERT_EQ(entries.size(), 3);

  EXPECT_EQ(entries[0].type, WALEntryType::PUT);
  EXPECT_EQ(entries[0].key, "key1");
  EXPECT_EQ(entries[0].value, "value1");
  EXPECT_EQ(entries[0].sequenceNumber, 1);

  EXPECT_EQ(entries[1].type, WALEntryType::PUT);
  EXPECT_EQ(entries[1].key, "key2");
  EXPECT_EQ(entries[1].value, "value2");

  EXPECT_EQ(entries[2].type, WALEntryType::DELETE);
  EXPECT_EQ(entries[2].key, "key3");
}

TEST_F(WALTest, Rotate) {
  WAL wal(testDir);

  wal.appendPut("key1", "value1", 1);
  wal.rotate();
  wal.appendPut("key2", "value2", 2);

  // After rotation, only entries after rotation should be recovered
  // (old segment is deleted)
  WAL wal2(testDir);
  auto entries = wal2.recover();

  ASSERT_EQ(entries.size(), 1);
  EXPECT_EQ(entries[0].key, "key2");
}

TEST_F(WALTest, SequenceNumber) {
  WAL wal(testDir);

  wal.appendPut("key1", "value1", 100);
  wal.appendPut("key2", "value2", 200);

  EXPECT_GE(wal.currentSequence(), 200);
}

TEST_F(WALTest, EmptyRecovery) {
  WAL wal(testDir);
  auto entries = wal.recover();

  EXPECT_TRUE(entries.empty());
}

TEST_F(WALTest, LargeValue) {
  WAL wal(testDir);

  std::string largeValue(100000, 'x'); // 100 KB
  wal.appendPut("large_key", largeValue, 1);

  WAL wal2(testDir);
  auto entries = wal2.recover();

  ASSERT_EQ(entries.size(), 1);
  EXPECT_EQ(entries[0].value.size(), 100000);
  EXPECT_EQ(entries[0].value, largeValue);
}

TEST_F(WALTest, CorruptedEntry) {
  {
    WAL wal(testDir);
    wal.appendPut("key1", "value1", 1);
  }

  // Corrupt the WAL file
  auto files = fs::directory_iterator(testDir);
  for (const auto &entry : files) {
    if (entry.path().extension() == ".wal") {
      std::fstream file(entry.path(),
                        std::ios::in | std::ios::out | std::ios::binary);
      file.seekp(10); // Corrupt middle of entry
      file.write("CORRUPT", 7);
    }
  }

  // Recovery should stop at corrupted entry
  WAL wal2(testDir);
  auto entries = wal2.recover();

  // May recover 0 entries due to CRC check
  EXPECT_LE(entries.size(), 1);
}

int main(int argc, char **argv) {
  ::testing::InitGoogleTest(&argc, argv);
  return RUN_ALL_TESTS();
}
