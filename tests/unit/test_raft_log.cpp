#include "raft/RaftLog.h"
#include <gtest/gtest.h>

using namespace vertex;

class RaftLogTest : public ::testing::Test {
protected:
  void SetUp() override { log = std::make_unique<RaftLog>(); }

  std::unique_ptr<RaftLog> log;
};

TEST_F(RaftLogTest, AppendAndGet) {
  uint64_t idx1 = log->append(1, "cmd1");
  uint64_t idx2 = log->append(1, "cmd2");
  uint64_t idx3 = log->append(2, "cmd3");

  EXPECT_EQ(idx1, 1);
  EXPECT_EQ(idx2, 2);
  EXPECT_EQ(idx3, 3);

  auto entry1 = log->getEntry(1);
  ASSERT_TRUE(entry1.has_value());
  EXPECT_EQ(entry1->term, 1);
  EXPECT_EQ(entry1->command, "cmd1");

  auto entry3 = log->getEntry(3);
  ASSERT_TRUE(entry3.has_value());
  EXPECT_EQ(entry3->term, 2);
}

TEST_F(RaftLogTest, LastIndexAndTerm) {
  EXPECT_EQ(log->lastIndex(), 0);
  EXPECT_EQ(log->lastTerm(), 0);

  log->append(1, "cmd1");
  EXPECT_EQ(log->lastIndex(), 1);
  EXPECT_EQ(log->lastTerm(), 1);

  log->append(2, "cmd2");
  EXPECT_EQ(log->lastIndex(), 2);
  EXPECT_EQ(log->lastTerm(), 2);
}

TEST_F(RaftLogTest, GetEntriesFrom) {
  log->append(1, "cmd1");
  log->append(1, "cmd2");
  log->append(2, "cmd3");
  log->append(2, "cmd4");

  auto entries = log->getEntriesFrom(2);

  ASSERT_EQ(entries.size(), 3);
  EXPECT_EQ(entries[0].index, 2);
  EXPECT_EQ(entries[1].index, 3);
  EXPECT_EQ(entries[2].index, 4);
}

TEST_F(RaftLogTest, TruncateFrom) {
  log->append(1, "cmd1");
  log->append(1, "cmd2");
  log->append(2, "cmd3");
  log->append(2, "cmd4");

  log->truncateFrom(3);

  EXPECT_EQ(log->lastIndex(), 2);
  EXPECT_FALSE(log->getEntry(3).has_value());
  EXPECT_FALSE(log->getEntry(4).has_value());
}

TEST_F(RaftLogTest, AppendEntries) {
  log->append(1, "cmd1");

  std::vector<RaftLogEntry> entries;
  entries.push_back(RaftLogEntry(1, 2, "cmd2"));
  entries.push_back(RaftLogEntry(2, 3, "cmd3"));

  log->appendEntries(entries);

  EXPECT_EQ(log->lastIndex(), 3);

  auto entry2 = log->getEntry(2);
  ASSERT_TRUE(entry2.has_value());
  EXPECT_EQ(entry2->command, "cmd2");
}

TEST_F(RaftLogTest, AppendEntriesConflict) {
  log->append(1, "cmd1");
  log->append(1, "cmd2");
  log->append(1, "cmd3"); // This will conflict

  // Leader sends entries with different term at index 3
  std::vector<RaftLogEntry> entries;
  entries.push_back(RaftLogEntry(2, 3, "new_cmd3")); // Different term
  entries.push_back(RaftLogEntry(2, 4, "cmd4"));

  log->appendEntries(entries);

  // Entry at index 3 should be replaced
  auto entry3 = log->getEntry(3);
  ASSERT_TRUE(entry3.has_value());
  EXPECT_EQ(entry3->term, 2);
  EXPECT_EQ(entry3->command, "new_cmd3");

  EXPECT_EQ(log->lastIndex(), 4);
}

TEST_F(RaftLogTest, IsAtLeastAsUpToDate) {
  log->append(1, "cmd1");
  log->append(2, "cmd2");

  // Our log: term 2, index 2

  // Candidate with older term
  EXPECT_TRUE(log->isAtLeastAsUpToDate(1, 3));

  // Candidate with same term but shorter log
  EXPECT_TRUE(log->isAtLeastAsUpToDate(2, 1));

  // Candidate with newer term
  EXPECT_FALSE(log->isAtLeastAsUpToDate(3, 1));

  // Candidate with same term and longer log
  EXPECT_FALSE(log->isAtLeastAsUpToDate(2, 3));
}

TEST_F(RaftLogTest, GetTerm) {
  log->append(1, "cmd1");
  log->append(2, "cmd2");
  log->append(2, "cmd3");

  EXPECT_EQ(log->getTerm(0), 0);
  EXPECT_EQ(log->getTerm(1), 1);
  EXPECT_EQ(log->getTerm(2), 2);
  EXPECT_EQ(log->getTerm(3), 2);
  EXPECT_EQ(log->getTerm(100), 0); // Non-existent
}

int main(int argc, char **argv) {
  ::testing::InitGoogleTest(&argc, argv);
  return RUN_ALL_TESTS();
}
