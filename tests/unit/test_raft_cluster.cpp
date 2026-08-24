#include "raft/Command.h"
#include "raft/RaftNode.h"

#include <atomic>
#include <chrono>
#include <filesystem>
#include <gtest/gtest.h>
#include <map>
#include <memory>
#include <mutex>
#include <thread>
#include <vector>

namespace fs = std::filesystem;
using namespace vertex;
using namespace std::chrono_literals;

/**
 * A three-node Raft cluster wired up in-process.
 *
 * The RPC seams are std::function, so the whole cluster runs without gRPC,
 * sockets or containers -- which is exactly what makes leader election and
 * commit behaviour testable at all. Peers can be partitioned by flipping a
 * flag, so failover is deterministic rather than timing-dependent.
 */
class RaftClusterTest : public ::testing::Test {
protected:
  struct Node {
    std::shared_ptr<RaftNode> raft;
    std::vector<std::string> applied;
    std::mutex appliedMutex;
    std::atomic<bool> reachable{true};
  };

  void SetUp() override {
    testDir = "/tmp/vertex_cluster_test_" +
              std::to_string(
                  std::chrono::system_clock::now().time_since_epoch().count());
    fs::create_directories(testDir);

    setenv("VERTEX_ELECTION_TIMEOUT_MIN_MS", "150", 1);
    setenv("VERTEX_ELECTION_TIMEOUT_MAX_MS", "300", 1);
    setenv("VERTEX_HEARTBEAT_MS", "30", 1);

    for (uint32_t id = 1; id <= 3; ++id) {
      nodes_[id] = std::make_unique<Node>();
    }

    for (uint32_t id = 1; id <= 3; ++id) {
      std::vector<uint32_t> peers;
      for (uint32_t p = 1; p <= 3; ++p) {
        if (p != id)
          peers.push_back(p);
      }

      auto node = std::make_shared<RaftNode>(id, peers);
      nodes_[id]->raft = node;

      node->setApplyCallback([this, id](uint64_t, const std::string &cmd) {
        auto parsed = Command::decode(cmd);
        if (!parsed.has_value())
          return;
        std::lock_guard<std::mutex> lock(nodes_[id]->appliedMutex);
        nodes_[id]->applied.push_back(parsed->key);
      });

      node->setRequestVoteRPC([this, id](uint32_t peerId, uint64_t term,
                                         uint32_t candidateId,
                                         uint64_t lastLogIndex,
                                         uint64_t lastLogTerm,
                                         uint64_t &responseTerm,
                                         bool &voteGranted) {
        if (!linkUp(id, peerId))
          return false;
        nodes_[peerId]->raft->handleRequestVote(term, candidateId, lastLogIndex,
                                                lastLogTerm, responseTerm,
                                                voteGranted);
        return true;
      });

      node->setAppendEntriesRPC(
          [this, id](uint32_t peerId, uint64_t term, uint32_t leaderId,
                     uint64_t prevLogIndex, uint64_t prevLogTerm,
                     const std::vector<RaftLogEntry> &entries,
                     uint64_t leaderCommit, uint64_t &responseTerm,
                     bool &success, uint64_t &matchIndex) {
            if (!linkUp(id, peerId))
              return false;
            nodes_[peerId]->raft->handleAppendEntries(
                term, leaderId, prevLogIndex, prevLogTerm, entries,
                leaderCommit, responseTerm, success, matchIndex);
            return true;
          });

      node->loadState(testDir + "/node" + std::to_string(id));
    }

    for (auto &[id, node] : nodes_) {
      node->raft->start();
    }
  }

  void TearDown() override {
    for (auto &[id, node] : nodes_) {
      node->raft->stop();
    }
    nodes_.clear();
    fs::remove_all(testDir);
  }

  bool linkUp(uint32_t from, uint32_t to) const {
    auto f = nodes_.find(from);
    auto t = nodes_.find(to);
    if (f == nodes_.end() || t == nodes_.end())
      return false;
    return f->second->reachable.load() && t->second->reachable.load();
  }

  // Waits for exactly one leader to emerge and returns its id, or 0.
  uint32_t waitForLeader(std::chrono::milliseconds timeout = 5s) {
    auto deadline = std::chrono::steady_clock::now() + timeout;
    while (std::chrono::steady_clock::now() < deadline) {
      uint32_t leader = 0;
      int count = 0;
      for (auto &[id, node] : nodes_) {
        if (node->reachable.load() && node->raft->isLeader()) {
          leader = id;
          count++;
        }
      }
      if (count == 1)
        return leader;
      std::this_thread::sleep_for(20ms);
    }
    return 0;
  }

  std::string testDir;
  std::map<uint32_t, std::unique_ptr<Node>> nodes_;
};

TEST_F(RaftClusterTest, ElectsExactlyOneLeader) {
  uint32_t leader = waitForLeader();
  ASSERT_NE(leader, 0u) << "no leader elected";

  int leaders = 0;
  for (auto &[id, node] : nodes_) {
    if (node->raft->isLeader())
      leaders++;
  }
  EXPECT_EQ(leaders, 1) << "split brain: more than one leader";
}

// The core regression test for the commit wait.
//
// waitForCommit() used to sleep 50ms and return true without ever consulting
// the commit index. Here the entry must genuinely reach a majority and be
// applied before the wait returns.
TEST_F(RaftClusterTest, WaitForAppliedReturnsOnlyAfterMajorityApplies) {
  uint32_t leaderId = waitForLeader();
  ASSERT_NE(leaderId, 0u);

  auto &leader = nodes_[leaderId]->raft;

  auto result = leader->propose(Command::put("alpha", "1").encode());
  ASSERT_TRUE(result.success);

  ASSERT_TRUE(leader->waitForApplied(result.index, result.term, 5s))
      << "entry was never applied";

  // The leader has applied it...
  {
    std::lock_guard<std::mutex> lock(nodes_[leaderId]->appliedMutex);
    EXPECT_EQ(nodes_[leaderId]->applied.size(), 1u);
    EXPECT_EQ(nodes_[leaderId]->applied[0], "alpha");
  }

  // ...and the leader considers it committed.
  EXPECT_GE(leader->commitIndex(), result.index);

  // Commitment means a majority holds the entry in its LOG. Followers only
  // learn the advanced commit index on the next heartbeat, so asserting on
  // their commitIndex here would be checking the wrong property.
  int replicasWithEntry = 0;
  for (auto &[id, node] : nodes_) {
    if (node->raft->logLastIndex() >= result.index &&
        node->raft->logTermAt(result.index) == result.term) {
      replicasWithEntry++;
    }
  }
  EXPECT_GE(replicasWithEntry, 2)
      << "entry was acknowledged without reaching a majority of logs";
}

TEST_F(RaftClusterTest, CommittedEntriesReachEveryFollower) {
  uint32_t leaderId = waitForLeader();
  ASSERT_NE(leaderId, 0u);

  auto &leader = nodes_[leaderId]->raft;

  for (int i = 0; i < 5; ++i) {
    auto result =
        leader->propose(Command::put("k" + std::to_string(i), "v").encode());
    ASSERT_TRUE(result.success);
    ASSERT_TRUE(leader->waitForApplied(result.index, result.term, 5s));
  }

  // Followers apply asynchronously; give the heartbeats a moment to carry the
  // commit index across.
  auto deadline = std::chrono::steady_clock::now() + 5s;
  while (std::chrono::steady_clock::now() < deadline) {
    bool allCaughtUp = true;
    for (auto &[id, node] : nodes_) {
      std::lock_guard<std::mutex> lock(node->appliedMutex);
      if (node->applied.size() < 5)
        allCaughtUp = false;
    }
    if (allCaughtUp)
      break;
    std::this_thread::sleep_for(20ms);
  }

  for (auto &[id, node] : nodes_) {
    std::lock_guard<std::mutex> lock(node->appliedMutex);
    EXPECT_EQ(node->applied.size(), 5u)
        << "node " << id << " did not apply every committed entry";
  }
}

// Every node must apply a given index exactly once. The old code had the
// leader write to storage directly in addition to the apply callback, so each
// leader write landed twice.
TEST_F(RaftClusterTest, EntriesAreAppliedExactlyOnce) {
  uint32_t leaderId = waitForLeader();
  ASSERT_NE(leaderId, 0u);

  auto &leader = nodes_[leaderId]->raft;

  const int kWrites = 10;
  for (int i = 0; i < kWrites; ++i) {
    auto result =
        leader->propose(Command::put("key" + std::to_string(i), "v").encode());
    ASSERT_TRUE(result.success);
    ASSERT_TRUE(leader->waitForApplied(result.index, result.term, 5s));
  }

  std::lock_guard<std::mutex> lock(nodes_[leaderId]->appliedMutex);
  EXPECT_EQ(nodes_[leaderId]->applied.size(), static_cast<size_t>(kWrites))
      << "leader applied entries more than once";
}

TEST_F(RaftClusterTest, ClusterReelectsAfterLeaderIsPartitioned) {
  uint32_t oldLeader = waitForLeader();
  ASSERT_NE(oldLeader, 0u);

  // Cut the leader off from both peers.
  nodes_[oldLeader]->reachable.store(false);

  uint32_t newLeader = waitForLeader(10s);
  ASSERT_NE(newLeader, 0u) << "surviving nodes failed to elect a new leader";
  EXPECT_NE(newLeader, oldLeader);

  // The new leader can still make progress with the remaining majority.
  auto &leader = nodes_[newLeader]->raft;
  auto result = leader->propose(Command::put("after_failover", "1").encode());
  ASSERT_TRUE(result.success);
  EXPECT_TRUE(leader->waitForApplied(result.index, result.term, 5s))
      << "new leader could not commit with a majority";
}

// A partitioned leader cannot commit, so a write proposed to it must NOT be
// acknowledged. This is precisely the case the old sleep-and-return-true made
// indistinguishable from success.
TEST_F(RaftClusterTest, PartitionedLeaderDoesNotAcknowledgeWrites) {
  uint32_t leaderId = waitForLeader();
  ASSERT_NE(leaderId, 0u);

  nodes_[leaderId]->reachable.store(false);

  auto &leader = nodes_[leaderId]->raft;
  auto result = leader->propose(Command::put("doomed", "1").encode());

  if (result.success) {
    EXPECT_FALSE(leader->waitForApplied(result.index, result.term, 1500ms))
        << "a partitioned leader acknowledged a write it could not commit";
  }
}

TEST_F(RaftClusterTest, LeadershipConfirmationFailsWhenPartitioned) {
  uint32_t leaderId = waitForLeader();
  ASSERT_NE(leaderId, 0u);

  EXPECT_TRUE(nodes_[leaderId]->raft->confirmLeadership(1s))
      << "a healthy leader could not confirm its quorum";

  nodes_[leaderId]->reachable.store(false);

  EXPECT_FALSE(nodes_[leaderId]->raft->confirmLeadership(500ms))
      << "a partitioned leader confirmed leadership it no longer holds";
}

// becomeFollower() used to join the heartbeat thread from inside that same
// thread, and becomeLeader() assigned over a still-joinable std::thread. Both
// are fatal. Repeated leadership churn exercises those transitions.
TEST_F(RaftClusterTest, RepeatedLeadershipChurnDoesNotCrash) {
  for (int round = 0; round < 3; ++round) {
    uint32_t leaderId = waitForLeader(10s);
    ASSERT_NE(leaderId, 0u) << "no leader in round " << round;

    nodes_[leaderId]->reachable.store(false);
    std::this_thread::sleep_for(400ms);
    nodes_[leaderId]->reachable.store(true);
    std::this_thread::sleep_for(200ms);
  }

  EXPECT_NE(waitForLeader(10s), 0u) << "cluster did not stabilise";
}

int main(int argc, char **argv) {
  ::testing::InitGoogleTest(&argc, argv);
  return RUN_ALL_TESTS();
}
