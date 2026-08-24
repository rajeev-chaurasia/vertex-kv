#pragma once

#include "raft/Election.h"
#include "raft/RaftLog.h"
#include "raft/Replication.h"
#include <atomic>
#include <condition_variable>
#include <cstdint>
#include <functional>
#include <mutex>
#include <optional>
#include <string>
#include <thread>
#include <vector>

namespace vertex {

enum class RaftState { FOLLOWER, CANDIDATE, LEADER };

/**
 * Result of proposing a command to the Raft cluster.
 */
struct ProposeResult {
  bool success;
  uint64_t index;    // Log index where command was placed
  uint64_t term;     // Term when command was proposed
  std::string error; // Error message if failed
};

/**
 * Core Raft consensus state machine.
 *
 * Implements the Raft algorithm for distributed consensus:
 * - Leader election with randomized timeouts
 * - Log replication with consistency checks
 * - Safety guarantees through term and log matching
 */
class RaftNode {
public:
  // Callback types for RPC communication
  using RequestVoteRPC =
      std::function<bool(uint32_t peerId, uint64_t term, uint32_t candidateId,
                         uint64_t lastLogIndex, uint64_t lastLogTerm,
                         uint64_t &responseTerm, bool &voteGranted)>;

  using AppendEntriesRPC = std::function<bool(
      uint32_t peerId, uint64_t term, uint32_t leaderId, uint64_t prevLogIndex,
      uint64_t prevLogTerm, const std::vector<RaftLogEntry> &entries,
      uint64_t leaderCommit, uint64_t &responseTerm, bool &success,
      uint64_t &matchIndex)>;

  using ApplyCallback =
      std::function<void(uint64_t index, const std::string &command)>;

  RaftNode(uint32_t nodeId, const std::vector<uint32_t> &peerIds);
  ~RaftNode();

  // Set RPC callbacks (must be called before start)
  void setRequestVoteRPC(RequestVoteRPC rpc) {
    requestVoteRPC_ = std::move(rpc);
  }
  void setAppendEntriesRPC(AppendEntriesRPC rpc) {
    appendEntriesRPC_ = std::move(rpc);
  }
  void setApplyCallback(ApplyCallback callback) {
    applyCallback_ = std::move(callback);
  }

  // Start the Raft node (begins election timer)
  void start();
  void stop();

  // State queries
  RaftState state() const { return state_; }
  uint64_t currentTerm() const { return currentTerm_; }
  uint32_t nodeId() const { return nodeId_; }
  std::optional<uint32_t> leaderId() const { return leaderId_; }
  bool isLeader() const { return state_ == RaftState::LEADER; }

  // Client interface (for proposing commands)
  ProposeResult propose(const std::string &command);

  // RPC handlers (called by gRPC service)
  void handleRequestVote(uint64_t term, uint32_t candidateId,
                         uint64_t lastLogIndex, uint64_t lastLogTerm,
                         uint64_t &responseTerm, bool &voteGranted);

  void handleAppendEntries(uint64_t term, uint32_t leaderId,
                           uint64_t prevLogIndex, uint64_t prevLogTerm,
                           const std::vector<RaftLogEntry> &entries,
                           uint64_t leaderCommit, uint64_t &responseTerm,
                           bool &success, uint64_t &matchIndex);

  // Persistence. loadState() also binds the log to its file, after which every
  // term change, vote and log append is made durable before it is acted on.
  void persistState(const std::string &path);
  void loadState(const std::string &path);

private:
  // State transitions
  void becomeFollower(uint64_t term);
  void becomeCandidate();
  void becomeLeader();

  // Main loop threads
  void electionLoop();
  void heartbeatLoop();
  void applyLoop();

  // Apply committed entries to state machine
  void applyCommittedEntries();

  // Write currentTerm/votedFor to stable media. Caller must hold mutex_.
  void persistHardStateLocked();

  // Configuration
  uint32_t nodeId_;
  std::vector<uint32_t> peerIds_;
  std::string statePath_;

  // Persistent state
  std::atomic<uint64_t> currentTerm_{0};
  std::optional<uint32_t> votedFor_;
  RaftLog log_;

  // Volatile state
  std::atomic<RaftState> state_{RaftState::FOLLOWER};
  std::optional<uint32_t> leaderId_;
  uint64_t commitIndex_ = 0;
  uint64_t lastApplied_ = 0;

  // Sub-components
  std::unique_ptr<Election> election_;
  std::unique_ptr<Replication> replication_;

  // RPC callbacks
  RequestVoteRPC requestVoteRPC_;
  AppendEntriesRPC appendEntriesRPC_;
  ApplyCallback applyCallback_;

  // Thread management
  std::atomic<bool> running_{false};
  std::thread electionThread_;
  std::thread heartbeatThread_;
  std::thread applyThread_;

  // Synchronization
  mutable std::mutex mutex_;
  std::condition_variable commitCond_;
};

} // namespace vertex
