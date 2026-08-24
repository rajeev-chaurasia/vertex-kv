#pragma once

#include <atomic>
#include <chrono>
#include <cstdint>
#include <functional>
#include <optional>
#include <mutex>
#include <random>
#include <string>
#include <vector>

namespace vertex {

/**
 * Manages leader election for Raft consensus.
 *
 * Handles timeouts, vote requests, and state transitions during elections.
 * The election timeout is randomized to reduce split-brain scenarios.
 */
class Election {
public:
  using VoteCallback =
      std::function<bool(uint32_t peerId, uint64_t term, uint64_t lastLogIndex,
                         uint64_t lastLogTerm)>;

  Election(uint32_t nodeId, const std::vector<uint32_t> &peerIds);

  // Reset election timer (called when receiving valid heartbeat)
  void resetTimer();

  // Check if election timeout has elapsed
  bool isTimeoutElapsed() const;

  // Get time until next timeout (for scheduling)
  std::chrono::milliseconds timeUntilTimeout() const;

  // Start a new election
  // Returns true if we won, false if election failed or timed out
  bool startElection(uint64_t newTerm, uint64_t lastLogIndex,
                     uint64_t lastLogTerm, const VoteCallback &requestVote);

  // Handle incoming vote request
  // Returns {voteGranted, currentTerm}
  std::pair<bool, uint64_t>
  handleVoteRequest(uint64_t candidateTerm, uint32_t candidateId,
                    uint64_t candidateLastLogIndex,
                    uint64_t candidateLastLogTerm, uint64_t currentTerm,
                    std::optional<uint32_t> &votedFor, bool myLogIsAsUpToDate);

  // Record that we voted for ourselves this term
  void votedForSelf() { votesReceived_ = 1; }

  // Record a vote received
  void recordVote(bool granted);

  // Check if we have won the election
  bool hasWonElection() const;

  // Reset votes for a new election
  void resetVotes();

  // Configuration
  void setTimeoutRange(int minMs, int maxMs);

private:
  // Caller must hold mutex_.
  std::chrono::milliseconds randomizeTimeoutLocked();

  uint32_t nodeId_;
  std::vector<uint32_t> peerIds_;

  /**
   * Guards the timer state and the RNG.
   *
   * resetTimer() is reached from at least three threads -- the election loop,
   * the heartbeat thread (via becomeFollower) and any RPC handler thread
   * granting a vote or accepting a leader -- while timeUntilTimeout() reads it
   * concurrently. std::mt19937 in particular is not merely torn by concurrent
   * use, its internal state is corrupted. ThreadSanitizer reports this on the
   * three-node cluster test.
   */
  mutable std::mutex mutex_;

  // Timer state
  std::chrono::steady_clock::time_point lastReset_;
  std::chrono::milliseconds currentTimeout_;

  // Election state
  std::atomic<int> votesReceived_{0};
  int votesNeeded_;

  // Timeout configuration
  int minTimeoutMs_ = 150;
  int maxTimeoutMs_ = 300;

  // Random number generation
  std::mt19937 rng_;
};

} // namespace vertex
