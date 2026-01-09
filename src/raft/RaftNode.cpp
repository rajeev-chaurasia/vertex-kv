#include "raft/RaftNode.h"
#include "config/Config.h"
#include "util/Logger.h"
#include <fstream>

namespace vertex {

RaftNode::RaftNode(uint32_t nodeId, const std::vector<uint32_t> &peerIds)
    : nodeId_(nodeId), peerIds_(peerIds) {
  election_ = std::make_unique<Election>(nodeId, peerIds);
  replication_ = std::make_unique<Replication>(nodeId, peerIds);

  // Configure timeouts from config
  auto &config = Config::instance();
  election_->setTimeoutRange(config.electionTimeoutMinMs(),
                             config.electionTimeoutMaxMs());
}

RaftNode::~RaftNode() { stop(); }

void RaftNode::start() {
  if (running_.exchange(true))
    return;

  LOG_INFO << "Starting Raft node " << nodeId_;

  // Start background threads
  electionThread_ = std::thread(&RaftNode::electionLoop, this);
  applyThread_ = std::thread(&RaftNode::applyLoop, this);
}

void RaftNode::stop() {
  if (!running_.exchange(false))
    return;

  LOG_INFO << "Stopping Raft node " << nodeId_;

  commitCond_.notify_all();

  if (electionThread_.joinable())
    electionThread_.join();
  if (heartbeatThread_.joinable())
    heartbeatThread_.join();
  if (applyThread_.joinable())
    applyThread_.join();
}

void RaftNode::becomeFollower(uint64_t term) {
  std::lock_guard<std::mutex> lock(mutex_);

  if (term > currentTerm_) {
    currentTerm_ = term;
    votedFor_.reset();
  }

  state_ = RaftState::FOLLOWER;
  election_->resetTimer();

  // Stop heartbeat thread if running
  if (heartbeatThread_.joinable()) {
    heartbeatThread_.join();
  }

  LOG_INFO << "Node " << nodeId_ << " became follower for term "
           << currentTerm_.load();
}

void RaftNode::becomeCandidate() {
  std::lock_guard<std::mutex> lock(mutex_);

  currentTerm_++;
  state_ = RaftState::CANDIDATE;
  votedFor_ = nodeId_;
  leaderId_.reset();
  election_->resetTimer();

  LOG_INFO << "Node " << nodeId_ << " became candidate for term "
           << currentTerm_.load();
}

void RaftNode::becomeLeader() {
  {
    std::lock_guard<std::mutex> lock(mutex_);

    state_ = RaftState::LEADER;
    leaderId_ = nodeId_;

    // Initialize leader-specific state
    replication_->initializeLeaderState(log_.lastIndex());
  }

  LOG_INFO << "Node " << nodeId_ << " became LEADER for term "
           << currentTerm_.load();

  // Start heartbeat thread
  heartbeatThread_ = std::thread(&RaftNode::heartbeatLoop, this);
}

void RaftNode::electionLoop() {
  while (running_) {
    auto timeout = election_->timeUntilTimeout();

    if (timeout.count() > 0) {
      std::this_thread::sleep_for(std::chrono::milliseconds(10));
      continue;
    }

    // Timeout elapsed
    if (state_ == RaftState::LEADER) {
      // Leaders don't need to trigger elections
      election_->resetTimer();
      continue;
    }

    // Start election
    becomeCandidate();

    uint64_t term = currentTerm_;
    uint64_t lastLogIndex = log_.lastIndex();
    uint64_t lastLogTerm = log_.lastTerm();

    // Request votes from peers
    auto voteCallback = [this, term](uint32_t peerId, uint64_t electionTerm,
                                     uint64_t lastIdx,
                                     uint64_t lastTerm) -> bool {
      if (!requestVoteRPC_)
        return false;

      uint64_t responseTerm = 0;
      bool granted = false;

      bool ok = requestVoteRPC_(peerId, electionTerm, nodeId_, lastIdx,
                                lastTerm, responseTerm, granted);

      if (ok && responseTerm > currentTerm_) {
        becomeFollower(responseTerm);
        return false;
      }

      return ok && granted;
    };

    bool won =
        election_->startElection(term, lastLogIndex, lastLogTerm, voteCallback);

    if (won && state_ == RaftState::CANDIDATE && currentTerm_ == term) {
      becomeLeader();
    }
  }
}

void RaftNode::heartbeatLoop() {
  auto &config = Config::instance();
  auto heartbeatInterval = std::chrono::milliseconds(config.heartbeatMs());

  while (running_ && state_ == RaftState::LEADER) {
    // Send heartbeats
    uint64_t term = currentTerm_;
    uint64_t commit = commitIndex_;

    auto sendCallback = [this, term](uint32_t peerId, uint64_t t,
                                     uint64_t prevIdx, uint64_t prevTerm,
                                     const std::vector<RaftLogEntry> &entries,
                                     uint64_t leaderCommit,
                                     uint64_t &matchIdx) -> bool {
      if (!appendEntriesRPC_)
        return false;

      uint64_t responseTerm = 0;
      bool success = false;

      bool ok =
          appendEntriesRPC_(peerId, t, nodeId_, prevIdx, prevTerm, entries,
                            leaderCommit, responseTerm, success, matchIdx);

      if (ok && responseTerm > currentTerm_) {
        becomeFollower(responseTerm);
        return false;
      }

      return ok && success;
    };

    // If there are entries to replicate, send them
    if (log_.lastIndex() > commitIndex_) {
      uint64_t newCommit =
          replication_->replicateToAll(log_, term, commit, sendCallback);

      if (newCommit > commitIndex_) {
        commitIndex_ = newCommit;
        commitCond_.notify_all();
      }
    } else {
      // Just send heartbeats
      replication_->sendHeartbeats(term, commit, log_, sendCallback);
    }

    std::this_thread::sleep_for(heartbeatInterval);
  }
}

void RaftNode::applyLoop() {
  while (running_) {
    std::unique_lock<std::mutex> lock(mutex_);

    commitCond_.wait_for(lock, std::chrono::milliseconds(100), [this] {
      return !running_ || lastApplied_ < commitIndex_;
    });

    if (!running_)
      break;

    applyCommittedEntries();
  }
}

void RaftNode::applyCommittedEntries() {
  while (lastApplied_ < commitIndex_) {
    uint64_t idx = lastApplied_ + 1;
    auto entry = log_.getEntry(idx);

    if (!entry.has_value()) {
      LOG_ERROR << "Missing log entry at index " << idx;
      break;
    }

    if (applyCallback_) {
      applyCallback_(idx, entry->command);
    }

    lastApplied_ = idx;
    LOG_DEBUG << "Applied entry at index " << idx;
  }
}

ProposeResult RaftNode::propose(const std::string &command) {
  ProposeResult result;

  if (state_ != RaftState::LEADER) {
    result.success = false;
    result.error = "Not leader";
    if (leaderId_.has_value()) {
      result.error += ", leader is node " + std::to_string(leaderId_.value());
    }
    return result;
  }

  std::lock_guard<std::mutex> lock(mutex_);

  uint64_t term = currentTerm_;
  uint64_t index = log_.append(term, command);

  result.success = true;
  result.index = index;
  result.term = term;

  LOG_DEBUG << "Proposed command at index " << index << " term " << term;

  return result;
}

void RaftNode::handleRequestVote(uint64_t term, uint32_t candidateId,
                                 uint64_t lastLogIndex, uint64_t lastLogTerm,
                                 uint64_t &responseTerm, bool &voteGranted) {
  std::lock_guard<std::mutex> lock(mutex_);

  // If term > currentTerm, step down
  if (term > currentTerm_) {
    currentTerm_ = term;
    state_ = RaftState::FOLLOWER;
    votedFor_.reset();
  }

  responseTerm = currentTerm_;

  // Check if candidate's log is at least as up-to-date as ours
  // isAtLeastAsUpToDate returns true if OUR log is at least as up-to-date as
  // candidate's So if true, our log is better/equal -> we should NOT grant vote
  // based on this
  bool ourLogIsBetter = log_.isAtLeastAsUpToDate(lastLogTerm, lastLogIndex);

  auto [granted, newTerm] =
      election_->handleVoteRequest(term, candidateId, lastLogIndex, lastLogTerm,
                                   currentTerm_, votedFor_, ourLogIsBetter);

  voteGranted = granted;

  if (granted) {
    LOG_INFO << "Granted vote to node " << candidateId << " for term " << term;
    election_->resetTimer();
  }
}

void RaftNode::handleAppendEntries(uint64_t term, uint32_t leaderId,
                                   uint64_t prevLogIndex, uint64_t prevLogTerm,
                                   const std::vector<RaftLogEntry> &entries,
                                   uint64_t leaderCommit,
                                   uint64_t &responseTerm, bool &success,
                                   uint64_t &matchIndex) {
  std::lock_guard<std::mutex> lock(mutex_);

  responseTerm = currentTerm_;
  success = false;
  matchIndex = 0;

  // Rule 1: Reply false if term < currentTerm
  if (term < currentTerm_) {
    return;
  }

  // Valid leader - reset election timer and update state
  election_->resetTimer();

  if (term > currentTerm_ || state_ != RaftState::FOLLOWER) {
    currentTerm_ = term;
    state_ = RaftState::FOLLOWER;
    votedFor_.reset();
  }

  leaderId_ = leaderId;
  responseTerm = currentTerm_;

  // Rule 2: Check log consistency at prevLogIndex
  if (prevLogIndex > 0) {
    uint64_t localTerm = log_.getTerm(prevLogIndex);
    if (localTerm != prevLogTerm) {
      // Log inconsistency
      LOG_DEBUG << "Log inconsistency at index " << prevLogIndex
                << ": expected term " << prevLogTerm << ", got " << localTerm;
      return;
    }
  }

  // Rule 3 & 4: Append new entries (handled by appendEntries)
  if (!entries.empty()) {
    log_.appendEntries(entries);
  }

  // Rule 5: Update commit index
  if (leaderCommit > commitIndex_) {
    uint64_t lastNew = entries.empty() ? prevLogIndex : entries.back().index;
    commitIndex_ = std::min(leaderCommit, lastNew);
    commitCond_.notify_all();
  }

  success = true;
  matchIndex = log_.lastIndex();
}

void RaftNode::persistState(const std::string &path) {
  std::ofstream file(path, std::ios::binary | std::ios::trunc);
  if (!file.is_open()) {
    LOG_ERROR << "Failed to persist state to " << path;
    return;
  }

  uint64_t term = currentTerm_;
  file.write(reinterpret_cast<const char *>(&term), 8);

  uint32_t voted = votedFor_.value_or(UINT32_MAX);
  file.write(reinterpret_cast<const char *>(&voted), 4);

  file.close();

  // Also persist log
  log_.persist(path + ".log");
}

void RaftNode::loadState(const std::string &path) {
  std::ifstream file(path, std::ios::binary);
  if (!file.is_open()) {
    LOG_DEBUG << "No existing state file, starting fresh";
    return;
  }

  uint64_t term = 0;
  file.read(reinterpret_cast<char *>(&term), 8);
  currentTerm_ = term;

  uint32_t voted = 0;
  file.read(reinterpret_cast<char *>(&voted), 4);
  if (voted != UINT32_MAX) {
    votedFor_ = voted;
  }

  file.close();

  // Load log
  log_.loadFrom(path + ".log");

  LOG_INFO << "Loaded state: term=" << currentTerm_.load() << ", votedFor="
           << (votedFor_.has_value() ? std::to_string(votedFor_.value())
                                     : "none");
}

} // namespace vertex
