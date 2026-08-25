#pragma once

#include "raft/RaftLog.h"
#include "raft_service.grpc.pb.h"
#include <grpcpp/grpcpp.h>
#include <memory>
#include <mutex>
#include <string>
#include <unordered_map>
#include <vector>

namespace vertex {

/**
 * gRPC client for communicating with Raft peer nodes.
 *
 * Manages connection pools and provides methods for:
 * - RequestVote RPC for leader election
 * - AppendEntries RPC for log replication
 */
class RaftClient {
public:
  RaftClient();
  ~RaftClient();

  // Add a peer with its address
  void addPeer(uint32_t peerId, const std::string &address);

  // Remove a peer
  void removePeer(uint32_t peerId);

  // Request vote from a peer
  // Returns true if RPC succeeded and vote was granted
  bool requestVote(uint32_t peerId, uint64_t term, uint32_t candidateId,
                   uint64_t lastLogIndex, uint64_t lastLogTerm, bool preVote,
                   uint64_t &responseTerm, bool &voteGranted);

  // Send AppendEntries to a peer
  // Returns true if RPC succeeded and entries were accepted
  bool appendEntries(uint32_t peerId, uint64_t term, uint32_t leaderId,
                     uint64_t prevLogIndex, uint64_t prevLogTerm,
                     const std::vector<RaftLogEntry> &entries,
                     uint64_t leaderCommit, uint64_t &responseTerm,
                     bool &success, uint64_t &matchIndex);

  // Get list of all peer IDs
  std::vector<uint32_t> getPeerIds() const;

private:
  struct PeerConnection {
    std::string address;
    std::shared_ptr<grpc::Channel> channel;
    std::unique_ptr<::vertex::raft::RaftService::Stub> stub;
  };

  /**
   * Look up a peer's connection.
   *
   * Returns a shared_ptr, not a raw pointer into the map. The RPC itself runs
   * without the lock held -- it can block for a full timeout -- so a raw
   * pointer into a map that removePeer() or addPeer() may rehash or erase was
   * a use-after-free waiting to happen.
   */
  std::shared_ptr<PeerConnection> getConnection(uint32_t peerId) const;

  mutable std::mutex mutex_;
  std::unordered_map<uint32_t, std::shared_ptr<PeerConnection>> peers_;

  // RPC timeout
  std::chrono::milliseconds rpcTimeout_{500};
};

} // namespace vertex
