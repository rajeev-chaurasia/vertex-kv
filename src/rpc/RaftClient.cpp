#include "rpc/RaftClient.h"
#include "util/Logger.h"

namespace vertex {

RaftClient::RaftClient() {}

RaftClient::~RaftClient() {}

void RaftClient::addPeer(uint32_t peerId, const std::string &address) {
  std::lock_guard<std::mutex> lock(mutex_);

  auto conn = std::make_shared<PeerConnection>();
  conn->address = address;
  conn->channel =
      grpc::CreateChannel(address, grpc::InsecureChannelCredentials());
  conn->stub = ::vertex::raft::RaftService::NewStub(conn->channel);

  peers_[peerId] = std::move(conn);

  LOG_INFO << "Added peer " << peerId << " at " << address;
}

void RaftClient::removePeer(uint32_t peerId) {
  std::lock_guard<std::mutex> lock(mutex_);
  peers_.erase(peerId);
}

std::shared_ptr<RaftClient::PeerConnection>
RaftClient::getConnection(uint32_t peerId) const {
  std::lock_guard<std::mutex> lock(mutex_);
  auto it = peers_.find(peerId);
  if (it == peers_.end()) {
    return nullptr;
  }
  // The caller keeps this alive for the duration of the RPC even if the peer
  // is removed from the map meanwhile.
  return it->second;
}

std::vector<uint32_t> RaftClient::getPeerIds() const {
  std::lock_guard<std::mutex> lock(mutex_);
  std::vector<uint32_t> ids;
  ids.reserve(peers_.size());
  for (const auto &[id, conn] : peers_) {
    ids.push_back(id);
  }
  return ids;
}

bool RaftClient::requestVote(uint32_t peerId, uint64_t term,
                             uint32_t candidateId, uint64_t lastLogIndex,
                             uint64_t lastLogTerm, bool preVote,
                             uint64_t &responseTerm, bool &voteGranted) {
  auto conn = getConnection(peerId);

  if (!conn || !conn->stub) {
    LOG_DEBUG << "No connection to peer " << peerId;
    return false;
  }

  // Build request
  ::vertex::raft::VoteRequest request;
  request.set_term(term);
  request.set_candidate_id(candidateId);
  request.set_last_log_index(lastLogIndex);
  request.set_last_log_term(lastLogTerm);
  request.set_pre_vote(preVote);

  // Set deadline
  grpc::ClientContext context;
  auto deadline = std::chrono::system_clock::now() + rpcTimeout_;
  context.set_deadline(deadline);

  // Make RPC
  ::vertex::raft::VoteResponse response;
  grpc::Status status = conn->stub->RequestVote(&context, request, &response);

  if (!status.ok()) {
    LOG_DEBUG << "RequestVote to peer " << peerId
              << " failed: " << status.error_message();
    return false;
  }

  responseTerm = response.term();
  voteGranted = response.vote_granted();

  LOG_DEBUG << "RequestVote to peer " << peerId << ": term=" << responseTerm
            << " granted=" << voteGranted;

  return true;
}

bool RaftClient::appendEntries(uint32_t peerId, uint64_t term,
                               uint32_t leaderId, uint64_t prevLogIndex,
                               uint64_t prevLogTerm,
                               const std::vector<RaftLogEntry> &entries,
                               uint64_t leaderCommit, uint64_t &responseTerm,
                               bool &success, uint64_t &matchIndex) {
  auto conn = getConnection(peerId);

  if (!conn || !conn->stub) {
    LOG_DEBUG << "No connection to peer " << peerId;
    return false;
  }

  // For AppendEntries, we use the streaming interface
  grpc::ClientContext context;
  auto deadline = std::chrono::system_clock::now() + rpcTimeout_;
  context.set_deadline(deadline);

  auto stream = conn->stub->AppendEntries(&context);

  // Build and send request
  ::vertex::raft::AppendRequest request;
  request.set_term(term);
  request.set_leader_id(leaderId);
  request.set_prev_log_index(prevLogIndex);
  request.set_prev_log_term(prevLogTerm);
  request.set_leader_commit(leaderCommit);

  for (const auto &entry : entries) {
    auto *protoEntry = request.add_entries();
    protoEntry->set_term(entry.term);
    protoEntry->set_index(entry.index);
    protoEntry->set_command(entry.command);
  }

  if (!stream->Write(request)) {
    LOG_DEBUG << "Failed to write AppendEntries to peer " << peerId;
    return false;
  }

  // Read response
  ::vertex::raft::AppendResponse response;
  if (!stream->Read(&response)) {
    LOG_DEBUG << "Failed to read AppendEntries response from peer " << peerId;
    return false;
  }

  stream->WritesDone();
  grpc::Status status = stream->Finish();

  if (!status.ok()) {
    LOG_DEBUG << "AppendEntries to peer " << peerId
              << " failed: " << status.error_message();
    return false;
  }

  responseTerm = response.term();
  success = response.success();
  matchIndex = response.match_index();

  LOG_DEBUG << "AppendEntries to peer " << peerId << ": term=" << responseTerm
            << " success=" << success << " matchIndex=" << matchIndex;

  return true;
}

} // namespace vertex
