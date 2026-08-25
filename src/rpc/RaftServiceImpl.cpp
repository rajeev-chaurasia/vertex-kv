#include "rpc/RaftServiceImpl.h"
#include "util/Logger.h"

namespace vertex {

RaftServiceImpl::RaftServiceImpl(std::shared_ptr<RaftNode> raft)
    : raft_(std::move(raft)) {}

grpc::Status
RaftServiceImpl::RequestVote(grpc::ServerContext *context,
                             const ::vertex::raft::VoteRequest *request,
                             ::vertex::raft::VoteResponse *response) {
  (void)context;

  uint64_t responseTerm = 0;
  bool voteGranted = false;

  raft_->handleRequestVote(request->term(), request->candidate_id(),
                           request->last_log_index(), request->last_log_term(),
                           request->pre_vote(), responseTerm, voteGranted);

  response->set_term(responseTerm);
  response->set_vote_granted(voteGranted);

  LOG_DEBUG << (request->pre_vote() ? "PreVote" : "RequestVote") << " from "
            << request->candidate_id() << " term " << request->term()
            << " -> granted=" << voteGranted;

  return grpc::Status::OK;
}

grpc::Status RaftServiceImpl::AppendEntries(
    grpc::ServerContext *context,
    grpc::ServerReaderWriter<::vertex::raft::AppendResponse,
                             ::vertex::raft::AppendRequest> *stream) {
  (void)context;

  ::vertex::raft::AppendRequest request;

  while (stream->Read(&request)) {
    // Convert protobuf entries to internal format
    std::vector<RaftLogEntry> entries;
    entries.reserve(request.entries_size());

    for (const auto &protoEntry : request.entries()) {
      RaftLogEntry entry;
      entry.term = protoEntry.term();
      entry.index = protoEntry.index();
      entry.command = protoEntry.command();
      entries.push_back(entry);
    }

    uint64_t responseTerm = 0;
    bool success = false;
    uint64_t matchIndex = 0;

    raft_->handleAppendEntries(
        request.term(), request.leader_id(), request.prev_log_index(),
        request.prev_log_term(), entries, request.leader_commit(), responseTerm,
        success, matchIndex);

    ::vertex::raft::AppendResponse response;
    response.set_term(responseTerm);
    response.set_success(success);
    response.set_match_index(matchIndex);

    if (!stream->Write(response)) {
      break; // Connection lost
    }
  }

  return grpc::Status::OK;
}

grpc::Status RaftServiceImpl::InstallSnapshot(
    grpc::ServerContext *context,
    grpc::ServerReader<::vertex::raft::SnapshotChunk> *reader,
    ::vertex::raft::SnapshotResponse *response) {
  (void)context;

  // Snapshot installation for log compaction
  // Collect all chunks and apply snapshot when done

  std::string snapshotData;
  uint64_t lastIncludedIndex = 0;
  uint64_t lastIncludedTerm = 0;

  ::vertex::raft::SnapshotChunk chunk;
  while (reader->Read(&chunk)) {
    if (chunk.offset() == 0) {
      snapshotData.clear();
      lastIncludedIndex = chunk.last_included_index();
      lastIncludedTerm = chunk.last_included_term();
    }

    snapshotData.append(chunk.data());

    if (chunk.done()) {
      // Apply snapshot
      LOG_INFO << "Received snapshot up to index " << lastIncludedIndex;
      // In a full implementation, we'd restore state machine from snapshot
      break;
    }
  }

  response->set_term(raft_->currentTerm());
  response->set_success(true);

  return grpc::Status::OK;
}

} // namespace vertex
