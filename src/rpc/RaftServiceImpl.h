#pragma once

#include "raft/RaftNode.h"
#include "raft_service.grpc.pb.h"
#include <memory>

namespace vertex {

/**
 * gRPC service implementation for inter-node Raft RPCs.
 *
 * Handles vote requests and log replication between cluster nodes.
 * Uses bi-directional streaming for efficient AppendEntries.
 */
class RaftServiceImpl final : public ::vertex::raft::RaftService::Service {
public:
  explicit RaftServiceImpl(std::shared_ptr<RaftNode> raft);

  grpc::Status RequestVote(grpc::ServerContext *context,
                           const ::vertex::raft::VoteRequest *request,
                           ::vertex::raft::VoteResponse *response) override;

  grpc::Status AppendEntries(
      grpc::ServerContext *context,
      grpc::ServerReaderWriter<::vertex::raft::AppendResponse,
                               ::vertex::raft::AppendRequest> *stream) override;

  grpc::Status
  InstallSnapshot(grpc::ServerContext *context,
                  grpc::ServerReader<::vertex::raft::SnapshotChunk> *reader,
                  ::vertex::raft::SnapshotResponse *response) override;

private:
  std::shared_ptr<RaftNode> raft_;
};

} // namespace vertex
