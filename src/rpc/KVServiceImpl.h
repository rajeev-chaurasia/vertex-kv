#pragma once

#include "kv_service.grpc.pb.h"
#include "raft/Command.h"
#include "raft/RaftNode.h"
#include "storage/StorageEngine.h"
#include <memory>

namespace vertex {

/**
 * gRPC service implementation for client-facing KV operations.
 *
 * Write operations are proposed to Raft and acknowledged only once the entry
 * has been committed and applied to the state machine. This service never
 * writes to storage itself: the Raft apply loop is the single writer, which is
 * what makes the acknowledgement mean anything.
 *
 * Reads are linearizable by default -- served only by a leader that has
 * confirmed it still holds a quorum (ReadIndex). Set VERTEX_ALLOW_STALE_READS
 * to serve them from local state instead.
 */
class KVServiceImpl final : public ::vertex::KVService::Service {
public:
  KVServiceImpl(std::shared_ptr<StorageEngine> storage,
                std::shared_ptr<RaftNode> raft);

  grpc::Status Get(grpc::ServerContext *context, const GetRequest *request,
                   GetResponse *response) override;

  grpc::Status Put(grpc::ServerContext *context, const PutRequest *request,
                   PutResponse *response) override;

  grpc::Status Delete(grpc::ServerContext *context,
                      const DeleteRequest *request,
                      DeleteResponse *response) override;

  grpc::Status Scan(grpc::ServerContext *context, const ScanRequest *request,
                    grpc::ServerWriter<KeyValue> *writer) override;

  grpc::Status BatchWrite(grpc::ServerContext *context,
                          grpc::ServerReader<WriteOp> *reader,
                          BatchResponse *response) override;

private:
  // Proposes a command and waits for it to be applied. Fills in the error
  // string when it fails.
  bool replicate(const Command &command, std::string &error);

  std::shared_ptr<StorageEngine> storage_;
  std::shared_ptr<RaftNode> raft_;
  std::chrono::milliseconds commitTimeout_;
  bool allowStaleReads_;
};

} // namespace vertex
