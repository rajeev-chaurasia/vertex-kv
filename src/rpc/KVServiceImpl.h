#pragma once

#include "kv_service.grpc.pb.h"
#include "raft/RaftNode.h"
#include "storage/StorageEngine.h"
#include <memory>

namespace vertex {

/**
 * gRPC service implementation for client-facing KV operations.
 *
 * All write operations are routed through Raft for replication.
 * Read operations can be served directly (eventual consistency)
 * or routed through Raft (strong consistency).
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
  // Helper to serialize commands for Raft log
  std::string serializeCommand(const std::string &op, const std::string &key,
                               const std::string &value = "");

  // Wait for a command to be committed and applied
  bool waitForCommit(uint64_t index, uint64_t term,
                     std::chrono::milliseconds timeout);

  std::shared_ptr<StorageEngine> storage_;
  std::shared_ptr<RaftNode> raft_;
};

} // namespace vertex
