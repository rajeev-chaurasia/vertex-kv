#include "rpc/KVServiceImpl.h"
#include "util/Logger.h"
#include <sstream>
#include <thread>

namespace vertex {

KVServiceImpl::KVServiceImpl(std::shared_ptr<StorageEngine> storage,
                             std::shared_ptr<RaftNode> raft)
    : storage_(std::move(storage)), raft_(std::move(raft)) {}

grpc::Status KVServiceImpl::Get(grpc::ServerContext *context,
                                const GetRequest *request,
                                GetResponse *response) {
  (void)context;

  auto result = storage_->get(request->key());

  if (result.has_value()) {
    response->set_found(true);
    response->set_value(result.value());
  } else {
    response->set_found(false);
  }

  return grpc::Status::OK;
}

grpc::Status KVServiceImpl::Put(grpc::ServerContext *context,
                                const PutRequest *request,
                                PutResponse *response) {
  (void)context;

  // Route through Raft for replication
  if (!raft_->isLeader()) {
    auto leaderId = raft_->leaderId();
    if (leaderId.has_value()) {
      response->set_success(false);
      response->set_error("Not leader. Redirect to node " +
                          std::to_string(leaderId.value()));
    } else {
      response->set_success(false);
      response->set_error("Not leader. No known leader.");
    }
    return grpc::Status::OK;
  }

  // Serialize command
  std::string cmd =
      serializeCommand("PUT", request->key(), std::string(request->value()));

  // Propose to Raft
  auto result = raft_->propose(cmd);

  if (!result.success) {
    response->set_success(false);
    response->set_error(result.error);
    return grpc::Status::OK;
  }

  // Wait for commit (with timeout)
  bool committed =
      waitForCommit(result.index, result.term, std::chrono::milliseconds(5000));

  if (committed) {
    // Apply to storage (in a real system, this would be done by the apply
    // callback)
    storage_->put(request->key(), std::string(request->value()));
    response->set_success(true);
  } else {
    response->set_success(false);
    response->set_error("Commit timeout");
  }

  return grpc::Status::OK;
}

grpc::Status KVServiceImpl::Delete(grpc::ServerContext *context,
                                   const DeleteRequest *request,
                                   DeleteResponse *response) {
  (void)context;

  if (!raft_->isLeader()) {
    response->set_success(false);
    return grpc::Status::OK;
  }

  std::string cmd = serializeCommand("DELETE", request->key());
  auto result = raft_->propose(cmd);

  if (!result.success) {
    response->set_success(false);
    return grpc::Status::OK;
  }

  bool committed =
      waitForCommit(result.index, result.term, std::chrono::milliseconds(5000));

  if (committed) {
    storage_->remove(request->key());
    response->set_success(true);
  } else {
    response->set_success(false);
  }

  return grpc::Status::OK;
}

grpc::Status KVServiceImpl::Scan(grpc::ServerContext *context,
                                 const ScanRequest *request,
                                 grpc::ServerWriter<KeyValue> *writer) {
  (void)context;

  auto results = storage_->scan(request->start_key(), request->end_key());

  uint32_t limit = request->limit();
  uint32_t count = 0;

  for (const auto &[key, value] : results) {
    if (limit > 0 && count >= limit)
      break;

    KeyValue kv;
    kv.set_key(key);
    kv.set_value(value);

    if (!writer->Write(kv)) {
      break; // Client disconnected
    }

    count++;
  }

  return grpc::Status::OK;
}

grpc::Status KVServiceImpl::BatchWrite(grpc::ServerContext *context,
                                       grpc::ServerReader<WriteOp> *reader,
                                       BatchResponse *response) {
  (void)context;

  if (!raft_->isLeader()) {
    response->set_success_count(0);
    response->set_error_count(0);
    return grpc::Status::OK;
  }

  uint32_t successCount = 0;
  uint32_t errorCount = 0;

  WriteOp op;
  while (reader->Read(&op)) {
    std::string cmd;
    if (op.type() == WriteOp::PUT) {
      cmd = serializeCommand("PUT", op.key(), std::string(op.value()));
    } else {
      cmd = serializeCommand("DELETE", op.key());
    }

    auto result = raft_->propose(cmd);

    if (result.success && waitForCommit(result.index, result.term,
                                        std::chrono::milliseconds(5000))) {
      if (op.type() == WriteOp::PUT) {
        storage_->put(op.key(), std::string(op.value()));
      } else {
        storage_->remove(op.key());
      }
      successCount++;
    } else {
      errorCount++;
    }
  }

  response->set_success_count(successCount);
  response->set_error_count(errorCount);

  return grpc::Status::OK;
}

std::string KVServiceImpl::serializeCommand(const std::string &op,
                                            const std::string &key,
                                            const std::string &value) {
  // Simple serialization format: op|keyLen|key|valueLen|value
  std::ostringstream oss;
  oss << op << "|";
  oss << key.size() << "|" << key << "|";
  oss << value.size() << "|" << value;
  return oss.str();
}

bool KVServiceImpl::waitForCommit(uint64_t index, uint64_t term,
                                  std::chrono::milliseconds timeout) {
  (void)timeout; // Not used in simplified implementation

  // Simplified implementation for demo:
  // In a production system, we would track the commit index and wait
  // until commitIndex >= index. For now, just verify we're still leader.

  // Brief yield to allow replication
  std::this_thread::sleep_for(std::chrono::milliseconds(50));

  // Check if still leader and term matches
  if (!raft_->isLeader() || raft_->currentTerm() != term) {
    LOG_WARN << "Lost leadership during commit wait";
    return false;
  }

  // For demo purposes, assume immediate commit on leader
  return true;
}

} // namespace vertex
