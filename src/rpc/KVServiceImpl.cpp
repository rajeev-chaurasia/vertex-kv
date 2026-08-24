#include "rpc/KVServiceImpl.h"
#include "config/Config.h"
#include "util/Logger.h"

namespace vertex {

KVServiceImpl::KVServiceImpl(std::shared_ptr<StorageEngine> storage,
                             std::shared_ptr<RaftNode> raft)
    : storage_(std::move(storage)), raft_(std::move(raft)),
      commitTimeout_(std::chrono::milliseconds(
          Config::instance().commitTimeoutMs())),
      allowStaleReads_(Config::instance().allowStaleReads()) {}

bool KVServiceImpl::replicate(const Command &command, std::string &error) {
  if (!raft_->isLeader()) {
    auto leaderId = raft_->leaderId();
    error = leaderId.has_value()
                ? "Not leader. Redirect to node " +
                      std::to_string(leaderId.value())
                : "Not leader. No known leader.";
    return false;
  }

  auto result = raft_->propose(command.encode());
  if (!result.success) {
    error = result.error;
    return false;
  }

  // Block until this exact entry has been committed and applied. The previous
  // implementation slept 50ms and returned true without ever reading the
  // commit index, so an acknowledged write might never have been replicated.
  if (!raft_->waitForApplied(result.index, result.term, commitTimeout_)) {
    error = "Commit failed: entry was not applied (timed out or superseded)";
    return false;
  }

  return true;
}

grpc::Status KVServiceImpl::Get(grpc::ServerContext *context,
                                const GetRequest *request,
                                GetResponse *response) {
  (void)context;

  if (!allowStaleReads_) {
    // A partitioned leader does not know it has been deposed, so reading local
    // state without checking can return a value a newer leader already
    // replaced. Confirming a quorum first is what makes the read linearizable.
    if (!raft_->isLeader()) {
      response->set_found(false);
      return grpc::Status(grpc::StatusCode::FAILED_PRECONDITION,
                          "Not leader; set VERTEX_ALLOW_STALE_READS to read "
                          "from a follower");
    }

    if (!raft_->confirmLeadership(commitTimeout_)) {
      response->set_found(false);
      return grpc::Status(grpc::StatusCode::UNAVAILABLE,
                          "Could not confirm leadership for a linearizable "
                          "read");
    }
  }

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

  std::string error;
  // Note: no storage_->put() here. The Raft apply loop performs the write, so
  // the leader and every follower go through exactly the same path -- this
  // used to write locally *as well*, applying every leader write twice and
  // doing so whether or not the entry ever committed.
  if (replicate(Command::put(request->key(), std::string(request->value())),
                error)) {
    response->set_success(true);
  } else {
    response->set_success(false);
    response->set_error(error);
  }

  return grpc::Status::OK;
}

grpc::Status KVServiceImpl::Delete(grpc::ServerContext *context,
                                   const DeleteRequest *request,
                                   DeleteResponse *response) {
  (void)context;

  std::string error;
  if (replicate(Command::del(request->key()), error)) {
    response->set_success(true);
  } else {
    response->set_success(false);
    LOG_DEBUG << "Delete failed: " << error;
  }

  return grpc::Status::OK;
}

grpc::Status KVServiceImpl::Scan(grpc::ServerContext *context,
                                 const ScanRequest *request,
                                 grpc::ServerWriter<KeyValue> *writer) {
  (void)context;

  if (!allowStaleReads_ && !raft_->isLeader()) {
    return grpc::Status(grpc::StatusCode::FAILED_PRECONDITION,
                        "Not leader; set VERTEX_ALLOW_STALE_READS to scan a "
                        "follower");
  }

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

  uint32_t successCount = 0;
  uint32_t errorCount = 0;

  WriteOp op;
  while (reader->Read(&op)) {
    Command cmd = (op.type() == WriteOp::PUT)
                      ? Command::put(op.key(), std::string(op.value()))
                      : Command::del(op.key());

    std::string error;
    if (replicate(cmd, error)) {
      successCount++;
    } else {
      errorCount++;
    }
  }

  response->set_success_count(successCount);
  response->set_error_count(errorCount);

  return grpc::Status::OK;
}

} // namespace vertex
