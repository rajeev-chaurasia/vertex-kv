#pragma once

#include "rpc/KVServiceImpl.h"
#include "rpc/RaftServiceImpl.h"
#include <atomic>
#include <grpcpp/grpcpp.h>
#include <memory>

namespace vertex {

/**
 * gRPC server managing both KV and Raft services.
 */
class Server {
public:
  Server(std::shared_ptr<StorageEngine> storage,
         std::shared_ptr<RaftNode> raft);
  ~Server();

  // Start server on the configured address
  void start(const std::string &address);

  // Graceful shutdown
  void stop();

  // Block until server shuts down
  void wait();

private:
  std::shared_ptr<StorageEngine> storage_;
  std::shared_ptr<RaftNode> raft_;

  std::unique_ptr<KVServiceImpl> kvService_;
  std::unique_ptr<RaftServiceImpl> raftService_;
  std::unique_ptr<grpc::Server> grpcServer_;

  std::atomic<bool> running_{false};
};

} // namespace vertex
