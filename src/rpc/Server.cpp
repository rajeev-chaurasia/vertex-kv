#include "rpc/Server.h"
#include "util/Logger.h"

namespace vertex {

Server::Server(std::shared_ptr<StorageEngine> storage,
               std::shared_ptr<RaftNode> raft)
    : storage_(std::move(storage)), raft_(std::move(raft)) {
  kvService_ = std::make_unique<KVServiceImpl>(storage_, raft_);
  raftService_ = std::make_unique<RaftServiceImpl>(raft_);
}

Server::~Server() { stop(); }

void Server::start(const std::string &address) {
  if (running_.exchange(true)) {
    return; // Already running
  }

  grpc::ServerBuilder builder;

  // Listen on the given address without authentication
  builder.AddListeningPort(address, grpc::InsecureServerCredentials());

  // Register services
  builder.RegisterService(kvService_.get());
  builder.RegisterService(raftService_.get());

  // Configure for performance
  builder.SetMaxReceiveMessageSize(64 * 1024 * 1024); // 64 MB
  builder.SetMaxSendMessageSize(64 * 1024 * 1024);

  // Build and start
  grpcServer_ = builder.BuildAndStart();

  if (!grpcServer_) {
    running_ = false;
    throw std::runtime_error("Failed to start gRPC server on " + address);
  }

  LOG_INFO << "gRPC server listening on " << address;
}

void Server::stop() {
  if (!running_.exchange(false)) {
    return; // Not running
  }

  if (grpcServer_) {
    // Graceful shutdown with deadline
    auto deadline = std::chrono::system_clock::now() + std::chrono::seconds(5);
    grpcServer_->Shutdown(deadline);
    grpcServer_.reset();
  }

  LOG_INFO << "gRPC server stopped";
}

void Server::wait() {
  if (grpcServer_) {
    grpcServer_->Wait();
  }
}

} // namespace vertex
