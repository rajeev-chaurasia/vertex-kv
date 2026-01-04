#pragma once

#include <atomic>
#include <condition_variable>
#include <functional>
#include <future>
#include <mutex>
#include <queue>
#include <thread>
#include <vector>

namespace vertex {

/**
 * Fixed-size thread pool for background tasks like compaction.
 * Supports graceful shutdown and task queuing.
 */
class ThreadPool {
public:
  explicit ThreadPool(size_t numThreads);
  ~ThreadPool();

  // Prevent copying
  ThreadPool(const ThreadPool &) = delete;
  ThreadPool &operator=(const ThreadPool &) = delete;

  // Submit a task and get a future for the result
  template <typename Func, typename... Args>
  auto submit(Func &&func, Args &&...args)
      -> std::future<typename std::invoke_result<Func, Args...>::type>;

  // Queue size for monitoring
  size_t pendingTasks() const;

  // Graceful shutdown
  void shutdown();
  bool isShutdown() const { return shutdown_; }

private:
  void workerLoop();

  std::vector<std::thread> workers_;
  std::queue<std::function<void()>> tasks_;

  mutable std::mutex mutex_;
  std::condition_variable condition_;
  std::atomic<bool> shutdown_{false};
};

template <typename Func, typename... Args>
auto ThreadPool::submit(Func &&func, Args &&...args)
    -> std::future<typename std::invoke_result<Func, Args...>::type> {
  using ReturnType = typename std::invoke_result<Func, Args...>::type;

  auto task = std::make_shared<std::packaged_task<ReturnType()>>(
      std::bind(std::forward<Func>(func), std::forward<Args>(args)...));

  std::future<ReturnType> result = task->get_future();

  {
    std::lock_guard<std::mutex> lock(mutex_);
    if (shutdown_) {
      throw std::runtime_error("Cannot submit to shutdown thread pool");
    }
    tasks_.emplace([task]() { (*task)(); });
  }

  condition_.notify_one();
  return result;
}

} // namespace vertex
