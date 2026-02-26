#pragma once

#include <atomic>
#include <chrono>
#include <condition_variable>
#include <functional>
#include <mutex>
#include <thread>

namespace simple_raft {

// One-shot timer that fires a callback when the interval elapses without a
// call to reset(). To repeat, call reset() (or have the callback itself
// call reset()) with the desired next interval.
class Timer {
 public:
  using Callback = std::function<void()>;

  explicit Timer(Callback cb) : cb_(std::move(cb)) {}

  ~Timer() { stop(); }

  void start(std::chrono::milliseconds interval) {
    interval_ = interval;
    running_.store(true);
    thread_ = std::thread(&Timer::run, this);
  }

  // Restart the countdown. Safe to call from any thread, including the
  // callback thread.
  void reset(std::chrono::milliseconds interval) {
    std::lock_guard<std::mutex> lock(mutex_);
    interval_ = interval;
    pending_ = true;
    cv_.notify_one();
  }

  void stop() {
    running_.store(false);
    cv_.notify_all();
    if (thread_.joinable()) thread_.join();
  }

 private:
  void run() {
    while (running_.load()) {
      std::unique_lock<std::mutex> lock(mutex_);
      pending_ = false;
      const auto interval = interval_;
      const bool woken = cv_.wait_for(lock, interval, [this] {
        return pending_ || !running_.load();
      });
      if (!running_.load()) break;
      if (!woken) {  // timed out naturally — fire
        lock.unlock();
        cb_();
      }
      // woken by reset(): loop back with updated interval_
    }
  }

  Callback cb_;
  std::mutex mutex_;
  std::condition_variable cv_;
  std::thread thread_;
  std::atomic<bool> running_{false};
  std::chrono::milliseconds interval_{};
  bool pending_{false};
};

}  // namespace simple_raft
