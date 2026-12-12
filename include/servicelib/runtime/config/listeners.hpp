#pragma once

#include <functional>
#include <memory>
#include <mutex>
#include <stdexcept>
#include <utility>
#include <vector>

namespace servicelib::config {
class RuntimeConfig;
using ConfigListener = std::function<void(std::shared_ptr<const RuntimeConfig>)>;

namespace detail {
// Owned by one service environment; the publication registry only keeps weak references.
class ConfigListenerGroup final {
 public:
  void Add(ConfigListener listener) {
    if (!listener) throw std::invalid_argument("empty config listener");
    const std::lock_guard lock(state_mutex_);
    if (closed_) throw std::logic_error("config listener registered after service stop");
    listeners_.push_back(std::move(listener));
  }

  void Notify(const std::shared_ptr<const RuntimeConfig>& snapshot) {
    const std::lock_guard delivery(delivery_mutex_);
    std::vector<ConfigListener> listeners;
    {
      const std::lock_guard lock(state_mutex_);
      if (closed_) return;
      listeners = listeners_;
    }
    for (const auto& listener : listeners) {
      // Environment wrappers report observer errors. A failing logger must not
      // prevent the remaining observers from receiving the accepted snapshot.
      try { listener(snapshot); } catch (...) {}
    }
  }

  void Close() {
    const std::lock_guard delivery(delivery_mutex_);
    const std::lock_guard lock(state_mutex_);
    closed_ = true;
    listeners_.clear();
  }

 private:
  std::mutex delivery_mutex_;
  std::mutex state_mutex_;
  bool closed_{};
  std::vector<ConfigListener> listeners_;
};
}  // namespace detail
}  // namespace servicelib::config
