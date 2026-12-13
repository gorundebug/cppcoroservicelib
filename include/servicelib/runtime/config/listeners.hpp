#pragma once
#include <functional>
#include <memory>
#include <mutex>
#include <stdexcept>
#include <string>
#include <optional>
#include <utility>
#include <vector>

namespace servicelib::config {
class RuntimeConfig;
// Verification may reject normally or throw; application must not throw.
struct ConfigListener {
  std::function<std::optional<std::string>(std::shared_ptr<const RuntimeConfig>)> verifyConfig;
  std::function<void(std::shared_ptr<const RuntimeConfig>)> applyConfig;
};
class ConfigApplyContractError : public std::logic_error {
 public: using std::logic_error::logic_error;
};
namespace detail {
class ConfigListenerGroup final {
 public:
  void Add(ConfigListener listener) {
    if (!listener.verifyConfig || !listener.applyConfig) throw std::invalid_argument("two-phase config listener required");
    const std::lock_guard lock(state_mutex_);
    if (closed_) throw std::logic_error("config listener registered after service stop");
    listeners_.push_back(std::move(listener));
  }
  struct Pass {
    std::unique_lock<std::mutex> delivery;
    std::vector<ConfigListener> listeners;
    bool Verify(const std::shared_ptr<const RuntimeConfig>& snapshot) const {
      bool accepted = true;
      for (const auto& listener : listeners) {
        try { if (listener.verifyConfig(snapshot)) accepted = false; }
        catch (...) { accepted = false; }
      }
      return accepted;
    }
    void Apply(const std::shared_ptr<const RuntimeConfig>& snapshot) const {
      for (const auto& listener : listeners) {
        try { listener.applyConfig(snapshot); }
        catch (...) { std::throw_with_nested(ConfigApplyContractError("ApplyConfig violated its contract")); }
      }
    }
  };
  Pass Begin() {
    std::unique_lock delivery(delivery_mutex_);
    const std::lock_guard state(state_mutex_);
    return {std::move(delivery), closed_ ? std::vector<ConfigListener>{} : listeners_};
  }
  void Close() {
    const std::lock_guard delivery(delivery_mutex_);
    const std::lock_guard state(state_mutex_);
    closed_ = true;
    listeners_.clear();
  }
 private:
  std::mutex delivery_mutex_, state_mutex_;
  bool closed_{};
  std::vector<ConfigListener> listeners_;
};
}
}
