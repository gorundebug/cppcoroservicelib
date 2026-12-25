#pragma once

#include <algorithm>
#include <memory>
#include <mutex>
#include <string>
#include <unordered_map>
#include <utility>
#include <vector>

#include <servicelib/runtime/common.hpp>
#include <servicelib/runtime/context.hpp>
#include <servicelib/runtime/environment/log/log.hpp>

namespace servicelib::datasource::detail {

// The messages of one source endpoint that wait for a result.
//
// Several messages of one upstream request carry the same stream ID, so the ID
// alone does not identify a request. bind() stores the request itself in the
// context, and a result finds exactly the request it belongs to. A reply which
// comes back through another transport has a new context: it is matched by the
// stream ID, provided that only one request waits with this ID.
template <typename Request>
class WaitingRequests final {
 public:
  // Registers the request and returns the context its messages must use.
  MessageContext bind(MessageContext context, const std::string& streamId,
                      const std::shared_ptr<Request>& request) {
    {
      std::lock_guard lock(mutex_);
      byStream_[streamId].push_back(request);
    }
    // Weak: a handler may keep this context in the state of the request.
    return std::move(context).withLocalValue(
        key_, std::make_shared<std::weak_ptr<Request>>(request));
  }

  // Forgets a finished request. Late results no longer find it.
  void remove(const std::string& streamId,
              const std::shared_ptr<Request>& request) {
    std::lock_guard lock(mutex_);
    const auto it = byStream_.find(streamId);
    if (it == byStream_.end()) return;
    std::erase(it->second, request);
    if (it->second.empty()) byStream_.erase(it);
  }

  // Returns the waiting request for a result, or null when there is none.
  std::shared_ptr<Request> find(const MessageContext& context,
                                log::Logger& logger,
                                const std::string& endpoint) const {
    const std::string streamId{context.streamId()};
    const auto bound = context.localValue(key_);
    std::size_t waiting = 0;
    {
      std::lock_guard lock(mutex_);
      const auto it = byStream_.find(streamId);
      if (it == byStream_.end()) return {};
      const auto& requests = it->second;
      if (bound) {
        auto request = bound->lock();
        const auto active =
            std::find(requests.begin(), requests.end(), request);
        return active == requests.end() ? nullptr : request;
      }
      if (requests.size() == 1) return requests.front();
      waiting = requests.size();
    }
    logger.error("result cannot be matched: " + std::to_string(waiting) +
                     " requests wait with the same stream ID",
                 {log::Field::Str("endpoint", endpoint),
                  log::Field::Str("stream_id", streamId)});
    return {};
  }

 private:
  ContextKey<std::weak_ptr<Request>> key_;
  mutable std::mutex mutex_;
  std::unordered_map<std::string, std::vector<std::shared_ptr<Request>>>
      byStream_;
};

}  // namespace servicelib::datasource::detail
