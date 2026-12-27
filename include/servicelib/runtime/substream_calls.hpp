#pragma once

#include <cstdlib>
#include <functional>
#include <mutex>
#include <optional>
#include <stdexcept>
#include <string>
#include <unordered_map>
#include <unordered_set>
#include <utility>
#include <vector>

#include <servicelib/runtime/config/config.hpp>

namespace servicelib {

// Identifies a callable SubStream or Transaction. The accessors of a generated
// service return values that implement it.
class ISubStreamEntry {
 public:
  virtual ~ISubStreamEntry() = default;
  [[nodiscard]] virtual const config::SubStreamConfig& getConfig() const = 0;
};

// One registered call: the stream whose function calls the SubStream entry.
struct SubStreamCall final {
  struct Stream final {
    int id{};
    std::string name;
  };
  Stream caller;
  Stream entry;
};

// Collects the calls declared by the function makers of one graph.
class SubStreamCalls final {
 public:
  void add(const std::optional<SubStreamCall::Stream>& caller, const ISubStreamEntry& entry) {
    const std::lock_guard lock(mutex_);
    if (finished_) {
      throw std::logic_error("SubStream call registered after the graph was built");
    }
    if (!caller) {
      failures_.emplace_back(
          "registerSubStreamCall needs the environment passed to a function maker: "
          "the service environment has no calling stream");
      return;
    }
    const auto& config = entry.getConfig();
    for (const auto& call : calls_) {
      if (call.caller.id == caller->id && call.entry.id == config.id) {
        failures_.push_back("stream \"" + caller->name + "\" registers the call of SubStream \"" +
                            config.name + "\" twice");
        return;
      }
    }
    calls_.push_back({*caller, {config.id, config.name}});
  }

  [[nodiscard]] std::vector<SubStreamCall> list() const {
    const std::lock_guard lock(mutex_);
    return calls_;
  }

  // Closes the registration and rejects calls the graph cannot contain.
  void finish(const config::IConfig& config, int serviceId) {
    const std::lock_guard lock(mutex_);
    finished_ = true;
    const Graph graph(config, serviceId);
    auto failures = failures_;
    for (const auto& call : calls_) {
      if (!graph.types.contains(call.caller.id)) {
        failures.push_back("stream \"" + call.caller.name + "\" that calls SubStream \"" +
                           call.entry.name + "\" is not in the graph");
      }
      const auto entry = graph.types.find(call.entry.id);
      if (entry == graph.types.end() || !isEntry(entry->second)) {
        failures.push_back("stream \"" + call.caller.name + "\" calls \"" + call.entry.name +
                           "\", which is not a SubStream or a Transaction of this graph");
      }
    }
    if (failures.empty()) {
      if (const auto cycle = findCycle(graph)) {
        failures.push_back("SubStream calls form a cycle: " + *cycle);
      }
    }
    if (failures.empty()) return;
    std::string message = "invalid SubStream calls: ";
    for (std::size_t index = 0; index < failures.size(); ++index) {
      if (index != 0) message += "; ";
      message += failures[index];
    }
    throw std::invalid_argument(message);
  }

 private:
  // Streams that business code may call.
  static bool isEntry(api::TransformationType type) noexcept {
    return type == api::TransformationType::kSubStream || type == api::TransformationType::kTransaction;
  }

  struct Graph final {
    Graph(const config::IConfig& config, int serviceId) {
      for (const auto& stream : config.GetStreams()) {
        if (stream.GetIdService() != 0 && stream.GetIdService() != serviceId) continue;
        types.emplace(stream.GetID(), stream.GetType());
        // The error output of a stream has the negated ID of that stream.
        consumers[std::abs(stream.GetIdSource())].push_back(stream.GetID());
        for (const int source : stream.GetIdSources()) {
          consumers[std::abs(source)].push_back(stream.GetID());
        }
      }
    }
    std::unordered_map<int, api::TransformationType> types;
    std::unordered_map<int, std::vector<int>> consumers;
  };

  // The body of an entry ends at another entry or an Input: the link that
  // returns the result to the entry is not a call.
  std::vector<SubStreamCall::Stream> called(const Graph& graph, int entry) const {
    std::vector<SubStreamCall::Stream> result;
    // The endpoint function of a Transaction runs as part of its call.
    for (const auto& call : calls_) {
      if (call.caller.id == entry) result.push_back(call.entry);
    }
    std::unordered_set<int> visited;
    std::vector<int> pending;
    const auto follow = [&](int id) {
      if (const auto found = graph.consumers.find(id); found != graph.consumers.end()) {
        pending.insert(pending.end(), found->second.begin(), found->second.end());
      }
    };
    follow(entry);
    while (!pending.empty()) {
      const int id = pending.back();
      pending.pop_back();
      if (!visited.insert(id).second) continue;
      const auto type = graph.types.at(id);
      if (isEntry(type) || type == api::TransformationType::kInput) {
        continue;
      }
      for (const auto& call : calls_) {
        if (call.caller.id == id) result.push_back(call.entry);
      }
      follow(id);
    }
    return result;
  }

  std::optional<std::string> findCycle(const Graph& graph) const {
    std::unordered_set<int> done;
    std::vector<SubStreamCall::Stream> active;
    const std::function<std::optional<std::string>(const SubStreamCall::Stream&)> visit =
        [&](const SubStreamCall::Stream& entry) -> std::optional<std::string> {
      for (std::size_t start = 0; start < active.size(); ++start) {
        if (active[start].id != entry.id) continue;
        std::string cycle;
        for (std::size_t index = start; index < active.size(); ++index) {
          cycle += active[index].name + " -> ";
        }
        return cycle + entry.name;
      }
      if (done.contains(entry.id)) return std::nullopt;
      active.push_back(entry);
      for (const auto& next : called(graph, entry.id)) {
        if (auto cycle = visit(next)) return cycle;
      }
      active.pop_back();
      done.insert(entry.id);
      return std::nullopt;
    };
    for (const auto& call : calls_) {
      if (auto cycle = visit(call.entry)) return cycle;
    }
    return std::nullopt;
  }

  mutable std::mutex mutex_;
  std::vector<SubStreamCall> calls_;
  std::vector<std::string> failures_;
  bool finished_{false};
};

}  // namespace servicelib
