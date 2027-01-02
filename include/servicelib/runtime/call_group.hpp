#pragma once

#include <algorithm>
#include <atomic>
#include <concepts>
#include <chrono>
#include <exception>
#include <functional>
#include <memory>
#include <mutex>
#include <optional>
#include <stdexcept>
#include <stop_token>
#include <utility>
#include <vector>

#include <boost/asio/awaitable.hpp>
#include <servicelib/runtime/common.hpp>
#include <servicelib/runtime/consumer.hpp>
#include <servicelib/runtime/config/stream_types.hpp>

namespace servicelib {

enum class CallErrorKind { NotFinished, NotStarted, Stopped, DeadlineExceeded, Cancelled };

class CallError final : public std::runtime_error {
 public:
  CallError(CallErrorKind kind, const char* message, std::exception_ptr cause = {},
            std::exception_ptr requestError = {})
      : std::runtime_error(message), kind(kind), cause(std::move(cause)), requestError(std::move(requestError)) {}
  CallErrorKind kind;
  std::exception_ptr cause;
  std::exception_ptr requestError;
};

template <typename R>
struct CallResult final {
  std::optional<R> value;
  std::exception_ptr err = std::make_exception_ptr(CallError(CallErrorKind::NotFinished, "call has not finished"));
  [[nodiscard]] bool ok() const noexcept { return !err; }
};

namespace detail {
struct CallGroupSettings final { bool sequential{}, stopEarly{}; std::chrono::milliseconds timeout; };

inline CallGroupSettings parseCallGroupConfig(const config::CallGroupStreamConfig& cfg, bool ordered, bool canStop) {
  if (cfg.timeout <= 0 || cfg.timeout > 9223372036854LL)
    throw std::invalid_argument("CallGroup " + cfg.name + " requires a positive, representable timeout");
  if (cfg.callMode != "Parallel" && cfg.callMode != "Sequential")
    throw std::invalid_argument("CallGroup " + cfg.name + " has an unknown call mode");
  if (ordered && cfg.callMode == "Parallel")
    throw std::invalid_argument("CallGroup " + cfg.name + " request methods read earlier results");
  if (cfg.stopEarly && !canStop)
    throw std::invalid_argument("CallGroup " + cfg.name + " cannot stop early without a done method");
  return {cfg.callMode == "Sequential", cfg.stopEarly, std::chrono::milliseconds(cfg.timeout)};
}

class CallGroupContext final {
  std::stop_source stop_;
  std::atomic<bool> stopped_{false};
 public:
  CallGroupContext(MessageContext parent, std::chrono::milliseconds timeout)
      : context(parent.withExternalCancellation(stop_.get_token())) {
    const auto now = std::chrono::steady_clock::now();
    const auto remaining = std::chrono::steady_clock::time_point::max() - now;
    const auto duration = std::chrono::duration_cast<std::chrono::steady_clock::duration>(timeout);
    const auto deadline = now + std::min(duration, remaining);
    if (!parent.deadline() || deadline < *parent.deadline()) context = context.withDeadline(deadline);
  }
  ~CallGroupContext() { stop_.request_stop(); }
  MessageContext context;
  void stop() { stopped_.store(true, std::memory_order_release); stop_.request_stop(); }
  [[nodiscard]] bool stopped() const noexcept { return stopped_.load(std::memory_order_acquire); }
  // Tells why the group ended; empty while it runs. cause is the failure of a
  // call that was running then: a SubStream reports any end as a cancellation.
  [[nodiscard]] std::exception_ptr error(std::exception_ptr cause = {}) const {
    if (stopped())
      return std::make_exception_ptr(CallError(CallErrorKind::Stopped, "call group was stopped by its function", std::move(cause)));
    if (context.deadline() && *context.deadline() <= std::chrono::steady_clock::now())
      return std::make_exception_ptr(CallError(CallErrorKind::DeadlineExceeded, "call group deadline exceeded", std::move(cause)));
    if (context.cancelled())
      return std::make_exception_ptr(CallError(CallErrorKind::Cancelled, "request cancelled", std::move(cause)));
    return {};
  }
};

inline std::exception_ptr callNotStarted(std::exception_ptr cause, std::exception_ptr requestError = {}) {
  return std::make_exception_ptr(CallError(CallErrorKind::NotStarted, "call was not started", std::move(cause), std::move(requestError)));
}
}  // namespace detail

// The result accessor and the typed request are generated from each call.
template <typename T, typename S>
struct GroupCall final {
  using Write = std::function<void(S&)>;
  std::shared_ptr<ISubStreamEntry> entry;
  std::function<boost::asio::awaitable<Write>(detail::CallGroupContext&, const T&, const S&)> run;
  bool ordered{};
};

namespace detail {
template <bool Ordered, typename T, typename S, typename A, typename V, typename Request>
GroupCall<T, S> bindGroupCall(std::shared_ptr<ISubStreamHandle<A, V>> entry, Request request, CallResult<V> S::*slot) {
  if (!entry || !slot) throw std::invalid_argument("incomplete CallGroup call");
  return {entry, [entry, request = std::move(request), slot](CallGroupContext& context, const T& value,
      const S& results) -> boost::asio::awaitable<typename GroupCall<T, S>::Write> {
    auto outcome = std::make_shared<CallResult<V>>();
    if (auto failure = context.error()) {
      outcome->err = callNotStarted(std::move(failure));
    } else {
      std::optional<A> argument;
      std::exception_ptr requestError;
      try {
        if constexpr (Ordered) argument.emplace(co_await request(context.context, value, results));
        else argument.emplace(co_await request(context.context, value));
      } catch (const std::exception&) { requestError = std::current_exception(); }
      if (auto failure = context.error()) {
        outcome->err = callNotStarted(std::move(failure), std::move(requestError));
      } else if (requestError) {
        outcome->err = std::move(requestError);
      } else {
        auto collector = std::make_shared<SubStreamCollectorFunc<V>>(
          [outcome](MessageContext, const V& response) -> boost::asio::awaitable<bool> {
            outcome->value.emplace(response);
            co_return true;
          });
        try {
          co_await entry->consume(context.context, Payload<A>::make(std::move(*argument)), std::move(collector));
          outcome->err = {};
        } catch (const std::exception&) {
          auto failure = std::current_exception();
          outcome->err = context.error(failure);
          if (!outcome->err) outcome->err = std::move(failure);
        }
      }
    }
    co_return [outcome = std::move(outcome), slot](S& results) { results.*slot = std::move(*outcome); };
  }, Ordered};
}
}  // namespace detail

template <typename T, typename S, typename A, typename V, typename Request>
GroupCall<T, S> makeGroupCall(std::shared_ptr<ISubStreamHandle<A, V>> entry, Request request, CallResult<V> S::*slot) {
  return detail::bindGroupCall<false, T, S>(std::move(entry), std::move(request), slot);
}

template <typename T, typename S, typename A, typename V, typename Request>
GroupCall<T, S> makeOrderedGroupCall(std::shared_ptr<ISubStreamHandle<A, V>> entry, Request request, CallResult<V> S::*slot) {
  return detail::bindGroupCall<true, T, S>(std::move(entry), std::move(request), slot);
}

}  // namespace servicelib
