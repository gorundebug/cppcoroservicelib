/*
 * Copyright (c) 2026 Sergey Alexeev
 * Email: sergeyalexeev@yahoo.com
 *
 * Licensed under the MIT License. See the
 * [LICENSE](https://opensource.org/licenses/MIT) file for details.
 */
#pragma once

#include <functional>
#include <atomic>
#include <optional>
#include <system_error>
#include <memory>
#include <mutex>
#include <string>
#include <string_view>
#include <stdexcept>
#include <unordered_map>
#include <utility>

#include <servicelib/runtime/context.hpp>
#include <servicelib/runtime/detail/sync.hpp>
#include <servicelib/runtime/environment.hpp>
#include <servicelib/runtime/payload.hpp>
#include <servicelib/runtime/schedule.hpp>
#include <servicelib/datasource/cron/context.hpp>
#include <boost/asio/this_coro.hpp>
#include <boost/asio/cancellation_state.hpp>

namespace servicelib {
template <typename T, typename R, typename E, typename Context>
class InputStream;
}

namespace servicelib::datasource::cron {

namespace detail {

inline MessageContext OccurrenceContext(const Context& owner) {
  auto context = MessageContext{}.withStopToken(owner.stopToken())
                     .withDeadline(owner.deadline())
                     .withSampling(owner.samplingEnabled());
  for (const auto& token : owner.externalStopTokens()) {
    context = std::move(context).withExternalCancellation(token);
  }
  return context;
}

inline boost::asio::awaitable<bool> WaitForDrain(
    Context context, std::shared_ptr<servicelib::detail::SingleUseEvent> notification) {
  co_await notification->AsyncWait(context);
  co_return notification->IsReady();
}

class ResultWaiter final {
 public:
  enum class Completion { kCompleted, kMissing, kDuplicate };

  struct Pending final {
    std::mutex mutex;
    servicelib::detail::SingleUseEvent completed;
    bool done{};
  };

  std::shared_ptr<Pending> begin(const std::string& streamId) {
    if (streamId.empty()) throw std::invalid_argument("cron activation has no stream ID");
    auto pending = std::make_shared<Pending>();
    std::lock_guard lock(mutex_);
    if (!pending_.emplace(streamId, pending).second) {
      throw std::logic_error("duplicate active cron stream ID: " + streamId);
    }
    return pending;
  }

  Completion complete(std::string_view streamId) {
    std::shared_ptr<Pending> pending;
    {
      std::lock_guard lock(mutex_);
      const auto found = pending_.find(std::string{streamId});
      if (found == pending_.end()) return Completion::kMissing;
      pending = found->second;
    }
    {
      std::lock_guard lock(pending->mutex);
      if (pending->done) return Completion::kDuplicate;
      pending->done = true;
    }
    pending->completed.Send();
    return Completion::kCompleted;
  }

  boost::asio::awaitable<void> wait(std::string streamId,
                                    std::shared_ptr<Pending> pending,
                                    const Context* context = nullptr) {
    try {
      if (context) {
        co_await pending->completed.AsyncWait(*context);
      } else {
        co_await pending->completed.AsyncWait();
      }
      if (!pending->completed.IsReady()) {
        throw std::system_error(std::make_error_code(std::errc::operation_canceled),
                                "cron result wait cancelled or expired");
      }
    } catch (...) {
      erase(streamId, pending);
      throw;
    }
    erase(streamId, pending);
  }

  void cancel(const std::string& streamId,
              const std::shared_ptr<Pending>& pending) noexcept {
    erase(streamId, pending);
  }

 private:
  void erase(const std::string& streamId,
             const std::shared_ptr<Pending>& pending) noexcept {
    std::lock_guard lock(mutex_);
    const auto found = pending_.find(streamId);
    if (found != pending_.end() && found->second == pending) pending_.erase(found);
  }

  std::mutex mutex_;
  std::unordered_map<std::string, std::shared_ptr<Pending>> pending_;
};


}  // namespace detail

// Converts the portable five-field UTC expression to libcron's six-field
// syntax. libcron remains the parser and occurrence evaluator.
std::string ToLibcronExpression(const std::string& expression);

class Endpoint final {
 public:
  using Output = std::function<boost::asio::awaitable<void>(MessageContext, Payload<ScheduleTrigger>)>;

  template <typename T, typename R, typename E, typename ExecutionContext,
            typename Function>
  static std::shared_ptr<Endpoint> make(IServiceEnvironment& environment,
                                        InputStream<T, R, E, ExecutionContext>& input,
                                        Function& function) {
    using InputStreamType = InputStream<T, R, E, ExecutionContext>;
    const bool hasResult = input.getResultStream() != nullptr;
    auto waiter = std::make_shared<detail::ResultWaiter>();
    auto endpoint = std::shared_ptr<Endpoint>(new Endpoint(
        environment, input.getEndpointId(), hasResult, waiter,
        [input = &input, function = &function, waiter, hasResult, &environment](
            MessageContext context, Payload<ScheduleTrigger> trigger) -> boost::asio::awaitable<void> {
          std::atomic<bool> accepting{true};
          StreamContext<InputStreamType, T, R, E> sc(
              *input, environment,
              [input, &accepting](MessageContext work, Payload<T> value) -> boost::asio::awaitable<void> {
                if (accepting.load()) co_await input->consume(std::move(work), std::move(value));
              },
              [input, &accepting](MessageContext work, Payload<E> value) -> boost::asio::awaitable<void> {
                if (accepting.load()) co_await input->getErrorStream().emit(std::move(work), std::move(value));
              });
          // As with other source endpoints, a rejected Begin owns its partial cleanup.
          auto begun = co_await function->beginRequest(context, sc);
          context = begun.context;
          const std::string streamId{context.streamId()};
          std::shared_ptr<detail::ResultWaiter::Pending> pending;
          std::exception_ptr failure;
          try {
            if (context.cancelled()) throw std::system_error(
                std::make_error_code(std::errc::operation_canceled), "cron request cancelled");
            if (hasResult) pending = waiter->begin(streamId);
            co_await function->consumeMessage(context, sc, begun.state, trigger.get());
            if (pending) co_await waiter->wait(streamId, pending, &context);
          } catch (...) {
            if (pending) waiter->cancel(streamId, pending);
            failure = std::current_exception();
          }
          accepting.store(false);
          co_await boost::asio::this_coro::reset_cancellation_state(boost::asio::disable_cancellation());
          co_await function->endRequest(context, sc, failure, begun.state);
          if (failure) std::rethrow_exception(failure);
        }));
    if (hasResult) {
      input.setResultConsumer(
          [endpoint = std::weak_ptr<Endpoint>{endpoint}](MessageContext context,
                                                         Payload<R>) -> boost::asio::awaitable<void> {
            if (auto locked = endpoint.lock()) {
              locked->completeResult(context.streamId());
            }
            co_return;
          });
    }
    return endpoint;
  }

  Endpoint(const Endpoint&) = delete;
  Endpoint& operator=(const Endpoint&) = delete;
  ~Endpoint();

  [[nodiscard]] int id() const noexcept;
  [[nodiscard]] const std::string& name() const noexcept;

 private:
  friend class LibcronDataSource;
  struct Impl;

  Endpoint(IServiceEnvironment& environment, int endpointId, bool hasResult,
           std::shared_ptr<detail::ResultWaiter> waiter, Output output);
  void completeResult(std::string_view streamId) noexcept;

  std::unique_ptr<Impl> impl_;
};

class LibcronDataSource final {
 public:
  static std::shared_ptr<LibcronDataSource> make(
      IServiceEnvironment& environment, int connectorId);

  LibcronDataSource(const LibcronDataSource&) = delete;
  LibcronDataSource& operator=(const LibcronDataSource&) = delete;
  ~LibcronDataSource();

  void addEndpoint(std::shared_ptr<Endpoint> endpoint);
  boost::asio::awaitable<void> start(Context context);
  boost::asio::awaitable<void> stop(Context context);

  [[nodiscard]] int id() const noexcept;
  [[nodiscard]] const std::string& getName() const noexcept;

 private:
  struct Impl;

  LibcronDataSource(IServiceEnvironment& environment, int connectorId);

  std::unique_ptr<Impl> impl_;
};

}  // namespace servicelib::datasource::cron
