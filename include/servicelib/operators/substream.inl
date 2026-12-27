// Service-local callable graph. Results return through the existing source.
#pragma once

#include <atomic>
#include <exception>
#include <memory>
#include <mutex>
#include <optional>
#include <stdexcept>
#include <stop_token>
#include <vector>

#include <boost/asio/this_coro.hpp>
#include <boost/asio/cancellation_state.hpp>

#include <servicelib/operators/callable.inl>
#include <servicelib/runtime/common.hpp>
#include <servicelib/runtime/detail/sync.hpp>
#include <servicelib/runtime/detail/mutex.hpp>

namespace servicelib {
namespace detail {

template <typename R>
class SubStreamCall final {
 public:
  SubStreamCall(MessageContext context,
                std::shared_ptr<SubStreamCollector<R>> collector)
      : context_(std::move(context)), collector_(std::move(collector)) {}

  void close() noexcept {
    closed_.store(true, std::memory_order_release);
    done_.Send();
  }

  [[nodiscard]] boost::asio::awaitable<void> deliver(const R& value) {
    auto lock = co_await callbackMutex_.lock();
    if (closed_.load(std::memory_order_acquire)) co_return;
    if (context_->cancelled()) { close(); co_return; }
    try {
      if (co_await collector_->out(*context_, value)) {
        // Cancellation stops new deliveries, not an admitted successful callback.
        completed_ = true;
        closed_.store(true, std::memory_order_release);
        done_.Send();
      }
    } catch (...) {
      error_ = std::current_exception();
      close();
    }
  }

  [[nodiscard]] boost::asio::awaitable<void> wait(MessageContext context) {
    co_await done_.AsyncWait(std::move(context));
    if (!done_.IsReady()) close();
    auto lock = co_await callbackMutex_.lock();
    collector_.reset();
    context_.reset();
    if (error_) std::rethrow_exception(error_);
    if (!completed_) throw std::runtime_error("SubStream invocation cancelled");
  }

  [[nodiscard]] boost::asio::awaitable<void> cleanup() {
    close();
    auto lock = co_await callbackMutex_.lock();
    collector_.reset();
    context_.reset();
    error_ = {};
  }

 private:
  std::atomic<bool> closed_{false};
  Mutex callbackMutex_;
  SingleUseEvent done_;
  std::optional<MessageContext> context_;
  std::shared_ptr<SubStreamCollector<R>> collector_;
  std::exception_ptr error_;
  bool completed_{};
};
}  // namespace detail

template <typename T, typename R, typename Context>
class SubStream final : public CallableStream<T, R, Context, detail::SubStreamCall<R>>,
                        public ISubStream<T, R> {
  using Call = detail::SubStreamCall<R>;
  using Base = CallableStream<T, R, Context, Call>;

 public:
  using Base::consume;

  static std::shared_ptr<SubStream> make(const config::SubStreamConfig& config,
                                        IRuntimeEnvironment& environment) {
    auto stream = std::shared_ptr<SubStream>(new SubStream(config, environment));
    environment.registerStream(stream);
    return stream;
  }
  ~SubStream() override = default;

  [[nodiscard]] boost::asio::awaitable<void> consume(MessageContext context, Payload<T> value,
               std::shared_ptr<SubStreamCollector<R>> collector) override {
    if (context.cancelled()) throw std::runtime_error("SubStream invocation cancelled");
    if (!collector) throw std::invalid_argument("SubStream collector is required");
    this->checkBuilt();
    [[maybe_unused]] auto invocation = this->context().beginInputInvocation();
    auto call = std::make_shared<Call>(context, std::move(collector));
    struct Guard {
      std::shared_ptr<Call> call;
      ~Guard() { call->close(); }
    } guard{call};
    const auto cancel = [call] { call->close(); };
    using StopCallback = std::stop_callback<decltype(cancel)>;
    std::optional<StopCallback> cancellation;
    if (context.stopToken().stop_possible()) cancellation.emplace(context.stopToken(), cancel);
    std::vector<std::unique_ptr<StopCallback>> externalCancellations;
    for (const auto& token : context.externalStopTokens()) {
      if (token.stop_possible()) externalCancellations.push_back(std::make_unique<StopCallback>(token, cancel));
    }
    std::exception_ptr error;
    try {
      co_await this->invoke(context, std::move(value), call, "stream.substream");
      co_await call->wait(context);
    } catch (...) {
      error = std::current_exception();
    }
    // Cleanup must wait for an admitted collector, even when this invocation
    // was cancelled. Its callback and context cannot be destroyed mid-call.
    co_await boost::asio::this_coro::reset_cancellation_state(
        boost::asio::disable_cancellation());
    co_await call->cleanup();
    if (error) std::rethrow_exception(error);
  }

 private:
  SubStream(const config::SubStreamConfig& config, IRuntimeEnvironment& environment)
      : Base("SubStream", config, environment) {}
};

template <typename T, typename R, typename Context>
std::shared_ptr<SubStream<T, R, Context>> makeSubStream(
    const config::SubStreamConfig& config, IRuntimeEnvironment& environment) {
  return SubStream<T, R, Context>::make(config, environment);
}
}  // namespace servicelib
