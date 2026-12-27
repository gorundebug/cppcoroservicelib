// A callable graph that runs inside a transaction of its endpoint.
#pragma once

#include <atomic>
#include <exception>
#include <memory>
#include <optional>
#include <stdexcept>
#include <utility>

#include <boost/asio/awaitable.hpp>
#include <boost/asio/cancellation_state.hpp>
#include <boost/asio/co_spawn.hpp>
#include <boost/asio/this_coro.hpp>
#include <boost/asio/use_awaitable.hpp>

#include <servicelib/operators/callable.inl>
#include <servicelib/runtime/config/stream_types.hpp>
#include <servicelib/runtime/detail/mutex.hpp>
#include <servicelib/runtime/detail/sync.hpp>
#include <servicelib/runtime/transaction.hpp>

namespace servicelib {
namespace detail {

template <typename R>
class TransactionCall final {
 public:
  TransactionCall(MessageContext caller, std::shared_ptr<TransactionCollector<R>> collector,
                  TransactionDecided decided)
      : caller_(std::move(caller)), collector_(std::move(collector)), decided_(std::move(decided)) {}

  void finish() noexcept {
    decided_->store(true, std::memory_order_release);
    done_.Send();
  }

  // Calls the collector even after the deadline: the application decides.
  [[nodiscard]] boost::asio::awaitable<void> deliver(const R& value) {
    if (decided_->load(std::memory_order_acquire)) co_return;
    const auto lock = co_await callbackMutex_.lock();
    if (decided_->load(std::memory_order_acquire)) co_return;
    try {
      decision_ = co_await collector_->out(*caller_, value);
    } catch (...) {
      error_ = std::current_exception();
      finish();
      co_return;
    }
    if (decision_ != TransactionDecision::kContinue) finish();
  }

  // The end of the context ends the waiting. Until then a running body can still
  // bring a result.
  [[nodiscard]] boost::asio::awaitable<TransactionDecision> wait() {
    std::exception_ptr interrupted;
    try {
      co_await done_.AsyncWait(*caller_);
    } catch (...) {
      interrupted = std::current_exception();
    }
    finish();
    // A collector that has already started still decides.
    co_await boost::asio::this_coro::reset_cancellation_state(
        boost::asio::disable_cancellation());
    const auto lock = co_await callbackMutex_.lock();
    if (error_) std::rethrow_exception(error_);
    if (interrupted && decision_ == TransactionDecision::kContinue)
      std::rethrow_exception(interrupted);
    co_return decision_;
  }

  [[nodiscard]] boost::asio::awaitable<void> close() {
    finish();
    const auto lock = co_await callbackMutex_.lock();
    collector_.reset();
    caller_.reset();
    error_ = {};
  }

 private:
  Mutex callbackMutex_;
  SingleUseEvent done_;
  std::optional<MessageContext> caller_;
  std::shared_ptr<TransactionCollector<R>> collector_;
  TransactionDecided decided_;
  std::exception_ptr error_;
  TransactionDecision decision_{TransactionDecision::kContinue};
};

}  // namespace detail

template <typename T, typename R, typename Context>
class TransactionStream final
    : public CallableStream<T, R, Context, detail::TransactionCall<R>>,
      public ITransaction<T, R>,
      public ITransactionStream<T> {
  using Call = detail::TransactionCall<R>;
  using Base = CallableStream<T, R, Context, Call>;

  class Body final : public ITransactionBody<T> {
   public:
    Body(TransactionStream& stream, std::shared_ptr<TransactionCollector<R>> collector)
        : stream_(stream), collector_(std::move(collector)) {}

    [[nodiscard]] boost::asio::awaitable<TransactionDecision> run(
        MessageContext context, MessageContext caller, Payload<T> value,
        TransactionDecided decided) override {
      auto call = std::make_shared<Call>(std::move(caller), collector_, std::move(decided));
      struct Guard final {
        std::shared_ptr<Call> call;
        ~Guard() { call->finish(); }
      } guard{call};
      auto decision = TransactionDecision::kContinue;
      std::exception_ptr error;
      try {
        co_await stream_.invoke(std::move(context), std::move(value), call, "stream.transaction");
        decision = co_await call->wait();
      } catch (...) {
        error = std::current_exception();
      }
      co_await boost::asio::this_coro::reset_cancellation_state(
          boost::asio::disable_cancellation());
      co_await call->close();
      if (error) std::rethrow_exception(error);
      co_return decision;
    }

   private:
    TransactionStream& stream_;
    std::shared_ptr<TransactionCollector<R>> collector_;
  };

 public:
  using Base::consume;

  static std::shared_ptr<TransactionStream> make(
      const config::TransactionStreamConfig& config, IRuntimeEnvironment& environment) {
    auto entry = std::shared_ptr<TransactionStream>(new TransactionStream(config, environment));
    environment.registerStream(entry);
    return entry;
  }
  ~TransactionStream() override = default;

  [[nodiscard]] boost::asio::awaitable<void> consume(
      MessageContext context, Payload<T> value,
      std::shared_ptr<TransactionCollector<R>> collector) override {
    if (!collector) throw std::invalid_argument("Transaction collector is null");
    this->checkBuilt();
    if (!endpoint_) throw std::logic_error("Transaction endpoint must be configured");
    [[maybe_unused]] auto invocation = this->context().beginInputInvocation();
    Body body(*this, std::move(collector));
    // Its end is not cancellable. With its own cancellation state that does not
    // change the caller, who still sees the cancellation afterwards.
    co_await boost::asio::co_spawn(
        co_await boost::asio::this_coro::executor,
        endpoint_->runTransaction(std::move(context), std::move(value), body),
        boost::asio::use_awaitable);
  }

  void setTransactionEndpoint(std::shared_ptr<ITransactionEndpoint<T>> endpoint) override {
    if (!endpoint) throw std::invalid_argument("Transaction endpoint is null");
    if (endpoint_) throw std::logic_error("Transaction endpoint is already set");
    endpoint_ = std::move(endpoint);
  }

  [[nodiscard]] IRuntimeEnvironment& environment() const override { return *this->getEnv(); }
  [[nodiscard]] int endpointId() const noexcept override { return endpointId_; }
  [[nodiscard]] const std::string& transactionName() const noexcept override {
    return this->getName();
  }

 private:
  TransactionStream(const config::TransactionStreamConfig& config, IRuntimeEnvironment& environment)
      : Base("Transaction", config, environment), endpointId_(config.idEndpoint) {}

  int endpointId_;
  std::shared_ptr<ITransactionEndpoint<T>> endpoint_;
};

template <typename T, typename R, typename Context>
std::shared_ptr<TransactionStream<T, R, Context>> makeTransaction(
    const config::TransactionStreamConfig& config, IRuntimeEnvironment& environment) {
  return TransactionStream<T, R, Context>::make(config, environment);
}

}  // namespace servicelib
