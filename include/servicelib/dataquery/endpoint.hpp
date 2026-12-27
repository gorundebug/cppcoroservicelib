#pragma once
#include <system_error>

#include <exception>
#include <servicelib/dataquery/metrics.hpp>
#include <servicelib/dataquery/transaction.hpp>
#include <functional>
#include <memory>
#include <optional>
#include <utility>
#include <type_traits>
#include <vector>
#include <servicelib/runtime/query.hpp>
#include <servicelib/runtime/datasink.hpp>
#include <boost/asio/this_coro.hpp>
#include <boost/asio/cancellation_state.hpp>
#include <boost/asio/co_spawn.hpp>
#include <boost/asio/use_awaitable.hpp>

namespace servicelib::dataquery {

// SDK-owned framework access for one Query invocation. Reuse the common
// result/error context; retain the actual Query boundary, never a fake Sink.
// A callback may borrow this context only through EndRequest. Emitted graph work
// has its own received invocation context and may continue asynchronously.
template <typename T, typename R, typename E = std::exception_ptr>
class StreamContext final : public SinkStreamContext<T, R, E> {
 public:
  using Base = SinkStreamContext<T, R, E>;
  StreamContext(QueryEndpointStream<T, R, E>& stream,
                typename Base::ResultOutput result, typename Base::ErrorOutput error)
      : Base(std::move(result), std::move(error)), stream_(stream) {}
  StreamContext(const StreamContext&) = delete;
  StreamContext& operator=(const StreamContext&) = delete;
  [[nodiscard]] QueryStreamIdentity& stream() const noexcept { return stream_; }
  [[nodiscard]] IServiceEnvironment& environment() const { return stream_.environment(); }
  [[nodiscard]] log::Logger& logger() const { return environment().getLogger(); }
 private:
  QueryEndpointStream<T, R, E>& stream_;
};

namespace detail {

// Keeps results while the connection of a transaction is busy. Links are
// synchronous by default, so the next operation may start inside an emission.
template <typename T, typename R, typename E>
class Emissions final {
 public:
  using Context = StreamContext<T, R, E>;

  Emissions(QueryEndpointStream<T, R, E>& stream, const Context& output)
      : output_(output),
        context_(stream, keep<R>([this](MessageContext context, Payload<R> value) {
                   return output_.collect(std::move(context), std::move(value));
                 }),
                 keep<E>([this](MessageContext context, Payload<E> value) {
                   return output_.collectError(std::move(context), std::move(value));
                 })) {}

  [[nodiscard]] Context& context() noexcept { return context_; }

  [[nodiscard]] boost::asio::awaitable<void> deliver() {
    const auto pending = std::exchange(pending_, {});
    for (const auto& emission : pending) co_await emission();
  }

 private:
  template <typename Value, typename Output>
  std::function<boost::asio::awaitable<void>(MessageContext, Payload<Value>)> keep(Output output) {
    return [this, output](MessageContext context, Payload<Value> value) -> boost::asio::awaitable<void> {
      pending_.push_back([output, context = std::move(context), value = std::move(value)] {
        return output(context, value);
      });
      co_return;
    };
  }

  const Context& output_;
  std::vector<std::function<boost::asio::awaitable<void>()>> pending_;
  Context context_;
};

}  // namespace detail

// Handler supplies State, beginRequest and endRequest. Operation executes native
// I/O and closes its cursor/body before returning, including when it throws.
// End runs only after successful beginRequest; failed begin owns partial cleanup.
// StreamContext is supplied in every callback; no completion is emitted automatically.
//
// An operation that can run inside a transaction also supplies
//   std::shared_ptr<TransactionScope> transaction(const MessageContext& invocation, stream);
//   awaitable<void> execute(NativeTransaction&, const MessageContext&, sc, state, input, handler);
// Its results then leave after the connection is free. When the graph behind them
// fails, the operation did not: the failure goes to the producer of the message.
template <typename T, typename R, typename E, typename Handler, typename Operation>
class Endpoint final {
 public:
  using State = typename std::remove_reference_t<Handler>::State;
  Endpoint(QueryEndpointStream<T, R, E>& stream, Handler handler, Operation operation)
      : stream_(stream), handler_(std::forward<Handler>(handler)), operation_(std::move(operation)), metrics_(EndpointMetrics::forStream(stream)) {}

  boost::asio::awaitable<void> consume(MessageContext context, Payload<T> payload) {
    if (!TransactionScope::current(context)) {
      co_await process(std::move(context), std::move(payload));
      co_return;
    }
    // EndRequest is not cancellable. The body of the transaction stays so: with
    // its own cancellation state the operation does not change that of the body.
    co_await boost::asio::co_spawn(co_await boost::asio::this_coro::executor,
                                   process(std::move(context), std::move(payload)),
                                   boost::asio::use_awaitable);
  }

 private:
  boost::asio::awaitable<void> process(MessageContext context, Payload<T> payload) {
    EndpointMetrics::Request observation(metrics_);
    // Native deadlines/cancellation bound IO, not the queued graph lifetime.
    const auto invocation = context;
    StreamContext<T, R, E> sc(stream_, [this, emit = stream_.resultOutput(), invocation](MessageContext, Payload<R> result) -> boost::asio::awaitable<void> {
          metrics_.result();
          co_await emit(invocation, std::move(result));
        },
        [emit = stream_.errorOutput(), invocation](MessageContext, Payload<E> error) -> boost::asio::awaitable<void> {
          co_await emit(invocation, std::move(error));
        });
    std::optional<BeginRequest<State>> begun;
    std::exception_ptr error;
    bool began = false;
    bool deliveryFailed = false;
    try {
      begun.emplace(co_await handler_.beginRequest(context, sc));
      context = begun->context;
      error = begun->error;
      if (!error) {
        began = true;
        if (context.cancelled()) throw std::system_error(std::make_error_code(std::errc::operation_canceled), "Query cancelled");
        std::shared_ptr<TransactionScope> scope;
        if constexpr (kTransactional) {
          scope = operation_.transaction(invocation, stream_);
          if (scope) {
            co_await runInTransaction(*scope, invocation, context, sc, begun->state, payload.get(),
                                      deliveryFailed);
          }
        }
        if constexpr (requires { operation_.execute(context, sc, begun->state, payload.get(), handler_); }) {
          if (!scope) co_await operation_.execute(context, sc, begun->state, payload.get(), handler_);
        }
      }
    } catch (...) {
      error = std::current_exception();
    }
    observation.outcome(error, context.cancelled());
    co_await boost::asio::this_coro::reset_cancellation_state(boost::asio::disable_cancellation());
    if (deliveryFailed) {
      StreamContext<T, R, E> closed(stream_, {}, {});
      co_await handler_.endRequest(context, closed, error, &begun->state);
      std::rethrow_exception(error);
    }
    if (began) co_await handler_.endRequest(context, sc, error, &begun->state);
  }

  static constexpr bool kTransactional =
      requires(Operation& operation, const MessageContext& invocation,
               QueryEndpointStream<T, R, E>& stream) { operation.transaction(invocation, stream); };

  boost::asio::awaitable<void> runInTransaction(
      TransactionScope& scope, const MessageContext& invocation, const MessageContext& context,
      const StreamContext<T, R, E>& sc, State& state, const T& input, bool& deliveryFailed) {
    detail::Emissions<T, R, E> emissions(stream_, sc);
    std::exception_ptr error;
    try {
      co_await scope.operation(
          invocation, context,
          [&](NativeTransaction& native, const MessageContext& bounded) {
            return operation_.execute(native, bounded, emissions.context(), state, input, handler_);
          });
    } catch (...) {
      error = std::current_exception();
    }
    try {
      co_await emissions.deliver();
    } catch (...) {
      deliveryFailed = true;
      throw;
    }
    if (error) std::rethrow_exception(error);
  }

  QueryEndpointStream<T, R, E>& stream_;
  Handler handler_;
  Operation operation_;
  EndpointMetrics metrics_;
};

}  // namespace servicelib::dataquery
