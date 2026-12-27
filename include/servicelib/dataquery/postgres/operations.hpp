#pragma once
#include <servicelib/dataquery/endpoint.hpp>
#include <servicelib/dataquery/postgres/pool.hpp>
#include <servicelib/dataquery/postgres/transaction.hpp>

namespace servicelib::dataquery::postgres {
namespace detail {
template <bool IsRows, typename Context, typename State, typename T, typename Handler>
boost::asio::awaitable<void> run(Connection& connection, const MessageContext& context, Context& sc,
                                 State& state, const T& input, Handler& handler) {
  const auto statement = co_await handler.buildQuery(context, sc, state, input);
  auto receive = [&](PGresult& result) -> boost::asio::awaitable<void> {
    if constexpr (IsRows) co_await handler.handleRow(context, sc, state, result);
    else co_await handler.handleResult(context, sc, state, result);
  };
  co_await connection.query(context, statement, IsRows, Readiness{}, receive, true);
}

inline MessageContext operationContext(MessageContext context, std::chrono::milliseconds timeout) {
  if (timeout == std::chrono::milliseconds::zero()) return context;
  const auto deadline = std::chrono::steady_clock::now() + timeout;
  if (!context.deadline() || deadline < *context.deadline()) return context.withDeadline(deadline);
  return context;
}
}  // namespace detail

// buildQuery constructs Statement in application code. Native result references
// are invocation-scoped; copy the desired fields before returning from the mapper.
template <bool IsRows>
class Operation final {
 public:
  Operation(std::shared_ptr<Pool> pool, std::chrono::milliseconds timeout)
      : pool_(std::move(pool)), timeout_(timeout) {
    if (!pool_ || timeout_ < std::chrono::milliseconds::zero())
      throw std::invalid_argument("PostgreSQL Query requires pool and nonnegative operation timeout");
  }

  // An open transaction of this pool is joined.
  template <typename Stream>
  std::shared_ptr<TransactionScope> transaction(const MessageContext& invocation, Stream&) const {
    return TransactionScope::find(invocation, pool_.get());
  }

  template <typename Context, typename State, typename T, typename Handler>
  boost::asio::awaitable<void> execute(NativeTransaction& native, const MessageContext& context,
                                      Context& sc, State& state, const T& input, Handler& handler) {
    return detail::run<IsRows>(detail::connection(native), context, sc, state, input, handler);
  }

  template <typename State, typename T, typename Handler, typename R, typename E>
  boost::asio::awaitable<void> execute(MessageContext context, StreamContext<T, R, E>& sc, State& state, const T& input,
                                      Handler& handler) {
    context = detail::operationContext(std::move(context), timeout_);
    auto statement = co_await handler.buildQuery(context, sc, state, input);
    auto lease = co_await pool_->acquire(context);
    auto receive = [&](PGresult& result) -> boost::asio::awaitable<void> {
      if constexpr (IsRows) co_await handler.handleRow(context, sc, state, result);
      else co_await handler.handleResult(context, sc, state, result);
    };
    Readiness readiness;
    co_await lease.connection().query(context, statement, IsRows, readiness, receive);
    // The lease and all native results leave scope before Endpoint calls EndRequest.
  }
 private:
  std::shared_ptr<Pool> pool_;
  std::chrono::milliseconds timeout_;
};
using Rows = Operation<true>;
using Execute = Operation<false>;

// The operation of a Statement uses the connection of the innermost open
// transaction. It has the same handler as a Query.
template <bool IsRows>
class StatementOperation final {
 public:
  template <typename Stream>
  std::shared_ptr<TransactionScope> transaction(const MessageContext& invocation,
                                                Stream& stream) const {
    return TransactionScope::require(invocation, stream, stream.environment());
  }

  template <typename Context, typename State, typename T, typename Handler>
  boost::asio::awaitable<void> execute(NativeTransaction& native, const MessageContext& context,
                                      Context& sc, State& state, const T& input, Handler& handler) {
    return detail::run<IsRows>(detail::connection(native), context, sc, state, input, handler);
  }
};
using RowsStatement = StatementOperation<true>;
using ExecuteStatement = StatementOperation<false>;
}  // namespace servicelib::dataquery::postgres
