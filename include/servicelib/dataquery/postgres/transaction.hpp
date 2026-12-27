// Transactions of one PostgreSQL pool.
#pragma once

#include <chrono>
#include <exception>
#include <memory>
#include <optional>
#include <stdexcept>
#include <string>
#include <string_view>
#include <utility>

#include <servicelib/dataquery/postgres/pool.hpp>
#include <servicelib/dataquery/transaction.hpp>
#include <servicelib/runtime/config/query.hpp>

namespace servicelib::dataquery::postgres {

// Read from the endpoint for every call; beginRequest may change them.
struct TransactionOptions final {
  // Without a level the default of the database applies.
  std::optional<config::TransactionIsolationLevel> isolationLevel;
  bool readOnly{};
};

namespace detail {

inline bool isConflict(std::string_view state) { return state == "40001" || state == "40P01"; }

// No answer, a connection failure or a server that is shutting down.
inline bool isConnectionLost(std::string_view state) {
  return state.empty() || state.starts_with("08") || state == "57P01" || state == "57P02" ||
         state == "57P03" || state == "57P04";
}

// Runs a command of the transaction itself and returns its tag.
inline boost::asio::awaitable<std::string> command(Connection& connection, MessageContext context,
                                                   std::string sql) {
  std::string tag;
  auto receive = [&](PGresult& result) -> boost::asio::awaitable<void> {
    tag = PQcmdStatus(&result);
    co_return;
  };
  const Statement statement{std::move(sql), {}};
  co_await connection.query(context, statement, false, Readiness{}, receive, true);
  co_return tag;
}

// The pool closes a returned connection whose transaction has not ended.
class PostgreSQLTransaction final : public NativeTransaction {
 public:
  PostgreSQLTransaction(std::string name, Pool::Lease lease,
                        std::chrono::milliseconds operationTimeout)
      : name_(std::move(name)), lease_(std::move(lease)), operationTimeout_(operationTimeout) {}

  [[nodiscard]] Connection& connection() const { return lease_.connection(); }

  [[nodiscard]] std::chrono::milliseconds operationTimeout() const noexcept override {
    return operationTimeout_;
  }

  boost::asio::awaitable<void> commit(MessageContext context) override {
    if (connection().transactionStatus() == PQTRANS_IDLE)
      throw TransactionOutcomeUnknownError(
          name_, std::make_exception_ptr(std::runtime_error(
                     "an operation ended the transaction with its own SQL")));
    std::string tag;
    try {
      tag = co_await command(connection(), std::move(context), "COMMIT");
    } catch (const Error& error) {
      const auto cause = std::current_exception();
      if (isConflict(error.sqlState)) throw TransactionConflictError(name_, cause);
      // 40003: the server itself does not know the completion.
      if (isConnectionLost(error.sqlState) || error.sqlState == "40003")
        throw TransactionOutcomeUnknownError(name_, cause);
      throw TransactionCommitError(name_, cause);
    }
    // The server answers COMMIT of a failed transaction with a rollback.
    if (tag != "COMMIT")
      throw TransactionAbortedError(
          name_, std::make_exception_ptr(std::runtime_error("a statement has failed")));
  }

  boost::asio::awaitable<void> rollback(MessageContext context) override {
    // The server has already rolled back when the connection is gone.
    if (connection().transactionStatus() == PQTRANS_UNKNOWN) co_return;
    static_cast<void>(co_await command(connection(), std::move(context), "ROLLBACK"));
  }

  OperationError operationError(std::exception_ptr cause) override {
    const bool usable = connection().transactionStatus() == PQTRANS_INTRANS;
    try {
      std::rethrow_exception(cause);
    } catch (const Error& error) {
      if (isConflict(error.sqlState))
        cause = std::make_exception_ptr(TransactionConflictError(name_, cause));
    } catch (...) {
    }
    return {std::move(cause), usable};
  }

 private:
  std::string name_;
  Pool::Lease lease_;
  std::chrono::milliseconds operationTimeout_;
};

inline Connection& connection(NativeTransaction& native) {
  auto* transaction = dynamic_cast<PostgreSQLTransaction*>(&native);
  if (!transaction)
    throw std::logic_error("the operation does not belong to the store of the transaction");
  return transaction->connection();
}

class TransactionStore final {
 public:
  using Options = TransactionOptions;

  TransactionStore(std::shared_ptr<Pool> pool, std::chrono::milliseconds operationTimeout)
      : pool_(std::move(pool)), operationTimeout_(operationTimeout) {
    if (!pool_ || operationTimeout_ < std::chrono::milliseconds::zero())
      throw std::invalid_argument("PostgreSQL Transaction requires pool and nonnegative operation timeout");
  }

  [[nodiscard]] const void* identity() const noexcept { return pool_.get(); }

  [[nodiscard]] Options options(const config::QueryEndpointConfig& config) const {
    return {config.isolationLevel, config.readOnly};
  }

  void checkJoin(const Options& outer, const Options& inner) const {
    const auto current = outer.isolationLevel.value_or(config::TransactionIsolationLevel::kReadCommitted);
    if (inner.isolationLevel && *inner.isolationLevel > current)
      throw std::invalid_argument(
          "isolation level is stricter than that of the enclosing transaction");
  }

  // The operation timeout also bounds the waiting for a connection and BEGIN.
  [[nodiscard]] boost::asio::awaitable<std::unique_ptr<NativeTransaction>> begin(
      MessageContext context, std::string transaction, Options options) const {
    if (operationTimeout_ > std::chrono::milliseconds::zero()) {
      const auto limit = std::chrono::steady_clock::now() + operationTimeout_;
      if (!context.deadline() || limit < *context.deadline())
        context = std::move(context).withDeadline(limit);
    }
    const auto sql = beginStatement(options);
    for (;;) {
      auto lease = co_await pool_->acquire(context);
      try {
        static_cast<void>(co_await command(lease.connection(), context, sql));
      } catch (const Error& error) {
        // A connection that died in the pool has executed nothing: take another.
        if (!lease.reused() || !isConnectionLost(error.sqlState)) throw;
        continue;
      }
      co_return std::make_unique<PostgreSQLTransaction>(std::move(transaction), std::move(lease),
                                                        operationTimeout_);
    }
  }

 private:
  static std::string beginStatement(const Options& options) {
    std::string sql = "BEGIN";
    if (options.isolationLevel) {
      switch (*options.isolationLevel) {
        case config::TransactionIsolationLevel::kReadCommitted:
          sql += " ISOLATION LEVEL READ COMMITTED";
          break;
        case config::TransactionIsolationLevel::kRepeatableRead:
          sql += " ISOLATION LEVEL REPEATABLE READ";
          break;
        case config::TransactionIsolationLevel::kSerializable:
          sql += " ISOLATION LEVEL SERIALIZABLE";
          break;
      }
    }
    if (options.readOnly) sql += " READ ONLY";
    return sql;
  }

  std::shared_ptr<Pool> pool_;
  std::chrono::milliseconds operationTimeout_;
};

}  // namespace detail

// Binds a Transaction to the pool of its connector. The operation timeout
// applies to each operation, not to the whole call; return a context with a
// deadline from beginRequest for that.
template <typename T, typename Handler>
void makeTransactionEndpoint(ITransactionStream<T>& stream, std::shared_ptr<Pool> pool,
                             Handler&& handler,
                             std::chrono::milliseconds operationTimeout =
                                 std::chrono::milliseconds::zero()) {
  stream.setTransactionEndpoint(
      std::make_shared<TransactionEndpoint<T, Handler, detail::TransactionStore>>(
          stream, std::forward<Handler>(handler),
          detail::TransactionStore(std::move(pool), operationTimeout)));
}

}  // namespace servicelib::dataquery::postgres
