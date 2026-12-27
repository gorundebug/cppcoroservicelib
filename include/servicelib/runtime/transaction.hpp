// Business-facing contract of Transaction streams. It knows no store.
#pragma once

#include <atomic>
#include <exception>
#include <functional>
#include <memory>
#include <stdexcept>
#include <string>
#include <utility>

#include <boost/asio/awaitable.hpp>

#include <servicelib/runtime/common.hpp>
#include <servicelib/runtime/payload.hpp>
#include <servicelib/runtime/substream_calls.hpp>

namespace servicelib {

// The answer of a TransactionCollector to one result.
enum class TransactionDecision {
  kContinue,  // wait for the next result
  kCommit,
  kRollback,  // the call then returns normally: a decision, not a failure
};

// How a call ended, for endRequest of the transaction endpoint.
enum class TransactionOutcome {
  kCommitted,
  kRolledBack,
  kJoined,   // ran inside an enclosing transaction, which has not committed yet
  kFailed,   // nothing was written
  kUnknown,  // the commit was sent but not confirmed
};

// A failure of the transaction itself. The original error is cause(). The SDK
// never repeats a transaction: its body may act outside the store.
class TransactionError : public std::runtime_error {
 public:
  [[nodiscard]] const std::string& transaction() const noexcept { return transaction_; }
  [[nodiscard]] const std::exception_ptr& cause() const noexcept { return cause_; }

 protected:
  TransactionError(const std::string& kind, std::string transaction, std::exception_ptr cause)
      : std::runtime_error("Transaction \"" + transaction + "\": " + kind + describe(cause)),
        transaction_(std::move(transaction)),
        cause_(std::move(cause)) {}
  explicit TransactionError(const std::string& text) : std::runtime_error(text) {}

 private:
  static std::string describe(const std::exception_ptr& cause) {
    if (!cause) return {};
    try {
      std::rethrow_exception(cause);
    } catch (const std::exception& error) {
      return std::string(": ") + error.what();
    } catch (...) {
      return ": interrupted";
    }
  }

  std::string transaction_;
  std::exception_ptr cause_;
};

// beginRequest refused, or the store gave no transaction.
class TransactionNotStartedError final : public TransactionError {
 public:
  TransactionNotStartedError(std::string transaction, std::exception_ptr cause)
      : TransactionError("transaction not started", std::move(transaction), std::move(cause)) {}
};

// Commit was decided, but the transaction could no longer be committed. Nothing
// was written.
class TransactionAbortedError final : public TransactionError {
 public:
  TransactionAbortedError(std::string transaction, std::exception_ptr cause)
      : TransactionError("transaction aborted", std::move(transaction), std::move(cause)) {}
};

// Rejected because of another transaction. Nothing was written; the caller can
// repeat the call.
class TransactionConflictError final : public TransactionError {
 public:
  TransactionConflictError(std::string transaction, std::exception_ptr cause)
      : TransactionError("transaction conflict", std::move(transaction), std::move(cause)) {}
};

// The store rejected the commit. Nothing was written.
class TransactionCommitError final : public TransactionError {
 public:
  TransactionCommitError(std::string transaction, std::exception_ptr cause)
      : TransactionError("transaction commit failed", std::move(transaction), std::move(cause)) {}
};

// The commit was sent but not confirmed: check the data before repeating the call.
class TransactionOutcomeUnknownError final : public TransactionError {
 public:
  TransactionOutcomeUnknownError(std::string transaction, std::exception_ptr cause)
      : TransactionError("transaction outcome unknown", std::move(transaction), std::move(cause)) {}
};

// An operation started after the transaction had ended.
class TransactionClosedError final : public TransactionError {
 public:
  explicit TransactionClosedError(std::string transaction)
      : TransactionError("transaction closed", std::move(transaction), {}) {}
};

// A Statement ran outside a transaction.
class TransactionRequiredError final : public TransactionError {
 public:
  explicit TransactionRequiredError(const std::string& statement)
      : TransactionError("Statement \"" + statement + "\" runs only inside a Transaction") {}
};

// Receives the results of one Transaction call and decides how it ends.
//
// It only decides: the SDK commits or rolls back after out() has returned and
// before consume() returns, so reply to a client after consume(). out() receives
// the context of the caller, outside the transaction, and must not use the store.
// After the deadline it is still called, sees the ended context and decides.
template <typename R>
class TransactionCollector {
 public:
  virtual ~TransactionCollector() = default;
  [[nodiscard]] virtual boost::asio::awaitable<TransactionDecision> out(
      MessageContext context, const R& value) = 0;
};

template <typename R>
class TransactionCollectorFunc final : public TransactionCollector<R> {
 public:
  using Function = std::function<
      boost::asio::awaitable<TransactionDecision>(MessageContext, const R&)>;
  explicit TransactionCollectorFunc(Function function) : function_(std::move(function)) {}
  [[nodiscard]] boost::asio::awaitable<TransactionDecision> out(
      MessageContext context, const R& value) override {
    return function_(std::move(context), value);
  }

 private:
  Function function_;
};

// A service-local graph that runs inside a transaction, callable from business
// code.
//
// The caller leads it to an end: every path of the body brings a result, and the
// collector decides. When the context ends without a decision, or the body
// throws, the transaction is rolled back. A call inside another transaction of
// the same store joins it: kCommit then commits nothing by itself, and kRollback
// forbids the outer commit.
//
// consume() throws a TransactionError, the exception of the body or of the
// collector, or std::system_error with std::errc::operation_canceled when the
// context ended without a decision.
template <typename T, typename R>
class ITransaction {
 public:
  virtual ~ITransaction() = default;
  [[nodiscard]] virtual boost::asio::awaitable<void> consume(
      MessageContext context, Payload<T> value,
      std::shared_ptr<TransactionCollector<R>> collector) = 0;
};

// A callable Transaction that knows its configuration. Business functions need
// only ITransaction.
template <typename T, typename R>
class ITransactionHandle : public ITransaction<T, R>, public ISubStreamEntry {};

// Set by the body as soon as the decision is taken; operations that start later
// are refused.
using TransactionDecided = std::shared_ptr<std::atomic<bool>>;

// The graph of one call, given to an ITransactionEndpoint.
template <typename T>
class ITransactionBody {
 public:
  virtual ~ITransactionBody() = default;
  // Returns kContinue when nothing has decided. `context` carries the
  // transaction, `caller` does not.
  [[nodiscard]] virtual boost::asio::awaitable<TransactionDecision> run(
      MessageContext context, MessageContext caller, Payload<T> value,
      TransactionDecided decided) = 0;
};

// Opens a transaction around a body and ends it. Implemented by the SDK for each
// store.
template <typename T>
class ITransactionEndpoint {
 public:
  virtual ~ITransactionEndpoint() = default;
  [[nodiscard]] virtual boost::asio::awaitable<void> runTransaction(
      MessageContext context, Payload<T> value, ITransactionBody<T>& body) = 0;
};

// What a storage adapter needs from a Transaction stream.
template <typename T>
class ITransactionStream {
 public:
  virtual ~ITransactionStream() = default;
  [[nodiscard]] virtual IRuntimeEnvironment& environment() const = 0;
  [[nodiscard]] virtual int endpointId() const noexcept = 0;
  [[nodiscard]] virtual const std::string& transactionName() const noexcept = 0;
  virtual void setTransactionEndpoint(std::shared_ptr<ITransactionEndpoint<T>> endpoint) = 0;
};

}  // namespace servicelib
