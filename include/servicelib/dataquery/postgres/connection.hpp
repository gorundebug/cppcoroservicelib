#pragma once
#include <system_error>

#include <libpq-fe.h>
#include <boost/asio/awaitable.hpp>
#include <servicelib/runtime/context.hpp>
#include <climits>
#include <exception>
#include <memory>
#include <optional>
#include <stdexcept>
#include <string>
#include <vector>

namespace servicelib::dataquery::postgres {

// Values are bound separately from SQL. A missing value is SQL NULL; an empty
// string is a present zero-length value. Binary parameters retain embedded NULs.
struct Parameter {
  std::optional<std::string> value;
  Oid type{};
  int format{};
};
struct Statement {
  std::string sql;
  std::vector<Parameter> parameters;
  int resultFormat{};
};
using Result = std::unique_ptr<PGresult, decltype(&PQclear)>;
struct ConnectionDeleter {
  void operator()(PGconn* connection) const noexcept { PQfinish(connection); }
};
using NativeConnection = std::unique_ptr<PGconn, ConnectionDeleter>;

class Error : public std::runtime_error {
 public:
  explicit Error(std::string state)
      : std::runtime_error("PostgreSQL Query failed"), sqlState(std::move(state)) {}
  // SQLSTATE is safe for classification; server messages may expose parameter
  // values, SQL or credentials and are deliberately not copied into diagnostics.
  std::string sqlState;
};

// One exclusive pool lease owns a Connection. Wait performs readiness I/O with
// the supplied context; it must also observe deadline and external stop tokens.
// During flushing both read and write readiness matter (libpq is full duplex).
// Receiver is awaited before reading another row, preserving downstream pressure.
// Connection establishment and pool acquisition are separate from this protocol.
class Connection final {
 public:
  explicit Connection(NativeConnection connection) : connection_(std::move(connection)) {
    if (!connection_ || PQstatus(connection_.get()) != CONNECTION_OK ||
        PQsetnonblocking(connection_.get(), 1) != 0)
      throw std::runtime_error("PostgreSQL connection is not ready");
  }
  Connection(const Connection&) = delete;
  Connection& operator=(const Connection&) = delete;
  [[nodiscard]] bool reusable() const noexcept {
    return connection_ && !busy_ && PQstatus(connection_.get()) == CONNECTION_OK &&
           PQtransactionStatus(connection_.get()) == PQTRANS_IDLE;
  }

  // Reads what an idle connection has received, without waiting. A closed one
  // reports it after its last message, hence the second reading.
  [[nodiscard]] bool alive() noexcept {
    return reusable() && PQconsumeInput(connection_.get()) && !PQisBusy(connection_.get()) &&
           PQconsumeInput(connection_.get()) && reusable();
  }

  [[nodiscard]] PGTransactionStatusType transactionStatus() const noexcept {
    return connection_ ? PQtransactionStatus(connection_.get()) : PQTRANS_UNKNOWN;
  }

  // An error closes the connection. With `keep`, used inside a transaction, a
  // failed statement or receiver leaves it open: the rest of the answer is read.
  template <typename Wait, typename Receiver>
  boost::asio::awaitable<void> query(const MessageContext& context,
      const Statement& statement, bool rows, Wait&& wait, Receiver&& receive, bool keep = false) {
    if (busy_) throw std::logic_error("PostgreSQL connection already has an active request");
    if (!connection_) throw std::runtime_error("PostgreSQL connection is closed");
    checkContext(context);
    validate(statement);
    struct Busy {
      bool& value;
      explicit Busy(bool& value) : value(value) { value = true; }
      ~Busy() { value = false; }
    } busy(busy_);
    auto* native = connection_.get();
    std::vector<const char*> values;
    std::vector<int> lengths, formats;
    std::vector<Oid> types;
    for (const auto& parameter : statement.parameters) {
      values.push_back(parameter.value ? parameter.value->data() : nullptr);
      lengths.push_back(parameter.value ? static_cast<int>(parameter.value->size()) : 0);
      formats.push_back(parameter.format);
      types.push_back(parameter.type);
    }
    std::exception_ptr failure;
    try {
      if (!PQsendQueryParams(native, statement.sql.c_str(), static_cast<int>(values.size()),
              types.data(), values.data(), lengths.data(), formats.data(), statement.resultFormat))
        throw Error({});
      // Enable for Execute too: an accidental RETURNING must never buffer a
      // complete result set. Execute rejects rows and directs callers to Rows.
      if (!PQsetSingleRowMode(native)) throw Error({});
      for (;;) {
        checkContext(context);
        const int pending = PQflush(native);
        if (pending < 0) throw Error({});
        if (pending == 0) break;
        co_await wait(context, PQsocket(native), true);
        if (!PQconsumeInput(native)) throw Error({});
      }
      bool terminal = false;
      for (;;) {
        checkContext(context);
        while (PQisBusy(native)) {
          co_await wait(context, PQsocket(native), false);
          checkContext(context);
          if (!PQconsumeInput(native)) throw Error({});
        }
        Result result(PQgetResult(native), &PQclear);
        if (!result) break;
        const auto status = PQresultStatus(result.get());
        if (status == PGRES_FATAL_ERROR) {
          const char* state = PQresultErrorField(result.get(), PG_DIAG_SQLSTATE);
          if (!failure) failure = std::make_exception_ptr(Error(state ? state : ""));
        } else if (status != PGRES_SINGLE_TUPLE && status != PGRES_TUPLES_OK &&
                   status != PGRES_COMMAND_OK) {
          throw Error({});
        } else if (!failure) {
          try {
            if (rows && status == PGRES_COMMAND_OK)
              throw std::invalid_argument("Use Execute for a PostgreSQL statement without rows");
            if (!rows && status != PGRES_COMMAND_OK)
              throw std::invalid_argument("Use Rows for a PostgreSQL statement returning rows");
            if (status != PGRES_TUPLES_OK) co_await receive(*result);
            if (status != PGRES_SINGLE_TUPLE) terminal = true;
          } catch (...) {
            failure = std::current_exception();
          }
        }
        if (failure && !keep) std::rethrow_exception(failure);
      }
      if (!failure && !terminal) throw Error({});
    } catch (...) {
      // Never return an unread, cancelled or failed connection to the pool.
      // Closing avoids synchronous PQcancel/PQexec rollback or hidden retries.
      connection_.reset();
      if (failure) std::rethrow_exception(failure);
      throw;
    }
    if (failure) std::rethrow_exception(failure);
  }

 private:
  static void checkContext(const MessageContext& context) {
    if (context.cancelled()) throw std::system_error(std::make_error_code(std::errc::operation_canceled), "PostgreSQL Query cancelled");
  }
  static void validate(const Statement& statement) {
    if (statement.sql.empty() || statement.sql.find('\0') != std::string::npos)
      throw std::invalid_argument("PostgreSQL SQL must be nonempty and contain no NUL");
    if (statement.parameters.size() > 65535)
      throw std::invalid_argument("Too many PostgreSQL parameters");
    if (statement.resultFormat != 0 && statement.resultFormat != 1)
      throw std::invalid_argument("Invalid PostgreSQL result format");
    for (const auto& parameter : statement.parameters) {
      if (parameter.format != 0 && parameter.format != 1)
        throw std::invalid_argument("Invalid PostgreSQL parameter format");
      if (parameter.value && (parameter.value->size() > INT_MAX ||
          (parameter.format == 0 && parameter.value->find('\0') != std::string::npos)))
        throw std::invalid_argument("Invalid PostgreSQL parameter length or text encoding");
    }
  }
  NativeConnection connection_;
  bool busy_{};
};
}  // namespace servicelib::dataquery::postgres
