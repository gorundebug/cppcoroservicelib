// The PostgreSQL adapter against a disposable server: make test-postgresql.
#include "transaction_test.hpp"

#include <atomic>
#include <cstdlib>
#include <string_view>

#include <boost/asio/bind_cancellation_slot.hpp>
#include <boost/asio/cancellation_signal.hpp>
#include <servicelib/dataquery/postgres/operations.hpp>

namespace {
using namespace transaction_test;
namespace pg = dataquery::postgres;
using pg::TransactionOptions;
using Values = std::vector<int>;
using Endings = std::vector<Ended>;
using Function = EndpointFunction<TransactionOptions>;

constexpr std::string_view kInsert = "INSERT INTO items VALUES ($1)";

int number(PGresult& result) { return std::atoi(PQgetvalue(&result, 0, 0)); }

// Emits the first column of every row, or the number of affected rows.
struct Sql final : Plain {
  explicit Sql(std::string_view value, bool fails = false) : sql(value), refuse(fails) {}
  std::string sql;
  bool refuse;

  Task<pg::Statement> buildQuery(MessageContext, auto&, State&, const int& value) {
    pg::Statement statement{sql, {}};
    if (sql.find("$1") != std::string::npos) statement.parameters.push_back({std::to_string(value), 23, 0});
    co_return statement;
  }
  Task<> handleResult(MessageContext context, auto& sc, State&, PGresult& result) {
    if (refuse) throw std::runtime_error("application");
    co_await sc.collect(std::move(context), std::atoi(PQcmdTuples(&result)));
  }
  Task<> handleRow(MessageContext context, auto& sc, State&, PGresult& result) {
    if (refuse) throw std::runtime_error("application");
    co_await sc.collect(std::move(context), number(result));
  }
};

class Database final {
 public:
  explicit Database(const std::vector<Definition>& definitions = {{.name = "Save"}},
                    std::size_t size = 1, std::chrono::milliseconds timeout = 0ms)
      : graph(definitions),
        pool(std::make_shared<pg::Pool>(dsn(), size, 5s)),
        size_(size),
        timeout_(timeout) {}

  Task<> start() {
    co_await pool->start({});
    admin_ = co_await pg::connect({}, dsn(), 5s);
    co_await admin("DROP TABLE IF EXISTS items");
    co_await admin("CREATE TABLE items (value int PRIMARY KEY)");
  }
  Task<Values> select(std::string sql) {
    Values values;
    auto receive = [&](PGresult& result) -> Task<> {
      values.push_back(number(result));
      co_return;
    };
    const pg::Statement statement{std::move(sql), {}};
    co_await admin_->query({}, statement, true, pg::Readiness{}, receive);
    co_return values;
  }
  Task<> admin(std::string sql) {
    auto ignore = [](PGresult&) -> Task<> { co_return; };
    const pg::Statement statement{std::move(sql), {}};
    co_await admin_->query({}, statement, false, pg::Readiness{}, ignore);
  }
  Task<Values> items() { return select("SELECT value FROM items ORDER BY value"); }
  Task<> terminate(int pid) {
    co_await select("SELECT pg_terminate_backend(" + std::to_string(pid) + ")::int");
    co_await sleepFor(50ms);
  }

  StepPtr execute(std::string_view sql, bool refuse = false) {
    return graph.statement(Sql(sql, refuse), pg::ExecuteStatement{});
  }
  StepPtr write() { return execute(kInsert); }
  StepPtr rows(std::string_view sql, bool refuse = false, Then then = {}) {
    return graph.statement(Sql(sql, refuse), pg::RowsStatement{}, std::move(then));
  }
  std::shared_ptr<Recorded<Ended>> bind(const TransactionPtr& entry, Function function = {}) {
    auto ended = function.ended;
    pg::makeTransactionEndpoint<int>(*entry, pool, std::move(function), timeout_);
    return ended;
  }

  // A body that runs the steps in order with the given values.
  TransactionPtr sequence(std::vector<std::pair<StepPtr, int>> steps) {
    return graph.transaction(
        "Save", [steps = std::move(steps)](MessageContext context, int value, Out out) -> Task<> {
          for (const auto& [step, input] : steps) co_await step->run(context, input);
          co_await out(context, value);
        });
  }

  // Every connection is usable again and no transaction is left open.
  Task<> checkClean() {
    co_await graph.join();
    {
      std::vector<pg::Pool::Lease> open;
      for (std::size_t index = 0; index < size_; ++index) {
        open.push_back(co_await pool->acquire(within({}, 5s)));
        EXPECT_TRUE(open.back().connection().reusable());
      }
    }
    for (int attempt = 0;; ++attempt) {
      const auto open = co_await select(
          "SELECT count(*)::int FROM pg_stat_activity WHERE state LIKE 'idle in transaction%'");
      if (open.front() == 0) break;
      EXPECT_LT(attempt, 50) << "a transaction was left open";
      if (attempt == 50) break;
      co_await sleepFor(50ms);
    }
  }

  Graph graph;
  std::shared_ptr<pg::Pool> pool;

 private:
  static std::string dsn() {
    const auto* disposable = std::getenv("SA_QUERY_DISPOSABLE");
    if (!disposable || std::string_view(disposable) != "1")
      throw std::runtime_error("the test needs a disposable server");
    return std::getenv("SA_QUERY_POSTGRES_DSN");
  }

  std::size_t size_;
  std::chrono::milliseconds timeout_;
  std::unique_ptr<pg::Connection> admin_;
};

class TransactionPostgres : public testing::Test {
 protected:
  void SetUp() override {
    if (!std::getenv("SA_QUERY_POSTGRES_DSN")) GTEST_SKIP() << "run it with make test-postgresql";
  }
};

std::string stateOf(const Error& error) {
  try {
    if (error) std::rethrow_exception(error);
  } catch (const pg::Error& failure) {
    return failure.sqlState;
  } catch (...) {
  }
  return "none";
}

TEST_F(TransactionPostgres, Decisions) {
  run([]() -> Task<> {
    for (const auto decision : {kCommit, kRollback}) {
      Database database;
      co_await database.start();
      auto first = database.write(), second = database.write();
      auto save = database.sequence({{first, 1}, {second, 2}});
      auto ended = database.bind(save);
      EXPECT_FALSE(co_await call(save, collect([&](MessageContext, int) -> Task<TransactionDecision> {
        EXPECT_EQ(co_await database.items(), Values{}) << "not committed yet";
        co_return decision;
      })));
      EXPECT_EQ(co_await database.items(), decision == kCommit ? (Values{1, 2}) : Values{});
      EXPECT_EQ(first->values(), Values{1});
      EXPECT_EQ(second->values(), Values{1});
      EXPECT_EQ(ended->all(), (Endings{{decision == kCommit ? Outcome::kCommitted
                                                            : Outcome::kRolledBack, ""}}));
      co_await database.checkClean();
    }
  }());
}

TEST_F(TransactionPostgres, FailedStatementForbidsTheCommit) {
  run([]() -> Task<> {
    Database database;
    co_await database.start();
    auto write = database.write();
    auto save = database.sequence({{write, 1}, {write, 1}, {write, 2}});
    auto ended = database.bind(save);
    const auto error = co_await call(save, kCommit);
    EXPECT_EQ(kind(error), "aborted") << text(error);
    // The first failure with its type, not the refusals that follow it.
    EXPECT_EQ(stateOf(causeOf(error)), "23505");
    EXPECT_EQ(write->errors().size(), 2u);
    EXPECT_EQ(ended->all(), (Endings{{Outcome::kFailed, "aborted"}}));
    EXPECT_FALSE(co_await call(save, kRollback));
    EXPECT_EQ(co_await database.items(), Values{});
    co_await database.checkClean();
  }());
}

TEST_F(TransactionPostgres, ApplicationErrorLeavesTheTransactionUsable) {
  run([]() -> Task<> {
    Database database;
    co_await database.start();
    auto refused = database.execute(kInsert, true);
    // Most of the result is still unread when the function fails.
    auto unread = database.rows("SELECT generate_series(1, 100000)", true);
    auto write = database.write();
    auto save = database.sequence({{refused, 1}, {unread, 0}, {write, 2}});
    database.bind(save);
    EXPECT_FALSE(co_await call(save, kCommit));
    EXPECT_EQ(co_await database.items(), (Values{1, 2}));
    EXPECT_EQ(refused->errors().size(), 1u);
    EXPECT_EQ(text(refused->errors().at(0)), "application");
    EXPECT_EQ(unread->errors().size(), 1u);
    EXPECT_TRUE(write->errors().empty());
    co_await database.checkClean();
  }());
}

TEST_F(TransactionPostgres, RowsAreReadBeforeTheNextStatementRuns) {
  run([]() -> Task<> {
    Database database;
    co_await database.start();
    auto write = database.write();
    auto read = database.rows("SELECT * FROM generate_series(1, 600)", false,
                              [&](MessageContext context, int value) -> Task<> { co_await write->run(context, value); });
    auto save = database.sequence({{read, 0}});
    database.bind(save);
    EXPECT_FALSE(co_await call(save, kCommit));
    EXPECT_EQ((co_await database.items()).size(), 600u);
    EXPECT_TRUE(read->errors().empty() && write->errors().empty());
    co_await database.checkClean();
  }());
}

TEST_F(TransactionPostgres, ParallelBranchesShareTheConnection) {
  run([]() -> Task<> {
    Database database;
    co_await database.start();
    auto write = database.write();
    auto save = database.graph.transaction("Save", [&](MessageContext context, int, Out out) -> Task<> {
      for (int number = 0; number < 8; ++number) {
        co_await database.graph.spawn([&, context, out, number]() -> Task<> {
          co_await write->run(context, number);
          co_await out(context, number);
        });
      }
    });
    database.bind(save);
    std::vector<TransactionDecision> decisions(8, kContinue);
    decisions.back() = kCommit;
    EXPECT_FALSE(co_await call(save, decide(decisions)));
    EXPECT_EQ(co_await database.items(), (Values{0, 1, 2, 3, 4, 5, 6, 7}));
    EXPECT_TRUE(write->errors().empty());
    co_await database.checkClean();
  }(), 4);
}

TEST_F(TransactionPostgres, QueriesOfTheSameConnectorJoin) {
  run([]() -> Task<> {
    Database database;
    co_await database.start();
    auto execute =
        database.graph.query(Sql(kInsert), pg::Execute(database.pool, 0ms));
    auto rows = database.graph.query(Sql("SELECT value FROM items"),
                                     pg::Rows(database.pool, 0ms));
    auto save = database.sequence({{execute, 1}, {rows, 0}});
    database.bind(save);
    EXPECT_FALSE(co_await call(save, kRollback));
    EXPECT_EQ(rows->values(), Values{1});
    EXPECT_EQ(co_await database.items(), Values{});
    co_await execute->run({}, 5);
    EXPECT_EQ(co_await database.items(), Values{5});
    EXPECT_TRUE(execute->errors().empty());
    co_await database.checkClean();
  }());
}

TEST_F(TransactionPostgres, QueryReplacesConnectionsThatDiedInThePool) {
  run([]() -> Task<> {
    Database database({{.name = "Save"}}, 3);
    co_await database.start();
    auto write = database.graph.query(Sql(kInsert), pg::Execute(database.pool, 0ms));
    auto rows = database.graph.query(Sql("SELECT value FROM items"), pg::Rows(database.pool, 0ms));
    for (int round = 0; round < 2; ++round) {
      co_await database.checkClean();  // Opens every connection.
      co_await database.select(
          "SELECT pg_terminate_backend(pid)::int FROM pg_stat_activity "
          "WHERE backend_type = 'client backend' AND pid <> pg_backend_pid()");
      co_await sleepFor(50ms);
      if (round == 0) co_await write->run({}, 1);
      else co_await rows->run({}, 0);
    }
    EXPECT_TRUE(write->errors().empty());
    EXPECT_TRUE(rows->errors().empty());
    EXPECT_EQ(rows->values(), Values{1});
    EXPECT_EQ(co_await database.items(), Values{1});
    co_await database.checkClean();
  }());
}

TEST_F(TransactionPostgres, NestedCalls) {
  run([]() -> Task<> {
    for (const auto decision : {kCommit, kRollback}) {
      Database database({{.name = "Inner"},
                         {.name = "Strict", .level = Level::kSerializable},
                         {.name = "Outer"}});
      co_await database.start();
      auto write = database.write();
      auto inner =
          database.graph.transaction("Inner", [&](MessageContext context, int value, Out out) -> Task<> {
            co_await write->run(context, 2);
            co_await out(context, value);
          });
      auto ended = database.bind(inner);
      auto strict = database.graph.transaction(
          "Strict", [](MessageContext, int, Out) -> Task<> { ADD_FAILURE() << "must not run"; co_return; });
      database.bind(strict);
      auto outer =
          database.graph.transaction("Outer", [&](MessageContext context, int value, Out out) -> Task<> {
            co_await write->run(context, 1);
            const auto refused = co_await call(strict, decide({kCommit}), context);
            EXPECT_EQ(kind(refused), "not started");
            EXPECT_NE(text(refused).find("stricter"), std::string::npos);
            EXPECT_FALSE(co_await call(inner, decide({decision}), context));
            co_await out(context, value);
          });
      database.bind(outer);
      const auto error = co_await call(outer, kCommit);
      if (decision == kCommit) {
        EXPECT_FALSE(error) << text(error);
        EXPECT_EQ(co_await database.items(), (Values{1, 2}));
        EXPECT_EQ(ended->all(), (Endings{{Outcome::kJoined, ""}}));
      } else {
        EXPECT_EQ(kind(error), "aborted");
        EXPECT_EQ(co_await database.items(), Values{});
      }
      co_await database.checkClean();
    }
  }());
}

TEST_F(TransactionPostgres, Options) {
  run([]() -> Task<> {
    constexpr std::string_view kOptions =
        "SELECT CASE current_setting('transaction_isolation') WHEN 'read committed' THEN 10 "
        "WHEN 'repeatable read' THEN 20 ELSE 30 END "
        "+ CASE current_setting('transaction_read_only') WHEN 'on' THEN 1 ELSE 0 END";
    struct Case final {
      std::optional<Level> level;
      bool readOnly;
      bool change;
      int expected;
    };
    for (const auto& item : {Case{{}, false, false, 10}, Case{Level::kRepeatableRead, true, false, 21},
                             Case{{}, false, true, 30}}) {
      Database database({{.name = "Save", .level = item.level, .readOnly = item.readOnly}});
      co_await database.start();
      auto seen = database.rows(kOptions);
      auto save = database.sequence({{seen, 0}});
      Function function;
      if (item.change)
        function.change = [](TransactionOptions& options) {
          options.isolationLevel = Level::kSerializable;
        };
      database.bind(save, function);
      EXPECT_FALSE(co_await call(save, kCommit));
      EXPECT_EQ(seen->values(), Values{item.expected});
      co_await database.checkClean();
    }
  }());
}

TEST_F(TransactionPostgres, SerializableConflict) {
  run([]() -> Task<> {
    Database database({{.name = "Save", .level = Level::kSerializable}}, 2);
    co_await database.start();
    auto count = database.rows("SELECT count(*)::int FROM items");
    auto write = database.write();
    std::atomic<int> arrived{};
    auto save =
        database.graph.transaction("Save", [&](MessageContext context, int value, Out out) -> Task<> {
          co_await count->run(context, 0);
          ++arrived;
          while (arrived < 2) co_await sleepFor(1ms);
          co_await write->run(context, value);
          co_await out(context, value);
        });
    database.bind(save);
    Error one, two;
    co_await database.graph.spawn([&]() -> Task<> { one = co_await call(save, decide({kCommit}), {}, 1); });
    co_await database.graph.spawn([&]() -> Task<> { two = co_await call(save, decide({kCommit}), {}, 2); });
    co_await database.graph.join();
    EXPECT_NE(static_cast<bool>(one), static_cast<bool>(two)) << "exactly one conflicts";
    const auto error = one ? one : two;
    // The server reports it from the commit, or from the write before it.
    EXPECT_TRUE(kind(error) == "conflict" || kind(causeOf(error)) == "conflict") << text(error);
    EXPECT_EQ((co_await database.items()).size(), 1u);
    co_await database.checkClean();
  }(), 2);
}

TEST_F(TransactionPostgres, CommitIsRejectedOrLost) {
  run([]() -> Task<> {
    const std::vector<std::pair<std::string, Ended>> cases{
        {"RAISE EXCEPTION 'rejected';", {Outcome::kFailed, "commit failed"}},
        {"RAISE EXCEPTION 'conflict' USING ERRCODE = '40001';", {Outcome::kFailed, "conflict"}},
        {"PERFORM pg_terminate_backend(pg_backend_pid()); PERFORM pg_sleep(1);",
         {Outcome::kUnknown, "unknown"}},
        // No answer within the time of a commit.
        {"PERFORM pg_sleep(8);", {Outcome::kUnknown, "unknown"}}};
    for (const auto& [action, expected] : cases) {
      Database database;
      co_await database.start();
      co_await database.admin("CREATE OR REPLACE FUNCTION at_commit() RETURNS trigger LANGUAGE plpgsql AS $$ "
                     "BEGIN " + action + " RETURN NULL; END $$");
      co_await database.admin("CREATE CONSTRAINT TRIGGER last AFTER INSERT ON items DEFERRABLE INITIALLY "
                     "DEFERRED FOR EACH ROW EXECUTE FUNCTION at_commit()");
      auto write = database.write();
      auto save = database.sequence({{write, 1}});
      auto ended = database.bind(save);
      const auto error = co_await call(save, kCommit);
      EXPECT_EQ(kind(error), expected.error) << action << text(error);
      EXPECT_TRUE(causeOf(error));
      EXPECT_EQ(ended->all(), Endings{expected});
      co_await database.checkClean();
      if (expected.outcome == Outcome::kFailed) {
        EXPECT_EQ(co_await database.items(), Values{});
      }
      co_await database.admin("DROP TRIGGER last ON items");
      co_await database.admin("DELETE FROM items");
      EXPECT_FALSE(co_await call(save, kCommit)) << action;
      EXPECT_EQ(co_await database.items(), Values{1}) << "the pool still works";
      co_await database.checkClean();
    }
  }());
}

TEST_F(TransactionPostgres, ConnectionLostInTheBodyAndStaleInThePool) {
  run([]() -> Task<> {
    Database database;
    co_await database.start();
    auto pid = database.rows("SELECT pg_backend_pid()");
    auto write = database.write();
    bool kill = true;
    auto save =
        database.graph.transaction("Save", [&](MessageContext context, int value, Out out) -> Task<> {
          co_await pid->run(context, 0);
          co_await write->run(context, 1);
          if (kill) {
            co_await database.terminate(pid->values().back());
            co_await write->run(context, 2);
          }
          co_await out(context, value);
        });
    database.bind(save);
    EXPECT_EQ(kind(co_await call(save, kCommit)), "aborted");
    EXPECT_EQ(co_await database.items(), Values{});
    kill = false;
    EXPECT_FALSE(co_await call(save, kCommit));
    co_await database.admin("DELETE FROM items");
    // The idle connection dies in the pool; nothing has run on it.
    co_await database.terminate(pid->values().back());
    // BEGIN notices it and takes another one.
    EXPECT_FALSE(co_await call(save, kCommit));
    EXPECT_EQ(co_await database.items(), Values{1});
    co_await database.checkClean();
  }());
}

TEST_F(TransactionPostgres, ConnectionLostWhileNothingRunsMakesTheCommitUnknown) {
  run([]() -> Task<> {
    Database database;
    co_await database.start();
    auto pid = database.rows("SELECT pg_backend_pid()");
    auto save = database.sequence({{pid, 0}});
    database.bind(save);
    const auto error = co_await call(save, collect([&](MessageContext, int) -> Task<TransactionDecision> {
      co_await database.terminate(pid->values().at(0));
      co_return kCommit;
    }));
    EXPECT_EQ(kind(error), "unknown") << text(error);
    co_await database.checkClean();
  }());
}

TEST_F(TransactionPostgres, ConnectionLostDuringAStatement) {
  run([]() -> Task<> {
    Database database;
    co_await database.start();
    auto statement = database.rows("SELECT pg_terminate_backend(pg_backend_pid()), pg_sleep(1)");
    auto save = database.sequence({{statement, 0}});
    database.bind(save);
    EXPECT_EQ(kind(co_await call(save, kCommit)), "aborted");
    EXPECT_EQ(statement->errors().size(), 1u);
    co_await database.checkClean();
  }());
}

TEST_F(TransactionPostgres, DeadlineBetweenStatements) {
  run([]() -> Task<> {
    for (const auto decision : {kCommit, kRollback, kContinue}) {
      Database database;
      co_await database.start();
      auto write = database.write();
      auto save =
          database.graph.transaction("Save", [&](MessageContext context, int value, Out out) -> Task<> {
            co_await write->run(context, 1);
            co_await sleepFor(350ms);
            co_await out(context, value);
          });
      Function function;
      function.timeout = 300ms;
      database.bind(save, function);
      EXPECT_EQ(kind(co_await call(save, decision)), decision == kContinue ? "cancelled" : "");
      EXPECT_EQ(co_await database.items(), decision == kCommit ? Values{1} : Values{});
      co_await database.checkClean();
    }
  }());
}

TEST_F(TransactionPostgres, StatementIsInterrupted) {
  run([]() -> Task<> {
    for (const bool operation : {true, false}) {
      Database database({{.name = "Save"}}, 1, operation ? 200ms : 0ms);
      co_await database.start();
      auto slow = database.rows("SELECT pg_sleep(3)");
      auto save = database.sequence({{slow, 0}});
      Function function;
      if (!operation) function.timeout = 200ms;
      database.bind(save, function);
      const auto started = std::chrono::steady_clock::now();
      const auto error = co_await call(save, kCommit);
      EXPECT_EQ(kind(error), "aborted") << text(error);
      EXPECT_LT(std::chrono::steady_clock::now() - started, 2s);
      EXPECT_EQ(slow->errors().size(), 1u);
      EXPECT_FALSE(co_await call(save, kRollback));
      co_await database.checkClean();
    }
  }());
}

TEST_F(TransactionPostgres, SlowStatementAndCommitWithinTheLimits) {
  run([]() -> Task<> {
    Database database;
    co_await database.start();
    co_await database.admin("CREATE OR REPLACE FUNCTION at_commit() RETURNS trigger LANGUAGE plpgsql AS $$ "
                   "BEGIN PERFORM pg_sleep(1); RETURN NULL; END $$");
    co_await database.admin("CREATE CONSTRAINT TRIGGER last AFTER INSERT ON items DEFERRABLE INITIALLY "
                   "DEFERRED FOR EACH ROW EXECUTE FUNCTION at_commit()");
    auto slow = database.rows("SELECT pg_sleep(1)");
    auto write = database.write();
    auto save = database.sequence({{slow, 0}, {write, 1}});
    database.bind(save);
    const auto error = co_await call(save, kCommit);
    EXPECT_FALSE(error) << text(error);
    EXPECT_EQ(co_await database.items(), Values{1});
    co_await database.checkClean();
  }());
}

TEST_F(TransactionPostgres, OwnSqlCannotEndTheTransactionUnnoticed) {
  run([]() -> Task<> {
    Database database;
    co_await database.start();
    auto save = database.sequence({{database.write(), 1}, {database.execute("COMMIT"), 0}});
    database.bind(save);
    const auto error = co_await call(save, kCommit);
    EXPECT_EQ(kind(error), "unknown");
    EXPECT_NE(text(error).find("own SQL"), std::string::npos) << text(error);
    co_await database.checkClean();
  }());
}

TEST_F(TransactionPostgres, CancelledCoroutineAndWaitingForThePool) {
  run([]() -> Task<> {
    Database database;
    co_await database.start();
    auto write = database.write();
    auto slow = database.rows("SELECT pg_sleep(1)");
    auto save = database.sequence({{write, 1}, {slow, 0}});
    database.bind(save);
    Event finished;
    Error cancelled;
    boost::asio::cancellation_signal cancel;
    const auto executor = co_await boost::asio::this_coro::executor;
    boost::asio::co_spawn(executor, call(save, kCommit),
                          boost::asio::bind_cancellation_slot(
                              cancel.slot(), [&](Error unexpected, Error result) {
                                cancelled = unexpected ? unexpected : result;
                                finished.Send();
                              }));
    co_await sleepFor(200ms);
    cancel.emit(boost::asio::cancellation_type::terminal);
    co_await finished.AsyncWait();
    EXPECT_TRUE(cancelled);
    EXPECT_EQ(co_await database.items(), Values{});
    // The lock of the cancelled call is gone, so the same key can be written.
    const auto error = co_await call(save, collect([&](MessageContext context, int) -> Task<TransactionDecision> {
      // The only connection is busy: waiting for it ends with the deadline.
      EXPECT_EQ(kind(co_await call(save, decide({kCommit}), within(context, 100ms))), "not started");
      co_return kCommit;
    }));
    EXPECT_FALSE(error) << text(error);
    EXPECT_EQ(co_await database.items(), Values{1});
    co_await database.checkClean();
  }());
}
}  // namespace
