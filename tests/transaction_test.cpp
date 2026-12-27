// Transactions on a store that behaves differently from PostgreSQL.
#include "transaction_test.hpp"

#include <atomic>
#include <cstdlib>
#include <stop_token>

#include <boost/asio/bind_cancellation_slot.hpp>
#include <boost/asio/cancellation_signal.hpp>
#include <boost/asio/post.hpp>

namespace {
using namespace transaction_test;
using Values = std::vector<int>;
using Log = std::vector<std::string>;
using Endings = std::vector<Ended>;
using Kinds = std::vector<std::string>;

struct Failure final : std::runtime_error {
  Failure() : std::runtime_error("no") {}
};

struct State final {
  Recorded<int> written;
  Recorded<std::string> log;
  Error commitError;
  std::chrono::milliseconds commitTime{};
  std::chrono::milliseconds operationTimeout{};
  bool beginFails{};
  bool failedOperationAborts{};
  std::atomic<int> open{}, begun{}, running{};
};

// Ends early with the context.
Task<> waitFor(MessageContext context, std::chrono::milliseconds limit) {
  Event never;
  const auto end = std::chrono::steady_clock::now() + limit;
  if (!context.deadline() || end < *context.deadline()) context = context.withDeadline(end);
  co_await never.AsyncWait(context);
}

class Native final : public dataquery::NativeTransaction {
 public:
  explicit Native(std::shared_ptr<State> state) : state_(std::move(state)) {}
  ~Native() override { end("closed"); }

  std::chrono::milliseconds operationTimeout() const noexcept override {
    return state_->operationTimeout;
  }
  Task<> commit(MessageContext context) override {
    if (state_->commitTime > 0ms) {
      co_await waitFor(context, state_->commitTime);
      if (context.cancelled()) throw std::runtime_error("no answer");
    }
    end("commit");
    if (state_->commitError) std::rethrow_exception(std::exchange(state_->commitError, {}));
    for (int value : work) state_->written.add(value);
  }
  Task<> rollback(MessageContext) override {
    end("rollback");
    co_return;
  }
  OperationError operationError(Error error) override {
    return {std::move(error), !state_->failedOperationAborts};
  }

  std::vector<int> work;

 private:
  void end(const std::string& how) {
    if (std::exchange(ended_, true)) return;
    state_->log.add(how);
    --state_->open;
  }
  std::shared_ptr<State> state_;
  bool ended_{};
};

using Action = std::function<Task<>(MessageContext, int)>;

// A plain Query joins, or writes by itself.
struct Write final {
  std::shared_ptr<State> state;
  Action action;
  bool query{};

  template <typename Stream>
  std::shared_ptr<dataquery::TransactionScope> transaction(const MessageContext& invocation,
                                                           Stream& stream) const {
    if (query) return dataquery::TransactionScope::find(invocation, state.get());
    return dataquery::TransactionScope::require(invocation, stream, stream.environment());
  }
  Task<> execute(dataquery::NativeTransaction& native, const MessageContext& context, auto& sc,
                 int&, const int& value, Plain&) {
    EXPECT_EQ(state->running++, 0);
    struct Finished final {
      std::atomic<int>& running;
      ~Finished() { --running; }
    } finished{state->running};
    co_await boost::asio::post(co_await boost::asio::this_coro::executor, boost::asio::use_awaitable);
    if (action) co_await action(context, value);
    dynamic_cast<Native&>(native).work.push_back(value);
    co_await sc.collect(context, value);
  }
  Task<> execute(MessageContext context, auto& sc, int&, const int& value, Plain&) {
    state->written.add(value);
    co_await sc.collect(context, value);
  }
};

struct Store final {
  using Options = std::optional<Level>;
  using Function = EndpointFunction<Options>;
  std::shared_ptr<State> state = std::make_shared<State>();

  const void* identity() const { return state.get(); }
  Options options(const config::QueryEndpointConfig& config) const { return config.isolationLevel; }
  void checkJoin(const Options& outer, const Options& inner) const {
    if (inner > outer) throw std::runtime_error("stricter");
  }
  Task<std::unique_ptr<dataquery::NativeTransaction>> begin(MessageContext, std::string, Options) {
    if (state->beginFails) throw std::runtime_error("no connection");
    ++state->begun;
    ++state->open;
    co_return std::make_unique<Native>(state);
  }

  StepPtr write(Graph& graph, Action action = {}, Then then = {}, Plain handler = {}) const {
    return graph.statement(handler, Write{state, std::move(action)}, std::move(then));
  }
  StepPtr query(Graph& graph) const { return graph.query(Plain{}, Write{state, {}, true}); }

  std::shared_ptr<Recorded<Ended>> bind(const TransactionPtr& entry, Function function = {}) const {
    auto ended = function.ended;
    entry->setTransactionEndpoint(
        std::make_shared<dataquery::TransactionEndpoint<int, Function, Store>>(
            *entry, std::move(function), *this));
    return ended;
  }
  Values written() const { return state->written.all(); }
  Log log() const { return state->log.all(); }
  int open() const { return state->open.load(); }
};

bool isFailure(const Error& error) {
  try {
    if (error) std::rethrow_exception(error);
  } catch (const Failure&) {
    return true;
  } catch (...) {
  }
  return false;
}

Kinds kinds(const StepPtr& step) {
  Kinds result;
  for (const auto& error : step->errors()) result.push_back(kind(error));
  return result;
}

TEST(Transaction, DecisionIsExecutedBeforeTheCallReturns) {
  run([]() -> Task<> {
    for (const auto decision : {kCommit, kRollback}) {
      Store store;
      Graph graph;
      auto write = store.write(graph);
      auto save = graph.transaction("Save", [&](MessageContext context, int value, Out out) -> Task<> {
        co_await write->run(context, 1);
        co_await write->run(context, 2);
        co_await out(context, value);
      });
      auto ended = store.bind(save);
      EXPECT_FALSE(co_await call(save, collect([&](MessageContext context, int value) -> Task<TransactionDecision> {
        EXPECT_EQ(value, 7);
        // The collector runs outside the transaction and only decides.
        EXPECT_FALSE(dataquery::TransactionScope::current(context));
        EXPECT_TRUE(store.log().empty());
        co_return decision;
      })));
      EXPECT_EQ(store.written(), decision == kCommit ? (Values{1, 2}) : Values{});
      EXPECT_EQ(store.open(), 0);
      EXPECT_EQ(write->values(), (Values{1, 2}));
      EXPECT_EQ(ended->all(), (Endings{{decision == kCommit ? Outcome::kCommitted
                                                            : Outcome::kRolledBack, ""}}));
    }
  }());
}

TEST(Transaction, FailedOperationLeavesThroughTheErrorOutput) {
  run([]() -> Task<> {
    for (const bool aborts : {false, true}) {
      Store store;
      store.state->failedOperationAborts = aborts;
      Graph graph;
      auto good = store.write(graph);
      auto bad = store.write(graph, [](MessageContext, int) -> Task<> { throw Failure(); co_return; });
      auto save = graph.transaction("Save", [&](MessageContext context, int value, Out out) -> Task<> {
        co_await good->run(context, 1);
        co_await bad->run(context, 2);
        co_await bad->run(context, 3);
        co_await out(context, value);
      });
      auto ended = store.bind(save);
      const auto error = co_await call(save, kCommit);
      EXPECT_EQ(bad->errors().size(), 2);
      EXPECT_EQ(text(bad->errors().at(0)), "no");
      if (aborts) {
        EXPECT_EQ(kind(error), "aborted");
        EXPECT_TRUE(isFailure(causeOf(error)));
        EXPECT_EQ(text(error), "Transaction \"Save\": transaction aborted: no");
        EXPECT_EQ(ended->all(), (Endings{{Outcome::kFailed, "aborted"}}));
        EXPECT_EQ(store.written(), Values{});
      } else {
        EXPECT_FALSE(error);
        EXPECT_EQ(store.written(), Values{1});
      }
      EXPECT_EQ(store.open(), 0);
    }
  }());
}

TEST(Transaction, NextOperationRunsInsideTheEmission) {
  run([]() -> Task<> {
    Store store;
    Graph graph;
    auto second = store.write(graph);
    auto first = store.write(graph, {}, [&](MessageContext context, int value) -> Task<> {
      co_await second->run(context, value + 1);
    });
    auto save = graph.transaction("Save", [&](MessageContext context, int value, Out out) -> Task<> {
      co_await first->run(context, 1);
      co_await out(context, value);
    });
    store.bind(save);
    EXPECT_FALSE(co_await call(save, kCommit));
    EXPECT_EQ(store.written(), (Values{1, 2}));
  }());
}

TEST(Transaction, ApplicationDecidesAfterTheContextHasEnded) {
  run([]() -> Task<> {
    for (const bool deadline : {true, false}) {
      for (const auto decision : {kCommit, kRollback, kContinue}) {
        Store store;
        Graph graph;
        std::stop_source caller;
        auto write = store.write(graph);
        auto late = store.write(graph);
        auto save = graph.transaction("Save", [&](MessageContext context, int value, Out out) -> Task<> {
          co_await write->run(context, 1);
          if (!deadline) caller.request_stop();
          co_await sleepFor(80ms);
          co_await late->run(context, 2);
          co_await out(context, value);
        });
        Store::Function function;
        if (deadline) function.timeout = 50ms;
        store.bind(save, function);
        auto collector = decide({decision});
        const auto error =
            co_await call(save, collector, MessageContext{}.withExternalCancellation(caller.get_token()));
        EXPECT_EQ(kind(error), decision == kContinue ? "cancelled" : "");
        EXPECT_EQ(late->errors().size(), 1);
        EXPECT_EQ(collector->seen.all(), Values{7});
        EXPECT_EQ(store.written(), decision == kCommit ? Values{1} : Values{});
        EXPECT_EQ(store.open(), 0);
      }
    }
  }());
}

TEST(Transaction, NoResultRollsBackWhenTheContextEnds) {
  run([]() -> Task<> {
    for (const bool deadline : {true, false}) {
      Store store;
      Graph graph;
      std::stop_source caller;
      auto save = graph.transaction("Save", [&](MessageContext, int, Out) -> Task<> {
        if (deadline) co_return;
        co_await graph.spawn([&]() -> Task<> {
          co_await sleepFor(20ms);
          caller.request_stop();
        });
      });
      auto ended = store.bind(save);
      auto context = MessageContext{}.withExternalCancellation(caller.get_token());
      if (deadline) context = within(context, 20ms);
      EXPECT_EQ(kind(co_await call(save, decide({kCommit}), context)), "cancelled");
      co_await graph.join();
      EXPECT_EQ(store.log(), Log{"rollback"});
      EXPECT_EQ(store.open(), 0);
      EXPECT_EQ(ended->all(), (Endings{{Outcome::kRolledBack, "cancelled"}}));
    }
  }());
}

TEST(Transaction, OperationIsInterruptedByItsTimeoutNotTheCall) {
  run([]() -> Task<> {
    Store store;
    store.state->operationTimeout = 20ms;
    Graph graph;
    auto slow = store.write(graph, [](MessageContext context, int) -> Task<> {
      EXPECT_TRUE(context.deadline());
      co_await waitFor(context, 30s);
      if (context.cancelled()) throw Failure();
    });
    auto write = store.write(graph);
    auto save = graph.transaction("Save", [&](MessageContext context, int value, Out out) -> Task<> {
      co_await slow->run(context, 1);
      co_await write->run(context, 2);
      co_await out(context, value);
    });
    store.bind(save);
    EXPECT_FALSE(co_await call(save, kCommit));
    EXPECT_EQ(slow->errors().size(), 1);
    EXPECT_EQ(store.written(), Values{2});
  }());
}

TEST(Transaction, ParallelBranchesAreQueued) {
  run([]() -> Task<> {
    Store store;
    Graph graph;
    auto write = store.write(graph);
    auto save = graph.transaction("Save", [&](MessageContext context, int, Out out) -> Task<> {
      for (int number = 0; number < 8; ++number) {
        co_await graph.spawn([&write, context, out, number]() -> Task<> {
          co_await write->run(context, number);
          co_await out(context, number);
        });
      }
    });
    store.bind(save);
    std::vector<TransactionDecision> decisions(8, kContinue);
    decisions.back() = kCommit;
    EXPECT_FALSE(co_await call(save, decide(decisions)));
    co_await graph.join();
    auto written = store.written();
    std::sort(written.begin(), written.end());
    EXPECT_EQ(written, (Values{0, 1, 2, 3, 4, 5, 6, 7}));
    EXPECT_TRUE(write->errors().empty());
  }(), 4);
}

TEST(Transaction, ResultsAfterTheDecisionAreDroppedAndCallbacksDoNotOverlap) {
  run([]() -> Task<> {
    Store store;
    Graph graph;
    auto save = graph.transaction("Save", [&](MessageContext context, int, Out out) -> Task<> {
      for (int number = 0; number < 3; ++number)
        co_await graph.spawn([context, out, number]() -> Task<> { co_await out(context, number); });
    });
    store.bind(save);
    std::atomic<int> calls{}, running{};
    EXPECT_FALSE(co_await call(save, collect([&](MessageContext, int) -> Task<TransactionDecision> {
      EXPECT_EQ(running++, 0);
      co_await sleepFor(5ms);
      --running;
      co_return ++calls == 2 ? kCommit : kContinue;
    })));
    co_await graph.join();
    EXPECT_EQ(calls.load(), 2);
  }(), 4);
}

TEST(Transaction, LateOperationsAreRefused) {
  run([]() -> Task<> {
    Store store;
    Graph graph;
    auto write = store.write(graph);
    auto query = store.query(graph);
    std::optional<MessageContext> kept;
    Out keptOut;
    auto save = graph.transaction("Save", [&](MessageContext context, int value, Out out) -> Task<> {
      kept = context;
      keptOut = out;
      co_await out(context, value);
    });
    store.bind(save);
    auto collector = decide({kCommit});
    EXPECT_FALSE(co_await call(save, collector));
    co_await write->run(*kept, 1);
    co_await query->run(*kept, 2);
    co_await keptOut(*kept, 99);
    EXPECT_EQ(kinds(write), Kinds{"closed"});
    EXPECT_EQ(kinds(query), Kinds{"closed"});
    EXPECT_EQ(store.written(), Values{});
    EXPECT_EQ(collector->seen.all(), Values{7});
  }());
}

TEST(Transaction, StatementNeedsATransactionAndAQueryJoinsOne) {
  run([]() -> Task<> {
    Store store;
    Graph graph;
    auto write = store.write(graph);
    auto query = store.query(graph);
    auto save = graph.transaction("Save", [&](MessageContext context, int value, Out out) -> Task<> {
      co_await write->run(context, 1);
      co_await query->run(context, 2);
      co_await out(context, value);
    });
    store.bind(save);
    EXPECT_FALSE(co_await call(save, kRollback));
    EXPECT_EQ(store.written(), Values{});
    EXPECT_FALSE(co_await call(save, kCommit));
    co_await write->run({}, 9);
    EXPECT_EQ(kinds(write), Kinds{"required"});
    EXPECT_EQ(text(write->errors().at(0)), "Statement \"Write\" runs only inside a Transaction");
    co_await query->run({}, 3);
    EXPECT_EQ(store.written(), (Values{1, 2, 3}));
  }());
}

TEST(Transaction, NestedCallJoins) {
  run([]() -> Task<> {
    for (const auto decision : {kCommit, kRollback}) {
      Store store;
      Graph graph({{.name = "Inner"}, {.name = "Outer"}});
      auto write = store.write(graph);
      auto inner = graph.transaction("Inner", [&](MessageContext context, int value, Out out) -> Task<> {
        co_await write->run(context, 2);
        co_await out(context, value);
      });
      auto ended = store.bind(inner);
      auto outer = graph.transaction("Outer", [&](MessageContext context, int value, Out out) -> Task<> {
        co_await write->run(context, 1);
        EXPECT_FALSE(co_await call(inner, decide({decision}), context));
        EXPECT_TRUE(store.log().empty());
        co_await write->run(context, 3);
        co_await out(context, value);
      });
      store.bind(outer);
      const auto error = co_await call(outer, kCommit);
      if (decision == kCommit) {
        EXPECT_FALSE(error);
        EXPECT_EQ(store.written(), (Values{1, 2, 3}));
        EXPECT_EQ(ended->all(), (Endings{{Outcome::kJoined, ""}}));
      } else {
        EXPECT_EQ(kind(error), "aborted");
        EXPECT_NE(text(error).find("\"Inner\" was rolled back"), std::string::npos) << text(error);
        EXPECT_EQ(ended->all(), (Endings{{Outcome::kRolledBack, ""}}));
        EXPECT_EQ(store.written(), Values{});
      }
      EXPECT_EQ(store.state->begun.load(), 1);
    }
  }());
}

TEST(Transaction, StricterNestedCallIsRefusedAndAnotherStoreIsSeparate) {
  run([]() -> Task<> {
    Store store, other;
    Graph graph({{.name = "Strict", .level = Level::kSerializable},
                 {.name = "Separate"},
                 {.name = "Outer"}});
    auto write = store.write(graph);
    auto separateWrite = other.write(graph);
    auto strict = graph.transaction(
        "Strict", [](MessageContext, int, Out) -> Task<> { ADD_FAILURE() << "must not run"; co_return; });
    store.bind(strict);
    auto separate = graph.transaction("Separate", [&](MessageContext context, int value, Out out) -> Task<> {
      co_await separateWrite->run(context, 1);
      co_await out(context, value);
    });
    other.bind(separate);
    auto outer = graph.transaction("Outer", [&](MessageContext context, int value, Out out) -> Task<> {
      const auto refused = co_await call(strict, decide({kCommit}), context);
      EXPECT_EQ(kind(refused), "not started");
      EXPECT_NE(text(refused).find("stricter"), std::string::npos);
      EXPECT_FALSE(co_await call(separate, decide({kCommit}), context));
      co_await write->run(context, 2);
      co_await out(context, value);
    });
    store.bind(outer);
    EXPECT_FALSE(co_await call(outer, kRollback));
    EXPECT_EQ(store.written(), Values{});
    EXPECT_EQ(other.written(), Values{1});
    EXPECT_EQ(store.open() + other.open(), 0);
  }());
}

TEST(Transaction, CommitErrorsKeepTheirMeaning) {
  run([]() -> Task<> {
    const auto cause = std::make_exception_ptr(Failure());
    const std::vector<std::pair<Error, Ended>> cases{
        {std::make_exception_ptr(TransactionConflictError("Save", cause)),
         {Outcome::kFailed, "conflict"}},
        {std::make_exception_ptr(TransactionCommitError("Save", cause)),
         {Outcome::kFailed, "commit failed"}},
        {std::make_exception_ptr(TransactionOutcomeUnknownError("Save", cause)),
         {Outcome::kUnknown, "unknown"}},
        {cause, {Outcome::kUnknown, "unknown"}}};
    for (const auto& [commitError, expected] : cases) {
      Store store;
      store.state->commitError = commitError;
      Graph graph;
      auto save = graph.transaction(
          "Save", [](MessageContext context, int value, Out out) -> Task<> { co_await out(context, value); });
      auto ended = store.bind(save);
      const auto error = co_await call(save, kCommit);
      EXPECT_EQ(kind(error), expected.error);
      EXPECT_TRUE(isFailure(causeOf(error)));
      EXPECT_EQ(ended->all(), Endings{expected});
    }
  }());
}

TEST(Transaction, UnconfirmedCommitIsUnknownAndClosesTheConnection) {
  run([]() -> Task<> {
    Store store;
    store.state->commitTime = 60s;
    Graph graph;
    auto save = graph.transaction(
        "Save", [](MessageContext context, int value, Out out) -> Task<> { co_await out(context, value); });
    auto ended = store.bind(save);
    EXPECT_EQ(kind(co_await call(save, kCommit)), "unknown");
    EXPECT_EQ(store.log(), Log{"closed"});
    EXPECT_EQ(store.open(), 0);
    EXPECT_EQ(ended->all(), (Endings{{Outcome::kUnknown, "unknown"}}));
  }());
}

TEST(Transaction, NotStarted) {
  run([]() -> Task<> {
    for (const std::string reason : {"refused", "store", "disabled", "cancelled"}) {
      Store store;
      store.state->beginFails = reason == "store";
      Graph graph({{.name = "Save", .enabled = reason != "disabled"}});
      auto save = graph.transaction(
          "Save", [](MessageContext, int, Out) -> Task<> { ADD_FAILURE() << "must not run"; co_return; });
      Store::Function function;
      function.refuse = reason == "refused";
      auto ended = store.bind(save, function);
      std::stop_source caller;
      if (reason == "cancelled") caller.request_stop();
      const auto error = co_await call(save, decide({kCommit}),
                              MessageContext{}.withExternalCancellation(caller.get_token()));
      EXPECT_EQ(kind(error), "not started") << reason;
      EXPECT_TRUE(causeOf(error)) << reason;
      EXPECT_EQ(store.open(), 0);
      EXPECT_EQ(ended->all().size(), reason == "store" || reason == "cancelled" ? 1 : 0) << reason;
    }
  }());
}

TEST(Transaction, ExceptionRollsBackAndReachesTheCaller) {
  run([]() -> Task<> {
    for (const std::string place : {"body", "behind", "collector"}) {
      Store store;
      Graph graph;
      const auto fail = [&](std::string_view where) {
        if (place == where) throw Failure();
      };
      auto write = store.write(graph, {}, [&](MessageContext, int) -> Task<> { fail("behind"); co_return; });
      auto save = graph.transaction("Save", [&](MessageContext context, int value, Out out) -> Task<> {
        co_await write->run(context, 1);
        fail("body");
        co_await out(context, value);
      });
      auto ended = store.bind(save);
      const auto error = co_await call(save, collect([&](MessageContext, int) -> Task<TransactionDecision> {
        fail("collector");
        co_return kCommit;
      }));
      EXPECT_TRUE(error) << place;
      EXPECT_TRUE(isFailure(error));
      EXPECT_TRUE(write->errors().empty()) << "the graph behind an operation did not fail it";
      EXPECT_EQ(store.log(), Log{"rollback"});
      EXPECT_EQ(ended->all(), (Endings{{Outcome::kRolledBack, "other"}}));
      EXPECT_EQ(store.written(), Values{});
    }
  }());
}

TEST(Transaction, CollectorThatThrowsOnAnotherTaskEndsTheCall) {
  run([]() -> Task<> {
    Store store;
    Graph graph;
    auto save = graph.transaction("Save", [&](MessageContext context, int value, Out out) -> Task<> {
      co_await graph.spawn([context, value, out]() -> Task<> { co_await out(context, value); });
    });
    store.bind(save);
    const auto error =
        co_await call(save, collect([](MessageContext, int) -> Task<TransactionDecision> { throw Failure(); co_return kCommit; }));
    co_await graph.join();
    EXPECT_TRUE(error);
    EXPECT_TRUE(isFailure(error));
    EXPECT_EQ(store.log(), Log{"rollback"});
  }());
}

// Cancelling the coroutine of the caller must not leave a connection behind.
TEST(Transaction, CancelledCoroutineReleasesTheConnection) {
  run([]() -> Task<> {
    for (const std::string place : {"operation", "waiting", "commit"}) {
      Store store;
      if (place == "commit") store.state->commitTime = 200ms;
      Graph graph;
      Event entered, finished;
      auto write = store.write(graph, [&](MessageContext, int) -> Task<> {
        if (place != "operation") co_return;
        entered.Send();
        co_await sleepFor(30s);
      });
      auto save = graph.transaction("Save", [&](MessageContext context, int value, Out out) -> Task<> {
        co_await write->run(context, 1);
        if (place == "waiting") entered.Send();
        if (place == "commit") co_await out(context, value);
      });
      auto ended = store.bind(save);
      bool callerSeesIt = false;
      auto collector = collect([&](MessageContext, int) -> Task<TransactionDecision> {
        entered.Send();
        co_return kCommit;
      });
      boost::asio::cancellation_signal cancel;
      Error error;
      const auto executor = co_await boost::asio::this_coro::executor;
      boost::asio::co_spawn(executor, [&]() -> Task<Error> {
                              const auto result = co_await call(save, collector);
                              const auto state = co_await boost::asio::this_coro::cancellation_state;
                              callerSeesIt = state.cancelled() != boost::asio::cancellation_type::none;
                              co_return result;
                            },
                            boost::asio::bind_cancellation_slot(
                                cancel.slot(), [&](Error unexpected, Error result) {
                                  error = unexpected ? unexpected : result;
                                  finished.Send();
                                }));
      co_await entered.AsyncWait();
      if (place == "commit") co_await sleepFor(50ms);
      cancel.emit(boost::asio::cancellation_type::terminal);
      co_await finished.AsyncWait(within({}, 5s));
      EXPECT_TRUE(finished.IsReady()) << place;
      if (!finished.IsReady()) std::abort();  // the coroutine still uses this frame
      EXPECT_TRUE(callerSeesIt) << place;
      EXPECT_EQ(store.open(), 0) << place;
      EXPECT_EQ(ended->all().size(), 1) << place;
      // A decision that was taken is executed.
      EXPECT_EQ(static_cast<bool>(error), place != "commit") << place << text(error);
      EXPECT_EQ(store.log(), Log{place == "commit" ? "commit" : "rollback"}) << place;
      EXPECT_EQ(store.written(), place == "commit" ? Values{1} : Values{}) << place;
    }
  }());
}

TEST(Transaction, OperationCannotWaitForItsOwnConnection) {
  run([]() -> Task<> {
    Store store;
    Graph graph({{.name = "Save"}, {.name = "Inner"}});
    auto other = store.write(graph);
    auto inner = graph.transaction(
        "Inner", [](MessageContext, int, Out) -> Task<> { ADD_FAILURE() << "must not run"; co_return; });
    store.bind(inner);
    auto write = store.write(graph, [&](MessageContext context, int value) -> Task<> {
      co_await other->run(context, value);
      EXPECT_EQ(kind(co_await call(inner, decide({kCommit}), context)), "not started");
    });
    auto save = graph.transaction("Save", [&](MessageContext context, int value, Out out) -> Task<> {
      co_await write->run(context, 1);
      co_await out(context, value);
    });
    store.bind(save);
    EXPECT_FALSE(co_await call(save, kCommit));
    EXPECT_EQ(other->errors().size(), 1);
    EXPECT_NE(text(other->errors().at(0)).find("before it has finished"), std::string::npos);
    EXPECT_EQ(store.written(), Values{1});
  }());
}

TEST(Transaction, ReplacedContextDoesNotLoseTheTransaction) {
  run([]() -> Task<> {
    Store store;
    Graph graph;
    auto write = store.write(graph, {}, {}, Plain{.detached = true});
    auto save = graph.transaction("Save", [&](MessageContext context, int value, Out out) -> Task<> {
      co_await write->run(context, 1);
      co_await out(context, value);
    });
    store.bind(save);
    EXPECT_FALSE(co_await call(save, kRollback));
    EXPECT_EQ(write->values(), Values{1});
    EXPECT_TRUE(write->errors().empty());
    EXPECT_EQ(store.written(), Values{});
  }());
}

TEST(Transaction, Metrics) {
  run([]() -> Task<> {
    Store store;
    Graph graph;
    auto write = store.write(graph);
    auto save = graph.transaction("Save", [&](MessageContext context, int value, Out out) -> Task<> {
      co_await write->run(context, 1);
      co_await out(context, value);
    });
    store.bind(save);
    EXPECT_FALSE(co_await call(save, kCommit));
    co_await write->run({}, 1);
    auto& metrics = graph.environment.metrics;
    EXPECT_EQ(metrics.counter("dataquery_endpoint.requests_total",
                              {{"connector", "database"}, {"endpoint", "Save options"},
                               {"operation", "Transaction"}}).count(), 1);
    metrics::Labels labels{{"statement", "Write"}, {"operation", "Execute"}};
    EXPECT_EQ(metrics.counter("dataquery_statement.requests_total", labels).count(), 2);
    EXPECT_EQ(metrics.counter("dataquery_statement.results_total", labels).count(), 1);
    labels["outcome"] = "error";
    EXPECT_EQ(metrics.counter("dataquery_statement.failures_total", labels).count(), 1);
  }());
}

// The Statement operator itself, connected the way a generated graph does it.
TEST(Transaction, StatementStreamInAGraph) {
  run([]() -> Task<> {
    Store store;
    Graph graph;
    auto& environment = graph.environment;
    auto save = makeTransaction<int, int, Environment>(
        environment.config.entries[0], environment);
    using Consumer = dataquery::Endpoint<int, int, Error, Plain, Write>;
    std::shared_ptr<Consumer> consumer;
    auto& statement = save->statement(
        environment.config.steps[0], StreamType<int>{}, StreamType<Error>{},
        make_function([&](MessageContext context, const int& value) {
          return consumer->consume(std::move(context), Payload<int>::make(value));
        }, "statement-test"));
    consumer = std::make_shared<Consumer>(statement, Plain{}, Write{store.state, {}});
    save->setSource(statement);
    store.bind(save);
    auto collector = decide({kCommit});
    EXPECT_FALSE(co_await call(save, collector));
    EXPECT_EQ(store.written(), Values{7});
    EXPECT_EQ(collector->seen.all(), Values{7});
  }());
}
}  // namespace
