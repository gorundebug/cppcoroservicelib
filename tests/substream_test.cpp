#include <atomic>
#include <future>
#include <type_traits>
#include <thread>

#include <gtest/gtest.h>
#include <boost/asio/co_spawn.hpp>
#include <boost/asio/use_future.hpp>
#include <boost/asio/io_context.hpp>
#include <boost/asio/steady_timer.hpp>

#include <servicelib/transformation/streams.hpp>

namespace {
using namespace servicelib;
using boost::asio::awaitable;

// Only the test driver blocks; graph callbacks directly await each other.
void run(awaitable<void> operation) {
  boost::asio::io_context io;
  auto result = boost::asio::co_spawn(io, std::move(operation), boost::asio::use_future);
  io.run();
  result.get();
}
using namespace std::chrono_literals;
struct Types { template <typename> struct DataType {}; };
struct Work {
  std::function<awaitable<int>(MessageContext, int)>* function;
  template <typename Output>
  awaitable<void> operator()(MessageContext context, StreamBase&, int& value, Output&& output) const {
    const auto mapped = *function ? co_await (*function)(context, value) : value * 2;
    if (mapped < 0) co_return;
    co_await output.out(context, mapped);
    co_await output.out(context, mapped + 1);
  }
};
class App final : public StreamExecutionEnvironment<App, Types> {
 public:
  using Entry = SubStream<int, int, App>;
  std::shared_ptr<Entry> entry;
  std::function<awaitable<int>(MessageContext, int)> function;
  void init() {
    config::SubStreamConfig cfg;
    cfg.id = 101; cfg.name = "lookup";
    entry = makeSubStream<int, int, App>(cfg, *this);
    config::MapStreamConfig map;
    map.id = 102; map.name = "work";
    auto& result = entry->map(map, StreamType<int>{}, StreamFunction(Work{&function}));
    entry->setSource(result);
  }
  void prepare() { static_cast<void>(getExecutionRuntime<>()); }
};
template <typename Function>
std::shared_ptr<SubStreamCollector<int>> collect(Function function) {
  return std::make_shared<SubStreamCollectorFunc<int>>(
      [function = std::move(function)](MessageContext context, const int& value) mutable -> awaitable<bool> {
        if constexpr (std::is_same_v<std::invoke_result_t<Function&, MessageContext, const int&>, bool>) {
          co_return function(std::move(context), value);
        } else {
          co_return co_await function(std::move(context), value);
        }
      });
}

TEST(SubStream, ConcurrentCallsShareGraphAndStreamId) {
  App app; app.init(); app.prepare();
  auto context = MessageContext{}.withStreamId("same-parent");
  std::vector<std::future<void>> calls;
  for (int i = 0; i < 100; ++i) {
    calls.push_back(std::async(std::launch::async, [&, i] {
      int count = 0;
      run(app.entry->consume(context, Payload<int>::make(i), collect([&](MessageContext caller, const int& value) {
        EXPECT_EQ(caller.streamId(), "same-parent"); EXPECT_EQ(value, i * 2); ++count; return true;
      })));
      EXPECT_EQ(count, 1);
    }));
  }
  for (auto& call : calls) call.get();
}

TEST(SubStream, FalseKeepsWaitingAndNestedBodyRestoresOuterCall) {
  App app; app.init(); app.prepare();
  app.function = [&](MessageContext context, int depth) -> awaitable<int> {
    if (depth == 0) co_return 0;
    int result = -1;
    co_await app.entry->consume(context, Payload<int>::make(depth - 1), collect([&](MessageContext, const int& value) {
      result = value + 10; return true;
    }));
    co_return result;
  };
  std::vector<int> results;
  run(app.entry->consume({}, Payload<int>::make(5), collect([&](MessageContext, const int& value) {
    results.push_back(value); return results.size() == 2;
  })));
  EXPECT_EQ(results, (std::vector<int>{50, 51}));
}

TEST(SubStream, ConcurrentNestedCallsKeepResultsIsolated) {
  App app; app.init(); app.prepare();
  ContextKey<int> key;
  const auto context = MessageContext{}.withStreamId("shared-parent")
      .withLocalValue(key, std::make_shared<int>(77));
  app.function = [&](MessageContext current, int value) -> awaitable<int> {
    EXPECT_EQ(current.streamId(), "shared-parent");
    EXPECT_EQ(*current.localValue(key), 77);
    if (value < 1000) co_return value * 2;
    int result = -1;
    co_await app.entry->consume(current, Payload<int>::make(value - 1000),
        collect([&](MessageContext caller, const int& nested) {
          EXPECT_EQ(caller.streamId(), "shared-parent");
          EXPECT_EQ(*caller.localValue(key), 77);
          result = nested + 100;
          return true;
        }));
    co_return result;
  };
  std::vector<std::future<void>> calls;
  for (int value = 0; value < 32; ++value) {
    calls.push_back(std::async(std::launch::async, [&, value] {
      int count = 0;
      run(app.entry->consume(context, Payload<int>::make(2000 + value),
          collect([&](MessageContext caller, const int& result) {
            EXPECT_EQ(caller.streamId(), "shared-parent");
            EXPECT_EQ(*caller.localValue(key), 77);
            EXPECT_EQ(result, value * 2 + 200);
            ++count;
            return true;
          })));
      EXPECT_EQ(count, 1);
    }));
  }
  for (auto& call : calls) call.get();
}

TEST(SubStream, WaitingInvocationDoesNotBlockSiblingOnOneWorker) {
  App app; app.init(); app.prepare();
  boost::asio::io_context io;
  detail::SingleUseEvent waiting;
  std::stop_source stop;
  app.function = [&](MessageContext, int value) -> awaitable<int> {
    if (value == 0) { waiting.Send(); co_return -1; }
    co_return value;
  };
  bool siblingCompleted = false;
  auto blocked = boost::asio::co_spawn(io, [&]() -> awaitable<void> {
    EXPECT_THROW(co_await app.entry->consume(
        MessageContext{}.withStreamId("same-parent").withStopToken(stop.get_token()),
        Payload<int>::make(0), collect([](MessageContext, const int&) {
          ADD_FAILURE(); return true;
        })), std::runtime_error);
    EXPECT_TRUE(siblingCompleted);
  
    co_return;
  }, boost::asio::use_future);
  auto sibling = boost::asio::co_spawn(io, [&]() -> awaitable<void> {
    co_await waiting.AsyncWait();
    co_await app.entry->consume(MessageContext{}.withStreamId("same-parent"),
        Payload<int>::make(7), collect([&](MessageContext, const int& value) {
          EXPECT_EQ(value, 7); siblingCompleted = true; return true;
        }));
    stop.request_stop();
  
    co_return;
  }, boost::asio::use_future);
  io.run();
  blocked.get(); sibling.get();
}

TEST(SubStream, ConcurrentNestedInvocationsCanSuspendOnOneWorker) {
  App app; app.init(); app.prepare();
  boost::asio::io_context io;
  detail::SingleUseEvent allWaiting, release;
  int waiting = 0;
  app.function = [&](MessageContext context, int value) -> awaitable<int> {
    if (value >= 1000) {
      int nested = -1;
      co_await app.entry->consume(context, Payload<int>::make(value - 1000),
          collect([&](MessageContext, const int& result) {
            nested = result; return true;
          }));
      co_return nested + 10;
    }
    if (++waiting == 100) allWaiting.Send();
    co_await release.AsyncWait();
    co_return value * 2;
  };
  std::vector<std::future<void>> calls;
  for (int value = 0; value < 100; ++value) {
    calls.push_back(boost::asio::co_spawn(io, [&, value]() -> awaitable<void> {
      int received = 0;
      co_await app.entry->consume(MessageContext{}.withStreamId("same-parent"),
          Payload<int>::make(1000 + value), collect([&](MessageContext context, const int& result) {
            EXPECT_EQ(context.streamId(), "same-parent");
            EXPECT_EQ(result, value * 2 + 10); ++received; return true;
          }));
      EXPECT_EQ(received, 1);
    
    co_return;
  }, boost::asio::use_future));
  }
  auto releaser = boost::asio::co_spawn(io, [&]() -> awaitable<void> {
    co_await allWaiting.AsyncWait(); release.Send();
  
    co_return;
  }, boost::asio::use_future);
  io.run();
  for (auto& call : calls) call.get();
  releaser.get();
}

TEST(SubStream, CancellationDrainsSuspendedCollectorOnOneWorker) {
  App app; app.init(); app.prepare();
  boost::asio::io_context io;
  detail::SingleUseEvent entered, release;
  std::stop_source stop;
  bool exited = false;
  auto call = boost::asio::co_spawn(io, [&]() -> awaitable<void> {
    EXPECT_THROW(co_await app.entry->consume(MessageContext{}.withStopToken(stop.get_token()),
        Payload<int>::make(1), collect([&](MessageContext, const int&) -> awaitable<bool> {
          entered.Send(); co_await release.AsyncWait(); exited = true; co_return false;
        })), std::runtime_error);
    EXPECT_TRUE(exited);
  
    co_return;
  }, boost::asio::use_future);
  auto canceller = boost::asio::co_spawn(io, [&]() -> awaitable<void> {
    co_await entered.AsyncWait(); stop.request_stop(); EXPECT_FALSE(exited); release.Send();
  
    co_return;
  }, boost::asio::use_future);
  io.run();
  call.get(); canceller.get();
}

TEST(SubStream, CollectorCanCallSameEntry) {
  App app; app.init(); app.prepare();
  int result = 0;
  run(app.entry->consume({}, Payload<int>::make(3), collect([&](MessageContext context, const int& value) -> awaitable<bool> {
    co_await app.entry->consume(context, Payload<int>::make(value), collect([&](MessageContext, const int& nested) {
      result = nested; return true;
    }));
    co_return true;
  })));
  EXPECT_EQ(result, 12);
}

TEST(SubStream, CancellationClearsRetainedContextAndDoesNotCancelSibling) {
  App app; app.init(); app.prepare();
  std::promise<MessageContext> held;
  app.function = [&](MessageContext context, int value) -> awaitable<int> {
    if (value < 0) { held.set_value(context); co_return -1; }
    co_return value;
  };
  std::stop_source stop;
  auto callback = collect([](MessageContext, const int&) { ADD_FAILURE(); return true; });
  std::weak_ptr<SubStreamCollector<int>> weak = callback;
  auto call = std::async(std::launch::async, [&, callback = std::move(callback)]() mutable {
    EXPECT_THROW(run(app.entry->consume(MessageContext{}.withStopToken(stop.get_token()), Payload<int>::make(-1), std::move(callback))), std::runtime_error);
  });
  auto retained = held.get_future().get();
  run(app.entry->consume({}, Payload<int>::make(7), collect([](MessageContext, const int& value) { EXPECT_EQ(value, 7); return true; })));
  stop.request_stop(); call.get();
  EXPECT_TRUE(weak.expired());
  EXPECT_FALSE(retained.streamId().size());
}

TEST(SubStream, CancelledContextPrecedesCollectorAndTopologyValidation) {
  App app; app.init(); app.prepare();
  std::stop_source stop;
  stop.request_stop();
  const auto context = MessageContext{}.withStopToken(stop.get_token());
  EXPECT_THROW(run(app.entry->consume(context, Payload<int>::make(1), nullptr)),
               std::runtime_error);
  config::SubStreamConfig missingConfig;
  missingConfig.id = 103;
  missingConfig.name = "missing-body";
  auto missing = makeSubStream<int, int, App>(missingConfig, app);
  auto callback = collect([](MessageContext, const int&) {
    ADD_FAILURE() << "cancelled invocation reached collector";
    return true;
  });
  EXPECT_THROW(run(missing->consume(context, Payload<int>::make(1), callback)),
               std::runtime_error);
  EXPECT_THROW(run(app.entry->consume({}, Payload<int>::make(1), nullptr)),
               std::invalid_argument);
  EXPECT_THROW(run(missing->consume({}, Payload<int>::make(1), callback)),
               std::logic_error);
}

TEST(SubStream, DeadlineAndExternalCancellation) {
  App app; app.init(); app.prepare();
  app.function = [](MessageContext, int) -> awaitable<int> { co_return -1; };
  auto callback = collect([](MessageContext, const int&) { return true; });
  EXPECT_THROW(run(app.entry->consume(MessageContext{}.withDeadline(std::chrono::steady_clock::now() + 5ms), Payload<int>::make(1), callback)), std::runtime_error);
  std::stop_source stop;
  auto pending = std::async(std::launch::async, [&] {
    EXPECT_THROW(run(app.entry->consume(MessageContext{}.withExternalCancellation(stop.get_token()), Payload<int>::make(1), callback)), std::runtime_error);
  });
  stop.request_stop(); pending.get();
}

TEST(SubStream, CancellationDrainsActiveCollector) {
  for (const bool completed : {false, true}) {
  SCOPED_TRACE(completed);
  App app; app.init(); app.prepare();
  std::promise<void> entered;
  detail::SingleUseEvent release;
  std::stop_source stop;
  auto pending = std::async(std::launch::async, [&] {
    auto consume = [&] {
      run(app.entry->consume(MessageContext{}.withStopToken(stop.get_token()), Payload<int>::make(1), collect([&](MessageContext, const int&) -> awaitable<bool> {
        entered.set_value(); co_await release.AsyncWait(); co_return completed;
      })));
    };
    if (completed) {
      EXPECT_NO_THROW(consume());
    } else {
      EXPECT_THROW(consume(), std::runtime_error);
    }
  });
  entered.get_future().wait(); stop.request_stop();
  EXPECT_EQ(pending.wait_for(5ms), std::future_status::timeout);
  release.Send(); pending.get();
  }
}

TEST(SubStream, CollectorCompletionWinsItsOwnCancellation) {
  for (const bool completed : {false, true}) {
    SCOPED_TRACE(completed);
    App app; app.init(); app.prepare();
    std::stop_source stop;
    int called = 0;
    auto consume = [&] {
      run(app.entry->consume(MessageContext{}.withStopToken(stop.get_token()), Payload<int>::make(1), collect([&](MessageContext, const int&) {
        ++called;
        stop.request_stop();
        return completed;
      })));
    };
    if (completed) {
      EXPECT_NO_THROW(consume());
    } else {
      EXPECT_THROW(consume(), std::runtime_error);
    }
    EXPECT_EQ(called, 1);
  }
}

TEST(SubStream, CollectorExceptionPropagatesAndClosesCall) {
  App app; app.init(); app.prepare();
  int count = 0;
  EXPECT_THROW(run(app.entry->consume({}, Payload<int>::make(1), collect([&](MessageContext, const int&) -> bool {
    ++count; throw std::runtime_error("collector failure");
  }))), std::runtime_error);
  EXPECT_EQ(count, 1);
}

TEST(SubStream, TypedContextKeysRemainLocalAndNested) {
  ContextKey<int> first, second;
  auto outer = MessageContext{}.withLocalValue(first, std::make_shared<int>(1));
  auto inner = outer.withLocalValue(first, std::make_shared<int>(2)).withLocalValue(second, std::make_shared<int>(3));
  EXPECT_EQ(*outer.localValue(first), 1); EXPECT_EQ(*inner.localValue(first), 2);
  EXPECT_EQ(*inner.withPriority(5).localValue(second), 3);
  EXPECT_FALSE(MessageContext{}.withStreamId(std::string(inner.streamId())).localValue(first));
}

TEST(SubStream, ExternalCancellationAfterAdmissionReleasesOnlyItsInvocation) {
  App app; app.init(); app.prepare();
  boost::asio::io_context io;
  detail::SingleUseEvent entered;
  std::stop_source stop;
  std::optional<MessageContext> retained;
  app.function = [&](MessageContext context, int value) -> awaitable<int> {
    if (value == 0) {
      retained = std::move(context);
      entered.Send();
      co_return -1;
    }
    co_return value;
  };
  auto callback = collect([](MessageContext, const int&) {
    ADD_FAILURE() << "cancelled invocation produced a result";
    return true;
  });
  std::weak_ptr<SubStreamCollector<int>> weak = callback;
  bool returned = false;
  bool siblingCompleted = false;
  const auto parent = MessageContext{}.withStreamId("shared-parent");
  auto pending = boost::asio::co_spawn(io,
      [&, callback = std::move(callback)]() mutable -> awaitable<void> {
        EXPECT_THROW(co_await app.entry->consume(
            parent.withExternalCancellation(stop.get_token()),
            Payload<int>::make(0), std::move(callback)), std::runtime_error);
        returned = true;
        EXPECT_TRUE(weak.expired());
      
    co_return;
  }, boost::asio::use_future);
  auto canceller = boost::asio::co_spawn(io,
      [&]() -> awaitable<void> {
        co_await entered.AsyncWait();
        EXPECT_FALSE(returned);
        EXPECT_TRUE(retained.has_value());
        EXPECT_TRUE(stop.request_stop());
        co_await app.entry->consume(parent, Payload<int>::make(7),
            collect([&](MessageContext context, const int& value) {
              EXPECT_FALSE(context.cancelled());
              EXPECT_EQ(context.streamId(), "shared-parent");
              EXPECT_EQ(value, 7);
              siblingCompleted = true;
              return true;
            }));
      
    co_return;
  }, boost::asio::use_future);
  io.run();
  pending.get();
  canceller.get();
  EXPECT_TRUE(returned);
  EXPECT_TRUE(siblingCompleted);
  EXPECT_TRUE(retained.has_value());
  EXPECT_TRUE(weak.expired());
}

TEST(SubStream, DeadlineDuringAdmittedCollectorDrainsAndPreservesCompletion) {
  for (const bool completed : {false, true}) {
    SCOPED_TRACE(completed);
    App app; app.init(); app.prepare();
    boost::asio::io_context io;
    boost::asio::steady_timer timer{io};
    detail::SingleUseEvent release;
    bool collectorExited = false;
    int callbacks = 0;
    auto pending = boost::asio::co_spawn(io,
        [&]() -> awaitable<void> {
          const auto deadline = std::chrono::steady_clock::now() + 100ms;
          const auto consume = [&]() -> awaitable<void> {
            co_await app.entry->consume(MessageContext{}.withDeadline(deadline),
                Payload<int>::make(1), collect([&](MessageContext context, const int&) -> awaitable<bool> {
                  ++callbacks;
                  EXPECT_FALSE(context.cancelled());
                  timer.expires_at(deadline + 1ms);
                  timer.async_wait([&](const boost::system::error_code& error) {
                    EXPECT_FALSE(error);
                    EXPECT_FALSE(collectorExited);
                    release.Send();
                  });
                  co_await release.AsyncWait();
                  EXPECT_TRUE(context.cancelled());
                  collectorExited = true;
                  co_return completed;
                }));
          };
          if (completed) {
            EXPECT_NO_THROW(co_await consume());
          } else {
            EXPECT_THROW(co_await consume(), std::runtime_error);
          }
          EXPECT_TRUE(collectorExited);
          EXPECT_EQ(callbacks, 1);
        
    co_return;
  }, boost::asio::use_future);
    io.run();
    pending.get();
  }
}
}  // namespace

TEST(SubStreamCall, ConcurrentResultsSerializeCollectorAndDropLateValues) {
  std::atomic<int> active{0}, maximum{0}, received{0};
  auto callback = collect(
      [&](servicelib::MessageContext, const int&) {
        const int count = active.fetch_add(1) + 1;
        maximum.store(std::max(maximum.load(), count));
        std::this_thread::yield();
        active.fetch_sub(1);
        return received.fetch_add(1) + 1 == 8;
      });
  auto call = std::make_shared<servicelib::detail::SubStreamCall<int>>(
      servicelib::MessageContext{}, callback);
  std::vector<std::thread> producers;
  for (int i = 0; i < 8; ++i) producers.emplace_back([call, i] { run(call->deliver(i)); });
  for (auto& producer : producers) producer.join();
  run(call->wait({}));
  run(call->deliver(100));
  EXPECT_EQ(received.load(), 8);
  EXPECT_EQ(maximum.load(), 1);
}

TEST(SubStreamCall, ClosedInvocationReleasesCallbackAndIgnoresLateResults) {
  int received = 0;
  auto callback = collect(
      [&](servicelib::MessageContext, const int&) { ++received; return false; });
  std::weak_ptr<servicelib::SubStreamCollector<int>> weak = callback;
  auto call = std::make_shared<servicelib::detail::SubStreamCall<int>>(
      servicelib::MessageContext{}, std::move(callback));
  call->close();
  EXPECT_THROW(run(call->wait({})), std::runtime_error);
  run(call->deliver(1));
  EXPECT_TRUE(weak.expired());
  EXPECT_EQ(received, 0);
}

namespace {
struct GroupResults { CallResult<int> first; CallResult<int> second; };
struct GroupFunction {
  bool stopEarly{};
  GroupResults outcome;
  bool failDone{};
  int doneCalls{};
  bool done(MessageContext, const int&, const GroupResults& results) {
    ++doneCalls;
    if (failDone) throw std::runtime_error("CallGroup done failed");
    return stopEarly && results.first.ok();
  }
  template <typename Output>
  awaitable<void> results(MessageContext context, const int& value, const GroupResults& results, Output&& out) {
    EXPECT_FALSE(context.deadline());
    outcome = results;
    co_await out.out(context, value);
  }
};
struct GroupHandle final : ISubStreamHandle<int, int> {
  std::shared_ptr<App::Entry> target;
  config::SubStreamConfig cfg;
  explicit GroupHandle(std::shared_ptr<App::Entry> value) : target(std::move(value)) {
    cfg.id = static_cast<int>(target->getConfigId()); cfg.name = target->getName();
  }
  const config::SubStreamConfig& getConfig() const override { return cfg; }
  awaitable<void> consume(MessageContext context, Payload<int> value, std::shared_ptr<SubStreamCollector<int>> collector) override {
    co_await target->consume(std::move(context), std::move(value), std::move(collector));
  }
};

TEST(CallGroup, SequentialParallelResultsAndEarlyStop) {
  for (int iteration = 0; iteration < 4; ++iteration) {
    const bool stop = iteration == 1;
    const bool parallel = iteration >= 2;
    const bool failDone = iteration == 3;
    App app;
    app.init();
    const auto member = [&](int id) -> std::shared_ptr<ISubStreamHandle<int, int>> {
      config::SubStreamConfig cfg; cfg.id = id; cfg.name = "member";
      auto entry = makeSubStream<int, int, App>(cfg, app);
      config::MapStreamConfig map; map.id = id + 1; map.name = "result";
      auto& body = entry->map(map, StreamType<int>{}, StreamFunction(Work{&app.function}));
      entry->setSource(body);
      return std::make_shared<GroupHandle>(entry);
    };
    auto a = member(201), b = member(203);
    config::SubStreamConfig entryConfig; entryConfig.id = 205; entryConfig.name = "entry";
    auto entry = makeSubStream<int, int, App>(entryConfig, app);
    config::CallGroupStreamConfig cfg; cfg.id = 206; cfg.name = "group"; cfg.callMode = parallel ? "Parallel" : "Sequential"; cfg.timeout = 1000; cfg.stopEarly = stop || failDone;
    GroupFunction function{stop, {}, failDone};
    auto& group = entry->callGroup(cfg, StreamType<int>{}, std::ref(function), std::vector{
      makeGroupCall<int, GroupResults>(a, [](auto, const int& value) -> awaitable<int> { co_return value; }, &GroupResults::first),
      parallel ? makeGroupCall<int, GroupResults>(b, [](auto, const int& value) -> awaitable<int> { co_return value + 1; }, &GroupResults::second)
               : makeOrderedGroupCall<int, GroupResults>(b, [](auto, const int& value, const GroupResults& done) -> awaitable<int> { co_return value + *done.first.value; }, &GroupResults::second)
    });
    entry->setSource(group);
    app.prepare();
    if (failDone) {
      EXPECT_THROW(run(entry->consume({}, Payload<int>::make(5), collect([](auto, int) {
        ADD_FAILURE() << "Results must not run when done throws";
        return true;
      }))), std::runtime_error);
      EXPECT_EQ(function.doneCalls, 2);
      continue;
    }
    run(entry->consume({}, Payload<int>::make(5), collect([](auto, int value) { EXPECT_EQ(value, 5); return true; })));
    ASSERT_TRUE(function.outcome.first.ok());
    EXPECT_EQ(function.outcome.first.value, 10);
    if (stop) {
      ASSERT_TRUE(function.outcome.second.err);
      try { std::rethrow_exception(function.outcome.second.err); }
      catch (const CallError& error) { EXPECT_EQ(error.kind, CallErrorKind::NotStarted); }
    } else {
      EXPECT_TRUE(function.outcome.second.ok());
      EXPECT_EQ(function.outcome.second.value, parallel ? 12 : 30);
    }
  }
}

TEST(CallGroup, RunningCallReportsWhyTheGroupEnded) {
  for (int iteration = 0; iteration < 4; ++iteration) {
    const bool stop = iteration % 2 == 1;
    const bool parallel = iteration >= 2;
    App app;
    app.init();
    std::function<awaitable<int>(MessageContext, int)> echo = [](MessageContext, int value) -> awaitable<int> {
      // Later than the start of the other call, so that stopping finds it running.
      boost::asio::steady_timer timer{co_await boost::asio::this_coro::executor, 10ms};
      co_await timer.async_wait(boost::asio::use_awaitable);
      co_return value;
    };
    std::function<awaitable<int>(MessageContext, int)> silent = [](MessageContext, int) -> awaitable<int> { co_return -1; };
    const auto member = [&](int id, auto* function) -> std::shared_ptr<ISubStreamHandle<int, int>> {
      config::SubStreamConfig cfg; cfg.id = id; cfg.name = "member";
      auto entry = makeSubStream<int, int, App>(cfg, app);
      config::MapStreamConfig map; map.id = id + 1; map.name = "result";
      auto& body = entry->map(map, StreamType<int>{}, StreamFunction(Work{function}));
      entry->setSource(body);
      return std::make_shared<GroupHandle>(entry);
    };
    auto a = member(201, &echo), b = member(203, &silent);
    config::SubStreamConfig entryConfig; entryConfig.id = 205; entryConfig.name = "entry";
    auto entry = makeSubStream<int, int, App>(entryConfig, app);
    config::CallGroupStreamConfig cfg; cfg.id = 206; cfg.name = "group"; cfg.callMode = parallel ? "Parallel" : "Sequential"; cfg.timeout = 50; cfg.stopEarly = stop;
    GroupFunction function{stop, {}};
    auto& group = entry->callGroup(cfg, StreamType<int>{}, std::ref(function), std::vector{
      makeGroupCall<int, GroupResults>(a, [](auto, const int& value) -> awaitable<int> { co_return value; }, &GroupResults::first),
      makeGroupCall<int, GroupResults>(b, [](auto, const int& value) -> awaitable<int> { co_return value; }, &GroupResults::second)
    });
    entry->setSource(group);
    app.prepare();
    run(entry->consume({}, Payload<int>::make(5), collect([](auto, int) { return true; })));
    EXPECT_TRUE(function.outcome.first.ok());
    ASSERT_TRUE(function.outcome.second.err);
    const auto expected = !stop ? CallErrorKind::DeadlineExceeded : parallel ? CallErrorKind::Stopped : CallErrorKind::NotStarted;
    try { std::rethrow_exception(function.outcome.second.err); }
    catch (const CallError& error) { EXPECT_EQ(error.kind, expected) << iteration; }
    catch (const std::exception& error) { ADD_FAILURE() << iteration << ": not a CallError: " << error.what(); }
  }
}
}  // namespace
