#include <chrono>
#include <utility>
#include <atomic>
#include <condition_variable>
#include <functional>
#include <memory>
#include <mutex>
#include <string>
#include <vector>

#include <gtest/gtest.h>
#include <boost/asio/co_spawn.hpp>
#include <boost/asio/use_future.hpp>

#include <servicelib/runtime/caller.hpp>
#include <servicelib/runtime/testlog/testlog.hpp>
#include <servicelib/transformation/streams.hpp>

#include "test_async.hpp"

// This translation unit intentionally includes the complete public stream API.
// Most operators are templates, so compiling the header is the first parity
// check: an operator that is not reachable from Stream fails this target.

namespace {
thread_local boost::asio::io_context* operatorIo = nullptr;

// Test-driver boundary only; callbacks never recursively run an executor.
void runOperator(boost::asio::awaitable<void> operation) {
  boost::asio::io_context io;
  struct Restore final {
    boost::asio::io_context* previous;
    ~Restore() { operatorIo = previous; }
  } restore{std::exchange(operatorIo, &io)};
  auto result = boost::asio::co_spawn(io, std::move(operation), boost::asio::use_future);
  io.run();
  result.get();
}

void scheduleOperatorTask(std::function<boost::asio::awaitable<void>()> task) {
  if (!operatorIo) throw std::logic_error("operator test executor is missing");
  boost::asio::co_spawn(*operatorIo, std::move(task),
      [](std::exception_ptr error) { if (error) std::rethrow_exception(error); });
}
}  // namespace

#include "typed_graph_test.hpp"


TEST(Operators, PublicApiHeadersCompileTogether) { SUCCEED(); }

namespace {

struct OperatorDataTypes final {
  template <typename>
  struct DataType {};
};

class OperatorApp final
    : public servicelib::StreamApp<OperatorApp, OperatorDataTypes> {
 public:
  void streamsInit() {}
  int start() { return 0; }
  bool rejectDelays = false;
  void delay(servicelib::Context, servicelib::pool::IDelayPool::Duration,
             std::function<boost::asio::awaitable<void>()> task) override {
    if (rejectDelays) throw std::runtime_error("delay rejected");
    scheduleOperatorTask(std::move(task));
  }
  void parallel(std::function<boost::asio::awaitable<void>()> task) override { scheduleOperatorTask(std::move(task)); }
};

OperatorApp& operatorApp() {
  static OperatorApp& app = OperatorApp::createStreamApp();
  return app;
}

servicelib::config::SinkStreamConfig sinkConfig(int id, std::string name) {
  servicelib::config::SinkStreamConfig config;
  config.id = id;
  config.name = std::move(name);
  return config;
}

template <typename T, typename R = std::monostate, typename E = int>
auto inputStream(OperatorApp& app, int id, std::string name) {
  servicelib::config::InputStreamConfig config;
  config.id = id;
  config.name = std::move(name);
  return servicelib::makeInputStream<T, R, E,
                                     OperatorApp::TStreamExecutionEnvironment>(
      config, nullptr, app);
}

template <typename Config>
Config operatorConfig(int id, std::string name) {
  Config config;
  config.id = id;
  config.name = std::move(name);
  return config;
}

servicelib::CallerBase::Params callerParams() {
  auto scope = servicelib::metrics::NoopMetrics::instance().scope("", {});
  return {.sourceName = "caller-source",
          .consumerName = "caller-consumer",
          .tracer = {},
          .messagesCounter = scope->counter("", "")};
}

class ImmediateTaskPool final : public servicelib::pool::ITaskPool {
 public:
  const std::string& getName() const noexcept override {
    ++nameReads;
    return name_;
  }
  mutable std::size_t nameReads{};
  int getExecutorsCount() const override { return 1; }
  void start(servicelib::Context) override {}
  boost::asio::awaitable<void> stop(servicelib::Context) override { co_return; }
  void addTask(servicelib::Context context,
               std::function<boost::asio::awaitable<void>()> task) override {
    lastCancelled = context.cancelled();
    scheduleOperatorTask(std::move(task));
  }

  bool lastCancelled{};

 private:
  std::string name_{"task-pool"};
};

class ImmediatePriorityPool final
    : public servicelib::pool::IPriorityTaskPool {
 public:
  const std::string& getName() const noexcept override {
    ++nameReads;
    return name_;
  }
  mutable std::size_t nameReads{};
  int getExecutorsCount() const override { return 1; }
  void start(servicelib::Context) override {}
  boost::asio::awaitable<void> stop(servicelib::Context) override { co_return; }
  void addTask(servicelib::Context context, int priority,
               std::function<boost::asio::awaitable<void>()> task) override {
    lastCancelled = context.cancelled();
    lastPriority = priority;
    scheduleOperatorTask(std::move(task));
  }

  int lastPriority{-1};
  bool lastCancelled{};

 private:
  std::string name_{"priority-pool"};
};

class MoveOnlyFilter final {
 public:
  explicit MoveOnlyFilter(std::unique_ptr<int> minimum)
      : minimum_(std::move(minimum)) {}
  MoveOnlyFilter(const MoveOnlyFilter&) = delete;
  MoveOnlyFilter& operator=(const MoveOnlyFilter&) = delete;
  MoveOnlyFilter(MoveOnlyFilter&&) = default;
  MoveOnlyFilter& operator=(MoveOnlyFilter&&) = default;

  bool operator()(servicelib::MessageContext, servicelib::StreamBase&,
                  const int& value) const {
    return value >= *minimum_;
  }

 private:
  std::unique_ptr<int> minimum_;
};

}  // namespace

TEST(Operators, GraphCanReferenceOneMoveOnlyFunctionWithoutCopyingIt) {
  auto& app = operatorApp();
  auto input = inputStream<int>(app, 170, "move-only-input");
  auto function = std::make_unique<MoveOnlyFilter>(std::make_unique<int>(2));
  auto& filtered = input->filter(
      operatorConfig<servicelib::config::FilterStreamConfig>(171,
                                                              "move-only"),
      servicelib::StreamFunction(std::ref(*function)));
  int observed = 0;
  filtered.sink(
      sinkConfig(172, "move-only-output"), servicelib::StreamType<int>{},
      servicelib::StreamFunction(
          [&observed](servicelib::MessageContext, const int& value) -> boost::asio::awaitable<void> {
            observed += value;
          
            co_return;
          }));
  runOperator(input->consume({}, servicelib::Payload<int>::make(1)));
  runOperator(input->consume({}, servicelib::Payload<int>::make(3)));
  EXPECT_EQ(observed, 3);
}

TEST(Operators, SplitBranchesInheritRuntimeEnvironment) {
  auto& app = operatorApp();
  auto inputOwner = inputStream<int>(app, 30, "split-input");

  servicelib::config::SplitStreamConfig config;
  config.id = 31;
  config.name = "split";
  auto& split = inputOwner->template split<2>(config);

  EXPECT_EQ(split.getEnv(), &app);
  EXPECT_EQ(split.template get<0>().getEnv(), &app);
  EXPECT_EQ(split.template get<1>().getEnv(), &app);
}

TEST(Operators, RegisteredInputFeedsConfiguredTerminalSink) {
  auto& app = operatorApp();
  auto inputOwner = inputStream<int>(app, 40, "input");
  auto& input = *inputOwner;
  servicelib::config::SinkStreamConfig config;
  config.id = 41;
  config.name = "result-sink";
  config.idEndpoint = 17;

  int observed = 0;
  auto& sink =
      input.sink(config, servicelib::StreamType<int>{},
                 servicelib::StreamFunction(
                     [&observed](servicelib::MessageContext, const int& value) -> boost::asio::awaitable<void> {
                       observed = value;
                     
            co_return;
          }));

  EXPECT_EQ(sink.getConfigId(), 41);
  EXPECT_EQ(sink.getEndpointId(), 17);
  runOperator(input.consume(servicelib::MessageContext{},
                servicelib::Payload<int>::make(42)));
  EXPECT_EQ(observed, 42);
}

TEST(Operators, ConfiguredInputOwnsEndpointResultAndErrorChannels) {
  auto& app = operatorApp();
  using Environment = OperatorApp::TStreamExecutionEnvironment;

  servicelib::config::InputStreamConfig config;
  config.id = 71;
  config.name = "http-input";
  config.idEndpoint = 29;
  auto inputOwner =
      servicelib::makeInputStream<int, std::string, int, Environment>(
          config, nullptr, app);
  auto& input = *inputOwner;

  int value = 0;
  input.sink(sinkConfig(72, "input-values"), servicelib::StreamType<int>{},
             servicelib::StreamFunction(
                 [&value](servicelib::MessageContext, const int& current) -> boost::asio::awaitable<void> {
                   value = current;
                 
            co_return;
          }));

  int error = 0;
  input.getErrorStream().sink(
      sinkConfig(73, "input-errors"), servicelib::StreamType<int>{},
      servicelib::StreamFunction(
          [&error](servicelib::MessageContext, const int& current) -> boost::asio::awaitable<void> {
            error = current;
          
            co_return;
          }));

  auto resultSourceOwner =
      inputStream<std::string>(app, 74, "http-result-source");
  auto& resultSource = *resultSourceOwner;
  input.setSource(resultSource);

  std::string result;
  input.setResultConsumer([&result](servicelib::MessageContext,
                                    servicelib::Payload<std::string> payload) -> boost::asio::awaitable<void> {
    result = payload.get();
  
            co_return;
          });

  runOperator(input.consume(servicelib::MessageContext{},
                servicelib::Payload<int>::make(11)));
  runOperator(input.consumeError(servicelib::MessageContext{},
                     servicelib::Payload<int>::make(7)));
  runOperator(resultSource.consume(servicelib::MessageContext{},
                       servicelib::Payload<std::string>::make("ok")));

  EXPECT_EQ(input.getConfigId(), 71);
  EXPECT_EQ(input.getEndpointId(), 29);
  EXPECT_EQ(input.getResultStream(), &resultSource);
  EXPECT_EQ(value, 11);
  EXPECT_EQ(error, 7);
  EXPECT_EQ(result, "ok");
}

TEST(Operators, ProcessExposesGoStyleErrorOutput) {
  auto& app = operatorApp();
  auto inputOwner = inputStream<long>(app, 50, "process-input");
  auto& input = *inputOwner;

  servicelib::config::ProcessStreamConfig processConfig;
  processConfig.id = 51;
  auto& process =
      input.process(processConfig, servicelib::StreamType<int>{},
                    servicelib::StreamType<int>{},
                    servicelib::StreamFunction(
                        [](servicelib::MessageContext context,
                           servicelib::StreamBase&, const long& value,
                           auto&& output, auto&& errors) -> boost::asio::awaitable<void> {
                          if (value >= 0) {
                            co_await output.out(context, static_cast<int>(value));
                          } else {
                            co_await errors.out(context, static_cast<int>(-value));
                          }
                        
            co_return;
          }));

  int observed = 0;
  auto& sink = process.sink(
      sinkConfig(52, "process-output"), servicelib::StreamType<int>{},
      servicelib::StreamFunction(
          [&observed](servicelib::MessageContext, const int& value) -> boost::asio::awaitable<void> {
            observed += value;
          
            co_return;
          }));
  process.getErrorStream().setConsumer(sink);

  runOperator(input.consume(servicelib::MessageContext{},
                servicelib::Payload<long>::make(7)));
  runOperator(input.consume(servicelib::MessageContext{},
                servicelib::Payload<long>::make(-5)));
  EXPECT_EQ(observed, 12);
}

TEST(Operators, SinkResultReentersTheStreamGraph) {
  auto& app = operatorApp();
  auto inputOwner = inputStream<short>(app, 60, "sink-input");
  auto& input = *inputOwner;

  servicelib::config::SinkStreamConfig config;
  config.id = 61;
  config.idEndpoint = 23;

  short request = 0;
  auto& sink = input.sinkWithResult(
      config, servicelib::StreamType<std::string>{},
      servicelib::StreamType<int>{},
      servicelib::StreamFunction(
          [&request](servicelib::MessageContext, const short& value) -> boost::asio::awaitable<void> {
            request = value;
          
            co_return;
          }));

  std::string result;
  sink.sink(sinkConfig(62, "sink-result"), servicelib::StreamType<int>{},
            servicelib::StreamFunction(
                [&result](servicelib::MessageContext,
                          const std::string& value) -> boost::asio::awaitable<void> { result = value; 
            co_return;
          }));

  const auto context = servicelib::MessageContext{}.withStreamId("request-1");
  runOperator(input.consume(context, servicelib::Payload<short>::make(9)));
  runOperator(sink.consumeResult(context, std::string{"done"}));

  EXPECT_EQ(request, 9);
  EXPECT_EQ(result, "done");
  EXPECT_EQ(sink.getEndpointId(), 23);
}

namespace {
struct RejectedDelay final {
  int calls = 0;
  std::exception_ptr error;

  std::chrono::milliseconds operator()(servicelib::MessageContext,
                                       servicelib::IStream&, const int&) {
    return std::chrono::milliseconds(1);
  }

  boost::asio::awaitable<void> delayError(servicelib::MessageContext context, servicelib::IStream&,
                  const int& value, std::exception_ptr failure, auto&& out) {
    ++calls;
    error = failure;
    co_await out.out(std::move(context), value + 1);
  }
};
}  // namespace

TEST(Operators, RejectedDelayIsHandledByDelayError) {
  auto& app = operatorApp();
  auto input = inputStream<int>(app, 830, "rejected-delay-input");
  RejectedDelay function;
  servicelib::config::DelayStreamConfig config;
  config.id = 831;
  auto& delayed =
      input->delay(config, servicelib::StreamFunction(std::ref(function)));
  int observed = 0;
  delayed.sink(sinkConfig(832, "rejected-delay-output"),
               servicelib::StreamType<int>{},
               servicelib::StreamFunction(
                   [&observed](servicelib::MessageContext, const int& value) -> boost::asio::awaitable<void> {
                     observed = value;
    co_return;
                   }));

  app.rejectDelays = true;
  EXPECT_NO_THROW(runOperator(input->consume(servicelib::MessageContext{}, servicelib::Payload<int>::make(41))));
  app.rejectDelays = false;
  EXPECT_EQ(function.calls, 1);
  EXPECT_THROW(std::rethrow_exception(function.error), std::runtime_error);
  EXPECT_EQ(observed, 42);
}

TEST(Operators, RejectedDelayWithoutDelayErrorReachesTheCaller) {
  auto& app = operatorApp();
  auto input = inputStream<int>(app, 833, "unhandled-delay-input");
  servicelib::config::DelayStreamConfig config;
  config.id = 834;
  auto& delayed = input->delay(
      config, servicelib::StreamFunction([](servicelib::MessageContext,
                                            servicelib::StreamBase&, const int&) {
        return std::chrono::milliseconds(1);
      }));
  delayed.sink(sinkConfig(835, "unhandled-delay-output"),
               servicelib::StreamType<int>{},
               servicelib::StreamFunction(
                   [](servicelib::MessageContext, const int&) -> boost::asio::awaitable<void> {
    co_return;
                   }));

  app.rejectDelays = true;
  EXPECT_THROW(runOperator(input->consume(servicelib::MessageContext{}, servicelib::Payload<int>::make(1))),
               std::runtime_error);
  app.rejectDelays = false;
}

TEST(Operators, DelayUsesRuntimeSchedulerAndPreservesMessageContext) {
  auto& app = operatorApp();
  auto inputOwner = inputStream<int>(app, 80, "delay-input");
  auto& input = *inputOwner;
  servicelib::config::DelayStreamConfig delayConfig;
  delayConfig.id = 81;

  bool sawDeadline = false;
  auto duration = [&sawDeadline](servicelib::MessageContext context,
                                 servicelib::StreamBase&, const int&) {
    sawDeadline = context.deadline().has_value();
    return std::chrono::milliseconds(1);
  };
  auto& delayed = input.delay(
      delayConfig,
      servicelib::make_function(std::move(duration), "context-aware-delay"));
  int observed = 0;
  delayed.sink(
      sinkConfig(82, "delayed-output"), servicelib::StreamType<int>{},
      servicelib::StreamFunction(
          [&observed](servicelib::MessageContext context, const int& value) -> boost::asio::awaitable<void> {
            EXPECT_EQ(context.streamId(), "delayed-message");
            observed = value;
          
            co_return;
          }));

  runOperator(input.consume(servicelib::MessageContext{}
                    .withStreamId("delayed-message")
                    .withDeadline(std::chrono::steady_clock::now() +
                                  std::chrono::seconds(1)),
                servicelib::Payload<int>::make(42)));

  EXPECT_TRUE(sawDeadline);
  EXPECT_EQ(observed, 42);
}

TEST(Operators, MapCanEmitZeroOneOrManyValues) {
  auto& app = operatorApp();
  auto inputOwner = inputStream<int>(app, 90, "map-input");
  auto& mapped = inputOwner->map(
      operatorConfig<servicelib::config::MapStreamConfig>(91, "map"),
      servicelib::StreamType<int>{},
      servicelib::StreamFunction(
          [](servicelib::MessageContext context, servicelib::StreamBase&,
             int& value, auto&& output) -> boost::asio::awaitable<void> {
            for (int index = 0; index < value; ++index) {
              co_await output.out(context, index);
            }
          
            co_return;
          }));
  std::vector<int> observed;
  mapped.sink(
      sinkConfig(92, "map-output"), servicelib::StreamType<int>{},
      servicelib::StreamFunction(
          [&observed](servicelib::MessageContext, const int& value) -> boost::asio::awaitable<void> {
            observed.push_back(value);
          
            co_return;
          }));

  runOperator(inputOwner->consume({}, servicelib::Payload<int>::make(0)));
  runOperator(inputOwner->consume({}, servicelib::Payload<int>::make(3)));
  EXPECT_EQ(observed, (std::vector<int>{0, 1, 2}));
}

TEST(Operators, FilterPassesOnlyMatchingValues) {
  auto& app = operatorApp();
  auto inputOwner = inputStream<int>(app, 100, "filter-input");
  auto& filtered = inputOwner->filter(
      operatorConfig<servicelib::config::FilterStreamConfig>(101, "filter"),
      servicelib::StreamFunction(
          [](servicelib::MessageContext, servicelib::StreamBase&, int& value) {
            return value >= 0;
          }));
  std::vector<int> observed;
  filtered.sink(
      sinkConfig(102, "filter-output"), servicelib::StreamType<int>{},
      servicelib::StreamFunction(
          [&observed](servicelib::MessageContext, const int& value) -> boost::asio::awaitable<void> {
            observed.push_back(value);
          
            co_return;
          }));

  runOperator(inputOwner->consume({}, servicelib::Payload<int>::make(-1)));
  runOperator(inputOwner->consume({}, servicelib::Payload<int>::make(0)));
  runOperator(inputOwner->consume({}, servicelib::Payload<int>::make(2)));
  EXPECT_EQ(observed, (std::vector<int>{0, 2}));
}

TEST(Operators, FlatMapEmitsEveryProducedValue) {
  auto& app = operatorApp();
  auto inputOwner = inputStream<std::string>(app, 110, "flat-map-input");
  auto& flattened = inputOwner->flatMap(
      operatorConfig<servicelib::config::FlatMapStreamConfig>(111,
                                                              "flat-map"),
      servicelib::StreamType<char>{},
      servicelib::StreamFunction(
          [](servicelib::MessageContext context, servicelib::StreamBase&,
             std::string& value, auto&& output) -> boost::asio::awaitable<void> {
            for (const char current : value) co_await output.out(context, current);
          
            co_return;
          }));
  std::string observed;
  flattened.sink(
      sinkConfig(112, "flat-map-output"), servicelib::StreamType<int>{},
      servicelib::StreamFunction(
          [&observed](servicelib::MessageContext, const char& value) -> boost::asio::awaitable<void> {
            observed.push_back(value);
          
            co_return;
          }));

  runOperator(inputOwner->consume({}, servicelib::Payload<std::string>::make("abc")));
  EXPECT_EQ(observed, "abc");
}

TEST(Operators, FlatMapIterablePreservesElementOrder) {
  auto& app = operatorApp();
  auto inputOwner = inputStream<std::vector<int>>(app, 120, "iterable-input");
  auto& flattened = inputOwner->flatMapIterate(
      operatorConfig<servicelib::config::FlatMapIterableStreamConfig>(
          121, "flat-map-iterable"));
  std::vector<int> observed;
  flattened.sink(
      sinkConfig(122, "iterable-output"), servicelib::StreamType<int>{},
      servicelib::StreamFunction(
          [&observed](servicelib::MessageContext, const int& value) -> boost::asio::awaitable<void> {
            observed.push_back(value);
          
            co_return;
          }));

  runOperator(inputOwner->consume({},
                      servicelib::Payload<std::vector<int>>::make({3, 1, 2})));
  EXPECT_EQ(observed, (std::vector<int>{3, 1, 2}));
}

TEST(Operators, KeyByEmitsCanonicalKeyValue) {
  auto& app = operatorApp();
  auto inputOwner = inputStream<std::string>(app, 130, "key-by-input");
  auto& keyed = inputOwner->keyBy<std::string, std::size_t>(
      operatorConfig<servicelib::config::KeyByStreamConfig>(131, "key-by"),
      servicelib::StreamFunction(
          [](servicelib::MessageContext context, servicelib::StreamBase&,
             std::string& value, auto&& output) -> boost::asio::awaitable<void> {
            co_await output.out(context, servicelib::make_key_value(value, value.size()));
          
            co_return;
          }));
  std::vector<servicelib::KeyValueType<std::string, std::size_t>> observed;
  keyed.sink(
      sinkConfig(132, "key-by-output"), servicelib::StreamType<int>{},
      servicelib::StreamFunction(
          [&observed](servicelib::MessageContext,
                      const servicelib::KeyValueType<std::string,
                                                     std::size_t>& value) -> boost::asio::awaitable<void> {
            observed.push_back(value);
          
            co_return;
          }));

  runOperator(inputOwner->consume({}, servicelib::Payload<std::string>::make("key")));
  ASSERT_EQ(observed.size(), 1U);
  EXPECT_EQ(observed.front().first, "key");
  EXPECT_EQ(observed.front().second, 3U);
}

TEST(Operators, MergeForwardsEveryParentIntoOneOrderedOutput) {
  auto& app = operatorApp();
  auto firstOwner = inputStream<int>(app, 140, "merge-first");
  auto secondOwner = inputStream<int>(app, 141, "merge-second");
  auto& merged = firstOwner->merge(
      operatorConfig<servicelib::config::MergeStreamConfig>(142, "merge"),
      *secondOwner);
  std::vector<int> observed;
  merged.sink(
      sinkConfig(143, "merge-output"), servicelib::StreamType<int>{},
      servicelib::StreamFunction(
          [&observed](servicelib::MessageContext, const int& value) -> boost::asio::awaitable<void> {
            observed.push_back(value);
          
            co_return;
          }));

  runOperator(firstOwner->consume({}, servicelib::Payload<int>::make(1)));
  runOperator(secondOwner->consume({}, servicelib::Payload<int>::make(2)));
  runOperator(firstOwner->consume({}, servicelib::Payload<int>::make(3)));
  EXPECT_EQ(observed, (std::vector<int>{1, 2, 3}));
}

TEST(Operators, MergeInheritsFirstParentSerdeRegardlessOfArrivalOrder) {
  auto& app = operatorApp();
  for (const bool reverse : {false, true}) {
    const int base = reverse ? 650 : 640;
    auto left = inputStream<int>(app, base, "serde-merge-left");
    auto right = inputStream<int>(app, base + 1, "serde-merge-right");
    ASSERT_NE(left->getSerde(), nullptr);
    ASSERT_NE(right->getSerde(), nullptr);
    ASSERT_NE(left->getSerde(), right->getSerde());
    auto& first = reverse ? *right : *left;
    auto& second = reverse ? *left : *right;
    auto& merged = first.merge(
        operatorConfig<servicelib::config::MergeStreamConfig>(base + 2, "serde-merge"),
        second);
    EXPECT_EQ(merged.getSerde(), first.getSerde());
    EXPECT_NE(merged.getSerde(), second.getSerde());
    std::vector<int> observed;
    merged.sink(
        sinkConfig(base + 3, "serde-merge-output"), servicelib::StreamType<int>{},
        servicelib::StreamFunction([&observed](servicelib::MessageContext context,
                                             const int& value) -> boost::asio::awaitable<void> {
          EXPECT_EQ(context.streamId(), "merge-correlation");
          observed.push_back(value);
        
            co_return;
          }));
    const auto context = servicelib::MessageContext{}.withStreamId("merge-correlation");
    runOperator(second.consume(context, servicelib::Payload<int>::make(7)));
    EXPECT_EQ(observed, (std::vector<int>{7}));
    runOperator(first.consume(context, servicelib::Payload<int>::make(8)));
    EXPECT_EQ(observed, (std::vector<int>{7, 8}));
    EXPECT_EQ(merged.getSerde(), first.getSerde());
  }
}

namespace {
class IsolatedSplitMergeApp final
    : public servicelib::StreamExecutionEnvironment<IsolatedSplitMergeApp, OperatorDataTypes> {
 public:
  void delay(servicelib::Context, servicelib::pool::IDelayPool::Duration,
             std::function<boost::asio::awaitable<void>()> task) override { scheduleOperatorTask(std::move(task)); }
  void prepare() { static_cast<void>(getExecutionRuntime<>()); }
};
}  // namespace

TEST(Operators, SplitMergeDeliversBothBranchesBeforeReturning) {
  IsolatedSplitMergeApp app;
  auto input = servicelib::makeInputStream<int, std::monostate, int, IsolatedSplitMergeApp>(
      operatorConfig<servicelib::config::InputStreamConfig>(660, "split-merge-input"),
      nullptr, app);
  auto& split = input->split<2>(
      operatorConfig<servicelib::config::SplitStreamConfig>(661, "split-merge-split"));
  std::vector<std::string> trace;
  auto record = [&trace](std::string label) {
    return [&trace, label = std::move(label)](
               servicelib::MessageContext context, servicelib::StreamBase&, const int&) {
      EXPECT_EQ(context.streamId(), "split-merge-correlation");
      trace.push_back(label);
      return true;
    };
  };
  auto& left = split.get<0>().filter(
      operatorConfig<servicelib::config::FilterStreamConfig>(662, "split-merge-left"),
      servicelib::StreamFunction(record("left")));
  auto& right = split.get<1>().filter(
      operatorConfig<servicelib::config::FilterStreamConfig>(663, "split-merge-right"),
      servicelib::StreamFunction(record("right")));
  auto& merged = right.merge(
      operatorConfig<servicelib::config::MergeStreamConfig>(664, "split-merge-merge"), left);
  EXPECT_EQ(split.getSerde(), input->getSerde());
  EXPECT_EQ(left.getSerde(), input->getSerde());
  EXPECT_EQ(right.getSerde(), input->getSerde());
  EXPECT_EQ(merged.getSerde(), right.getSerde());
  std::vector<int> observed;
  merged.sink(
      sinkConfig(665, "split-merge-output"), servicelib::StreamType<int>{},
      servicelib::StreamFunction(([&trace, &observed](servicelib::MessageContext context,
                                                   const int& value) -> boost::asio::awaitable<void> {
        EXPECT_EQ(context.streamId(), "split-merge-correlation");
        trace.push_back("result");
        observed.push_back(value);
      
            co_return;
          })));
  const auto context = servicelib::MessageContext{}.withStreamId("split-merge-correlation");
  app.prepare();
  runOperator(input->consume(context, servicelib::Payload<int>::make(7)));
  runOperator(input->consume(context, servicelib::Payload<int>::make(8)));
  EXPECT_EQ(observed, (std::vector<int>{7, 7, 8, 8}));
  EXPECT_EQ(trace, (std::vector<std::string>{
      "left", "result", "right", "result", "left", "result", "right", "result"}));
}

namespace {

class DeferredMergePool final : public servicelib::pool::ITaskPool {
 public:
  const std::string& getName() const noexcept override { return name_; }
  int getExecutorsCount() const override { return 1; }
  void start(servicelib::Context) override {}
  boost::asio::awaitable<void> stop(servicelib::Context) override { co_return; }
  void addTask(servicelib::Context, std::function<boost::asio::awaitable<void>()> task) override {
    tasks.push_back(std::move(task));
  }
  void drain() {
    auto admitted = std::move(tasks);
    tasks.clear();
    for (auto& task : admitted) runOperator(task());
  }
  std::vector<std::function<boost::asio::awaitable<void>()>> tasks;

 private:
  const std::string name_{"deferred-merge"};
};

}  // namespace

TEST(Operators, MergeDoesNotWaitForQueuedParentAndPreservesCorrelation) {
  auto& app = operatorApp();
  auto direct = inputStream<int>(app, 180, "merge-direct");
  auto deferred = inputStream<int>(app, 181, "merge-deferred");
  auto& merged = direct->merge(
      operatorConfig<servicelib::config::MergeStreamConfig>(182, "mixed-merge"),
      *deferred);
  std::vector<std::pair<int, std::string>> observed;
  merged.sink(
      sinkConfig(183, "mixed-merge-output"), servicelib::StreamType<int>{},
      servicelib::StreamFunction(
          [&observed](servicelib::MessageContext context, const int& value) -> boost::asio::awaitable<void> {
            observed.emplace_back(value, std::string{context.streamId()});
          
            co_return;
          }));
  DeferredMergePool pool;
  servicelib::TaskPoolCaller<int> deferredCaller{
      *deferred, pool, app.getLogger(), callerParams()};
  servicelib::DirectCaller<int> directCaller{*direct, callerParams()};
  const auto context = servicelib::MessageContext{}.withStreamId("mixed-call");
  runOperator(deferredCaller.consume(context, servicelib::Payload<int>::make(2)));
  EXPECT_TRUE(observed.empty());
  ASSERT_EQ(pool.tasks.size(), 1U);
  runOperator(directCaller.consume(context, servicelib::Payload<int>::make(1)));

  EXPECT_EQ(observed,
            (std::vector<std::pair<int, std::string>>{{1, "mixed-call"}}));
  pool.drain();
  EXPECT_EQ(observed,
            (std::vector<std::pair<int, std::string>>{
                {1, "mixed-call"}, {2, "mixed-call"}}));
}

TEST(Operators, MergeDoesNotSerializeIndependentParentCalls) {
  auto& app = operatorApp();
  auto first = inputStream<int>(app, 184, "concurrent-merge-first");
  auto second = inputStream<int>(app, 185, "concurrent-merge-second");
  auto& merged = first->merge(
      operatorConfig<servicelib::config::MergeStreamConfig>(186, "concurrent-merge"),
      *second);
  std::atomic<int> entered{0};
  std::atomic<int> total{0};
  test_async::Event bothEntered;
  test_async::Event release;
  merged.sink(
      sinkConfig(187, "concurrent-merge-output"), servicelib::StreamType<int>{},
      servicelib::StreamFunction(
          ([&entered, &total, &bothEntered, &release](
              servicelib::MessageContext context, const int& value) -> boost::asio::awaitable<void> {
            EXPECT_EQ(context.streamId(), value == 1 ? "first-call" : "second-call");
            if (entered.fetch_add(1) == 1) bothEntered.Send();
            EXPECT_TRUE(release.WaitForEvent());
            total.fetch_add(value);
          
            co_return;
          })));
  std::thread firstCall([&] {
    runOperator(first->consume(servicelib::MessageContext{}.withStreamId("first-call"),
                   servicelib::Payload<int>::make(1)));
  });
  std::thread secondCall([&] {
    runOperator(second->consume(servicelib::MessageContext{}.withStreamId("second-call"),
                    servicelib::Payload<int>::make(2)));
  });
  EXPECT_TRUE(bothEntered.WaitForEvent());
  release.Send();
  firstCall.join();
  secondCall.join();
  EXPECT_EQ(entered.load(), 2);
  EXPECT_EQ(total.load(), 3);
}

TEST(Operators, TypedCallerPreservesAllModesAndSharedStatistics) {
  auto& app = operatorApp();
  auto owner = inputStream<int>(app, 29100, "typed-owner");
  std::vector<std::pair<int, std::string>> received;
  auto& sink = owner->sink(
      sinkConfig(29101, "typed-sink"), servicelib::StreamType<int>{},
      servicelib::StreamFunction(
          [&received](servicelib::MessageContext context, const int& value) -> boost::asio::awaitable<void> {
            if (value < 0) throw std::runtime_error("consumer failure");
            received.emplace_back(value, context.streamId());
          
            co_return;
          }));
  using Consumer = std::remove_reference_t<decltype(sink)>;
  using View = servicelib::Caller<int, Consumer>;
  static_assert(std::is_copy_constructible_v<View>);
  static_assert(!std::is_same_v<View, servicelib::Caller<int>>);

  servicelib::DirectCaller<int, Consumer> direct{sink, callerParams()};
  View typed{direct};
  const auto copied = typed;
  servicelib::Caller<int>& erased = direct;
  runOperator(typed.consume(servicelib::MessageContext{}.withStreamId("typed"),
                servicelib::Payload<int>::make(1)));
  runOperator(copied.consume(servicelib::MessageContext{}.withStreamId("copied"),
                 servicelib::Payload<int>::make(2)));
  runOperator(erased.consume(servicelib::MessageContext{}.withStreamId("erased"),
                 servicelib::Payload<int>::make(3)));

  EXPECT_EQ(&typed.statistics(), &erased.statistics());
  EXPECT_EQ(&copied.statistics(), &erased.statistics());
  EXPECT_EQ(typed.statistics().count(), 3);
  EXPECT_THROW(runOperator(typed.consume(servicelib::MessageContext{},
                            servicelib::Payload<int>::make(-1))),
               std::runtime_error);
  EXPECT_EQ(typed.statistics().count(), 4);

  servicelib::DirectCaller<int, Consumer> metadataAsync{
      sink, callerParams()};
  View asyncView{metadataAsync};
  runOperator(asyncView.consume(servicelib::MessageContext{}.withStreamId("metadata"),
                    servicelib::Payload<int>::make(4)));

  ASSERT_EQ(received.size(), 4);

  ImmediateTaskPool pool;
  servicelib::testlog::TestLog logger;
  servicelib::TaskPoolCaller<int, Consumer> task{
      sink, pool, logger, callerParams()};
  View taskView{task};
  runOperator(taskView.consume(servicelib::MessageContext{}.withStreamId("task"),
                   servicelib::Payload<int>::make(5)));

  EXPECT_EQ(task.statistics().count(), 1);
  EXPECT_EQ(&taskView.statistics(), &task.statistics());

  ImmediatePriorityPool priorityPool;
  servicelib::PriorityTaskPoolCaller<int, Consumer> priority{
      sink, priorityPool, 17, logger, callerParams()};
  View priorityView{priority};
  runOperator(priorityView.consume(servicelib::MessageContext{}.withStreamId("priority"),
                       servicelib::Payload<int>::make(6)));
  EXPECT_EQ(priorityPool.lastPriority, 17);
  runOperator(priorityView.consume(servicelib::MessageContext{}.withStreamId("zero").withPriority(0),
                       servicelib::Payload<int>::make(7)));
  EXPECT_EQ(priorityPool.lastPriority, 0);

  EXPECT_EQ(priorityView.statistics().count(), 2);

  // The test driver drains scheduled callbacks: this checks dispatch,
  // while the existing pool tests cover actual worker scheduling.
  servicelib::ParallelCaller<int, Consumer> parallel{
      sink, app, callerParams()};
  View parallelView{parallel};
  runOperator(parallelView.consume(servicelib::MessageContext{}.withStreamId("parallel"),
                       servicelib::Payload<int>::make(8)));

  EXPECT_EQ(parallelView.statistics().count(), 1);
  EXPECT_EQ(received, (std::vector<std::pair<int, std::string>>{
      {1, "typed"}, {2, "copied"}, {3, "erased"}, {4, "metadata"},
      {5, "task"}, {6, "priority"}, {7, "zero"}, {8, "parallel"}}));

  servicelib::DirectCaller<int> legacy{sink, callerParams()};
  EXPECT_THROW((View{legacy}), std::logic_error);
}

TEST(Operators, TypedCallerFactoryIsOptInAndRegistrySharesTheEdge) {
  auto& app = operatorApp();
  auto owner = inputStream<int>(app, 29200, "typed-factory-owner");
  int total = 0;
  auto& sink = owner->sink(
      sinkConfig(29201, "typed-factory-sink"), servicelib::StreamType<int>{},
      servicelib::StreamFunction(
          [&total](servicelib::MessageContext, const int& value) -> boost::asio::awaitable<void> { total += value; 
            co_return;
          }));
  using Consumer = std::remove_reference_t<decltype(sink)>;
  using Producer = std::remove_reference_t<decltype(*owner)>;
  using View = servicelib::Caller<int, Consumer>;

  auto legacy = servicelib::makeCallerFromEnv<int>(
      *owner, sink, nullptr, {29200, 29201});
  EXPECT_NE(dynamic_cast<servicelib::DirectCaller<int>*>(legacy.get()), nullptr);
  EXPECT_THROW((View{*legacy}), std::logic_error);
  auto concrete = servicelib::makeCallerFromEnv<int, Producer, Consumer>(
      *owner, sink, nullptr, {29200, 29201});
  View concreteView{*concrete};
  runOperator(concreteView.consume(servicelib::MessageContext{}, servicelib::Payload<int>::make(1)));
  EXPECT_EQ(concrete->statistics().count(), 1);

  auto source = inputStream<int>(app, 29202, "typed-registry-source");
  auto typed = app.prepareTypedCaller<int>(*source, sink);
  auto again = app.prepareTypedCaller<int>(*source, sink);
  auto* erased = app.prepareCaller<int>(*source, sink);
  EXPECT_EQ(&typed.statistics(), &erased->statistics());
  EXPECT_EQ(&again.statistics(), &erased->statistics());
  runOperator(typed.consume(servicelib::MessageContext{}, servicelib::Payload<int>::make(2)));
  runOperator(erased->consume(servicelib::MessageContext{}, servicelib::Payload<int>::make(3)));
  EXPECT_EQ(again.statistics().count(), 2);
  EXPECT_EQ(total, 6);

  auto erasedSource = inputStream<int>(app, 29203, "erased-registry-source");
  auto* old = app.prepareCaller<int>(*erasedSource, sink);
  EXPECT_THROW(app.prepareTypedCaller<int>(*erasedSource, sink), std::logic_error);
  EXPECT_EQ(app.prepareCaller<int>(*erasedSource, sink), old);
  EXPECT_EQ(old->statistics().count(), 0);
}

TEST(Operators, CallerSemanticsDispatchPreserveContextPriorityAndStatistics) {
  test_async::AsioRuntime runtime;
  auto& app = operatorApp();
  auto inputOwner = inputStream<int>(app, 150, "caller-input");
  struct DeliveryState final {
    std::mutex mutex;
    std::condition_variable delivered;
    std::vector<std::pair<int, std::string>> observed;
  } state;
  auto& sink = inputOwner->sink(
      sinkConfig(151, "caller-output"), servicelib::StreamType<int>{},
      servicelib::StreamFunction(
          [&state](servicelib::MessageContext context, const int& value) -> boost::asio::awaitable<void> {
            {
              std::lock_guard lock(state.mutex);
              state.observed.emplace_back(value, context.streamId());
            }
            state.delivered.notify_all();
          
            co_return;
          }));

  servicelib::DirectCaller<int> direct{sink, callerParams()};
  runOperator(direct.consume(servicelib::MessageContext{}.withStreamId("direct"),
                 servicelib::Payload<int>::make(1)));

  EXPECT_EQ(direct.statistics().count(), 1);

  servicelib::DirectCaller<int> metadataAsync{sink, callerParams()};
  runOperator(metadataAsync.consume(
      servicelib::MessageContext{}.withStreamId("function-async"),
      servicelib::Payload<int>::make(2)));


  ImmediateTaskPool taskPool;
  servicelib::testlog::TestLog logger;
  servicelib::TaskPoolCaller<int> task{sink, taskPool, logger, callerParams()};
  runOperator(task.consume(servicelib::MessageContext{}.withStreamId("task"),
               servicelib::Payload<int>::make(3)));

  EXPECT_FALSE(taskPool.lastCancelled);
  EXPECT_EQ(task.statistics().count(), 1);
  EXPECT_EQ(taskPool.nameReads, 0);

  ImmediatePriorityPool priorityPool;
  servicelib::PriorityTaskPoolCaller<int> priority{
      sink, priorityPool, 17, logger, callerParams()};
  runOperator(priority.consume(
      servicelib::MessageContext{}.withStreamId("priority-default"),
      servicelib::Payload<int>::make(4)));
  EXPECT_EQ(priorityPool.lastPriority, 17);
  runOperator(priority.consume(servicelib::MessageContext{}
                       .withStreamId("priority-context")
                       .withPriority(0),
                   servicelib::Payload<int>::make(5)));
  EXPECT_EQ(priorityPool.lastPriority, 0);
  EXPECT_EQ(priority.statistics().count(), 2);
  EXPECT_EQ(priorityPool.nameReads, 0);

  servicelib::ParallelCaller<int> parallel{sink, app, callerParams()};
  runOperator(parallel.consume(servicelib::MessageContext{}.withStreamId("parallel"),
                   servicelib::Payload<int>::make(6)));

  EXPECT_EQ(parallel.statistics().count(), 1);

  std::unique_lock lock(state.mutex);
  ASSERT_TRUE(state.delivered.wait_for(
      lock, std::chrono::seconds{5}, [&state] {
        return state.observed.size() == 6;
      }));
  EXPECT_EQ(state.observed,
            (std::vector<std::pair<int, std::string>>{
                {1, "direct"}, {2, "function-async"}, {3, "task"},
                {4, "priority-default"}, {5, "priority-context"},
                {6, "parallel"}}));
}

TEST(Operators, DirectCallerDoesNotQueueWhileCompletionIsPending) {
  auto& app = operatorApp();
  auto inputOwner = inputStream<int>(app, 160, "completion-input");
  std::vector<int> observed;
  std::vector<std::shared_ptr<servicelib::AsyncCompletionToken>> completions;
  auto& sink = inputOwner->sink(
      sinkConfig(161, "completion-output"), servicelib::StreamType<int>{},
      servicelib::make_function(
          [&observed, &completions](servicelib::MessageContext context,
                                    const int& value) -> boost::asio::awaitable<void> {
            observed.push_back(value);
            completions.push_back(context.retainCompletion());
          
            co_return;
          },
          "deferred-completion"));

  servicelib::DirectCaller<int> direct{sink, callerParams()};
  int completed = 0;
  auto parent = servicelib::AsyncCompletionState::make([&completed] { ++completed; });
  const auto context = servicelib::MessageContext{}
                           .withStreamId("request-a")
                           .withCompletion(parent);
  runOperator(direct.consume(context, servicelib::Payload<int>::make(1)));
  runOperator(direct.consume(context, servicelib::Payload<int>::make(2)));
  runOperator(direct.consume(servicelib::MessageContext{}.withStreamId("request-b"),
                 servicelib::Payload<int>::make(3)));

  EXPECT_EQ(observed, (std::vector<int>{1, 2, 3}));
  ASSERT_EQ(completions.size(), 3U);
  EXPECT_TRUE(completions[0]);
  EXPECT_TRUE(completions[1]);
  EXPECT_FALSE(completions[2]);
  parent->release();
  EXPECT_EQ(completed, 0);
  completions.front().reset();
  EXPECT_EQ(completed, 0);
  EXPECT_EQ(observed, (std::vector<int>{1, 2, 3}));
  completions.clear();
  EXPECT_EQ(completed, 1);
  EXPECT_EQ(observed, (std::vector<int>{1, 2, 3}));
}
