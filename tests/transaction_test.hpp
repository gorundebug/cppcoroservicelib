// One graph for the transactions of any store. The body of a transaction is one
// function that runs operations by itself.
#pragma once

#include <chrono>
#include <functional>
#include <map>
#include <memory>
#include <mutex>
#include <optional>
#include <string>
#include <utility>
#include <system_error>
#include <vector>

#include <servicelib/dataquery/endpoint.hpp>
#include <servicelib/dataquery/transaction.hpp>
#include <servicelib/runtime/detail/sync.hpp>
#include <servicelib/runtime/testmetrics/testmetrics.hpp>
#include <servicelib/transformation/streams.hpp>
#include <boost/asio/co_spawn.hpp>
#include <boost/asio/detached.hpp>
#include <boost/asio/steady_timer.hpp>
#include <boost/asio/thread_pool.hpp>
#include <boost/asio/use_awaitable.hpp>
#include <boost/asio/use_future.hpp>
#include <gtest/gtest.h>

namespace transaction_test {
using namespace servicelib;
using namespace std::chrono_literals;
using enum TransactionDecision;
using Outcome = TransactionOutcome;
using Level = config::TransactionIsolationLevel;
using Error = std::exception_ptr;
template <typename T = void>
using Task = boost::asio::awaitable<T>;
using Event = servicelib::detail::SingleUseEvent;

// Only the test driver blocks.
inline void run(Task<> test, std::size_t threads = 1) {
  boost::asio::thread_pool pool(threads);
  auto finished = boost::asio::co_spawn(pool, std::move(test), boost::asio::use_future);
  const bool completed = finished.wait_for(60s) == std::future_status::ready;
  EXPECT_TRUE(completed) << "the test hangs";
  if (!completed) {
    pool.stop();
    pool.join();
    return;
  }
  EXPECT_NO_THROW(finished.get());
  pool.join();
}

inline Task<> sleepFor(std::chrono::milliseconds duration) {
  boost::asio::steady_timer timer(co_await boost::asio::this_coro::executor, duration);
  co_await timer.async_wait(boost::asio::use_awaitable);
}

inline std::string kind(const Error& error) {
  if (!error) return "";
  try {
    std::rethrow_exception(error);
  } catch (const TransactionNotStartedError&) {
    return "not started";
  } catch (const TransactionAbortedError&) {
    return "aborted";
  } catch (const TransactionConflictError&) {
    return "conflict";
  } catch (const TransactionCommitError&) {
    return "commit failed";
  } catch (const TransactionOutcomeUnknownError&) {
    return "unknown";
  } catch (const TransactionClosedError&) {
    return "closed";
  } catch (const TransactionRequiredError&) {
    return "required";
  } catch (const std::system_error& failure) {
    return failure.code() == std::errc::operation_canceled ? "cancelled" : "other";
  } catch (...) {
    return "other";
  }
}

inline std::string text(const Error& error) {
  try {
    if (error) std::rethrow_exception(error);
  } catch (const std::exception& failure) {
    return failure.what();
  }
  return {};
}

inline Error causeOf(const Error& error) {
  try {
    if (error) std::rethrow_exception(error);
  } catch (const TransactionError& failure) {
    return failure.cause();
  } catch (...) {
  }
  return {};
}

inline MessageContext within(const MessageContext& context, std::chrono::milliseconds limit) {
  return MessageContext(context).withDeadline(std::chrono::steady_clock::now() + limit);
}

// Values written by concurrent coroutines.
template <typename T>
class Recorded final {
 public:
  void add(T value) {
    std::lock_guard lock(mutex_);
    values_.push_back(std::move(value));
  }
  [[nodiscard]] std::vector<T> all() const {
    std::lock_guard lock(mutex_);
    return values_;
  }

 private:
  mutable std::mutex mutex_;
  std::vector<T> values_;
};

struct Definition final {
  std::string name;
  std::optional<Level> level{};
  bool readOnly{};
  bool enabled{true};
};

inline const std::vector<std::string> kSteps{"Write", "Second", "Third", "Read", "Slow", "Other"};

struct Config final : config::IConfig {
  explicit Config(const std::vector<Definition>& definitions) {
    int id = 1;
    for (const auto& definition : definitions) {
      config::TransactionStreamConfig entry;
      entry.id = id;
      entry.name = definition.name;
      entry.idSource = id + 1;
      entry.idEndpoint = id;
      entries.push_back(entry);
      config::MapStreamConfig result;
      result.id = id + 1;
      result.name = definition.name + " result";
      result.idSource = id;
      results.push_back(result);
      config::QueryEndpointConfig endpoint;
      endpoint.id = id;
      endpoint.name = definition.name + " options";
      endpoint.idDataConnector = 1;
      endpoint.enabled = definition.enabled;
      endpoint.queryOperation = "Transaction";
      endpoint.isolationLevel = definition.level;
      endpoint.readOnly = definition.readOnly;
      endpoints.push_back(endpoint);
      id += 2;
    }
    for (std::size_t index = 0; index < kSteps.size(); ++index) {
      config::StatementStreamConfig step;
      step.id = 100 + static_cast<int>(index);
      step.name = kSteps[index];
      step.queryOperation = "Execute";
      steps.push_back(step);
    }
    config::QueryEndpointConfig query;
    query.id = 99;
    query.name = "Plain";
    query.idDataConnector = 1;
    query.queryOperation = "Execute";
    endpoints.push_back(query);
  }

  std::vector<config::TransactionStreamConfig> entries;
  std::vector<config::MapStreamConfig> results;
  std::vector<config::StatementStreamConfig> steps;
  std::vector<config::QueryEndpointConfig> endpoints;
  config::PostgreSQLLibpqDataConnectorConfig connector{
      .id = 1, .name = "database", .connectionString = "postgresql://localhost/test"};

  std::vector<const config::ServiceConfig*> GetServices() const override { return {}; }
  std::vector<config::StreamConfigRef> GetStreams() const override {
    std::vector<config::StreamConfigRef> all(entries.begin(), entries.end());
    all.insert(all.end(), results.begin(), results.end());
    all.insert(all.end(), steps.begin(), steps.end());
    return all;
  }
  std::vector<config::DataConnectorConfigRef> GetDataConnectors() const override {
    return {connector};
  }
  std::vector<config::EndpointConfigRef> GetEndpoints() const override {
    return {endpoints.begin(), endpoints.end()};
  }
  std::vector<const config::PoolConfig*> GetPools() const override { return {}; }
  std::vector<const config::LinkConfig*> GetLinks() const override { return {}; }
  std::vector<const config::ModuleConfig*> GetModules() const override { return {}; }
  std::vector<const config::TypeConfig*> GetTypes() const override { return {}; }
};

struct Types final {
  template <typename>
  struct DataType {};
};

class Environment final : public StreamExecutionEnvironment<Environment, Types> {
 public:
  explicit Environment(const std::vector<Definition>& definitions)
      : config(definitions), snapshot(std::make_shared<config::RuntimeConfig>(config)) {}

  std::shared_ptr<const config::RuntimeConfig> getRuntimeConfigSnapshot() const override {
    return snapshot;
  }
  metrics::Metrics& getMetrics() override { return metrics; }

  Config config;
  std::shared_ptr<const config::RuntimeConfig> snapshot;
  testmetrics::TestMetrics metrics;
};

using Then = std::function<Task<>(MessageContext, int)>;

// A connected Statement or Query with everything it has emitted.
class Step final : public QueryEndpointStream<int, int, Error> {
 public:
  Step(Environment& environment, std::size_t id, int endpoint, Then then)
      : environment_(environment), id_(id), endpoint_(endpoint), then_(std::move(then)) {}

  Task<> run(MessageContext context, int value) {
    return consumer(std::move(context), Payload<int>::make(value));
  }
  [[nodiscard]] std::vector<int> values() const { return values_.all(); }
  [[nodiscard]] std::vector<Error> errors() const { return errors_.all(); }

  [[nodiscard]] IRuntimeEnvironment& environment() const override { return environment_; }
  [[nodiscard]] int endpointId() const noexcept override { return endpoint_; }
  [[nodiscard]] std::size_t streamConfigId() const noexcept override { return id_; }
  Task<> collectResult(MessageContext context, Payload<int> value) override {
    values_.add(value.get());
    if (then_) co_await then_(context, value.get());
  }
  Task<> collectError(MessageContext, Payload<Error> error) override {
    errors_.add(error.get());
    co_return;
  }

  std::function<Task<>(MessageContext, Payload<int>)> consumer;

 private:
  Environment& environment_;
  std::size_t id_;
  int endpoint_;
  Then then_;
  Recorded<int> values_;
  Recorded<Error> errors_;
};
using StepPtr = std::shared_ptr<Step>;

// Reports a failed operation through the error output.
struct Plain {
  using State = int;
  using Context = dataquery::StreamContext<int, int, Error>;
  bool detached{};  // beginRequest returns a context without the values of the invocation

  Task<dataquery::BeginRequest<State>> beginRequest(MessageContext context, Context&) {
    co_return dataquery::BeginRequest<State>{detached ? MessageContext{} : std::move(context), 0, {}};
  }
  Task<> endRequest(MessageContext context, Context& sc, Error error, State*) {
    if (error) co_await sc.collectError(std::move(context), error);
  }
};

struct Ended final {
  Outcome outcome;
  std::string error;
  bool operator==(const Ended&) const = default;
};
inline void PrintTo(const Ended& ended, std::ostream* out) {
  *out << static_cast<int>(ended.outcome) << " " << ended.error;
}

// The endpoint function: records how every call ended.
template <typename Options>
struct EndpointFunction final {
  using State = std::string;
  bool refuse{};
  std::optional<std::chrono::milliseconds> timeout{};
  std::function<void(Options&)> change{};
  std::shared_ptr<Recorded<Ended>> ended = std::make_shared<Recorded<Ended>>();

  Task<dataquery::BeginRequest<State>> beginRequest(MessageContext context,
                                                    dataquery::TransactionContext&, const int&,
                                                    Options& options) {
    if (refuse)
      co_return dataquery::BeginRequest<State>{
          context, {}, std::make_exception_ptr(std::runtime_error("refused"))};
    if (timeout) context = within(context, *timeout);
    if (change) change(options);
    co_return dataquery::BeginRequest<State>{std::move(context), "state", {}};
  }
  Task<> endRequest(MessageContext, dataquery::TransactionContext& tc, Outcome outcome,
                    Error error, State* state) {
    EXPECT_EQ(*state, "state");
    EXPECT_FALSE(tc.transaction().empty());
    ended->add({outcome, kind(error)});
    co_return;
  }
};

using Transaction = TransactionStream<int, int, Environment>;
using TransactionPtr = std::shared_ptr<Transaction>;
using Out = std::function<Task<>(MessageContext, int)>;
using Body = std::function<Task<>(MessageContext, int, Out)>;

struct RunBody final {
  Body body;
  Out out;
  template <typename Output>
  Task<> operator()(MessageContext context, StreamBase&, const int& value, Output&&) const {
    return body(std::move(context), value, out);
  }
};

// Transactions, statements and queries by name in one environment.
class Graph final {
 public:
  explicit Graph(const std::vector<Definition>& definitions = {{.name = "Save"}})
      : environment(definitions) {}

  // Runs work of a body in another coroutine, like a link with a pool.
  Task<> spawn(std::function<Task<>()> work) {
    const auto executor = co_await boost::asio::this_coro::executor;
    auto branch = std::make_shared<Branch>(std::move(work));
    {
      std::lock_guard lock(mutex_);
      branches_.push_back(branch);
    }
    boost::asio::co_spawn(executor, [](std::shared_ptr<Branch> branch) -> Task<> {
      try {
        co_await branch->work();
      } catch (...) {
        branch->error = std::current_exception();
      }
      branch->finished.Send();
    }(branch), boost::asio::detached);
  }
  Task<> join() {
    std::vector<std::shared_ptr<Branch>> branches;
    {
      std::lock_guard lock(mutex_);
      branches.swap(branches_);
    }
    for (auto& branch : branches) {
      co_await branch->finished.AsyncWait();
      if (branch->error) std::rethrow_exception(branch->error);
    }
  }

  // Builds everything except the endpoint. The result stream is an Input so
  // that it can also emit after the body has returned.
  TransactionPtr transaction(const std::string& name, Body body) {
    for (std::size_t index = 0; index < environment.config.entries.size(); ++index) {
      const auto& entry = environment.config.entries[index];
      if (entry.name != name) continue;
      auto transaction =
          makeTransaction<int, int, Environment>(entry, environment);
      config::InputStreamConfig resultConfig;
      resultConfig.id = entry.id + 1;
      resultConfig.name = name + " result";
      auto result = makeInputStream<int, int, int, Environment>(
          resultConfig, nullptr, environment);
      config::MapStreamConfig bodyConfig;
      bodyConfig.id = 1000 + entry.id;
      bodyConfig.name = name + " body";
      Out out = [result](const MessageContext& context, int value) {
        return result->consume(context, Payload<int>::make(value));
      };
      RunBody function{std::move(body), std::move(out)};
      transaction->map(bodyConfig, StreamType<int>{}, StreamFunction(std::move(function)));
      transaction->setSource(*result);
      results_.push_back(std::move(result));
      return transaction;
    }
    throw std::invalid_argument("unknown transaction " + name);
  }

  // `bind` connects the store. The statements are named Write, Second, ...
  template <typename Handler, typename Operation>
  StepPtr statement(Handler handler, Operation operation, Then then = {}) {
    return step(0, std::move(handler), std::move(operation), std::move(then));
  }
  template <typename Handler, typename Operation>
  StepPtr query(Handler handler, Operation operation) {
    return step(99, std::move(handler), std::move(operation), {});
  }

  Environment environment;

 private:
  struct Branch final {
    explicit Branch(std::function<Task<>()> value) : work(std::move(value)) {}
    std::function<Task<>()> work;
    Event finished;
    Error error;
  };

  template <typename Handler, typename Operation>
  StepPtr step(int endpointId, Handler handler, Operation operation, Then then) {
    auto result = std::make_shared<Step>(environment, 100 + next_++, endpointId, std::move(then));
    using Endpoint = dataquery::Endpoint<int, int, Error, Handler, Operation>;
    auto endpoint =
        std::make_shared<Endpoint>(*result, std::move(handler), std::move(operation));
    result->consumer = [endpoint](MessageContext context, Payload<int> value) {
      return endpoint->consume(std::move(context), std::move(value));
    };
    return result;
  }

  std::size_t next_{};
  std::vector<std::shared_ptr<void>> results_;
  std::mutex mutex_;
  std::vector<std::shared_ptr<Branch>> branches_;
};

// Answers results in order; the last decision repeats.
class Decide final : public TransactionCollector<int> {
 public:
  explicit Decide(std::vector<TransactionDecision> decisions) : decisions_(std::move(decisions)) {}
  Task<TransactionDecision> out(MessageContext, const int& value) override {
    seen.add(value);
    co_return decisions_[std::min(seen.all().size(), decisions_.size()) - 1];
  }
  Recorded<int> seen;

 private:
  std::vector<TransactionDecision> decisions_;
};

inline std::shared_ptr<Decide> decide(std::vector<TransactionDecision> decisions) {
  return std::make_shared<Decide>(std::move(decisions));
}

inline Task<Error> call(TransactionPtr entry, std::shared_ptr<TransactionCollector<int>> collector,
                        MessageContext context = {}, int value = 7) {
  Error error;
  try {
    co_await entry->consume(std::move(context), Payload<int>::make(value), std::move(collector));
  } catch (...) {
    error = std::current_exception();
  }
  co_return error;
}
inline Task<Error> call(TransactionPtr entry, TransactionDecision decision) {
  return call(std::move(entry), decide({decision}));
}

inline std::shared_ptr<TransactionCollector<int>> collect(
    TransactionCollectorFunc<int>::Function function) {
  return std::make_shared<TransactionCollectorFunc<int>>(std::move(function));
}

}  // namespace transaction_test
