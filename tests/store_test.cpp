#include <any>
#include <barrier>
#include <thread>
#include <atomic>
#include <chrono>
#include <cstdlib>
#include <filesystem>
#include <stop_token>
#include <string>
#include <utility>
#include <vector>

#include <boost/asio/co_spawn.hpp>
#include <boost/asio/use_future.hpp>
#include <gtest/gtest.h>

#include <servicelib/runtime/detail/sync.hpp>
#include <servicelib/runtime/environment/environment.hpp>
#include <servicelib/runtime/store/hashmap.hpp>
#include <servicelib/runtime/serde/serdeimpl.hpp>
#include <servicelib/runtime/store/rotatingmap.hpp>
#include <servicelib/runtime/testlog/testlog.hpp>
#include <servicelib/runtime/testmetrics/testmetrics.hpp>

#include "test_async.hpp"

namespace {

test_async::AsioRuntime asioRuntime;

// Storage operations execute on the reactor; only host test threads block.
void runStore(boost::asio::awaitable<void> operation) {
  boost::asio::co_spawn(servicelib::detail::ParallelExecutorRegistry::Get(),
                       std::move(operation), boost::asio::use_future).get();
}

using namespace std::chrono_literals;

constexpr char kServiceName[] = "store-test-service";
constexpr char kJoinStoreName[] = "test-join-store";

class TestConfig final : public servicelib::config::IConfig {
 public:
  std::vector<const servicelib::config::ServiceConfig*> GetServices()
      const override {
    return {};
  }
  std::vector<servicelib::config::StreamConfigRef> GetStreams() const override {
    return {};
  }
  std::vector<servicelib::config::DataConnectorConfigRef> GetDataConnectors()
      const override {
    return {};
  }
  std::vector<servicelib::config::EndpointConfigRef> GetEndpoints()
      const override {
    return {};
  }
  std::vector<const servicelib::config::PoolConfig*> GetPools() const override {
    return {};
  }
  std::vector<const servicelib::config::LinkConfig*> GetLinks() const override {
    return {};
  }
  std::vector<const servicelib::config::ModuleConfig*> GetModules()
      const override {
    return {};
  }
  std::vector<const servicelib::config::TypeConfig*> GetTypes() const override {
    return {};
  }
};

class TestEnvironment final : public servicelib::IRuntimeEnvironment {
 public:
  TestEnvironment() : runtime_config_(config_) {
    service_config_.name = kServiceName;
  }

  servicelib::pool::ITaskPool* getTaskPool(const std::string&) override { return nullptr; }
  servicelib::pool::IPriorityTaskPool* getPriorityTaskPool(const std::string&) override { return nullptr; }
  std::shared_ptr<const servicelib::config::RuntimeConfig>
  getRuntimeConfigSnapshot() const override {
    return std::make_shared<const servicelib::config::RuntimeConfig>(
        runtime_config_);
  }
  std::shared_ptr<const servicelib::config::ServiceConfig>
  getServiceConfigSnapshot() const {
    return std::make_shared<const servicelib::config::ServiceConfig>(
        service_config_);
  }
  const std::string& getServiceName() const noexcept override { return service_config_.name; }
  servicelib::log::Logger& getLogger() override { return log_; }
  servicelib::metrics::Metrics& getMetrics() override { return metrics_; }
  servicelib::tracing::Tracing* getTracing() override { return nullptr; }

  servicelib::testmetrics::TestMetrics& metrics() { return metrics_; }

 private:
  TestConfig config_;
  servicelib::config::RuntimeConfig runtime_config_;
  servicelib::config::ServiceConfig service_config_;
  servicelib::testlog::TestLog log_;
  servicelib::testmetrics::TestMetrics metrics_;
};

template <typename Storage>
class StopStorageOnExit final {
 public:
  explicit StopStorageOnExit(Storage& storage) : storage_(storage) {}
  ~StopStorageOnExit() { runStore(storage_.stop(servicelib::Context{})); }

  StopStorageOnExit(const StopStorageOnExit&) = delete;
  StopStorageOnExit& operator=(const StopStorageOnExit&) = delete;

 private:
  Storage& storage_;
};

servicelib::metrics::Labels JoinLabels() {
  return {{"name", kJoinStoreName}, {"service", kServiceName}};
}

servicelib::store::JoinStorageConfig JoinConfig(
    std::chrono::steady_clock::duration ttl = std::chrono::hours(1), bool renew_ttl = false) {
  return {.name = kJoinStoreName, .ttl = ttl, .renewTtl = renew_ttl};
}

bool WaitForEmptyStorage(const servicelib::store::HashMapJoinStorage<std::string>& storage) {
  const auto deadline = std::chrono::steady_clock::now() + test_async::kMaxTestWaitTime;
  while (storage.size() != 0 && std::chrono::steady_clock::now() < deadline) {
    test_async::SleepFor(1ms);
  }
  return storage.size() == 0;
}

TEST(SingleUseEvent, SendBeforeWaitAndTimeoutAreStable) {
  servicelib::detail::SingleUseEvent event;
  EXPECT_FALSE(event.IsReady());
  EXPECT_FALSE(event.WaitUntil(std::chrono::steady_clock::now() + 1ms));
  event.Send();
  event.Send();
  EXPECT_TRUE(event.IsReady());
  event.Wait();
  EXPECT_TRUE(event.WaitUntil(std::chrono::steady_clock::now() - 1ms));
}

TEST(SingleUseEvent, RegistrationRacingWithSendDoesNotLoseWakeups) {
  for (int iteration = 0; iteration != 200; ++iteration) {
    servicelib::detail::SingleUseEvent event;
    std::barrier start{5};
    std::atomic<int> received{};
    std::vector<std::jthread> waiters;
    for (int n = 0; n != 4; ++n) waiters.emplace_back([&] {
      start.arrive_and_wait();
      if (event.WaitUntil(std::chrono::steady_clock::now() + 2s)) ++received;
    });
    start.arrive_and_wait();
    event.Send();
    waiters.clear();
    EXPECT_EQ(received, 4);
  }
}

TEST(SingleUseEvent, CancellingOneAsyncWaiterDoesNotSignalOthers) {
  boost::asio::io_context io;
  auto guard = boost::asio::make_work_guard(io);
  servicelib::detail::SingleUseEvent event;
  std::stop_source cancel;
  auto context = servicelib::Context{}.withStopToken(cancel.get_token());
  auto cancelled = boost::asio::co_spawn(io, event.AsyncWait(context), boost::asio::use_future);
  std::vector<std::future<void>> pending;
  for (int n = 0; n != 8; ++n)
    pending.push_back(boost::asio::co_spawn(io, event.AsyncWait(), boost::asio::use_future));
  std::jthread worker([&] { io.run(); });
  cancel.request_stop();
  EXPECT_EQ(cancelled.wait_for(2s), std::future_status::ready);
  cancelled.get();
  EXPECT_FALSE(event.IsReady());
  for (auto& waiter : pending) EXPECT_EQ(waiter.wait_for(0ms), std::future_status::timeout);
  event.Send();
  for (auto& waiter : pending) {
    EXPECT_EQ(waiter.wait_for(2s), std::future_status::ready);
    waiter.get();
  }
  guard.reset();
}

TEST(RotatingMap, BasicOperationsAndLifecycle) {
  using Map = servicelib::store::RotatingMap<std::string, int>;

  EXPECT_THROW(Map(0ms), std::invalid_argument);
  Map map{1h};

  map.set("one", 1);
  ASSERT_TRUE(map.get("one").has_value());
  EXPECT_EQ(*map.get("one"), 1);
  EXPECT_EQ(map.size(), 1);
  EXPECT_THROW(map.set("one", 2), servicelib::store::DuplicateKeyError);
  EXPECT_FALSE(map.get("missing").has_value());

  ASSERT_TRUE(map.pop("one").has_value());
  EXPECT_FALSE(map.pop("one").has_value());
  EXPECT_EQ(map.size(), 0);

  map.start(servicelib::Context{});
  EXPECT_THROW(map.start(servicelib::Context{}),
               servicelib::store::StoreAlreadyStartedError);
  runStore(map.stop(servicelib::Context{}));
  runStore(map.stop(servicelib::Context{}));

  // Go's lifecycle only controls the rotation timer; map operations remain
  // available after stop.
  map.set("after-stop", 7);
  EXPECT_EQ(*map.get("after-stop"), 7);
}

TEST(RotatingMap, RotationPreservesBothGenerations) {
  servicelib::store::RotatingMap<std::string, int> map{25ms, 0};
  map.set("before", 1);
  map.start(servicelib::Context{});
  StopStorageOnExit stop_guard{map};

  test_async::SleepFor(60ms);
  EXPECT_EQ(*map.get("before"), 1);
  EXPECT_THROW(map.set("before", 2), servicelib::store::DuplicateKeyError);

  map.set("after", 2);
  EXPECT_EQ(map.size(), 2);
  EXPECT_EQ(*map.get("before"), 1);
  EXPECT_EQ(*map.get("after"), 2);
  EXPECT_EQ(*map.pop("before"), 1);
  EXPECT_EQ(*map.pop("after"), 2);
  EXPECT_EQ(map.size(), 0);
}

TEST(RotatingMap, ConcurrentFactoryRunsOnceAndFailureDoesNotInsert) {
  servicelib::store::RotatingMap<std::string, std::shared_ptr<int>> map{1h};
  std::barrier start{17};
  std::atomic<int> factories{}, existing{};
  std::vector<std::jthread> tasks;
  for (int n = 0; n != 16; ++n) tasks.emplace_back([&] {
    start.arrive_and_wait();
    const auto [value, found] = map.getOrCreate("same", [&] {
      ++factories;
      return std::make_shared<int>(42);
    });
    EXPECT_EQ(*value, 42);
    if (found) ++existing;
  });
  start.arrive_and_wait();
  tasks.clear();
  EXPECT_EQ(factories, 1);
  EXPECT_EQ(existing, 15);
  EXPECT_THROW(static_cast<void>(map.getOrCreate("error", []() -> std::shared_ptr<int> {
    throw std::runtime_error("factory failed");
  })), std::runtime_error);
  EXPECT_FALSE(map.get("error"));
  EXPECT_EQ(map.size(), 1U);
  EXPECT_FALSE(map.getOrCreate("error", [] { return std::make_shared<int>(7); }).second);
}

TEST(RotatingMap, SupportsMoveOnlyValuesAndConcurrentRotation) {
  servicelib::store::RotatingMap<std::string, std::unique_ptr<int>> map{1ms, 0};
  map.start(servicelib::Context{});
  StopStorageOnExit stop{map};
  map.set("retained", std::make_unique<int>(77));
  std::vector<std::jthread> tasks;
  for (int t = 0; t != 4; ++t) tasks.emplace_back([&, t] {
    for (int n = 0; n != 5000; ++n) {
      const auto key = std::to_string(t) + ":" + std::to_string(n);
      map.set(key, std::make_unique<int>(n));
      const auto value = map.pop(key);
      ASSERT_TRUE(value);
      EXPECT_EQ(**value, n);
    }
  });
  tasks.clear();
  EXPECT_EQ(map.size(), 1U);
  EXPECT_EQ(**map.pop("retained"), 77);
}

TEST(HashMapJoinStorage, RejectsNonPositiveTtlAtInitialization) {
  TestEnvironment environment;
  using Storage = servicelib::store::HashMapJoinStorage<std::string>;
  EXPECT_THROW(Storage(environment, JoinConfig(0ms)), std::invalid_argument);
  EXPECT_THROW(Storage(environment, JoinConfig(-1ms)), std::invalid_argument);
}

TEST(HashMapJoinStorage, LifecycleAggregationAndMetrics) {
  TestEnvironment environment;
  servicelib::store::HashMapJoinStorage<std::string> storage{environment,
                                                             JoinConfig()};

  EXPECT_THROW(runStore(storage.joinValue(servicelib::Context{}, "key", 0, 1,
                                 [](auto&, std::exception_ptr) -> boost::asio::awaitable<bool> { co_return false; })),
               servicelib::store::StoreNotStartedError);
  storage.start(servicelib::Context{});
  StopStorageOnExit stop_guard{storage};
  EXPECT_THROW(storage.start(servicelib::Context{}),
               servicelib::store::StoreAlreadyStartedError);

  std::atomic<int> callbacks{0};
  const auto callback = [&](servicelib::store::JoinValues& values, std::exception_ptr) -> boost::asio::awaitable<bool> {
    callbacks.fetch_add(1, std::memory_order_relaxed);
    if (values.size() < 2 || values[0].empty() || values[1].empty()) {
      co_return false;
    }
    EXPECT_EQ(std::any_cast<int>(values[0][0]), 42);
    EXPECT_EQ(std::any_cast<std::string>(values[1][0]), "value");
    co_return true;
  };

  runStore(storage.joinValue(servicelib::Context{}, "key", 0, 42, callback));
  EXPECT_EQ(storage.size(), 1);
  runStore(storage.joinValue(servicelib::Context{}, "key", 1, std::string{"value"},
                    callback));

  EXPECT_EQ(callbacks.load(std::memory_order_relaxed), 2);
  EXPECT_EQ(storage.size(), 0);
  EXPECT_EQ(environment.metrics()
                .gauge("hashmap_join_storage.count", JoinLabels())
                .value(),
            0);

  runStore(storage.stop(servicelib::Context{}));
  EXPECT_THROW(runStore(storage.joinValue(servicelib::Context{}, "key", 0, 1, callback)),
               servicelib::store::StoreStoppedError);
}

TEST(HashMapJoinStorage, ConcurrentSameKeySerializesCallbacks) {
  TestEnvironment environment;
  servicelib::store::HashMapJoinStorage<std::string> storage{environment,
                                                             JoinConfig()};
  storage.start(servicelib::Context{});
  StopStorageOnExit stop_guard{storage};

  constexpr std::size_t kTasks = 64;
  std::atomic<std::size_t> callbacks{0};
  std::atomic<std::size_t> largest_batch{0};
  const auto callback = [&](servicelib::store::JoinValues& values, std::exception_ptr) -> boost::asio::awaitable<bool> {
    callbacks.fetch_add(1, std::memory_order_relaxed);
    const std::size_t size = values[0].size();
    std::size_t observed = largest_batch.load(std::memory_order_relaxed);
    while (observed < size && !largest_batch.compare_exchange_weak(
                                  observed, size, std::memory_order_relaxed)) {
    }
    co_return false;
  };

  std::vector<test_async::TaskWithResult<void>> tasks;
  tasks.reserve(kTasks);
  for (std::size_t i = 0; i < kTasks; ++i) {
    tasks.push_back(test_async::Async("join-store-test", [&, i] {
      runStore(storage.joinValue(servicelib::Context{}, "shared", 0, i, callback));
    }));
  }
  for (auto& task : tasks) {
    task.Get();
  }

  EXPECT_EQ(callbacks.load(std::memory_order_relaxed), kTasks);
  EXPECT_EQ(largest_batch.load(std::memory_order_relaxed), kTasks);
  EXPECT_EQ(storage.size(), 1);
  EXPECT_EQ(environment.metrics()
                .gauge("hashmap_join_storage.count", JoinLabels())
                .value(),
            1);
}

TEST(HashMapJoinStorage, StopDrainsAdmittedCallbackBeforeReturning) {
  TestEnvironment environment;
  servicelib::store::HashMapJoinStorage<std::string> storage{environment,
                                                             JoinConfig()};
  storage.start(servicelib::Context{});
  StopStorageOnExit stop_guard{storage};

  test_async::Event callback_started;
  servicelib::detail::SingleUseEvent release_callback;
  std::atomic<bool> stop_returned{false};
  auto join_task = test_async::Async("join-store-admitted", [&] {
    runStore(storage.joinValue(
        servicelib::Context{}, "key", 0, 1,
        [&](servicelib::store::JoinValues&, std::exception_ptr) -> boost::asio::awaitable<bool> {
          callback_started.Send();
          co_await release_callback.AsyncWait();
          co_return false;
        }));
  });
  ASSERT_TRUE(callback_started.WaitForEvent());

  auto stop_task = test_async::Async("join-store-stop", [&] {
    runStore(storage.stop(servicelib::Context{}));
    stop_returned.store(true, std::memory_order_release);
  });
  test_async::SleepFor(30ms);
  EXPECT_FALSE(stop_returned.load(std::memory_order_acquire));

  release_callback.Send();
  join_task.Get();
  stop_task.Get();
  EXPECT_TRUE(stop_returned.load(std::memory_order_acquire));
  EXPECT_EQ(storage.size(), 0U);
  EXPECT_THROW(runStore(storage.joinValue(servicelib::Context{}, "after-stop", 0, 2,
                                 [](auto&, std::exception_ptr) -> boost::asio::awaitable<bool> { co_return false; })),
               servicelib::store::StoreStoppedError);
}

TEST(HashMapJoinStorage, TtlExpiryRemovesItemExactlyOnce) {
  TestEnvironment environment;
  servicelib::store::HashMapJoinStorage<std::string> storage{environment,
                                                             JoinConfig(50ms)};
  storage.start(servicelib::Context{});
  StopStorageOnExit stop_guard{storage};

  std::atomic<int> callbacks{0};
  test_async::Event expired;
  const auto callback = [&](servicelib::store::JoinValues&, std::exception_ptr) -> boost::asio::awaitable<bool> {
    if (callbacks.fetch_add(1, std::memory_order_acq_rel) == 1) {
      expired.Send();
    }
    co_return false;
  };

  runStore(storage.joinValue(servicelib::Context{}, "key", 0, 1, callback));
  ASSERT_TRUE(expired.WaitForEventFor(test_async::kMaxTestWaitTime));
  ASSERT_TRUE(WaitForEmptyStorage(storage));

  EXPECT_EQ(callbacks.load(std::memory_order_relaxed), 2);
  EXPECT_EQ(storage.size(), 0);
  EXPECT_EQ(environment.metrics()
                .counter("hashmap_join_storage.evictions_total", JoinLabels())
                .count(),
            1);
  EXPECT_EQ(environment.metrics()
                .gauge("hashmap_join_storage.count", JoinLabels())
                .value(),
            0);
}

TEST(HashMapJoinStorage, ContextDeadlineOverridesConfiguredTtl) {
  TestEnvironment environment;
  servicelib::store::HashMapJoinStorage<std::string> storage{environment,
                                                             JoinConfig(1h)};
  storage.start(servicelib::Context{});
  StopStorageOnExit stop_guard{storage};

  std::atomic<int> callbacks{0};
  test_async::Event expired;
  const auto callback = [&](servicelib::store::JoinValues&, std::exception_ptr) -> boost::asio::awaitable<bool> {
    if (callbacks.fetch_add(1, std::memory_order_acq_rel) == 1) {
      expired.Send();
    }
    co_return false;
  };

  runStore(storage.joinValue(servicelib::Context{}.withDeadline(
                        std::chrono::steady_clock::now() + 50ms),
                    "key", 0, 1, callback));

  ASSERT_TRUE(expired.WaitForEventFor(test_async::kMaxTestWaitTime));
  ASSERT_TRUE(WaitForEmptyStorage(storage));
  EXPECT_EQ(callbacks.load(std::memory_order_relaxed), 2);
  EXPECT_EQ(storage.size(), 0);
}

TEST(HashMapJoinStorage, ExpiredContextIsEvaluatedImmediatelyLikeGo) {
  TestEnvironment environment;
  servicelib::store::HashMapJoinStorage<std::string> storage{environment,
                                                             JoinConfig(1h)};
  storage.start(servicelib::Context{});
  StopStorageOnExit stop_guard{storage};

  std::atomic<int> callbacks{0};
  runStore(storage.joinValue(
      servicelib::Context{}.withDeadline(std::chrono::steady_clock::now() - 1s),
      "key", 0, 1, [&](servicelib::store::JoinValues&, std::exception_ptr) -> boost::asio::awaitable<bool> {
        callbacks.fetch_add(1, std::memory_order_relaxed);
        co_return true;
      }));

  EXPECT_EQ(callbacks.load(std::memory_order_relaxed), 1);
  EXPECT_EQ(storage.size(), 0);
}

TEST(HashMapJoinStorage, ExplicitCancellationExpiresItem) {
  TestEnvironment environment;
  servicelib::store::HashMapJoinStorage<std::string> storage{environment,
                                                             JoinConfig(1h)};
  storage.start(servicelib::Context{});
  StopStorageOnExit stop_guard{storage};

  std::atomic<int> callbacks{0};
  test_async::Event expired;
  const auto callback = [&](servicelib::store::JoinValues&, std::exception_ptr) -> boost::asio::awaitable<bool> {
    if (callbacks.fetch_add(1, std::memory_order_acq_rel) == 1) {
      expired.Send();
    }
    co_return false;
  };

  std::stop_source source;
  runStore(storage.joinValue(servicelib::Context{}
                        .withDeadline(std::chrono::steady_clock::now() + 1h)
                        .withStopToken(source.get_token()),
                    "key", 0, 1, callback));
  source.request_stop();

  ASSERT_TRUE(expired.WaitForEventFor(test_async::kMaxTestWaitTime));
  ASSERT_TRUE(WaitForEmptyStorage(storage));
  EXPECT_EQ(callbacks.load(std::memory_order_relaxed), 2);
  EXPECT_EQ(storage.size(), 0);
  EXPECT_EQ(environment.metrics()
                .counter("hashmap_join_storage.evictions_total", JoinLabels())
                .count(),
            1);
}

TEST(HashMapJoinStorage, RenewTtlInvalidatesOldTimer) {
  TestEnvironment environment;
  servicelib::store::HashMapJoinStorage<std::string> storage{
      environment, JoinConfig(120ms, true)};
  storage.start(servicelib::Context{});
  StopStorageOnExit stop_guard{storage};

  std::atomic<int> callbacks{0};
  test_async::Event expired;
  const auto callback = [&](servicelib::store::JoinValues&, std::exception_ptr) -> boost::asio::awaitable<bool> {
    if (callbacks.fetch_add(1, std::memory_order_acq_rel) == 2) {
      expired.Send();
    }
    co_return false;
  };

  runStore(storage.joinValue(servicelib::Context{}, "key", 0, 1, callback));
  test_async::SleepFor(80ms);
  runStore(storage.joinValue(servicelib::Context{}, "key", 1, 2, callback));

  test_async::SleepFor(70ms);
  EXPECT_EQ(callbacks.load(std::memory_order_relaxed), 2);
  EXPECT_EQ(storage.size(), 1);

  ASSERT_TRUE(expired.WaitForEventFor(test_async::kMaxTestWaitTime));
  ASSERT_TRUE(WaitForEmptyStorage(storage));
  EXPECT_EQ(callbacks.load(std::memory_order_relaxed), 3);
  EXPECT_EQ(storage.size(), 0);
  EXPECT_EQ(environment.metrics()
                .counter("hashmap_join_storage.evictions_total", JoinLabels())
                .count(),
            1);
}

// Later values of a renewed group update its TTL. Expiry stays with the context
// and the callback of the first value, as in Go.
TEST(HashMapJoinStorage, RenewalKeepsFirstContextAndCallback) {
  for (const bool external : {false, true}) {
    SCOPED_TRACE(external);
    TestEnvironment environment;
    servicelib::store::HashMapJoinStorage<std::string> storage{
        environment, JoinConfig(1h, true)};
    storage.start(servicelib::Context{});
    StopStorageOnExit stop_guard{storage};

    std::atomic<int> firstCalls{0};
    std::atomic<int> secondCalls{0};
    test_async::Event expired;
    const auto counting = [&expired](std::atomic<int>& calls) {
      return [&expired, &calls](servicelib::store::JoinValues&,
                                std::exception_ptr) -> boost::asio::awaitable<bool> {
        if (calls.fetch_add(1) == 1) expired.Send();
        co_return false;
      };
    };
    const auto deadline = std::chrono::steady_clock::now() + 1h;
    const auto bounded = servicelib::Context{}.withDeadline(deadline);
    std::stop_source first;
    runStore(storage.joinValue(external ? bounded.withExternalCancellation(first.get_token())
                                 : bounded.withStopToken(first.get_token()), "key", 0, 1,
                      counting(firstCalls)));
    runStore(storage.joinValue(servicelib::Context{}.withDeadline(deadline), "key", 1, 2,
                      counting(secondCalls)));

    first.request_stop();
    ASSERT_TRUE(expired.WaitForEventFor(test_async::kMaxTestWaitTime));
    EXPECT_EQ(firstCalls.load(), 2);
    EXPECT_EQ(secondCalls.load(), 1);
  }
}

TEST(HashMapJoinStorage, RenewalWithConfiguredTtlKeepsFirstCallback) {
  TestEnvironment environment;
  servicelib::store::HashMapJoinStorage<std::string> storage{
      environment, JoinConfig(50ms, true)};
  storage.start(servicelib::Context{});
  StopStorageOnExit stop_guard{storage};

  std::atomic<int> firstCalls{0};
  std::atomic<int> secondCalls{0};
  test_async::Event expired;
  const auto counting = [&expired](std::atomic<int>& calls) {
    return [&expired, &calls](servicelib::store::JoinValues&,
                              std::exception_ptr) -> boost::asio::awaitable<bool> {
      if (calls.fetch_add(1) == 1) expired.Send();
      co_return false;
    };
  };
  runStore(storage.joinValue(servicelib::Context{}, "key", 0, 1,
                    counting(firstCalls)));
  runStore(storage.joinValue(servicelib::Context{}, "key", 1, 2,
                    counting(secondCalls)));

  ASSERT_TRUE(expired.WaitForEventFor(test_async::kMaxTestWaitTime));
  EXPECT_EQ(firstCalls.load(), 2);
  EXPECT_EQ(secondCalls.load(), 1);
}

TEST(HashMapJoinStorage, DeadlineOfLaterValueDoesNotEndRenewedGroup) {
  TestEnvironment environment;
  servicelib::store::HashMapJoinStorage<std::string> storage{
      environment, JoinConfig(1h, true)};
  storage.start(servicelib::Context{});
  StopStorageOnExit stop_guard{storage};

  std::atomic<int> calls{0};
  const auto callback = [&](servicelib::store::JoinValues&,
                            std::exception_ptr) -> boost::asio::awaitable<bool> {
    calls.fetch_add(1);
    co_return false;
  };
  const auto now = std::chrono::steady_clock::now();
  runStore(storage.joinValue(servicelib::Context{}.withDeadline(now + 1h), "key", 0, 1,
                    callback));
  runStore(storage.joinValue(servicelib::Context{}.withDeadline(now + 30ms), "key", 1, 2,
                    callback));

  test_async::SleepFor(100ms);
  EXPECT_EQ(calls.load(), 2);
  EXPECT_EQ(storage.size(), 1);
}

// Transports cancel the request context when the request is complete. Without
// a deadline that must not end a group which waits for other requests.
TEST(HashMapJoinStorage, CancellationWithoutDeadlineKeepsConfiguredTtl) {
  TestEnvironment environment;
  servicelib::store::HashMapJoinStorage<std::string> storage{environment,
                                                             JoinConfig(1h)};
  storage.start(servicelib::Context{});
  StopStorageOnExit stop_guard{storage};

  std::atomic<int> calls{0};
  const auto callback = [&](servicelib::store::JoinValues&,
                            std::exception_ptr) -> boost::asio::awaitable<bool> {
    calls.fetch_add(1);
    co_return false;
  };
  std::stop_source request;
  runStore(storage.joinValue(servicelib::Context{}
                        .withStopToken(request.get_token())
                        .withExternalCancellation(request.get_token()), "key", 0, 1,
                    callback));

  request.request_stop();
  test_async::SleepFor(50ms);
  EXPECT_EQ(calls.load(), 1);
  EXPECT_EQ(storage.size(), 1);
}


#if defined(SERVICELIB_JOIN_ROCKSDB) || defined(SERVICELIB_JOIN_AEROSPIKE)
void exerciseNativeJoin(servicelib::api::JoinStorageType kind) {
  TestEnvironment environment;
  auto config = JoinConfig(30s);
  const auto root = std::filesystem::temp_directory_path() / servicelib::store::newJoinPayloadId();
  servicelib::config::JoinStorageGroup group;
  if (kind == servicelib::api::JoinStorageType::kRocksDB) {
    group.rocksdb = servicelib::config::RocksDBJoinStorageConfig{root.string()};
  } else {
    group.aerospike = servicelib::config::AerospikeJoinStorageConfig{
        std::getenv("JOIN_TEST_AEROSPIKE"), "test", "service_architect_join", "", "", 2000};
  }
  auto codec = std::make_shared<servicelib::serde::StringSerde>();
  config.serializers = {codec, codec, codec};

  using Storage = servicelib::store::KeyedJoinStorage<std::string>;
  std::vector<std::vector<std::string>> observed;
  const auto callback = [&](servicelib::store::JoinValues& values, std::exception_ptr error) -> boost::asio::awaitable<bool> {
    if (error) std::rethrow_exception(error);
    observed.clear();
    for (const auto& group : values) {
      std::vector<std::string> decoded;
      for (const auto& value : group) decoded.push_back(std::any_cast<std::string>(value));
      observed.push_back(std::move(decoded));
    }
    co_return observed.size() == 3 && !observed[0].empty() && !observed[1].empty() && !observed[2].empty();
  };
  {
    Storage storage{environment, config, group};
    storage.start(servicelib::Context{});
    StopStorageOnExit cleanup{storage};
    runStore(storage.joinValue(servicelib::Context{}, "order", 0, std::string("first"), callback));
    runStore(storage.joinValue(servicelib::Context{}, "order", 2, std::string("third"), callback));
    EXPECT_EQ(observed, (std::vector<std::vector<std::string>>{{"first"}, {}, {"third"}}));
    runStore(storage.joinValue(servicelib::Context{}, "order", 1, std::string("second"), callback));
    EXPECT_EQ(observed, (std::vector<std::vector<std::string>>{{"first"}, {"second"}, {"third"}}));
    runStore(storage.joinValue(servicelib::Context{}, "restart", 0, std::string("old"), callback));
  }
  {
    Storage storage{environment, config, group};
    storage.start(servicelib::Context{});
    StopStorageOnExit cleanup{storage};
    runStore(storage.joinValue(servicelib::Context{}, "restart", 1, std::string("new"), callback));
    EXPECT_EQ(observed, (std::vector<std::vector<std::string>>{{}, {"new"}}));
  }
  std::filesystem::remove(root);
}
#endif

#ifdef SERVICELIB_JOIN_ROCKSDB
TEST(NativeJoinStorage, RocksDB) {
  exerciseNativeJoin(servicelib::api::JoinStorageType::kRocksDB);
}
#endif
#ifdef SERVICELIB_JOIN_AEROSPIKE
TEST(NativeJoinStorage, Aerospike) {
  if (!std::getenv("JOIN_TEST_AEROSPIKE")) GTEST_SKIP() << "Set JOIN_TEST_AEROSPIKE";
  exerciseNativeJoin(servicelib::api::JoinStorageType::kAerospike);
}
#endif

}  // namespace
