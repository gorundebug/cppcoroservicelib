/*
 * Copyright (c) 2026 Sergey Alexeev
 * Email: sergeyalexeev@yahoo.com
 *
 * Licensed under the MIT License. See the
 * [LICENSE](https://opensource.org/licenses/MIT) file for details.
 */

#include <stdexcept>
#include <atomic>
#include <thread>
#include <array>

#include <gtest/gtest.h>
#include <boost/asio/co_spawn.hpp>
#include <boost/asio/use_future.hpp>

#include <servicelib/datasource/cron/libcron.hpp>
#include <servicelib/datasource/cron/local_interval.hpp>
#include "cron_interval_source_test.hpp"

TEST(CronDataSource, LocalIntervalGrammarAndBounds) {
  using servicelib::datasource::cron::detail::ParseLocalInterval;
  EXPECT_EQ(ParseLocalInterval("@every 10ms"), std::chrono::milliseconds{10});
  EXPECT_EQ(ParseLocalInterval("@every 86400000ms"),
            std::chrono::milliseconds{86400000});
  EXPECT_FALSE(ParseLocalInterval("*/5 * * * *"));
  for (const auto expression : {"@every", "@every 9ms", "@every 86400001ms",
                               "@every 010ms", "@every +10ms", "@every 1s",
                               "@every 10.5ms", "@every  10ms",
                               "@every 10ms\n", "@every 10ms ",
                               "@every 999999999999999999ms"}) {
    EXPECT_THROW(ParseLocalInterval(expression), std::invalid_argument)
        << expression;
  }
}

TEST(CronDataSource, LocalIntervalHasFixedSlotsAndBoundedCatchUp) {
  using servicelib::datasource::cron::detail::LocalInterval;
  using namespace std::chrono;
  const auto anchor = LocalInterval::Clock::time_point{milliseconds{1234}} +
                      microseconds{567};
  LocalInterval schedule{milliseconds{100}, anchor};
  EXPECT_EQ(schedule.delay(anchor), milliseconds{100});
  EXPECT_FALSE(schedule.takeDue(anchor + milliseconds{99}));
  const auto first = schedule.takeDue(anchor + milliseconds{100});
  ASSERT_TRUE(first);
  EXPECT_EQ(first->scheduledAt.time_since_epoch(), milliseconds{1334});
  EXPECT_FALSE(first->missed);
  const auto late = schedule.takeDue(anchor + milliseconds{1000000000});
  ASSERT_TRUE(late);
  EXPECT_TRUE(late->missed);
  EXPECT_EQ(late->scheduledAt.time_since_epoch(), milliseconds{1000001234});
  EXPECT_FALSE(schedule.takeDue(anchor + milliseconds{1000000000}));
  EXPECT_EQ(schedule.delay(anchor + milliseconds{1000000000}),
            milliseconds{100});
  EXPECT_FALSE(schedule.takeDue(anchor));  // A backward clock does not replay.
}

#include "test_async.hpp"

TEST(CronDataSource, AdaptsPortableExpressionsToLibcron) {
  using servicelib::datasource::cron::ToLibcronExpression;
  EXPECT_EQ(ToLibcronExpression("*/5 * * * *"), "0 */5 * * * ?");
  EXPECT_EQ(ToLibcronExpression("30 8 1 * *"), "0 30 8 1 * ?");
  EXPECT_EQ(ToLibcronExpression("15 9 * * MON-FRI"),
            "0 15 9 ? * MON-FRI");
}

TEST(CronDataSource, RejectsNonPortableExpressions) {
  using servicelib::datasource::cron::ToLibcronExpression;
  EXPECT_THROW(ToLibcronExpression("0 0 1 * MON"), std::invalid_argument);
  EXPECT_THROW(ToLibcronExpression("0 0 * *"), std::invalid_argument);
  EXPECT_THROW(ToLibcronExpression("0 0 0 * * ?"), std::invalid_argument);
}

TEST(CronDataSource, WaitsForCorrelatedPipelineResult) {
  test_async::AsioRuntime runtime;
  servicelib::datasource::cron::detail::ResultWaiter waiter;
  auto pending = waiter.begin("request-1");
  std::atomic<bool> completed{false};
  std::thread waiting([&] {
    boost::asio::co_spawn(servicelib::detail::ParallelExecutorRegistry::Get(),
        waiter.wait("request-1", pending), boost::asio::use_future).get();
    completed.store(true, std::memory_order_release);
  });
  std::this_thread::yield();
  EXPECT_FALSE(completed.load(std::memory_order_acquire));
  EXPECT_EQ(waiter.complete("request-1"),
            servicelib::datasource::cron::detail::ResultWaiter::Completion::
                kCompleted);
  waiting.join();
  EXPECT_TRUE(completed.load(std::memory_order_acquire));
}

TEST(CronDataSource, CorrelatedWaitDoesNotOccupyExecutorWorkers) {
  test_async::AsioRuntime runtime;
  servicelib::datasource::cron::detail::ResultWaiter waiter;
  std::array<std::string, 4> ids{"cron-0", "cron-1", "cron-2", "cron-3"};
  std::atomic<unsigned> entered{0};
  std::atomic<unsigned> finished{0};
  test_async::Event allEntered;
  test_async::Event allFinished;
  test_async::Event delivered;
  for (const auto& id : ids) {
    auto pending = waiter.begin(id);
    servicelib::detail::ParallelExecutorRegistry::Post([&, id, pending]() -> boost::asio::awaitable<void> {
      if (entered.fetch_add(1) == ids.size() - 1) allEntered.Send();
      co_await waiter.wait(id, pending);
      if (finished.fetch_add(1) == ids.size() - 1) allFinished.Send();
    });
  }
  EXPECT_TRUE(allEntered.WaitForEvent());
  servicelib::detail::ParallelExecutorRegistry::Post([&]() -> boost::asio::awaitable<void> {
    for (const auto& id : ids) static_cast<void>(waiter.complete(id));
    delivered.Send();
    co_return;
  });
  EXPECT_TRUE(delivered.WaitForEventFor(std::chrono::milliseconds{200}));
  // Rescue a blocking implementation so a failed assertion does not hang CTest.
  for (const auto& id : ids) static_cast<void>(waiter.complete(id));
  EXPECT_TRUE(allFinished.WaitForEvent());
  EXPECT_TRUE(delivered.WaitForEvent());
}

TEST(CronDataSource, CorrelatedWaitHonorsRequestCancellationAndDeadline) {
  test_async::AsioRuntime runtime;
  servicelib::datasource::cron::detail::ResultWaiter waiter;
  std::stop_source stop;
  const auto cancelled = servicelib::Context{}.withStopToken(stop.get_token());
  stop.request_stop();
  const auto expired = servicelib::Context{}.withDeadline(
      std::chrono::steady_clock::now());
  for (const auto* context : {&cancelled, &expired}) {
    auto pending = waiter.begin("retry");
    EXPECT_THROW(boost::asio::co_spawn(
        servicelib::detail::ParallelExecutorRegistry::Get(),
        waiter.wait("retry", pending, context), boost::asio::use_future).get(),
        std::system_error);
    // A previous cancelled request does not poison the next registration.
    pending = waiter.begin("retry");
    static_cast<void>(waiter.complete("retry"));
    EXPECT_NO_THROW(boost::asio::co_spawn(
        servicelib::detail::ParallelExecutorRegistry::Get(),
        waiter.wait("retry", pending, context), boost::asio::use_future).get());
  }
}

TEST(CronDataSource, OccurrencePreservesOwnerDeadlineSamplingAndCancellation) {
  std::stop_source stop;
  const auto deadline = std::chrono::steady_clock::now() + std::chrono::seconds{5};
  const auto owner = servicelib::Context{}.withStopToken(stop.get_token())
                         .withDeadline(deadline).withSampling(true);
  auto context = servicelib::datasource::cron::detail::OccurrenceContext(owner)
                     .withStreamId("occurrence");
  EXPECT_EQ(context.deadline(), owner.deadline());
  EXPECT_TRUE(context.samplingEnabled());
  EXPECT_EQ(context.streamId(), "occurrence");
  EXPECT_FALSE(context.cancelled());
  bool notified = false;
  std::stop_callback callback{context.stopToken(), [&] { notified = true; }};
  stop.request_stop();
  EXPECT_TRUE(context.cancelled());
  EXPECT_TRUE(notified);
}

TEST(CronDataSource, OccurrencePreservesEveryExternalCancellation) {
  for (int cancelled = 0; cancelled < 2; ++cancelled) {
    std::stop_source first, second;
    const auto owner = servicelib::Context{}
                           .withExternalCancellation(first.get_token())
                           .withExternalCancellation(second.get_token());
    const auto context = servicelib::datasource::cron::detail::OccurrenceContext(owner);
    EXPECT_EQ(context.externalStopTokens().size(), 2U);
    EXPECT_FALSE(context.cancelled());
    (cancelled == 0 ? first : second).request_stop();
    EXPECT_TRUE(context.cancelled());
  }
}

TEST(CronDataSource, OccurrenceDoesNotExtendExpiredOwnerDeadline) {
  const auto owner = servicelib::Context{}.withDeadline(std::chrono::steady_clock::now());
  const auto context = servicelib::datasource::cron::detail::OccurrenceContext(owner);
  EXPECT_TRUE(context.cancelled());
  EXPECT_EQ(context.deadline(), owner.deadline());
}
