#include "test_source_stream_base.hpp"
#include <gtest/gtest.h>
#include <boost/asio/co_spawn.hpp>
#include <boost/asio/use_future.hpp>

#include <servicelib/datasink/kafka/librdkafka.hpp>
#include <servicelib/datasource/kafka/librdkafka.hpp>
#include <servicelib/runtime/environment/environment.hpp>
#include <servicelib/runtime/testlog/testlog.hpp>
#include <servicelib/runtime/testmetrics/testmetrics.hpp>
#include <servicelib/runtime/testtracing/testtracing.hpp>
#include <servicelib/transformation/streams.hpp>

#include "test_sink_endpoint_stream.hpp"
#include "test_async.hpp"

#if __has_include(<librdkafka/rdkafka_mock.h>)
#include <librdkafka/rdkafka_mock.h>
#else
#include <rdkafka_mock.h>
#endif

#include <atomic>
#include <chrono>
#include <condition_variable>
#include <cstdlib>
#include <exception>
#include <functional>
#include <future>
#include <map>
#include <memory>
#include <mutex>
#include <optional>
#include <string>
#include <string_view>
#include <thread>
#include <utility>
#include <vector>

namespace {

void runKafka(boost::asio::awaitable<void> operation) {
  boost::asio::co_spawn(servicelib::detail::ParallelExecutorRegistry::Get(),
                       std::move(operation), boost::asio::use_future).get();
}

class KafkaTestCluster final {
 public:
  explicit KafkaTestCluster(bool allowNative = false) {
    if (allowNative) {
      if (const auto* brokers = std::getenv("SA_TEST_KAFKA_BROKERS")) {
        nativeBrokers_ = brokers;
        return;
      }
    }
    char error[512]{};
    handle_ = rd_kafka_new(RD_KAFKA_PRODUCER, rd_kafka_conf_new(), error,
                           sizeof(error));
    if (!handle_) throw std::runtime_error(error);
    cluster_ = rd_kafka_mock_cluster_new(handle_, 1);
    if (!cluster_) throw std::runtime_error("failed to create mock cluster");
  }

  ~KafkaTestCluster() {
    if (cluster_) rd_kafka_mock_cluster_destroy(cluster_);
    if (handle_) rd_kafka_destroy(handle_);
  }

  [[nodiscard]] std::string brokers() const {
    if (!nativeBrokers_.empty()) return nativeBrokers_;
    return rd_kafka_mock_cluster_bootstraps(cluster_);
  }

  void createTopic(const std::string& topic, int partitions = 1) {
    if (!nativeBrokers_.empty()) {
      servicelib::config::KafkaDataConnectorConfig connector;
      connector.brokers = nativeBrokers_;
      servicelib::config::KafkaEndpointConfig endpoint;
      endpoint.enabled = true;
      endpoint.createTopic = true;
      endpoint.topic = topic;
      endpoint.partitions = partitions;
      endpoint.replicationFactor = 1;
      servicelib::detail::EnsureKafkaTopic(connector, endpoint);
      return;
    }
    const auto status = rd_kafka_mock_topic_create(
        cluster_, topic.c_str(), partitions, 1);
    if (status != RD_KAFKA_RESP_ERR_NO_ERROR) {
      throw std::runtime_error(rd_kafka_err2str(status));
    }
  }

  void setGroupCoordinator(const std::string& group) {
    if (!nativeBrokers_.empty()) return;
    const auto status = rd_kafka_mock_coordinator_set(
        cluster_, "group", group.c_str(), 1);
    if (status != RD_KAFKA_RESP_ERR_NO_ERROR) {
      throw std::runtime_error(rd_kafka_err2str(status));
    }
  }

  void delayCommit(int milliseconds) {
    if (rd_kafka_mock_broker_push_request_error_rtts(cluster_, 1, 8, 1,
          RD_KAFKA_RESP_ERR_NO_ERROR, milliseconds)) throw std::runtime_error("mock commit delay");
  }
  bool delayedCommitPending() {
    std::size_t count{};
    if (rd_kafka_mock_broker_error_stack_cnt(cluster_, 1, 8, &count)) throw std::runtime_error("mock commit count");
    return count != 0;
  }
  void setBrokerDown() {
    const auto status = rd_kafka_mock_broker_set_down(cluster_, 1);
    if (status != RD_KAFKA_RESP_ERR_NO_ERROR) {
      throw std::runtime_error(rd_kafka_err2str(status));
    }
  }

  void setBrokerUp() {
    const auto status = rd_kafka_mock_broker_set_up(cluster_, 1);
    if (status != RD_KAFKA_RESP_ERR_NO_ERROR) {
      throw std::runtime_error(rd_kafka_err2str(status));
    }
  }

 private:
  std::string nativeBrokers_;
  rd_kafka_t* handle_{};
  rd_kafka_mock_cluster_t* cluster_{};
};

class TestConfig final : public servicelib::config::IConfig {
 public:
  TestConfig() {
    kafkaEndpoint.id = 3;
    kafkaEndpoint.name = "kafka-messages";
    kafkaEndpoint.idDataConnector = 4;
    kafkaEndpoint.enabled = true;
    kafkaEndpoint.topic = "events";
    kafkaEndpoint.partitions = 4;
    kafkaEndpoint.consumerGroup = "tests";
    kafkaConnector.id = 4;
    kafkaConnector.name = "kafka";
    kafkaConnector.brokers = "localhost:9092";
  }

  std::vector<const servicelib::config::ServiceConfig*> GetServices()
      const override {
    return {};
  }
  std::vector<servicelib::config::StreamConfigRef> GetStreams() const override {
    return {};
  }
  std::vector<servicelib::config::DataConnectorConfigRef> GetDataConnectors()
      const override {
    return {kafkaConnector};
  }
  std::vector<servicelib::config::EndpointConfigRef> GetEndpoints()
      const override {
    return {kafkaEndpoint};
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

  servicelib::config::KafkaEndpointConfig kafkaEndpoint;
  servicelib::config::KafkaDataConnectorConfig kafkaConnector;
};

class TestEnvironment final : public servicelib::IRuntimeEnvironment {
 public:
  TestEnvironment() : runtimeConfig_(config_) {
    service_.name = "endpoint-test";
  }
  servicelib::pool::ITaskPool* getTaskPool(const std::string&) override {
    return nullptr;
  }
  servicelib::pool::IPriorityTaskPool* getPriorityTaskPool(
      const std::string&) override {
    return nullptr;
  }
  std::shared_ptr<const servicelib::config::RuntimeConfig>
  getRuntimeConfigSnapshot() const override {
    return std::make_shared<const servicelib::config::RuntimeConfig>(
        runtimeConfig_);
  }
  std::shared_ptr<const servicelib::config::ServiceConfig>
  getServiceConfigSnapshot() const override {
    return std::make_shared<const servicelib::config::ServiceConfig>(service_);
  }
  servicelib::log::Logger& getLogger() override { return log_; }
  servicelib::metrics::Metrics& getMetrics() override { return metrics_; }
  servicelib::tracing::Tracing* getTracing() override { return tracingEngine; }
  servicelib::tracing::Tracing* tracingEngine{};
  TestConfig& config() noexcept { return config_; }

 private:
  TestConfig config_;
  servicelib::config::RuntimeConfig runtimeConfig_;
  servicelib::config::ServiceConfig service_;
  servicelib::testlog::TestLog log_;
  servicelib::testmetrics::TestMetrics metrics_;
};

class FakeKafkaProducer final
    : public servicelib::datasink::kafka::ProducerClient {
 public:
  void start(const servicelib::config::KafkaDataConnectorConfig&) override {
    ++startCount;
  }
  void stop() noexcept override { ++stopCount; }
  [[nodiscard]] std::optional<std::uint32_t> partitionCount(
      const std::string&) const override {
    return actualPartitionCount;
  }
  servicelib::datasink::kafka::DeliveryResult send(
      std::string topic, std::string key, std::string value,
      std::optional<std::uint32_t> partition) override {
    observed = topic + ":" + key + ":" + value;
    return {partition, 17, {}};
  }
  servicelib::datasink::kafka::DeliveryResult sendWithHeaders(
      std::string topic, std::string key, std::string value,
      std::optional<std::uint32_t> partition,
      const servicelib::detail::KafkaHeaders& headers) override {
    observedHeaders = headers;
    return send(std::move(topic), std::move(key), std::move(value), partition);
  }
  std::optional<std::uint32_t> actualPartitionCount;
  std::string observed;
  servicelib::detail::KafkaHeaders observedHeaders;
  int startCount{};
  int stopCount{};
};

struct KafkaSinkHandler final {
  using State = int;
  std::uint32_t expectedPartitionCount{4};
  boost::asio::awaitable<std::string> getStreamId(servicelib::MessageContext, const std::string&) {
    co_return "kafka-sid";
  }
  boost::asio::awaitable<servicelib::BeginResult<State>> beginRequest(
      servicelib::MessageContext context, auto&) {
    co_return servicelib::BeginResult<State>{std::move(context), 0};
  }
  std::optional<std::uint32_t> partition(const std::string&,
                                         std::uint32_t partitionCount) {
    EXPECT_EQ(partitionCount, expectedPartitionCount);
    return partitionCount - 1;
  }
  boost::asio::awaitable<void> consumeMessage(servicelib::MessageContext, auto&, State&,
                      const std::string& value, auto& message) {
    message.key = "key";
    message.value = value;
    const auto delivery = co_await message.sendSync();
    if (delivery.error) std::rethrow_exception(delivery.error);
    co_await message.out(static_cast<int>(*delivery.offset));
  
    co_return;
  }
  boost::asio::awaitable<void> endRequest(servicelib::MessageContext, auto&, std::exception_ptr error,
                  State&) {
    EXPECT_FALSE(error);
  
    co_return;
  }
};

class KafkaPropagationSpan final : public servicelib::tracing::Span {
 public:
  explicit KafkaPropagationSpan(servicelib::tracing::SpanContext context)
      : context_(std::move(context)) {}
  void end() override { ended = true; }
  void setAttributes(servicelib::tracing::AttributeView) override {}
  void recordError(std::string_view) override {}
  void setStatus(servicelib::tracing::StatusCode, std::string_view) override {}
  void addEvent(std::string_view, servicelib::tracing::AttributeView) override {}
  servicelib::tracing::SpanContext spanContext() const override { return context_; }
  bool ended{};

 private:
  servicelib::tracing::SpanContext context_;
};

class KafkaPropagationTracer final : public servicelib::tracing::Tracer {
 public:
  std::shared_ptr<servicelib::tracing::Span> start(
      std::string_view, servicelib::tracing::AttributeView) const override {
    return {};
  }
  servicelib::tracing::SpanContext currentSpanContext() const override { return {}; }
  std::shared_ptr<servicelib::tracing::Span> startChildOf(
      std::string_view name, const servicelib::tracing::SpanContext& parent,
      servicelib::tracing::AttributeView) const override {
    parentContext = parent;
    operation = name;
    // Leave baggage/tracestate empty to exercise inheritance from the parent.
    span = std::make_shared<KafkaPropagationSpan>(servicelib::tracing::SpanContext{
        parent.traceId, "fedcba9876543210", parent.isValid(), {}, {}});
    return span;
  }
  std::shared_ptr<servicelib::tracing::Span> startDetachedChildOf(
      std::string_view name, const servicelib::tracing::SpanContext& parent,
      servicelib::tracing::AttributeView attributes) const override {
    return startChildOf(name, parent, attributes);
  }
  mutable servicelib::tracing::SpanContext parentContext;
  mutable std::string operation;
  mutable std::shared_ptr<KafkaPropagationSpan> span;
};

class KafkaPropagationTracing final : public servicelib::tracing::Tracing {
 public:
  std::shared_ptr<servicelib::tracing::Tracer> tracer(std::string_view) const override {
    return recorder;
  }
  std::shared_ptr<KafkaPropagationTracer> recorder =
      std::make_shared<KafkaPropagationTracer>();
};

TEST(KafkaDataSink, SendsThroughAdapterAndCollectsDeliveryResult) {
  test_async::AsioRuntime runtime;
  KafkaPropagationTracing tracing;
  TestEnvironment environment;
  environment.tracingEngine = &tracing;
  FakeKafkaProducer producer;
  producer.actualPartitionCount = 6;
  int result = 0;
  TestSinkEndpointStream<std::string, int> stream{
      environment, 3,
      [&](servicelib::MessageContext, servicelib::Payload<int> value) -> boost::asio::awaitable<void> {
        result = value.get();
       co_return; }};
  servicelib::datasink::kafka::Endpoint<std::string, int, KafkaSinkHandler>
      endpoint{stream, producer, KafkaSinkHandler{6}};
  runKafka(endpoint.start(servicelib::Context{}));
  servicelib::tracing::SpanContext trace{
      "0123456789abcdef0123456789abcdef", "0123456789abcdef", true,
      "vendor=value", "tenant=test"};
  runKafka(endpoint.consume(servicelib::MessageContext{}
                       .withStreamId("incoming-stream")
                       .withSampling(true)
                       .withTrace(std::move(trace)),
                   servicelib::Payload<std::string>::make("payload")));
  EXPECT_EQ(producer.observed, "events:key:payload");
  ASSERT_TRUE(tracing.recorder->span);
  EXPECT_TRUE(tracing.recorder->span->ended);
  EXPECT_EQ(tracing.recorder->operation, "kafka.output");
  EXPECT_EQ(tracing.recorder->parentContext.traceId,
            "0123456789abcdef0123456789abcdef");
  EXPECT_EQ(tracing.recorder->parentContext.spanId, "0123456789abcdef");
  ASSERT_EQ(producer.observedHeaders.size(), 5U);
  for (const auto* name : {"x-stream-id", "traceparent", "tracestate", "baggage", "x-trace"}) {
    ASSERT_TRUE(producer.observedHeaders.contains(name)) << name;
  }
  EXPECT_EQ(producer.observedHeaders.at("x-stream-id"), "kafka-sid");
  EXPECT_EQ(producer.observedHeaders.at("traceparent"),
            "00-0123456789abcdef0123456789abcdef-fedcba9876543210-01");
  EXPECT_EQ(producer.observedHeaders.at("tracestate"), "vendor=value");
  EXPECT_EQ(producer.observedHeaders.at("baggage"), "tenant=test");
  EXPECT_EQ(producer.observedHeaders.at("x-trace"), "1");
  EXPECT_EQ(result, 17);
  runKafka(endpoint.stop(servicelib::Context{}));
  EXPECT_EQ(producer.startCount, 1);
  EXPECT_EQ(producer.stopCount, 1);
}

TEST(KafkaDataSink, OmitsTracingHeadersWhenTracingIsDisabled) {
  test_async::AsioRuntime runtime;
  TestEnvironment environment;
  FakeKafkaProducer producer;
  producer.actualPartitionCount = 6;
  int result = 0;
  TestSinkEndpointStream<std::string, int> stream{
      environment, 3,
      [&](servicelib::MessageContext, servicelib::Payload<int> value) -> boost::asio::awaitable<void> {
        result = value.get();
       co_return; }};
  servicelib::datasink::kafka::Endpoint<std::string, int, KafkaSinkHandler>
      endpoint{stream, producer, KafkaSinkHandler{6}};
  runKafka(endpoint.start(servicelib::Context{}));
  runKafka(endpoint.consume(servicelib::MessageContext{}
                       .withStreamId("incoming-stream")
                       .withSampling(true)
                       .withTrace({"0123456789abcdef0123456789abcdef",
                                   "0123456789abcdef", true,
                                   "vendor=value", "tenant=test"}),
                   servicelib::Payload<std::string>::make("payload")));
  const servicelib::detail::KafkaHeaders expected{{"x-stream-id", "kafka-sid"}};
  EXPECT_EQ(producer.observedHeaders, expected);
  EXPECT_EQ(producer.observed, "events:key:payload");
  EXPECT_EQ(result, 17);
  runKafka(endpoint.stop(servicelib::Context{}));
}

TEST(KafkaContext, RestoresCanonicalPropagationHeaders) {
  test_async::AsioRuntime runtime;
  const servicelib::detail::KafkaHeaders headers{
      {"x-stream-id", "stream-42"},
      {"traceparent",
       "00-0123456789abcdef0123456789abcdef-0123456789abcdef-00"},
      {"tracestate", "vendor=value"},
      {"baggage", "tenant=test"}};
  const auto context = servicelib::detail::ContextFromKafkaHeaders(servicelib::MessageContext{}, headers);
  EXPECT_EQ(context.streamId(), "stream-42");
  EXPECT_FALSE(context.samplingEnabled());
  ASSERT_TRUE(context.trace().isValid());
  EXPECT_EQ(context.trace().traceId, "0123456789abcdef0123456789abcdef");
  EXPECT_EQ(context.trace().spanId, "0123456789abcdef");
  EXPECT_EQ(context.trace().traceState, "vendor=value");
  EXPECT_EQ(context.trace().baggage, "tenant=test");
}

TEST(KafkaDataSink, DisabledEndpointDoesNotStartProducer) {
  test_async::AsioRuntime runtime;
  TestEnvironment environment;
  environment.config().kafkaEndpoint.enabled = false;
  FakeKafkaProducer producer;
  TestSinkEndpointStream<std::string, int> stream{
      environment, 3,
      [](servicelib::MessageContext, servicelib::Payload<int>) -> boost::asio::awaitable<void> { co_return; }};
  servicelib::datasink::kafka::Endpoint<std::string, int, KafkaSinkHandler>
      endpoint{stream, producer, KafkaSinkHandler{4}};

  runKafka(endpoint.start(servicelib::Context{}));
  runKafka(endpoint.consume(servicelib::MessageContext{},
                   servicelib::Payload<std::string>::make("payload")));
  runKafka(endpoint.stop(servicelib::Context{}));

  EXPECT_EQ(producer.startCount, 0);
  EXPECT_EQ(producer.stopCount, 0);
  EXPECT_TRUE(producer.observed.empty());
}

struct SkippingKafkaSinkHandler final {
  using State = int;
  bool* partitionCalled;
  boost::asio::awaitable<std::string> getStreamId(servicelib::MessageContext, const std::string&) {
    co_return "skip-kafka-sid";
  }
  boost::asio::awaitable<servicelib::BeginResult<State>> beginRequest(
      servicelib::MessageContext context, auto&) {
    co_return servicelib::BeginResult<State>{std::move(context), 0};
  }
  std::optional<std::uint32_t> partition(const std::string&,
                                         std::uint32_t) {
    *partitionCalled = true;
    return 0;
  }
  boost::asio::awaitable<void> consumeMessage(servicelib::MessageContext, auto&, State&,
                      const std::string&, auto& message) {
    co_await message.skip(42);
  
    co_return;
  }
  boost::asio::awaitable<void> endRequest(servicelib::MessageContext, auto&, std::exception_ptr error,
                  State&) {
    EXPECT_FALSE(error);
  
    co_return;
  }
};

TEST(KafkaDataSink, DoesNotSelectPartitionForSkippedMessage) {
  test_async::AsioRuntime runtime;
  TestEnvironment environment;
  FakeKafkaProducer producer;
  bool partitionCalled = false;
  int result = 0;
  TestSinkEndpointStream<std::string, int> stream{
      environment, 3,
      [&](servicelib::MessageContext, servicelib::Payload<int> value) -> boost::asio::awaitable<void> {
        result = value.get();
       co_return; }};
  servicelib::datasink::kafka::Endpoint<std::string, int,
                                        SkippingKafkaSinkHandler>
      endpoint{stream, producer, SkippingKafkaSinkHandler{&partitionCalled}};
  runKafka(endpoint.start(servicelib::Context{}));
  runKafka(endpoint.consume(servicelib::MessageContext{},
                   servicelib::Payload<std::string>::make("payload")));
  EXPECT_FALSE(partitionCalled);
  EXPECT_EQ(result, 42);
  EXPECT_TRUE(producer.observed.empty());
  runKafka(endpoint.stop(servicelib::Context{}));
}

struct ThrowingPartitionKafkaSinkHandler final {
  using State = int;
  boost::asio::awaitable<std::string> getStreamId(servicelib::MessageContext, const std::string&) {
    co_return "partition-error-kafka-sid";
  }
  boost::asio::awaitable<servicelib::BeginResult<State>> beginRequest(
      servicelib::MessageContext context, auto&) {
    co_return servicelib::BeginResult<State>{std::move(context), 0};
  }
  std::optional<std::uint32_t> partition(const std::string&,
                                         std::uint32_t) {
    throw std::runtime_error("partition failed");
  }
  boost::asio::awaitable<void> consumeMessage(servicelib::MessageContext, auto&, State&,
                      const std::string& value, auto& message) {
    message.key = "key";
    message.value = value;
    const auto delivery = co_await message.sendSync();
    co_await message.out(delivery.error ? 43 : -1);
  
    co_return;
  }
  boost::asio::awaitable<void> endRequest(servicelib::MessageContext, auto&, std::exception_ptr error,
                  State&) {
    EXPECT_FALSE(error);
  
    co_return;
  }
};

TEST(KafkaDataSink, PassesPartitionFailureAsDeliveryError) {
  test_async::AsioRuntime runtime;
  TestEnvironment environment;
  FakeKafkaProducer producer;
  int result = 0;
  TestSinkEndpointStream<std::string, int> stream{
      environment, 3,
      [&](servicelib::MessageContext, servicelib::Payload<int> value) -> boost::asio::awaitable<void> {
        result = value.get();
       co_return; }};
  servicelib::datasink::kafka::Endpoint<std::string, int,
                                        ThrowingPartitionKafkaSinkHandler>
      endpoint{stream, producer, ThrowingPartitionKafkaSinkHandler{}};
  runKafka(endpoint.start(servicelib::Context{}));
  runKafka(endpoint.consume(servicelib::MessageContext{},
                   servicelib::Payload<std::string>::make("payload")));
  EXPECT_EQ(result, 43);
  EXPECT_TRUE(producer.observed.empty());
  runKafka(endpoint.stop(servicelib::Context{}));
}

struct AsyncKafkaSinkHandler final {
  using State = int;
  std::thread::id callerThread;
  std::atomic<bool>* callbackOnAsio;
  boost::asio::awaitable<std::string> getStreamId(servicelib::MessageContext, const std::string&) {
    co_return "async-kafka-sid";
  }
  boost::asio::awaitable<servicelib::BeginResult<State>> beginRequest(
      servicelib::MessageContext context, auto&) {
    co_return servicelib::BeginResult<State>{std::move(context), 0};
  }
  boost::asio::awaitable<void> consumeMessage(servicelib::MessageContext, auto&, State&,
                      const std::string& value, auto& message) {
    message.key = "async-key";
    message.value = value;
    message.send([this](const servicelib::datasink::kafka::DeliveryResult& result) -> boost::asio::awaitable<int> {
      callbackOnAsio->store(std::this_thread::get_id() != callerThread,
                            std::memory_order_release);
      co_return static_cast<int>(result.offset.value_or(-1));
    });
  
    co_return;
  }
  boost::asio::awaitable<void> endRequest(servicelib::MessageContext, auto&, std::exception_ptr error,
                  State&) {
    EXPECT_FALSE(error);
  
    co_return;
  }
};

TEST(KafkaDataSink, MarshalsAsyncDeliveryThroughAsioExecutor) {
  test_async::AsioRuntime runtime;
  TestEnvironment environment;
  FakeKafkaProducer producer;
  test_async::Event delivered;
  std::atomic<bool> callbackOnAsio{false};
  const auto callerThread = std::this_thread::get_id();
  TestSinkEndpointStream<std::string, int> stream{
      environment, 3,
      [&](servicelib::MessageContext, servicelib::Payload<int> value) -> boost::asio::awaitable<void> {
        EXPECT_EQ(value.get(), 17);
        delivered.Send();
       co_return; }};
  servicelib::datasink::kafka::Endpoint<std::string, int,
                                        AsyncKafkaSinkHandler>
      endpoint{stream, producer,
               AsyncKafkaSinkHandler{callerThread, &callbackOnAsio}};
  runKafka(endpoint.start(servicelib::Context{}));
  runKafka(endpoint.consume(servicelib::MessageContext{},
                   servicelib::Payload<std::string>::make("payload")));
  ASSERT_TRUE(delivered.WaitForEvent());
  runKafka(endpoint.stop(servicelib::Context{}));
  EXPECT_TRUE(callbackOnAsio.load(std::memory_order_acquire));
}

class StopAwareKafkaProducer final
    : public servicelib::datasink::kafka::ProducerClient {
 public:
  void start(const servicelib::config::KafkaDataConnectorConfig&) override {}

  void requestStop() noexcept override { stopRequested.Send(); }

  servicelib::datasink::kafka::DeliveryResult send(
      std::string, std::string, std::string,
      std::optional<std::uint32_t> partition) override {
    sendEntered.Send();
    if (!stopRequested.WaitForEvent()) {
      return {partition, std::nullopt,
              std::make_exception_ptr(
                  std::runtime_error("requestStop was not called"))};
    }
    return {partition, 17, {}};
  }

  test_async::Event sendEntered;
  test_async::Event stopRequested;
};

TEST(KafkaDataSink, RequestsProducerStopBeforeJoiningDeliveryTasks) {
  test_async::AsioRuntime runtime;
  TestEnvironment environment;
  StopAwareKafkaProducer producer;
  std::atomic<bool> callbackOnAsio{false};
  TestSinkEndpointStream<std::string, int> stream{environment, 3};
  servicelib::datasink::kafka::Endpoint<std::string, int,
                                        AsyncKafkaSinkHandler>
      endpoint{stream, producer,
               AsyncKafkaSinkHandler{std::this_thread::get_id(),
                                     &callbackOnAsio}};
  runKafka(endpoint.start(servicelib::Context{}));
  runKafka(endpoint.consume(servicelib::MessageContext{},
                   servicelib::Payload<std::string>::make("payload")));
  ASSERT_TRUE(producer.sendEntered.WaitForEvent());
  runKafka(endpoint.stop(servicelib::Context{}));
}

class HeldCleanupKafkaProducer final
    : public servicelib::datasink::kafka::ProducerClient {
 public:
  void stop() noexcept override {
    ++stopCount;
    cleanupEntered.Send();
    releasedBeforeCompletion = releaseCleanup.WaitForEvent();
    cleanupFinished.store(true);
  }
  servicelib::datasink::kafka::DeliveryResult send(
      std::string, std::string, std::string,
      std::optional<std::uint32_t> partition) override {
    ++sendCount;
    return {partition, 17, {}};
  }
  test_async::Event cleanupEntered, releaseCleanup;
  std::atomic<int> stopCount{0}, sendCount{0};
  std::atomic<bool> cleanupFinished{false}, releasedBeforeCompletion{false};
};

TEST(KafkaDataSink, NativeCleanupRetainsOwnershipAndReportsStopOverrun) {
  using namespace std::chrono_literals;
  // Deadline during cleanup, cancellation during cleanup, already expired,
  // and a live-context control. No broker timing is needed to hold this boundary.
  for (int mode = 0; mode < 4; ++mode) {
    SCOPED_TRACE(mode);
    test_async::AsioRuntime runtime;
    TestEnvironment environment;
    HeldCleanupKafkaProducer producer;
    TestSinkEndpointStream<std::string, int> stream{environment, 3};
    servicelib::datasink::kafka::Endpoint<std::string, int, KafkaSinkHandler>
        endpoint{stream, producer, KafkaSinkHandler{}};
    runKafka(endpoint.start(servicelib::Context{}));
    std::stop_source cancellation;
    auto owner = servicelib::Context{}.withStopToken(cancellation.get_token());
    if (mode == 0) owner = owner.bounded(100ms);
    if (mode == 2) owner = owner.withDeadline(std::chrono::steady_clock::now() - 1ms);
    auto stopped = boost::asio::co_spawn(
        servicelib::detail::ParallelExecutorRegistry::Get(), endpoint.stop(owner),
        boost::asio::use_future);
    EXPECT_TRUE(producer.cleanupEntered.WaitForEvent());
    if (mode == 0) std::this_thread::sleep_until(*owner.deadline() + 5ms);
    if (mode == 1) cancellation.request_stop();
    EXPECT_EQ(stopped.wait_for(20ms), std::future_status::timeout);
    EXPECT_FALSE(producer.cleanupFinished.load());
    // Shutdown has closed admission, even while native cleanup is unfinished.
    runKafka(endpoint.consume(servicelib::MessageContext{},
        servicelib::Payload<std::string>::make("after-stop")));
    EXPECT_EQ(producer.sendCount.load(), 0);
    producer.releaseCleanup.Send();
    if (mode == 3) {
      EXPECT_NO_THROW(stopped.get());
    } else {
      try {
        stopped.get();
        ADD_FAILURE() << "expired/cancelled shutdown silently succeeded";
      } catch (const std::runtime_error& error) {
        EXPECT_STREQ(error.what(), "Kafka producer shutdown context cancelled or expired");
      }
    }
    EXPECT_TRUE(producer.cleanupFinished.load());
    EXPECT_TRUE(producer.releasedBeforeCompletion.load());
    EXPECT_EQ(producer.stopCount.load(), 1);
    // Completion is remembered before reporting the overrun: a live retry
    // succeeds without repeating native destruction or reopening admission.
    EXPECT_NO_THROW(runKafka(endpoint.stop(servicelib::Context{}.bounded(1s))));
    EXPECT_EQ(producer.stopCount.load(), 1);
  }
}

class FailingKafkaProducer final
    : public servicelib::datasink::kafka::ProducerClient {
 public:
  servicelib::datasink::kafka::DeliveryResult send(
      std::string, std::string, std::string,
      std::optional<std::uint32_t> partition) override {
    return {partition, std::nullopt,
            std::make_exception_ptr(
                std::runtime_error("Kafka delivery: broker unavailable"))};
  }
};

struct FailingKafkaSinkHandler final {
  using State = int;
  bool* endedWithError;
  boost::asio::awaitable<std::string> getStreamId(servicelib::MessageContext, const std::string&) {
    co_return "failed-kafka-sid";
  }
  boost::asio::awaitable<servicelib::BeginResult<State>> beginRequest(
      servicelib::MessageContext context, auto&) {
    co_return servicelib::BeginResult<State>{std::move(context), 0};
  }
  boost::asio::awaitable<void> consumeMessage(servicelib::MessageContext, auto&, State&,
                      const std::string& value, auto& message) {
    message.key = "failed-key";
    message.value = value;
    const auto delivery = co_await message.sendSync();
    if (delivery.error) std::rethrow_exception(delivery.error);
  
    co_return;
  }
  boost::asio::awaitable<void> endRequest(servicelib::MessageContext, auto&, std::exception_ptr error,
                  State&) {
    *endedWithError = static_cast<bool>(error);
  
    co_return;
  }
};

TEST(KafkaDataSink, MapsDeliveryFailureToErrorOutputAndEndRequest) {
  test_async::AsioRuntime runtime;
  TestEnvironment environment;
  FailingKafkaProducer producer;
  bool endedWithError = false;
  std::exception_ptr observed;
  TestSinkEndpointStream<std::string, int> stream{
      environment, 3, {},
      [&](servicelib::MessageContext,
          servicelib::Payload<std::exception_ptr> error) -> boost::asio::awaitable<void> {
        observed = error.get();
       co_return; }};
  servicelib::datasink::kafka::Endpoint<std::string, int,
                                        FailingKafkaSinkHandler>
      endpoint{stream, producer, FailingKafkaSinkHandler{&endedWithError}};
  runKafka(endpoint.start(servicelib::Context{}));
  runKafka(endpoint.consume(servicelib::MessageContext{},
                   servicelib::Payload<std::string>::make("payload")));
  ASSERT_TRUE(observed);
  EXPECT_TRUE(endedWithError);
  try {
    std::rethrow_exception(observed);
  } catch (const std::runtime_error& error) {
    EXPECT_STREQ(error.what(), "Kafka delivery: broker unavailable");
  }
}

struct AsyncFailingKafkaSinkHandler final {
  using State = int;
  boost::asio::awaitable<std::string> getStreamId(servicelib::MessageContext, const std::string&) {
    co_return "async-failed-kafka-sid";
  }
  boost::asio::awaitable<servicelib::BeginResult<State>> beginRequest(
      servicelib::MessageContext context, auto&) {
    co_return servicelib::BeginResult<State>{std::move(context), 0};
  }
  boost::asio::awaitable<void> consumeMessage(servicelib::MessageContext, auto&, State&,
                      const std::string&, auto& message) {
    message.send([](const auto& delivery) -> boost::asio::awaitable<int> {
      co_return delivery.error ? 41 : 0;
    });
  
    co_return;
  }
  boost::asio::awaitable<void> endRequest(servicelib::MessageContext, auto&, std::exception_ptr error,
                  State&) {
    EXPECT_FALSE(error);
  
    co_return;
  }
};

TEST(KafkaDataSink, PassesAsyncDeliveryFailureToCallback) {
  test_async::AsioRuntime runtime;
  TestEnvironment environment;
  FailingKafkaProducer producer;
  test_async::Event delivered;
  int observed = 0;
  TestSinkEndpointStream<std::string, int> stream{
      environment, 3,
      [&](servicelib::MessageContext, servicelib::Payload<int> result) -> boost::asio::awaitable<void> {
        observed = result.get();
        delivered.Send();
       co_return; },
      [&](servicelib::MessageContext,
          servicelib::Payload<std::exception_ptr>) -> boost::asio::awaitable<void> { ADD_FAILURE(); co_return;  co_return; }};
  servicelib::datasink::kafka::Endpoint<
      std::string, int, AsyncFailingKafkaSinkHandler>
      endpoint{stream, producer, AsyncFailingKafkaSinkHandler{}};
  runKafka(endpoint.start(servicelib::Context{}));
  runKafka(endpoint.consume(servicelib::MessageContext{},
                   servicelib::Payload<std::string>::make("payload")));
  ASSERT_TRUE(delivered.WaitForEvent());
  runKafka(endpoint.stop(servicelib::Context{}));
  EXPECT_EQ(observed, 41);
}

class FakeKafkaConsumer final
    : public servicelib::datasource::kafka::ConsumerClient {
 public:
  void start(servicelib::Context, servicelib::datasource::kafka::RestoreCheckpoint restore, Callback callback, ErrorCallback) override {
    (void)restore();
    callback(servicelib::datasource::kafka::ConsumerMessage{
        "key", "payload", "events", 2, 9, [this]() -> boost::asio::awaitable<void> { committed = true; co_return; }, {}, headers});
  }
  void stop() noexcept override {}
  std::atomic<bool> committed{false};
  servicelib::detail::KafkaHeaders headers;
};

TEST(KafkaDataSource, ExposesCommitAndMarkMessageOperations) {
  test_async::AsioRuntime runtime;
  bool committed = false;
  bool marked = false;
  std::string metadata;
  servicelib::datasource::kafka::ConsumerMessage message{
      "key", "payload", "events", 2, 9,
      [&]() -> boost::asio::awaitable<void> { committed = true; co_return; },
      [&](std::string value) {
        marked = true;
        metadata = std::move(value);
      }};

  runKafka(message.commit());
  message.markMessage("processed");

  EXPECT_TRUE(committed);
  EXPECT_TRUE(marked);
  EXPECT_EQ(metadata, "processed");
}

struct KafkaSourceHandler final {
  servicelib::IServiceEnvironment& expectedEnvironment;
  servicelib::StreamBase& expectedInput;
  std::atomic<unsigned>& callbacks;
  void check(auto& stream, unsigned callback) const {
    EXPECT_EQ(&stream.stream(), &expectedInput);
    EXPECT_EQ(&stream.environment(), &expectedEnvironment);
    EXPECT_EQ(&stream.logger(), &expectedEnvironment.getLogger());
    callbacks.fetch_or(callback);
  }
  boost::asio::awaitable<void> onError(servicelib::MessageContext context, auto& stream, std::exception_ptr error) {
    co_await stream.collectError(std::move(context), std::move(error));
  }

  using State = int;
  test_async::Event* done;
  std::string* observed;
  std::optional<servicelib::datasource::kafka::CheckpointOffsets> restoreCheckpoint(
      servicelib::MessageContext, auto& stream) {
    check(stream, 2U);
    return std::nullopt;
  }
  int concurrency(auto& stream) { check(stream, 1U); return 1; }
  boost::asio::awaitable<servicelib::BeginResult<State>> beginRequest(
      servicelib::MessageContext context, auto& stream) {
    check(stream, 4U);
    co_return servicelib::BeginResult<State>{std::move(context), 0};
  }
  boost::asio::awaitable<void> consumeMessage(
      servicelib::MessageContext, auto& stream, State&,
      const servicelib::datasource::kafka::ConsumerMessage& message,
      auto result) {
    check(stream, 8U);
    *observed = message.topic() + ":" + message.key() + ":" + message.value();
    co_await message.commit();
    result.done();
  
    co_return;
  }
  boost::asio::awaitable<std::string> getMessageId(servicelib::MessageContext, auto&, State&,
                           const int&) {
    co_return "result";
  }
  boost::asio::awaitable<void> endRequest(servicelib::MessageContext, auto& stream, std::exception_ptr error,
                  State&) {
    check(stream, 16U);
    EXPECT_FALSE(error);
    done->Send();
  
    co_return;
  }
};

template <typename T, typename R>
class TestKafkaInput final : public TestSourceStreamBase {
 public:
  using ResultConsumer =
      std::function<boost::asio::awaitable<void>(servicelib::MessageContext, servicelib::Payload<R>)>;

  explicit TestKafkaInput(bool has_result) : has_result_(has_result) {}

  int getEndpointId() const noexcept { return 3; }
  std::size_t getConfigId() const noexcept { return 0; }
  const void* getResultStream() const noexcept {
    return has_result_ ? this : nullptr;
  }
  void setResultConsumer(ResultConsumer consumer) {
    result_consumer_ = std::move(consumer);
  }
  boost::asio::awaitable<void> consume(servicelib::MessageContext, servicelib::Payload<T>) {
    co_return;
  }
  boost::asio::awaitable<void> consumeError(servicelib::MessageContext context,
                    servicelib::Payload<std::exception_ptr> error) {
    if (errorObserver) errorObserver(std::move(context), error.get());
    co_return;
  }
  std::function<void(servicelib::MessageContext, std::exception_ptr)> errorObserver;

 private:
  bool has_result_;
  ResultConsumer result_consumer_;
};

TEST(KafkaDataSource, CopiesRecordAndExposesCommit) {
  test_async::AsioRuntime runtime;
  TestEnvironment environment;
  FakeKafkaConsumer consumer;
  test_async::Event done;
  std::string observed;
  TestKafkaInput<std::string, int> input{false};
  std::atomic<unsigned> callbacks{0};
  auto endpoint = servicelib::datasource::kafka::Endpoint<
      std::string, int, KafkaSourceHandler>::make(
      environment, input, consumer,
      KafkaSourceHandler{environment, input, callbacks, &done, &observed});
  runKafka(endpoint->start(servicelib::Context{}));
  ASSERT_TRUE(done.WaitForEvent());
  runKafka(endpoint->stop(servicelib::Context{}));
  EXPECT_EQ(observed, "events:key:payload");
  EXPECT_EQ(static_cast<servicelib::testmetrics::TestMetrics&>(environment.getMetrics()).counter("broker_endpoint.source_observations_total", {{"protocol", "kafka"}, {"connector", "kafka"}, {"endpoint", "kafka-messages"}, {"observation", "received"}}).count(), 1);
  EXPECT_TRUE(consumer.committed.load());
  EXPECT_EQ(callbacks.load(), 31U);
}

class ReportingKafkaConsumer final
    : public servicelib::datasource::kafka::ConsumerClient {
 public:
  explicit ReportingKafkaConsumer(bool terminal) : terminal_(terminal) {}
  void start(servicelib::Context, servicelib::datasource::kafka::RestoreCheckpoint, Callback, ErrorCallback onError) override {
    if (terminal_) throw std::runtime_error("transport failed before message");
    onError(std::make_exception_ptr(std::runtime_error("transport failed before message")));
    returned.store(true);
  }
  void stop() noexcept override {}
  std::atomic<bool> returned{false};
 private:
  bool terminal_;
};

struct ErrorOnlyKafkaHandler final {
  using State = int;
  std::atomic<int>* messageCalls;
  std::optional<servicelib::datasource::kafka::CheckpointOffsets> restoreCheckpoint(
      servicelib::MessageContext, auto&) { return std::nullopt; }
  int concurrency(auto&) { return 1; }
  boost::asio::awaitable<void> onError(
      servicelib::MessageContext context, auto& stream, std::exception_ptr error) {
    co_await stream.collectError(std::move(context), std::move(error));
  }
  boost::asio::awaitable<servicelib::BeginResult<State>> beginRequest(
      servicelib::MessageContext context, auto&) {
    ++*messageCalls;
    co_return servicelib::BeginResult<State>{std::move(context), 0};
  }
  boost::asio::awaitable<void> consumeMessage(
      servicelib::MessageContext, auto&, State&,
      const servicelib::datasource::kafka::ConsumerMessage&, auto) {
    ++*messageCalls;
    co_return;
  }
  boost::asio::awaitable<std::string> getMessageId(
      servicelib::MessageContext, auto&, State&, const int&) {
    ++*messageCalls;
    co_return std::string{};
  }
  boost::asio::awaitable<void> endRequest(
      servicelib::MessageContext, auto&, std::exception_ptr, State&) {
    ++*messageCalls;
    co_return;
  }
};

TEST(KafkaDataSource, ReportsTransportErrorWithoutCreatingMessageState) {
  test_async::AsioRuntime runtime;
  for (const bool terminal : {false, true}) {
    SCOPED_TRACE(terminal);
    TestEnvironment environment;
    ReportingKafkaConsumer consumer{terminal};
    TestKafkaInput<std::string, int> input{false};
    test_async::Event reported;
    std::atomic<int> messageCalls{0};
    std::atomic<int> errorCalls{0};
    std::stop_source cancellation;
    const auto owner = servicelib::Context{}.withStopToken(cancellation.get_token());
    input.errorObserver = [&](servicelib::MessageContext context, std::exception_ptr error) {
      EXPECT_EQ(context.stopToken(), cancellation.get_token());
      EXPECT_FALSE(context.cancelled());
      try {
        std::rethrow_exception(error);
      } catch (const std::runtime_error& failure) {
        EXPECT_EQ(std::string{failure.what()}, "transport failed before message");
      }
      ++errorCalls;
      reported.Send();
    };
    auto endpoint = servicelib::datasource::kafka::Endpoint<
        std::string, int, ErrorOnlyKafkaHandler>::make(
        environment, input, consumer, ErrorOnlyKafkaHandler{&messageCalls});
    runKafka(endpoint->start(owner));
    EXPECT_TRUE(reported.WaitForEvent());
    runKafka(endpoint->stop(owner));
    EXPECT_EQ(errorCalls.load(), 1);
    EXPECT_EQ(messageCalls.load(), 0);
    EXPECT_EQ(consumer.returned.load(), !terminal);
  }
}

class CorrelatedKafkaInput final : public TestSourceStreamBase {
 public:
  int getEndpointId() const noexcept { return 3; }
  std::size_t getConfigId() const noexcept { return 0; }
  const CorrelatedKafkaInput* getResultStream() const noexcept { return this; }
  void setResultConsumer(std::function<boost::asio::awaitable<void>(servicelib::MessageContext,
                                           servicelib::Payload<int>)> callback) {
    resultConsumer = std::move(callback);
  }
  boost::asio::awaitable<void> consume(servicelib::MessageContext context, servicelib::Payload<std::string>) {
    lastContext = context;
    co_await resultConsumer(std::move(context), servicelib::Payload<int>::make(1));
  
    co_return;
  }
  boost::asio::awaitable<void> consumeError(servicelib::MessageContext,
                    servicelib::Payload<std::exception_ptr>) {
    co_return;
  }
  servicelib::MessageContext lastContext;
  std::function<boost::asio::awaitable<void>(servicelib::MessageContext, servicelib::Payload<int>)>
      resultConsumer;
};

struct CorrelatedKafkaHandler final {
  servicelib::IServiceEnvironment& expectedEnvironment;
  servicelib::StreamBase& expectedInput;
  std::atomic<unsigned>& callbacks;
  void check(auto& stream, unsigned callback) const {
    EXPECT_EQ(&stream.stream(), &expectedInput);
    EXPECT_EQ(&stream.environment(), &expectedEnvironment);
    EXPECT_EQ(&stream.logger(), &expectedEnvironment.getLogger());
    callbacks.fetch_or(callback);
  }
  boost::asio::awaitable<void> onError(servicelib::MessageContext context, auto& stream, std::exception_ptr error) {
    co_await stream.collectError(std::move(context), std::move(error));
  }

  using State = int;
  test_async::Event* done;
  std::vector<std::string>* events;
  std::optional<servicelib::datasource::kafka::CheckpointOffsets> restoreCheckpoint(
      servicelib::MessageContext, auto& stream) { check(stream, 2U); return std::nullopt; }
  int concurrency(auto& stream) { check(stream, 1U); return 1; }
  boost::asio::awaitable<servicelib::BeginResult<State>> beginRequest(servicelib::MessageContext context,
                                             auto& stream) {
    check(stream, 4U);
    events->push_back("begin");
    co_return servicelib::BeginResult<State>{std::move(context), 0};
  }
  boost::asio::awaitable<void> consumeMessage(servicelib::MessageContext context, auto& stream, State&,
                      const servicelib::datasource::kafka::ConsumerMessage& message,
                      servicelib::datasource::localsource::ResultContext<
                          State, std::string, int, std::exception_ptr> result) {
    check(stream, 8U);
    // Explicit ResultContext type verifies the native callback contract.
    result.setResultCallback("result", [this, message, result, events = events, calls = 0](
        servicelib::MessageContext, auto& callbackStream, State&, const int&) mutable -> boost::asio::awaitable<bool> {
      check(callbackStream, 64U);
      events->push_back("result" + std::to_string(++calls));
      if (calls != 2) co_return false;
      co_await message.commit();
      result.done();
      co_return true;
    });
    co_await stream.collect(context, std::string{"first"});
    co_await stream.collect(std::move(context), std::string{"second"});
    events->push_back("consume");
  
    co_return;
  }
  boost::asio::awaitable<std::string> getMessageId(servicelib::MessageContext, auto& stream, State&, const int&) {
    check(stream, 32U);
    co_return "result";
  }
  boost::asio::awaitable<void> endRequest(servicelib::MessageContext, auto& stream, std::exception_ptr error,
                  State&) {
    check(stream, 16U);
    EXPECT_FALSE(error);
    events->push_back("end");
    done->Send();
  
    co_return;
  }
};

TEST(KafkaDataSource, RetainsCallbackAndRejectsResultsAfterCompletion) {
  test_async::AsioRuntime runtime;
  servicelib::testtracing::TestTracing tracing;
  TestEnvironment environment;
  environment.tracingEngine = &tracing;
  FakeKafkaConsumer consumer;
  consumer.headers = {{"x-trace", "1"}, {"traceparent",
      "00-0123456789abcdef0123456789abcdef-0123456789abcdef-01"}};
  test_async::Event done;
  std::vector<std::string> events;
  CorrelatedKafkaInput input;
  std::atomic<unsigned> callbacks{0};
  auto endpoint = servicelib::datasource::kafka::Endpoint<
      std::string, int, CorrelatedKafkaHandler>::make(
      environment, input, consumer, CorrelatedKafkaHandler{environment, input, callbacks, &done, &events});
  runKafka(endpoint->start(servicelib::Context{}));
  ASSERT_TRUE(done.WaitForEvent());
  runKafka(endpoint->stop(servicelib::Context{}));
  EXPECT_TRUE(consumer.committed.load());
  EXPECT_EQ(callbacks.load(), 127U);
  runKafka(input.resultConsumer(input.lastContext, servicelib::Payload<int>::make(3)));
  EXPECT_EQ(events, (std::vector<std::string>{
      "begin", "result1", "result2", "consume", "end"}));
  const auto spans = tracing.spans();
  ASSERT_EQ(spans.size(), 1U);
  EXPECT_EQ(spans.front().name, "kafka.input");
  std::vector<std::string> traceEvents;
  for (const auto& event : spans.front().events) traceEvents.push_back(event.name);
  EXPECT_EQ(traceEvents, (std::vector<std::string>{
      "begin_request", "result_consumed", "done_called", "result_consumed",
      "consume_message", "done_received"}));
}

struct WaitingKafkaSourceHandler final {
  boost::asio::awaitable<void> onError(servicelib::MessageContext context, auto& stream, std::exception_ptr error) {
    co_await stream.collectError(std::move(context), std::move(error));
  }

  using State = int;
  test_async::Event* entered;
  test_async::Event* ended;
  std::optional<servicelib::datasource::kafka::CheckpointOffsets> restoreCheckpoint(
      servicelib::MessageContext, auto&) { return std::nullopt; }
  int concurrency(auto&) { return 1; }
  boost::asio::awaitable<servicelib::BeginResult<State>> beginRequest(
      servicelib::MessageContext context, auto&) {
    co_return servicelib::BeginResult<State>{std::move(context), 0};
  }
  boost::asio::awaitable<void> consumeMessage(
      servicelib::MessageContext, auto&, State&,
      const servicelib::datasource::kafka::ConsumerMessage&, auto) {
    entered->Send();
  
    co_return;
  }
  boost::asio::awaitable<std::string> getMessageId(servicelib::MessageContext, auto&, State&,
                           const int&) {
    co_return "result";
  }
  boost::asio::awaitable<void> endRequest(servicelib::MessageContext, auto&, std::exception_ptr error,
                  State&) {
    EXPECT_TRUE(error);
    ended->Send();
  
    co_return;
  }
};

TEST(KafkaDataSource, StopCancelsPendingInlineMessageBeforeConsumerStop) {
  test_async::AsioRuntime runtime;
  TestEnvironment environment;
  FakeKafkaConsumer consumer;
  test_async::Event entered;
  test_async::Event ended;
  TestKafkaInput<std::string, int> input{true};
  auto endpoint = servicelib::datasource::kafka::Endpoint<
      std::string, int, WaitingKafkaSourceHandler>::make(
      environment, input, consumer,
      WaitingKafkaSourceHandler{&entered, &ended});
  runKafka(endpoint->start(servicelib::Context{}));
  ASSERT_TRUE(entered.WaitForEvent());
  runKafka(endpoint->stop(servicelib::Context{}));
  EXPECT_TRUE(ended.WaitForEvent());
}

struct DelayedKafkaSourceProbe final {
  test_async::Event entered;
  servicelib::detail::SingleUseEvent release;
  std::atomic<int> ended{0};
  std::optional<servicelib::MessageContext> messageContext;
};

class DelayedKafkaConsumer final
    : public servicelib::datasource::kafka::ConsumerClient {
 public:
  void start(servicelib::Context, servicelib::datasource::kafka::RestoreCheckpoint, Callback callback, ErrorCallback) override {
    struct Returned {
      std::atomic<bool>& flag;
      ~Returned() { flag.store(true, std::memory_order_release); }
    } returnedOnExit{returned};
    callback(servicelib::datasource::kafka::ConsumerMessage{
        "key", "delayed", "events", 0, 1});
  }
  void stop() noexcept override {
    stopCalls.fetch_add(1, std::memory_order_relaxed);
  }
  std::atomic<bool> returned{false};
  std::atomic<int> stopCalls{0};
};

struct DelayedKafkaSourceHandler final {
  boost::asio::awaitable<void> onError(servicelib::MessageContext context, auto& stream, std::exception_ptr error) {
    co_await stream.collectError(std::move(context), std::move(error));
  }

  using State = int;
  std::shared_ptr<DelayedKafkaSourceProbe> probe;
  std::shared_ptr<int> lifetime;

  std::optional<servicelib::datasource::kafka::CheckpointOffsets> restoreCheckpoint(
      servicelib::MessageContext, auto&) { return std::nullopt; }
  int concurrency(auto&) { return 1; }
  boost::asio::awaitable<servicelib::BeginResult<State>> beginRequest(
      servicelib::MessageContext context, auto&) {
    co_return servicelib::BeginResult<State>{std::move(context), 0};
  }
  boost::asio::awaitable<void> consumeMessage(
      servicelib::MessageContext context, auto&, State&,
      const servicelib::datasource::kafka::ConsumerMessage&, auto) {
    probe->messageContext = std::move(context);
    probe->entered.Send();
    // Deliberately uncooperative user code: a shutdown deadline must bound
    // the caller's wait without destroying this suspended coroutine.
    co_await probe->release.AsyncWait();
  }
  boost::asio::awaitable<std::string> getMessageId(
      servicelib::MessageContext, auto&, State&, const int&) {
    co_return "delayed";
  }
  boost::asio::awaitable<void> endRequest(
      servicelib::MessageContext, auto&, std::exception_ptr error, State&) {
    EXPECT_TRUE(error); // Shutdown cancellation is a failed request, not success.
    probe->ended.fetch_add(1, std::memory_order_release);
    co_return;
  }
};

TEST(KafkaDataSource, InterruptedShutdownRetainsHandlerAndCanBeRetried) {
  using namespace std::chrono_literals;
  for (int mode = 0; mode < 3; ++mode) {
    SCOPED_TRACE(mode);  // deadline, primary cancellation, external cancellation
    test_async::AsioRuntime runtime;
    TestEnvironment environment;
    DelayedKafkaConsumer consumer;
    TestKafkaInput<std::string, int> input{false};
    auto probe = std::make_shared<DelayedKafkaSourceProbe>();
    auto lifetime = std::make_shared<int>(1);
    const std::weak_ptr<int> weakLifetime = lifetime;
    auto endpoint = servicelib::datasource::kafka::Endpoint<
        std::string, int, DelayedKafkaSourceHandler>::make(
        environment, input, consumer,
        DelayedKafkaSourceHandler{probe, std::move(lifetime)});
    std::stop_source ownerCancellation;
    const auto owner = servicelib::Context{}
        .withStopToken(ownerCancellation.get_token()).bounded(10s);
    runKafka(endpoint->start(owner));
    const bool entered = probe->entered.WaitForEvent();
    EXPECT_TRUE(entered);
    if (entered) {
      EXPECT_EQ(probe->messageContext->deadline(), owner.deadline());
      EXPECT_EQ(probe->messageContext->stopToken(), owner.stopToken());
    }

    auto expectInterrupted = [&](servicelib::Context context) {
      auto stopped = boost::asio::co_spawn(
          servicelib::detail::ParallelExecutorRegistry::Get(),
          endpoint->stop(std::move(context)), boost::asio::use_future);
      const bool ready = stopped.wait_for(2s) == std::future_status::ready;
      EXPECT_TRUE(ready) << "shutdown ignored caller context";
      // Unblock the worker even if the assertion fails, so a regression
      // does not strand a polling thread or rely on a process timeout.
      if (!ready) probe->release.Send();
      bool interrupted = false;
      try {
        stopped.get();
      } catch (const std::runtime_error& error) {
        interrupted = true;
        EXPECT_NE(std::string{error.what()}.find("shutdown wait"), std::string::npos);
      }
      EXPECT_TRUE(interrupted) << "incomplete cleanup was reported as successful";
      return ready && interrupted;
    };

    std::stop_source shutdownCancellation;
    auto stopping = owner.bounded(25ms);
    if (mode == 1) {
      stopping = owner.withStopToken(shutdownCancellation.get_token());
      shutdownCancellation.request_stop();
    } else if (mode == 2) {
      stopping = owner.withExternalCancellation(shutdownCancellation.get_token());
      shutdownCancellation.request_stop();
    }
    if (entered && expectInterrupted(stopping)) {
      EXPECT_FALSE(consumer.returned.load(std::memory_order_acquire));
      EXPECT_EQ(probe->ended.load(std::memory_order_acquire), 0);
      EXPECT_FALSE(weakLifetime.expired());
      // Both endpoint layers must retain unfinished cleanup. A premature
      // started=false would make this second stop silently succeed.
      expectInterrupted(owner.bounded(25ms));
    }
    probe->release.Send();
    EXPECT_NO_THROW(runKafka(endpoint->stop(owner.bounded(2s))));
    EXPECT_TRUE(consumer.returned.load(std::memory_order_acquire));
    EXPECT_EQ(probe->ended.load(std::memory_order_acquire), 1);
    EXPECT_GE(consumer.stopCalls.load(std::memory_order_relaxed), 1);
    EXPECT_NO_THROW(runKafka(endpoint->stop(owner.bounded(2s))));
    endpoint.reset();
    EXPECT_TRUE(weakLifetime.expired());
  }
}

TEST(LibrdkafkaClients, ProduceConsumeAndCommitAgainstBrokerProtocol) {
  test_async::AsioRuntime runtime;
  using namespace std::chrono_literals;
  KafkaTestCluster cluster;
  cluster.createTopic("events");
  servicelib::config::KafkaDataConnectorConfig connector;
  connector.brokers = cluster.brokers();
  connector.dialTimeout = 5000;
  servicelib::config::KafkaEndpointConfig endpoint;
  endpoint.topic = "events";
  endpoint.consumerGroup = "cppcoroservicelib-tests";
  cluster.setGroupCoordinator(endpoint.consumerGroup);

  servicelib::datasink::kafka::LibrdkafkaProducerClient producer{
      servicelib::metrics::NoopMetrics::instance()};
  producer.start(connector);
  const auto first = producer.send("events", "first-key", "first-value", 0);
  ASSERT_FALSE(first.error);
  ASSERT_EQ(first.partition, 0);
  ASSERT_TRUE(first.offset.has_value());

  TestEnvironment environment;
  environment.config().kafkaConnector.brokers = connector.brokers;
  environment.config().kafkaConnector.dialTimeout = connector.dialTimeout;
  environment.config().kafkaEndpoint.topic = endpoint.topic;
  environment.config().kafkaEndpoint.consumerGroup = endpoint.consumerGroup;
  servicelib::datasource::kafka::LibrdkafkaConsumerClient consumer{
      environment, environment.config().kafkaEndpoint.id};
  test_async::Event received;
  std::string observed;
  std::exception_ptr consumerError;
  std::thread consumerThread{[&] {
    try {
      consumer.start(servicelib::Context{}, [] { return std::optional<servicelib::datasource::kafka::CheckpointOffsets>{}; },
          [&](servicelib::datasource::kafka::ConsumerMessage message) {
            observed = message.key() + ":" + message.value();
            runKafka(message.commit());
            received.Send();
            consumer.stop();
          }, [](std::exception_ptr) {});
    } catch (...) {
      consumerError = std::current_exception();
      received.Send();
    }
  }};

  bool completed = false;
  for (int attempt = 0; attempt < 20 && !completed; ++attempt) {
    const auto sequence = std::to_string(attempt);
    const auto delivery = producer.send(
        "events", "key-" + sequence, "value-" + sequence, 0);
    ASSERT_FALSE(delivery.error);
    completed = received.WaitForEventFor(300ms);
  }
  consumer.stop();
  consumerThread.join();
  ASSERT_TRUE(completed);
  if (consumerError) std::rethrow_exception(consumerError);
  // The consumer explicitly uses auto.offset.reset=earliest, so a fresh
  // group must observe the record published before subscription first.
  EXPECT_EQ(observed, "first-key:first-value");
}

// Native broker-protocol assignment tests. In particular, a previously
// committed group position must not override an application's durable image.
TEST(LibrdkafkaClients, RestoresCheckpointInsteadOfCommittedGroupAndRejectsStaleAck) {
  // The protocol mock does not complete the repeated membership transitions
  // exercised here. Verify group ownership against an actual broker.
  if (!std::getenv("SA_TEST_KAFKA_BROKERS"))
    GTEST_SKIP() << "set SA_TEST_KAFKA_BROKERS for checkpoint group acceptance";
  test_async::AsioRuntime runtime;
  using namespace std::chrono_literals;
  using servicelib::datasource::kafka::CheckpointOffsets;
  using servicelib::datasource::kafka::ConsumerMessage;
  KafkaTestCluster cluster{true};
  const auto topic = "sa-coro-checkpoint-" + std::to_string(
      std::chrono::system_clock::now().time_since_epoch().count());
  cluster.createTopic(topic);
  cluster.setGroupCoordinator(topic);
  TestEnvironment environment;
  environment.config().kafkaConnector.brokers = cluster.brokers();
  environment.config().kafkaEndpoint.topic = topic;
  environment.config().kafkaEndpoint.consumerGroup = topic;
  servicelib::datasink::kafka::LibrdkafkaProducerClient producer{
      servicelib::metrics::NoopMetrics::instance()};
  producer.start(environment.config().kafkaConnector);
  std::vector<std::int64_t> offsets;
  for (int i = 0; i < 6; ++i) {
    auto delivery = producer.send(topic, "key", std::to_string(i), 0);
    ASSERT_FALSE(delivery.error);
    ASSERT_TRUE(delivery.offset.has_value());
    offsets.push_back(*delivery.offset);
  }
  // Commit a later record, then restore an earlier snapshot in the same group,
  // then advance to a newer snapshot. Test both directions independently.
  for (const std::size_t selected : {std::size_t{4}, std::size_t{1}, std::size_t{5}}) {
    servicelib::datasource::kafka::LibrdkafkaConsumerClient consumer{
        environment, environment.config().kafkaEndpoint.id};
    std::optional<ConsumerMessage> retained;
    test_async::Event done;
    std::exception_ptr failure;
    std::atomic<int> restorationCalls{0};
    std::thread polling([&] {
      try {
        consumer.start(servicelib::Context{}, [&]() -> std::optional<CheckpointOffsets> {
          ++restorationCalls;
          return CheckpointOffsets{{0, offsets[selected]}};
        }, [&](ConsumerMessage message) {
          retained = message;
          runKafka(message.commit());
          consumer.stop();
          done.Send();
        }, [](std::exception_ptr) {});
      } catch (...) { failure = std::current_exception(); done.Send(); }
    });
    const bool completed = done.WaitForEventFor(15s);
    consumer.stop();
    polling.join();
    if (failure) std::rethrow_exception(failure);
    ASSERT_TRUE(completed) << "selected=" << selected
        << " restore calls=" << restorationCalls.load()
        << " delivered=" << retained.has_value();
    ASSERT_TRUE(retained.has_value());
    EXPECT_EQ(retained->offset(), offsets[selected]);
    EXPECT_EQ(retained->value(), std::to_string(selected));
    EXPECT_GE(restorationCalls.load(), 2); // initial mode and actual assignment
    EXPECT_TRUE(retained->assignmentToken().stop_requested());
    EXPECT_THROW(runKafka(retained->commit()), std::runtime_error);
    EXPECT_THROW(retained->markMessage(), std::runtime_error);
  }
}

void rebalanceRetainedHandles(bool restoring) {
  // The protocol mock does not complete the repeated membership transitions
  // exercised here. Verify group ownership against an actual broker.
  if (!std::getenv("SA_TEST_KAFKA_BROKERS"))
    GTEST_SKIP() << "set SA_TEST_KAFKA_BROKERS for checkpoint group acceptance";
  test_async::AsioRuntime runtime;
  using namespace std::chrono_literals;
  using servicelib::datasource::kafka::CheckpointOffsets;
  using servicelib::datasource::kafka::ConsumerMessage;
  KafkaTestCluster cluster{true};
  const auto topic = "sa-coro-checkpoint-" + std::to_string(
      std::chrono::system_clock::now().time_since_epoch().count());
  cluster.createTopic(topic, 2);
  cluster.setGroupCoordinator(topic);
  TestEnvironment environment;
  environment.config().kafkaConnector.brokers = cluster.brokers();
  environment.config().kafkaEndpoint.topic = topic;
  environment.config().kafkaEndpoint.consumerGroup = topic;
  servicelib::datasink::kafka::LibrdkafkaProducerClient producer{
      servicelib::metrics::NoopMetrics::instance()};
  producer.start(environment.config().kafkaConnector);
  CheckpointOffsets checkpoint;
  for (int partition = 0; partition < 2; ++partition) {
    const auto old = producer.send(topic, "old", "before-image", partition);
    const auto next = producer.send(topic, "next", "after-image", partition);
    ASSERT_FALSE(old.error);
    ASSERT_FALSE(next.error);
    ASSERT_TRUE(next.offset.has_value());
    checkpoint[partition] = *next.offset;
  }
  servicelib::datasource::kafka::LibrdkafkaConsumerClient first{environment, environment.config().kafkaEndpoint.id};
  servicelib::datasource::kafka::LibrdkafkaConsumerClient second{environment, environment.config().kafkaEndpoint.id};
  std::mutex mutex;
  std::condition_variable changed;
  std::map<std::uint32_t, ConsumerMessage> firstMessages;
  std::optional<ConsumerMessage> secondMessage;
  std::exception_ptr firstFailure, secondFailure;
  const auto restore = [&]() -> std::optional<CheckpointOffsets> {
    if (restoring) return checkpoint;
    return std::nullopt;
  };
  std::thread firstThread([&] {
    try {
      first.start(servicelib::Context{}, restore, [&](ConsumerMessage message) {
        std::lock_guard lock(mutex);
        firstMessages.insert_or_assign(message.partition(), message);
        changed.notify_all();
      }, [](std::exception_ptr) {});
    } catch (...) { std::lock_guard lock(mutex); firstFailure = std::current_exception(); changed.notify_all(); }
  });
  bool firstOwnsBoth;
  {
    std::unique_lock lock(mutex);
    changed.wait_for(lock, 15s, [&] { return firstMessages.size() == 2 || firstFailure; });
    firstOwnsBoth = firstMessages.size() == 2;
  }
  std::thread secondThread([&] {
    try {
      second.start(servicelib::Context{}, restore, [&](ConsumerMessage message) {
        std::lock_guard lock(mutex);
        secondMessage = message;
        changed.notify_all();
      }, [](std::exception_ptr) {});
    } catch (...) { std::lock_guard lock(mutex); secondFailure = std::current_exception(); changed.notify_all(); }
  });
  bool transferred = false;
  bool revoked = false;
  std::optional<ConsumerMessage> stale;
  {
    std::unique_lock lock(mutex);
    changed.wait_for(lock, 20s, [&] { return secondMessage.has_value() || secondFailure; });
    if (secondMessage) {
      transferred = !restoring || (secondMessage->offset() == checkpoint.at(static_cast<std::int32_t>(secondMessage->partition())) &&
                    secondMessage->value() == "after-image");
      auto previous = firstMessages.find(secondMessage->partition());
      if (previous != firstMessages.end()) {
        stale = previous->second;
        revoked = stale->assignmentToken().stop_requested();
      }
    }
  }
  // Exercise stale ACK while the first native consumer is still alive; a mere
  // destruction check would miss mutation of a later group generation.
  bool staleAckRejected = false;
  if (stale) {
    EXPECT_THROW(stale->markMessage(), std::runtime_error);
    try { runKafka(stale->commit()); }
    catch (const std::runtime_error&) { staleAckRejected = true; }
  }
  first.stop();
  second.stop();
  firstThread.join();
  secondThread.join();
  EXPECT_TRUE(firstOwnsBoth);
  EXPECT_TRUE(transferred);
  EXPECT_TRUE(revoked);
  EXPECT_TRUE(staleAckRejected);
  if (firstFailure) std::rethrow_exception(firstFailure);
  if (secondFailure) std::rethrow_exception(secondFailure);
}

TEST(LibrdkafkaClients, RebalanceRestoresNewOwnerAndRevokesOldMessage) {
  rebalanceRetainedHandles(true);
}
TEST(LibrdkafkaClients, OrdinaryRebalanceRevokesRetainedMessage) {
  rebalanceRetainedHandles(false);
}

TEST(LibrdkafkaClients, CheckpointFailureNeverFallsBackToEarliest) {
  test_async::AsioRuntime runtime;
  using namespace std::chrono_literals;
  using servicelib::datasource::kafka::CheckpointOffsets;
  KafkaTestCluster cluster;
  cluster.createTopic("events");
  TestEnvironment environment;
  environment.config().kafkaConnector.brokers = cluster.brokers();
  environment.config().kafkaEndpoint.topic = "events";
  servicelib::datasink::kafka::LibrdkafkaProducerClient producer{
      servicelib::metrics::NoopMetrics::instance()};
  producer.start(environment.config().kafkaConnector);
  ASSERT_FALSE(producer.send("events", "key", "must-not-deliver", 0).error);
  for (const int mode : {0, 1, 2, 3}) {
    environment.config().kafkaEndpoint.consumerGroup = "checkpoint-invalid-" + std::to_string(mode);
    cluster.setGroupCoordinator(environment.config().kafkaEndpoint.consumerGroup);
    servicelib::datasource::kafka::LibrdkafkaConsumerClient consumer{
        environment, environment.config().kafkaEndpoint.id};
    test_async::Event done;
    std::exception_ptr failure;
    std::atomic<int> delivered{0};
    std::atomic<int> calls{0};
    std::thread polling([&] {
      try {
        consumer.start(servicelib::Context{}, [&]() -> std::optional<CheckpointOffsets> {
          const int invocation = ++calls;
          if (mode == 0) return CheckpointOffsets{}; // missing assigned partition
          if (mode == 1) return CheckpointOffsets{{0, 1000000}}; // beyond log end
          if (mode == 2) return CheckpointOffsets{{0, -1}};
          if (invocation > 1) return std::nullopt; // mode must not change
          return CheckpointOffsets{{0, 0}};
        }, [&](auto) { ++delivered; consumer.stop(); done.Send(); }, [](std::exception_ptr) {});
      } catch (...) { failure = std::current_exception(); }
      done.Send();
    });
    const bool completed = done.WaitForEventFor(15s);
    consumer.stop();
    polling.join();
    EXPECT_TRUE(completed);
    EXPECT_TRUE(failure != nullptr);
    EXPECT_EQ(delivered.load(), 0);
  }
}

TEST(LibrdkafkaClients, PreservesPartitionOrderAndRunsPartitionsConcurrently) {
  test_async::AsioRuntime runtime;
  using namespace std::chrono_literals;
  KafkaTestCluster cluster;
  cluster.createTopic("events", 2);
  servicelib::config::KafkaDataConnectorConfig connector;
  connector.brokers = cluster.brokers();
  connector.dialTimeout = 5000;
  const std::string group = "cppcoroservicelib-partition-lanes";
  cluster.setGroupCoordinator(group);

  servicelib::datasink::kafka::LibrdkafkaProducerClient producer{
      servicelib::metrics::NoopMetrics::instance()};
  producer.start(connector);
  EXPECT_EQ(producer.partitionCount("events"), 2);
  ASSERT_FALSE(producer.send("events", "p0-0", "value", 0).error);
  ASSERT_FALSE(producer.send("events", "p0-1", "value", 0).error);
  ASSERT_FALSE(producer.send("events", "p1-0", "value", 1).error);

  TestEnvironment environment;
  environment.config().kafkaConnector.brokers = connector.brokers;
  environment.config().kafkaConnector.dialTimeout = connector.dialTimeout;
  environment.config().kafkaEndpoint.topic = "events";
  environment.config().kafkaEndpoint.consumerGroup = group;
  servicelib::datasource::kafka::LibrdkafkaConsumerClient consumer{
      environment, environment.config().kafkaEndpoint.id};

  std::mutex mutex;
  std::condition_variable changed;
  bool partitionOneObserved = false;
  std::map<std::uint32_t, std::vector<std::int64_t>> offsets;
  std::size_t receivedCount = 0;
  test_async::Event completed;
  std::exception_ptr consumerError;
  std::thread consumerThread{[&] {
    try {
      consumer.start(servicelib::Context{}, [] { return std::optional<servicelib::datasource::kafka::CheckpointOffsets>{}; },
          [&](servicelib::datasource::kafka::ConsumerMessage message) {
            if (message.partition() == 0 && message.offset() == 0) {
              std::unique_lock lock(mutex);
              EXPECT_TRUE(changed.wait_for(lock, 5s, [&] {
                return partitionOneObserved;
              }));
            }
            {
              std::lock_guard lock(mutex);
              offsets[message.partition()].push_back(message.offset());
              if (message.partition() == 1) partitionOneObserved = true;
              ++receivedCount;
              if (receivedCount == 3) {
                consumer.stop();
                completed.Send();
              }
            }
            changed.notify_all();
          }, [](std::exception_ptr) {});
    } catch (...) {
      consumerError = std::current_exception();
      completed.Send();
    }
  }};

  const auto allReceived = completed.WaitForEventFor(10s);
  consumer.stop();
  changed.notify_all();
  consumerThread.join();
  ASSERT_TRUE(allReceived);
  if (consumerError) std::rethrow_exception(consumerError);
  ASSERT_EQ(offsets[0].size(), 2);
  EXPECT_LT(offsets[0][0], offsets[0][1]);
  ASSERT_EQ(offsets[1].size(), 1);
}

TEST(LibrdkafkaAdmin, DisabledEndpointDoesNotContactBroker) {
  test_async::AsioRuntime runtime;
  servicelib::config::KafkaDataConnectorConfig connector;
  servicelib::config::KafkaEndpointConfig endpoint;
  endpoint.enabled = false;
  endpoint.createTopic = true;
  endpoint.topic = "must-not-be-created";

  EXPECT_NO_THROW(servicelib::detail::EnsureKafkaTopic(connector, endpoint));
}

TEST(LibrdkafkaAdmin, CreateTopicFalseDoesNotContactBroker) {
  test_async::AsioRuntime runtime;
  servicelib::config::KafkaDataConnectorConfig connector;
  servicelib::config::KafkaEndpointConfig endpoint;
  endpoint.enabled = true;
  endpoint.createTopic = false;
  endpoint.topic = "must-not-be-created";

  EXPECT_NO_THROW(servicelib::detail::EnsureKafkaTopic(connector, endpoint));
}

TEST(LibrdkafkaAdmin, ValidatesTopicAndBrokersBeforeConnecting) {
  test_async::AsioRuntime runtime;
  servicelib::config::KafkaDataConnectorConfig connector;
  servicelib::config::KafkaEndpointConfig endpoint;
  endpoint.enabled = true;
  endpoint.createTopic = true;
  EXPECT_THROW(servicelib::detail::EnsureKafkaTopic(connector, endpoint),
               std::invalid_argument);

  endpoint.topic = "events";
  EXPECT_THROW(servicelib::detail::EnsureKafkaTopic(connector, endpoint),
               std::invalid_argument);
}

TEST(LibrdkafkaClients, BrokerLossReturnsErrorAndConsumerRemainsStoppable) {
  test_async::AsioRuntime runtime;
  using namespace std::chrono_literals;
  KafkaTestCluster cluster;
  cluster.createTopic("events");
  servicelib::config::KafkaDataConnectorConfig connector;
  connector.brokers = cluster.brokers();
  // Sanitizers can make the mock broker's initial metadata and delivery
  // handshake substantially slower. Keep the timeout large enough to prove a
  // successful baseline delivery before simulating broker loss.
  connector.dialTimeout = 2000;
  servicelib::config::KafkaEndpointConfig endpoint;
  endpoint.topic = "events";
  endpoint.consumerGroup = "cppcoroservicelib-broker-loss";
  cluster.setGroupCoordinator(endpoint.consumerGroup);

  servicelib::datasink::kafka::LibrdkafkaProducerClient producer{
      servicelib::metrics::NoopMetrics::instance()};
  producer.start(connector);
  const auto beforeLoss =
      producer.send("events", "before-key", "before-value", 0);
  ASSERT_FALSE(beforeLoss.error);

  cluster.setBrokerDown();
  const auto failed = producer.send("events", "lost-key", "lost-value", 0);
  if (!failed.error) {
    FAIL() << "producer unexpectedly delivered while broker was down";
  }
  EXPECT_FALSE(failed.offset.has_value());
  try {
    std::rethrow_exception(failed.error);
  } catch (const std::runtime_error& error) {
    EXPECT_TRUE(std::string{error.what()}.starts_with("Kafka delivery"));
  }

  // Start while the mock broker is already unavailable. This proves that the
  // blocking librdkafka polling boundary remains stoppable without asking the
  // single-node mock to recover an in-flight group SyncGroup. Real same-group
  // loss and recovery is covered by the generated Redpanda transport gate.
  auto consumerConnector = connector;
  consumerConnector.dialTimeout = 2000;
  TestEnvironment environment;
  environment.config().kafkaConnector.brokers = consumerConnector.brokers;
  environment.config().kafkaConnector.dialTimeout =
      consumerConnector.dialTimeout;
  environment.config().kafkaEndpoint.topic = endpoint.topic;
  environment.config().kafkaEndpoint.consumerGroup = endpoint.consumerGroup;
  servicelib::datasource::kafka::LibrdkafkaConsumerClient unavailableConsumer{
      environment, environment.config().kafkaEndpoint.id};
  std::exception_ptr consumerError;
  std::thread consumerThread{[&] {
    try {
      unavailableConsumer.start(servicelib::Context{}, [] { return std::optional<servicelib::datasource::kafka::CheckpointOffsets>{}; }, [](auto) {}, [](std::exception_ptr) {});
    } catch (...) {
      consumerError = std::current_exception();
    }
  }};
  std::this_thread::sleep_for(150ms);
  unavailableConsumer.stop();
  consumerThread.join();
  // A poll error is allowed while the broker is down; termination and join
  // are the lifecycle contract asserted here.
  static_cast<void>(consumerError);
}

}  // namespace

#include "kafka_transaction_visibility_test.hpp"

#include "kafka_failure_admission_test.hpp"
