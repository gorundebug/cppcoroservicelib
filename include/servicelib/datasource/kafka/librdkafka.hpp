#pragma once
#include <servicelib/runtime/detail/source_metrics.hpp>

#include <algorithm>
#include <atomic>
#include <condition_variable>
#include <cstdint>
#include <exception>
#include <functional>
#include <map>
#include <memory>
#include <mutex>
#include <optional>
#include <stdexcept>
#include <stop_token>
#include <vector>
#include <string>
#include <thread>
#include <utility>

#include <boost/asio/co_spawn.hpp>
#include <boost/asio/use_future.hpp>

#include <servicelib/runtime/detail/blocking.hpp>

#if __has_include(<librdkafka/rdkafka.h>)
#include <librdkafka/rdkafka.h>
#else
#include <rdkafka.h>
#endif

#include <servicelib/datasource/kafka/detail/endpoint.hpp>
#include <servicelib/runtime/detail/kafka_admin.hpp>
#include <servicelib/runtime/telemetry/librdkafka_statistics.hpp>
#include <servicelib/runtime/detail/kafka_context.hpp>

namespace servicelib::datasource::kafka {

// Next offsets whose preceding input is already represented in durable state.
using CheckpointOffsets = std::map<std::int32_t, std::int64_t>;
using RestoreCheckpoint = std::function<std::optional<CheckpointOffsets>()>;


class ConsumerMessage final {
 public:
  ConsumerMessage(std::string key, std::string value, std::string topic,
                  std::uint32_t partition, std::int64_t offset,
                  std::function<boost::asio::awaitable<void>()> commit = {},
                  std::function<void(std::string)> markMessage = {},
                  servicelib::detail::KafkaHeaders headers = {},
                  std::stop_token assignment = {})
      : key_(std::move(key)),
        value_(std::move(value)),
        topic_(std::move(topic)),
        partition_(partition),
        offset_(offset),
        commit_(std::move(commit)),
        markMessage_(std::move(markMessage)),
        headers_(std::move(headers)), assignment_(std::move(assignment)) {}

  [[nodiscard]] const std::string& key() const noexcept { return key_; }
  [[nodiscard]] const std::string& value() const noexcept { return value_; }
  [[nodiscard]] const std::string& topic() const noexcept { return topic_; }
  [[nodiscard]] std::uint32_t partition() const noexcept { return partition_; }
  [[nodiscard]] std::int64_t offset() const noexcept { return offset_; }
  [[nodiscard]] const servicelib::detail::KafkaHeaders& headers() const noexcept {
    return headers_;
  }

  [[nodiscard]] std::stop_token assignmentToken() const noexcept { return assignment_; }

  boost::asio::awaitable<void> commit() const {
    if (commit_) co_await commit_();
  }

  void markMessage(std::string metadata = {}) const {
    if (markMessage_) markMessage_(std::move(metadata));
  }

 private:
  std::string key_;
  std::string value_;
  std::string topic_;
  std::uint32_t partition_{};
  std::int64_t offset_{};
  std::function<boost::asio::awaitable<void>()> commit_;
  std::function<void(std::string)> markMessage_;
  servicelib::detail::KafkaHeaders headers_;
  std::stop_token assignment_;
};

class ConsumerClient {
 public:
  using Callback = std::function<void(ConsumerMessage)>;
  using ErrorCallback = std::function<void(std::exception_ptr)>;
  virtual ~ConsumerClient() = default;
  virtual void start(Context context, RestoreCheckpoint restore, Callback callback, ErrorCallback onError) = 0;
  virtual void stop() noexcept = 0;
};

class LibrdkafkaConsumerClient final : public ConsumerClient {
 public:
  LibrdkafkaConsumerClient(IRuntimeEnvironment& environment, int endpointId)
      : LibrdkafkaConsumerClient(environment, endpointId,
                                resolveIdentity(environment, endpointId)) {}

  ~LibrdkafkaConsumerClient() override {
    stop();
    if (consumer_) rd_kafka_consumer_close(consumer_.get());
  }

  void start(Context context, RestoreCheckpoint restore, Callback callback, ErrorCallback onError) override {
    bool expected = false;
    if (!started_.compare_exchange_strong(expected, true,
                                          std::memory_order_acq_rel)) {
      throw std::logic_error("Kafka consumer already started");
    }
    owner_ = std::move(context);
    restore_ = std::move(restore);
    const auto initial = restore_();
    validateCheckpoint(initial);
    restoring_ = initial.has_value();
    if (owner_.cancelled()) throw std::runtime_error("Kafka checkpoint owner cancelled");
    initialize();
    {
      std::lock_guard lock(assignments_->mutex);
      if (stopRequested_.load(std::memory_order_acquire) || owner_.cancelled())
        throw std::runtime_error("Kafka consumer stopped during startup");
      assignments_->consumer = consumer_;
      running_.store(true, std::memory_order_release);
    }
    try {
      while (running_.load(std::memory_order_acquire)) {
        std::unique_ptr<rd_kafka_message_t, MessageDeleter> message{
            rd_kafka_consumer_poll(consumer_.get(), 100)};
        if (owner_.cancelled()) stop();
        if (!running_.load(std::memory_order_acquire)) break;
        if (!message) continue;
        if (message->err == RD_KAFKA_RESP_ERR__PARTITION_EOF) continue;
        if (message->err != RD_KAFKA_RESP_ERR_NO_ERROR) {
          if (IsTransientError(message->err)) {
            environment_.getLogger().error("Kafka transient consume error",
                {log::Field::Str("error", rd_kafka_err2str(message->err))});
            onError(std::make_exception_ptr(std::runtime_error(
                std::string{"Kafka consume: "} + rd_kafka_err2str(message->err))));
            continue;
          }
          throw std::runtime_error(std::string{"Kafka consume: "} +
                                   rd_kafka_err2str(message->err));
        }
        enqueue(
            callback,
            QueuedMessage{CopyBytes(message->key, message->key_len),
                          CopyBytes(message->payload, message->len),
                          rd_kafka_topic_name(message->rkt),
                          static_cast<std::uint32_t>(message->partition),
                          message->offset,
                          CopyHeaders(message.get(), tracingEnabled_),
                          assignment(message->partition)});
      }
    } catch (...) {
      rememberError(std::current_exception());
    }
    invalidateAssignments();
    stopLanes();
    // The consumer thread owns the blocking close/destroy phase as well.
    if (consumer_) {
      rd_kafka_consumer_close(consumer_.get());
      consumer_.reset();
    }
    if (const auto error = takeError()) std::rethrow_exception(error);
  }

  void stop() noexcept override {
    stopRequested_.store(true, std::memory_order_release);
    invalidateAssignments();
  }

 private:
  struct Assignment final {
    std::stop_source stop;
    bool failed{};  // protected by Assignments::mutex
    bool commitPending{};
  };
  struct RetiredAssignments final {
    std::vector<std::shared_ptr<Assignment>> values;
    ~RetiredAssignments() {
      // stop callbacks run synchronously and may call application code. Signal
      // only after releasing the assignment/ACK lock.
      for (const auto& value : values) value->stop.request_stop();
    }
  };
  // Retained message acknowledgements own this gate, never the client object.
  struct Assignments final {
    std::mutex mutex;
    std::shared_ptr<rd_kafka_t> consumer;
    std::map<std::int32_t, std::shared_ptr<Assignment>> partitions;
  };

  static void validateCheckpoint(const std::optional<CheckpointOffsets>& offsets) {
    if (!offsets) return;
    for (const auto& [partition, next] : *offsets) {
      if (partition < 0 || next < 0)
        throw std::invalid_argument("Kafka checkpoint has a negative partition or next offset");
    }
  }

  std::shared_ptr<Assignment> assignment(std::int32_t partition) {
    std::lock_guard lock(assignments_->mutex);
    const auto found = assignments_->partitions.find(static_cast<std::int32_t>(partition));
    return found == assignments_->partitions.end() ? nullptr : found->second;
  }

  void invalidateAssignments() noexcept {
    std::map<std::int32_t, std::shared_ptr<Assignment>> retired;
    {
      std::lock_guard lock(assignments_->mutex);
      running_.store(false, std::memory_order_release);
      retired.swap(assignments_->partitions);
      assignments_->consumer = nullptr;
    }
    for (const auto& [partition, state] : retired) { (void)partition; state->stop.request_stop(); }
  }

  static void rebalanceCallback(rd_kafka_t* consumer, rd_kafka_resp_err_t event,
      rd_kafka_topic_partition_list_t* partitions, void* opaque) noexcept {
    auto& self = *static_cast<LibrdkafkaConsumerClient*>(opaque);
    try {
      self.rebalance(consumer, event, partitions);
    } catch (...) {
      self.rememberError(std::current_exception());
      self.stop();
      // Delivery is already closed even if native unassignment itself fails.
      (void)rd_kafka_assign(consumer, nullptr);
    }
  }

  void rebalance(rd_kafka_t* consumer, rd_kafka_resp_err_t event,
      rd_kafka_topic_partition_list_t* partitions) {
    const char* protocol = rd_kafka_rebalance_protocol(consumer);
    const bool cooperative = protocol && std::string_view{protocol} == "COOPERATIVE";
    if (event == RD_KAFKA_RESP_ERR__ASSIGN_PARTITIONS) {
      if (!running_.load(std::memory_order_acquire) || owner_.cancelled())
        throw std::runtime_error("Kafka checkpoint owner cancelled");
      const auto offsets = restore_();
      validateCheckpoint(offsets);
      if (offsets.has_value() != restoring_)
        throw std::runtime_error("Kafka recovery mode changed during lifecycle");
      for (int index = 0; index < partitions->cnt; ++index) {
        auto& item = partitions->elems[index];
        if (item.topic != topic_)
          throw std::runtime_error("Kafka assigned an unexpected topic");
        if (!offsets) continue;
        const auto found = offsets->find(item.partition);
        if (found == offsets->end())
          throw std::runtime_error("Kafka checkpoint does not cover assigned partition");
        std::int64_t low{}, high{};
        const auto status = rd_kafka_query_watermark_offsets(consumer, item.topic,
            item.partition, &low, &high, 5000);
        if (status != RD_KAFKA_RESP_ERR_NO_ERROR)
          throw std::runtime_error(std::string{"Kafka checkpoint bounds: "} + rd_kafka_err2str(status));
        if (low < 0 || found->second < low || found->second > high)
          throw std::runtime_error("Kafka checkpoint is outside retained log bounds");
        item.offset = found->second;
      }
      if (owner_.cancelled()) throw std::runtime_error("Kafka checkpoint restoration cancelled");
      RetiredAssignments retired;
      std::lock_guard lock(assignments_->mutex);
      if (!running_.load(std::memory_order_acquire)) throw std::runtime_error("Kafka consumer stopped");
      if (!cooperative) {
        for (auto& [partition, state] : assignments_->partitions) { (void)partition; retired.values.push_back(std::move(state)); }
        assignments_->partitions.clear();
      }
      for (int index = 0; index < partitions->cnt; ++index) {
        const auto found = assignments_->partitions.find(partitions->elems[index].partition);
        if (found != assignments_->partitions.end()) {
          retired.values.push_back(std::move(found->second));
          assignments_->partitions.erase(found);
        }
      }
      applyAssignment(consumer, partitions, cooperative, true);
      for (int index = 0; index < partitions->cnt; ++index)
        assignments_->partitions[partitions->elems[index].partition] = std::make_shared<Assignment>();
    } else if (event == RD_KAFKA_RESP_ERR__REVOKE_PARTITIONS) {
      RetiredAssignments retired;
      std::lock_guard lock(assignments_->mutex);
      if (!cooperative) {
        for (auto& [partition, state] : assignments_->partitions) { (void)partition; retired.values.push_back(std::move(state)); }
        assignments_->partitions.clear();
      } else {
        for (int index = 0; index < partitions->cnt; ++index) {
          const auto found = assignments_->partitions.find(partitions->elems[index].partition);
          if (found == assignments_->partitions.end()) continue;
          retired.values.push_back(std::move(found->second));
          assignments_->partitions.erase(found);
        }
      }
      applyAssignment(consumer, partitions, cooperative, false);
    } else {
      throw std::runtime_error(std::string{"Kafka rebalance: "} + rd_kafka_err2str(event));
    }
  }

  static void applyAssignment(rd_kafka_t* consumer, rd_kafka_topic_partition_list_t* partitions,
      bool cooperative, bool assign) {
    if (cooperative) {
      auto* error = assign ? rd_kafka_incremental_assign(consumer, partitions)
                           : rd_kafka_incremental_unassign(consumer, partitions);
      if (error) {
        const std::string message{rd_kafka_error_string(error)};
        rd_kafka_error_destroy(error);
        throw std::runtime_error("Kafka assignment: " + message);
      }
    } else {
      const auto status = rd_kafka_assign(consumer, assign ? partitions : nullptr);
      if (status != RD_KAFKA_RESP_ERR_NO_ERROR)
        throw std::runtime_error(std::string{"Kafka assignment: "} + rd_kafka_err2str(status));
    }
  }

  struct QueuedMessage final {
    std::string key;
    std::string value;
    std::string topic;
    std::uint32_t partition{};
    std::int64_t offset{};
    servicelib::detail::KafkaHeaders headers;
    std::shared_ptr<Assignment> assignment;
  };

  struct PartitionLane final {
    std::mutex mutex;
    std::condition_variable changed;
    std::optional<QueuedMessage> pending;
    bool stopped{};
    std::thread worker;
  };

  struct EndpointIdentity final {
    int connectorId{};
    std::string topic;
  };

  LibrdkafkaConsumerClient(IRuntimeEnvironment& environment, int endpointId,
                           EndpointIdentity identity)
      : environment_(environment),
        endpointId_(endpointId),
        connectorId_(identity.connectorId),
        topic_(std::move(identity.topic)),
        tracingEnabled_(environment.getTracing() != nullptr),
        statistics_(environment.getMetrics(), "consumer") {}

  [[nodiscard]] static EndpointIdentity resolveIdentity(
      const IRuntimeEnvironment& environment, int endpointId) {
    const auto runtime = environment.getRuntimeConfigSnapshot();
    const auto endpointRef =
        runtime ? runtime->GetEndpointConfigByID(endpointId) : std::nullopt;
    const auto* endpoint = endpointRef
                               ? endpointRef->As<config::KafkaEndpointConfig>()
                               : nullptr;
    if (!endpoint || endpoint->topic.empty()) {
      throw std::invalid_argument("Kafka consumer topic is empty");
    }
    return {endpoint->idDataConnector, endpoint->topic};
  }

  void initialize() {
    if (consumer_) return;
    const auto runtime = environment_.getRuntimeConfigSnapshot();
    const auto endpointRef =
        runtime ? runtime->GetEndpointConfigByID(endpointId_) : std::nullopt;
    const auto* endpoint = endpointRef
                               ? endpointRef->As<config::KafkaEndpointConfig>()
                               : nullptr;
    if (!endpoint || endpoint->topic.empty() ||
        endpoint->consumerGroup.empty()) {
      throw std::invalid_argument(
          "Kafka consumer endpoint config is missing topic or group");
    }
    const auto connectorRef =
        runtime ? runtime->GetDataConnectorByID(connectorId_) : std::nullopt;
    const auto* connector =
        connectorRef
            ? connectorRef->As<config::KafkaDataConnectorConfig>()
            : nullptr;
    if (!connector || connector->brokers.empty()) {
      throw std::invalid_argument("Kafka consumer brokers are empty");
    }
    auto* kafkaConfig = rd_kafka_conf_new();
    try {
      SetConfig(kafkaConfig, "bootstrap.servers", connector->brokers);
      servicelib::detail::ApplyKafkaSecurity(kafkaConfig, *connector);
      SetConfig(kafkaConfig, "group.id", endpoint->consumerGroup);
      // Ordinary inputs must never expose aborted transactional messages.
      SetConfig(kafkaConfig, "isolation.level", "read_committed");
      SetConfig(kafkaConfig, "enable.auto.commit", "true");
      SetConfig(kafkaConfig, "enable.auto.offset.store", "false");
      SetConfig(kafkaConfig, "auto.offset.reset", restoring_ ? "error" : "earliest");
      if (connector->dialTimeout > 0) {
        SetConfig(kafkaConfig, "socket.timeout.ms",
                  std::to_string(static_cast<std::int64_t>(
                      connector->dialTimeout)));
      }
      if (!connector->version.empty()) {
        SetConfig(kafkaConfig, "broker.version.fallback", connector->version);
        SetConfig(kafkaConfig, "api.version.request", "false");
      }
      statistics_.configure(kafkaConfig);
      rd_kafka_conf_set_opaque(kafkaConfig, this);
      rd_kafka_conf_set_stats_cb(kafkaConfig,
          [](rd_kafka_t*, char* json, std::size_t size, void* opaque) noexcept {
            return static_cast<LibrdkafkaConsumerClient*>(opaque)->statistics_.record(json, size);
          });
      rd_kafka_conf_set_rebalance_cb(kafkaConfig, &rebalanceCallback);
      char error[512]{};
      consumer_ = std::shared_ptr<rd_kafka_t>(rd_kafka_new(RD_KAFKA_CONSUMER, kafkaConfig, error,
                                   sizeof(error)), KafkaDeleter{});
      if (!consumer_) {
        kafkaConfig = nullptr;
        throw std::runtime_error(std::string{"Kafka consumer: "} + error);
      }
      kafkaConfig = nullptr;
      const auto status = rd_kafka_poll_set_consumer(consumer_.get());
      if (status != RD_KAFKA_RESP_ERR_NO_ERROR) {
        throw std::runtime_error(std::string{"Kafka consumer poll: "} +
                                 rd_kafka_err2str(status));
      }
      auto* topics = rd_kafka_topic_partition_list_new(1);
      rd_kafka_topic_partition_list_add(topics, topic_.c_str(),
                                        RD_KAFKA_PARTITION_UA);
      const auto subscribe = rd_kafka_subscribe(consumer_.get(), topics);
      rd_kafka_topic_partition_list_destroy(topics);
      if (subscribe != RD_KAFKA_RESP_ERR_NO_ERROR) {
        throw std::runtime_error(std::string{"Kafka subscribe: "} +
                                 rd_kafka_err2str(subscribe));
      }
    } catch (...) {
      if (kafkaConfig) rd_kafka_conf_destroy(kafkaConfig);
      consumer_.reset();
      throw;
    }
  }

  static void setPaused(rd_kafka_t* consumer, const std::string& topic,
                        std::uint32_t partition, bool paused) {
    auto* partitions = rd_kafka_topic_partition_list_new(1);
    rd_kafka_topic_partition_list_add(partitions, topic.c_str(), static_cast<std::int32_t>(partition));
    const auto status = paused ? rd_kafka_pause_partitions(consumer, partitions)
                               : rd_kafka_resume_partitions(consumer, partitions);
    const auto itemStatus = partitions->elems[0].err;
    rd_kafka_topic_partition_list_destroy(partitions);
    if (status || itemStatus)
      throw std::runtime_error(std::string{"Kafka pause/resume: "} +
          rd_kafka_err2str(status ? status : itemStatus));
  }

  void enqueue(const Callback& callback, QueuedMessage message) {
    const auto lease = message.assignment;
    {
      std::lock_guard lock(assignments_->mutex);
      const auto found = assignments_->partitions.find(static_cast<std::int32_t>(message.partition));
      if (!assignments_->consumer || !running_.load(std::memory_order_acquire) ||
          !lease || lease->stop.stop_requested() || lease->failed ||
          found == assignments_->partitions.end() || found->second != lease) return;
      // Pause before the next poll. Native fetch buffering remains under
      // librdkafka's own limits; application admission is one record/partition.
      setPaused(consumer_.get(), message.topic, message.partition, true);
    }
    auto [it, inserted] = lanes_.try_emplace(message.partition, std::make_unique<PartitionLane>());
    auto& lane = *it->second;
    if (inserted) lane.worker = std::thread([this, &lane, callback] { runLane(lane, callback); });
    {
      std::lock_guard lock(lane.mutex);
      if (lane.pending && !lane.pending->assignment->stop.stop_requested())
        throw std::runtime_error("Kafka native pause did not bound partition admission");
      // Only a revoked, never dispatched old-generation record can be replaced.
      lane.pending.emplace(std::move(message));
    }
    lane.changed.notify_one();
  }

  void runLane(PartitionLane& lane, const Callback& callback) noexcept {
    try {
      for (;;) {
        std::optional<QueuedMessage> message;
        {
          std::unique_lock lock(lane.mutex);
          lane.changed.wait(lock, [&lane] { return lane.stopped || lane.pending.has_value(); });
          if (lane.stopped) return;
          message = std::move(lane.pending);
          lane.pending.reset();
        }
        const auto lease = message->assignment;
        const auto partition = message->partition;
        const auto topic = message->topic;
        bool failed = false;
        if (!lease->stop.stop_requested()) {
          try { dispatch(callback, std::move(*message)); }
          catch (...) { failed = true; }
        }
        {
          std::lock_guard lock(assignments_->mutex);
          const auto found = assignments_->partitions.find(static_cast<std::int32_t>(partition));
          if (found != assignments_->partitions.end() && found->second == lease &&
              assignments_->consumer && !lease->stop.stop_requested()) {
            lease->failed = failed;
            if (!failed) setPaused(assignments_->consumer.get(), topic, partition, false);
          }
        }
        // Never run stop callbacks under the assignment/ACK lock.
        if (failed) lease->stop.request_stop();
        if (!running_.load(std::memory_order_acquire)) return;
      }
    } catch (...) {
      rememberError(std::current_exception());
      running_.store(false, std::memory_order_release);
    }
  }

  void dispatch(const Callback& callback, QueuedMessage message) {
    const auto topic = message.topic;
    const auto partition = message.partition;
    const auto offset = message.offset;
    const auto state = assignments_;
    const auto lease = message.assignment;
    callback(ConsumerMessage{
        std::move(message.key), std::move(message.value),
        std::move(message.topic), partition, offset,
        [state, lease, topic, partition, offset] {
          return servicelib::detail::RunBlocking([state, lease, topic, partition, offset] {
            acknowledge(state, lease, topic, partition, offset, true);
          });
        },
        [state, lease, topic, partition, offset](std::string) {
          acknowledge(state, lease, topic, partition, offset, false);
        },
        std::move(message.headers), lease->stop.get_token()});
  }

  void stopLanes() noexcept {
    for (auto& [partition, lane] : lanes_) {
      static_cast<void>(partition);
      {
        std::lock_guard lock(lane->mutex);
        lane->stopped = true;
        lane->pending.reset();
      }
      lane->changed.notify_all();
    }
    for (auto& [partition, lane] : lanes_) {
      static_cast<void>(partition);
      if (lane->worker.joinable()) lane->worker.join();
    }
    lanes_.clear();
  }

  static void acknowledge(const std::shared_ptr<Assignments>& state,
      const std::shared_ptr<Assignment>& lease, const std::string& topic,
      std::uint32_t partition, std::int64_t offset, bool commit) {
    struct Receipt {
      bool done{};
      rd_kafka_resp_err_t error{};
      static void complete(rd_kafka_t*, rd_kafka_resp_err_t error,
                           rd_kafka_topic_partition_list_t* offsets, void* opaque) noexcept {
        auto& self = *static_cast<Receipt*>(opaque);
        self.error = error;
        if (!self.error && offsets) {
          for (int i = 0; i < offsets->cnt; ++i)
            if (offsets->elems[i].err) { self.error = offsets->elems[i].err; break; }
        }
        self.done = true; // served only by this operation's private queue
      }
    } receipt;
    std::shared_ptr<rd_kafka_t> native;
    std::unique_ptr<rd_kafka_queue_t, decltype(&rd_kafka_queue_destroy)> queue{
        nullptr, &rd_kafka_queue_destroy};
    const auto current = [&] {
      const auto found = state->partitions.find(static_cast<std::int32_t>(partition));
      return state->consumer && !lease->stop.stop_requested() && !lease->failed &&
             found != state->partitions.end() && found->second == lease;
    };
    {
      std::lock_guard lock(state->mutex);
      if (!current()) throw std::runtime_error("Kafka message belongs to a revoked assignment");
      if (commit && lease->commitPending)
        throw std::runtime_error("Kafka partition already has an explicit commit pending");
      native = state->consumer;
      auto* offsets = rd_kafka_topic_partition_list_new(1);
      auto* entry = rd_kafka_topic_partition_list_add(offsets, topic.c_str(), static_cast<std::int32_t>(partition));
      entry->offset = offset + 1;
      if (commit) queue.reset(rd_kafka_queue_new(native.get()));
      // The lock protects the generation check through native enqueue only.
      // No network wait, callback execution, or coroutine suspension under it.
      const auto status = commit
          ? rd_kafka_commit_queue(native.get(), offsets, queue.get(), &Receipt::complete, &receipt)
          : rd_kafka_offsets_store(native.get(), offsets);
      const auto itemStatus = offsets->elems[0].err;
      rd_kafka_topic_partition_list_destroy(offsets);
      if (!commit && itemStatus) throw std::runtime_error(std::string{"Kafka acknowledge: "} + rd_kafka_err2str(itemStatus));
      if (status) throw std::runtime_error(std::string{"Kafka acknowledge: "} + rd_kafka_err2str(status));
      if (!commit) return;
      lease->commitPending = true;
    }
    // Existing blocking executor owns the receipt and native handle through
    // completion. Revocation/mark/poll remain free to progress concurrently.
    while (!receipt.done) rd_kafka_queue_poll_callback(queue.get(), 100);
    {
      std::lock_guard lock(state->mutex);
      lease->commitPending = false;
      if (!current()) throw std::runtime_error("Kafka assignment revoked during commit");
    }
    if (receipt.error)
      throw std::runtime_error(std::string{"Kafka acknowledge: "} + rd_kafka_err2str(receipt.error));
  }

  void rememberError(std::exception_ptr error) noexcept {
    std::lock_guard lock(errorMutex_);
    if (!error_) error_ = std::move(error);
  }

  std::exception_ptr takeError() noexcept {
    std::lock_guard lock(errorMutex_);
    return std::exchange(error_, {});
  }

  struct KafkaDeleter final {
    void operator()(rd_kafka_t* value) const noexcept {
      if (value) rd_kafka_destroy(value);
    }
  };

  struct MessageDeleter final {
    void operator()(rd_kafka_message_t* value) const noexcept {
      if (value) rd_kafka_message_destroy(value);
    }
  };

  static void SetConfig(rd_kafka_conf_t* config, const char* name,
                        const std::string& value) {
    char error[512]{};
    if (rd_kafka_conf_set(config, name, value.c_str(), error, sizeof(error)) !=
        RD_KAFKA_CONF_OK) {
      throw std::invalid_argument(std::string{"Kafka config "} + name +
                                  ": " + error);
    }
  }

  static std::string CopyBytes(const void* data, std::size_t size) {
    if (!data || size == 0) return {};
    return {static_cast<const char*>(data), size};
  }

  static servicelib::detail::KafkaHeaders CopyHeaders(
      const rd_kafka_message_t* message, bool tracingEnabled) {
    servicelib::detail::KafkaHeaders result;
    rd_kafka_headers_t* headers{};
    if (!message || rd_kafka_message_headers(message, &headers) !=
                        RD_KAFKA_RESP_ERR_NO_ERROR ||
        !headers) {
      return result;
    }
    for (std::size_t index = 0;; ++index) {
      const char* name{};
      const void* value{};
      std::size_t size{};
      if (rd_kafka_header_get_all(headers, index, &name, &value, &size) !=
          RD_KAFKA_RESP_ERR_NO_ERROR) {
        break;
      }
      if (!name) continue;
      std::string key{name};
      // Reserved propagation names are ASCII case-insensitive on the wire.
      // Canonicalize names only; preserve the original value bytes and filter
      // out non-reserved headers exactly as before.
      for (char& character : key) {
        if (character >= 'A' && character <= 'Z')
          character = static_cast<char>(character + ('a' - 'A'));
      }
      if (key != "x-stream-id" &&
          (!tracingEnabled ||
           (key != "x-trace" && key != "traceparent" &&
            key != "tracestate" && key != "baggage"))) {
        continue;
      }
      result[std::move(key)] = CopyBytes(value, size);
    }
    return result;
  }

  static bool IsTransientError(rd_kafka_resp_err_t error) noexcept {
    switch (error) {
      case RD_KAFKA_RESP_ERR__TRANSPORT:
      case RD_KAFKA_RESP_ERR__RESOLVE:
      case RD_KAFKA_RESP_ERR__UNKNOWN_TOPIC:
      case RD_KAFKA_RESP_ERR__ALL_BROKERS_DOWN:
      case RD_KAFKA_RESP_ERR__TIMED_OUT:
      case RD_KAFKA_RESP_ERR__WAIT_COORD:
      case RD_KAFKA_RESP_ERR__IN_PROGRESS:
      case RD_KAFKA_RESP_ERR__TIMED_OUT_QUEUE:
      case RD_KAFKA_RESP_ERR_REQUEST_TIMED_OUT:
      case RD_KAFKA_RESP_ERR_UNKNOWN_TOPIC_OR_PART:
      case RD_KAFKA_RESP_ERR_LEADER_NOT_AVAILABLE:
      case RD_KAFKA_RESP_ERR_NETWORK_EXCEPTION:
      case RD_KAFKA_RESP_ERR_COORDINATOR_LOAD_IN_PROGRESS:
      case RD_KAFKA_RESP_ERR_NOT_COORDINATOR:
        return true;
      default:
        return false;
    }
  }

  Context owner_;
  RestoreCheckpoint restore_;
  bool restoring_{};
  std::shared_ptr<Assignments> assignments_ = std::make_shared<Assignments>();
  IRuntimeEnvironment& environment_;
  int endpointId_;
  int connectorId_;
  std::string topic_;
  bool tracingEnabled_;
  telemetry::LibrdkafkaStatistics statistics_;
  std::shared_ptr<rd_kafka_t> consumer_;
  std::map<std::uint32_t, std::unique_ptr<PartitionLane>> lanes_;
  std::mutex errorMutex_;
  std::exception_ptr error_;
  std::atomic<bool> started_{false};
  std::atomic<bool> stopRequested_{false};
  std::atomic<bool> running_{false};
};

namespace detail {

class ProducerAdapter final {
 public:
  using Consumer = std::function<boost::asio::awaitable<void>(MessageContext, Payload<ConsumerMessage>)>;
  using ErrorConsumer = std::function<boost::asio::awaitable<void>(Context, std::exception_ptr)>;
  ProducerAdapter(ConsumerClient& client, IRuntimeEnvironment& environment,
                  std::string connector, std::string endpoint)
      : client_(client), tracingEnabled_(environment.getTracing() != nullptr),
        observations_(std::make_shared<servicelib::detail::SourceMetrics>(
            environment.getMetrics(), "kafka", connector, endpoint)) {}

  boost::asio::awaitable<void> start(Context context, Consumer consumer, ErrorConsumer onError, RestoreCheckpoint restore) {
    co_await boost::asio::this_coro::reset_cancellation_state(boost::asio::disable_cancellation());
    struct Completion final {
      servicelib::detail::SingleUseEvent done;
      std::exception_ptr error;
    };
    auto completion = std::make_shared<Completion>();
    auto executor = co_await boost::asio::this_coro::executor;
    // The third-party polling API is explicitly blocking. Only this dedicated
    // thread and its partition lanes may wait on futures, never Asio workers.
    std::thread polling([client = &client_, tracingEnabled = tracingEnabled_, observations = observations_,
                         owner = std::move(context),
                         consumer = std::move(consumer), onError = std::move(onError), restore = std::move(restore), executor, completion] {
      try {
        client->start(owner, std::move(restore), [owner, tracingEnabled, consumer, executor, observations](ConsumerMessage message) {
          observations->observe("received");
          auto context = servicelib::detail::ContextFromKafkaHeaders(
              MessageContext{owner}.withExternalCancellation(message.assignmentToken()), message.headers(), tracingEnabled);
          boost::asio::co_spawn(executor,
              consumer(std::move(context), Payload<ConsumerMessage>::make(std::move(message))),
              boost::asio::use_future).get();
        }, [owner, onError, executor](std::exception_ptr error) {
          boost::asio::co_spawn(executor, onError(owner, std::move(error)),
                               boost::asio::use_future).get();
        });
      } catch (...) {
        completion->error = std::current_exception();
      }
      completion->done.Send();
    });
    co_await completion->done.AsyncWait();
    co_await servicelib::detail::RunBlocking([&polling] { polling.join(); });
    if (completion->error) std::rethrow_exception(completion->error);
  }
  boost::asio::awaitable<void> stop(Context) {
    co_await servicelib::detail::RunBlocking([client = &client_] { client->stop(); });
  }

 private:
  ConsumerClient& client_;
  bool tracingEnabled_{};
  std::shared_ptr<servicelib::detail::SourceMetrics> observations_;
};

template <typename Handler, typename T, typename R, typename E>
class HandlerAdapter final {
 public:
  using State = typename Handler::State;
  explicit HandlerAdapter(Handler handler) : handler_(std::move(handler)) {}

  std::optional<CheckpointOffsets> restoreCheckpoint(MessageContext context, SourceStreamContext<T, R, E>& stream) {
    return handler_.restoreCheckpoint(std::move(context), stream);
  }
  int concurrency(SourceStreamContext<T, R, E>& context) {
    return handler_.concurrency(context);
  }
  boost::asio::awaitable<void> onError(
      MessageContext context, SourceStreamContext<T, R, E>& stream,
      std::exception_ptr error) {
    return handler_.onError(std::move(context), stream, std::move(error));
  }
  boost::asio::awaitable<BeginResult<State>> beginRequest(MessageContext context,
                                  SourceStreamContext<T, R, E>& stream) {
    return handler_.beginRequest(std::move(context), stream);
  }
  boost::asio::awaitable<void> consumeMessage(
      MessageContext context, SourceStreamContext<T, R, E>& stream,
      State& state, const ConsumerMessage& message,
      ResultContext<State, T, R, E> result) {
    return handler_.consumeMessage(std::move(context), stream, state, message,
                            std::move(result));
  }
  boost::asio::awaitable<std::string> getMessageId(MessageContext context,
                           SourceStreamContext<T, R, E>& stream, State& state,
                           const R& value) {
    return handler_.getMessageId(std::move(context), stream, state, value);
  }
  boost::asio::awaitable<void> endRequest(MessageContext context, SourceStreamContext<T, R, E>& stream,
                  std::exception_ptr error, State& state) {
    return handler_.endRequest(std::move(context), stream, error, state);
  }

 private:
  Handler handler_;
};

}  // namespace detail

template <typename T, typename R, typename Handler,
          typename E = std::exception_ptr>
class Endpoint final {
 public:
  using Adapter = detail::HandlerAdapter<Handler, T, R, E>;
  using Implementation =
      detail::EndpointState<T, R, Adapter, E, ConsumerMessage,
                            detail::ProducerAdapter>;
  using Output = typename SourceStreamContext<T, R, E>::Output;
  using ErrorOutput = typename SourceStreamContext<T, R, E>::ErrorOutput;

  template <typename InputStreamType>
  static std::shared_ptr<Endpoint> make(
      IRuntimeEnvironment& environment,
      InputStreamType& input, ConsumerClient& consumer,
      Handler handler) {
    auto endpoint = std::shared_ptr<Endpoint>(new Endpoint(
        environment, input.getEndpointId(),
        static_cast<int>(input.getConfigId()), consumer, std::move(handler),
        [input = &input](MessageContext context, Payload<T> value) {
          return input->consume(std::move(context), std::move(value));
        },
        input.getResultStream() != nullptr,
        [input = &input](MessageContext context, Payload<E> error) {
          return input->consumeError(std::move(context), std::move(error));
        }));
    endpoint->implementation_.bindStream(input);
    if (input.getResultStream() != nullptr) {
      auto* endpointObserver = endpoint.get();
      input.setResultConsumer(
          [endpointObserver](MessageContext context, Payload<R> result) {
            return endpointObserver->consumeResult(std::move(context),
                                            std::move(result));
          });
    }
    return endpoint;
  }

 private:
  Endpoint(IRuntimeEnvironment& environment, int endpointId,
           int streamConfigId, ConsumerClient& consumer, Handler handler,
           Output output, bool hasResult, ErrorOutput errorOutput = {})
      : producer_(consumer, environment, connectorConfig(environment, endpointId).name,
                  endpointConfig(environment, endpointId).name),
        environment_(environment),
        endpointId_(endpointId),
        implementation_(
            environment, endpointId, streamConfigId, producer_,
            Adapter{std::move(handler)}, std::move(output), hasResult,
            connectorConfig(environment, endpointId).name,
            endpointConfig(environment, endpointId).name,
            std::move(errorOutput)) {}

 public:
  boost::asio::awaitable<void> start(Context context) {
    const auto endpoint = endpointConfig(environment_, endpointId_);
    if (!endpoint.enabled) co_return;
    co_await servicelib::detail::RunBlocking(
        [connector = connectorConfig(environment_, endpointId_), endpoint] {
          servicelib::detail::EnsureKafkaTopic(connector, endpoint);
        });
    co_await implementation_.start(std::move(context));
    started_ = true;
  }
  boost::asio::awaitable<void> stop(Context context) {
    if (!started_) co_return;
    co_await implementation_.stop(std::move(context));
    started_ = false;
  }
  boost::asio::awaitable<void> consumeResult(MessageContext context, Payload<R> payload) {
    return implementation_.consumeResult(std::move(context), std::move(payload));
  }

 private:
  static config::KafkaEndpointConfig endpointConfig(
      const IRuntimeEnvironment& environment, int endpointId) {
    const auto runtime = environment.getRuntimeConfigSnapshot();
    const auto value =
        runtime ? runtime->GetEndpointConfigByID(endpointId) : std::nullopt;
    const auto* result =
        value ? value->As<config::KafkaEndpointConfig>() : nullptr;
    if (!result || result->topic.empty()) {
      throw std::invalid_argument(
          "Kafka endpoint config not found or topic empty");
    }
    return *result;
  }

  static config::KafkaDataConnectorConfig connectorConfig(
      const IRuntimeEnvironment& environment, int endpointId) {
    const auto runtime = environment.getRuntimeConfigSnapshot();
    const auto endpoint = endpointConfig(environment, endpointId);
    const auto value = runtime->GetDataConnectorByID(endpoint.idDataConnector);
    const auto* result =
        value ? value->As<config::KafkaDataConnectorConfig>() : nullptr;
    if (!result)
      throw std::invalid_argument("Kafka connector config not found");
    return *result;
  }

  detail::ProducerAdapter producer_;
  IRuntimeEnvironment& environment_;
  int endpointId_{};
  bool started_{};
  Implementation implementation_;
};

}  // namespace servicelib::datasource::kafka
