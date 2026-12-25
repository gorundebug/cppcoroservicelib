#pragma once

#include <atomic>
#include <chrono>
#include <exception>
#include <functional>
#include <memory>
#include <mutex>
#include <optional>
#include <shared_mutex>
#include <stdexcept>
#include <string>
#include <unordered_map>
#include <utility>

#include <boost/asio/this_coro.hpp>
#include <grpcpp/server_context.h>

#include <servicelib/runtime/stream_tracing.hpp>
#include <servicelib/runtime/common.hpp>
#include <servicelib/runtime/config/dataconnector_types.hpp>
#include <servicelib/runtime/config/endpoint_types.hpp>
#include <servicelib/runtime/datasource.hpp>
#include <servicelib/runtime/environment/environment.hpp>
#include <servicelib/runtime/environment/tracing/tracing.hpp>
#include <servicelib/runtime/store/rotatingmap.hpp>
#include <servicelib/runtime/detail/grpc_context.hpp>
#include <servicelib/runtime/detail/http_types.hpp>
#include <servicelib/runtime/detail/sync.hpp>
#include <servicelib/runtime/detail/mutex.hpp>

namespace servicelib::datasource::grpc {

inline constexpr auto kPendingRotationInterval = std::chrono::seconds{30};

class RpcCancelledError final : public std::runtime_error {
 public:
  RpcCancelledError() : std::runtime_error("gRPC request cancelled") {}
};

inline MessageContext messageContext(::grpc::ServerContext& call,
                                     bool tracingEnabled = true) {
  return servicelib::grpc_transport::ExtractContext(call, tracingEnabled);
}

template <typename Res>
class Sender final {
 public:
  using Send = std::function<boost::asio::awaitable<void>(Res)>;

  explicit Sender(Send send, std::shared_ptr<tracing::Span> requestSpan = {})
      : send_(std::move(send)), span_(std::move(requestSpan)) {
    if (!send_) throw std::invalid_argument("gRPC sender is empty");
  }

  boost::asio::awaitable<void> send(Res value) {
    auto lock = co_await mu_.lock();
    if (!active_) throw std::runtime_error("gRPC stream is closed");
    try {
      co_await send_(std::move(value));
      if (auto* traceSpan = span_.get()) traceSpan->addEvent("send");
    } catch (...) {
      if (auto* traceSpan = span_.get()) {
        const auto message = tracing::ExceptionMessage(std::current_exception());
        tracing::SpanError(traceSpan, message);
        traceSpan->addEvent(
            "send.error", {tracing::Attribute::String("error", message)});
      }
      throw;
    }
  }

  boost::asio::awaitable<void> close() {
    auto lock = co_await mu_.lock();
    active_ = false;
  }

 private:
  servicelib::detail::Mutex mu_;
  Send send_;
  std::shared_ptr<tracing::Span> span_;
  bool active_{true};
};

template <typename State, typename T, typename Res, typename R,
          typename E = std::exception_ptr>
struct RequestState final {
  using StreamContext = servicelib::SourceStreamContext<T, R, E>;
  using Callback = std::function<boost::asio::awaitable<bool>(MessageContext, StreamContext&, State&,
                                      const R&, Sender<Res>&)>;

  RequestState(MessageContext contextValue, State stateValue,
               std::shared_ptr<Sender<Res>> senderValue,
               std::shared_ptr<tracing::Span> requestSpan)
      : context(std::move(contextValue)),
        state(std::move(stateValue)),
        sender(std::move(senderValue)),
        span(std::move(requestSpan)) {}

  MessageContext context;
  State state;
  std::shared_ptr<Sender<Res>> sender;
  std::shared_ptr<tracing::Span> span;
  servicelib::detail::SingleUseEvent done;
  std::atomic<bool> doneSent{false};
  std::atomic<bool> pendingInserted{false};
  servicelib::detail::SharedMutex lifetimeMutex;
  std::mutex callbacksMutex;
  std::unordered_map<std::string, std::shared_ptr<Callback>> callbacks;
};

template <typename State, typename T, typename Res, typename R,
          typename E = std::exception_ptr>
class ResultContext final {
 public:
  using Request = RequestState<State, T, Res, R, E>;
  using Callback = typename Request::Callback;

  ResultContext() = default;
  explicit ResultContext(std::shared_ptr<Request> request)
      : request_(std::move(request)) {}

  // The registered callable is retained and may be invoked concurrently.
  // Handlers must synchronize mutable captures, just as shared handler State.
  void setResultCallback(std::string messageId, Callback callback) {
    if (!request_) return;
    auto sharedCallback = std::make_shared<Callback>(std::move(callback));
    std::lock_guard lock(request_->callbacksMutex);
    request_->callbacks[std::move(messageId)] = std::move(sharedCallback);
  }

  void done() noexcept {
    if (!request_) return;
    bool expected = false;
    if (request_->doneSent.compare_exchange_strong(expected, true,
                                                   std::memory_order_acq_rel)) {
      if (auto* traceSpan = request_->span.get()) traceSpan->addEvent("done_called");
      request_->done.Send();
    }
  }

 private:
  std::shared_ptr<Request> request_;
};

class IEndpoint {
 public:
  virtual ~IEndpoint() = default;
  [[nodiscard]] virtual int id() const noexcept = 0;
  virtual void start(Context context) = 0;
  virtual boost::asio::awaitable<void> stop(Context context) = 0;
};

// Connector-level lifecycle owner. The generated userver service component
// registers its generated service with ugrpc and keeps the typed endpoints;
// this object owns only config-driven endpoint lifecycle, as in Go.
class DataSource final {
 public:
  template <typename Input>
  [[nodiscard]] static std::shared_ptr<DataSource> make(
      IRuntimeEnvironment& environment, const Input& input) {
    return std::shared_ptr<DataSource>(new DataSource(
        environment, connectorIdForEndpoint(environment, input.getEndpointId())));
  }

  [[nodiscard]] int id() const noexcept { return connectorId_; }
  [[nodiscard]] config::GrpcDataConnectorConfig config() const {
    const auto runtime = environment_.getRuntimeConfigSnapshot();
    const auto connector =
        runtime ? runtime->GetDataConnectorByID(connectorId_) : std::nullopt;
    const auto* grpc =
        connector ? connector->template As<config::GrpcDataConnectorConfig>()
                  : nullptr;
    if (!grpc) throw std::invalid_argument("gRPC datasource config not found");
    return *grpc;
  }
  void addEndpoint(std::shared_ptr<IEndpoint> endpoint) {
    if (!endpoint) throw std::invalid_argument("gRPC endpoint is null");
    const auto runtime = environment_.getRuntimeConfigSnapshot();
    const auto endpointConfig =
        runtime ? runtime->GetEndpointConfigByID(endpoint->id()) : std::nullopt;
    if (!endpointConfig ||
        endpointConfig->GetIdDataConnector() != connectorId_) {
      throw std::invalid_argument("gRPC endpoint belongs to another connector");
    }
    if (!endpoints_.emplace(endpoint->id(), std::move(endpoint)).second) {
      throw std::invalid_argument("duplicate gRPC endpoint id");
    }
  }
  [[nodiscard]] std::shared_ptr<IEndpoint> endpoint(int id) const {
    const auto it = endpoints_.find(id);
    return it == endpoints_.end() ? nullptr : it->second;
  }
  void start(Context context) {
    for (const auto& [_, endpoint] : endpoints_) endpoint->start(context);
  }
  boost::asio::awaitable<void> stop(Context context) {
    for (const auto& [_, endpoint] : endpoints_) co_await endpoint->stop(context);
  }

 private:
  DataSource(IRuntimeEnvironment& environment, int connectorId)
      : environment_(environment), connectorId_(connectorId) {
    static_cast<void>(config());
  }

  [[nodiscard]] static int connectorIdForEndpoint(
      IRuntimeEnvironment& environment, int endpointId) {
    const auto runtime = environment.getRuntimeConfigSnapshot();
    const auto endpoint =
        runtime ? runtime->GetEndpointConfigByID(endpointId) : std::nullopt;
    if (!endpoint) {
      throw std::invalid_argument("gRPC datasource endpoint config not found");
    }
    return endpoint->GetIdDataConnector();
  }

  IRuntimeEnvironment& environment_;
  int connectorId_;
  std::unordered_map<int, std::shared_ptr<IEndpoint>> endpoints_;
};

// Common typed endpoint implementation. The four mode-specific endpoint
// classes only define how requests are read and responses are written. This is
// the same split as datasource/grpc in Go.
template <typename Req, typename Res, typename T, typename R, typename Handler,
          typename E = std::exception_ptr>
class Endpoint : public IEndpoint {
 public:
  using State = typename Handler::State;
  using StreamContext = servicelib::SourceStreamContext<T, R, E>;
  using Request = RequestState<State, T, Res, R, E>;
  using ResultCtx = ResultContext<State, T, Res, R, E>;
  using Output = typename StreamContext::Output;
  using ErrorOutput = typename StreamContext::ErrorOutput;

 protected:
  Endpoint(IRuntimeEnvironment& environment, int endpointId,
           api::GrpcMethodType expectedMethod, Handler handler, Output output,
           bool hasResult, ErrorOutput errorOutput = {})
      : Endpoint(environment, endpointId, 0, expectedMethod, std::move(handler),
                 std::move(output), hasResult, std::move(errorOutput)) {}

  Endpoint(IRuntimeEnvironment& environment, int endpointId, int streamConfigId,
           api::GrpcMethodType expectedMethod, Handler handler, Output output,
           bool hasResult, ErrorOutput errorOutput = {})
      : environment_(environment),
        endpointId_(endpointId),
        tracingEngineAvailable_(environment.getTracing() != nullptr),
        streamIdentity_(resolveStreamIdentity(environment, streamConfigId)),
        endpointName_(endpointConfig().name),
        handler_(std::move(handler)),
        streamContext_(std::move(output), std::move(errorOutput)),
        hasResult_(hasResult),
        pending_(kPendingRotationInterval),
        metrics_(environment.getMetrics(), environment.getLogger(),
                 connectorConfig().name, endpointName_, "grpc") {
    const auto endpoint = endpointConfig();
    if (endpoint.grpcMethodType != expectedMethod) {
      throw std::invalid_argument("unexpected gRPC method type for endpoint " +
                                  endpoint.name);
    }
  }

 public:
  [[nodiscard]] int id() const noexcept override { return endpointId_; }
  void bindStream(StreamBase& stream) {
    streamContext_.bindStream(stream, environment_);
  }
  void start(Context context) override {
    pending_.start(std::move(context));
  }
  boost::asio::awaitable<void> stop(Context context) override {
    return pending_.stop(std::move(context));
  }

  [[nodiscard]] config::GrpcEndpointConfig endpointConfig() const {
    const auto config = environment_.getRuntimeConfigSnapshot();
    const auto endpoint =
        config ? config->GetEndpointConfigByID(endpointId_) : std::nullopt;
    const auto* grpc = endpoint
                           ? endpoint->template As<config::GrpcEndpointConfig>()
                           : nullptr;
    if (!grpc) throw std::invalid_argument("gRPC endpoint config not found");
    return *grpc;
  }

  [[nodiscard]] config::GrpcDataConnectorConfig connectorConfig() const {
    const auto config = environment_.getRuntimeConfigSnapshot();
    const auto endpoint = endpointConfig();
    const auto connector =
        config ? config->GetDataConnectorByID(endpoint.idDataConnector)
               : std::nullopt;
    const auto* grpc =
        connector ? connector->template As<config::GrpcDataConnectorConfig>()
                  : nullptr;
    if (!grpc) throw std::invalid_argument("gRPC connector config not found");
    return *grpc;
  }

  [[nodiscard]] tracing::ActiveSpan startTrace(MessageContext& context) {
    if (!tracingEngineAvailable_) return {};
    context = applyEndpointTracing(std::move(context));
    if (!tracing::SamplingEnabled(context)) return {};
    auto* tracingEngine = environment_.getTracing();
    if (!tracingEngine) {
      return {};
    }
    auto tracer = tracingEngine->tracer(environment_.getServiceName());
    if (!tracer) {
      return {};
    }
    return tracing::StartSpanInPlace(
        context, tracer.get(), "grpc.input",
        {
            tracing::Attribute::String("stream", streamIdentity_.name),
            tracing::Attribute::String("pipeline", streamIdentity_.pipeline),
            tracing::Attribute::String("component", streamIdentity_.component),
            tracing::Attribute::String("endpoint", endpointName_),
        });
  }

  boost::asio::awaitable<std::shared_ptr<Request>> begin(MessageContext context,
                                 std::shared_ptr<Sender<Res>> sender,
                                 std::shared_ptr<tracing::Span> span) {
    try {
      auto begin = co_await handler_.beginRequest(std::move(context), streamContext_);
      if (begin.context.streamId().empty()) {
        begin.context = std::move(begin.context).withStreamId(
            servicelib::http::NewStreamId());
      }
      auto request = std::make_shared<Request>(
          std::move(begin.context), std::move(begin.state), std::move(sender),
          std::move(span));
      if (auto* traceSpan = request->span.get()) traceSpan->addEvent("begin_request");
      if (request->span) {
        tracing::SpanAttrs(
            request->span.get(),
            {
                tracing::Attribute::String(
                    "stream_id", std::string{request->context.streamId()}),
                tracing::Attribute::Bool("has_result", hasResult_),
            });
      }
      co_return request;
    } catch (...) {
      const auto message = tracing::ExceptionMessage(std::current_exception());
      if (auto* traceSpan = span.get()) tracing::SpanError(traceSpan, message);
      if (auto* traceSpan = span.get()) traceSpan->addEvent("begin_request.error",
                         {tracing::Attribute::String("error", message)});
      metrics_.beginRequestFailed(message);
      throw;
    }
  }

  void activate(const std::shared_ptr<Request>& request) {
    // Reserve the RPC ID even without a result stream. set() rejects an
    // existing key atomically; a rejected request never owns that registration.
    pending_.set(std::string{request->context.streamId()}, request);
    request->pendingInserted.store(true, std::memory_order_release);
    if (hasResult_ && metrics_.enabled()) {
      metrics_.pendingAdd(request->context.streamId());
    }
  }

  boost::asio::awaitable<void> consume(std::shared_ptr<Request> request, const Req& value) {
    try {
      co_await handler_.consumeMessage(
          request->context, streamContext_, request->state, value,
          hasResult_ ? ResultCtx{request} : ResultCtx{}, *request->sender);
      if (auto* traceSpan = request->span.get()) traceSpan->addEvent("consume_message");
    } catch (...) {
      if (auto* traceSpan = request->span.get()) {
        const auto message = tracing::ExceptionMessage(std::current_exception());
        tracing::SpanError(traceSpan, message);
        traceSpan->addEvent(
            "consume_message.error",
            {tracing::Attribute::String("error", message)});
      }
      throw;
    }
  }

  boost::asio::awaitable<void> eof(std::shared_ptr<Request> request,
           std::optional<std::int64_t> messagesReceived = std::nullopt) {
    co_await handler_.eof(request->context, streamContext_, request->state);
    if (messagesReceived) {
      if (auto* traceSpan = 
          request->span.get()) traceSpan->addEvent("eof",
          {tracing::Attribute::Int64("messages_received", *messagesReceived)});
    } else {
      if (auto* traceSpan = request->span.get()) traceSpan->addEvent("eof");
    }
  }

  boost::asio::awaitable<void> waitDone(std::shared_ptr<Request> request) {
    if (hasResult_) {
      if (!request->done.IsReady()) {
        co_await request->done.AsyncWait(request->context);
      }
      if (request->context.cancelled() && !request->done.IsReady()) {
        throw RpcCancelledError{};
      }
      if (auto* traceSpan = request->span.get()) traceSpan->addEvent("done_received");
    }
  }

  void recordFailure(const std::shared_ptr<Request>& request,
                     const std::exception_ptr& error) {
    auto* traceSpan = request->span.get();
    if (!traceSpan) return;
    const auto message = tracing::ExceptionMessage(error);
    tracing::SpanError(traceSpan, message);
    if (request->context.cancelled()) {
      traceSpan->addEvent(
          "context_cancelled", {tracing::Attribute::String("error", message)});
    }
  }

  template <typename CompletionReady>
  boost::asio::awaitable<void> finish(std::shared_ptr<Request> request,
              std::exception_ptr& error, bool resultWaitFailed,
              CompletionReady completionReady) {
    co_await boost::asio::this_coro::reset_cancellation_state(
        boost::asio::disable_cancellation());
    auto lifetimeLock = co_await request->lifetimeMutex.lock();
    if (error && resultWaitFailed) {
      if (std::forward<CompletionReady>(completionReady)()) {
        error = nullptr;
        if (auto* traceSpan = request->span.get()) traceSpan->addEvent("done_received");
      } else {
        recordFailure(request, error);
      }
    }
    // Stop accepting results, but keep the ID reserved while EndRequest runs.
    // In particular, an EndRequest callback may itself deliver a late result;
    // consumeResult must discard it without waiting on this exclusive lock.
    const bool registered =
        request->pendingInserted.exchange(false, std::memory_order_acq_rel);
    std::exception_ptr endError;
    try {
      co_await handler_.endRequest(request->context, streamContext_, error,
                          request->state);
    } catch (...) {
      endError = std::current_exception();
    }
    co_await request->sender->close();
    if (registered) {
      static_cast<void>(pending_.pop(std::string{request->context.streamId()}));
      if (hasResult_ && metrics_.enabled()) {
        metrics_.pendingRemove(std::string{request->context.streamId()});
      }
    }
    if (endError) {
      if (auto* traceSpan = request->span.get()) {
        tracing::SpanError(traceSpan, tracing::ExceptionMessage(endError));
      }
      std::rethrow_exception(endError);
    }
    // EndRequest decides the final result, as in Go: returning recovers from
    // the error, throwing reports or replaces it.
    error = nullptr;
  }

  boost::asio::awaitable<void> finish(std::shared_ptr<Request> request,
              std::exception_ptr& error) {
    return finish(std::move(request), error, false, [] { return false; });
  }

  boost::asio::awaitable<void> consumeResult(MessageContext context, Payload<R> payload) {
    if (context.streamId().empty()) {
      metrics_.missingStreamId();
      co_return;
    }
    const std::string streamId{context.streamId()};
    if (!hasResult_) {
      metrics_.lateResult(streamId);
      co_return;
    }
    auto found = pending_.get(streamId);
    if (!found) {
      metrics_.lateResult(streamId);
      co_return;
    }
    auto request = *found;
    if (!request->pendingInserted.load(std::memory_order_acquire)) {
      metrics_.lateResult(streamId);
      co_return;
    }
    auto lifetimeLock = co_await request->lifetimeMutex.lock_shared();
    const auto current = pending_.get(streamId);
    if (!request->pendingInserted.load(std::memory_order_acquire) ||
        !current || *current != request) {
      metrics_.lateResult(streamId);
      if (auto* traceSpan = request->span.get()) traceSpan->addEvent("late_result");
      co_return;
    }
    const auto messageId = co_await handler_.getMessageId(context, streamContext_,
                                                 request->state, payload.get());
    std::shared_ptr<typename Request::Callback> callback;
    {
      std::lock_guard lock(request->callbacksMutex);
      const auto it = request->callbacks.find(messageId);
      if (it != request->callbacks.end()) callback = it->second;
    }
    if (!callback || !*callback) {
      metrics_.unknownMessageId(streamId, messageId);
      if (auto* traceSpan = request->span.get()) traceSpan->addEvent("unknown_message_id",
                         {tracing::Attribute::String("message_id", messageId)});
      co_return;
    }
    if (co_await (*callback)(std::move(context), streamContext_, request->state,
                 payload.get(), *request->sender)) {
      bool duplicate = false;
      {
        std::lock_guard lock(request->callbacksMutex);
        duplicate = request->callbacks.erase(messageId) == 0;
      }
      if (duplicate) {
        metrics_.duplicateMessageId(streamId, messageId);
        if (auto* traceSpan = 
            request->span.get()) traceSpan->addEvent("duplicate_message_id",
            {tracing::Attribute::String("message_id", messageId)});
      }
    }
    if (request->span) {
      if (auto* traceSpan = request->span.get()) traceSpan->addEvent("result_consumed",
                         {tracing::Attribute::String("message_id", messageId)});
    }
  }

  [[nodiscard]] bool hasResult() const noexcept { return hasResult_; }
  DataSourceEndpointMetrics& metrics() noexcept { return metrics_; }
  [[nodiscard]] bool tracingEnabled() const noexcept {
    return tracingEngineAvailable_;
  }

  [[nodiscard]] MessageContext applyEndpointTracing(
      MessageContext context) const {
    if (!tracingEngineAvailable_) return context;
    return ApplyDataSourceEndpointTracing(std::move(context), environment_,
                                          endpointId_);
  }

 private:
  static StreamTraceIdentity resolveStreamIdentity(
      const IRuntimeEnvironment& environment, int streamConfigId) {
    const auto runtime = environment.getRuntimeConfigSnapshot();
    if (!runtime || streamConfigId == 0) return {};
    const auto stream = runtime->GetStreamConfigByID(streamConfigId);
    return stream ? StreamTraceIdentity{stream->GetName(), stream->GetPipeline(), stream->GetComponent()}
                  : StreamTraceIdentity{};
  }

  IRuntimeEnvironment& environment_;
  int endpointId_;
  bool tracingEngineAvailable_;
  StreamTraceIdentity streamIdentity_;
  std::string endpointName_;

 protected:
  Handler handler_;
  StreamContext streamContext_;

 private:
  bool hasResult_;
  store::RotatingMap<std::string, std::shared_ptr<Request>> pending_;
  DataSourceEndpointMetrics metrics_;
};

template <typename Input, typename Endpoint, typename Handler>
class EndpointConsumer final {
 public:
  static std::shared_ptr<EndpointConsumer> make(
      IRuntimeEnvironment& environment, Input& input,
      Handler handler) {
    auto result = std::shared_ptr<EndpointConsumer>(new EndpointConsumer(
        environment, input, std::move(handler)));
    if (result->input_.getResultStream()) result->bindResult();
    return result;
  }

  [[nodiscard]] const std::shared_ptr<Endpoint>& endpoint() const noexcept {
    return endpoint_;
  }

 private:
  EndpointConsumer(IRuntimeEnvironment& environment,
                   Input& input, Handler handler)
      : input_(input),
        endpoint_(std::make_shared<Endpoint>(
            environment, input_.getEndpointId(), input_.getConfigId(),
            std::move(handler),
            [input = &input_](MessageContext context, auto payload) {
              return input->consume(std::move(context), std::move(payload));
            },
            input_.getResultStream() != nullptr,
            [input = &input_](MessageContext context, auto error) {
              return input->consumeError(std::move(context), std::move(error));
            })) {
    endpoint_->bindStream(input_);
  }

  void bindResult() {
    auto* endpointObserver = endpoint_.get();
    input_.setResultConsumer(
        [endpointObserver](MessageContext context, auto result) {
          return endpointObserver->consumeResult(std::move(context),
                                          std::move(result));
        });
  }

  Input& input_;
  std::shared_ptr<Endpoint> endpoint_;
};

}  // namespace servicelib::datasource::grpc
