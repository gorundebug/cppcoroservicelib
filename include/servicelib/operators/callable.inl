// The part shared by SubStream and Transaction: a stream without a producer whose
// result returns to the caller. Call receives the results of one invocation.
#pragma once

#include <memory>
#include <stdexcept>
#include <string>
#include <string_view>
#include <utility>

#include <boost/asio/awaitable.hpp>

#include <servicelib/runtime/common.hpp>

namespace servicelib {

template <typename T, typename R, typename Context, typename Call>
class CallableStream : public Stream<T, StreamConsumer<T>, Context> {
  class ResultLink final : public StreamConsumer<R>, public StreamBase {
   public:
    explicit ResultLink(CallableStream& entry) : key_(entry.key_) {
      this->copySettings(entry);
    }
    [[nodiscard]] boost::asio::awaitable<void> consume(MessageContext context,
                                                       Payload<R> value) override {
      if (auto call = context.localValue(key_)) co_await call->deliver(value.get());
    }
    size_t getId() const noexcept override { return StreamBase::getId(); }
    const std::string& getName() const noexcept override { return StreamBase::getName(); }

   private:
    bool hasConsumer() const noexcept override { return false; }
    const StreamBase& getConsumer() const override {
      throw std::logic_error("A result link has no consumer");
    }
    StreamBase& getConsumer() override {
      throw std::logic_error("A result link has no consumer");
    }
    const StreamBase& getBase() const noexcept override { return *this; }
    StreamBase& getBase() noexcept override { return *this; }
    const std::string_view& getType() const override {
      return StreamBuilderContext::getType<decltype(*this)>();
    }
    std::string getCode() const override { return {}; }
    size_t buildTopology(StreamBuilderContext& context, size_t id,
                         StreamBuilderContext::TIdsList* splitIds, bool) override {
      context.buildTopology(*this, id);
      if (splitIds) splitIds->push_back(id);
      if (this->getId() == 0) this->setId(id);
      return id;
    }
    void verifyTopology(StreamVerifyContext& context) const override {
      context.verify(*this);
    }
    void printTopology(TopologyPrinter& printer,
                       std::unordered_set<size_t>& visited) const override {
      if (visited.emplace(getId()).second) printer.printNode(printer.makeNode(*this));
    }
    ContextKey<Call> key_;
  };

 public:
  ~CallableStream() override = default;

  template <typename Consumer, typename SourceContext>
  void setSource(Stream<R, Consumer, SourceContext>& source) {
    if (resultSource_) throw std::logic_error(kind_ + " result source is already set");
    if (static_cast<const StreamBase*>(&source) == this) {
      throw std::logic_error(kind_ + " cannot be its own result source");
    }
    if (source.getEnv() != this->getEnv()) {
      throw std::logic_error(kind_ + " result source belongs to another service");
    }
    source.setConsumer(typename StreamBase::template unique_ptr<ResultLink>(new ResultLink(*this)));
    resultSource_ = &source;
  }

 protected:
  // `kind` names the operator in errors.
  template <typename Config>
  CallableStream(std::string kind, const Config& config, IRuntimeEnvironment& environment)
      : kind_(std::move(kind)) {
    this->setConfigIdentity(config);
    this->setEnv(&environment);
    this->resolveDefaultSerde();
  }

  [[nodiscard]] boost::asio::awaitable<void> consume(MessageContext, Payload<T>) override {
    throw std::logic_error(kind_ + " invocation requires a collector");
    co_return;
  }

  void checkBuilt() const {
    if (!resultSource_ || !this->hasConsumer()) {
      throw std::logic_error(kind_ + " body and result source must be configured");
    }
  }

  // Runs the body. Its results reach `call`.
  [[nodiscard]] boost::asio::awaitable<void> invoke(MessageContext context, Payload<T> value,
                                                    std::shared_ptr<Call> call,
                                                    std::string_view spanName) {
    auto child = context.withLocalValue(key_, call);
    tracing::ActiveSpan activeSpan;
    if (this->getStreamTracer() && tracing::SamplingEnabled(child)) {
      activeSpan = tracing::StartStreamSpan(child, *this, spanName);
    }
    co_await this->context().template consume<T>(
        std::move(child), *this, *this->consumer(), std::move(value));
  }

  size_t buildTopology(StreamBuilderContext& context, size_t id,
                       StreamBuilderContext::TIdsList*, bool skip) override {
    context.buildTopology(*this, id);
    return this->buildTopologyCommon(context, id, nullptr, skip);
  }

  void verifyTopology(StreamVerifyContext& context) const override {
    checkBuilt();
    Stream<T, StreamConsumer<T>, Context>::verifyTopology(context);
  }

 private:
  std::string kind_;
  ContextKey<Call> key_;
  StreamBase* resultSource_{nullptr};
};

}  // namespace servicelib
