// Part of class Stream<_Tp, _Cp, _Context> — included by stream.hpp.
  template <typename R, typename S, typename Function>
  class CallGroupImpl final : public Stream<R, StreamConsumer<R>, _Context>, public virtual StreamConsumer<_Tp> {
    using Base = Stream<R, StreamConsumer<R>, _Context>;
    using Call = GroupCall<_Tp, S>;
    using Settings = detail::CallGroupSettings;
    using State = std::atomic<std::shared_ptr<const Settings>>;
    template <typename, typename, typename> friend class Stream;
    template <typename, typename> friend class Collector;

    static constexpr bool CanStop = requires(Function& f, MessageContext ctx, const _Tp& value, const S& results) {
      { f.done(ctx, value, results) } -> std::same_as<bool>;
    };
    Function& function_;
    std::vector<Call> calls_;
    std::shared_ptr<State> settings_;

    CallGroupImpl(const config::CallGroupStreamConfig& cfg, serde::StreamSerde<_Tp>* serde,
                  IRuntimeEnvironment* env, Function& fn, std::vector<Call> calls)
        : function_(fn), calls_(std::move(calls)), settings_(std::make_shared<State>()) {
      if (calls_.empty()) throw std::invalid_argument("CallGroup has no calls");
      const bool ordered = std::any_of(calls_.begin(), calls_.end(), [](const auto& call) { return call.ordered; });
      settings_->store(std::make_shared<Settings>(detail::parseCallGroupConfig(cfg, ordered, CanStop)));
      this->setConfigIdentity(cfg);
      StreamConsumer<_Tp>::serde_ = serde;
      Base::resolveDefaultSerde();
      this->setEnv(env);
      auto& maker = env->configListenerEnvironment("stream", cfg.id, cfg.name);
      for (const auto& call : calls_) maker.registerSubStreamCall(*call.entry);
      const auto parse = [id = cfg.id, ordered](const auto& snapshot) {
        const auto stream = snapshot->GetStreamConfigByID(id);
        const auto* group = stream ? stream->template As<config::CallGroupStreamConfig>() : nullptr;
        if (!group) throw std::invalid_argument("CallGroup missing or changed type");
        return detail::parseCallGroupConfig(*group, ordered, CanStop);
      };
      maker.registerConfigListener({
        [parse](auto snapshot) -> std::optional<std::string> {
          try { (void)parse(snapshot); return std::nullopt; }
          catch (const std::exception& error) { return error.what(); }
        },
        [parse, state = settings_](auto snapshot) { state->store(std::make_shared<Settings>(parse(snapshot))); }
      });
    }

    static auto make(const config::CallGroupStreamConfig& cfg, serde::StreamSerde<_Tp>* serde,
                     IRuntimeEnvironment* env, Function& fn, std::vector<Call> calls) {
      return unique_ptr<CallGroupImpl>(new CallGroupImpl(cfg, serde, env, fn, std::move(calls)));
    }

   public:
    using Base::consume;
    [[nodiscard]] boost::asio::awaitable<void> consume(MessageContext ctx, Payload<_Tp> payload) override {
      tracing::ActiveSpan activeSpan;
      if (this->getStreamTracer() && tracing::SamplingEnabled(ctx))
        activeSpan = tracing::StartStreamSpan(ctx, *this, "stream.callgroup");
      const auto settings = settings_->load();
      S results{};
      {
        detail::CallGroupContext group(ctx, settings->timeout);
        detail::Mutex finishMutex;
        const auto& value = std::as_const(payload).get();
        const auto run = [&](const Call& call) -> boost::asio::awaitable<void> {
          auto write = co_await call.run(group, value, results);
          auto lock = co_await finishMutex.lock();
          write(results);
          if constexpr (CanStop) {
            if (settings->stopEarly && !group.error() && function_.done(group.context, value, std::as_const(results))) group.stop();
          }
        };
        if (settings->sequential) {
          for (const auto& call : calls_) co_await run(call);
        } else {
          detail::SingleUseEvent allDone;
          std::atomic<std::size_t> pending{1};
          std::atomic_flag failureRecorded{};
          std::exception_ptr failure;
          const auto complete = [&](std::exception_ptr error) {
            // Only the first failing completion writes failure. The pending
            // counter publishes it before the parent resumes.
            if (error && !failureRecorded.test_and_set(std::memory_order_relaxed)) {
              failure = std::move(error);
            }
            if (pending.fetch_sub(1, std::memory_order_acq_rel) == 1) allDone.Send();
          };
          auto executor = co_await boost::asio::this_coro::executor;
          for (const auto& call : calls_) {
            pending.fetch_add(1, std::memory_order_relaxed);
            try { boost::asio::co_spawn(executor, run(call), complete); }
            catch (...) { complete(std::current_exception()); group.stop(); break; }
          }
          complete({});
          // Do not release the results or collector while child coroutines are running.
          co_await boost::asio::this_coro::reset_cancellation_state(boost::asio::disable_cancellation());
          co_await allDone.AsyncWait();
          if (failure) std::rethrow_exception(failure);
        }
      }
      co_await function_.results(ctx, std::as_const(payload).get(), std::as_const(results), Collector<R, CallGroupImpl>(*this));
    }

    size_t getId() const noexcept override { return Base::getId(); }
    const std::string& getName() const noexcept override { return Base::getName(); }
    bool hasConsumer() const noexcept override { return Base::hasConsumer(); }
    const StreamBase& getConsumer() const override { return Base::getConsumer(); }
    StreamBase& getConsumer() override { return Base::getConsumer(); }
    const StreamBase& getBase() const noexcept override { return Base::getBase(); }
    StreamBase& getBase() noexcept override { return Base::getBase(); }
    const std::string_view& getType() const override { return StreamBuilderContext::getType<decltype(*this)>(); }
    std::string getCode() const override { return Base::getCode(); }
    size_t buildTopology(StreamBuilderContext& ctx, size_t id, StreamBuilderContext::TIdsList* splitConsumerIds, bool skip) override {
      ctx.buildTopology(*this, id);
      if (splitConsumerIds) splitConsumerIds->emplace_back(id);
      return this->buildTopologyCommon(ctx, id, nullptr, skip);
    }
    void verifyTopology(StreamVerifyContext& ctx) const override { Base::verifyTopology(ctx); }
    void printTopology(TopologyPrinter& tp, std::unordered_set<size_t>& visited) const override { Base::printTopology(tp, visited); }

   protected:
    [[nodiscard]] boost::asio::awaitable<void> produce(MessageContext ctx, R value) {
      if (this->hasConsumer()) co_await this->context().template consume<R>(std::move(ctx), *this, *this->consumer(), Payload<R>::make(std::move(value)));
    }
  };
