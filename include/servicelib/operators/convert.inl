// Part of class Stream<_Tp, _Cp, _Context> — included by stream.hpp

  template <typename _TTp, typename _CCp>
  class Convert : public Stream<_TTp, _CCp, _Context> {
   protected:
    Convert() = default;
    ~Convert() override = default;

    template <typename T>
    explicit Convert(unique_ptr<T> consumer)
        : Stream<_TTp, _CCp, _Context>(std::move(consumer)) {}
  };

  template <typename _TTp, typename _CCp>
  class ConvertImpl final : public Convert<_TTp, _CCp>, public virtual StreamConsumer<_Tp> {
    template <typename, typename>
    friend class StreamExecutionEnvironment;
    template <typename, typename, typename>
    friend class Stream;
    friend class StreamBuilderContext;


   public:
    using Convert<_TTp, _CCp>::consume;

    [[nodiscard]] boost::asio::awaitable<void> consume(MessageContext ctx, Payload<_Tp> payload) override {
      tracing::ActiveSpan activeSpan;
      if (this->getStreamTracer() && tracing::SamplingEnabled(ctx)) {
        activeSpan = tracing::StartStreamSpan(ctx, *this, "stream.convert");
      }
      if (this->hasConsumer()) {
        if constexpr (std::is_same_v<_Tp, _TTp>) {
          co_await this->context().template consume<_TTp>(
              std::move(ctx), *this, *this->consumer(), std::move(payload));
        } else {
          co_await this->context().template consume<_TTp>(
              std::move(ctx), *this, *this->consumer(),
              Payload<_TTp>::make(static_cast<_TTp>(std::as_const(payload).get())));
        }
      }
    }

    size_t getId() const noexcept override { return Convert<_TTp, _CCp>::getId(); }

    const std::string& getName() const noexcept override { return Convert<_TTp, _CCp>::getName(); }

   protected:
    ConvertImpl() noexcept = default;

    template <typename T>
    explicit ConvertImpl(unique_ptr<T> consumer) noexcept : Convert<_TTp, _CCp>(std::move(consumer)) {}

    // Go-aligned: config id + env; output serde (_TTp) is freshly resolved
    // (Go: runtime.MakeSerde[R](env)). The _Tp serde parameter is just
    // propagated as-is — Go has no serde slot for the input type of a
    // type-changing operator.
    explicit ConvertImpl(const servicelib::config::ConvertStreamConfig& cfg,
                                 serde::StreamSerde<_Tp>* serde,
                                 IRuntimeEnvironment* env)
        : Convert<_TTp, _CCp>() {
      this->setConfigIdentity(cfg);
      StreamConsumer<_Tp>::serde_     = serde;
      Convert<_TTp, _CCp>::resolveDefaultSerde();
      this->setEnv(env);
    }

    template <typename T>
    ConvertImpl(const servicelib::config::ConvertStreamConfig& cfg,
                        serde::StreamSerde<_Tp>* serde,
                        IRuntimeEnvironment* env,
                        unique_ptr<T> consumer)
        : Convert<_TTp, _CCp>(std::move(consumer)) {
      this->setConfigIdentity(cfg);
      StreamConsumer<_Tp>::serde_     = serde;
      Convert<_TTp, _CCp>::resolveDefaultSerde();
      this->setEnv(env);
    }

    static unique_ptr<ConvertImpl> make() { return unique_ptr<ConvertImpl>(new ConvertImpl()); }

    template <typename T>
    static auto make(unique_ptr<T> consumer) {
      return unique_ptr<ConvertImpl<_TTp, T>>(new ConvertImpl<_TTp, T>(std::move(consumer)));
    }

    static unique_ptr<ConvertImpl> make(const servicelib::config::ConvertStreamConfig& cfg,
                                                serde::StreamSerde<_Tp>* serde,
                                                IRuntimeEnvironment* env) {
      return unique_ptr<ConvertImpl>(new ConvertImpl(cfg, serde, env));
    }

    template <typename T>
    static auto make(const servicelib::config::ConvertStreamConfig& cfg,
                     serde::StreamSerde<_Tp>* serde,
                     IRuntimeEnvironment* env,
                     unique_ptr<T> consumer) {
      return unique_ptr<ConvertImpl<_TTp, T>>(new ConvertImpl<_TTp, T>(cfg, serde, env, std::move(consumer)));
    }

    bool hasConsumer() const noexcept override { return Convert<_TTp, _CCp>::hasConsumer(); }

    size_t buildTopology(StreamBuilderContext& ctx, size_t id, StreamBuilderContext::TIdsList* splitConsumerIds,
                         bool skip) override {
      ctx.buildTopology(*this, id);
      if (splitConsumerIds != nullptr) {
        splitConsumerIds->emplace_back(id);
      }
      return this->buildTopologyCommon(ctx, id, nullptr, skip);
    }

    void verifyTopology(StreamVerifyContext& ctx) const override { Convert<_TTp, _CCp>::verifyTopology(ctx); }

    void printTopology(TopologyPrinter& tp, std::unordered_set<size_t>& visited) const override {
      Convert<_TTp, _CCp>::printTopology(tp, visited);
    }

    const StreamBase& getConsumer() const override { return Convert<_TTp, _CCp>::getConsumer(); }

    StreamBase& getConsumer() override { return Convert<_TTp, _CCp>::getConsumer(); }

    const StreamBase& getBase() const noexcept override { return Convert<_TTp, _CCp>::getBase(); }

    StreamBase& getBase() noexcept override { return Convert<_TTp, _CCp>::getBase(); }

    const std::string_view& getType() const override { return StreamBuilderContext::getType<decltype(*this)>(); }

    std::string getCode() const override { return Convert<_TTp, _CCp>::getCode(); }

    static auto build(ConvertImpl& stream) {
      auto r = make();
      r->copySettings(stream);
      static_cast<StreamConsumer<_Tp>&>(*r).copyConsumerSettings(
          static_cast<const StreamConsumer<_Tp>&>(stream));
      return r;
    }

    template <typename T>
    static auto build(ConvertImpl& stream, unique_ptr<T> consumer) {
      auto r = make(std::move(consumer));
      r->copySettings(stream);
      static_cast<StreamConsumer<_Tp>&>(*r).copyConsumerSettings(
          static_cast<const StreamConsumer<_Tp>&>(stream));
      return r;
    }
  };
