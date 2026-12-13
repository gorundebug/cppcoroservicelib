/*
 * environment.hpp
 * C++ streams API — service-wide runtime environment accessor
 *
 * Copyright (c) 2024 Sergey Alexeev
 * Email: sergeyalexeev@yahoo.com
 *
 *  Licensed under the MIT License. See the
 * [LICENSE](https://opensource.org/licenses/MIT) file for details.
 */
#pragma once

#include <functional>
#include <memory>
#include <string>

#include <servicelib/runtime/config/config.hpp>
#include <servicelib/runtime/pool/pool.hpp>
#include <servicelib/runtime/environment/log/log.hpp>
#include <servicelib/runtime/environment/metrics/metrics.hpp>
#include <servicelib/runtime/environment/tracing/tracing.hpp>

namespace servicelib {

class StreamBase;

// Service-scoped dependencies shared by runtime components. Go analog:
// environment.ServiceEnvironment. Configs are exposed only as owning
// snapshots so a concurrent reload cannot invalidate a borrowed pointer.
class IServiceEnvironment {
 public:
  virtual ~IServiceEnvironment() { closeConfigListeners(); }

  // Register a synchronous service-lifetime listener; no initial replay.
  // VerifyConfig is pure: validate without active-state mutation, external resource
  // creation or retained preparation. All listeners verify before any apply;
  // any verification error/panic rejects the candidate without application.
  // ApplyConfig receives the same immutable candidate and may repeat deterministic
  // parsing. It has no error return and must not fail. The developer owns atomic
  // publication within the node and resource lifetimes. No cleanup/rollback hooks
  // or request-wide generation consistency are provided. Never silently ignore an
  // unexpected apply failure; it is a programming contract violation.
  // Example (parseSettings is pure; state is atomic<shared_ptr<const Settings>>):
  // env.registerConfigListener({
  //   [](auto cfg) -> std::optional<std::string> {
  //     try { (void)parseSettings(cfg); return std::nullopt; }
  //     catch (const std::exception& e) { return e.what(); }
  //   },
  //   [&state](auto cfg) { state.store(parseSettings(cfg)); } // errors propagate
  // });
  // Readers load once per coherent operation. See docs/config-listener-contract.md.
  void registerConfigListener(config::ConfigListener listener) {
    if (!listener.verifyConfig || !listener.applyConfig) throw std::invalid_argument("two-phase config listener required");
    std::call_once(config_listener_registration_, [this] {
      config::RuntimeConfigRegistry::RegisterListenerGroup(config_listeners_);
    });
    const auto index = listener_index_.fetch_add(1);
    auto scope = std::shared_ptr<metrics::MetricsScope>(getMetrics().scope("service",
        {{"service", getServiceName()}, {"node_kind", listener_kind_}, {"node", listener_name_},
         {"node_id", std::to_string(listener_id_)}, {"listener", std::to_string(index)}}));
    auto observed = std::shared_ptr<metrics::Int64Gauge>(scope->gauge("config_listener_observed_generation", "Latest verified generation"));
    auto applied = std::shared_ptr<metrics::Int64Gauge>(scope->gauge("config_listener_applied_generation", "Last applied generation"));
    if (auto snapshot = config::RuntimeConfigRegistry::Snapshot()) {
      observed->set(static_cast<std::int64_t>(snapshot->Generation())); applied->set(static_cast<std::int64_t>(snapshot->Generation()));
    }
    auto failure = [this, scope, index](auto snapshot, const char* phase, const char* event, const std::string& error) {
      scope->counter("config_listener_updates_total", "Configuration listener outcomes", {{"phase", phase}, {"event", event}})->inc();
      getLogger().warn("configuration listener failure", {log::Field::Str("service", getServiceName()),
          log::Field::Str("node", listener_name_), log::Field::Str("node_kind", listener_kind_),
          log::Field::Int64("node_id", listener_id_), log::Field::Int64("listener", static_cast<std::int64_t>(index)),
          log::Field::Int64("generation", static_cast<std::int64_t>(snapshot->Generation())), log::Field::Str("phase", phase), log::Field::Err(error)});
    };
    config_listeners_->Add({
      [verify = std::move(listener.verifyConfig), observed, failure](auto snapshot) -> std::optional<std::string> {
        observed->set(static_cast<std::int64_t>(snapshot->Generation()));
        std::optional<std::string> error;
        try { error = verify(snapshot); }
        catch (const std::exception& ex) { failure(snapshot, "verify", "panic", ex.what()); return ex.what(); }
        catch (...) { failure(snapshot, "verify", "panic", "unknown exception"); return "unknown exception"; }
        if (error) failure(snapshot, "verify", "error", *error);
        return error;
      },
      [apply = std::move(listener.applyConfig), applied, scope, failure](auto snapshot) {
        try { apply(snapshot); }
        catch (const std::exception& ex) { failure(snapshot, "apply", "panic", ex.what()); throw; }
        catch (...) { failure(snapshot, "apply", "panic", "unknown exception"); throw; }
        applied->set(static_cast<std::int64_t>(snapshot->Generation()));
        scope->counter("config_listener_updates_total", "Configuration listener outcomes", {{"phase", "apply"}, {"event", "success"}})->inc();
      }});
  }

  IServiceEnvironment& configListenerEnvironment(std::string kind, int id, std::string name);

  // Stable graph identity. Concrete service environments cache this value
  // while the graph is initialized so telemetry never reads configuration on
  // the message hot path.
  virtual const std::string& getServiceName() const noexcept {
    static const std::string empty;
    return empty;
  }

  virtual log::Logger& getLogger() = 0;
  virtual metrics::Metrics& getMetrics() = 0;
  // Nullable: no tracing configured for this service.
  virtual tracing::Tracing* getTracing() = 0;

 protected:
  void closeConfigListeners() {
    config_listeners_->Close();
    const std::lock_guard lock(maker_environments_mutex_);
    for (auto& child : maker_environments_) child->closeConfigListeners();
  }

 private:
  std::once_flag config_listener_registration_;
  std::atomic<std::size_t> listener_index_{};
  std::string listener_kind_{"service"}, listener_name_;
  int listener_id_{};
  std::mutex maker_environments_mutex_;
  std::vector<std::unique_ptr<IServiceEnvironment>> maker_environments_;
  std::shared_ptr<config::detail::ConfigListenerGroup> config_listeners_ =
      std::make_shared<config::detail::ConfigListenerGroup>();
};

inline IServiceEnvironment& IServiceEnvironment::configListenerEnvironment(std::string kind, int id, std::string name) {
  class Scoped final : public IServiceEnvironment {
   public:
    explicit Scoped(IServiceEnvironment& owner) : owner_(owner) {}
    ~Scoped() override { closeConfigListeners(); }
    const std::string& getServiceName() const noexcept override { return owner_.getServiceName(); }
    log::Logger& getLogger() override { return owner_.getLogger(); }
    metrics::Metrics& getMetrics() override { return owner_.getMetrics(); }
    tracing::Tracing* getTracing() override { return owner_.getTracing(); }
   private: IServiceEnvironment& owner_;
  };
  auto scoped = std::make_unique<Scoped>(*this);
  scoped->listener_kind_ = std::move(kind);
  scoped->listener_id_ = id;
  scoped->listener_name_ = std::move(name);
  const std::lock_guard lock(maker_environments_mutex_);
  auto& result = *scoped;
  maker_environments_.push_back(std::move(scoped));
  return result;
}

// Graph execution facilities layered on top of IServiceEnvironment. Go
// analog: the execution-related subset of runtime.RuntimeEnvironment.
class IRuntimeEnvironment : public IServiceEnvironment {
 public:
  ~IRuntimeEnvironment() override = default;

  virtual std::shared_ptr<const config::ServiceConfig>
  getServiceConfigSnapshot() const = 0;

  virtual std::shared_ptr<const config::RuntimeConfig>
  getRuntimeConfigSnapshot() const = 0;


  virtual pool::ITaskPool* getTaskPool(const std::string& name) = 0;
  virtual pool::IPriorityTaskPool* getPriorityTaskPool(
      const std::string& name) = 0;
  // Go: RuntimeEnvironment.Delay. Delay is service-wide and deliberately
  // exposed as an operation instead of leaking the concrete scheduler into
  // operators.
  virtual void delay(Context context, pool::IDelayPool::Duration duration,
                     std::function<boost::asio::awaitable<void>()> task) {
    static_cast<void>(context);
    static_cast<void>(duration);
    static_cast<void>(task);
    throw std::logic_error("runtime environment has no delay scheduler");
  }
  // Schedule one ParallelCall operation under the service graph lifetime.
  // The concrete execution environment must drain these operations before it
  // releases streams and callers.
  virtual void parallel(std::function<boost::asio::awaitable<void>()> task) {
    static_cast<void>(task);
    throw std::logic_error("runtime environment has no parallel scheduler");
  }
  // Go: RuntimeEnvironment.RegisterStream. The environment owns registered
  // root streams for the complete service lifetime.
  virtual void registerStream(std::shared_ptr<StreamBase> stream) {
    static_cast<void>(stream);
  }
};

}  // namespace servicelib
