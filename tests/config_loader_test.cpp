#include <servicelib/runtime/environment/environment.hpp>
#include <cassert>
#include <array>
#include <chrono>
#include <filesystem>
#include <fstream>
#include <stdexcept>
#include <string>
#include <thread>

#include <servicelib/api/serviceapi_parse.hpp>
#include <servicelib/runtime/config/loader.hpp>
#include <servicelib/runtime/testmetrics/testmetrics.hpp>

namespace {

struct TestConfig : servicelib::config::IConfig {
  std::string serviceName{"default"};
  int port{8080};
  int executors{2};
  int queueCapacity{64};
  std::string environment;
  YAML::Node additional;

  std::vector<const servicelib::config::ServiceConfig*> GetServices()
      const override { return {}; }
  std::vector<servicelib::config::StreamConfigRef> GetStreams()
      const override { return {}; }
  std::vector<servicelib::config::DataConnectorConfigRef> GetDataConnectors()
      const override { return {}; }
  std::vector<servicelib::config::EndpointConfigRef> GetEndpoints()
      const override { return {}; }
  std::vector<const servicelib::config::PoolConfig*> GetPools()
      const override { return {}; }
  std::vector<const servicelib::config::LinkConfig*> GetLinks()
      const override { return {}; }
  std::vector<const servicelib::config::ModuleConfig*> GetModules()
      const override { return {}; }
  std::vector<const servicelib::config::TypeConfig*> GetTypes()
      const override { return {}; }
};

struct TemporalTopologyConfig final : servicelib::config::IConfig {
  std::vector<const servicelib::config::ServiceConfig*> GetServices()
      const override { return {}; }
  std::vector<servicelib::config::StreamConfigRef> GetStreams()
      const override { return {}; }
  std::vector<servicelib::config::DataConnectorConfigRef> GetDataConnectors()
      const override { return {cronConnector, temporalConnector}; }
  std::vector<servicelib::config::EndpointConfigRef> GetEndpoints()
      const override { return {cronEndpoint, temporalEndpoint}; }
  std::vector<const servicelib::config::PoolConfig*> GetPools()
      const override { return {}; }
  std::vector<const servicelib::config::LinkConfig*> GetLinks()
      const override { return {}; }
  std::vector<const servicelib::config::ModuleConfig*> GetModules()
      const override { return {}; }
  std::vector<const servicelib::config::TypeConfig*> GetTypes()
      const override { return {}; }

  servicelib::config::CronDataConnectorConfig cronConnector;
  servicelib::config::TemporalDataConnectorConfig temporalConnector;
  servicelib::config::CronEndpointConfig cronEndpoint;
  servicelib::config::TemporalEndpointConfig temporalEndpoint;
};

TestConfig MakeConfig(servicelib::config::TypeTag<TestConfig>) {
  return {};
}

void ApplyConfig(const YAML::Node& value, TestConfig& config) {
  if (const auto service = value["service"]) {
    if (const auto field = service["name"]) {
      config.serviceName = field.as<std::string>();
    }
    if (const auto field = service["port"]) {
      config.port = field.as<int>();
    }
  }
  if (const auto pool = value["pool"]) {
    if (const auto field = pool["executorsCount"]) {
      config.executors = field.as<int>();
    }
    if (const auto field = pool["queueCapacity"]) {
      config.queueCapacity = field.as<int>();
    }
  }
  config.additional = YAML::Clone(value["additional"]);
}

void ApplyEnvironment(TestConfig& config) {
  config.environment = "production";
  if (config.executors <= 0) {
    throw std::invalid_argument("executorsCount must be positive");
  }
}

struct LargeConfig final : TestConfig {
  LargeConfig() {
    pool.name = "large-pool";
    pool.executorsCount = executors;
  }

  LargeConfig(LargeConfig&& other)
      : TestConfig(std::move(other)), pool(std::move(other.pool)),
        payload(std::move(other.payload)) {
    moves.fetch_add(1);
  }

  std::vector<const servicelib::config::PoolConfig*> GetPools()
      const override { return {&pool}; }

  inline static std::atomic<int> moves{0};
  servicelib::config::PoolConfig pool;
  std::array<char, 2 * 1024 * 1024> payload{};
};

LargeConfig MakeConfig(servicelib::config::TypeTag<LargeConfig>) {
  return LargeConfig{};
}

void ApplyConfig(const YAML::Node& value, LargeConfig& config) {
  ApplyConfig(value, static_cast<TestConfig&>(config));
}

void ApplyEnvironment(LargeConfig& config) {
  ApplyEnvironment(static_cast<TestConfig&>(config));
  config.pool.executorsCount = config.executors;
}

class TemporaryDirectory final {
 public:
  TemporaryDirectory() {
    const auto suffix = std::chrono::steady_clock::now().time_since_epoch().count();
    path_ = std::filesystem::temp_directory_path() /
            ("cppcoroservicelib-config-" + std::to_string(suffix));
    std::filesystem::create_directories(path_);
  }

  ~TemporaryDirectory() { std::filesystem::remove_all(path_); }

  std::filesystem::path Write(std::string_view name, std::string_view value) {
    const auto path = path_ / name;
    std::ofstream output(path, std::ios::binary | std::ios::trunc);
    output << value;
    if (!output) {
      throw std::runtime_error("cannot write test configuration");
    }
    return path;
  }

 private:
  std::filesystem::path path_;
};

using Loader = servicelib::config::ConfigLoader<TestConfig>;

Loader MakeLoader(const std::filesystem::path& base,
                  const std::filesystem::path& values,
                  servicelib::metrics::Metrics& metrics) {
  return Loader({.configPath = base.string(),
                 .overridePath = values.string()},
                {}, servicelib::log::NoopLogger::instance(), metrics,
                "orders");
}

}  // namespace

void TestConfigListenerPublication() {

  using namespace servicelib::config;
  const auto initial = detail::MakeRuntimeConfigSnapshot(std::make_shared<const TestConfig>());
  const auto next = detail::MakeRuntimeConfigSnapshot(std::make_shared<const TestConfig>());
  RuntimeConfigRegistry::Publish(initial);
  auto group = std::make_shared<detail::ConfigListenerGroup>();
  RuntimeConfigRegistry::RegisterListenerGroup(group);
  std::vector<std::string> calls;
  bool reject = true, panic_verify = false;
  group->Add({[&](auto snapshot) -> std::optional<std::string> {
    assert(snapshot == next); assert(RuntimeConfigRegistry::Snapshot() == initial);
    calls.push_back("verify:first");
    if (panic_verify) throw std::runtime_error("invalid");
    if (reject) return "invalid";
    return std::nullopt;
  }, [&](auto snapshot) { assert(snapshot == next); calls.push_back("apply:first"); }});
  group->Add({[&](auto) -> std::optional<std::string> { calls.push_back("verify:last"); return std::nullopt; },
              [&](auto) { calls.push_back("apply:last"); }});
  for (bool panic : {false,true}) {
    panic_verify = panic;
    bool rejected = false;
    try { RuntimeConfigRegistry::Publish(next); } catch (const std::invalid_argument&) { rejected = true; }
    assert(rejected); assert(RuntimeConfigRegistry::Snapshot() == initial);
    assert((calls == std::vector<std::string>{"verify:first","verify:last"})); calls.clear();
  }
  reject = false; panic_verify = false;
  RuntimeConfigRegistry::Publish(next);
  assert((calls == std::vector<std::string>{"verify:first","verify:last","apply:first","apply:last"}));
  group->Close();
  auto broken = std::make_shared<detail::ConfigListenerGroup>();
  RuntimeConfigRegistry::RegisterListenerGroup(broken);
  broken->Add({[](auto) -> std::optional<std::string> { return std::nullopt; }, [](auto) { throw std::runtime_error("impossible"); }});
  bool propagated = false;
  try { RuntimeConfigRegistry::Publish(initial); } catch (const ConfigApplyContractError&) { propagated = true; }
  assert(propagated); broken->Close();
  RuntimeConfigRegistry::Publish(nullptr);
}

int main() {
  TestConfigListenerPublication();
  using servicelib::api::DataConnectorImplementation;
  const auto ParseImplementation = [](std::string_view value) {
    return servicelib::config::YamlValue(YAML::Load(std::string(value)))
        .As<DataConnectorImplementation>();
  };
  assert(ParseImplementation("boost/beast-http") ==
         DataConnectorImplementation::kBoostBeastHTTP);
  assert(ParseImplementation("asio/grpc") ==
         DataConnectorImplementation::kAsioGRPC);
  assert(ParseImplementation("librdkafka") ==
         DataConnectorImplementation::kLibrdkafka);

  const auto topology = YAML::Load(R"(
cronConnector:
  id: 31
  name: local-scheduler
  implementation: node/croner
temporalConnector:
  id: 32
  name: temporal
  implementation: temporal/go
  address: temporal:7233
  namespace: servicegen
  identity: automation-service
  workerStopTimeout: 5000
cronEndpoint:
  id: 41
  name: hourly-trigger
  idDataConnector: 31
  enabled: true
  schedule: "0 * * * *"
  timezone: UTC
  overlapPolicy: Skip
  missedRunPolicy: FireOnce
temporalEndpoint:
  id: 42
  name: durable-trigger
  idDataConnector: 32
  enabled: true
  taskQueue: automation
  schedule: "15 * * * *"
  scheduleId: hourly-automation
  timezone: UTC
  overlapPolicy: Allow
  missedRunPolicy: Skip
  workflowExecutionTimeout: 60000
  activityStartToCloseTimeout: 10000
  activityHeartbeatTimeout: 1000
  maximumAttempts: 5
  maxConcurrentActivities: 12
)");
  const servicelib::config::YamlValue topologyValue(topology);
  const auto cronConnector = topologyValue["cronConnector"]
                                 .As<servicelib::config::CronDataConnectorConfig>();
  assert(cronConnector.GetType() == servicelib::api::DataConnectorType::kCron);
  assert(cronConnector.id == 31);
  const auto temporalConnector = topologyValue["temporalConnector"]
                                     .As<servicelib::config::TemporalDataConnectorConfig>();
  assert(temporalConnector.namespaceName == "servicegen");
  assert(temporalConnector.workerStopTimeout == 5000);
  const auto cronEndpoint = topologyValue["cronEndpoint"]
                                .As<servicelib::config::CronEndpointConfig>();
  assert(cronEndpoint.enabled);
  assert(cronEndpoint.schedule == "0 * * * *");
  assert(cronEndpoint.missedRunPolicy ==
         servicelib::api::ScheduleMissedRunPolicy::kFireOnce);
  const auto temporalEndpoint = topologyValue["temporalEndpoint"]
                                    .As<servicelib::config::TemporalEndpointConfig>();
  assert(temporalEndpoint.taskQueue == "automation");
  assert(temporalEndpoint.maximumAttempts == 5);
  assert(temporalEndpoint.maxConcurrentActivities == 12);
  const servicelib::config::YamlValue nonUtcEndpoint(YAML::Load(R"(
schedule: "0 * * * *"
timezone: Europe/Moscow
)"));
  bool rejectedNonUtcCron = false;
  try {
    (void)nonUtcEndpoint.As<servicelib::config::CronEndpointConfig>();
  } catch (const std::invalid_argument&) {
    rejectedNonUtcCron = true;
  }
  assert(rejectedNonUtcCron);
  bool rejectedNonUtcTemporal = false;
  try {
    (void)nonUtcEndpoint.As<servicelib::config::TemporalEndpointConfig>();
  } catch (const std::invalid_argument&) {
    rejectedNonUtcTemporal = true;
  }
  assert(rejectedNonUtcTemporal);

  TemporalTopologyConfig topologyConfig;
  topologyConfig.cronConnector.id = 31;
  topologyConfig.cronConnector.name = "local-scheduler";
  topologyConfig.temporalConnector.id = 32;
  topologyConfig.temporalConnector.name = "temporal";
  topologyConfig.cronEndpoint.id = 41;
  topologyConfig.cronEndpoint.name = "hourly-trigger";
  topologyConfig.cronEndpoint.idDataConnector = 31;
  topologyConfig.temporalEndpoint.id = 42;
  topologyConfig.temporalEndpoint.name = "durable-trigger";
  topologyConfig.temporalEndpoint.idDataConnector = 32;
  (void)servicelib::config::RuntimeConfig{topologyConfig};
  topologyConfig.cronEndpoint.idDataConnector = 32;
  bool rejectedWrongEndpointConnector = false;
  try {
    (void)servicelib::config::RuntimeConfig{topologyConfig};
  } catch (const std::runtime_error&) {
    rejectedWrongEndpointConnector = true;
  }
  assert(rejectedWrongEndpointConnector);

  TemporaryDirectory directory;
  const auto base = directory.Write("config.yaml", R"(
service:
  name: orders
  port: 8081
pool:
  executorsCount: 4
  queueCapacity: 100
additional:
  nested:
    kept: true
    replaced: base
  list: [one, two]
)");
  const auto values = directory.Write("overrides.yaml", R"(
service:
  port: 9091
pool:
  executorsCount: 8
additional:
  nested:
    replaced: override
  list: [three]
)");

  servicelib::testmetrics::TestMetrics metrics;
  auto loader = MakeLoader(base, values, metrics);
  const auto WaitFor = [](const auto& predicate) {
    const auto deadline =
        std::chrono::steady_clock::now() + std::chrono::seconds{2};
    while (!predicate() && std::chrono::steady_clock::now() < deadline) {
      std::this_thread::sleep_for(std::chrono::milliseconds{5});
    }
    assert(predicate());
  };
  bool rejectedBeforeLoad = false;
  try {
    (void)loader.GetConfig();
  } catch (const std::logic_error&) {
    rejectedBeforeLoad = true;
  }
  assert(rejectedBeforeLoad);

  const auto initialRuntime = loader.Load();
  assert(initialRuntime == loader.GetRuntimeConfig());
  const auto original = loader.GetConfig();
  assert(original->serviceName == "orders");
  assert(original->port == 9091);
  assert(original->executors == 8);
  assert(original->queueCapacity == 100);
  assert(original->environment == "production");
  assert(original->additional["nested"]["kept"].as<bool>());
  assert(original->additional["nested"]["replaced"].as<std::string>() ==
         "override");
  assert(original->additional["list"].size() == 1);
  assert(original->additional["list"][0].as<std::string>() == "three");

  std::atomic<int> callbackCount{};
  loader.Start(std::chrono::milliseconds{5}, [&](const auto& runtimeConfig) {
    assert(runtimeConfig != loader.GetRuntimeConfig());
    callbackCount.fetch_add(1, std::memory_order_relaxed);
  });
  directory.Write("config.yaml", R"(
service:
  name: orders-reloaded
pool:
  queueCapacity: 200
)");
  directory.Write("overrides.yaml", R"(
service:
  port: 9191
pool:
  executorsCount: 6
)");
  WaitFor([&] { return callbackCount.load(std::memory_order_relaxed) == 1; });
  loader.Stop();
  const auto reloaded = loader.GetConfig();
  assert(reloaded->serviceName == "orders-reloaded");
  assert(reloaded->port == 9191);
  assert(reloaded->executors == 6);
  assert(reloaded->queueCapacity == 200);
  assert(callbackCount.load(std::memory_order_relaxed) == 1);
  assert(original->serviceName == "orders");
  assert(original->port == 9091);

  directory.Write("overrides.yaml", "pool: [malformed\n");
  loader.Start(std::chrono::milliseconds{5}, [&](const auto&) {
    callbackCount.fetch_add(1, std::memory_order_relaxed);
  });
  WaitFor([&] {
    return metrics
               .counter("service.config_reloads_total",
                        {{"service", "orders"}, {"event", "error"}})
               .count() >= 1;
  });
  loader.Stop();
  assert(callbackCount.load(std::memory_order_relaxed) == 1);
  assert(loader.GetConfig()->port == 9191);

  directory.Write("overrides.yaml", "pool:\n  executorsCount: 0\n");
  loader.Start(std::chrono::milliseconds{5}, [&](const auto&) {
    callbackCount.fetch_add(1, std::memory_order_relaxed);
  });
  WaitFor([&] {
    return metrics
               .counter("service.config_reloads_total",
                        {{"service", "orders"}, {"event", "error"}})
               .count() >= 2;
  });
  loader.Stop();
  assert(callbackCount.load(std::memory_order_relaxed) == 1);
  assert(loader.GetConfig()->executors == 6);

  directory.Write("overrides.yaml", R"(
service:
  port: 9292
pool:
  executorsCount: 7
)");
  loader.Start(std::chrono::milliseconds{5}, [&](const auto&) {
    callbackCount.fetch_add(1, std::memory_order_relaxed);
    throw std::runtime_error("callback failure");
  });
  WaitFor([&] { return callbackCount.load(std::memory_order_relaxed) >= 2; });
  loader.Stop();
  assert(loader.GetConfig()->port == 9191);
  assert(metrics
             .counter("service.config_reloads_total",
                      {{"service", "orders"}, {"event", "success"}})
             .count() == 1);
  const auto errorsAfterRejectedFiles =
      metrics
          .counter("service.config_reloads_total",
                   {{"service", "orders"}, {"event", "error"}})
          .count();
  // A malformed fingerprint remains uncommitted and is intentionally retried
  // on every poll until a valid file replaces it.
  assert(errorsAfterRejectedFiles >= 2);

  std::atomic<int> asynchronousCallbacks{};
  loader.Start(std::chrono::milliseconds{5}, [&](const auto& next) {
    assert(next != loader.GetRuntimeConfig());
    assert(loader.GetConfig()->port == 9191);
    asynchronousCallbacks.fetch_add(1, std::memory_order_relaxed);
  });
  directory.Write("overrides.yaml", R"(
service:
  port: 9393
pool:
  executorsCount: 9
)");
  WaitFor([&] {
    return asynchronousCallbacks.load(std::memory_order_relaxed) == 1;
  });
  loader.Stop();
  assert(asynchronousCallbacks.load(std::memory_order_relaxed) == 1);
  assert(loader.GetConfig()->port == 9393);
  assert(metrics
             .counter("service.config_reloads_total",
                      {{"service", "orders"}, {"event", "error"}})
             .count() == errorsAfterRejectedFiles);
  assert(metrics
             .counter("service.config_reloads_total",
                      {{"service", "orders"}, {"event", "success"}})
             .count() == 2);

  const auto largeBase = directory.Write(
      "large-base.yaml", "pool:\n  executorsCount: 4\n");
  const auto largeOverride = directory.Write(
      "large-override.yaml", "pool:\n  executorsCount: 4\n");
  std::shared_ptr<const LargeConfig> largeTyped;
  std::shared_ptr<const servicelib::config::RuntimeConfig> largeInitial;
  std::shared_ptr<const servicelib::config::RuntimeConfig> largeReloaded;
  std::atomic<int> largeCallbacks{0};
  {
    servicelib::config::ConfigLoader<LargeConfig> largeLoader(
        {.configPath = largeBase.string(),
         .overridePath = largeOverride.string()}, {},
        servicelib::log::NoopLogger::instance(), metrics, "large-config");
    largeInitial = largeLoader.Load();
    largeTyped = largeLoader.GetConfig();
    assert(largeInitial->GetPoolByName("large-pool") == &largeTyped->pool);
    assert(largeTyped->payload.front() == 0);
    assert(largeTyped->payload.back() == 0);
    largeLoader.Start(std::chrono::milliseconds{5}, [&](const auto&) {
      largeCallbacks.fetch_add(1);
    });
    directory.Write("large-override.yaml", "pool:\n  executorsCount: 9\n");
    WaitFor([&] { return largeCallbacks.load() == 1; });
    largeLoader.Stop();
    largeReloaded = largeLoader.GetRuntimeConfig();
  }
  assert(LargeConfig::moves.load() == 0);
  assert(largeTyped->pool.executorsCount == 4);
  assert(largeInitial->GetPoolByName("large-pool")->executorsCount == 4);
  assert(largeReloaded->GetPoolByName("large-pool")->executorsCount == 9);
}

namespace {
template <class T>
concept ExposesServiceConfig = requires(T& environment) { environment.getServiceConfigSnapshot(); };
static_assert(!ExposesServiceConfig<servicelib::IServiceEnvironment>);
static_assert(ExposesServiceConfig<servicelib::IRuntimeEnvironment>);
}
