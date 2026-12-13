#pragma once

#include <memory>
#include <vector>
#include <servicelib/dataquery/endpoint.hpp>

namespace query_test {
// Native-operation fixtures do not start a graph or enable endpoint telemetry.
// They still provide a real environment/configuration boundary, never nullptr.
class Config final : public servicelib::config::IConfig {
 public:
  std::vector<const servicelib::config::ServiceConfig*> GetServices() const override { return {}; }
  std::vector<servicelib::config::StreamConfigRef> GetStreams() const override { return {}; }
  std::vector<servicelib::config::DataConnectorConfigRef> GetDataConnectors() const override { return {}; }
  std::vector<servicelib::config::EndpointConfigRef> GetEndpoints() const override { return {}; }
  std::vector<const servicelib::config::PoolConfig*> GetPools() const override { return {}; }
  std::vector<const servicelib::config::LinkConfig*> GetLinks() const override { return {}; }
  std::vector<const servicelib::config::ModuleConfig*> GetModules() const override { return {}; }
  std::vector<const servicelib::config::TypeConfig*> GetTypes() const override { return {}; }
};

class Environment final : public servicelib::IRuntimeEnvironment {
 public:
  servicelib::pool::ITaskPool* getTaskPool(const std::string&) override { return nullptr; }
  servicelib::pool::IPriorityTaskPool* getPriorityTaskPool(const std::string&) override { return nullptr; }
  std::shared_ptr<const servicelib::config::RuntimeConfig> getRuntimeConfigSnapshot() const override { return runtime_; }
  std::shared_ptr<const servicelib::config::ServiceConfig> getServiceConfigSnapshot() const { return service_; }
  servicelib::log::Logger& getLogger() override { return servicelib::log::NoopLogger::instance(); }
  servicelib::metrics::Metrics& getMetrics() override { return servicelib::metrics::NoopMetrics::instance(); }
  servicelib::tracing::Tracing* getTracing() override { return nullptr; }
 private:
  Config config_;
  std::shared_ptr<const servicelib::config::RuntimeConfig> runtime_ = std::make_shared<servicelib::config::RuntimeConfig>(config_);
  std::shared_ptr<const servicelib::config::ServiceConfig> service_ = std::make_shared<servicelib::config::ServiceConfig>();
};

template <typename T, typename R, typename E = std::exception_ptr>
class Stream final : public servicelib::QueryEndpointStream<T, R, E> {
 public:
  servicelib::IRuntimeEnvironment& environment() const override { return environment_; }
  int endpointId() const noexcept override { return 1; }
  std::size_t streamConfigId() const noexcept override { return 2; }
  boost::asio::awaitable<void> collectResult(servicelib::MessageContext, servicelib::Payload<R>) override { co_return; }
  boost::asio::awaitable<void> collectError(servicelib::MessageContext, servicelib::Payload<E>) override {
    throw std::logic_error("unexpected native fixture error emission");
    co_return;
  }
 private:
  mutable Environment environment_;
};
}  // namespace query_test
