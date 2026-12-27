#pragma once
#include <chrono>
#include <exception>
#include <system_error>
#include <boost/asio/error.hpp>
#include <boost/system/system_error.hpp>
#include <memory>
#include <stdexcept>
#include <servicelib/runtime/environment/environment.hpp>
#include <servicelib/runtime/common.hpp>
#include <servicelib/runtime/query.hpp>

namespace servicelib::dataquery {
// Independent Query telemetry; configured identities only, no payload labels.
class EndpointMetrics final {
 public:
  using Clock = std::chrono::steady_clock;
  EndpointMetrics(IRuntimeEnvironment& environment, int endpointId) {
    auto& metrics = environment.getMetrics();
    if (!metrics.enabled()) return;
    const auto config = environment.getRuntimeConfigSnapshot();
    const auto endpoint = config->GetEndpointConfigByID(endpointId);
    const auto* query = endpoint ? endpoint->As<config::QueryEndpointConfig>() : nullptr;
    if (!query) throw std::invalid_argument("Query metrics require a Query endpoint");
    const auto connector = config->GetDataConnectorByID(query->idDataConnector);
    if (!connector) throw std::invalid_argument("Query metrics require a connector");
    open(metrics, "dataquery_endpoint", {{"connector", connector->GetName()},
        {"endpoint", query->name}, {"operation", query->queryOperation}});
  }
  // A Statement has no endpoint: the stream labels it.
  template <typename T, typename R, typename E>
  static EndpointMetrics forStream(const QueryEndpointStream<T, R, E>& stream) {
    if (stream.endpointId()) return EndpointMetrics(stream.environment(), stream.endpointId());
    return EndpointMetrics(stream.environment(), Statement{stream.streamConfigId()});
  }
  [[nodiscard]] bool enabled() const noexcept { return bool(scope_); }
  void result() noexcept { if (scope_) observe([&] { results_->inc(); }); }
  class Request final {
   public:
    explicit Request(EndpointMetrics& metrics) : metrics_(metrics) {
      if (!metrics_.enabled()) return;
      started_ = Clock::now();
      observe([&] { metrics_.requests_->inc(); });
      observe([&] { metrics_.active_->inc(); });
    }
    Request(const Request&) = delete;
    ~Request() {
      if (!metrics_.enabled()) return;
      observe([&] { metrics_.active_->dec(); });
      observe([&] { metrics_.duration_->observe(std::chrono::duration<double>(Clock::now() - started_).count()); });
    }
    void outcome(const std::exception_ptr& error, bool cancelled) noexcept {
      if (!error || !metrics_.enabled()) return;
      try { std::rethrow_exception(error); }
      catch (const std::system_error& e) { cancelled = cancelled || e.code() == std::errc::operation_canceled; }
      catch (const boost::system::system_error& e) { cancelled = cancelled || e.code() == boost::asio::error::operation_aborted; }
      catch (...) {}
      observe([&] { (cancelled ? metrics_.cancellations_ : metrics_.errors_)->inc(); });
    }
   private:
    EndpointMetrics& metrics_;
    Clock::time_point started_{};
  };
 private:
  struct Statement final { std::size_t id; };
  EndpointMetrics(IRuntimeEnvironment& environment, Statement stream) {
    auto& metrics = environment.getMetrics();
    if (!metrics.enabled()) return;
    const auto config = environment.getRuntimeConfigSnapshot()->GetStreamConfigByID(static_cast<int>(stream.id));
    const auto* statement = config ? config->As<config::StatementStreamConfig>() : nullptr;
    if (!statement) throw std::invalid_argument("Statement metrics require a Statement stream");
    open(metrics, "dataquery_statement",
        {{"statement", statement->name}, {"operation", statement->queryOperation}});
  }
  void open(metrics::Metrics& metrics, const std::string& name, const metrics::Labels& labels) {
    scope_ = metrics.scope(name, labels);
    requests_ = scope_->counter("requests_total", "Admitted Query endpoint requests");
    results_ = scope_->counter("results_total", "Query result collector emissions, including application completion");
    errors_ = scope_->counter("failures_total", "Failed Query endpoint requests", {{"outcome", "error"}});
    cancellations_ = scope_->counter("failures_total", "Failed Query endpoint requests", {{"outcome", "cancelled"}});
    active_ = scope_->gauge("active_requests", "Active Query endpoint requests through EndRequest");
    duration_ = scope_->histogram("request_duration_seconds", "Query request duration through EndRequest in seconds");
  }
  template<class F> static void observe(F&& action) noexcept { try { action(); } catch (...) {} }
  std::unique_ptr<metrics::MetricsScope> scope_;
  std::unique_ptr<metrics::Int64Counter> requests_, results_, errors_, cancellations_;
  std::unique_ptr<metrics::Int64Gauge> active_;
  std::unique_ptr<metrics::Float64Histogram> duration_;
};
}
