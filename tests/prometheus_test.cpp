#include <iostream>
#include <stdexcept>
#include <string>

#include <servicelib/runtime/environment/metrics/prometheus.hpp>

namespace {

void Require(bool condition) {
  if (!condition) throw std::runtime_error("Prometheus exposition regression");
}

void RequireCount(const std::string& output, const std::string& text,
                  std::size_t expected) {
  std::size_t count = 0;
  for (auto position = output.find(text); position != std::string::npos;
       position = output.find(text, position + text.size())) {
    ++count;
  }
  if (count != expected)
    throw std::runtime_error("Unexpected exposition count for " + text);
}

std::string MultipleLabelSets() {
  servicelib::metrics::PrometheusMetrics metrics;
  auto scope = metrics.scope("stream", {{"service", "orders"}});
  auto first = scope->counter("messages_total", "Messages", {{"from", "first"}});
  auto second = scope->counter("messages_total", "Messages", {{"from", "second"}});
  first->add(2);
  second->add(3);

  auto active = scope->gauge("active", "Active", {{"from", "first"}});
  auto pending = scope->gauge("active", "Active", {{"from", "second"}});
  active->set(4);
  pending->set(-1);
  auto observed = scope->observableFloat64Gauge(
      "active", "Active", [] { return 1.5; }, {{"from", "observed"}});
  auto separate = scope->gauge("other", "Other");
  separate->set(7);

  auto fast = scope->histogram("duration_seconds", "Duration",
                              {{"from", "first"}}, {0.1, 1.0});
  auto slow = scope->histogram("duration_seconds", "Duration",
                              {{"from", "second"}}, {0.1, 1.0});
  fast->observe(0.05);
  slow->observe(0.5);
  slow->observe(2.0);

  // Every scrape owns its headers. Repeated scrapes must neither duplicate
  // metadata nor omit it because a previous scrape already emitted it.
  const auto output = metrics.Expose();
  Require(metrics.Expose() == output);
  for (const auto* name : {"messages_total", "active", "other", "duration_seconds"}) {
    RequireCount(output, std::string("# HELP stream_") + name + " ", 1);
    RequireCount(output, std::string("# TYPE stream_") + name + " ", 1);
  }
  RequireCount(output, "stream_messages_total{", 2);
  RequireCount(output, "stream_active{", 3);
  RequireCount(output, "stream_duration_seconds_bucket{", 6);
  RequireCount(output, "stream_duration_seconds_sum{", 2);
  RequireCount(output, "stream_duration_seconds_count{", 2);
  Require(output.find("stream_messages_total{from=\"first\",service=\"orders\"} 2\n") != std::string::npos);
  Require(output.find("stream_messages_total{from=\"second\",service=\"orders\"} 3\n") != std::string::npos);
  Require(output.find("stream_active{from=\"observed\",service=\"orders\"} 1.5\n") != std::string::npos);
  // Synchronous and observable gauges of one family must remain grouped,
  // even when a different synchronous gauge was registered between them.
  const auto last_active = output.rfind("stream_active{");
  const auto other_header = output.find("# HELP stream_other ");
  Require(last_active < other_header || output.find("# HELP stream_active ") > other_header);
  static_cast<void>(observed);
  return output;
}

void NormalizedFamiliesAndConflictingMetadata() {
  servicelib::metrics::PrometheusMetrics metrics;
  auto scope = metrics.scope("names", {});
  auto dotted = scope->counter("events.total", "Events", {{"source", "first"}});
  auto underscored = scope->counter("events_total", "Events", {{"source", "second"}});
  dotted->inc();
  underscored->inc();
  const auto output = metrics.Expose();
  RequireCount(output, "# HELP names_events_total ", 1);
  RequireCount(output, "# TYPE names_events_total ", 1);
  RequireCount(output, "names_events_total{", 2);

  // An exporter cannot truthfully describe one family with conflicting types
  // or descriptions. Reject that invalid registration rather than silently
  // suppressing its second header and emitting misleading metadata.
  for (const bool conflicting_type : {false, true}) {
    servicelib::metrics::PrometheusMetrics invalid;
    auto invalid_scope = invalid.scope("invalid", {});
    auto counter = invalid_scope->counter("value", "Value", {{"source", "first"}});
    auto other_counter = conflicting_type ? nullptr : invalid_scope->counter(
        "value", "Different description", {{"source", "second"}});
    auto gauge = conflicting_type ? invalid_scope->gauge("value", "Value") : nullptr;
    bool rejected = false;
    try {
      static_cast<void>(invalid.Expose());
    } catch (const std::invalid_argument&) {
      rejected = true;
    }
    Require(rejected);
  }
}

}  // namespace

int main(int argc, char** argv) {
  servicelib::metrics::PrometheusMetrics metrics;
  auto scope = metrics.scope("task_pool", {{"service", "orders"}});
  auto tasks = scope->counter("tasks_total", "Accepted tasks",
                              {{"name", "default"}});
  auto active = scope->gauge("active", "Active tasks");
  auto duration = scope->histogram("duration_seconds", "Task duration", {},
                                   {0.1, 1.0});
  double lag = 0.25;
  auto observable = scope->observableFloat64Gauge(
      "event_loop_lag_seconds", "Event loop lag", [&] { return lag; });
  tasks->add(3);
  active->set(2);
  duration->observe(0.05);
  duration->observe(0.5);
  const auto output = metrics.Expose();
  Require(output.find("# TYPE task_pool_tasks_total counter") !=
         std::string::npos);
  Require(output.find(
             "task_pool_tasks_total{name=\"default\",service=\"orders\"} 3") !=
         std::string::npos);
  Require(output.find("task_pool_active{service=\"orders\"} 2") !=
         std::string::npos);
  Require(output.find(
             "task_pool_duration_seconds_bucket{le=\"0.10000000000000001\",service=\"orders\"} 1") !=
         std::string::npos);
  Require(output.find("task_pool_duration_seconds_count{service=\"orders\"} 2") !=
         std::string::npos);
  Require(output.find(
             "task_pool_event_loop_lag_seconds{service=\"orders\"} 0.25") !=
         std::string::npos);
  static_cast<void>(observable);

  bool negativeCounter = false;
  try {
    tasks->add(-1);
  } catch (const std::invalid_argument&) {
    negativeCounter = true;
  }
  Require(negativeCounter);
  const auto fixture = MultipleLabelSets();
  NormalizedFamiliesAndConflictingMetadata();
  if (argc == 2 && std::string(argv[1]) == "--expose-fixture") {
    std::cout << fixture;
  } else {
    Require(argc == 1);
  }
}
