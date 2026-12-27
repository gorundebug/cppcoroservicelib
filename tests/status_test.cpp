#include <chrono>
#include <future>
#include <string>

#include <boost/asio/co_spawn.hpp>
#include <boost/asio/io_context.hpp>
#include <boost/asio/use_future.hpp>
#include <gtest/gtest.h>
#include <yaml-cpp/yaml.h>

#include <servicelib/runtime/status/status.hpp>
#include <servicelib/runtime/status/http.hpp>
#include <servicelib/runtime/status/web.generated.hpp>

#include "mockservice/config/config.hpp"

TEST(Status, BuildsLiveTopologyDataAndGraphYaml) {
  const auto config = mockservice::config::MakeConfig();
  const servicelib::config::RuntimeConfig runtime(config);

  const auto data = YAML::Load(servicelib::status::MakeNetworkDataJson(
      runtime, [](servicelib::config::LinkID link) {
        return static_cast<std::int64_t>(link.from * 100 + link.to);
      }));

  const auto input =
      runtime.GetStreamConfigByID(mockservice::config::kInputRequestId);
  ASSERT_TRUE(input.has_value());
  EXPECT_EQ(servicelib::status::StreamIconPath(runtime, *input),
            servicelib::status::kApiIcon);

  ASSERT_TRUE(data["nodes"]);
  ASSERT_TRUE(data["edges"]);
  ASSERT_FALSE(data["nodes"].IsNull());
  ASSERT_GT(data["nodes"].size(), 1);
  const auto image =
      data["nodes"][0]["image"]["unselected"].as<std::string>();
  const auto second_image =
      data["nodes"][1]["image"]["unselected"].as<std::string>();
  EXPECT_TRUE(image.starts_with("data:image/svg+xml;charset=utf-8,"));
  EXPECT_NE(image.find("%3Csvg"), std::string::npos);
  EXPECT_NE(image.find("rx=%2230%22"), std::string::npos);
  EXPECT_NE(second_image.find("rx=%2210%22"), std::string::npos);
  EXPECT_NE(image, second_image);

  const auto yaml = servicelib::status::MakeGraphYaml(runtime);
  EXPECT_NE(yaml.find("services:"), std::string::npos);
  EXPECT_NE(yaml.find("streams:"), std::string::npos);
  EXPECT_NE(yaml.find("pools:"), std::string::npos);
  EXPECT_NE(yaml.find("links:"), std::string::npos);
  EXPECT_NE(yaml.find("callSemantics: PriorityTaskPool"), std::string::npos);
  EXPECT_NE(yaml.find("poolName: \"PriorityTaskPool\""), std::string::npos);
  EXPECT_NE(yaml.find("IncomeService"), std::string::npos);
}

TEST(Status, EmbedsTheSameBrowserAssetsAsOtherRuntimes) {
  EXPECT_GT(servicelib::status::web::kStatusHtml.size(), 1000);
  EXPECT_NE(servicelib::status::web::kStatusHtml.find("new vis.DataSet"),
            std::string_view::npos);
  EXPECT_NE(servicelib::status::web::kStatusHtml.find(
                "window.setTimeout(refreshNetwork, 1000)"),
            std::string_view::npos);
  EXPECT_GT(servicelib::status::web::kVisJavaScript.size(), 100000);
  EXPECT_GT(servicelib::status::web::kVisCss.size(), 10000);
}

namespace {

class StatusProvider final : public servicelib::status::Provider {
 public:
  std::string networkDataJson() const override {
    return R"({"nodes":[{"id":1}],"edges":[]})";
  }
  std::string graphYaml() const override { return "services:\n  - id: 1\n"; }
};

servicelib::http::Response Dispatch(servicelib::http::Router& router,
                                    std::string target) {
  boost::asio::io_context io;
  servicelib::http::Request request;
  request.method = "GET";
  request.path = target;
  request.target = std::move(target);
  auto response = boost::asio::co_spawn(
      io, router.Dispatch(std::move(request), servicelib::MessageContext{}),
      boost::asio::use_future);
  while (response.wait_for(std::chrono::milliseconds{0}) !=
         std::future_status::ready) {
    EXPECT_GT(io.run_one(), 0U);
  }
  return response.get();
}

}  // namespace

TEST(Status, BeastRoutesMatchCanonicalStatusAndMetricsHandlers) {
  servicelib::http::Router router;
  StatusProvider provider;
  servicelib::http::RegisterStatusRoutes(
      router, provider, [] { return std::string{"metric_total 3\n"}; });

  const auto metrics = Dispatch(router, "/metrics");
  EXPECT_EQ(metrics.status, 200);
  EXPECT_EQ(metrics.contentType,
            "text/plain; version=0.0.4; charset=utf-8");
  EXPECT_EQ(metrics.body, "metric_total 3\n");

  const auto page = Dispatch(router, "/status");
  EXPECT_EQ(page.status, 200);
  EXPECT_EQ(page.contentType, "text/html; charset=utf-8");
  EXPECT_EQ(page.body, servicelib::status::web::kStatusHtml);

  const auto data = Dispatch(router, "/status/data");
  EXPECT_EQ(data.status, 200);
  EXPECT_EQ(data.contentType, "application/json; charset=utf-8");
  EXPECT_EQ(data.body, provider.networkDataJson());

  const auto graph = Dispatch(router, "/status/graph");
  EXPECT_EQ(graph.status, 200);
  EXPECT_EQ(graph.contentType, "text/yaml; charset=utf-8");
  EXPECT_EQ(graph.body, provider.graphYaml());

  const auto script = Dispatch(router, "/status/vis.min.js");
  EXPECT_EQ(script.status, 200);
  EXPECT_EQ(script.contentType, "application/javascript; charset=utf-8");
  EXPECT_EQ(script.headers.at("Cache-Control"),
            "public, max-age=31536000, immutable");
  EXPECT_EQ(script.body, servicelib::status::web::kVisJavaScript);
}

TEST(Status, KeepsDistinctConfigNodesThatShareAnExecutionTopologyId) {
  servicelib::StatusTopologyPrinter topology;
  const servicelib::TopologyNode source{42, 73, "source", "Input"};
  const servicelib::TopologyNode target{42, 75, "target", "Output"};

  topology.printLink(source, target);

  ASSERT_EQ(topology.nodes.size(), 2);
  ASSERT_EQ(topology.edges.size(), 1);
  EXPECT_EQ(topology.edges.front().from.configId, 73);
  EXPECT_EQ(topology.edges.front().to.configId, 75);
}


TEST(Status, UsesAuthoredProcessVisualStyle) {
  const auto config = mockservice::config::MakeConfig();
  const servicelib::config::RuntimeConfig runtime(config);
  servicelib::config::ProcessStreamConfig process;
  const servicelib::config::StreamConfigRef ref(process);
  EXPECT_EQ(servicelib::status::StreamIconPath(runtime, ref),
            servicelib::status::IconPath(servicelib::api::TransformationType::kProcess));
  process.visualStyle = servicelib::api::VisualStyle::kVerify;
  EXPECT_EQ(servicelib::status::StreamIconPath(runtime, ref),
            "M23,12L20.56,9.22L20.9,5.54L17.29,4.72L15.4,1.54L12,3L8.6,1.54L6.71,4.72L3.1,5.53L3.44,9.21L1,12L3.44,14.78L3.1,18.47L6.71,19.29L8.6,22.47L12,21L15.4,22.46L17.29,19.28L20.9,18.46L20.56,14.78L23,12M10,17L6,13L7.41,11.59L10,14.17L16.59,7.58L18,9L10,17Z");
  process.visualStyle = servicelib::api::VisualStyle::kAuthorize;
  EXPECT_NE(servicelib::status::StreamIconPath(runtime, ref),
            servicelib::status::ProcessVisualIcon(servicelib::api::VisualStyle::kVerify));
}

namespace {

template <typename Config>
Config MakeStream(int id, std::string name, int source) {
  Config config;
  config.id = id;
  config.name = std::move(name);
  config.idService = 1;
  config.idSource = source;
  return config;
}

struct CallGraph final : servicelib::config::IConfig {
  using Map = servicelib::config::MapStreamConfig;
  using Entry = servicelib::config::SubStreamConfig;
  servicelib::config::InputStreamConfig orders =
      MakeStream<servicelib::config::InputStreamConfig>(1, "Orders", 0);
  Map decide = MakeStream<Map>(2, "Decide", 1);
  Entry search = MakeStream<Entry>(3, "Search", 4);
  Map searchStep = MakeStream<Map>(4, "Search Step", 3);
  Entry price = MakeStream<Entry>(5, "Price", 6);
  Map priceStep = MakeStream<Map>(6, "Price Step", 5);
  Map recover = MakeStream<Map>(7, "Recover", -4);
  servicelib::config::TransactionStreamConfig save =
      MakeStream<servicelib::config::TransactionStreamConfig>(8, "Save", 9);
  Map saveStep = MakeStream<Map>(9, "Save Step", 8);
  servicelib::config::HttpEndpointConfig createOrder{.id = 40, .name = "Create Order", .idDataConnector = 41};
  servicelib::config::HttpDataConnectorConfig connector{.id = 41, .name = "Orders API"};

  std::vector<const servicelib::config::ServiceConfig*> GetServices() const override { return {}; }
  std::vector<servicelib::config::StreamConfigRef> GetStreams() const override {
    return {orders, decide, search, searchStep, price, priceStep, recover, save, saveStep};
  }
  std::vector<servicelib::config::DataConnectorConfigRef> GetDataConnectors() const override { return {connector}; }
  std::vector<servicelib::config::EndpointConfigRef> GetEndpoints() const override { return {createOrder}; }
  std::vector<const servicelib::config::PoolConfig*> GetPools() const override { return {}; }
  std::vector<const servicelib::config::LinkConfig*> GetLinks() const override { return {}; }
  std::vector<const servicelib::config::ModuleConfig*> GetModules() const override { return {}; }
  std::vector<const servicelib::config::TypeConfig*> GetTypes() const override { return {}; }
};

struct CallEntry final : servicelib::ISubStreamEntry {
  explicit CallEntry(servicelib::config::SubStreamConfig value) : config(std::move(value)) {}
  const servicelib::config::SubStreamConfig& getConfig() const override { return config; }
  servicelib::config::SubStreamConfig config;
};

using Calls = std::vector<std::pair<std::pair<int, std::string>, std::pair<int, std::string>>>;

std::string FinishCalls(const Calls& calls) {
  const CallGraph graph;
  servicelib::SubStreamCalls registry;
  for (const auto& [caller, entry] : calls) {
    registry.add(servicelib::SubStreamCall::Stream{caller.first, caller.second},
                 CallEntry(MakeStream<servicelib::config::SubStreamConfig>(entry.first, entry.second, 0)));
  }
  try {
    registry.finish(graph, 1);
  } catch (const std::invalid_argument& error) {
    return error.what();
  }
  return {};
}

}  // namespace

TEST(SubStreamCalls, AreValidatedAgainstTheGraph) {
  const std::pair<int, std::string> decide{2, "Decide"}, search{3, "Search"},
      searchStep{4, "Search Step"}, price{5, "Price"}, priceStep{6, "Price Step"},
      recover{7, "Recover"};
  EXPECT_EQ(FinishCalls({{decide, search}, {searchStep, price}}), "");
  const auto fails = [](const Calls& calls, std::string_view expected) {
    const auto message = FinishCalls(calls);
    EXPECT_NE(message.find(expected), std::string::npos) << message;
  };
  fails({{decide, search}, {decide, search}}, "registers the call of SubStream \"Search\" twice");
  fails({{decide, searchStep}}, "\"Search Step\", which is not a SubStream");
  fails({{decide, {90, "Other"}}}, "\"Other\", which is not a SubStream");
  fails({{{91, "Ghost"}, search}}, "\"Ghost\" that calls SubStream \"Search\" is not in the graph");
  fails({{searchStep, search}}, "cycle: Search -> Search");
  fails({{searchStep, price}, {priceStep, search}}, "cycle: Price -> Search -> Price");
  fails({{recover, search}}, "cycle: Search -> Search");
  // A Transaction is called like a SubStream. Its endpoint function belongs to it.
  const std::pair<int, std::string> save{8, "Save"}, saveStep{9, "Save Step"};
  EXPECT_EQ(FinishCalls({{decide, save}, {save, search}, {saveStep, price}}), "");
  fails({{saveStep, search}, {searchStep, save}}, "cycle: Search -> Save -> Search");
  fails({{save, search}, {searchStep, save}}, "cycle: Search -> Save -> Search");
}

TEST(SubStreamCalls, NeedACallingStreamAndAnOpenGraph) {
  const CallGraph graph;
  const CallEntry entry(graph.search);
  servicelib::SubStreamCalls registry;
  registry.add(std::nullopt, entry);
  EXPECT_THROW(registry.finish(graph, 1), std::invalid_argument);
  EXPECT_THROW(registry.add(servicelib::SubStreamCall::Stream{2, "Decide"}, entry), std::logic_error);
}

TEST(SubStreamCalls, AreExportedWithTheirOwner) {
  CallGraph graph;
  graph.orders.idEndpoint = 40;
  const servicelib::config::RuntimeConfig runtime(graph);
  const auto yaml = servicelib::status::MakeGraphYaml(
      runtime, {{{2, "Decide"}, {3, "Search"}}, {{2, "Decide"}, {5, "Price"}}, {{1, "Orders"}, {3, "Search"}}});
  const auto stream = [&yaml](int id) {
    const auto start = yaml.find("\n  - id: " + std::to_string(id) + "\n");
    return yaml.substr(start, yaml.find("\n  - id: ", start + 1) - start);
  };
  EXPECT_NE(stream(2).find("    idCalls: [3, 5]"), std::string::npos) << yaml;
  EXPECT_NE(stream(1).find("    idEndpoint: 40"), std::string::npos) << yaml;
  EXPECT_EQ(stream(1).find("idCalls"), std::string::npos) << yaml;
  EXPECT_NE(yaml.find("endpoints:\n  - id: 40\n    name: \"Create Order\"\n"
                      "    idDataConnector: 41\n    tracingEnabled: false\n    idCalls: [3]\n"),
            std::string::npos) << yaml;
  EXPECT_EQ(servicelib::status::MakeGraphYaml(runtime).find("idCalls"), std::string::npos);
}
