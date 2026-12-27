#include <servicelib/runtime/config/config.hpp>
#include <gtest/gtest.h>

namespace {
using namespace servicelib::config;
YamlValue FromString(const std::string& text) { return YamlValue(YAML::Load(text)); }

TEST(QueryConfig, PartialOverlayDefersValidationUntilEnvironmentIsApplied) {
  auto connector = FromString("connectionString: ''\napplicationSetting: value\n").As<PostgreSQLLibpqDataConnectorConfig>();
  EXPECT_TRUE(connector.Properties().Has("applicationSetting"));
  EXPECT_THROW(connector.Validate(), std::invalid_argument);
  connector.connectionString = "postgresql://localhost/catalog";
  EXPECT_NO_THROW(connector.Validate());
  auto endpoint = FromString("enabled: false\n").As<QueryEndpointConfig>();
  EXPECT_FALSE(endpoint.enabled);
  EXPECT_THROW(endpoint.Validate(), std::invalid_argument);
  endpoint.queryOperation = "Rows";
  EXPECT_NO_THROW(endpoint.Validate());
}

TEST(QueryConfig, PostgreSQLParsesSettingsAndKeepsCustomProperties) {
  auto connector = FromString(R"(
id: 7
name: catalog
implementation: libpq
connectionString: postgresql://localhost/catalog
connectionsCount: 4
connectTimeoutMs: 1000
operationTimeoutMs: 2000
applicationSetting: custom
)").As<PostgreSQLLibpqDataConnectorConfig>();
  EXPECT_EQ(connector.connectionsCount, 4);
  EXPECT_EQ(connector.operationTimeoutMs, 2000);
  ASSERT_TRUE(connector.Properties().Has("applicationSetting"));
  EXPECT_EQ(connector.Properties().String("applicationSetting").value(), "custom");
  EXPECT_FALSE(connector.Properties().Has("connectionString"));
  const DataConnectorConfigRef ref(connector);
  EXPECT_EQ(ref.GetType(), servicelib::api::DataConnectorType::kPostgreSQLLibpq);
}

TEST(QueryConfig, PostgreSQLZeroTimeoutsAndNegativeOverrides) {
  PostgreSQLLibpqDataConnectorConfig connector;
  connector.connectionString = "postgresql://localhost/catalog";
  connector.connectTimeoutMs = 0;
  connector.operationTimeoutMs = 0;
  EXPECT_NO_THROW(connector.Validate());
  connector.operationTimeoutMs = -1;
  EXPECT_THROW(connector.Validate(), std::invalid_argument);
  connector.operationTimeoutMs = 0;
  connector.connectTimeoutMs = -1;
  EXPECT_THROW(connector.Validate(), std::invalid_argument);
}

TEST(QueryConfig, TransactionOptions) {
  auto endpoint = FromString("queryOperation: Transaction\nisolationLevel: RepeatableRead\nreadOnly: true\n").As<QueryEndpointConfig>();
  EXPECT_NO_THROW(endpoint.Validate());
  EXPECT_EQ(endpoint.isolationLevel, TransactionIsolationLevel::kRepeatableRead);
  EXPECT_TRUE(endpoint.readOnly);
  EXPECT_FALSE(endpoint.Properties().Has("isolationLevel"));
  endpoint.queryOperation = "Rows";
  EXPECT_THROW(endpoint.Validate(), std::invalid_argument);
  endpoint = FromString("queryOperation: Transaction\n").As<QueryEndpointConfig>();
  EXPECT_FALSE(endpoint.isolationLevel);
  EXPECT_FALSE(endpoint.readOnly);
  EXPECT_ANY_THROW(FromString("queryOperation: Transaction\nisolationLevel: Snapshot\n").As<QueryEndpointConfig>());
}

TEST(QueryConfig, TransactionAndStatementStreams) {
  const auto entry = FromString("id: 3\nname: Save\nidSource: 5\nidEndpoint: 7\nvalueType: Order\n").As<TransactionStreamConfig>();
  EXPECT_EQ(entry.idEndpoint, 7);
  EXPECT_EQ(entry.idSource, 5);
  EXPECT_FALSE(entry.Properties().Has("idEndpoint"));
  EXPECT_EQ(StreamConfigRef(entry).GetType(), servicelib::api::TransformationType::kTransaction);
  const auto statement = FromString("id: 4\nname: Insert\nqueryOperation: Execute\nnote: custom\n").As<StatementStreamConfig>();
  EXPECT_EQ(statement.queryOperation, "Execute");
  EXPECT_TRUE(statement.Properties().Has("note"));
  EXPECT_FALSE(statement.Properties().Has("queryOperation"));
  EXPECT_EQ(StreamConfigRef(statement).GetType(), servicelib::api::TransformationType::kStatement);
}

TEST(QueryConfig, QueryDefaultsAndExplicitDisable) {
  auto endpoint = FromString("id: 1\nidDataConnector: 7\nqueryOperation: Rows\n").As<QueryEndpointConfig>();
  EXPECT_TRUE(endpoint.enabled);
  EXPECT_GT(endpoint.fetchSize, 0);
  endpoint = FromString("id: 1\nidDataConnector: 7\nqueryOperation: Execute\nenabled: false\n").As<QueryEndpointConfig>();
  EXPECT_FALSE(endpoint.enabled);
  const EndpointConfigRef ref(endpoint);
  EXPECT_EQ(ref.GetIdDataConnector(), 7);
}

TEST(QueryConfig, RejectsWrongOperationsAndInvalidLimits) {
  for (const auto* yaml : {"queryOperation: PutObject", "queryOperation: Rows\nfetchSize: 0",
                           "queryOperation: Rows\nfetchSize: -1"}) {
    EXPECT_THROW(FromString(yaml).As<QueryEndpointConfig>().Validate(), std::exception);
  }
  PostgreSQLLibpqDataConnectorConfig connector;
  EXPECT_THROW(connector.Validate(), std::invalid_argument);
  connector.connectionString = "postgresql://localhost/catalog";
  connector.connectionsCount = 0;
  EXPECT_THROW(connector.Validate(), std::invalid_argument);
}
TEST(QueryConfig, S3NativeProfileParsesAndRejectsUnsafeOverrides) {
  auto config = FromString(R"(
id: 8
name: objects
implementation: aws-sdk-cpp
region: eu-west-1
address: http://localhost:9000
forcePathStyle: true
connectionsCount: 4
connectTimeoutMs: 1200
operationTimeoutMs: 3000
applicationSetting: custom
)").As<S3AWSDataConnectorConfig>();
  EXPECT_EQ(config.connectionsCount, 4);
  EXPECT_EQ(config.operationTimeoutMs, 3000);
  EXPECT_TRUE(config.forcePathStyle);
  EXPECT_TRUE(config.Properties().Has("applicationSetting"));
  EXPECT_FALSE(config.Properties().Has("address"));
  const DataConnectorConfigRef ref(config);
  EXPECT_EQ(ref.GetType(), servicelib::api::DataConnectorType::kS3AWS);
  EXPECT_EQ(ref.As<S3AWSDataConnectorConfig>(), &config);
  for (const auto* address : {"ftp://host", "https://", "https://user:secret@host",
                              "https://host/path", "https://host?token=x", "https://host#x"}) {
    config.address = address;
    EXPECT_THROW(config.Validate(), std::invalid_argument);
  }
  config.address.clear();
  EXPECT_NO_THROW(config.Validate());
  config.connectionsCount = 0;
  EXPECT_THROW(config.Validate(), std::invalid_argument);
  config.connectionsCount = 4;
  config.connectTimeoutMs = 0;
  EXPECT_THROW(config.Validate(), std::invalid_argument);
  config.connectTimeoutMs = 1200;
  config.operationTimeoutMs = -1;
  EXPECT_THROW(config.Validate(), std::invalid_argument);
}

}  // namespace

TEST(TypedProperties, NestedValuesAndNanoseconds) {
  using namespace servicelib::config;
  const auto properties=detail::ParsePropertyValue(FromString("large: 18446744073709551615\ncustom:\n  delay: 250us\n  sequence: [true, null, 3, hello]\nmillis: 0.125\n")).Object();
  EXPECT_EQ(properties.UInt64("large").value(),std::numeric_limits<std::uint64_t>::max());
  EXPECT_FALSE(properties.Int("missing").has_value());
  const auto nested=properties.Object("custom").value();
  EXPECT_EQ(nested.Duration("delay").value().count(),250000);
  EXPECT_EQ(properties.Duration("millis").value().count(),125000);
  const auto sequence=nested.Array("sequence").value();
  EXPECT_TRUE(sequence[0].Bool());
  EXPECT_TRUE(sequence[1].IsNull());
  EXPECT_THROW(sequence[3].Int(),PropertyError);
}
TEST(TypedProperties, InvalidValuesAreNotMissing) {
  using namespace servicelib::config;
  const auto p=detail::ParsePropertyValue(FromString("nullValue: null\nfraction: 1.5\nnegative: -1\nquoted: '12'\noverflow: 256\ntooFine: 0.1ns\n")).Object();
  EXPECT_TRUE(p.Has("nullValue"));
  EXPECT_TRUE(p.IsNull("nullValue"));
  EXPECT_THROW(p.Int("nullValue"),PropertyError);
  EXPECT_THROW(p.Int("fraction"),PropertyError);
  EXPECT_THROW(p.Uint("negative"),PropertyError);
  EXPECT_THROW(p.Int("quoted"),PropertyError);
  EXPECT_THROW(p.UInt8("overflow"),PropertyError);
  EXPECT_THROW(p.Duration("tooFine"),PropertyError);
}
