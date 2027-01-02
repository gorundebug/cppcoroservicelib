/*
 * Copyright (c) 2024 Sergey Alexeev
 * Email: sergeyalexeev@yahoo.com
 *
 *  Licensed under the MIT License. See the
 * [LICENSE](https://opensource.org/licenses/MIT) file for details.
 */
#pragma once

#include <functional>
#include <optional>
#include <string>
#include <utility>
#include <variant>
#include <vector>

#include <servicelib/api/serviceapi.hpp>
#include <servicelib/api/serviceapi_parse.hpp>
#include <servicelib/runtime/config/config_parse_common.hpp>
#include <servicelib/runtime/config/join_storage_types.hpp>

namespace servicelib::config {

struct InputStreamConfig {
  int id{};
  std::string name;
  std::string pipeline;
  std::string component;
  int idService{};
  int idSource{};
  std::vector<int> idSources;
  double xPos{};
  double yPos{};
  std::string valueType;
  int idEndpoint{};
  PropertiesReader properties;

  servicelib::api::TransformationType GetType() const noexcept {
    return servicelib::api::TransformationType::kInput;
  }
  const PropertiesReader& Properties() const { return properties; }
};

struct SubStreamConfig {
  int id{};
  std::string name;
  std::string pipeline;
  std::string component;
  int idService{};
  int idSource{};
  double xPos{};
  double yPos{};
  std::string valueType;
  PropertiesReader properties;

  servicelib::api::TransformationType GetType() const noexcept {
    return servicelib::api::TransformationType::kSubStream;
  }
  const PropertiesReader& Properties() const { return properties; }
};

// A callable entry like a SubStream, whose body runs inside a transaction of its
// endpoint. The source is the producer of its result.
struct TransactionStreamConfig : SubStreamConfig {
  int idEndpoint{};

  servicelib::api::TransformationType GetType() const noexcept {
    return servicelib::api::TransformationType::kTransaction;
  }
};

struct MapStreamConfig {
  int id{};
  std::string name;
  std::string pipeline;
  std::string component;
  int idService{};
  int idSource{};
  double xPos{};
  double yPos{};
  std::string valueType;
  std::string functionPackage;
  std::string functionName;
  bool publicFunction{};
  std::string functionDescription;
  std::string functionInitializerGroup;
  std::string functionModule;
  PropertiesReader properties;

  servicelib::api::TransformationType GetType() const noexcept {
    return servicelib::api::TransformationType::kMap;
  }
  const PropertiesReader& Properties() const { return properties; }
};

struct FilterStreamConfig {
  int id{};
  std::string name;
  std::string pipeline;
  std::string component;
  int idService{};
  int idSource{};
  double xPos{};
  double yPos{};
  std::string functionPackage;
  std::string functionName;
  bool publicFunction{};
  std::string functionDescription;
  std::string functionInitializerGroup;
  std::string functionModule;
  PropertiesReader properties;

  servicelib::api::TransformationType GetType() const noexcept {
    return servicelib::api::TransformationType::kFilter;
  }
  const PropertiesReader& Properties() const { return properties; }
};

struct JoinStreamConfig {
  int id{};
  std::string name;
  std::string pipeline;
  std::string component;
  int idService{};
  int idSource{};
  std::vector<int> idSources;
  double xPos{};
  double yPos{};
  std::string valueType;
  servicelib::api::JoinType joinType{};
  JoinStorageGroup joinStorage{};
  int ttl{};
  bool renewTTL{};
  std::string functionPackage;
  std::string functionName;
  bool publicFunction{};
  std::string functionDescription;
  std::string functionInitializerGroup;
  std::string functionModule;
  PropertiesReader properties;

  servicelib::api::TransformationType GetType() const noexcept {
    return servicelib::api::TransformationType::kJoin;
  }
  const PropertiesReader& Properties() const { return properties; }
};

struct MultiJoinStreamConfig {
  int id{};
  std::string name;
  std::string pipeline;
  std::string component;
  int idService{};
  int idSource{};
  std::vector<int> idSources;
  double xPos{};
  double yPos{};
  std::string valueType;
  JoinStorageGroup joinStorage{};
  int ttl{};
  bool renewTTL{};
  std::string functionPackage;
  std::string functionName;
  bool publicFunction{};
  std::string functionDescription;
  std::string functionInitializerGroup;
  std::string functionModule;
  PropertiesReader properties;

  servicelib::api::TransformationType GetType() const noexcept {
    return servicelib::api::TransformationType::kMultiJoin;
  }
  const PropertiesReader& Properties() const { return properties; }
};

struct ProcessStreamConfig {
  int id{};
  std::string name;
  std::string pipeline;
  std::string component;
  int idService{};
  int idSource{};
  double xPos{};
  double yPos{};
  std::optional<servicelib::api::VisualStyle> visualStyle;
  std::string functionPackage;
  std::string functionName;
  bool publicFunction{};
  std::string functionDescription;
  std::string functionInitializerGroup;
  std::string functionModule;
  PropertiesReader properties;

  servicelib::api::TransformationType GetType() const noexcept {
    return servicelib::api::TransformationType::kProcess;
  }
  const PropertiesReader& Properties() const { return properties; }
};

struct FlatMapStreamConfig {
  int id{};
  std::string name;
  std::string pipeline;
  std::string component;
  int idService{};
  int idSource{};
  double xPos{};
  double yPos{};
  std::string valueType;
  std::string functionPackage;
  std::string functionName;
  bool publicFunction{};
  std::string functionDescription;
  std::string functionInitializerGroup;
  std::string functionModule;
  PropertiesReader properties;

  servicelib::api::TransformationType GetType() const noexcept {
    return servicelib::api::TransformationType::kFlatMap;
  }
  const PropertiesReader& Properties() const { return properties; }
};

struct FlatMapIterableStreamConfig {
  int id{};
  std::string name;
  std::string pipeline;
  std::string component;
  int idService{};
  int idSource{};
  double xPos{};
  double yPos{};
  std::string valueType;
  PropertiesReader properties;

  servicelib::api::TransformationType GetType() const noexcept {
    return servicelib::api::TransformationType::kFlatMapIterable;
  }
  const PropertiesReader& Properties() const { return properties; }
};

struct ConvertStreamConfig {
  int id{};
  std::string name;
  std::string pipeline;
  std::string component;
  int idService{};
  int idSource{};
  double xPos{};
  double yPos{};
  std::string valueType;
  PropertiesReader properties;

  servicelib::api::TransformationType GetType() const noexcept {
    return servicelib::api::TransformationType::kConvert;
  }
  const PropertiesReader& Properties() const { return properties; }
};

struct KeyByStreamConfig {
  int id{};
  std::string name;
  std::string pipeline;
  std::string component;
  int idService{};
  int idSource{};
  double xPos{};
  double yPos{};
  std::string keyType;
  std::string valueType;
  std::string functionPackage;
  std::string functionName;
  bool publicFunction{};
  std::string functionDescription;
  std::string functionInitializerGroup;
  std::string functionModule;
  PropertiesReader properties;

  servicelib::api::TransformationType GetType() const noexcept {
    return servicelib::api::TransformationType::kKeyBy;
  }
  const PropertiesReader& Properties() const { return properties; }
};

struct MergeStreamConfig {
  int id{};
  std::string name;
  std::string pipeline;
  std::string component;
  int idService{};
  std::vector<int> idSources;
  double xPos{};
  double yPos{};
  PropertiesReader properties;

  servicelib::api::TransformationType GetType() const noexcept {
    return servicelib::api::TransformationType::kMerge;
  }
  const PropertiesReader& Properties() const { return properties; }
};

struct SplitStreamConfig {
  int id{};
  std::string name;
  std::string pipeline;
  std::string component;
  int idService{};
  int idSource{};
  double xPos{};
  double yPos{};
  PropertiesReader properties;

  servicelib::api::TransformationType GetType() const noexcept {
    return servicelib::api::TransformationType::kSplit;
  }
  const PropertiesReader& Properties() const { return properties; }
};

struct CaseStreamConfig {
  int id{};
  std::string name;
  std::string pipeline;
  std::string component;
  int idService{};
  int idSource{};
  double xPos{};
  double yPos{};
  std::string functionPackage;
  std::string functionName;
  bool publicFunction{};
  std::string functionDescription;
  std::string functionInitializerGroup;
  std::string functionModule;
  PropertiesReader properties;

  servicelib::api::TransformationType GetType() const noexcept {
    return servicelib::api::TransformationType::kCase;
  }
  const PropertiesReader& Properties() const { return properties; }
};

struct WhenStreamConfig {
  int id{};
  std::string name;
  std::string pipeline;
  std::string component;
  int idService{};
  int idSource{};
  double xPos{};
  double yPos{};
  std::string valueType;
  PropertiesReader properties;

  servicelib::api::TransformationType GetType() const noexcept {
    return servicelib::api::TransformationType::kWhen;
  }
  const PropertiesReader& Properties() const { return properties; }
};

struct SinkStreamConfig {
  int id{};
  std::string name;
  std::string pipeline;
  std::string component;
  int idService{};
  int idSource{};
  double xPos{};
  double yPos{};
  int idEndpoint{};
  std::string valueType;
  PropertiesReader properties;

  servicelib::api::TransformationType GetType() const noexcept {
    return servicelib::api::TransformationType::kSink;
  }
  const PropertiesReader& Properties() const { return properties; }
};

struct QueryStreamConfig {
  int id{};
  std::string name;
  std::string pipeline;
  std::string component;
  int idService{};
  int idSource{};
  double xPos{};
  double yPos{};
  int idEndpoint{};
  std::string valueType;
  PropertiesReader properties;

  servicelib::api::TransformationType GetType() const noexcept {
    return servicelib::api::TransformationType::kQuery;
  }
  const PropertiesReader& Properties() const { return properties; }
};

// One operation on the connection of the current transaction. It has no endpoint.
struct StatementStreamConfig {
  int id{};
  std::string name;
  std::string pipeline;
  std::string component;
  int idService{};
  int idSource{};
  double xPos{};
  double yPos{};
  std::string queryOperation;
  std::string valueType;
  PropertiesReader properties;

  servicelib::api::TransformationType GetType() const noexcept {
    return servicelib::api::TransformationType::kStatement;
  }
  const PropertiesReader& Properties() const { return properties; }
};

struct CallGroupStreamConfig {
  int id{};
  std::string name;
  std::string pipeline;
  std::string component;
  int idService{};
  int idSource{};
  double xPos{};
  double yPos{};
  std::string callMode;
  std::int64_t timeout{};
  bool stopEarly{};
  std::string valueType;
  std::string functionPackage;
  std::string functionName;
  bool publicFunction{};
  std::string functionDescription;
  std::string functionInitializerGroup;
  std::string functionModule;
  PropertiesReader properties;

  servicelib::api::TransformationType GetType() const noexcept {
    return servicelib::api::TransformationType::kCallGroup;
  }
  const PropertiesReader& Properties() const { return properties; }
};

struct CycleLinkStreamConfig {
  int id{};
  std::string name;
  std::string pipeline;
  std::string component;
  int idService{};
  int idSource{};
  double xPos{};
  double yPos{};
  PropertiesReader properties;

  servicelib::api::TransformationType GetType() const noexcept {
    return servicelib::api::TransformationType::kCycleLink;
  }
  const PropertiesReader& Properties() const { return properties; }
};

struct DelayStreamConfig {
  int id{};
  std::string name;
  std::string pipeline;
  std::string component;
  int idService{};
  int idSource{};
  double xPos{};
  double yPos{};
  int duration{};
  std::string functionPackage;
  std::string functionName;
  bool publicFunction{};
  std::string functionDescription;
  std::string functionInitializerGroup;
  std::string functionModule;
  PropertiesReader properties;

  servicelib::api::TransformationType GetType() const noexcept {
    return servicelib::api::TransformationType::kDelay;
  }
  const PropertiesReader& Properties() const { return properties; }
};

// StreamConfigRef — аналог Go interface StreamConfig.
// Хранит reference внутрь объекта конфига (не владеет им).
class StreamConfigRef {
 public:
  using Variant =
      std::variant<std::reference_wrapper<const InputStreamConfig>,
                   std::reference_wrapper<const SubStreamConfig>,
                   std::reference_wrapper<const TransactionStreamConfig>,
                   std::reference_wrapper<const StatementStreamConfig>,
                   std::reference_wrapper<const CallGroupStreamConfig>,
                   std::reference_wrapper<const MapStreamConfig>,
                   std::reference_wrapper<const FilterStreamConfig>,
                   std::reference_wrapper<const JoinStreamConfig>,
                   std::reference_wrapper<const MultiJoinStreamConfig>,
                   std::reference_wrapper<const ProcessStreamConfig>,
                   std::reference_wrapper<const FlatMapStreamConfig>,
                   std::reference_wrapper<const FlatMapIterableStreamConfig>,
                   std::reference_wrapper<const ConvertStreamConfig>,
                   std::reference_wrapper<const KeyByStreamConfig>,
                   std::reference_wrapper<const MergeStreamConfig>,
                   std::reference_wrapper<const SplitStreamConfig>,
                   std::reference_wrapper<const CaseStreamConfig>,
                   std::reference_wrapper<const WhenStreamConfig>,
                   std::reference_wrapper<const SinkStreamConfig>,
                   std::reference_wrapper<const QueryStreamConfig>,
                   std::reference_wrapper<const CycleLinkStreamConfig>,
                   std::reference_wrapper<const DelayStreamConfig>>;

 private:
  template <typename F>
  decltype(auto) Visit(F&& f) const {
    return std::visit(
        [&](const auto& ref) -> decltype(auto) {
          return std::forward<F>(f)(ref.get());
        },
        value_);
  }

 public:
  StreamConfigRef(const InputStreamConfig& v) : value_(std::cref(v)) {}
  StreamConfigRef(const SubStreamConfig& v) : value_(std::cref(v)) {}
  StreamConfigRef(const TransactionStreamConfig& v) : value_(std::cref(v)) {}
  StreamConfigRef(const StatementStreamConfig& v) : value_(std::cref(v)) {}
  StreamConfigRef(const CallGroupStreamConfig& v) : value_(std::cref(v)) {}
  StreamConfigRef(const MapStreamConfig& v) : value_(std::cref(v)) {}
  StreamConfigRef(const FilterStreamConfig& v) : value_(std::cref(v)) {}
  StreamConfigRef(const JoinStreamConfig& v) : value_(std::cref(v)) {}
  StreamConfigRef(const MultiJoinStreamConfig& v) : value_(std::cref(v)) {}
  StreamConfigRef(const ProcessStreamConfig& v) : value_(std::cref(v)) {}
  StreamConfigRef(const FlatMapStreamConfig& v) : value_(std::cref(v)) {}
  StreamConfigRef(const FlatMapIterableStreamConfig& v)
      : value_(std::cref(v)) {}
  StreamConfigRef(const ConvertStreamConfig& v) : value_(std::cref(v)) {}
  StreamConfigRef(const KeyByStreamConfig& v) : value_(std::cref(v)) {}
  StreamConfigRef(const MergeStreamConfig& v) : value_(std::cref(v)) {}
  StreamConfigRef(const SplitStreamConfig& v) : value_(std::cref(v)) {}
  StreamConfigRef(const CaseStreamConfig& v) : value_(std::cref(v)) {}
  StreamConfigRef(const WhenStreamConfig& v) : value_(std::cref(v)) {}
  StreamConfigRef(const SinkStreamConfig& v) : value_(std::cref(v)) {}
  StreamConfigRef(const QueryStreamConfig& v) : value_(std::cref(v)) {}
  StreamConfigRef(const CycleLinkStreamConfig& v) : value_(std::cref(v)) {}
  StreamConfigRef(const DelayStreamConfig& v) : value_(std::cref(v)) {}

  int GetID() const {
    return Visit([](const auto& c) { return c.id; });
  }

  const std::string& GetName() const {
    return Visit([](const auto& c) -> const std::string& { return c.name; });
  }

  const std::string& GetPipeline() const {
    return Visit(
        [](const auto& c) -> const std::string& { return c.pipeline; });
  }

  const std::string& GetComponent() const {
    return Visit([](const auto& c) -> const std::string& { return c.component; });
  }

  servicelib::api::TransformationType GetType() const {
    return Visit([](const auto& c) { return c.GetType(); });
  }

  int GetIdService() const {
    return Visit([](const auto& c) { return c.idService; });
  }

  int GetIdSource() const {
    return Visit([](const auto& c) -> int {
      if constexpr (requires { c.idSource; }) {
        return c.idSource;
      } else {
        return 0;
      }
    });
  }

  const std::vector<int>& GetIdSources() const {
    static const std::vector<int> kEmpty;
    return Visit([](const auto& c) -> const std::vector<int>& {
      if constexpr (requires { c.idSources; }) {
        return c.idSources;
      } else {
        return kEmpty;
      }
    });
  }

  double GetXPos() const {
    return Visit([](const auto& c) { return c.xPos; });
  }

  double GetYPos() const {
    return Visit([](const auto& c) { return c.yPos; });
  }

  // Аналог Go type assertion: v.(*InputStreamConfig)
  template <typename T>
  const T* As() const {
    if (auto* p = std::get_if<std::reference_wrapper<const T>>(&value_)) {
      return &p->get();
    }
    return nullptr;
  }

 private:
  Variant value_;
};

inline InputStreamConfig Parse(const YamlValue& value,
                               TypeTag<InputStreamConfig>) {
  InputStreamConfig result;
  result.id = value["id"].As<int>(0);
  result.name = value["name"].As<std::string>("");
  result.pipeline = value["pipeline"].As<std::string>("");
  result.component = value["component"].As<std::string>("");
  result.idService = value["idService"].As<int>(0);
  result.idSource = value["idSource"].As<int>(0);
  result.idSources =
      value["idSources"].As<std::vector<int>>(std::vector<int>{});
  result.xPos = value["xPos"].As<double>(0.0);
  result.yPos = value["yPos"].As<double>(0.0);
  result.valueType = value["valueType"].As<std::string>("");
  result.idEndpoint = value["idEndpoint"].As<int>(0);
  detail::ParseRemainingProperties(
      value,
      {"id", "name", "pipeline", "component", "idService", "idSource", "idSources", "xPos", "yPos",
       "valueType", "idEndpoint"},
      result.properties);
  return result;
}

namespace detail {
inline void ParseEntry(const YamlValue& value, SubStreamConfig& result) {
  result.id = value["id"].As<int>(0);
  result.name = value["name"].As<std::string>("");
  result.pipeline = value["pipeline"].As<std::string>("");
  result.component = value["component"].As<std::string>("");
  result.idService = value["idService"].As<int>(0);
  result.idSource = value["idSource"].As<int>(0);
  result.xPos = value["xPos"].As<double>(0.0);
  result.yPos = value["yPos"].As<double>(0.0);
  result.valueType = value["valueType"].As<std::string>("");
}
}  // namespace detail

inline SubStreamConfig Parse(const YamlValue& value, TypeTag<SubStreamConfig>) {
  SubStreamConfig result;
  detail::ParseEntry(value, result);
  detail::ParseRemainingProperties(
      value,
      {"id", "name", "pipeline", "component", "idService", "idSource", "xPos", "yPos",
       "valueType"},
      result.properties);
  return result;
}

inline TransactionStreamConfig Parse(const YamlValue& value, TypeTag<TransactionStreamConfig>) {
  TransactionStreamConfig result;
  detail::ParseEntry(value, result);
  result.idEndpoint = value["idEndpoint"].As<int>(0);
  detail::ParseRemainingProperties(
      value,
      {"id", "name", "pipeline", "component", "idService", "idSource", "xPos", "yPos",
       "valueType", "idEndpoint"},
      result.properties);
  return result;
}

inline MapStreamConfig Parse(const YamlValue& value,
                             TypeTag<MapStreamConfig>) {
  MapStreamConfig result;
  result.id = value["id"].As<int>(0);
  result.name = value["name"].As<std::string>("");
  result.pipeline = value["pipeline"].As<std::string>("");
  result.component = value["component"].As<std::string>("");
  result.idService = value["idService"].As<int>(0);
  result.idSource = value["idSource"].As<int>(0);
  result.xPos = value["xPos"].As<double>(0.0);
  result.yPos = value["yPos"].As<double>(0.0);
  result.valueType = value["valueType"].As<std::string>("");
  detail::ParseFunctionFields(value, result);
  detail::ParseRemainingProperties(
      value,
      {"id", "name", "pipeline", "component", "idService", "idSource", "xPos", "yPos", "valueType",
       "functionPackage", "functionName", "publicFunction", "functionDescription",
       "functionInitializerGroup", "functionModule"},
      result.properties);
  return result;
}

inline FilterStreamConfig Parse(
    const YamlValue& value,
    TypeTag<FilterStreamConfig>) {
  FilterStreamConfig result;
  result.id = value["id"].As<int>(0);
  result.name = value["name"].As<std::string>("");
  result.pipeline = value["pipeline"].As<std::string>("");
  result.component = value["component"].As<std::string>("");
  result.idService = value["idService"].As<int>(0);
  result.idSource = value["idSource"].As<int>(0);
  result.xPos = value["xPos"].As<double>(0.0);
  result.yPos = value["yPos"].As<double>(0.0);
  detail::ParseFunctionFields(value, result);
  detail::ParseRemainingProperties(
      value,
      {"id", "name", "pipeline", "component", "idService", "idSource", "xPos", "yPos", "functionPackage",
       "functionName", "publicFunction", "functionDescription", "functionInitializerGroup",
       "functionModule"},
      result.properties);
  return result;
}

inline JoinStreamConfig Parse(const YamlValue& value,
                              TypeTag<JoinStreamConfig>) {
  JoinStreamConfig result;
  result.id = value["id"].As<int>(0);
  result.name = value["name"].As<std::string>("");
  result.pipeline = value["pipeline"].As<std::string>("");
  result.component = value["component"].As<std::string>("");
  result.idService = value["idService"].As<int>(0);
  result.idSource = value["idSource"].As<int>(0);
  result.idSources =
      value["idSources"].As<std::vector<int>>(std::vector<int>{});
  result.xPos = value["xPos"].As<double>(0.0);
  result.yPos = value["yPos"].As<double>(0.0);
  result.valueType = value["valueType"].As<std::string>("");
  result.joinType = value["joinType"].As<servicelib::api::JoinType>(
      servicelib::api::JoinType::kUndefined);
  result.joinStorage = value["joinStorage"].As<JoinStorageGroup>(JoinStorageGroup{});
  result.ttl = value["ttl"].As<int>(0);
  result.renewTTL = value["renewTTL"].As<bool>(false);
  detail::ParseFunctionFields(value, result);
  detail::ParseRemainingProperties(
      value,
      {"id", "name", "pipeline", "component", "idService", "idSource", "idSources", "xPos", "yPos",
       "valueType", "joinType", "joinStorage", "ttl", "renewTTL", "functionPackage",
       "functionName", "publicFunction", "functionDescription", "functionInitializerGroup",
       "functionModule"},
      result.properties);
  return result;
}

inline MultiJoinStreamConfig Parse(
    const YamlValue& value,
    TypeTag<MultiJoinStreamConfig>) {
  MultiJoinStreamConfig result;
  result.id = value["id"].As<int>(0);
  result.name = value["name"].As<std::string>("");
  result.pipeline = value["pipeline"].As<std::string>("");
  result.component = value["component"].As<std::string>("");
  result.idService = value["idService"].As<int>(0);
  result.idSource = value["idSource"].As<int>(0);
  result.idSources =
      value["idSources"].As<std::vector<int>>(std::vector<int>{});
  result.xPos = value["xPos"].As<double>(0.0);
  result.yPos = value["yPos"].As<double>(0.0);
  result.valueType = value["valueType"].As<std::string>("");
  result.joinStorage = value["joinStorage"].As<JoinStorageGroup>(JoinStorageGroup{});
  result.ttl = value["ttl"].As<int>(0);
  result.renewTTL = value["renewTTL"].As<bool>(false);
  detail::ParseFunctionFields(value, result);
  detail::ParseRemainingProperties(
      value,
      {"id", "name", "pipeline", "component", "idService", "idSource", "idSources", "xPos", "yPos",
       "valueType", "joinStorage", "ttl", "renewTTL", "functionPackage", "functionName",
       "publicFunction", "functionDescription", "functionInitializerGroup", "functionModule"},
      result.properties);
  return result;
}

inline ProcessStreamConfig Parse(
    const YamlValue& value,
    TypeTag<ProcessStreamConfig>) {
  ProcessStreamConfig result;
  result.id = value["id"].As<int>(0);
  result.name = value["name"].As<std::string>("");
  result.pipeline = value["pipeline"].As<std::string>("");
  result.component = value["component"].As<std::string>("");
  result.idService = value["idService"].As<int>(0);
  result.idSource = value["idSource"].As<int>(0);
  result.xPos = value["xPos"].As<double>(0.0);
  result.yPos = value["yPos"].As<double>(0.0);
  if (!value["visualStyle"].IsMissing()) {
    result.visualStyle = value["visualStyle"].As<servicelib::api::VisualStyle>();
  }
  detail::ParseFunctionFields(value, result);
  detail::ParseRemainingProperties(
      value,
      {"id", "name", "pipeline", "component", "idService", "idSource", "xPos", "yPos", "visualStyle",
       "functionPackage", "functionName", "publicFunction", "functionDescription",
       "functionInitializerGroup", "functionModule"},
      result.properties);
  return result;
}

inline FlatMapStreamConfig Parse(
    const YamlValue& value,
    TypeTag<FlatMapStreamConfig>) {
  FlatMapStreamConfig result;
  result.id = value["id"].As<int>(0);
  result.name = value["name"].As<std::string>("");
  result.pipeline = value["pipeline"].As<std::string>("");
  result.component = value["component"].As<std::string>("");
  result.idService = value["idService"].As<int>(0);
  result.idSource = value["idSource"].As<int>(0);
  result.xPos = value["xPos"].As<double>(0.0);
  result.yPos = value["yPos"].As<double>(0.0);
  result.valueType = value["valueType"].As<std::string>("");
  detail::ParseFunctionFields(value, result);
  detail::ParseRemainingProperties(
      value,
      {"id", "name", "pipeline", "component", "idService", "idSource", "xPos", "yPos", "valueType",
       "functionPackage", "functionName", "publicFunction", "functionDescription",
       "functionInitializerGroup", "functionModule"},
      result.properties);
  return result;
}

inline FlatMapIterableStreamConfig Parse(
    const YamlValue& value,
    TypeTag<FlatMapIterableStreamConfig>) {
  FlatMapIterableStreamConfig result;
  result.id = value["id"].As<int>(0);
  result.name = value["name"].As<std::string>("");
  result.pipeline = value["pipeline"].As<std::string>("");
  result.component = value["component"].As<std::string>("");
  result.idService = value["idService"].As<int>(0);
  result.idSource = value["idSource"].As<int>(0);
  result.xPos = value["xPos"].As<double>(0.0);
  result.yPos = value["yPos"].As<double>(0.0);
  result.valueType = value["valueType"].As<std::string>("");
  detail::ParseRemainingProperties(
      value, {"id", "name", "pipeline", "component", "idService", "idSource", "xPos", "yPos", "valueType"},
      result.properties);
  return result;
}

inline ConvertStreamConfig Parse(
    const YamlValue& value,
    TypeTag<ConvertStreamConfig>) {
  ConvertStreamConfig result;
  result.id = value["id"].As<int>(0);
  result.name = value["name"].As<std::string>("");
  result.pipeline = value["pipeline"].As<std::string>("");
  result.component = value["component"].As<std::string>("");
  result.idService = value["idService"].As<int>(0);
  result.idSource = value["idSource"].As<int>(0);
  result.xPos = value["xPos"].As<double>(0.0);
  result.yPos = value["yPos"].As<double>(0.0);
  result.valueType = value["valueType"].As<std::string>("");
  detail::ParseRemainingProperties(
      value, {"id", "name", "pipeline", "component", "idService", "idSource", "xPos", "yPos", "valueType"},
      result.properties);
  return result;
}

inline KeyByStreamConfig Parse(const YamlValue& value,
                               TypeTag<KeyByStreamConfig>) {
  KeyByStreamConfig result;
  result.id = value["id"].As<int>(0);
  result.name = value["name"].As<std::string>("");
  result.pipeline = value["pipeline"].As<std::string>("");
  result.component = value["component"].As<std::string>("");
  result.idService = value["idService"].As<int>(0);
  result.idSource = value["idSource"].As<int>(0);
  result.xPos = value["xPos"].As<double>(0.0);
  result.yPos = value["yPos"].As<double>(0.0);
  result.keyType = value["keyType"].As<std::string>("");
  result.valueType = value["valueType"].As<std::string>("");
  detail::ParseFunctionFields(value, result);
  detail::ParseRemainingProperties(
      value,
      {"id", "name", "pipeline", "component", "idService", "idSource", "xPos", "yPos", "keyType",
       "valueType", "functionPackage", "functionName", "publicFunction",
       "functionDescription", "functionInitializerGroup", "functionModule"},
      result.properties);
  return result;
}

inline MergeStreamConfig Parse(const YamlValue& value,
                               TypeTag<MergeStreamConfig>) {
  MergeStreamConfig result;
  result.id = value["id"].As<int>(0);
  result.name = value["name"].As<std::string>("");
  result.pipeline = value["pipeline"].As<std::string>("");
  result.component = value["component"].As<std::string>("");
  result.idService = value["idService"].As<int>(0);
  result.idSources =
      value["idSources"].As<std::vector<int>>(std::vector<int>{});
  result.xPos = value["xPos"].As<double>(0.0);
  result.yPos = value["yPos"].As<double>(0.0);
  detail::ParseRemainingProperties(
      value, {"id", "name", "pipeline", "component", "idService", "idSources", "xPos", "yPos"},
      result.properties);
  return result;
}

inline SplitStreamConfig Parse(const YamlValue& value,
                               TypeTag<SplitStreamConfig>) {
  SplitStreamConfig result;
  result.id = value["id"].As<int>(0);
  result.name = value["name"].As<std::string>("");
  result.pipeline = value["pipeline"].As<std::string>("");
  result.component = value["component"].As<std::string>("");
  result.idService = value["idService"].As<int>(0);
  result.idSource = value["idSource"].As<int>(0);
  result.xPos = value["xPos"].As<double>(0.0);
  result.yPos = value["yPos"].As<double>(0.0);
  detail::ParseRemainingProperties(
      value, {"id", "name", "pipeline", "component", "idService", "idSource", "xPos", "yPos"},
      result.properties);
  return result;
}

inline CaseStreamConfig Parse(const YamlValue& value,
                              TypeTag<CaseStreamConfig>) {
  CaseStreamConfig result;
  result.id = value["id"].As<int>(0);
  result.name = value["name"].As<std::string>("");
  result.pipeline = value["pipeline"].As<std::string>("");
  result.component = value["component"].As<std::string>("");
  result.idService = value["idService"].As<int>(0);
  result.idSource = value["idSource"].As<int>(0);
  result.xPos = value["xPos"].As<double>(0.0);
  result.yPos = value["yPos"].As<double>(0.0);
  detail::ParseFunctionFields(value, result);
  detail::ParseRemainingProperties(
      value,
      {"id", "name", "pipeline", "component", "idService", "idSource", "xPos", "yPos", "functionPackage",
       "functionName", "publicFunction", "functionDescription", "functionInitializerGroup",
       "functionModule"},
      result.properties);
  return result;
}

inline WhenStreamConfig Parse(const YamlValue& value,
                              TypeTag<WhenStreamConfig>) {
  WhenStreamConfig result;
  result.id = value["id"].As<int>(0);
  result.name = value["name"].As<std::string>("");
  result.pipeline = value["pipeline"].As<std::string>("");
  result.component = value["component"].As<std::string>("");
  result.idService = value["idService"].As<int>(0);
  result.idSource = value["idSource"].As<int>(0);
  result.xPos = value["xPos"].As<double>(0.0);
  result.yPos = value["yPos"].As<double>(0.0);
  result.valueType = value["valueType"].As<std::string>("");
  detail::ParseRemainingProperties(
      value, {"id", "name", "pipeline", "component", "idService", "idSource", "xPos", "yPos", "valueType"},
      result.properties);
  return result;
}

inline SinkStreamConfig Parse(const YamlValue& value,
                              TypeTag<SinkStreamConfig>) {
  SinkStreamConfig result;
  result.id = value["id"].As<int>(0);
  result.name = value["name"].As<std::string>("");
  result.pipeline = value["pipeline"].As<std::string>("");
  result.component = value["component"].As<std::string>("");
  result.idService = value["idService"].As<int>(0);
  result.idSource = value["idSource"].As<int>(0);
  result.xPos = value["xPos"].As<double>(0.0);
  result.yPos = value["yPos"].As<double>(0.0);
  result.idEndpoint = value["idEndpoint"].As<int>(0);
  result.valueType = value["valueType"].As<std::string>("");
  detail::ParseRemainingProperties(
      value,
      {"id", "name", "pipeline", "component", "idService", "idSource", "xPos", "yPos", "idEndpoint",
       "valueType"},
      result.properties);
  return result;
}

inline QueryStreamConfig Parse(const YamlValue& value,
                              TypeTag<QueryStreamConfig>) {
  QueryStreamConfig result;
  result.id = value["id"].As<int>(0);
  result.name = value["name"].As<std::string>("");
  result.pipeline = value["pipeline"].As<std::string>("");
  result.component = value["component"].As<std::string>("");
  result.idService = value["idService"].As<int>(0);
  result.idSource = value["idSource"].As<int>(0);
  result.xPos = value["xPos"].As<double>(0.0);
  result.yPos = value["yPos"].As<double>(0.0);
  result.idEndpoint = value["idEndpoint"].As<int>(0);
  result.valueType = value["valueType"].As<std::string>("");
  detail::ParseRemainingProperties(
      value,
      {"id", "name", "pipeline", "component", "idService", "idSource", "xPos", "yPos", "idEndpoint",
       "valueType"},
      result.properties);
  return result;
}

inline StatementStreamConfig Parse(const YamlValue& value, TypeTag<StatementStreamConfig>) {
  StatementStreamConfig result;
  result.id = value["id"].As<int>(0);
  result.name = value["name"].As<std::string>("");
  result.pipeline = value["pipeline"].As<std::string>("");
  result.component = value["component"].As<std::string>("");
  result.idService = value["idService"].As<int>(0);
  result.idSource = value["idSource"].As<int>(0);
  result.xPos = value["xPos"].As<double>(0.0);
  result.yPos = value["yPos"].As<double>(0.0);
  result.queryOperation = value["queryOperation"].As<std::string>("");
  result.valueType = value["valueType"].As<std::string>("");
  detail::ParseRemainingProperties(
      value,
      {"id", "name", "pipeline", "component", "idService", "idSource", "xPos", "yPos",
       "queryOperation", "valueType"},
      result.properties);
  return result;
}

inline CallGroupStreamConfig Parse(const YamlValue& value, TypeTag<CallGroupStreamConfig>) {
  CallGroupStreamConfig result;
  result.id = value["id"].As<int>(0);
  result.name = value["name"].As<std::string>("");
  result.pipeline = value["pipeline"].As<std::string>("");
  result.component = value["component"].As<std::string>("");
  result.idService = value["idService"].As<int>(0);
  result.idSource = value["idSource"].As<int>(0);
  result.xPos = value["xPos"].As<double>(0.0);
  result.yPos = value["yPos"].As<double>(0.0);
  result.callMode = value["callMode"].As<std::string>("");
  result.timeout = value["timeout"].As<std::int64_t>(0);
  result.stopEarly = value["stopEarly"].As<bool>(false);
  result.valueType = value["valueType"].As<std::string>("");
  detail::ParseFunctionFields(value, result);
  detail::ParseRemainingProperties(
      value,
      {"id", "name", "pipeline", "component", "idService", "idSource", "xPos", "yPos",
       "callMode", "timeout", "stopEarly", "valueType", "functionPackage", "functionName",
       "publicFunction", "functionDescription", "functionInitializerGroup", "functionModule"},
      result.properties);
  return result;
}

inline CycleLinkStreamConfig Parse(
    const YamlValue& value,
    TypeTag<CycleLinkStreamConfig>) {
  CycleLinkStreamConfig result;
  result.id = value["id"].As<int>(0);
  result.name = value["name"].As<std::string>("");
  result.pipeline = value["pipeline"].As<std::string>("");
  result.component = value["component"].As<std::string>("");
  result.idService = value["idService"].As<int>(0);
  result.idSource = value["idSource"].As<int>(0);
  result.xPos = value["xPos"].As<double>(0.0);
  result.yPos = value["yPos"].As<double>(0.0);
  detail::ParseRemainingProperties(
      value, {"id", "name", "pipeline", "component", "idService", "idSource", "xPos", "yPos"},
      result.properties);
  return result;
}

inline DelayStreamConfig Parse(const YamlValue& value,
                               TypeTag<DelayStreamConfig>) {
  DelayStreamConfig result;
  result.id = value["id"].As<int>(0);
  result.name = value["name"].As<std::string>("");
  result.pipeline = value["pipeline"].As<std::string>("");
  result.component = value["component"].As<std::string>("");
  result.idService = value["idService"].As<int>(0);
  result.idSource = value["idSource"].As<int>(0);
  result.xPos = value["xPos"].As<double>(0.0);
  result.yPos = value["yPos"].As<double>(0.0);
  result.duration = value["duration"].As<int>(0);
  detail::ParseFunctionFields(value, result);
  detail::ParseRemainingProperties(
      value,
      {"id", "name", "pipeline", "component", "idService", "idSource", "xPos", "yPos", "duration",
       "functionPackage", "functionName", "publicFunction", "functionDescription",
       "functionInitializerGroup", "functionModule"},
      result.properties);
  return result;
}

}  // namespace servicelib::config
