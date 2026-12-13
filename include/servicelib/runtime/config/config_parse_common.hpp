#pragma once

#include <servicelib/runtime/config/properties.hpp>
#include <initializer_list>
#include <string>
#include <string_view>
#include <unordered_map>

#include <servicelib/runtime/config/yaml_value.hpp>

namespace servicelib::config {

namespace detail {

inline PropertyValue ParsePropertyValue(const YamlValue& value) {
const auto& node=value.node();
  if(node.IsNull() || !node.IsDefined()) return {};
  if(node.IsMap()) { PropertyValue::ObjectType values; for(auto it=node.begin();it!=node.end();++it) values.emplace(it->first.as<std::string>(),ParsePropertyValue(YamlValue(it->second))); return PropertyValue(std::move(values)); }
  if(node.IsSequence()) { PropertyValue::ArrayType values; for(auto it=node.begin();it!=node.end();++it) values.push_back(ParsePropertyValue(YamlValue(*it))); return PropertyValue(std::move(values)); }
  const auto text=node.Scalar();
  if(node.Tag()=="!" || node.Tag()=="tag:yaml.org,2002:str") return PropertyValue(text);
  if(text=="true"||text=="True"||text=="TRUE") return PropertyValue(true);
  if(text=="false"||text=="False"||text=="FALSE") return PropertyValue(false);
  std::int64_t signedValue; if(YAML::convert<std::int64_t>::decode(node,signedValue)) return PropertyValue(signedValue);
  std::uint64_t unsignedValue; if(YAML::convert<std::uint64_t>::decode(node,unsignedValue)) return PropertyValue(unsignedValue);
  double floatingValue; if(YAML::convert<double>::decode(node,floatingValue)) return PropertyValue(floatingValue);
  return PropertyValue(text);
}

template <typename T>
void ParseFunctionFields(const YamlValue& value, T& result) {
  result.functionName = value["functionName"].template As<std::string>("");
  result.functionPackage =
      value["functionPackage"].template As<std::string>("");
  result.publicFunction = value["publicFunction"].template As<bool>(false);
  result.functionDescription =
      value["functionDescription"].template As<std::string>("");
  result.functionInitializerGroup =
      value["functionInitializerGroup"].template As<std::string>("");
  result.functionModule =
      value["functionModule"].template As<std::string>("");
}

inline void ParseRemainingProperties(
    const YamlValue& value,
    std::initializer_list<std::string_view> knownKeys,
    PropertiesReader& properties) {
  if (!value.IsObject()) {
    return;
  }
  for (auto it = value.begin(); it != value.end(); ++it) {
    const std::string key = it.GetName();
    bool known = false;
    for (const auto& candidate : knownKeys) {
      if (candidate == key) {
        known = true;
        break;
      }
    }
    if (!known) {
      properties.Set(key, ParsePropertyValue(*it));
    }
  }
}

}  // namespace detail

}  // namespace servicelib::config
