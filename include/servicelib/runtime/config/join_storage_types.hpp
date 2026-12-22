#pragma once

#include <optional>
#include <stdexcept>
#include <string>

#include <servicelib/api/serviceapi.hpp>
#include <servicelib/runtime/config/config_parse_common.hpp>

namespace servicelib::config {

struct HashMapJoinStorageConfig {};

struct RocksDBJoinStorageConfig {
  std::string path;
};

struct AerospikeJoinStorageConfig {
  std::string hosts;
  std::string namespaceName;
  std::string set;
  std::string username;
  std::string password;
  int timeoutMs{};
};

struct JoinStorageGroup {
  std::optional<HashMapJoinStorageConfig> hashMap;
  std::optional<RocksDBJoinStorageConfig> rocksdb;
  std::optional<AerospikeJoinStorageConfig> aerospike;

  servicelib::api::JoinStorageType GetType() const noexcept {
    if (hashMap) return servicelib::api::JoinStorageType::kHashMap;
    if (rocksdb) return servicelib::api::JoinStorageType::kRocksDB;
    if (aerospike) return servicelib::api::JoinStorageType::kAerospike;
    return servicelib::api::JoinStorageType::kUndefined;
  }

  void Validate() const {
    const int count = static_cast<int>(hashMap.has_value()) +
                      static_cast<int>(rocksdb.has_value()) +
                      static_cast<int>(aerospike.has_value());
    if (count != 1) throw std::invalid_argument("exactly one join storage must be specified");
    if (rocksdb && rocksdb->path.empty()) throw std::invalid_argument("RocksDB path is required");
    if (aerospike && (aerospike->hosts.empty() || aerospike->namespaceName.empty() ||
                      aerospike->set.empty() || aerospike->timeoutMs <= 0)) {
      throw std::invalid_argument("Aerospike hosts, namespace, set and positive timeoutMs are required");
    }
  }
};

inline JoinStorageGroup Parse(const YamlValue& value, TypeTag<JoinStorageGroup>) {
  JoinStorageGroup result;
  if (!value["hashMap"].IsMissing()) result.hashMap.emplace();
  if (const auto config = value["rocksdb"]; !config.IsMissing()) {
    result.rocksdb = RocksDBJoinStorageConfig{config["path"].As<std::string>("")};
  }
  if (const auto config = value["aerospike"]; !config.IsMissing()) {
    result.aerospike = AerospikeJoinStorageConfig{
        config["hosts"].As<std::string>(""), config["namespace"].As<std::string>(""),
        config["set"].As<std::string>(""), config["username"].As<std::string>(""),
        config["password"].As<std::string>(""), config["timeoutMs"].As<int>(0)};
  }
  return result;
}

}  // namespace servicelib::config
