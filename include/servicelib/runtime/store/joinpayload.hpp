#pragma once

#include <algorithm>
#include <array>
#include <chrono>
#include <cstddef>
#include <cstdint>
#include <filesystem>
#include <limits>
#include <memory>
#include <stdexcept>
#include <string>
#include <string_view>
#include <vector>

#include <openssl/rand.h>
#include <openssl/sha.h>

#include <servicelib/runtime/store/joinstore.hpp>

#ifdef SERVICELIB_JOIN_ROCKSDB
#include <rocksdb/db.h>
#include <rocksdb/options.h>
#include <rocksdb/version.h>
#endif
#ifdef SERVICELIB_JOIN_AEROSPIKE
#include <aerospike/aerospike.h>
#include <aerospike/aerospike_key.h>
#include <aerospike/as_config.h>
#include <aerospike/as_record.h>
#endif

namespace servicelib::store {

inline std::string hexJoinBytes(const unsigned char* bytes, std::size_t count) {
  static constexpr char digits[] = "0123456789abcdef";
  std::string result;
  result.reserve(count * 2);
  for (std::size_t i = 0; i < count; ++i) {
    result.push_back(digits[bytes[i] >> 4]);
    result.push_back(digits[bytes[i] & 15]);
  }
  return result;
}

inline std::string newJoinPayloadId() {
  std::array<unsigned char, 16> bytes{};
  if (RAND_bytes(bytes.data(), static_cast<int>(bytes.size())) != 1)
    throw std::runtime_error("cannot generate join payload id");
  return hexJoinBytes(bytes.data(), bytes.size());
}

inline void appendJoinCount(serde::SerdeData& data, std::size_t size) {
  if (size > std::numeric_limits<std::uint32_t>::max())
    throw std::runtime_error("join payload is too large");
  for (int shift = 24; shift >= 0; shift -= 8)
    data.push_back(static_cast<std::byte>((size >> shift) & 255));
}

inline std::size_t readJoinCount(serde::SerdeView& data) {
  if (data.size() < 4) throw std::runtime_error("invalid join payload length");
  std::size_t count{};
  for (const auto byte : data.first(4)) count = (count << 8) | std::to_integer<unsigned>(byte);
  data = data.subspan(4);
  if (count > data.size()) throw std::runtime_error("invalid join payload length");
  return count;
}

inline serde::SerdeData encodeJoinValues(const JoinValues& values, const JoinStorageConfig& config) {
  serde::SerdeData data;
  appendJoinCount(data, values.size());
  for (std::size_t index = 0; index < values.size(); ++index) {
    const auto& group = values[index];
    appendJoinCount(data, group.size());
    if (group.empty()) continue;
    if (index >= config.serializers.size() || !config.serializers[index] || config.serializers[index]->IsStub())
      throw std::runtime_error("join input has no serializer");
    for (const auto& value : group) {
      auto encoded = config.serializers[index]->SerializeObj(value);
      appendJoinCount(data, encoded.size());
      data.insert(data.end(), encoded.begin(), encoded.end());
    }
  }
  return data;
}

inline JoinValues decodeJoinValues(serde::SerdeView data, const JoinStorageConfig& config) {
  JoinValues values(readJoinCount(data));
  for (std::size_t index = 0; index < values.size(); ++index) {
    const auto count = readJoinCount(data);
    if (count == 0) continue;
    if (index >= config.serializers.size() || !config.serializers[index] || config.serializers[index]->IsStub())
      throw std::runtime_error("join input has no serializer");
    for (std::size_t i = 0; i < count; ++i) {
      const auto length = readJoinCount(data);
      values[index].push_back(config.serializers[index]->DeserializeObj(data.first(length)));
      data = data.subspan(length);
    }
  }
  if (!data.empty()) throw std::runtime_error("trailing bytes in join payload");
  return values;
}

class JoinPayload {
 public:
  virtual ~JoinPayload() = default;
  virtual void start() = 0;
  virtual void stop() = 0;
  virtual serde::SerdeData get(const std::string& id) = 0;
  virtual void put(const std::string& id, const serde::SerdeData& data, JoinStorageConfig::Duration ttl) = 0;
  virtual void erase(const std::string& id) = 0;
};

#ifdef SERVICELIB_JOIN_ROCKSDB
class RocksDBJoinPayload final : public JoinPayload {
 public:
  RocksDBJoinPayload(std::string root, const std::string& service, const std::string& stream) {
    if (root.empty()) throw std::invalid_argument("RocksDB path must not be empty");
    const auto identity = service + '\0' + stream;
    std::array<unsigned char, SHA256_DIGEST_LENGTH> digest{};
    SHA256(reinterpret_cast<const unsigned char*>(identity.data()), identity.size(), digest.data());
    path_ = std::filesystem::path(std::move(root)) / ("join-" + hexJoinBytes(digest.data(), 16));
  }

  void start() override {
    std::filesystem::create_directories(path_.parent_path());
    rocksdb::Options options;
    options.create_if_missing = true;
    if (std::filesystem::exists(path_)) check(rocksdb::DestroyDB(path_.string(), options));
#if ROCKSDB_MAJOR > 9
    check(rocksdb::DB::Open(options, path_.string(), &db_));
#else
    rocksdb::DB* db = nullptr;
    check(rocksdb::DB::Open(options, path_.string(), &db));
    db_.reset(db);
#endif
  }

  void stop() override {
    if (!db_) return;
    db_.reset();
    check(rocksdb::DestroyDB(path_.string(), rocksdb::Options{}));
  }

  serde::SerdeData get(const std::string& id) override {
    std::string value;
    check(db_->Get(rocksdb::ReadOptions{}, id, &value));
    const auto* begin = reinterpret_cast<const std::byte*>(value.data());
    return {begin, begin + value.size()};
  }

  void put(const std::string& id, const serde::SerdeData& data, JoinStorageConfig::Duration) override {
    rocksdb::WriteOptions options;
    options.disableWAL = true;
    check(db_->Put(options, id, rocksdb::Slice(reinterpret_cast<const char*>(data.data()), data.size())));
  }

  void erase(const std::string& id) override { check(db_->Delete(rocksdb::WriteOptions{}, id)); }

 private:
  static void check(const rocksdb::Status& status) {
    if (!status.ok()) throw std::runtime_error(status.ToString());
  }
  std::filesystem::path path_;
  std::unique_ptr<rocksdb::DB> db_;
};
#endif

#ifdef SERVICELIB_JOIN_AEROSPIKE
class AerospikeJoinPayload final : public JoinPayload {
 public:
  explicit AerospikeJoinPayload(const config::AerospikeJoinStorageConfig& config)
      : hosts_(config.hosts), namespace_(config.namespaceName), set_(config.set),
        user_(config.username), password_(config.password), timeout_(static_cast<std::uint32_t>(config.timeoutMs)) {}

  ~AerospikeJoinPayload() override { if (client_) stop(); }

  void start() override {
    as_config config;
    as_config_init(&config);
    if (!as_config_add_hosts(&config, hosts_.c_str(), 3000) ||
        (!user_.empty() && !as_config_set_user(&config, user_.c_str(), password_.c_str()))) {
      as_config_destroy(&config);
      throw std::invalid_argument("invalid Aerospike connection settings");
    }
    config.conn_timeout_ms = timeout_;
    client_ = aerospike_new(&config);
    if (!client_) throw std::runtime_error("cannot allocate Aerospike client");
    try {
      as_error error;
      check(aerospike_connect(client_, &error), error);
      const auto probe = "probe-" + newJoinPayloadId();
      put(probe, {std::byte{0}}, std::chrono::seconds(1));
      erase(probe);
    } catch (...) {
      stop();
      throw;
    }
  }
  void stop() override {
    if (!client_) return;
    as_error error;
    aerospike_close(client_, &error);
    aerospike_destroy(client_);
    client_ = nullptr;
  }

  serde::SerdeData get(const std::string& id) override {
    Key key(namespace_, set_, id);
    as_policy_read policy;
    as_policy_read_init(&policy);
    setTimeout(policy.base);
    policy.read_touch_ttl_percent = -1;
    as_record* record = nullptr;
    as_error error;
    check(aerospike_key_get(client_, &error, &policy, &key.value, &record), error);
    std::unique_ptr<as_record, decltype(&as_record_destroy)> owner(record, &as_record_destroy);
    const auto* bytes = as_record_get_bytes(record, "payload");
    if (!bytes) throw std::runtime_error("invalid join payload");
    const auto* begin = reinterpret_cast<const std::byte*>(as_bytes_get(bytes));
    return {begin, begin + as_bytes_size(bytes)};
  }
  void put(const std::string& id, const serde::SerdeData& data, JoinStorageConfig::Duration ttl) override {
    if (data.size() > std::numeric_limits<std::uint32_t>::max()) throw std::runtime_error("join payload is too large");
    Key key(namespace_, set_, id);
    as_policy_write policy;
    as_policy_write_init(&policy);
    setTimeout(policy.base);
    const auto seconds = std::chrono::ceil<std::chrono::seconds>(std::max(ttl, JoinStorageConfig::Duration::zero())).count();
    policy.ttl = static_cast<std::uint32_t>(std::min<std::int64_t>(seconds + 60, std::numeric_limits<std::uint32_t>::max() - 2));
    as_record record;
    as_record_inita(&record, 1);
    record.ttl = policy.ttl;
    if (!as_record_set_raw(&record, "payload", reinterpret_cast<const std::uint8_t*>(data.data()), static_cast<std::uint32_t>(data.size()))) {
      as_record_destroy(&record);
      throw std::runtime_error("cannot create Aerospike join payload");
    }
    as_error error;
    const auto status = aerospike_key_put(client_, &error, &policy, &key.value, &record);
    as_record_destroy(&record);
    check(status, error);
  }
  void erase(const std::string& id) override {
    Key key(namespace_, set_, id);
    as_policy_remove policy;
    as_policy_remove_init(&policy);
    setTimeout(policy.base);
    as_error error;
    const auto status = aerospike_key_remove(client_, &error, &policy, &key.value);
    if (status != AEROSPIKE_ERR_RECORD_NOT_FOUND) check(status, error);
  }
 private:
  struct Key {
    as_key value;
    Key(const std::string& ns, const std::string& set, const std::string& id) {
      if (!as_key_init_str(&value, ns.c_str(), set.c_str(), id.c_str()))
        throw std::invalid_argument("invalid Aerospike join key");
    }
    ~Key() { as_key_destroy(&value); }
  };
  static void check(as_status status, const as_error& error) {
    if (status != AEROSPIKE_OK) throw std::runtime_error(error.message);
  }
  void setTimeout(as_policy_base& policy) const {
    policy.socket_timeout = timeout_;
    policy.total_timeout = timeout_;
    policy.max_retries = 0;
  }
  std::string hosts_, namespace_, set_, user_, password_;
  std::uint32_t timeout_{};
  aerospike* client_{};
};
#endif

inline std::shared_ptr<JoinPayload> makeJoinPayload(const servicelib::config::JoinStorageGroup& group, [[maybe_unused]] const std::string& service, [[maybe_unused]] const JoinStorageConfig& config) {
  group.Validate();
  switch (group.GetType()) {
    case api::JoinStorageType::kHashMap: return {};
    case api::JoinStorageType::kRocksDB:
#ifdef SERVICELIB_JOIN_ROCKSDB
      return std::make_shared<RocksDBJoinPayload>(group.rocksdb->path, service, config.name);
#else
      throw std::runtime_error("RocksDB Join support is not built into this service");
#endif
    case api::JoinStorageType::kAerospike:
#ifdef SERVICELIB_JOIN_AEROSPIKE
      return std::make_shared<AerospikeJoinPayload>(*group.aerospike);
#else
      throw std::runtime_error("Aerospike Join support is not built into this service");
#endif
    default: throw UnsupportedStoreError();
  }
}

inline const char* joinStorageScope(api::JoinStorageType type) {
  switch (type) {
    case api::JoinStorageType::kRocksDB: return "rocksdb_join_storage";
    case api::JoinStorageType::kAerospike: return "aerospike_join_storage";
    default: return "hashmap_join_storage";
  }
}

inline std::string joinExceptionText(const std::exception_ptr& error) {
  try { std::rethrow_exception(error); }
  catch (const std::exception& exception) { return exception.what(); }
  catch (...) { return "unknown join storage failure"; }
}

} // namespace servicelib::store
