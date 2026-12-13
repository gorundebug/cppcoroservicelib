#pragma once
#include <chrono>
#include <cmath>
#include <cstdint>
#include <charconv>
#include <limits>
#include <map>
#include <optional>
#include <stdexcept>
#include <string>
#include <variant>
#include <vector>
#include <type_traits>
#include <boost/multiprecision/cpp_int.hpp>

namespace servicelib::config {
class PropertiesReader;
class PropertyError : public std::runtime_error {
 public:
  PropertyError(const std::string& path, const std::string& expected)
      : std::runtime_error("property '" + path + "': expected " + expected) {}
};
class PropertyValue {
 public:
  using ArrayType = std::vector<PropertyValue>;
  using ObjectType = std::map<std::string, PropertyValue>;
  PropertyValue() = default;
  explicit PropertyValue(bool value) : value_(value) {}
  explicit PropertyValue(std::int64_t value) : value_(value) {}
  explicit PropertyValue(std::uint64_t value) : value_(value) {}
  explicit PropertyValue(double value) : value_(value) {}
  explicit PropertyValue(std::string value) : value_(std::move(value)) {}
  explicit PropertyValue(ArrayType value) : value_(std::move(value)) {}
  explicit PropertyValue(ObjectType value) : value_(std::move(value)) {}
  bool IsNull() const { return std::holds_alternative<std::monostate>(value_); }
  std::string String() const { return Exact<std::string>("string"); }
  bool Bool() const { return Exact<bool>("boolean"); }
  template <typename T> T Integer() const {
    static_assert(std::is_integral_v<T> && !std::is_same_v<T,bool>);
    if (const auto* n = std::get_if<std::int64_t>(&value_)) {
      if constexpr (std::is_unsigned_v<T>) { if (*n < 0 || static_cast<std::uint64_t>(*n) > std::numeric_limits<T>::max()) Fail("unsigned integer without overflow"); }
      else if (*n < std::numeric_limits<T>::min() || *n > std::numeric_limits<T>::max()) Fail("integer without overflow");
      return static_cast<T>(*n);
    }
    if (const auto* n = std::get_if<std::uint64_t>(&value_)) {
      if (*n > static_cast<std::uint64_t>(std::numeric_limits<T>::max())) Fail("integer without overflow");
      return static_cast<T>(*n);
    }
    if (const auto* n = std::get_if<double>(&value_)) {
      const auto upper = std::ldexp(1.0, std::numeric_limits<T>::digits);
      const auto lower = std::is_signed_v<T> ? -upper : 0.;
      if (!std::isfinite(*n) || std::trunc(*n) != *n || *n < lower || *n >= upper) Fail("integer without overflow");
      return static_cast<T>(*n);
    }
    Fail("number");
  }
  int Int() const { return Integer<int>(); }
  unsigned Uint() const { return Integer<unsigned>(); }
  std::int8_t Int8() const { return Integer<std::int8_t>(); }
  std::int16_t Int16() const { return Integer<std::int16_t>(); }
  std::int32_t Int32() const { return Integer<std::int32_t>(); }
  std::int64_t Int64() const { return Integer<std::int64_t>(); }
  std::uint8_t UInt8() const { return Integer<std::uint8_t>(); }
  std::uint16_t UInt16() const { return Integer<std::uint16_t>(); }
  std::uint32_t UInt32() const { return Integer<std::uint32_t>(); }
  std::uint64_t UInt64() const { return Integer<std::uint64_t>(); }
  double Float64() const {
    double n;
    if (const auto* p = std::get_if<double>(&value_)) n = *p;
    else if (const auto* p = std::get_if<std::int64_t>(&value_)) n = static_cast<double>(*p);
    else if (const auto* p = std::get_if<std::uint64_t>(&value_)) n = static_cast<double>(*p);
    else Fail("number");
    if (!std::isfinite(n)) { Fail("finite number"); }
    return n;
  }
  float Float32() const { const auto n = Float64(); if (std::abs(n) > std::numeric_limits<float>::max()) Fail("finite float32"); return static_cast<float>(n); }
  PropertiesReader Object() const;
  ArrayType Array() const { return Exact<ArrayType>("array"); }
  // Signed nanoseconds. Numeric properties mean milliseconds.
  std::chrono::nanoseconds Duration() const {
    using boost::multiprecision::cpp_int;
    auto decimal = [&](std::string text, std::int64_t scale) -> cpp_int {
      int exponent = 0;
      if (auto pos = text.find_first_of("eE"); pos != std::string::npos) {
        const auto exp = text.substr(pos + 1); std::size_t consumed = 0;
        try { exponent = std::stoi(exp, &consumed); } catch (...) { Fail("duration without overflow"); }
        if (consumed != exp.size() || exponent < -1000 || exponent > 1000) { Fail("duration without overflow"); }
        text.resize(pos);
      }
      if (auto dot = text.find('.'); dot != std::string::npos) { exponent -= static_cast<int>(text.size()-dot-1); text.erase(dot,1); }
      bool negative = !text.empty() && text.front()=='-';
      if (!text.empty() && (text.front()=='-' || text.front()=='+')) text.erase(0,1);
      if (text.empty()) Fail("duration");
      cpp_int n=0;
      for (char c:text) { if(c<'0'||c>'9') Fail("duration"); n=n*10+(c-'0'); }
      n*=scale; if(negative) n=-n;
      cpp_int factor=1; for(int i=0;i<std::abs(exponent);++i) factor*=10;
      if(exponent>=0) n*=factor;
      else { if(n%factor!=0) Fail("whole nanoseconds"); n/=factor; }
      return n;
    };
    cpp_int total=0;
    if (const auto* text = std::get_if<std::string>(&value_)) {
      std::string rest=*text; bool negative=!rest.empty()&&rest.front()=='-';
      if(!rest.empty()&&(rest.front()=='+'||rest.front()=='-')) rest.erase(0,1);
      if(rest=="0") return std::chrono::nanoseconds::zero();
      if(rest.empty()) Fail("duration with units");
      const std::vector<std::pair<std::string,std::int64_t>> units={{"ns",1},{"us",1000},{"µs",1000},{"μs",1000},{"ms",1000000},{"s",1000000000},{"m",60000000000},{"h",3600000000000}};
      while(!rest.empty()) {
        auto end=rest.find_first_not_of("0123456789."); if(end==0||end==std::string::npos) Fail("duration with units");
        bool found=false;
        for(const auto& [unit,scale]:units) if(rest.compare(end,unit.size(),unit)==0) { total+=decimal(rest.substr(0,end),scale); rest.erase(0,end+unit.size()); found=true; break; }
        if(!found) Fail("duration with units");
      }
      if(negative) total=-total;
    } else if (const auto* n=std::get_if<std::int64_t>(&value_)) total=cpp_int(*n)*1000000;
    else if (const auto* n=std::get_if<std::uint64_t>(&value_)) total=cpp_int(*n)*1000000;
    else {
      auto floating=Float64(); char buffer[64]; auto result=std::to_chars(buffer,buffer+sizeof(buffer),floating);
      if(result.ec!=std::errc{}) { Fail("duration"); }
      total=decimal(std::string(buffer,result.ptr),1000000);
    }
    if(total<std::numeric_limits<std::int64_t>::min()||total>std::numeric_limits<std::int64_t>::max()) Fail("duration without overflow");
    return std::chrono::nanoseconds(total.convert_to<std::int64_t>());
  }
  PropertyValue WithPath(std::string path) const {
    auto result=*this; result.path_=std::move(path);
    if(auto* object=std::get_if<ObjectType>(&result.value_)) for(auto& [key,value]:*object) value=value.WithPath(result.path_+"."+key);
    if(auto* array=std::get_if<ArrayType>(&result.value_)) for(std::size_t i=0;i<array->size();++i) (*array)[i]=(*array)[i].WithPath(result.path_+"["+std::to_string(i)+"]");
    return result;
  }
 private:
  template<typename T> const T& Exact(const char* type) const { if(const auto* value=std::get_if<T>(&value_)) return *value; Fail(type); }
  [[noreturn]] void Fail(const std::string& type) const { throw PropertyError(path_,type); }
  std::variant<std::monostate,bool,std::int64_t,std::uint64_t,double,std::string,ArrayType,ObjectType> value_;
  std::string path_;
};

// Closed typed storage; configuration records can remain C++ aggregates.
class PropertiesReader {
 public:
  PropertiesReader() = default;
  explicit PropertiesReader(PropertyValue::ObjectType values, std::string path = {}) : values_(std::move(values)), path_(std::move(path)) {
    for(auto& [key,value]:values_) value=value.WithPath(path_.empty()?key:path_+"."+key);
  }
  bool Has(const std::string& name) const { return values_.contains(name); }
  bool IsNull(const std::string& name) const { auto it=values_.find(name); return it!=values_.end()&&it->second.IsNull(); }
  std::vector<std::string> Keys() const { std::vector<std::string> keys; for(const auto& [key,value]:values_) keys.push_back(key); return keys; }
  void Set(const std::string& name, PropertyValue value) { values_.insert_or_assign(name,value.WithPath(path_.empty()?name:path_+"."+name)); }
  void Merge(const PropertiesReader& other) { for(const auto& [name,value]:other.values_) values_.insert_or_assign(name,value); }
  std::optional<std::string> String(const std::string& name) const { auto it=values_.find(name); if(it==values_.end()) return std::nullopt; return it->second.String(); }
  std::optional<bool> Bool(const std::string& name) const { auto it=values_.find(name); if(it==values_.end()) return std::nullopt; return it->second.Bool(); }
  std::optional<float> Float32(const std::string& name) const { auto it=values_.find(name); if(it==values_.end()) return std::nullopt; return it->second.Float32(); }
  std::optional<double> Float64(const std::string& name) const { auto it=values_.find(name); if(it==values_.end()) return std::nullopt; return it->second.Float64(); }
  std::optional<std::chrono::nanoseconds> Duration(const std::string& name) const { auto it=values_.find(name); if(it==values_.end()) return std::nullopt; return it->second.Duration(); }
  std::optional<PropertiesReader> Object(const std::string& name) const { auto it=values_.find(name); if(it==values_.end()) return std::nullopt; return it->second.Object(); }
  std::optional<PropertyValue::ArrayType> Array(const std::string& name) const { auto it=values_.find(name); if(it==values_.end()) return std::nullopt; return it->second.Array(); }
  std::optional<int> Int(const std::string& name) const { auto it=values_.find(name); if(it==values_.end()) return std::nullopt; return it->second.Integer<int>(); }
  std::optional<unsigned> Uint(const std::string& name) const { auto it=values_.find(name); if(it==values_.end()) return std::nullopt; return it->second.Integer<unsigned>(); }
  std::optional<std::int8_t> Int8(const std::string& name) const { auto it=values_.find(name); if(it==values_.end()) return std::nullopt; return it->second.Integer<std::int8_t>(); }
  std::optional<std::int16_t> Int16(const std::string& name) const { auto it=values_.find(name); if(it==values_.end()) return std::nullopt; return it->second.Integer<std::int16_t>(); }
  std::optional<std::int32_t> Int32(const std::string& name) const { auto it=values_.find(name); if(it==values_.end()) return std::nullopt; return it->second.Integer<std::int32_t>(); }
  std::optional<std::int64_t> Int64(const std::string& name) const { auto it=values_.find(name); if(it==values_.end()) return std::nullopt; return it->second.Integer<std::int64_t>(); }
  std::optional<std::uint8_t> UInt8(const std::string& name) const { auto it=values_.find(name); if(it==values_.end()) return std::nullopt; return it->second.Integer<std::uint8_t>(); }
  std::optional<std::uint16_t> UInt16(const std::string& name) const { auto it=values_.find(name); if(it==values_.end()) return std::nullopt; return it->second.Integer<std::uint16_t>(); }
  std::optional<std::uint32_t> UInt32(const std::string& name) const { auto it=values_.find(name); if(it==values_.end()) return std::nullopt; return it->second.Integer<std::uint32_t>(); }
  std::optional<std::uint64_t> UInt64(const std::string& name) const { auto it=values_.find(name); if(it==values_.end()) return std::nullopt; return it->second.Integer<std::uint64_t>(); }
  // Defaults apply only to missing keys; null and invalid values still throw.
  std::string String(const std::string& name, std::string default_value) const { return String(name).value_or(std::move(default_value)); }
  bool Bool(const std::string& name, bool default_value) const { return Bool(name).value_or(std::move(default_value)); }
  std::chrono::nanoseconds Duration(const std::string& name, std::chrono::nanoseconds default_value) const { return Duration(name).value_or(std::move(default_value)); }
  int Int(const std::string& name, int default_value) const { return Int(name).value_or(std::move(default_value)); }
 private:
  PropertyValue::ObjectType values_;
  std::string path_;
};
inline PropertiesReader PropertyValue::Object() const { return PropertiesReader(Exact<ObjectType>("object"),path_); }
} // namespace servicelib::config
