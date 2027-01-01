/*
 * Built-in service topology status model.
 *
 * The HTTP adapter is intentionally separate from this file. ServiceApp
 * publishes a provider here; userver handlers only render immutable response
 * strings and therefore do not need to know the generated service type.
 */
#pragma once

#include <algorithm>
#include <atomic>
#include <cstdint>
#include <functional>
#include <sstream>
#include <stdexcept>
#include <string>
#include <string_view>
#include <unordered_map>
#include <unordered_set>
#include <utility>
#include <vector>

#include <servicelib/runtime/config/config.hpp>
#include <servicelib/runtime/substream_calls.hpp>
#include <servicelib/runtime/topology.hpp>

namespace servicelib::status {

class Provider {
 public:
  virtual ~Provider() = default;
  virtual std::string networkDataJson() const = 0;
  virtual std::string graphYaml() const = 0;
};

class Registry final {
 public:
  static void Register(Provider& provider) {
    Provider* expected = nullptr;
    if (!provider_.compare_exchange_strong(
            expected, &provider, std::memory_order_release,
            std::memory_order_relaxed)) {
      throw std::logic_error("a servicelib status provider is already active");
    }
  }

  static void Unregister(const Provider& provider) noexcept {
    Provider* expected = const_cast<Provider*>(&provider);
    provider_.compare_exchange_strong(
        expected, nullptr, std::memory_order_acq_rel,
        std::memory_order_relaxed);
  }

  static Provider* Get() noexcept {
    return provider_.load(std::memory_order_acquire);
  }

 private:
  inline static std::atomic<Provider*> provider_{nullptr};
};

inline std::string_view TransformationName(
    api::TransformationType type) noexcept {
  switch (type) {
    case api::TransformationType::kInput:
      return "INPUT";
    case api::TransformationType::kSubStream:
      return "SUBSTREAM";
    case api::TransformationType::kTransaction:
      return "TRANSACTION";
    case api::TransformationType::kStatement:
      return "STATEMENT";
    case api::TransformationType::kCallGroup:
      return "CALLGROUP";
    case api::TransformationType::kConvert:
      return "CONVERT";
    case api::TransformationType::kMap:
      return "MAP";
    case api::TransformationType::kFilter:
      return "FILTER";
    case api::TransformationType::kJoin:
      return "JOIN";
    case api::TransformationType::kMultiJoin:
      return "MULTIJOIN";
    case api::TransformationType::kProcess:
      return "PROCESS";
    case api::TransformationType::kFlatMap:
      return "FLATMAP";
    case api::TransformationType::kFlatMapIterable:
      return "FLATMAPITERABLE";
    case api::TransformationType::kKeyBy:
      return "KEYBY";
    case api::TransformationType::kMerge:
      return "MERGE";
    case api::TransformationType::kSplit:
      return "SPLIT";
    case api::TransformationType::kCase:
      return "CASE";
    case api::TransformationType::kQuery:
      return "QUERY";
    case api::TransformationType::kSink:
      return "SINK";
    case api::TransformationType::kCycleLink:
      return "CYCLELINK";
    case api::TransformationType::kError:
      return "ERROR";
    case api::TransformationType::kDelay:
      return "DELAY";
    case api::TransformationType::kWhen:
      return "WHEN";
    case api::TransformationType::kUndefined:
      return "UNDEFINED";
  }
  return "UNDEFINED";
}

inline std::string EscapeSvg(std::string_view value) {
  std::string result;
  result.reserve(value.size() * 2);
  for (const char c : value) {
    switch (c) {
      case ' ':
        result += "%20";
        break;
      case '<':
        result += "%3C";
        break;
      case '>':
        result += "%3E";
        break;
      case '#':
        result += "%23";
        break;
      case '"':
        result += "%22";
        break;
      case '{':
        result += "%7B";
        break;
      case '}':
        result += "%7D";
        break;
      default:
        result += c;
    }
  }
  return result;
}

inline constexpr std::string_view kApiIcon =
    "M7 7H5A2 2 0 0 0 3 9V17H5V13H7V17H9V9A2 2 0 0 0 7 7M7 "
    "11H5V9H7M14 7H10V17H12V13H14A2 2 0 0 0 16 11V9A2 2 0 0 0 14 "
    "7M14 11H12V9H14M20 9V15H21V17H17V15H18V9H17V7H21V9Z";

inline constexpr std::string_view kCallMadeIcon =
    "M9,5V7H15.59L4,18.59L5.41,20L17,8.41V15H19V5";
inline constexpr std::string_view kCalendarClockIcon =
    "M15,13H16.5V15.82L18.94,17.23L18.19,18.53L15,16.69V13M19,8H5V19H9.67C9.24,18.09 9,17.07 9,16A7,7 0 0,1 16,9C17.07,9 18.09,9.24 19,9.67V8M5,21C3.89,21 3,20.1 3,19V5C3,3.89 3.89,3 5,3H6V1H8V3H16V1H18V3H19A2,2 0 0,1 21,5V11.1C22.24,12.36 23,14.09 23,16A7,7 0 0,1 16,23C14.09,23 12.36,22.24 11.1,21H5M16,11.15A4.85,4.85 0 0,0 11.15,16C11.15,18.68 13.32,20.85 16,20.85A4.85,4.85 0 0,0 20.85,16C20.85,13.32 18.68,11.15 16,11.15Z";

inline std::string_view IconPath(api::TransformationType type) noexcept {
  constexpr std::string_view kDatabaseArrowRight =
      "M4 7C4 4.79 7.58 3 12 3S20 4.79 20 7 16.42 11 12 11 4 9.21 4 "
      "7M19.72 13.05C19.9 12.71 20 12.36 20 12V9C20 11.21 16.42 13 12 "
      "13S4 11.21 4 9V12C4 14.21 7.58 16 12 16C12.65 16 13.28 15.96 "
      "13.88 15.89C14.93 14.16 16.83 13 19 13C19.24 13 19.5 13 19.72 "
      "13.05M13.1 17.96C12.74 18 12.37 18 12 18C7.58 18 4 16.21 4 "
      "14V17C4 19.21 7.58 21 12 21C12.46 21 12.9 21 13.33 20.94C13.12 "
      "20.33 13 19.68 13 19C13 18.64 13.04 18.3 13.1 17.96M23 19L20 "
      "16V18H16V20H20V22L23 19Z";
  constexpr std::string_view kArrowLeftRight =
      "M6.45,17.45L1,12L6.45,6.55L7.86,7.96L4.83,11H19.17L16.14,7.96"
      "L17.55,6.55L23,12L17.55,17.45L16.14,16.04L19.17,13H4.83"
      "L7.86,16.04L6.45,17.45Z";
  constexpr std::string_view kFilter =
      "M14,12V19.88C14.04,20.18 13.94,20.5 13.71,20.71C13.32,21.1 "
      "12.69,21.1 12.3,20.71L10.29,18.7C10.06,18.47 9.96,18.16 "
      "10,17.87V12H9.97L4.21,4.62C3.87,4.19 3.95,3.56 4.38,3.22C4.57,"
      "3.08 4.78,3 5,3V3H19V3C19.22,3 19.43,3.08 19.62,3.22C20.05,3.56 "
      "20.13,4.19 19.79,4.62L14.03,12H14Z";
  constexpr std::string_view kCallMerge =
      "M17,20.41L18.41,19L15,15.59L13.59,17M7.5,8H11V13.59L5.59,19"
      "L7,20.41L13,14.41V8H16.5L12,3.5";
  constexpr std::string_view kFunction =
      "M15.6,5.29C14.5,5.19 13.53,6 13.43,7.11L13.18,10H16V12H13"
      "L12.56,17.07C12.37,19.27 10.43,20.9 8.23,20.7C6.92,20.59 "
      "5.82,19.86 5.17,18.83L6.67,17.33C6.91,18.07 7.57,18.64 8.4,"
      "18.71C9.5,18.81 10.47,18 10.57,16.89L11,12H8V10H11.17L11.44,"
      "6.93C11.63,4.73 13.57,3.1 15.77,3.3C17.08,3.41 18.18,4.14 "
      "18.83,5.17L17.33,6.67C17.09,5.93 16.43,5.36 15.6,5.29Z";
  constexpr std::string_view kTransit =
      "M18,11H14.82C14.4,9.84 13.3,9 12,9C10.7,9 9.6,9.84 9.18,11H6"
      "C5.67,11 4,10.9 4,9V8C4,6.17 5.54,6 6,6H16.18C16.6,7.16 17.7,"
      "8 19,8A3,3 0 0,0 22,5A3,3 0 0,0 19,2C17.7,2 16.6,2.84 "
      "16.18,4H6C4.39,4 2,5.06 2,8V9C2,11.94 4.39,13 6,13H9.18C9.6,"
      "14.16 10.7,15 12,15C13.3,15 14.4,14.16 14.82,13H18C18.33,13 "
      "20,13.1 20,15V16C20,17.83 18.46,18 18,18H7.82C7.4,16.84 6.3,"
      "16 5,16A3,3 0 0,0 2,19A3,3 0 0,0 5,22C6.3,22 7.4,21.16 "
      "7.82,20H18C19.61,20 22,18.93 22,16V15C22,12.07 19.61,11 18,"
      "11M19,4A1,1 0 0,1 20,5A1,1 0 0,1 19,6A1,1 0 0,1 18,5A1,1 "
      "0 0,1 19,4M5,20A1,1 0 0,1 4,19A1,1 0 0,1 5,18A1,1 0 0,1 "
      "6,19A1,1 0 0,1 5,20Z";
  constexpr std::string_view kKey =
      "M7 14C5.9 14 5 13.1 5 12S5.9 10 7 10 9 10.9 9 12 8.1 14 7 "
      "14M12.6 10C11.8 7.7 9.6 6 7 6C3.7 6 1 8.7 1 12S3.7 18 7 "
      "18C9.6 18 11.8 16.3 12.6 14H16V18H20V14H23V10H12.6Z";
  constexpr std::string_view kMerge =
      "M8 17L12 13H15.2C15.6 14.2 16.7 15 18 15C19.7 15 21 13.7 21 "
      "12S19.7 9 18 9C16.7 9 15.6 9.8 15.2 11H12L8 7V3H3V8H6L10.2 "
      "12L6 16H3V21H8V17Z";
  constexpr std::string_view kCallSplit =
      "M14,4L16.29,6.29L13.41,9.17L14.83,10.59L17.71,7.71L20,10V4"
      "M10,4H4V10L6.29,7.71L11,12.41V20H13V11.59L7.71,6.29";
  constexpr std::string_view kSourceFork =
      "M6,2A3,3 0 0,1 9,5C9,6.28 8.19,7.38 7.06,7.81C7.15,8.27 7.39,"
      "8.83 8,9.63C9,10.92 11,12.83 12,14.17C13,12.83 15,10.92 16,"
      "9.63C16.61,8.83 16.85,8.27 16.94,7.81C15.81,7.38 15,6.28 15,"
      "5A3,3 0 0,1 18,2A3,3 0 0,1 21,5C21,6.32 20.14,7.45 18.95,"
      "7.85C18.87,8.37 18.64,9 18,9.83C17,11.17 15,13.08 14,14.38"
      "C13.39,15.17 13.15,15.73 13.06,16.19C14.19,16.62 15,17.72 15,"
      "19A3,3 0 0,1 12,22A3,3 0 0,1 9,19C9,17.72 9.81,16.62 10.94,"
      "16.19C10.85,15.73 10.61,15.17 10,14.38C9,13.08 7,11.17 6,9.83"
      "C5.36,9 5.13,8.37 5.05,7.85C3.86,7.45 3,6.32 3,5A3,3 0 0,1 "
      "6,2M6,4A1,1 0 0,0 5,5A1,1 0 0,0 6,6A1,1 0 0,0 7,5A1,1 0 "
      "0,0 6,4M18,4A1,1 0 0,0 17,5A1,1 0 0,0 18,6A1,1 0 0,0 19,"
      "5A1,1 0 0,0 18,4M12,18A1,1 0 0,0 11,19A1,1 0 0,0 12,20A1,"
      "1 0 0,0 13,19A1,1 0 0,0 12,18Z";
  constexpr std::string_view kDatabaseArrowLeft =
      "M4 7C4 4.79 7.58 3 12 3S20 4.79 20 7 16.42 11 12 11 4 9.21 4 "
      "7M19.72 13.05C19.9 12.71 20 12.36 20 12V9C20 11.21 16.42 13 "
      "12 13S4 11.21 4 9V12C4 14.21 7.58 16 12 16C12.65 16 13.28 "
      "15.96 13.88 15.89C14.93 14.16 16.83 13 19 13C19.24 13 19.5 "
      "13 19.72 13.05M13.1 17.96C12.74 18 12.37 18 12 18C7.58 18 4 "
      "16.21 4 14V17C4 19.21 7.58 21 12 21C12.46 21 12.9 21 13.33 "
      "20.94C13.12 20.33 13 19.68 13 19C13 18.64 13.04 18.3 13.1 "
      "17.96M18 18V16L15 19L18 22V20H22V18H18Z";
  constexpr std::string_view kSync =
      "M12,18A6,6 0 0,1 6,12C6,11 6.25,10.03 6.7,9.2L5.24,7.74C4.46,"
      "8.97 4,10.43 4,12A8,8 0 0,0 12,20V23L16,19L12,15M12,4V1L8,"
      "5L12,9V6A6,6 0 0,1 18,12C18,13 17.75,13.97 17.3,14.8L18.76,"
      "16.26C19.54,15.03 20,13.57 20,12A8,8 0 0,0 12,4Z";
  constexpr std::string_view kAlert =
      "M13,13H11V7H13M13,17H11V15H13M12,2A10,10 0 0,0 2,12A10,10 "
      "0 0,0 12,22A10,10 0 0,0 22,12A10,10 0 0,0 12,2Z";
  constexpr std::string_view kTimer =
      "M19.03 7.39L20.45 5.97C20 5.46 19.55 5 19.04 4.56L17.62 6C16.07 "
      "4.74 14.12 4 12 4C7.03 4 3 8.03 3 13S7.03 22 12 22C17 22 21 "
      "17.97 21 13C21 10.88 20.26 8.93 19.03 7.39M13 14H11V7H13V14"
      "M15 1H9V3H15V1Z";
  constexpr std::string_view kSourceBranch =
      "M13,14C9.64,14 8.54,15.35 8.18,16.24C9.25,16.7 10,17.76 10,"
      "19A3,3 0 0,1 7,22A3,3 0 0,1 4,19C4,17.69 4.83,16.58 6,16.17"
      "V7.83C4.83,7.42 4,6.31 4,5A3,3 0 0,1 7,2A3,3 0 0,1 10,5C10,"
      "6.31 9.17,7.42 8,7.83V13.12C8.88,12.47 10.16,12 12,12C14.67,"
      "12 15.56,10.66 15.85,9.77C14.77,9.32 14,8.25 14,7A3,3 0 0,1 "
      "17,4A3,3 0 0,1 20,7C20,8.34 19.12,9.5 17.91,9.86C17.65,11.29 "
      "16.68,14 13,14M7,18A1,1 0 0,0 6,19A1,1 0 0,0 7,20A1,1 0 0,"
      "0 8,19A1,1 0 0,0 7,18M7,4A1,1 0 0,0 6,5A1,1 0 0,0 7,6A1,"
      "1 0 0,0 8,5A1,1 0 0,0 7,4M17,6A1,1 0 0,0 16,7A1,1 0 0,0 "
      "17,8A1,1 0 0,0 18,7A1,1 0 0,0 17,6Z";
  constexpr std::string_view kDatabaseLock =
      "M11,3C15.42,3 19,4.79 19,7C19,9.21 15.42,11 11,11C6.58,11 3,"
      "9.21 3,7C3,4.79 6.58,3 11,3M19,12.03C17.11,12.24 15.57,13.62"
      " 15.13,15.43C13.92,15.79 12.5,16 11,16C6.58,16 3,14.21 3,12V"
      "9C3,11.21 6.58,13 11,13C15.42,13 19,11.21 19,9V12.03M14,17.7"
      "1V20.71C13.07,20.9 12.06,21 11,21C6.58,21 3,19.21 3,17V14C3,"
      "16.21 6.58,18 11,18C12.06,18 13.07,17.9 14,17.71M19.5,14A2.5"
      ",2.5 0 0,1 22,16.5V17A1,1 0 0,1 23,18V22A1,1 0 0,1 22,23H17A"
      "1,1 0 0,1 16,22V18A1,1 0 0,1 17,17V16.5A2.5,2.5 0 0,1 19.5,1"
      "4M19.5,15A1.5,1.5 0 0,0 18,16.5V17H21V16.5A1.5,1.5 0 0,0 19."
      "5,15Z";

  switch (type) {
    case api::TransformationType::kInput:
      return kDatabaseArrowRight;
    case api::TransformationType::kTransaction:
      return kDatabaseLock;
    case api::TransformationType::kConvert:
    case api::TransformationType::kMap:
      return kArrowLeftRight;
    case api::TransformationType::kFilter:
      return kFilter;
    case api::TransformationType::kJoin:
    case api::TransformationType::kMultiJoin:
      return kCallMerge;
    case api::TransformationType::kProcess:
    case api::TransformationType::kSubStream:
      return kFunction;
    case api::TransformationType::kFlatMap:
    case api::TransformationType::kFlatMapIterable:
      return kTransit;
    case api::TransformationType::kKeyBy:
      return kKey;
    case api::TransformationType::kMerge:
      return kMerge;
    case api::TransformationType::kCallGroup:
      return "M3,3H9V7H3V3M15,10H21V14H15V10M15,17H21V21H15V17M13,13H7V18H13V20H7L5,20V9H7V11H13V13Z";
    case api::TransformationType::kSplit:
      return kCallSplit;
    case api::TransformationType::kCase:
      return kSourceFork;
    case api::TransformationType::kQuery:
    case api::TransformationType::kStatement:
    case api::TransformationType::kSink:
      return kDatabaseArrowLeft;
    case api::TransformationType::kCycleLink:
      return kSync;
    case api::TransformationType::kError:
      return kAlert;
    case api::TransformationType::kDelay:
      return kTimer;
    case api::TransformationType::kWhen:
      return kSourceBranch;
    case api::TransformationType::kUndefined:
      return kFunction;
  }
  return kFunction;
}

inline bool StreamIconIsApi(const config::RuntimeConfig& runtime,
                            const config::StreamConfigRef& stream) noexcept;

inline std::string_view ProcessVisualIcon(api::VisualStyle style) noexcept {
  switch (style) {
    case api::VisualStyle::kRead: return "M18.68,12.32C16.92,10.56 14.07,10.57 12.32,12.33C10.56,14.09 10.56,16.94 12.32,18.69C13.81,20.17 16.11,20.43 17.89,19.32L21,22.39L22.39,21L19.3,17.89C20.43,16.12 20.17,13.8 18.68,12.32M17.27,17.27C16.29,18.25 14.71,18.24 13.73,17.27C12.76,16.29 12.76,14.71 13.74,13.73C14.71,12.76 16.29,12.76 17.27,13.73C18.24,14.71 18.24,16.29 17.27,17.27M10.9,20.1C10.25,19.44 9.74,18.65 9.42,17.78C6.27,17.25 4,15.76 4,14V17C4,19.21 7.58,21 12,21V21C11.6,20.74 11.23,20.44 10.9,20.1M4,9V12C4,13.68 6.07,15.12 9,15.7C9,15.63 9,15.57 9,15.5C9,14.57 9.2,13.65 9.58,12.81C6.34,12.3 4,10.79 4,9M12,3C7.58,3 4,4.79 4,7C4,9 7,10.68 10.85,11H10.9C12.1,9.74 13.76,9 15.5,9C16.41,9 17.31,9.19 18.14,9.56C19.17,9.09 19.87,8.12 20,7C20,4.79 16.42,3 12,3Z";
    case api::VisualStyle::kReport: return "M16,11.78L20.24,4.45L21.97,5.45L16.74,14.5L10.23,10.75L5.46,19H22V21H2V3H4V17.54L9.5,8L16,11.78Z";
    case api::VisualStyle::kInvoke: return "M9,5V7H15.59L4,18.59L5.41,20L17,8.41V15H19V5";
    case api::VisualStyle::kAuthorize: return "M10,17L6,13L7.41,11.59L10,14.17L16.59,7.58L18,9M12,1L3,5V11C3,16.55 6.84,21.74 12,23C17.16,21.74 21,16.55 21,11V5L12,1Z";
    case api::VisualStyle::kVerify: return "M23,12L20.56,9.22L20.9,5.54L17.29,4.72L15.4,1.54L12,3L8.6,1.54L6.71,4.72L3.1,5.53L3.44,9.21L1,12L3.44,14.78L3.1,18.47L6.71,19.29L8.6,22.47L12,21L15.4,22.46L17.29,19.28L20.9,18.46L20.56,14.78L23,12M10,17L6,13L7.41,11.59L10,14.17L16.59,7.58L18,9L10,17Z";
    case api::VisualStyle::kSelect: return "M6,13H18V11H6M3,6V8H21V6M10,18H14V16H10V18Z";
    case api::VisualStyle::kPrepare: return "M13.78 15.3L19.78 21.3L21.89 19.14L15.89 13.14L13.78 15.3M17.5 10.1C17.11 10.1 16.69 10.05 16.36 9.91L4.97 21.25L2.86 19.14L10.27 11.74L8.5 9.96L7.78 10.66L6.33 9.25V12.11L5.63 12.81L2.11 9.25L2.81 8.55H5.62L4.22 7.14L7.78 3.58C8.95 2.41 10.83 2.41 12 3.58L9.89 5.74L11.3 7.14L10.59 7.85L12.38 9.63L14.2 7.75C14.06 7.42 14 7 14 6.63C14 4.66 15.56 3.11 17.5 3.11C18.09 3.11 18.61 3.25 19.08 3.53L16.41 6.2L17.91 7.7L20.58 5.03C20.86 5.5 21 6 21 6.63C21 8.55 19.45 10.1 17.5 10.1Z";
    case api::VisualStyle::kRecord: return "M15,9H5V5H15M12,19A3,3 0 0,1 9,16A3,3 0 0,1 12,13A3,3 0 0,1 15,16A3,3 0 0,1 12,19M17,3H5C3.89,3 3,3.9 3,5V19A2,2 0 0,0 5,21H19A2,2 0 0,0 21,19V7L17,3Z";
    case api::VisualStyle::kReserve: return "M12,17A2,2 0 0,0 14,15C14,13.89 13.1,13 12,13A2,2 0 0,0 10,15A2,2 0 0,0 12,17M18,8A2,2 0 0,1 20,10V20A2,2 0 0,1 18,22H6A2,2 0 0,1 4,20V10C4,8.89 4.9,8 6,8H7V6A5,5 0 0,1 12,1A5,5 0 0,1 17,6V8H18M12,3A3,3 0 0,0 9,6V8H15V6A3,3 0 0,0 12,3Z";
    case api::VisualStyle::kRelease: return "M18,8A2,2 0 0,1 20,10V20A2,2 0 0,1 18,22H6C4.89,22 4,21.1 4,20V10A2,2 0 0,1 6,8H15V6A3,3 0 0,0 12,3A3,3 0 0,0 9,6H7A5,5 0 0,1 12,1A5,5 0 0,1 17,6V8H18M12,17A2,2 0 0,0 14,15A2,2 0 0,0 12,13A2,2 0 0,0 10,15A2,2 0 0,0 12,17Z";
    case api::VisualStyle::kAdmit: return "M11 7L9.6 8.4L12.2 11H2V13H12.2L9.6 15.6L11 17L16 12L11 7M20 19H12V21H20C21.1 21 22 20.1 22 19V5C22 3.9 21.1 3 20 3H12V5H20V19Z";
    case api::VisualStyle::kReconcile: return "M12,3C10.73,3 9.6,3.8 9.18,5H3V7H4.95L2,14C1.53,16 3,17 5.5,17C8,17 9.56,16 9,14L6.05,7H9.17C9.5,7.85 10.15,8.5 11,8.83V20H2V22H22V20H13V8.82C13.85,8.5 14.5,7.85 14.82,7H17.95L15,14C14.53,16 16,17 18.5,17C21,17 22.56,16 22,14L19.05,7H21V5H14.83C14.4,3.8 13.27,3 12,3M12,5A1,1 0 0,1 13,6A1,1 0 0,1 12,7A1,1 0 0,1 11,6A1,1 0 0,1 12,5M5.5,10.25L7,14H4L5.5,10.25M18.5,10.25L20,14H17L18.5,10.25Z";
    case api::VisualStyle::kPublish: return "M5,4V6H19V4H5M5,14H9V20H15V14H19L12,7L5,14Z";
    case api::VisualStyle::kAwait: return "M6,2H18V8H18V8L14,12L18,16V16H18V22H6V16H6V16L10,12L6,8V8H6V2M16,16.5L12,12.5L8,16.5V20H16V16.5M12,11.5L16,7.5V4H8V7.5L12,11.5M10,6H14V6.75L12,8.75L10,6.75V6Z";
    case api::VisualStyle::kRetry: return "M17.65,6.35C16.2,4.9 14.21,4 12,4A8,8 0 0,0 4,12A8,8 0 0,0 12,20C15.73,20 18.84,17.45 19.73,14H17.65C16.83,16.33 14.61,18 12,18A6,6 0 0,1 6,12A6,6 0 0,1 12,6C13.66,6 15.14,6.69 16.22,7.78L13,11H20V4L17.65,6.35Z";
    case api::VisualStyle::kAnalyze: return "M21.33,12.91C21.42,14.46 20.71,15.95 19.44,16.86L20.21,18.35C20.44,18.8 20.47,19.33 20.27,19.8C20.08,20.27 19.69,20.64 19.21,20.8L18.42,21.05C18.25,21.11 18.06,21.14 17.88,21.14C17.37,21.14 16.89,20.91 16.56,20.5L14.44,18C13.55,17.85 12.71,17.47 12,16.9C11.5,17.05 11,17.13 10.5,17.13C9.62,17.13 8.74,16.86 8,16.34C7.47,16.5 6.93,16.57 6.38,16.56C5.59,16.57 4.81,16.41 4.08,16.11C2.65,15.47 1.7,14.07 1.65,12.5C1.57,11.78 1.69,11.05 2,10.39C1.71,9.64 1.68,8.82 1.93,8.06C2.3,7.11 3,6.32 3.87,5.82C4.45,4.13 6.08,3 7.87,3.12C9.47,1.62 11.92,1.46 13.7,2.75C14.12,2.64 14.56,2.58 15,2.58C16.36,2.55 17.65,3.15 18.5,4.22C20.54,4.75 22,6.57 22.08,8.69C22.13,9.8 21.83,10.89 21.22,11.82C21.29,12.18 21.33,12.54 21.33,12.91M16.33,11.5C16.9,11.57 17.35,12 17.35,12.57A1,1 0 0,1 16.35,13.57H15.72C15.4,14.47 14.84,15.26 14.1,15.86C14.35,15.95 14.61,16 14.87,16.07C20,16 19.4,12.87 19.4,12.82C19.34,11.39 18.14,10.27 16.71,10.33A1,1 0 0,1 15.71,9.33A1,1 0 0,1 16.71,8.33C17.94,8.36 19.12,8.82 20.04,9.63C20.09,9.34 20.12,9.04 20.12,8.74C20.06,7.5 19.5,6.42 17.25,6.21C16,3.25 12.85,4.89 12.85,5.81V5.81C12.82,6.04 13.06,6.53 13.1,6.56A1,1 0 0,1 14.1,7.56C14.1,8.11 13.65,8.56 13.1,8.56V8.56C12.57,8.54 12.07,8.34 11.67,8C11.19,8.31 10.64,8.5 10.07,8.56V8.56C9.5,8.61 9.03,8.21 9,7.66C8.92,7.1 9.33,6.61 9.88,6.56C10.04,6.54 10.82,6.42 10.82,5.79V5.79C10.82,5.13 11.07,4.5 11.5,4C10.58,3.75 9.59,4.08 8.59,5.29C6.75,5 6,5.25 5.45,7.2C4.5,7.67 4,8 3.78,9C4.86,8.78 5.97,8.87 7,9.25C7.5,9.44 7.78,10 7.59,10.54C7.4,11.06 6.82,11.32 6.3,11.13C5.57,10.81 4.75,10.79 4,11.07C3.68,11.34 3.68,11.9 3.68,12.34C3.68,13.08 4.05,13.77 4.68,14.17C5.21,14.44 5.8,14.58 6.39,14.57C6.24,14.31 6.11,14.04 6,13.76C5.81,13.22 6.1,12.63 6.64,12.44C7.18,12.25 7.77,12.54 7.96,13.08C8.36,14.22 9.38,15 10.58,15.13C11.95,15.06 13.17,14.25 13.77,13C14,11.62 15.11,11.5 16.33,11.5M18.33,18.97L17.71,17.67L17,17.83L18,19.08L18.33,18.97M13.68,10.36C13.7,9.83 13.3,9.38 12.77,9.33C12.06,9.29 11.37,9.53 10.84,10C10.27,10.58 9.97,11.38 10,12.19A1,1 0 0,0 11,13.19C11.57,13.19 12,12.74 12,12.19C12,11.92 12.07,11.65 12.23,11.43C12.35,11.33 12.5,11.28 12.66,11.28C13.21,11.31 13.68,10.9 13.68,10.36Z";
    case api::VisualStyle::kRoute: return "M11,12H3.5L6,9.5L3.5,7H11V3L12,2L13,3V7H18L20.5,9.5L18,12H13V20A2,2 0 0,1 15,22H9A2,2 0 0,1 11,20V12Z";
    case api::VisualStyle::kPurge: return "M15,16H19V18H15V16M15,8H22V10H15V8M15,12H21V14H15V12M3,18A2,2 0 0,0 5,20H11A2,2 0 0,0 13,18V8H3V18M14,5H11L10,4H6L5,5H2V7H14V5Z";
    case api::VisualStyle::kAccount: return "M7,2H17A2,2 0 0,1 19,4V20A2,2 0 0,1 17,22H7A2,2 0 0,1 5,20V4A2,2 0 0,1 7,2M7,4V8H17V4H7M7,10V12H9V10H7M11,10V12H13V10H11M15,10V12H17V10H15M7,14V16H9V14H7M11,14V16H13V14H11M15,14V16H17V14H15M7,18V20H9V18H7M11,18V20H13V18H11M15,18V20H17V18H15Z";
    case api::VisualStyle::kAuthenticate: return "M11 10V12H9V14H7V12H5.8C5.4 13.2 4.3 14 3 14C1.3 14 0 12.7 0 11S1.3 8 3 8C4.3 8 5.4 8.8 5.8 10H11M3 10C2.4 10 2 10.4 2 11S2.4 12 3 12 4 11.6 4 11 3.6 10 3 10M16 14C18.7 14 24 15.3 24 18V20H8V18C8 15.3 13.3 14 16 14M16 12C13.8 12 12 10.2 12 8S13.8 4 16 4 20 5.8 20 8 18.2 12 16 12Z";
  }
  return IconPath(api::TransformationType::kProcess);
}

inline std::string_view StreamIconPath(
    const config::RuntimeConfig& runtime,
    const config::StreamConfigRef& stream) noexcept {
  if (const auto* process = stream.As<config::ProcessStreamConfig>(); process && process->visualStyle) {
    return ProcessVisualIcon(*process->visualStyle);
  }
  int endpoint_id = 0;
  if (const auto* input = stream.As<config::InputStreamConfig>()) endpoint_id = input->idEndpoint;
  else if (const auto* sink = stream.As<config::SinkStreamConfig>()) endpoint_id = sink->idEndpoint;
  else if (const auto* query = stream.As<config::QueryStreamConfig>()) endpoint_id = query->idEndpoint;
  if (const auto endpoint = runtime.GetEndpointConfigByID(endpoint_id)) {
    if (const auto connector = runtime.GetDataConnectorByID(endpoint->GetIdDataConnector());
        connector && connector->GetType() == api::DataConnectorType::kCron) {
      return kCalendarClockIcon;
    }
  }
  if (StreamIconIsApi(runtime, stream)) {
    return stream.GetType() == api::TransformationType::kSink
               ? kCallMadeIcon
               : kApiIcon;
  }
  return IconPath(stream.GetType());
}

inline bool StreamIconIsApi(const config::RuntimeConfig& runtime,
                            const config::StreamConfigRef& stream) noexcept {
  int endpoint_id = 0;
  if (const auto* input = stream.As<config::InputStreamConfig>()) {
    endpoint_id = input->idEndpoint;
  } else if (const auto* sink = stream.As<config::SinkStreamConfig>()) {
    endpoint_id = sink->idEndpoint;
  }
  if (endpoint_id == 0) return false;
  const auto endpoint = runtime.GetEndpointConfigByID(endpoint_id);
  if (!endpoint) return false;
  const auto connector =
      runtime.GetDataConnectorByID(endpoint->GetIdDataConnector());
  return connector &&
         (connector->GetType() == api::DataConnectorType::kHTTP ||
          connector->GetType() == api::DataConnectorType::kGRPC);
}

inline std::string NodeImage(std::string_view icon,
                             std::string_view color, bool selected,
                             bool round = false) {
  const std::string background_radius = round ? "30" : "10";
  const std::string border_radius = round ? "28" : "9";
  std::string svg =
      std::string{"<svg xmlns=\"http://www.w3.org/2000/svg\" width=\"60\" "
                  "height=\"60\"><rect width=\"60\" height=\"60\" rx=\""} +
      background_radius + "\" fill=\"" +
      std::string(color) +
      "\"/><svg x=\"10\" y=\"10\" width=\"40\" height=\"40\" "
      "viewBox=\"0 0 24 24\"><path d=\"" +
      std::string(icon) + "\" fill=\"white\"/></svg>";
  if (selected) {
    svg +=
        "<rect x=\"2\" y=\"2\" width=\"56\" height=\"56\" rx=\"" +
        border_radius +
        "\" fill=\"none\" stroke=\"#00FF80\" stroke-width=\"4\"/>";
  }
  svg += "</svg>";
  return "data:image/svg+xml;charset=utf-8," + EscapeSvg(svg);
}

using CountFunction = std::function<std::int64_t(config::LinkID)>;

namespace detail {

inline std::string JsonString(std::string_view value) {
  std::ostringstream out;
  out << '"';
  constexpr char hex[] = "0123456789abcdef";
  for (const unsigned char c : value) {
    switch (c) {
      case '"':
        out << "\\\"";
        break;
      case '\\':
        out << "\\\\";
        break;
      case '\b':
        out << "\\b";
        break;
      case '\f':
        out << "\\f";
        break;
      case '\n':
        out << "\\n";
        break;
      case '\r':
        out << "\\r";
        break;
      case '\t':
        out << "\\t";
        break;
      default:
        if (c < 0x20) {
          out << "\\u00" << hex[c >> 4U] << hex[c & 0x0FU];
        } else {
          out << static_cast<char>(c);
        }
    }
  }
  out << '"';
  return out.str();
}

}  // namespace detail

inline std::string MakeNetworkDataJson(const config::RuntimeConfig& runtime,
                                       const CountFunction& count) {
  const auto& config = runtime.GetConfig();
  std::ostringstream nodes;
  std::ostringstream edges;
  bool firstNode = true;
  bool firstEdge = true;

  for (const auto& stream : config.GetStreams()) {
    const auto* service = runtime.GetServiceConfigByID(stream.GetIdService());
    const std::string serviceName = service ? service->name : std::string{};
    const std::string color =
        service && !service->color.empty() ? service->color : "#4A90D9";

    const auto icon = StreamIconPath(runtime, stream);
    const bool round = StreamIconIsApi(runtime, stream);
    if (!firstNode) nodes << ',';
    firstNode = false;
    nodes << "{\"id\":" << stream.GetID() << ",\"label\":"
          << detail::JsonString(stream.GetName() + "(" +
                        std::string(TransformationName(stream.GetType())) +
                        ")\n[" + serviceName + "]")
          << ",\"shape\":\"image\",\"image\":{\"unselected\":"
          << detail::JsonString(NodeImage(icon, color, false, round))
          << ",\"selected\":" << detail::JsonString(NodeImage(icon, color, true, round))
          << "},\"size\":30,\"opacity\":1.0,\"x\":"
          << stream.GetXPos() << ",\"y\":" << stream.GetYPos()
          << ",\"color\":{\"border\":\"transparent\",\"highlight\":{"
             "\"border\":\"transparent\"}}}";

    std::unordered_set<int> sources;
    if (stream.GetIdSource() != 0) sources.insert(stream.GetIdSource());
    for (const int source : stream.GetIdSources()) {
      if (source != 0) sources.insert(source);
    }
    for (const int source : sources) {
      std::string label =
          "calls: " + std::to_string(count({source, stream.GetID()}));
      if ((stream.GetType() == api::TransformationType::kJoin ||
           stream.GetType() == api::TransformationType::kMultiJoin) &&
          stream.GetIdSource() != 0) {
        label += source == stream.GetIdSource() ? " (L)" : " (R)";
      }
      if (!firstEdge) edges << ',';
      firstEdge = false;
      edges << "{\"from\":" << source << ",\"to\":" << stream.GetID()
            << ",\"arrows\":\"to\",\"length\":200,\"label\":"
            << detail::JsonString(label)
            << ",\"color\":{\"opacity\":1.0,\"color\":\"#0050FF\"}}";
    }
  }

  return "{\"nodes\":[" + nodes.str() + "],\"edges\":[" + edges.str() +
         "]}";
}

inline std::string MakeNetworkDataJson(
    const config::RuntimeConfig& runtime,
    const StatusTopologyPrinter& topology, const CountFunction& count) {
  std::ostringstream nodes;
  std::ostringstream edges;
  bool firstNode = true;
  bool firstEdge = true;
  std::unordered_set<std::int64_t> emittedNodes;
  std::unordered_set<std::string> emittedEdges;
  for (const auto& topologyNode : topology.nodes) {
    const auto stream = runtime.GetStreamConfigByID(
        static_cast<int>(topologyNode.configId));
    if (!stream) {
      throw std::runtime_error("status topology references missing stream " +
                               std::to_string(topologyNode.configId));
    }
    const auto* service =
        runtime.GetServiceConfigByID(stream->GetIdService());
    const std::string serviceName = service ? service->name : std::string{};
    const std::string color =
        service && !service->color.empty() ? service->color : "#4A90D9";
    const bool isError = static_cast<std::int64_t>(topologyNode.id) < 0;
    const auto nodeId = isError
                            ? -static_cast<std::int64_t>(topologyNode.configId)
                            : static_cast<std::int64_t>(topologyNode.configId);
    if (!emittedNodes.insert(nodeId).second) continue;
    const auto icon = isError ? IconPath(api::TransformationType::kError)
                              : StreamIconPath(runtime, *stream);
    const bool round = !isError && StreamIconIsApi(runtime, *stream);

    if (!firstNode) nodes << ',';
    firstNode = false;
    nodes << "{\"id\":" << nodeId
          << ",\"label\":"
          << detail::JsonString(stream->GetName() +
                                (isError ? " Error" : "") + "(" +
                                std::string(TransformationName(
                                    isError ? api::TransformationType::kError
                                            : stream->GetType())) +
                                ")\n[" + serviceName + "]")
          << ",\"shape\":\"image\",\"image\":{\"unselected\":"
          << detail::JsonString(NodeImage(icon, color, false, round))
          << ",\"selected\":"
          << detail::JsonString(NodeImage(icon, color, true, round))
          << "},\"size\":30,\"opacity\":1.0,\"x\":"
          << (isError ? 0.0 : stream->GetXPos()) << ",\"y\":"
          << (isError ? 0.0 : stream->GetYPos())
          << ",\"color\":{\"border\":\"transparent\",\"highlight\":{"
             "\"border\":\"transparent\"}}}";
  }

  for (const auto& topologyEdge : topology.edges) {
    const auto source = runtime.GetStreamConfigByID(
        static_cast<int>(topologyEdge.from.configId));
    const auto target = runtime.GetStreamConfigByID(
        static_cast<int>(topologyEdge.to.configId));
    if (!source || !target) {
      throw std::runtime_error("status topology edge references missing stream");
    }
    const bool leavesError =
        static_cast<std::int64_t>(topologyEdge.from.id) < 0;
    const bool entersError =
        static_cast<std::int64_t>(topologyEdge.to.id) < 0;
    const auto fromId = leavesError
                            ? -static_cast<std::int64_t>(
                                  topologyEdge.from.configId)
                            : static_cast<std::int64_t>(
                                  topologyEdge.from.configId);
    const auto toId = entersError
                          ? -static_cast<std::int64_t>(
                                topologyEdge.to.configId)
                          : static_cast<std::int64_t>(topologyEdge.to.configId);
    if (fromId == toId) continue;
    if (!emittedEdges.insert(std::to_string(fromId) + ":" +
                             std::to_string(toId)).second) {
      continue;
    }
    std::string label = topologyEdge.from.typeName;
    if (!entersError) {
      const auto calls = leavesError
                             ? topologyEdge.from.emittedCount
                             : count({static_cast<int>(
                                          topologyEdge.from.configId),
                                      static_cast<int>(
                                          topologyEdge.to.configId)});
      label += "\ncalls: " + std::to_string(calls);
    }
    if ((target->GetType() == api::TransformationType::kJoin ||
         target->GetType() == api::TransformationType::kMultiJoin) &&
        target->GetIdSource() != 0) {
      label += topologyEdge.from.configId ==
                       static_cast<std::size_t>(target->GetIdSource())
                   ? " (L)"
                   : " (R)";
    }
    if (!firstEdge) edges << ',';
    firstEdge = false;
    edges << "{\"from\":" << fromId << ",\"to\":" << toId
          << ",\"arrows\":\"to\",\"length\":200,\"label\":"
          << detail::JsonString(label)
          << ",\"color\":{\"opacity\":1.0,\"color\":\""
          << (entersError ? "#FF3030" : "#0050FF") << "\"}}";
  }

  return "{\"nodes\":[" + nodes.str() + "],\"edges\":[" + edges.str() +
         "]}";
}

inline std::string YamlString(std::string_view value) {
  std::string result{"\""};
  for (const char c : value) {
    if (c == '\\' || c == '"') result += '\\';
    if (c == '\n') {
      result += "\\n";
    } else {
      result += c;
    }
  }
  result += '"';
  return result;
}

inline void AppendCallSemanticsYaml(
    std::ostringstream& out,
    const config::CallSemanticsGroup& semantics,
    std::string_view indent) {
  if (semantics.functionCall.has_value()) {
    out << indent << "callSemantics: FunctionCall\n";
  } else if (semantics.taskPool.has_value()) {
    out << indent << "callSemantics: TaskPool\n"
        << indent << "poolName: "
        << YamlString(semantics.taskPool->poolName) << "\n";
  } else if (semantics.priorityTaskPool.has_value()) {
    out << indent << "callSemantics: PriorityTaskPool\n"
        << indent << "poolName: "
        << YamlString(semantics.priorityTaskPool->poolName) << "\n"
        << indent << "priority: " << semantics.priorityTaskPool->priority
        << "\n";
  } else if (semantics.parallelCall.has_value()) {
    out << indent << "callSemantics: ParallelCall\n";
  }
}

// Zero when the stream has no endpoint.
inline int StreamEndpointId(const config::StreamConfigRef& stream) {
  if (const auto* input = stream.As<config::InputStreamConfig>()) return input->idEndpoint;
  if (const auto* sink = stream.As<config::SinkStreamConfig>()) return sink->idEndpoint;
  if (const auto* query = stream.As<config::QueryStreamConfig>()) return query->idEndpoint;
  if (const auto* entry = stream.As<config::TransactionStreamConfig>()) return entry->idEndpoint;
  return 0;
}

inline void AppendIdsYaml(std::ostringstream& out, std::string_view name,
                          const std::vector<int>& ids) {
  out << "    " << name << ": [";
  for (std::size_t i = 0; i < ids.size(); ++i) {
    if (i != 0) out << ", ";
    out << ids[i];
  }
  out << "]\n";
}

inline std::string MakeGraphYaml(const config::RuntimeConfig& runtime,
                                 const std::vector<SubStreamCall>& calls = {}) {
  const auto& config = runtime.GetConfig();
  // Calls registered by function makers. The function behind a stream with an
  // endpoint belongs to that endpoint.
  std::unordered_map<int, std::vector<int>> streamCalls;
  std::unordered_map<int, std::vector<int>> endpointCalls;
  for (const auto& call : calls) {
    const auto stream = runtime.GetStreamConfigByID(call.caller.id);
    if (!stream) continue;
    const int idEndpoint = StreamEndpointId(*stream);
    auto& ids = idEndpoint != 0 ? endpointCalls[idEndpoint] : streamCalls[call.caller.id];
    if (std::find(ids.begin(), ids.end(), call.entry.id) == ids.end()) ids.push_back(call.entry.id);
  }
  std::ostringstream out;
  out << "services:\n";
  for (const auto* service : config.GetServices()) {
    out << "  - id: " << service->id << "\n"
        << "    name: " << YamlString(service->name) << "\n"
        << "    color: " << YamlString(service->color) << "\n";
  }
  out << "streams:\n";
  for (const auto& stream : config.GetStreams()) {
    out << "  - id: " << stream.GetID() << "\n"
        << "    name: " << YamlString(stream.GetName()) << "\n"
        << "    type: " << TransformationName(stream.GetType()) << "\n"
        << "    idService: " << stream.GetIdService() << "\n"
        << "    xPos: " << stream.GetXPos() << "\n"
        << "    yPos: " << stream.GetYPos() << "\n";
    if (const auto* process = stream.As<config::ProcessStreamConfig>(); process && process->visualStyle) {
      for (const auto& [name, style] : api::kVisualStyleMap) {
        if (style == *process->visualStyle) {
          out << "    visualStyle: " << name << "\n";
          break;
        }
      }
    }
    if (const auto* group = stream.As<config::CallGroupStreamConfig>()) {
      out << "    callMode: " << YamlString(group->callMode) << "\n"
          << "    timeout: " << group->timeout << "\n"
          << "    stopEarly: " << (group->stopEarly ? "true" : "false") << "\n"
          << "    valueType: " << YamlString(group->valueType) << "\n";
    }
    if (const auto* query = stream.As<config::QueryStreamConfig>()) {
      out << "    idEndpoint: " << query->idEndpoint << "\n";
      out << "    valueType: " << YamlString(query->valueType) << "\n";
    } else if (const auto* entry = stream.As<config::TransactionStreamConfig>()) {
      out << "    idEndpoint: " << entry->idEndpoint << "\n";
    } else if (const int idEndpoint = StreamEndpointId(stream); endpointCalls.contains(idEndpoint)) {
      out << "    idEndpoint: " << idEndpoint << "\n";
    }
    if (stream.GetIdSource() != 0) {
      out << "    idSource: " << stream.GetIdSource() << "\n";
    }
    if (!stream.GetIdSources().empty()) {
      AppendIdsYaml(out, "idSources", stream.GetIdSources());
    }
    if (const auto found = streamCalls.find(stream.GetID()); found != streamCalls.end()) {
      AppendIdsYaml(out, "idCalls", found->second);
    }
  }
  // Export only the endpoints of Query and Transaction streams and of functions
  // that call SubStreams. The explicit field list deliberately excludes DSNs and
  // arbitrary application properties.
  std::vector<int> endpoints;
  std::vector<int> queryConnectors;
  std::unordered_set<int> seenEndpoints;
  std::unordered_set<int> seenConnectors;
  for (const auto& stream : config.GetStreams()) {
    const int idEndpoint = StreamEndpointId(stream);
    if (!stream.As<config::QueryStreamConfig>() && !stream.As<config::TransactionStreamConfig>() &&
        !endpointCalls.contains(idEndpoint)) continue;
    if (seenEndpoints.insert(idEndpoint).second) endpoints.push_back(idEndpoint);
  }
  if (!endpoints.empty()) out << "endpoints:\n";
  for (const auto id : endpoints) {
    const auto endpoint = runtime.GetEndpointConfigByID(id);
    if (!endpoint) continue;
    const auto endpointCall = endpointCalls.find(id);
    const auto* query = endpoint->As<config::QueryEndpointConfig>();
    if (!query) {
      if (endpointCall == endpointCalls.end()) continue;
      out << "  - id: " << endpoint->GetID() << "\n"
          << "    name: " << YamlString(endpoint->GetName()) << "\n"
          << "    idDataConnector: " << endpoint->GetIdDataConnector() << "\n"
          << "    tracingEnabled: " << (endpoint->GetTracingEnabled() ? "true" : "false") << "\n";
      AppendIdsYaml(out, "idCalls", endpointCall->second);
      continue;
    }
    out << "  - id: " << query->id << "\n"
        << "    name: " << YamlString(query->name) << "\n"
        << "    idDataConnector: " << query->idDataConnector << "\n"
        << "    queryOperation: " << YamlString(query->queryOperation) << "\n"
        << "    enabled: " << (query->enabled ? "true" : "false") << "\n"
        << "    tracingEnabled: " << (query->tracingEnabled ? "true" : "false") << "\n"
        << "    fetchSize: " << query->fetchSize << "\n"
        << "    functionName: " << YamlString(query->functionName) << "\n";
    if (!query->sqlFile.empty()) out << "    sqlFile: " << YamlString(query->sqlFile) << "\n";
    if (!query->bucket.empty()) out << "    bucket: " << YamlString(query->bucket) << "\n";
    if (endpointCall != endpointCalls.end()) AppendIdsYaml(out, "idCalls", endpointCall->second);
    if (seenConnectors.insert(query->idDataConnector).second)
      queryConnectors.push_back(query->idDataConnector);
  }
  if (!queryConnectors.empty()) out << "dataConnectors:\n";
  for (const auto id : queryConnectors) {
    const auto connector = runtime.GetDataConnectorByID(id);
    if (!connector) continue;
    if (const auto* pg = connector->As<config::PostgreSQLLibpqDataConnectorConfig>()) {
      out << "  - id: " << pg->id << "\n"
          << "    name: " << YamlString(pg->name) << "\n"
          << "    type: PostgreSQLLibpq\n"
          << "    implementation: libpq\n"
          << "    connectionsCount: " << pg->connectionsCount << "\n";
    }
  }
  out << "pools:\n";
  for (const auto* pool : config.GetPools()) {
    if (!pool) continue;
    out << "  - name: " << YamlString(pool->name) << "\n"
        << "    executorsCount: " << pool->executorsCount << "\n";
  }
  out << "links:\n";
  for (const auto* link : config.GetLinks()) {
    if (!link) continue;
    out << "  - from: " << link->from << "\n"
        << "    to: " << link->to << "\n";
    if (link->order > 0) {
      out << "    order: " << link->order << "\n";
    }
    if (link->callSemantics.has_value()) {
      AppendCallSemanticsYaml(out, *link->callSemantics, "    ");
    }
  }
  return out.str();
}

}  // namespace servicelib::status
