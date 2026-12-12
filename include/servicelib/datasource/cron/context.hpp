#pragma once

#include <servicelib/runtime/datasource.hpp>
#include <servicelib/runtime/environment/environment.hpp>

namespace servicelib::datasource::cron {

// SDK-owned invocation context. Borrow through EndRequest, never retain it in
// application request state. The graph owns the actual input for its lifetime.
template <typename Input, typename T, typename R, typename E>
class StreamContext final {
 public:
  using Collectors = servicelib::SourceStreamContext<T, R, E>;

  StreamContext(Input& input, IServiceEnvironment& environment,
                typename Collectors::Output output,
                typename Collectors::ErrorOutput errorOutput)
      : input_(input),
        environment_(environment),
        collectors_(std::move(output), std::move(errorOutput)) {}

  StreamContext(const StreamContext&) = delete;
  StreamContext& operator=(const StreamContext&) = delete;

  [[nodiscard]] Input& stream() const noexcept { return input_; }
  [[nodiscard]] IServiceEnvironment& environment() const noexcept {
    return environment_;
  }
  [[nodiscard]] log::Logger& logger() const { return environment_.getLogger(); }

  template <typename Value>
  [[nodiscard]] boost::asio::awaitable<void> collect(MessageContext context, Value&& value) const {
    return collectors_.collect(std::move(context), std::forward<Value>(value));
  }

  template <typename Value>
  [[nodiscard]] boost::asio::awaitable<void> collectError(MessageContext context, Value&& value) const {
    return collectors_.collectError(std::move(context), std::forward<Value>(value));
  }

 private:
  Input& input_;
  IServiceEnvironment& environment_;
  Collectors collectors_;
};

}  // namespace servicelib::datasource::cron
