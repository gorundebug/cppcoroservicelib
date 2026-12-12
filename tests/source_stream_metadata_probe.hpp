#pragma once

#include <atomic>
#include <exception>
#include <functional>
#include <stdexcept>
#include <string>
#include <utility>

#include <servicelib/runtime/datasource.hpp>

#include "test_source_stream_base.hpp"

namespace source_stream_metadata {
// A graph-input double, not an assertion that a compiled topology was executed.
struct Input final : TestSourceStreamBase {
  using Callback = std::function<boost::asio::awaitable<void>(
      servicelib::MessageContext, servicelib::Payload<std::string>)>;
  explicit Input(Callback output) : output(std::move(output)) {}
  int getEndpointId() const noexcept { return 3; }
  std::size_t getConfigId() const noexcept override { return 0; }
  const Input* getResultStream() const noexcept { return this; }
  void setResultConsumer(Callback callback) { result = std::move(callback); }
  boost::asio::awaitable<void> consume(
      servicelib::MessageContext context, servicelib::Payload<std::string> value) {
    co_await output(std::move(context), std::move(value));
  }
  boost::asio::awaitable<void> consumeError(
      servicelib::MessageContext, servicelib::Payload<std::exception_ptr> error) {
    std::rethrow_exception(error.get());
    co_return;
  }
  Callback output;
  Callback result;
};

struct Probe final {
  servicelib::IServiceEnvironment& environment;
  servicelib::StreamBase& input;
  std::atomic<unsigned> callbacks{0};

  void check(auto& context, unsigned callback) {
    if (&context.stream() != &input ||
        &context.environment() != &environment ||
        &context.logger() != &environment.getLogger()) {
      throw std::runtime_error("SDK source context metadata mismatch");
    }
    callbacks.fetch_or(callback);
  }
};
}  // namespace source_stream_metadata
