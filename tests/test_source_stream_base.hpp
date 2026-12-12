#pragma once

#include <servicelib/transformation/streams.hpp>

// Metadata identity for input doubles exercising native adapters without a
// compiled graph. These doubles cannot pretend to build or verify topology.
class TestSourceStreamBase : public servicelib::StreamBase {
 protected:
  size_t buildTopology(servicelib::StreamBuilderContext&, size_t,
                       std::vector<size_t>*, bool) override {
    throw std::logic_error("source adapter double has no executable topology");
  }
  void verifyTopology(servicelib::StreamVerifyContext&) const override {
    throw std::logic_error("source adapter double has no executable topology");
  }
  void printTopology(servicelib::TopologyPrinter&,
                     std::unordered_set<size_t>&) const override {
    throw std::logic_error("source adapter double has no executable topology");
  }
};
