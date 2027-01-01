# ServiceLib for C++20 coroutines

C++20 stackless-coroutine ServiceLib runtime based on Boost.Asio, Boost.Beast
and asio-grpc. This is a separate runtime with an asynchronous business API.
Repository: https://github.com/gorundebug/cppcoroservicelib.
The existing C++/Boost runtime remains a separate implementation.

The canonical project is https://github.com/gorundebug/cppcoroexample.
Its build pins this runtime, not the C++/Boost runtime. Set
`SERVICELIB_SOURCE_CONTEXT` to a local checkout when developing the library.
CMake package and option names retain the existing `cppcoroservicelib` spelling
for build-tool compatibility; this does not select the Boost runtime.
There is not yet a separate coroutine target in the shared generator.
Current verification evidence and outstanding work are recorded in
[`COROUTINE_MIGRATION.md`](COROUTINE_MIGRATION.md).

## Coroutine execution contract

`consume`, collector `out`, business handlers, makers, and asynchronous lifecycle
operations return `boost::asio::awaitable<...>`. Callers must `co_await` them;
discarding an awaitable does not execute its operation. Direct graph edges await
the downstream call without adding a queue or `co_spawn`. Existing parallel-call,
pool, timer, and transport boundaries still schedule work explicitly. The graph's
`async` setting retains its call-order meaning, not a new scheduling boundary.

Typed downstream consumers remain concrete types. The execution path no longer
uses `CooperativeExecution` or stackful Boost.Context. Blocking ordinary code
inside a coroutine still blocks its worker; a coroutine is not an automatic
offload mechanism. The explicit `servicelib::detail::RunBlocking` adapter is
reserved for synchronous third-party calls and retains their state until the
call returns. Cancellation cannot forcibly interrupt such a third-party call.

Coroutine mutex guards can survive suspension without depending on a particular
worker thread. Short ordinary mutex critical sections remain for bookkeeping;
do not hold an ordinary mutex across `co_await`. Captures, payloads, collectors,
and callbacks must remain alive throughout suspended work. Do not invoke and
immediately destroy a temporary capturing coroutine lambda.

This experiment changes the C++ call contract. It does not claim a performance
improvement; equivalent profiling and benchmarks are separate validation.

Core tests run with `./scripts/test.sh`. The optional gRPC clean-machine
build, standard protobuf generation and loopback integration tests run with
`./scripts/test-grpc.sh`; its `build/grpc-docker` directory is intentionally
reused as the dependency/compiler cache. The heavier
`./scripts/test-grpc-package.sh` additionally builds every installable FETCH
target, installs the complete package chain and compiles an external
`find_package` consumer.

The implementation preserves the public graph and configuration semantics of
the existing Go and C++ ServiceLib runtimes while removing the userver runtime
and component model.

The practical build, generation, test, benchmark and profiling command index is
[`docs/GETTING_STARTED.md`](docs/GETTING_STARTED.md).

## Initial build

The canonical dependency-complete build runs Conan 2, CMake and the compiler
inside Docker; the host needs only Docker:

```bash
./scripts/test-conan.sh Debug
./scripts/test-conan.sh Release
```

Dependency versions originate in ServiceGen's dependency catalog. Generated
Conan manifests, recipes and the committed platform lockfiles make every
resolved recipe revision explicit. After an intentional dependency or recipe
change, refresh all lockfiles in the same Docker toolchain:

```bash
docker run --rm -v "$PWD:/workspace" -w /workspace \
  cppcoroservicelib-conan-build ./scripts/conan-lock.sh
```

Host CMake builds remain available for framework development when their
dependencies are already installed. The same presets are available as
`release`, `asan`, `ubsan`, `asan-ubsan`, `tsan`, `coverage` and `profiling`.
Profiling builds retain debug symbols and frame pointers. GDB, LLDB, core-dump
and profiler commands are documented in [`docs/PROFILING.md`](docs/PROFILING.md).

```bash
cmake --preset debug
cmake --build --preset debug --parallel
ctest --preset debug
```

For a host without preinstalled Boost or yaml-cpp, use pinned source archives:

```bash
cmake -S . -B build/fetch -G Ninja \
  -DCPPCOROSERVICELIB_DEPENDENCY_MODE=FETCH
cmake --build build/fetch --parallel
```

Generated services use the same two-file configuration entry point as the Go
runtime. The defaults can be overridden explicitly:

```bash
./service \
  --config ./config/config.yaml \
  --values ./config/overrides.yaml \
  --workers 2
```
## CallGroup

`CallGroup` invokes a fixed list of service-local SubStreams for each message
in parallel or in declaration order. It collects the first result of each call
under one shared timeout, then invokes a single results function. Optional early
stopping cancels the group context and skips calls that have not started.
The operator registers its calls automatically.

See the [CallGroup guide](https://gorundebug.com/help/streams/call-group) for the
configuration, typed callbacks, and runtime restrictions.

## Service-local SubStream

`servicelib::ISubStream<T, R>` makes an existing service-local graph callable
from business code. Generated typed accessors such as `getLookupSubStream()`
can be injected through custom makers. Generated weak handles avoid ownership
cycles; keep the service alive and do not invoke a handle before graph binding.

```cpp
auto collector = std::make_shared<servicelib::SubStreamCollectorFunc<std::string>>(
    [](servicelib::MessageContext caller, const std::string& result)
        -> boost::asio::awaitable<bool> {
      (void)caller;
      (void)result;
      // Store or process result for this invocation.
      co_return true;  // false continues collecting
    });
co_await lookup->consume(context, payload, collector);
```

`lookup` is an injected `ISubStream<T, std::string>` handle and `payload` is
`servicelib::Payload<T>`. Interfaces and the function adapter are declared in
`servicelib/runtime/common.hpp`. Use the runtime's context and cancellation
conventions; never block all execution capacity needed by the substream.

In the maker, declare the call next to the place that passes the handle to the
function. Use the environment that the maker received; it already knows the
calling stream, also for the maker of an endpoint function:

```cpp
auto lookup = getLookupSubStream();
environment.registerSubStreamCall(*lookup);
```

The service does not start when a call is registered on the service environment,
twice, for a SubStream outside the graph, or as part of a cycle. Registration
after the graph was built throws. The status graph lists the registered calls in
`idCalls` of the calling stream, or of the endpoint when the function belongs to
one. An unregistered call still works; it is only missing from these checks.

The graph is constructed once. Per-call context state isolates concurrent and
nested invocations, and the collector receives the original caller context.
Callbacks within one call are serialized. Preserve context through business
emissions; no extra message ID parameter is necessary.

The entry `valueType` is its argument type. The existing `source` names its
reachable result producer and supplies R. There must be one body consumer;
ordinary Split can branch inside it. No separate ResultStream, error port or
transport endpoint is introduced.

True completes collection; late results are ignored, not all graph work stopped.
Use a deadline/cancellation when no completing result is guaranteed. An active
collector is drained on cancellation and must cooperate. Business failures remain
result values or graph error paths; runtime failures use exception conventions.
Shared Join state, keys and pools keep their existing behavior. Temporal is not
supported by C++/Boost.

## Transaction

`servicelib::ITransaction<T, R>` is called like a SubStream, but its body runs
inside a transaction of its endpoint. Every Statement below it, and every Query of
the same connector, uses the connection of that transaction; the graph does not
pass it around. The collector decides how the call ends:

```cpp
#include <servicelib/runtime/transaction.hpp>

using servicelib::TransactionDecision;
co_await save->consume(context, order, std::make_shared<servicelib::TransactionCollectorFunc<Saved>>(
    [](servicelib::MessageContext, const Saved& saved)
        -> boost::asio::awaitable<TransactionDecision> {
      co_return saved.failed ? TransactionDecision::kRollback : TransactionDecision::kCommit;
    }));
```

The commit is executed after the collector and before `consume` completes, so
reply to a client after `consume`. `kRollback` is a decision, not an error.
`kContinue` waits for the next result; if the context ends without a decision, the
transaction is rolled back and `consume` throws `std::system_error` with
`std::errc::operation_canceled`. Lead a failed Statement through its error output to
the result, otherwise nothing decides.

Always pass the context that a function received: it carries the transaction. A
deadline for one call is the context returned by `beginRequest` of the endpoint
function; `operationTimeoutMs` of the connector limits each operation.

Failures of the transaction itself derive from `TransactionError`; `cause()` is the
original error. After `TransactionConflictError` the call can be repeated; after
`TransactionOutcomeUnknownError` check the data first. A conflict found by a
Statement is the cause of `TransactionAbortedError`. The SDK repeats nothing by
itself, except BEGIN on a pooled connection that has died. A call inside another
transaction of the same connector joins it. Without an isolation level in the model
the default of the database applies.

`make test-postgresql` checks all this on a disposable PostgreSQL.

## Shared coroutine HTTP/gRPC runtime (Linux)

`servicelib::async::CoroRuntime` in `runtime/detail/coro_runtime.hpp` is the
shared event-driven runtime used by `cppcoroexample`. HTTP and gRPC Callback API
use the same Asio `io_context`, backed by epoll. Timers use Asio/timerfd; HTTP and
gRPC DNS resolution uses c-ares on the same loop. No CompletionQueue worker pool
or periodic transport polling is used by this runtime. The Linux backend needs
neither liburing nor an io_uring-specific Docker seccomp profile.

`Options::workers` is the total shared HTTP/gRPC worker count, not a count per
transport. The gRPC internal timer thread remains. Optional blocking workers
are a separate explicit boundary for Kafka; they are not HTTP/gRPC pollers.

Construct and start the runtime before channels, servers or OTLP providers.
Drain services, destroy gRPC objects and shut down telemetry before stopping
and joining the runtime. Only one instance owns the process-wide default gRPC
EventEngine. Existing CQ adapter headers remain for compatibility; the canonical
coro application uses the callback adapters instead.

Link `servicelib::grpc` for gRPC adapters, or
`servicelib::coro_event_engine` when explicitly hosting the shared runtime.
The package includes compiled DNS/EventEngine support in addition to its
operator headers. The experimental epoll implementation is now part of coro,
not a separately supported library or benchmark variant.

## Endpoint lifecycle

[Endpoint lifecycle](docs/endpoint-lifecycle.md) describes Begin rejection, successful completion, result callbacks,
Query resources, asynchronous delivery and bounded shutdown across connectors.
