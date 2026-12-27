cmake_policy(SET CMP0057 NEW)

set(_root "${CPPCOROSERVICELIB_SOURCE_DIR}/include/servicelib")

# cppservicelib is the public-path authority.  Keep the full snapshot in the
# repository so standalone/installed builds enforce the same contract without
# requiring the canonical repository to be present.  A path may differ only
# when it is listed below as an explicit userver boundary or its replacement.
file(STRINGS
    "${CPPCOROSERVICELIB_SOURCE_DIR}/cmake/CanonicalPublicPaths.txt"
    _canonical_public_paths)

# Exact native runtime boundaries reviewed alongside conformance/structure.
set(_omitted_userver_boundaries
    dataquery/postgres/README.md
    dataquery/request_task.hpp
    dataquery/s3/connector.hpp
    dataquery/s3/list_page.hpp
    datasink/grpc/userver.hpp
    datasink/http/userver.hpp
    datasink/kafka/userver.hpp
    datasink/nats/userver.hpp
    datasource/detail/request_admission.hpp
    datasource/detail/wait_for_result.hpp
    datasource/grpc/userver.hpp
    datasource/http/userver.hpp
    datasource/kafka/userver.hpp
    datasource/nats/userver.hpp
    pulsar/wait.hpp
    runtime/config/component.hpp
    runtime/detail/context_wait.hpp
    runtime/nats/client.hpp
    runtime/nats/config.hpp
    runtime/pool/userver_aliases.hpp
    runtime/process_shutdown.hpp
    runtime/telemetry/userver/log.hpp
    runtime/telemetry/userver/metrics.hpp
    runtime/telemetry/userver/sampling.hpp
    runtime/telemetry/userver/status.hpp
    runtime/telemetry/userver/tracing.hpp
    runtime/telemetry/userver/userver.hpp)

set(_coro_boundary_replacements
    dataquery/postgres/connect.hpp
    dataquery/postgres/connection.hpp
    dataquery/postgres/pool.hpp
    dataquery/postgres/readiness.hpp
    dataquery/s3/async_request.hpp
    dataquery/s3/checked_executor.hpp
    dataquery/s3/client.hpp
    datasink/grpc/asio.hpp
    datasink/grpc/streaming_lifecycle.hpp
    datasink/http/beast.hpp
    datasink/http/client.hpp
    datasink/kafka/librdkafka.hpp
    datasink/nats/client.hpp
    datasink/redisstreams/client.hpp
    datasource/grpc/asio.hpp
    datasource/http/beast.hpp
    datasource/http/router.hpp
    datasource/http/source.hpp
    datasource/kafka/librdkafka.hpp
    datasource/nats/client.hpp
    datasource/redisstreams/client.hpp
    nats/client.hpp
    redisstreams/client.hpp
    redisstreams/detail/connection.hpp
    redisstreams/detail/protocol.hpp
    redisstreams/detail/session.hpp
    redisstreams/lifecycle.hpp
    runtime/config/command_line.hpp
    runtime/config/nats.hpp
    runtime/config/redisstreams.hpp
    runtime/config/substitution.hpp
    runtime/config/yaml.hpp
    runtime/config/yaml_value.hpp
    runtime/detail/asio_dispatch.hpp
    runtime/detail/asio_handler_diagnostics.hpp
    runtime/detail/asio_runtime.hpp
    runtime/detail/async_operations.hpp
    runtime/detail/blocking.hpp
    runtime/detail/coro_event_engine.hpp
    runtime/detail/coro_resolver.hpp
    runtime/detail/coro_runtime.hpp
    runtime/detail/grpc_callback_client.hpp
    runtime/detail/grpc_callback_server.hpp
    runtime/detail/grpc_callback_stream.hpp
    runtime/detail/grpc_client.hpp
    runtime/detail/grpc_client_common.hpp
    runtime/detail/grpc_client_writer.hpp
    runtime/detail/grpc_context.hpp
    runtime/detail/grpc_runtime.hpp
    runtime/detail/grpc_source_handlers.hpp
    runtime/detail/grpc_streaming.hpp
    runtime/detail/grpc_transport.hpp
    runtime/detail/http_types.hpp
    runtime/detail/initialization.hpp
    runtime/detail/mutex.hpp
    runtime/detail/strand_owned.hpp
    runtime/detail/sync.hpp
    runtime/detail/task_executor.hpp
    runtime/detail/worker_io_context.hpp
    runtime/endpoint.hpp
    runtime/environment/log/json_logger.hpp
    runtime/environment/metrics/prometheus.hpp
    runtime/pool/queuedpool.hpp
    runtime/status/http.hpp
    runtime/telemetry/librdkafka_statistics.hpp
    runtime/telemetry/opentelemetry/log.hpp
    runtime/telemetry/opentelemetry/opentelemetry.hpp
    runtime/telemetry/opentelemetry/tracing.hpp)

foreach(_path IN LISTS _canonical_public_paths)
  if(NOT EXISTS "${_root}/${_path}")
    if(NOT _path IN_LIST _omitted_userver_boundaries)
      message(FATAL_ERROR "missing canonical public path: ${_path}")
    endif()
  endif()
endforeach()

file(GLOB_RECURSE _actual_public_paths
    LIST_DIRECTORIES FALSE RELATIVE "${_root}" "${_root}/*")
foreach(_path IN LISTS _actual_public_paths)
  if(NOT _path IN_LIST _canonical_public_paths AND
     NOT _path IN_LIST _coro_boundary_replacements)
    message(FATAL_ERROR
        "non-canonical public path has no recorded userver boundary: ${_path}")
  endif()
endforeach()

foreach(_directory IN ITEMS
    api datasink datasource operators runtime transformation
    datasink/grpc datasink/http datasink/kafka datasink/localsink
    datasource/grpc datasource/http datasource/kafka datasource/localsource)
  if(NOT IS_DIRECTORY "${_root}/${_directory}")
    message(FATAL_ERROR "missing cppservicelib-compatible directory: ${_directory}")
  endif()
endforeach()

if(IS_DIRECTORY "${_root}/connector")
  message(FATAL_ERROR
      "non-compatible top-level directory include/servicelib/connector exists")
endif()
if(IS_DIRECTORY "${_root}/runtime/async")
  message(FATAL_ERROR
      "runtime/async diverges from cppservicelib; Asio runtime belongs to runtime/app.hpp")
endif()

foreach(_noncanonical_file IN ITEMS
    runtime/graph_runtime.hpp
    runtime/lifecycle.hpp
    runtime/pool/priority_taskpool.hpp
    runtime/store/rotating_map.hpp
    runtime/store/join_storage.hpp)
  if(EXISTS "${_root}/${_noncanonical_file}")
    message(FATAL_ERROR
        "non-canonical public header exists: ${_noncanonical_file}")
  endif()
endforeach()

file(GLOB _top_level LIST_DIRECTORIES TRUE RELATIVE "${_root}" "${_root}/*")
foreach(_entry IN LISTS _top_level)
  if(IS_DIRECTORY "${_root}/${_entry}" AND
     NOT _entry MATCHES "^(api|dataquery|datasink|datasource|nats|pulsar|redisstreams|operators|runtime|transformation)$")
    message(FATAL_ERROR "unexpected public servicelib directory: ${_entry}")
  endif()
endforeach()

foreach(_file IN ITEMS
    datasource/grpc/common.hpp
    datasource/grpc/nostreaming.hpp
    datasource/grpc/clientstreaming.hpp
    datasource/grpc/serverstreaming.hpp
    datasource/grpc/bidistreaming.hpp
    datasink/grpc/common.hpp
    datasink/grpc/nostreaming.hpp
    datasink/grpc/clientstreaming.hpp
    datasink/grpc/serverstreaming.hpp
    datasink/grpc/bidistreaming.hpp
    datasource/http/beast.hpp
    datasink/http/beast.hpp)
  if(NOT EXISTS "${_root}/${_file}")
    message(FATAL_ERROR "missing transport compatibility header: ${_file}")
  endif()
endforeach()
