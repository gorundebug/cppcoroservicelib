find_path(AerospikeNative_INCLUDE_DIR NAMES aerospike/aerospike.h)
find_library(AerospikeNative_LIBRARY NAMES aerospike)
include(FindPackageHandleStandardArgs)
find_package_handle_standard_args(AerospikeNative REQUIRED_VARS AerospikeNative_INCLUDE_DIR AerospikeNative_LIBRARY)
if(AerospikeNative_FOUND AND NOT TARGET AerospikeNative::aerospike)
  find_package(OpenSSL REQUIRED)
  find_package(Threads REQUIRED)
  find_package(ZLIB REQUIRED)
  find_package(PkgConfig REQUIRED)
  pkg_check_modules(JoinAerospikeYaml REQUIRED IMPORTED_TARGET yaml-0.1)
  add_library(AerospikeNative::aerospike UNKNOWN IMPORTED)
  set_target_properties(AerospikeNative::aerospike PROPERTIES
    IMPORTED_LOCATION "${AerospikeNative_LIBRARY}"
    INTERFACE_INCLUDE_DIRECTORIES "${AerospikeNative_INCLUDE_DIR}"
    INTERFACE_LINK_LIBRARIES "OpenSSL::SSL;OpenSSL::Crypto;Threads::Threads;ZLIB::ZLIB;PkgConfig::JoinAerospikeYaml;${CMAKE_DL_LIBS}")
endif()
mark_as_advanced(AerospikeNative_INCLUDE_DIR AerospikeNative_LIBRARY)
