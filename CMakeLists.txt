cmake_minimum_required(VERSION 3.20)

if(NOT DEFINED VCPKG_INSTALLED_DIR)
  if(DEFINED ENV{VCPKG_ROOT})
    set(VCPKG_INSTALLED_DIR "$ENV{VCPKG_ROOT}/installed" CACHE PATH
      "The directory which contains vcpkg installations"
    )
  endif()
endif()

set(VCPKG_MANIFEST_INSTALL OFF CACHE BOOL
  "Dependencies are provisioned outside normal configure runs"
)

project(RaftPD VERSION 0.1.0 LANGUAGES CXX)

set(CMAKE_CXX_STANDARD 17)
set(CMAKE_CXX_STANDARD_REQUIRED ON)
set(CMAKE_CXX_EXTENSIONS OFF)
set(CMAKE_EXPORT_COMPILE_COMMANDS ON)

option(ENABLE_ASAN "Enable AddressSanitizer and UndefinedBehaviorSanitizer" OFF)
option(ENABLE_TSAN "Enable ThreadSanitizer" OFF)

if(ENABLE_ASAN AND ENABLE_TSAN)
  message(FATAL_ERROR "ENABLE_ASAN and ENABLE_TSAN cannot be enabled together")
endif()

if(NOT CMAKE_BUILD_TYPE AND NOT CMAKE_CONFIGURATION_TYPES)
  set(CMAKE_BUILD_TYPE Debug CACHE STRING "Build type" FORCE)
  set_property(CACHE CMAKE_BUILD_TYPE PROPERTY STRINGS
    Debug Release RelWithDebInfo MinSizeRel
  )
endif()

find_package(Protobuf REQUIRED)
find_package(GTest REQUIRED)
find_package(Threads REQUIRED)

set(RAFTKV_SOURCE_DIR "${CMAKE_CURRENT_SOURCE_DIR}/../KV-store" CACHE PATH
  "RaftKV source directory used for shared targets"
)
get_filename_component(RAFTKV_SOURCE_DIR "${RAFTKV_SOURCE_DIR}" ABSOLUTE)
if(NOT EXISTS "${RAFTKV_SOURCE_DIR}/CMakeLists.txt")
  message(FATAL_ERROR
    "RaftKV source tree not found at RAFTKV_SOURCE_DIR=${RAFTKV_SOURCE_DIR}"
  )
endif()

include(ExternalProject)

set(RAFTKV_BUILD_DIR "${CMAKE_CURRENT_BINARY_DIR}/raftkv")
set(RAFTKV_LIBRARIES
  raftkv_common
  raftkv_net
  raftkv_proto
  raftkv_rpc
  raftkv_raft
  raftkv_server_lib
)
set(RAFTKV_BUILD_BYPRODUCTS "")
foreach(raftkv_library IN LISTS RAFTKV_LIBRARIES)
  list(APPEND RAFTKV_BUILD_BYPRODUCTS
    "${RAFTKV_BUILD_DIR}/lib${raftkv_library}.a"
  )
endforeach()

set(RAFTKV_CMAKE_ARGS
  "-DCMAKE_BUILD_TYPE=${CMAKE_BUILD_TYPE}"
  "-DENABLE_ASAN=${ENABLE_ASAN}"
  "-DENABLE_TSAN=${ENABLE_TSAN}"
  "-DVCPKG_MANIFEST_INSTALL=OFF"
)
if(CMAKE_TOOLCHAIN_FILE)
  list(APPEND RAFTKV_CMAKE_ARGS
    "-DCMAKE_TOOLCHAIN_FILE=${CMAKE_TOOLCHAIN_FILE}"
  )
endif()
if(VCPKG_INSTALLED_DIR)
  list(APPEND RAFTKV_CMAKE_ARGS
    "-DVCPKG_INSTALLED_DIR=${VCPKG_INSTALLED_DIR}"
  )
endif()

ExternalProject_Add(raftkv_external
  SOURCE_DIR "${RAFTKV_SOURCE_DIR}"
  BINARY_DIR "${RAFTKV_BUILD_DIR}"
  PREFIX "${CMAKE_CURRENT_BINARY_DIR}/raftkv-external-prefix"
  CMAKE_ARGS ${RAFTKV_CMAKE_ARGS}
  BUILD_COMMAND "${CMAKE_COMMAND}" --build <BINARY_DIR>
    --parallel --target ${RAFTKV_LIBRARIES}
  BUILD_BYPRODUCTS ${RAFTKV_BUILD_BYPRODUCTS}
  INSTALL_COMMAND ""
  UPDATE_COMMAND ""
  EXCLUDE_FROM_ALL
)

foreach(raftkv_library IN LISTS RAFTKV_LIBRARIES)
  add_library(${raftkv_library} STATIC IMPORTED GLOBAL)
  set_target_properties(${raftkv_library} PROPERTIES
    IMPORTED_LOCATION "${RAFTKV_BUILD_DIR}/lib${raftkv_library}.a"
  )
endforeach()

target_include_directories(raftkv_common INTERFACE
  "${RAFTKV_SOURCE_DIR}/include"
)
target_include_directories(raftkv_proto INTERFACE
  "${RAFTKV_BUILD_DIR}"
)
target_compile_definitions(raftkv_proto INTERFACE
  PROTOBUF_MESSAGE_GLOBALS_TEMPORARY_OPTOUT
)
target_link_libraries(raftkv_net INTERFACE raftkv_common)
target_link_libraries(raftkv_proto INTERFACE
  raftkv_common
  protobuf::libprotobuf
)
target_link_libraries(raftkv_rpc INTERFACE
  raftkv_net
  raftkv_proto
)
target_link_libraries(raftkv_raft INTERFACE
  raftkv_common
  raftkv_proto
)
target_link_libraries(raftkv_server_lib INTERFACE
  raftkv_raft
  raftkv_rpc
  raftkv_proto
)

add_library(raftpd_build_options INTERFACE)
target_compile_options(raftpd_build_options INTERFACE
  -Wall
  -Wextra
  -Wpedantic
)

if(ENABLE_ASAN)
  target_compile_options(raftpd_build_options INTERFACE
    -fsanitize=address,undefined
    -fno-omit-frame-pointer
  )
  target_link_options(raftpd_build_options INTERFACE
    -fsanitize=address,undefined
  )
endif()

if(ENABLE_TSAN)
  target_compile_options(raftpd_build_options INTERFACE
    -fsanitize=thread
    -fno-omit-frame-pointer
  )
  target_link_options(raftpd_build_options INTERFACE
    -fsanitize=thread
  )
endif()

add_library(raftpd_dependencies INTERFACE)
add_dependencies(raftpd_dependencies raftkv_external)
target_include_directories(raftpd_dependencies INTERFACE
  "${CMAKE_CURRENT_SOURCE_DIR}/include"
)
target_link_libraries(raftpd_dependencies INTERFACE
  raftkv_common
  raftkv_net
  raftkv_rpc
  raftkv_raft
  raftkv_server_lib
  protobuf::libprotobuf
  Threads::Threads
)

protobuf_generate_cpp(RAFTPD_PROTO_SRCS RAFTPD_PROTO_HEADERS
  proto/pd.proto
)

add_library(raftpd_proto STATIC ${RAFTPD_PROTO_SRCS})
target_include_directories(raftpd_proto PUBLIC
  "${CMAKE_CURRENT_SOURCE_DIR}/include"
  "${CMAKE_CURRENT_BINARY_DIR}"
)
target_compile_definitions(raftpd_proto PUBLIC
  PROTOBUF_MESSAGE_GLOBALS_TEMPORARY_OPTOUT
)
target_link_libraries(raftpd_proto PUBLIC
  raftpd_build_options
  protobuf::libprotobuf
)

add_library(raftpd_metadata STATIC
  src/metadata/cluster_info.cc
  src/metadata/id_allocator.cc
  src/metadata/metadata_state_machine.cc
  src/metadata/routing_table.cc
  src/metadata/store_registry.cc
)
target_link_libraries(raftpd_metadata PUBLIC
  raftpd_build_options
  raftpd_proto
  raftkv_common
)
add_dependencies(raftpd_metadata raftkv_external)

add_library(raftpd_tso STATIC
  src/tso/lease_manager.cc
  src/tso/tso_allocator.cc
)
target_include_directories(raftpd_tso PUBLIC
  "${CMAKE_CURRENT_SOURCE_DIR}/include"
)
target_link_libraries(raftpd_tso PUBLIC
  raftpd_build_options
  raftkv_common
)
add_dependencies(raftpd_tso raftkv_external)

add_library(raftpd_schedule STATIC
  src/schedule/balance_schedulers.cc
  src/schedule/operator.cc
  src/schedule/operator_controller.cc
  src/schedule/replica_checker.cc
  src/schedule/split_checker.cc
)
target_link_libraries(raftpd_schedule PUBLIC
  raftpd_build_options
  raftpd_metadata
)
add_dependencies(raftpd_schedule raftkv_external)

add_library(raftpd_server STATIC
  src/server/pd_config.cc
  src/server/pd_server.cc
)
target_include_directories(raftpd_server PUBLIC
  "${CMAKE_CURRENT_SOURCE_DIR}/include"
)
target_link_libraries(raftpd_server PUBLIC
  raftpd_build_options
  raftpd_metadata
  raftpd_tso
  raftpd_schedule
  raftpd_proto
  raftkv_common
  raftkv_net
  raftkv_rpc
  raftkv_raft
  raftkv_server_lib
)
add_dependencies(raftpd_server raftkv_external)

add_library(raftpd_integration STATIC
  src/integration/kv_agent.cc
)
target_link_libraries(raftpd_integration PUBLIC
  raftpd_build_options
  raftpd_proto
  raftpd_dependencies
)

enable_testing()

add_executable(raftpd_server_main src/server/main.cc)
set_target_properties(raftpd_server_main PROPERTIES
  OUTPUT_NAME raftpd_server
)
target_link_libraries(raftpd_server_main PRIVATE
  raftpd_server
)

add_library(pd_bench_core STATIC
  tests/bench/pd_bench_core.cc
)
target_include_directories(pd_bench_core PUBLIC
  "${CMAKE_CURRENT_SOURCE_DIR}/tests/bench"
)
target_link_libraries(pd_bench_core PUBLIC
  raftpd_build_options
  raftpd_proto
  raftpd_dependencies
)

add_executable(pd_bench tests/bench/pd_bench.cc)
target_link_libraries(pd_bench PRIVATE
  pd_bench_core
)

add_executable(pd_kv_agent src/integration/kv_agent_main.cc)
target_link_libraries(pd_kv_agent PRIVATE
  raftpd_integration
)

add_executable(pd_smoke_test tests/unit/pd_smoke_test.cc)
target_link_libraries(pd_smoke_test PRIVATE
  raftpd_build_options
  raftpd_dependencies
  GTest::gtest_main
)

add_executable(pd_proto_test tests/unit/pd_proto_test.cc)
target_link_libraries(pd_proto_test PRIVATE
  raftpd_proto
  GTest::gtest_main
)

add_executable(store_registry_test
  tests/unit/store_registry_test.cc
)
target_link_libraries(store_registry_test PRIVATE
  raftpd_metadata
  GTest::gtest_main
)

add_executable(routing_table_test
  tests/unit/routing_table_test.cc
)
target_link_libraries(routing_table_test PRIVATE
  raftpd_metadata
  GTest::gtest_main
)

add_executable(cluster_info_test
  tests/unit/cluster_info_test.cc
)
target_link_libraries(cluster_info_test PRIVATE
  raftpd_metadata
  GTest::gtest_main
)

add_executable(metadata_state_machine_test
  tests/unit/metadata_state_machine_test.cc
)
target_link_libraries(metadata_state_machine_test PRIVATE
  raftpd_metadata
  GTest::gtest_main
)

add_executable(id_allocator_test
  tests/unit/id_allocator_test.cc
)
target_link_libraries(id_allocator_test PRIVATE
  raftpd_metadata
  GTest::gtest_main
)

add_executable(lease_manager_test
  tests/unit/lease_manager_test.cc
)
target_link_libraries(lease_manager_test PRIVATE
  raftpd_tso
  raftpd_metadata
  GTest::gtest_main
)

add_executable(tso_allocator_test
  tests/unit/tso_allocator_test.cc
)
target_link_libraries(tso_allocator_test PRIVATE
  raftpd_tso
  GTest::gtest_main
)

add_executable(operator_test
  tests/unit/operator_test.cc
)
target_link_libraries(operator_test PRIVATE
  raftpd_schedule
  GTest::gtest_main
)

add_executable(operator_controller_test
  tests/unit/operator_controller_test.cc
)
target_link_libraries(operator_controller_test PRIVATE
  raftpd_schedule
  GTest::gtest_main
)

add_executable(replica_checker_test
  tests/unit/replica_checker_test.cc
)
target_link_libraries(replica_checker_test PRIVATE
  raftpd_schedule
  GTest::gtest_main
)

add_executable(balance_schedulers_test
  tests/unit/balance_schedulers_test.cc
)
target_link_libraries(balance_schedulers_test PRIVATE
  raftpd_schedule
  GTest::gtest_main
)

add_executable(split_checker_test
  tests/unit/split_checker_test.cc
)
target_link_libraries(split_checker_test PRIVATE
  raftpd_schedule
  GTest::gtest_main
)

add_executable(pd_config_test
  tests/unit/pd_config_test.cc
)
target_link_libraries(pd_config_test PRIVATE
  raftpd_server
  GTest::gtest_main
)

add_executable(pd_server_test
  tests/integration/pd_server_test.cc
)
target_link_libraries(pd_server_test PRIVATE
  raftpd_server
  GTest::gtest_main
)

add_executable(pd_bench_test
  tests/unit/pd_bench_test.cc
)
target_link_libraries(pd_bench_test PRIVATE
  pd_bench_core
  raftpd_server
  GTest::gtest_main
)

add_executable(kv_agent_test
  tests/unit/kv_agent_test.cc
)
target_link_libraries(kv_agent_test PRIVATE
  raftpd_integration
  GTest::gtest_main
)

add_executable(pd_sim_cluster_test
  tests/sim/pd_sim_cluster_test.cc
)
target_link_libraries(pd_sim_cluster_test PRIVATE
  raftpd_server
  GTest::gtest_main
)

if(ENABLE_TSAN)
  find_program(RAFTPD_SETARCH_EXECUTABLE setarch REQUIRED)
  set_property(TARGET pd_smoke_test PROPERTY CROSSCOMPILING_EMULATOR
    "${RAFTPD_SETARCH_EXECUTABLE};${CMAKE_SYSTEM_PROCESSOR};-R"
  )
  set_property(TARGET pd_proto_test PROPERTY CROSSCOMPILING_EMULATOR
    "${RAFTPD_SETARCH_EXECUTABLE};${CMAKE_SYSTEM_PROCESSOR};-R"
  )
  set_property(TARGET store_registry_test PROPERTY CROSSCOMPILING_EMULATOR
    "${RAFTPD_SETARCH_EXECUTABLE};${CMAKE_SYSTEM_PROCESSOR};-R"
  )
  set_property(TARGET routing_table_test PROPERTY CROSSCOMPILING_EMULATOR
    "${RAFTPD_SETARCH_EXECUTABLE};${CMAKE_SYSTEM_PROCESSOR};-R"
  )
  set_property(TARGET cluster_info_test PROPERTY CROSSCOMPILING_EMULATOR
    "${RAFTPD_SETARCH_EXECUTABLE};${CMAKE_SYSTEM_PROCESSOR};-R"
  )
  set_property(TARGET metadata_state_machine_test
    PROPERTY CROSSCOMPILING_EMULATOR
    "${RAFTPD_SETARCH_EXECUTABLE};${CMAKE_SYSTEM_PROCESSOR};-R"
  )
  set_property(TARGET id_allocator_test PROPERTY CROSSCOMPILING_EMULATOR
    "${RAFTPD_SETARCH_EXECUTABLE};${CMAKE_SYSTEM_PROCESSOR};-R"
  )
  set_property(TARGET lease_manager_test PROPERTY CROSSCOMPILING_EMULATOR
    "${RAFTPD_SETARCH_EXECUTABLE};${CMAKE_SYSTEM_PROCESSOR};-R"
  )
  set_property(TARGET tso_allocator_test PROPERTY CROSSCOMPILING_EMULATOR
    "${RAFTPD_SETARCH_EXECUTABLE};${CMAKE_SYSTEM_PROCESSOR};-R"
  )
  set_property(TARGET operator_test PROPERTY CROSSCOMPILING_EMULATOR
    "${RAFTPD_SETARCH_EXECUTABLE};${CMAKE_SYSTEM_PROCESSOR};-R"
  )
  set_property(TARGET operator_controller_test
    PROPERTY CROSSCOMPILING_EMULATOR
    "${RAFTPD_SETARCH_EXECUTABLE};${CMAKE_SYSTEM_PROCESSOR};-R"
  )
  set_property(TARGET replica_checker_test PROPERTY CROSSCOMPILING_EMULATOR
    "${RAFTPD_SETARCH_EXECUTABLE};${CMAKE_SYSTEM_PROCESSOR};-R"
  )
  set_property(TARGET balance_schedulers_test
    PROPERTY CROSSCOMPILING_EMULATOR
    "${RAFTPD_SETARCH_EXECUTABLE};${CMAKE_SYSTEM_PROCESSOR};-R"
  )
  set_property(TARGET split_checker_test PROPERTY CROSSCOMPILING_EMULATOR
    "${RAFTPD_SETARCH_EXECUTABLE};${CMAKE_SYSTEM_PROCESSOR};-R"
  )
  set_property(TARGET pd_config_test PROPERTY CROSSCOMPILING_EMULATOR
    "${RAFTPD_SETARCH_EXECUTABLE};${CMAKE_SYSTEM_PROCESSOR};-R"
  )
  set_property(TARGET pd_server_test PROPERTY CROSSCOMPILING_EMULATOR
    "${RAFTPD_SETARCH_EXECUTABLE};${CMAKE_SYSTEM_PROCESSOR};-R"
  )
  set_property(TARGET pd_bench_test PROPERTY CROSSCOMPILING_EMULATOR
    "${RAFTPD_SETARCH_EXECUTABLE};${CMAKE_SYSTEM_PROCESSOR};-R"
  )
  set_property(TARGET kv_agent_test PROPERTY CROSSCOMPILING_EMULATOR
    "${RAFTPD_SETARCH_EXECUTABLE};${CMAKE_SYSTEM_PROCESSOR};-R"
  )
  set_property(TARGET pd_sim_cluster_test
    PROPERTY CROSSCOMPILING_EMULATOR
    "${RAFTPD_SETARCH_EXECUTABLE};${CMAKE_SYSTEM_PROCESSOR};-R"
  )
endif()

add_test(NAME pd_smoke_test COMMAND pd_smoke_test)
add_test(NAME pd_proto_test COMMAND pd_proto_test)
add_test(NAME store_registry_test COMMAND store_registry_test)
add_test(NAME routing_table_test COMMAND routing_table_test)
add_test(NAME cluster_info_test COMMAND cluster_info_test)
add_test(NAME metadata_state_machine_test
  COMMAND metadata_state_machine_test
)
add_test(NAME id_allocator_test COMMAND id_allocator_test)
add_test(NAME lease_manager_test COMMAND lease_manager_test)
add_test(NAME tso_allocator_test COMMAND tso_allocator_test)
add_test(NAME operator_test COMMAND operator_test)
add_test(NAME operator_controller_test COMMAND operator_controller_test)
add_test(NAME replica_checker_test COMMAND replica_checker_test)
add_test(NAME balance_schedulers_test COMMAND balance_schedulers_test)
add_test(NAME split_checker_test COMMAND split_checker_test)
add_test(NAME pd_config_test COMMAND pd_config_test)
add_test(NAME pd_server_test COMMAND pd_server_test)
add_test(NAME pd_bench_test COMMAND pd_bench_test)
add_test(NAME kv_agent_test COMMAND kv_agent_test)
add_test(NAME pd_sim_cluster_test COMMAND pd_sim_cluster_test)
