cmake_minimum_required(VERSION 3.20)
project(orderbus CXX)

set(CMAKE_CXX_STANDARD 20)
set(CMAKE_CXX_STANDARD_REQUIRED ON)
set(CMAKE_EXPORT_COMPILE_COMMANDS ON)
if(NOT CMAKE_BUILD_TYPE)
  set(CMAKE_BUILD_TYPE RelWithDebInfo)
endif()
add_compile_options(-Wall -Wextra)
if(CMAKE_SYSTEM_PROCESSOR MATCHES "x86_64|AMD64")
  add_compile_options(-msse4.2)  # hardware crc32c
endif()

add_library(orderbus_log
  src/log/crc32c.cc
  src/log/record_batch.cc
  src/log/index.cc
  src/log/segment.cc
  src/log/log.cc)
target_include_directories(orderbus_log PUBLIC src)

enable_testing()
find_package(GTest REQUIRED)
include(GoogleTest)

add_library(orderbus_core
  src/proto/protocol.cc
  src/broker/cluster.cc
  src/broker/broker.cc
  src/broker/fetcher.cc
  src/broker/control.cc
  src/broker/server.cc
  src/client/client.cc)
target_include_directories(orderbus_core PUBLIC src)
target_link_libraries(orderbus_core orderbus_log)
find_package(Threads REQUIRED)
target_link_libraries(orderbus_core Threads::Threads)

add_executable(orderbus-broker src/broker/main.cc)
target_link_libraries(orderbus-broker orderbus_core)

# Drives a real 3-broker cluster and serves a live view of it.
add_executable(orderbus-demo src/demo/demo_main.cc)
target_link_libraries(orderbus-demo orderbus_core)
add_dependencies(orderbus-demo orderbus-broker)

add_executable(log_test tests/log_test.cc)
target_link_libraries(log_test orderbus_log GTest::gtest_main)
gtest_discover_tests(log_test)

add_executable(single_broker_test tests/single_broker_test.cc)
target_include_directories(single_broker_test PRIVATE ${CMAKE_SOURCE_DIR})
target_link_libraries(single_broker_test orderbus_core GTest::gtest_main)
gtest_discover_tests(single_broker_test)

# Spawns real broker processes so SIGSTOP/SIGKILL can target individual nodes.
add_executable(replication_test tests/replication_test.cc)
target_include_directories(replication_test PRIVATE ${CMAKE_SOURCE_DIR})
target_link_libraries(replication_test orderbus_core GTest::gtest_main)
gtest_discover_tests(replication_test
  PROPERTIES ENVIRONMENT "ORDERBUS_BROKER_BIN=$<TARGET_FILE:orderbus-broker>")
add_dependencies(replication_test orderbus-broker)

add_executable(idempotence_test tests/idempotence_test.cc)
target_include_directories(idempotence_test PRIVATE ${CMAKE_SOURCE_DIR})
target_link_libraries(idempotence_test orderbus_core GTest::gtest_main)
gtest_discover_tests(idempotence_test
  PROPERTIES ENVIRONMENT "ORDERBUS_BROKER_BIN=$<TARGET_FILE:orderbus-broker>")
add_dependencies(idempotence_test orderbus-broker)

add_executable(truncation_test tests/truncation_test.cc)
target_include_directories(truncation_test PRIVATE ${CMAKE_SOURCE_DIR})
target_link_libraries(truncation_test orderbus_core GTest::gtest_main)
gtest_discover_tests(truncation_test
  PROPERTIES ENVIRONMENT "ORDERBUS_BROKER_BIN=$<TARGET_FILE:orderbus-broker>")
add_dependencies(truncation_test orderbus-broker)

add_executable(failover_test tests/failover_test.cc)
target_include_directories(failover_test PRIVATE ${CMAKE_SOURCE_DIR})
target_link_libraries(failover_test orderbus_core GTest::gtest_main)
gtest_discover_tests(failover_test
  PROPERTIES ENVIRONMENT "ORDERBUS_BROKER_BIN=$<TARGET_FILE:orderbus-broker>")
add_dependencies(failover_test orderbus-broker)
