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

add_executable(log_test tests/log_test.cc)
target_link_libraries(log_test orderbus_log GTest::gtest_main)
gtest_discover_tests(log_test)
