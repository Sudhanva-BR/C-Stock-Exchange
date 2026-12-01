cmake_minimum_required(VERSION 3.24)

project(exchange LANGUAGES CXX)

include(FetchContent)

set(CMAKE_CXX_STANDARD 20)
set(CMAKE_CXX_STANDARD_REQUIRED ON)
set(CMAKE_CXX_EXTENSIONS OFF)
set(CMAKE_EXPORT_COMPILE_COMMANDS ON)

# Latency work is pointless without optimisation: default to Release.
if(NOT CMAKE_BUILD_TYPE AND NOT CMAKE_CONFIGURATION_TYPES)
    set(CMAKE_BUILD_TYPE Release CACHE STRING "Build type" FORCE)
endif()

find_package(Threads REQUIRED)

add_library(exchange_project INTERFACE)

target_include_directories(
    exchange_project
    INTERFACE
        "${CMAKE_CURRENT_SOURCE_DIR}/src"
)

target_compile_features(exchange_project INTERFACE cxx_std_20)

target_compile_options(
    exchange_project
    INTERFACE
        -Wall
        -Wextra
        -Wpedantic
        -fno-exceptions
)

target_link_libraries(exchange_project INTERFACE Threads::Threads)

option(EXCHANGE_COMPACT "Smaller pre-allocated tables for small cloud instances" OFF)
if(EXCHANGE_COMPACT)
    target_compile_definitions(exchange_project INTERFACE EXCHANGE_COMPACT)
endif()

if(WIN32)
    # Winsock for the gateway / market data sockets; Windows 10 APIs for
    # SetThreadDescription.
    target_compile_definitions(exchange_project INTERFACE _WIN32_WINNT=0x0A00)
    target_link_libraries(exchange_project INTERFACE ws2_32)
endif()

if(MINGW)
    # Self-contained executables (no libstdc++/winpthread DLL next to them).
    target_link_options(exchange_project INTERFACE -static)
endif()


add_executable(
    exchange
    src/exchange_main.cpp
)

target_link_libraries(
    exchange
    PRIVATE
        exchange_project
)

set_target_properties(
    exchange
    PROPERTIES
        OUTPUT_NAME "exchange"
        RUNTIME_OUTPUT_DIRECTORY "${CMAKE_BINARY_DIR}/src"
)

add_executable(
    trader_terminal
    tools/trader_terminal.cpp
)

target_link_libraries(
    trader_terminal
    PRIVATE
        exchange_project
)

set_target_properties(
    trader_terminal
    PROPERTIES
        OUTPUT_NAME "trader_terminal"
        RUNTIME_OUTPUT_DIRECTORY "${CMAKE_BINARY_DIR}/tools"
)


add_executable(
    liquidity_bot
    tools/liquidity_bot.cpp
)

target_link_libraries(
    liquidity_bot
    PRIVATE
        exchange_project
)

set_target_properties(
    liquidity_bot
    PROPERTIES
        OUTPUT_NAME "liquidity_bot"
        RUNTIME_OUTPUT_DIRECTORY "${CMAKE_BINARY_DIR}/tools"
)


add_executable(
    web_dashboard
    tools/web_dashboard.cpp
)

target_link_libraries(
    web_dashboard
    PRIVATE
        exchange_project
)

set_target_properties(
    web_dashboard
    PROPERTIES
        OUTPUT_NAME "web_dashboard"
        RUNTIME_OUTPUT_DIRECTORY "${CMAKE_BINARY_DIR}/tools"
)


enable_testing()

add_executable(
    exchange_tests
    tests/exchange_tests.cpp
)

target_link_libraries(
    exchange_tests
    PRIVATE
        exchange_project
)

set_target_properties(
    exchange_tests
    PROPERTIES
        OUTPUT_NAME "exchange_tests"
        RUNTIME_OUTPUT_DIRECTORY "${CMAKE_BINARY_DIR}/tests"
)

add_test(NAME exchange_tests COMMAND exchange_tests)
