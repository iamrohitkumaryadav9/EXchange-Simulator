cmake_minimum_required(VERSION 3.16)
project(exchange_simulator
    VERSION   0.1.0
    LANGUAGES CXX
    DESCRIPTION "Distributed Electronic Exchange Simulator"
)

# ─── Global compiler settings ───────────────────────────────────────────────
set(CMAKE_CXX_STANDARD          20)
set(CMAKE_CXX_STANDARD_REQUIRED ON)
set(CMAKE_CXX_EXTENSIONS        OFF)
set(CMAKE_EXPORT_COMPILE_COMMANDS ON)

# ─── Build type defaults ────────────────────────────────────────────────────
if(NOT CMAKE_BUILD_TYPE)
    set(CMAKE_BUILD_TYPE Release CACHE STRING "Build type" FORCE)
endif()

# ─── Compiler warnings ──────────────────────────────────────────────────────
add_compile_options(
    -Wall -Wextra -Wpedantic -Wshadow -Wconversion
    -Wnon-virtual-dtor -Wold-style-cast -Wcast-align
    -Woverloaded-virtual -Wformat=2
)

# ─── Release optimizations ──────────────────────────────────────────────────
set(CMAKE_CXX_FLAGS_RELEASE "-O3 -march=native -DNDEBUG")
set(CMAKE_CXX_FLAGS_DEBUG   "-O1 -g")

# -DEXSIM_SANITIZE=address,undefined or -DEXSIM_SANITIZE=thread
set(EXSIM_SANITIZE "" CACHE STRING "Sanitizers to build with")
if(EXSIM_SANITIZE)
    add_compile_options(-fsanitize=${EXSIM_SANITIZE} -fno-sanitize-recover=all -fno-omit-frame-pointer)
    add_link_options(-fsanitize=${EXSIM_SANITIZE})
endif()

# ─── Subdirectories (dependency order) ──────────────────────────────────────
add_subdirectory(shared_protocol)     # Header-only library (no deps)
add_subdirectory(matching_engine)     # Depends on: shared_protocol
add_subdirectory(order_gateway)       # Depends on: shared_protocol
add_subdirectory(market_data_publisher) # Depends on: shared_protocol
add_subdirectory(trader_client)       # Depends on: shared_protocol

# ─── Tests (optional) ───────────────────────────────────────────────────────
option(BUILD_TESTS "Build unit and integration tests" ON)
if(BUILD_TESTS)
    enable_testing()
    add_subdirectory(tests)
endif()

# ─── Benchmarks ─────────────────────────────────────────────────────────────
add_subdirectory(benchmarks)