cmake_minimum_required(VERSION 3.20)
project(exchange_simulator VERSION 2.0.0 LANGUAGES CXX)

if(NOT CMAKE_BUILD_TYPE)
    set(CMAKE_BUILD_TYPE Release CACHE STRING "Build type" FORCE)
endif()
set(CMAKE_CXX_STANDARD 20)
set(CMAKE_CXX_STANDARD_REQUIRED ON)
set(CMAKE_CXX_EXTENSIONS OFF)
set(CMAKE_EXPORT_COMPILE_COMMANDS ON)

option(EXSIM_NATIVE "Build for this machine's CPU" ON)
option(EXSIM_TESTS "Build the tests" ON)
option(EXSIM_BENCH "Build the benchmarks" ON)
set(EXSIM_SANITIZE "" CACHE STRING "For example address,undefined or thread")

set(CMAKE_CXX_FLAGS_RELEASE "-O3 -DNDEBUG")
set(CMAKE_CXX_FLAGS_DEBUG "-O1 -g")
if(EXSIM_NATIVE)
    add_compile_options(-march=native)
endif()
if(EXSIM_SANITIZE)
    add_compile_options(-fsanitize=${EXSIM_SANITIZE} -fno-sanitize-recover=all -fno-omit-frame-pointer)
    add_link_options(-fsanitize=${EXSIM_SANITIZE})
endif()

find_package(Threads REQUIRED)

add_library(exsim STATIC
    src/gateway/gateway.cpp
    src/ipc/channel.cpp
    src/journal/journal.cpp
    src/marketdata/publisher.cpp)
target_include_directories(exsim PUBLIC src)
target_link_libraries(exsim PUBLIC Threads::Threads)
target_compile_options(exsim PUBLIC -Wall -Wextra -Wpedantic -Wshadow -Wconversion -Wold-style-cast)

if(CMAKE_CXX_COMPILER_ID STREQUAL "GNU")
    # GCC 13 reports a false overflow when a queue lives inside mapped memory.
    target_compile_options(exsim PUBLIC -Wno-stringop-overflow)
endif()

add_executable(matching_engine src/engine/main.cpp)
add_executable(order_gateway src/gateway/main.cpp)
add_executable(load_gen src/client/load_gen.cpp)
add_executable(md_client src/marketdata/md_client.cpp)
foreach(app matching_engine order_gateway load_gen md_client)
    target_link_libraries(${app} PRIVATE exsim)
endforeach()

if(EXSIM_TESTS)
    enable_testing()
    add_subdirectory(tests)
endif()
if(EXSIM_BENCH)
    add_subdirectory(bench)
endif()
