# ─── shared_protocol: compiled library (was INTERFACE, now STATIC) ────────────
# Contains journal, risk engine, and kernel bypass implementations.

add_library(shared_protocol STATIC
    src/journal.cpp
    src/risk_engine.cpp
    src/kernel_bypass.cpp
)

target_include_directories(shared_protocol
    PUBLIC
        ${CMAKE_CURRENT_SOURCE_DIR}/include
)

# Require C++20 for std::span, concepts, [[likely]] etc.
target_compile_features(shared_protocol PUBLIC cxx_std_20)

# Link against rt for shm_open/shm_unlink
target_link_libraries(shared_protocol PUBLIC rt)

# ─── Optional: io_uring support ──────────────────────────────────────────────
option(EXCHANGE_USE_IOURING "Enable io_uring kernel bypass" OFF)
if(EXCHANGE_USE_IOURING)
    find_library(URING_LIB uring)
    if(URING_LIB)
        target_compile_definitions(shared_protocol PUBLIC EXCHANGE_USE_IOURING)
        target_link_libraries(shared_protocol PUBLIC ${URING_LIB})
        message(STATUS "io_uring support: ENABLED")
    else()
        message(WARNING "io_uring support requested but liburing not found")
    endif()
endif()

# ─── Optional: DPDK support ─────────────────────────────────────────────────
option(EXCHANGE_USE_DPDK "Enable DPDK kernel bypass" OFF)
if(EXCHANGE_USE_DPDK)
    find_package(PkgConfig REQUIRED)
    pkg_check_modules(DPDK REQUIRED libdpdk)
    target_compile_definitions(shared_protocol PUBLIC EXCHANGE_USE_DPDK)
    target_include_directories(shared_protocol PUBLIC ${DPDK_INCLUDE_DIRS})
    target_link_libraries(shared_protocol PUBLIC ${DPDK_LIBRARIES})
    message(STATUS "DPDK support: ENABLED")
endif()
