# ─── benchmarks ──────────────────────────────────────────────────────────────

# Micro-benchmark: isolated order book hot path
add_executable(bench_orderbook
    bench_orderbook.cpp
    ${CMAKE_SOURCE_DIR}/matching_engine/src/order_book.cpp
)

target_include_directories(bench_orderbook PRIVATE
    ${CMAKE_SOURCE_DIR}/matching_engine/include
    ${CMAKE_SOURCE_DIR}/shared_protocol/include
)

target_link_libraries(bench_orderbook PRIVATE pthread)

# End-to-end pipeline benchmark: full SPSC pipeline latency
add_executable(bench_e2e
    bench_e2e.cpp
    ${CMAKE_SOURCE_DIR}/matching_engine/src/order_book.cpp
)

target_include_directories(bench_e2e PRIVATE
    ${CMAKE_SOURCE_DIR}/matching_engine/include
    ${CMAKE_SOURCE_DIR}/shared_protocol/include
)

target_link_libraries(bench_e2e PRIVATE pthread rt)

# SPSC IPC queue latency/throughput benchmark
add_executable(bench_spsc_ipc
    bench_spsc_ipc.cpp
)

target_include_directories(bench_spsc_ipc PRIVATE
    ${CMAKE_SOURCE_DIR}/shared_protocol/include
)

target_link_libraries(bench_spsc_ipc PRIVATE pthread)

# Sharding throughput benchmark: multi-shard parallel scaling
add_executable(bench_sharding
    bench_sharding.cpp
    ${CMAKE_SOURCE_DIR}/matching_engine/src/matching_engine_shard.cpp
    ${CMAKE_SOURCE_DIR}/matching_engine/src/order_book.cpp
)

target_include_directories(bench_sharding PRIVATE
    ${CMAKE_SOURCE_DIR}/matching_engine/include
    ${CMAKE_SOURCE_DIR}/shared_protocol/include
)

target_link_libraries(bench_sharding PRIVATE pthread rt)
