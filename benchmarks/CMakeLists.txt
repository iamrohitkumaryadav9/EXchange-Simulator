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

target_link_libraries(bench_orderbook PRIVATE shared_protocol pthread)

# End-to-end pipeline benchmark: full SPSC pipeline latency
add_executable(bench_e2e
    bench_e2e.cpp
    ${CMAKE_SOURCE_DIR}/matching_engine/src/order_book.cpp
)

target_include_directories(bench_e2e PRIVATE
    ${CMAKE_SOURCE_DIR}/matching_engine/include
    ${CMAKE_SOURCE_DIR}/shared_protocol/include
)

target_link_libraries(bench_e2e PRIVATE shared_protocol pthread rt)

# SPSC IPC queue latency/throughput benchmark
add_executable(bench_spsc_ipc
    bench_spsc_ipc.cpp
)

target_include_directories(bench_spsc_ipc PRIVATE
    ${CMAKE_SOURCE_DIR}/shared_protocol/include
)

target_link_libraries(bench_spsc_ipc PRIVATE shared_protocol pthread)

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

target_link_libraries(bench_sharding PRIVATE shared_protocol pthread rt)

# Journal append throughput + latency benchmark
add_executable(bench_journal
    bench_journal.cpp
)

target_include_directories(bench_journal PRIVATE
    ${CMAKE_SOURCE_DIR}/shared_protocol/include
)

target_link_libraries(bench_journal PRIVATE shared_protocol pthread rt)

# Disruptor pipeline latency + throughput benchmark
add_executable(bench_disruptor
    bench_disruptor.cpp
    ${CMAKE_SOURCE_DIR}/matching_engine/src/order_book.cpp
)

target_include_directories(bench_disruptor PRIVATE
    ${CMAKE_SOURCE_DIR}/matching_engine/include
    ${CMAKE_SOURCE_DIR}/shared_protocol/include
)

target_link_libraries(bench_disruptor PRIVATE shared_protocol pthread rt)

# NUMA locality benchmark: local vs remote memory access latency
add_executable(bench_numa_locality
    bench_numa_locality.cpp
)

target_include_directories(bench_numa_locality PRIVATE
    ${CMAKE_SOURCE_DIR}/shared_protocol/include
)

target_link_libraries(bench_numa_locality PRIVATE shared_protocol pthread)

# Event batching benchmark: single vs batched pipeline performance
add_executable(bench_event_batching
    bench_event_batching.cpp
    ${CMAKE_SOURCE_DIR}/matching_engine/src/order_book.cpp
)

target_include_directories(bench_event_batching PRIVATE
    ${CMAKE_SOURCE_DIR}/matching_engine/include
    ${CMAKE_SOURCE_DIR}/shared_protocol/include
)

target_link_libraries(bench_event_batching PRIVATE shared_protocol pthread rt)

# Replay determinism validation benchmark
add_executable(bench_replay_validation
    bench_replay_validation.cpp
    ${CMAKE_SOURCE_DIR}/matching_engine/src/order_book.cpp
)

target_include_directories(bench_replay_validation PRIVATE
    ${CMAKE_SOURCE_DIR}/matching_engine/include
    ${CMAKE_SOURCE_DIR}/shared_protocol/include
)

target_link_libraries(bench_replay_validation PRIVATE shared_protocol pthread rt)

# Shard horizontal scaling benchmark
add_executable(bench_shard_scaling
    bench_shard_scaling.cpp
    ${CMAKE_SOURCE_DIR}/matching_engine/src/order_book.cpp
)

target_include_directories(bench_shard_scaling PRIVATE
    ${CMAKE_SOURCE_DIR}/matching_engine/include
    ${CMAKE_SOURCE_DIR}/shared_protocol/include
)

target_link_libraries(bench_shard_scaling PRIVATE shared_protocol pthread)
