# ─── Tests ───────────────────────────────────────────────────────────────────
# The tests use assert(). Release defines NDEBUG, which would compile every check
# out, so undefine it for this directory.
add_compile_options(-UNDEBUG)

# ─── Unit test for SPSC queue ────────────────────────────────────────────────
add_executable(test_spsc_queue
    unit/test_spsc_queue.cpp
)
target_link_libraries(test_spsc_queue PRIVATE shared_protocol pthread)
add_test(NAME test_spsc_queue COMMAND test_spsc_queue)

# ─── Unit test for message serialization ─────────────────────────────────────
add_executable(test_messages
    unit/test_messages.cpp
)
target_link_libraries(test_messages PRIVATE shared_protocol)
add_test(NAME test_messages COMMAND test_messages)

# ─── Unit test for order book ────────────────────────────────────────────────
add_executable(test_order_book
    unit/test_order_book.cpp
)
target_include_directories(test_order_book PRIVATE
    ${CMAKE_SOURCE_DIR}/matching_engine/include
)
target_sources(test_order_book PRIVATE
    ${CMAKE_SOURCE_DIR}/matching_engine/src/order_book.cpp
)
target_link_libraries(test_order_book PRIVATE shared_protocol)
add_test(NAME test_order_book COMMAND test_order_book)

# ─── Unit test for symbol router ─────────────────────────────────────────────
add_executable(test_symbol_router
    unit/test_symbol_router.cpp
)
target_link_libraries(test_symbol_router PRIVATE shared_protocol)
add_test(NAME test_symbol_router COMMAND test_symbol_router)

# ─── Integration test for shard matching ─────────────────────────────────────
add_executable(test_shard_integration
    unit/test_shard_integration.cpp
    ${CMAKE_SOURCE_DIR}/matching_engine/src/matching_engine_shard.cpp
    ${CMAKE_SOURCE_DIR}/matching_engine/src/order_book.cpp
)
target_include_directories(test_shard_integration PRIVATE
    ${CMAKE_SOURCE_DIR}/matching_engine/include
)
target_link_libraries(test_shard_integration PRIVATE shared_protocol pthread rt)
add_test(NAME test_shard_integration COMMAND test_shard_integration)

# ─── Unit test for write-ahead journal ───────────────────────────────────────
add_executable(test_journal
    unit/test_journal.cpp
)
target_link_libraries(test_journal PRIVATE shared_protocol pthread rt)
add_test(NAME test_journal COMMAND test_journal)

# ─── Unit test for risk engine ───────────────────────────────────────────────
add_executable(test_risk_engine
    unit/test_risk_engine.cpp
)
target_include_directories(test_risk_engine PRIVATE
    ${CMAKE_SOURCE_DIR}/matching_engine/include
)
target_link_libraries(test_risk_engine PRIVATE shared_protocol pthread)
add_test(NAME test_risk_engine COMMAND test_risk_engine)

# ─── Unit test for kernel bypass ─────────────────────────────────────────────
add_executable(test_kernel_bypass
    unit/test_kernel_bypass.cpp
)
target_link_libraries(test_kernel_bypass PRIVATE shared_protocol pthread)
add_test(NAME test_kernel_bypass COMMAND test_kernel_bypass)

# ─── Unit test for event ring buffer & sequence barriers ─────────────────────
add_executable(test_event_ring_buffer
    unit/test_event_ring_buffer.cpp
)
target_include_directories(test_event_ring_buffer PRIVATE
    ${CMAKE_SOURCE_DIR}/matching_engine/include
)
target_link_libraries(test_event_ring_buffer PRIVATE shared_protocol pthread)
add_test(NAME test_event_ring_buffer COMMAND test_event_ring_buffer)

# ─── Integration test for disruptor pipeline ─────────────────────────────────
add_executable(test_disruptor_pipeline
    unit/test_disruptor_pipeline.cpp
    ${CMAKE_SOURCE_DIR}/matching_engine/src/order_book.cpp
)
target_include_directories(test_disruptor_pipeline PRIVATE
    ${CMAKE_SOURCE_DIR}/matching_engine/include
)
target_link_libraries(test_disruptor_pipeline PRIVATE shared_protocol pthread rt)
add_test(NAME test_disruptor_pipeline COMMAND test_disruptor_pipeline)

# ─── New core ────────────────────────────────────────────────────────────────
find_package(GTest QUIET)
if(NOT GTest_FOUND)
    include(FetchContent)
    FetchContent_Declare(googletest
        URL https://github.com/google/googletest/archive/refs/tags/v1.15.2.tar.gz)
    set(INSTALL_GTEST OFF CACHE BOOL "" FORCE)
    FetchContent_MakeAvailable(googletest)
endif()
include(GoogleTest)
add_executable(test_core core/test_level_bitmap.cpp core/test_exchange_rules.cpp core/test_differential.cpp)
target_include_directories(test_core PRIVATE ${CMAKE_SOURCE_DIR}/src core)
target_link_libraries(test_core PRIVATE GTest::gtest_main)
gtest_discover_tests(test_core)
