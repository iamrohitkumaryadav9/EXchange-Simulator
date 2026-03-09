# ─── Tests ───────────────────────────────────────────────────────────────────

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
