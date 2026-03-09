# ─── matching_engine executable ──────────────────────────────────────────────
add_executable(matching_engine
    src/main.cpp
    src/matching_engine.cpp
    src/order_book.cpp
)

target_include_directories(matching_engine
    PRIVATE
        ${CMAKE_CURRENT_SOURCE_DIR}/include
)

target_link_libraries(matching_engine
    PRIVATE
        shared_protocol
        pthread
)
