# ─── matching_engine executable (sharded) ────────────────────────────────────
add_executable(matching_engine
    src/main.cpp
    src/matching_engine.cpp
    src/matching_engine_shard.cpp
    src/shard_manager.cpp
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
        rt
)
