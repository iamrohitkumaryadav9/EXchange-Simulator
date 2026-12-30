# ─── trader_client executable ────────────────────────────────────────────────
add_executable(trader_client
    src/main.cpp
    src/order_generator.cpp
    src/trader_session.cpp
)

target_include_directories(trader_client
    PRIVATE
        ${CMAKE_CURRENT_SOURCE_DIR}/include
)

target_link_libraries(trader_client
    PRIVATE
        shared_protocol
        pthread
)
