# ─── order_gateway executable ────────────────────────────────────────────────
add_executable(order_gateway
    src/main.cpp
    src/gateway.cpp
)

target_include_directories(order_gateway
    PRIVATE
        ${CMAKE_CURRENT_SOURCE_DIR}/include
)

target_link_libraries(order_gateway
    PRIVATE
        shared_protocol
        pthread
        rt
)
