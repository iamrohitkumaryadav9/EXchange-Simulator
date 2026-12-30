# ─── market_data_publisher executable ────────────────────────────────────────
add_executable(market_data_publisher
    src/main.cpp
    src/publisher.cpp
)

target_include_directories(market_data_publisher
    PRIVATE
        ${CMAKE_CURRENT_SOURCE_DIR}/include
)

target_link_libraries(market_data_publisher
    PRIVATE
        shared_protocol
        pthread
        rt
)
