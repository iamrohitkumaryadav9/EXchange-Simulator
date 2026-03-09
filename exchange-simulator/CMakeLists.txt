cmake_minimum_required(VERSION 3.16)
project(exchange_simulator)

set(CMAKE_CXX_STANDARD 20)

add_subdirectory(matching_engine)
add_subdirectory(order_gateway)
add_subdirectory(market_data_publisher)
add_subdirectory(trader_client)