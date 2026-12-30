find_package(GTest QUIET)
if(NOT GTest_FOUND)
    include(FetchContent)
    FetchContent_Declare(googletest
        URL https://github.com/google/googletest/archive/refs/tags/v1.15.2.tar.gz
        DOWNLOAD_EXTRACT_TIMESTAMP ON)
    set(INSTALL_GTEST OFF CACHE BOOL "" FORCE)
    set(BUILD_GMOCK OFF CACHE BOOL "" FORCE)
    FetchContent_MakeAvailable(googletest)
endif()
include(GoogleTest)

# GoogleTest checks do not depend on NDEBUG, so they also work in Release.
function(exsim_test name)
    add_executable(${name} ${ARGN})
    target_link_libraries(${name} PRIVATE exsim GTest::gtest_main)
    gtest_discover_tests(${name} DISCOVERY_TIMEOUT 60 PROPERTIES TIMEOUT 300)
endfunction()

exsim_test(test_core
    core/test_level_bitmap.cpp core/test_exchange_rules.cpp core/test_differential.cpp)
exsim_test(test_journal journal/test_journal.cpp)
exsim_test(test_ipc ipc/test_ipc.cpp)
exsim_test(test_feed marketdata/test_feed.cpp)

find_package(Python3 COMPONENTS Interpreter)
if(Python3_FOUND)
    add_test(NAME end_to_end
        COMMAND ${Python3_EXECUTABLE} ${CMAKE_CURRENT_SOURCE_DIR}/e2e/test_exchange.py
                ${CMAKE_BINARY_DIR})
    set_tests_properties(end_to_end PROPERTIES TIMEOUT 600)
    if(EXSIM_SANITIZE)
        set_tests_properties(end_to_end PROPERTIES ENVIRONMENT "EXSIM_SLOW=4")
    endif()
else()
    message(WARNING "Python 3 not found: the end-to-end tests are skipped")
endif()
