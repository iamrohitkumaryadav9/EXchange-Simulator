foreach(name bench_book bench_journal bench_queue)
    add_executable(${name} ${name}.cpp)
    target_link_libraries(${name} PRIVATE exsim)
endforeach()
