add_executable(a2c_block_bench mt_sched/a2c_block_bench.cpp)
target_link_libraries(a2c_block_bench PRIVATE SystemC::systemc)
