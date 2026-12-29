add_executable(a2c_block_bench blood_sched/a2c_block_bench.cpp)
target_link_libraries(a2c_block_bench PRIVATE SystemC::systemc)
