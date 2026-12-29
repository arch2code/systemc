/*****************************************************************************
  sc_sched_profiler.h -- Env-gated delta-cycle & block-parallelism profiler.
                         Enable at runtime with SC_SCHED_PROFILE=1.
                         DO NOT EXPORT THIS INCLUDE FILE.
 *****************************************************************************/

#ifndef SC_SCHED_PROFILER_H
#define SC_SCHED_PROFILER_H

#include <chrono>
#include <cstddef>
#include <cstdint>
#include <string>
#include <unordered_map>
#include <unordered_set>

namespace sc_core {

class sc_module;
class sc_process_b;

class sc_sched_profiler
{
public:
    static bool env_enabled();

    sc_sched_profiler();
    ~sc_sched_profiler();

    void on_delta_begin();
    void on_delta_end(bool empty_eval_phase);

    void on_eval_begin();
    void on_eval_end();

    void on_update_begin();
    void on_update_end();

    void on_notify_begin(std::size_t delta_events_count);
    void on_notify_end();

    void on_timestep();

    void on_method_begin(sc_process_b* proc);
    void on_method_end(sc_process_b* proc);

    // Called when switching into a runnable thread (non-null) or back to main (null).
    void on_thread_switch(sc_process_b* next_thread);

    void report_once();

private:
    using clock_t = std::chrono::steady_clock;
    using time_point_t = clock_t::time_point;

    struct block_stats {
        std::string name;
        uint64_t    wakeups = 0;
        uint64_t    total_ns = 0;
    };

    const sc_module* resolve_block(sc_process_b* proc);
    void record_wakeup(sc_process_b* proc, uint64_t elapsed_ns, bool is_thread);
    static std::size_t width_bucket(std::size_t n);
    static std::size_t dur_bucket(uint64_t ns);

    time_point_t m_sim_start;
    time_point_t m_phase_start;
    time_point_t m_active_proc_start;
    sc_process_b* m_active_thread = nullptr;
    bool m_reported = false;

    uint64_t m_total_deltas = 0;
    uint64_t m_non_empty_deltas = 0;
    uint64_t m_timesteps = 0;
    uint64_t m_method_wakeups = 0;
    uint64_t m_thread_wakeups = 0;
    uint64_t m_delta_events_triggered = 0;

    uint64_t m_eval_ns = 0;
    uint64_t m_update_ns = 0;
    uint64_t m_notify_ns = 0;
    uint64_t m_thread_cpu_ns = 0;
    uint64_t m_method_cpu_ns = 0;

    // Current delta accumulators
    uint64_t m_cur_delta_threads = 0;
    uint64_t m_cur_delta_methods = 0;
    std::unordered_set<const sc_module*> m_cur_delta_blocks;

    // Histograms:
    // Width buckets: 0, 1, 2, 3-4, 5-8, 9-16, 17-32, 33-64, 65+
    static constexpr std::size_t NUM_WIDTH_BUCKETS = 9;
    uint64_t m_threads_per_delta_hist[NUM_WIDTH_BUCKETS] = {};
    uint64_t m_blocks_per_delta_hist[NUM_WIDTH_BUCKETS]  = {};

    // Wakeup duration buckets: <1us, 1-5us, 5-20us, 20-100us, 100us-1ms, >1ms
    static constexpr std::size_t NUM_DUR_BUCKETS = 6;
    uint64_t m_wakeup_dur_hist[NUM_DUR_BUCKETS] = {};

    std::unordered_map<sc_process_b*, const sc_module*> m_proc_to_block;
    std::unordered_map<const sc_module*, block_stats>   m_block_stats;
};

} // namespace sc_core

#endif // SC_SCHED_PROFILER_H
