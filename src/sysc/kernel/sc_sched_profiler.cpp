/*****************************************************************************
  sc_sched_profiler.cpp -- Env-gated delta-cycle & block-parallelism profiler.
 *****************************************************************************/

#include "sysc/kernel/sc_sched_profiler.h"
#include "sysc/kernel/sc_module.h"
#include "sysc/kernel/sc_object.h"
#include "sysc/kernel/sc_process.h"

#include <algorithm>
#include <cstdlib>
#include <cstring>
#include <iomanip>
#include <iostream>
#include <vector>

namespace sc_core {

namespace {
sc_sched_profiler* g_active_profiler = nullptr;
bool g_atexit_registered = false;

thread_local sc_process_b* tl_active_thread = nullptr;
thread_local std::chrono::steady_clock::time_point tl_active_proc_start;

void flush_active_profiler()
{
    if (g_active_profiler != nullptr) {
        g_active_profiler->report_once();
    }
}
} // namespace

bool sc_sched_profiler::env_enabled()
{
    const char* env = std::getenv("SC_SCHED_PROFILE");
    return env != nullptr && env[0] != '\0' && std::strcmp(env, "0") != 0;
}

sc_sched_profiler::sc_sched_profiler()
    : m_sim_start(clock_t::now())
    , m_phase_start(m_sim_start)
{
    m_cur_delta_blocks.reserve(64);
    g_active_profiler = this;
    if (!g_atexit_registered) {
        std::atexit(flush_active_profiler);
        g_atexit_registered = true;
    }
}

sc_sched_profiler::~sc_sched_profiler()
{
    report_once();
    if (g_active_profiler == this) {
        g_active_profiler = nullptr;
    }
}

const sc_module* sc_sched_profiler::resolve_block(sc_process_b* proc)
{
    auto it = m_proc_to_block.find(proc);
    if (it != m_proc_to_block.end()) {
        return it->second;
    }
    const sc_module* mod = nullptr;
    sc_object* obj = proc ? proc->get_parent_object() : nullptr;
    while (obj != nullptr) {
        if (auto* m = dynamic_cast<sc_module*>(obj)) {
            mod = m;
            break;
        }
        obj = obj->get_parent_object();
    }
    m_proc_to_block.emplace(proc, mod);
    if (mod != nullptr) {
        auto& bs = m_block_stats[mod];
        if (bs.name.empty()) {
            bs.name = mod->name() ? mod->name() : "<unnamed_module>";
        }
    }
    return mod;
}

std::size_t sc_sched_profiler::width_bucket(std::size_t n)
{
    if (n == 0)  return 0;
    if (n == 1)  return 1;
    if (n == 2)  return 2;
    if (n <= 4)  return 3;
    if (n <= 8)  return 4;
    if (n <= 16) return 5;
    if (n <= 32) return 6;
    if (n <= 64) return 7;
    return 8;
}

std::size_t sc_sched_profiler::dur_bucket(uint64_t ns)
{
    if (ns < 1000ULL)       return 0; // <1us
    if (ns < 5000ULL)       return 1; // 1-5us
    if (ns < 20000ULL)      return 2; // 5-20us
    if (ns < 100000ULL)     return 3; // 20-100us
    if (ns < 1000000ULL)    return 4; // 100us-1ms
    return 5;                         // >1ms
}

void sc_sched_profiler::record_wakeup(sc_process_b* proc, uint64_t elapsed_ns, bool is_thread)
{
    std::lock_guard<std::mutex> lock(m_mutex);
    if (is_thread) {
        m_thread_wakeups++;
        m_thread_cpu_ns += elapsed_ns;
        m_cur_delta_threads++;
    } else {
        m_method_wakeups++;
        m_method_cpu_ns += elapsed_ns;
        m_cur_delta_methods++;
    }
    m_wakeup_dur_hist[dur_bucket(elapsed_ns)]++;

    const sc_module* mod = resolve_block(proc);
    if (mod != nullptr) {
        m_cur_delta_blocks.insert(mod);
        auto& bs = m_block_stats[mod];
        bs.wakeups++;
        bs.total_ns += elapsed_ns;
    }
}

void sc_sched_profiler::on_delta_begin()
{
    m_cur_delta_threads = 0;
    m_cur_delta_methods = 0;
    m_cur_delta_blocks.clear();
}

void sc_sched_profiler::on_delta_end(bool empty_eval_phase)
{
    m_total_deltas++;
    if (!empty_eval_phase) {
        m_non_empty_deltas++;
        m_threads_per_delta_hist[width_bucket(static_cast<std::size_t>(m_cur_delta_threads))]++;
        m_blocks_per_delta_hist[width_bucket(m_cur_delta_blocks.size())]++;
    }
}

void sc_sched_profiler::on_eval_begin()
{
    m_phase_start = clock_t::now();
}

void sc_sched_profiler::on_eval_end()
{
    auto now = clock_t::now();
    m_eval_ns += static_cast<uint64_t>(
        std::chrono::duration_cast<std::chrono::nanoseconds>(now - m_phase_start).count());
}

void sc_sched_profiler::on_update_begin()
{
    m_phase_start = clock_t::now();
}

void sc_sched_profiler::on_update_end()
{
    auto now = clock_t::now();
    m_update_ns += static_cast<uint64_t>(
        std::chrono::duration_cast<std::chrono::nanoseconds>(now - m_phase_start).count());
}

void sc_sched_profiler::on_notify_begin(std::size_t delta_events_count)
{
    m_delta_events_triggered += static_cast<uint64_t>(delta_events_count);
    m_phase_start = clock_t::now();
}

void sc_sched_profiler::on_notify_end()
{
    auto now = clock_t::now();
    m_notify_ns += static_cast<uint64_t>(
        std::chrono::duration_cast<std::chrono::nanoseconds>(now - m_phase_start).count());
}

void sc_sched_profiler::on_timestep()
{
    m_timesteps++;
}

void sc_sched_profiler::on_method_begin(sc_process_b*)
{
    tl_active_proc_start = clock_t::now();
}

void sc_sched_profiler::on_method_end(sc_process_b* proc)
{
    auto now = clock_t::now();
    uint64_t ns = static_cast<uint64_t>(
        std::chrono::duration_cast<std::chrono::nanoseconds>(now - tl_active_proc_start).count());
    record_wakeup(proc, ns, /*is_thread=*/false);
}

void sc_sched_profiler::on_thread_switch(sc_process_b* next_thread)
{
    auto now = clock_t::now();
    if (tl_active_thread != nullptr) {
        uint64_t ns = static_cast<uint64_t>(
            std::chrono::duration_cast<std::chrono::nanoseconds>(now - tl_active_proc_start).count());
        record_wakeup(tl_active_thread, ns, /*is_thread=*/true);
    }
    tl_active_thread = next_thread;
    tl_active_proc_start = now;
}

void sc_sched_profiler::report_once()
{
    if (m_reported || (m_total_deltas == 0 && m_thread_wakeups == 0 && m_method_wakeups == 0)) {
        return;
    }
    m_reported = true;

    auto now = clock_t::now();
    double wall_ms = std::chrono::duration<double, std::milli>(now - m_sim_start).count();
    uint64_t total_wakeups = m_thread_wakeups + m_method_wakeups;
    double avg_thread_ns = m_thread_wakeups > 0
        ? static_cast<double>(m_thread_cpu_ns) / static_cast<double>(m_thread_wakeups)
        : 0.0;
    double avg_threads_per_delta = m_non_empty_deltas > 0
        ? static_cast<double>(m_thread_wakeups) / static_cast<double>(m_non_empty_deltas)
        : 0.0;

    static const char* const width_labels[NUM_WIDTH_BUCKETS] = {
        "0", "1", "2", "3-4", "5-8", "9-16", "17-32", "33-64", "65+"
    };
    static const char* const dur_labels[NUM_DUR_BUCKETS] = {
        "<1us", "1-5us", "5-20us", "20-100us", "100us-1ms", ">1ms"
    };

    std::cerr << "\n================ SystemC Scheduler Profile ================\n"
              << std::fixed << std::setprecision(2)
              << "Wall time:          " << wall_ms << " ms\n"
              << "Deltas (non-empty): " << m_non_empty_deltas << " / " << m_total_deltas
              << "  |  Timesteps: " << m_timesteps << "\n"
              << "Wakeups:            SC_THREAD=" << m_thread_wakeups
              << "  SC_METHOD=" << m_method_wakeups
              << "  |  Delta events: " << m_delta_events_triggered << "\n"
              << "Avg SC_THREAD/delta:" << avg_threads_per_delta
              << "  |  Avg SC_THREAD wakeup: " << (avg_thread_ns / 1000.0) << " us\n"
              << "Phase time (ms):    eval=" << (m_eval_ns / 1e6)
              << "  update=" << (m_update_ns / 1e6)
              << "  notify=" << (m_notify_ns / 1e6) << "\n"
              << "Distinct leaf blocks per non-empty delta:\n  ";
    for (std::size_t i = 0; i < NUM_WIDTH_BUCKETS; ++i) {
        if (m_blocks_per_delta_hist[i] > 0) {
            std::cerr << "[" << width_labels[i] << "]=" << m_blocks_per_delta_hist[i] << "  ";
        }
    }
    std::cerr << "\nSC_THREAD wakeups per non-empty delta:\n  ";
    for (std::size_t i = 0; i < NUM_WIDTH_BUCKETS; ++i) {
        if (m_threads_per_delta_hist[i] > 0) {
            std::cerr << "[" << width_labels[i] << "]=" << m_threads_per_delta_hist[i] << "  ";
        }
    }
    std::cerr << "\nWakeup duration histogram:\n  ";
    for (std::size_t i = 0; i < NUM_DUR_BUCKETS; ++i) {
        if (m_wakeup_dur_hist[i] > 0) {
            std::cerr << "[" << dur_labels[i] << "]=" << m_wakeup_dur_hist[i] << "  ";
        }
    }
    std::cerr << "\n";

    if (!m_block_stats.empty()) {
        std::vector<const block_stats*> sorted;
        sorted.reserve(m_block_stats.size());
        for (const auto& kv : m_block_stats) {
            sorted.push_back(&kv.second);
        }
        std::sort(sorted.begin(), sorted.end(), [](const block_stats* a, const block_stats* b) {
            return a->total_ns > b->total_ns;
        });
        std::size_t limit = std::min<std::size_t>(sorted.size(), 15);
        std::cerr << "Top " << limit << " leaf blocks (of " << sorted.size()
                  << " active) by CPU time:\n";
        for (std::size_t i = 0; i < limit; ++i) {
            const auto* bs = sorted[i];
            double ms = bs->total_ns / 1e6;
            double avg_us = bs->wakeups > 0
                ? (static_cast<double>(bs->total_ns) / static_cast<double>(bs->wakeups)) / 1000.0
                : 0.0;
            std::cerr << "  " << std::setw(2) << (i + 1) << ". "
                      << std::setw(8) << ms << " ms  "
                      << std::setw(9) << bs->wakeups << " wakeups  "
                      << std::setw(7) << avg_us << " us/wakeup  "
                      << bs->name << "\n";
        }
    }
    (void)total_wakeups;
    std::cerr << "===========================================================\n";
}

} // namespace sc_core
