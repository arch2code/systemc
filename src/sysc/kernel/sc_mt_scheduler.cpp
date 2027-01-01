/*****************************************************************************
  sc_mt_scheduler.cpp -- Pure-C++ high-performance 1T and multithreaded
                         scheduler for SystemC 3.0.3.
 *****************************************************************************/

#include "sysc/kernel/sc_mt_scheduler.h"

#ifdef SC_ENABLE_MT_SCHED

#include "sysc/communication/sc_prim_channel.h"
#include "sysc/kernel/sc_event.h"
#include "sysc/kernel/sc_kernel_ids.h"
#include "sysc/kernel/sc_method_process.h"
#include "sysc/kernel/sc_module.h"
#include "sysc/kernel/sc_object.h"
#include "sysc/kernel/sc_process.h"
#include "sysc/kernel/sc_sched_profiler.h"
#include "sysc/kernel/sc_simcontext.h"
#include "sysc/kernel/sc_simcontext_int.h"
#include "sysc/kernel/sc_stage_callback_registry.h"
#include "sysc/kernel/sc_thread_process.h"
#include "sysc/kernel/sc_time.h"
#include "sysc/utils/sc_report.h"

#include <algorithm>
#include <cstdio>
#include <cstdlib>
#include <cstring>
#include <limits>
#include <string>
#include <thread>

namespace sc_core {

SC_FAST_TLS sc_simcontext*          tl_sched_fast_delta_simc     = nullptr;
SC_FAST_TLS std::vector<sc_event*>* tl_sched_fast_delta_vec      = nullptr;
SC_FAST_TLS sc_simcontext*          tl_sched_fast_notify_simc    = nullptr;
SC_FAST_TLS std::vector<uint64_t>*  tl_sched_fast_notify_threads = nullptr;
SC_FAST_TLS std::vector<uint64_t>*  tl_sched_fast_notify_methods = nullptr;

namespace {

// Non-null sentinel written to sc_process_b::m_runnable_p while queued
// so existing O(1) is_runnable() / next_runnable() != nullptr checks stay valid.
inline sc_method_handle queued_method_sentinel() noexcept
{
    return reinterpret_cast<sc_method_handle>(static_cast<uintptr_t>(1));
}

inline sc_thread_handle queued_thread_sentinel() noexcept
{
    return reinterpret_cast<sc_thread_handle>(static_cast<uintptr_t>(1));
}

// Primary SC_MT_* env vars with backward-compatible SC_BLOOD_* fallbacks.
inline const char* getenv_sched(const char* primary, const char* legacy) noexcept
{
    const char* v = std::getenv(primary);
    if (v != nullptr && v[0] != '\0') {
        return v;
    }
    v = std::getenv(legacy);
    return (v != nullptr && v[0] != '\0') ? v : nullptr;
}

uint32_t parse_sched_mode() noexcept
{
    const char* env = getenv_sched("SC_MT_MODE", "SC_BLOOD_MODE");
    if (!env) {
        return 1u; // MODE_BLOCK default
    }
    if (std::strcmp(env, "serial") == 0) {
        return 0u;
    }
    if (std::strcmp(env, "parallel") == 0) {
        return 2u;
    }
    if (std::strcmp(env, "async") == 0) {
        return 3u; // MODE_ASYNC (timestep-synchronized pinned workers)
    }
    if (std::strcmp(env, "quantum") == 0) {
        return 4u; // MODE_QUANTUM (quantum-decoupled subsystem MT)
    }
    return 1u; // MODE_BLOCK
}

uint64_t parse_quantum_ns() noexcept
{
    const char* env = getenv_sched("SC_MT_QUANTUM_NS", "SC_BLOOD_QUANTUM_NS");
    if (!env) {
        return 2000u; // 2 us default sliding quantum window
    }
    long long v = std::atoll(env);
    return (v >= 0) ? static_cast<uint64_t>(v) : 2000u;
}

uint32_t parse_partition_mode() noexcept
{
    const char* env = getenv_sched("SC_MT_PARTITION", "SC_BLOOD_PARTITION");
    if (!env || std::strcmp(env, "subsys") == 0) {
        return 0u; // hierarchical subsystem-grouped LPT default
    }
    if (std::strcmp(env, "chunk") == 0) {
        return 1u;
    }
    if (std::strcmp(env, "stripe") == 0) {
        return 2u;
    }
    return 0u;
}

uint32_t parse_sched_threads(uint32_t mode) noexcept
{
    if (mode == 0u) {
        return 1u;
    }
    const char* env = getenv_sched("SC_MT_THREADS", "SC_BLOOD_THREADS");
    if (env) {
        if (std::strcmp(env, "auto") == 0) {
            unsigned int hw = std::thread::hardware_concurrency();
            return hw > 8u ? 8u : (hw > 0u ? hw : 1u);
        }
        long val = std::strtol(env, nullptr, 10);
        if (val >= 1 && val <= 64) {
            return static_cast<uint32_t>(val);
        }
    }
    return 1u;
}

bool parse_stats_enabled() noexcept
{
    const char* st = getenv_sched("SC_MT_STATS", "SC_BLOOD_ASYNC_STATS");
    return (st != nullptr && st[0] != '0');
}

// Return codes and status bitflags matching IEEE 1666 crunch / step_1t protocol
constexpr int32_t CB_OK                    = 0;
constexpr int32_t CB_ABORT                 = 1;
constexpr int32_t CB_STOP_IMMEDIATE        = 2;
constexpr int32_t STEP_SKIPPED             = 3;
constexpr int32_t STEP_FUSED_DELTA_DONE    = 4;
constexpr int32_t STEP_FUSED_STOP_OR_PAUSE = 5;
constexpr int32_t STEP_FUSED_NEED_CRUNCH   = 6;
constexpr int32_t STEP_CONTINUE_EMPTY_EVAL = 7;
constexpr int32_t STEP_CHAIN_HAS_METHODS   = 8;

constexpr int32_t STATUS_ERROR             = 1;
constexpr int32_t STATUS_STOP_IMMEDIATE    = 2;
constexpr int32_t STATUS_FORCED_STOP       = 4;
constexpr int32_t STATUS_PAUSED            = 8;
constexpr int32_t STATUS_HAS_MORE          = 16;

constexpr uint32_t HOOK_DELTA_BEGIN        = 0u;
constexpr uint32_t HOOK_EVAL_END           = 1u;
constexpr uint32_t HOOK_NOTIFY_BEGIN       = 2u;
constexpr uint32_t HOOK_DELTA_END          = 3u;
constexpr uint32_t HOOK_CHECK_STATUS       = 4u;

constexpr int BUFFERED_DELTA_INDEX         = -2;
constexpr uint64_t MT_WORKER_SPIN_ITERS    = 65536u;

// Per-OS-thread worker slot binding for zero-lock delta/timed event batching
static SC_FAST_TLS sc_mt_scheduler* tl_sched     = nullptr;
static SC_FAST_TLS int32_t          tl_worker_id = -1;

struct conditional_lock
{
    sc_host_mutex* m;
    explicit conditional_lock(sc_host_mutex& mtx, bool need)
        : m(need ? &mtx : nullptr)
    {
        if (m) m->lock();
    }
    ~conditional_lock()
    {
        if (m) m->unlock();
    }
};

static inline void cpu_pause() noexcept
{
#if defined(__x86_64__) || defined(_M_X64)
    __builtin_ia32_pause();
#elif defined(__aarch64__)
    asm volatile("yield" ::: "memory");
#endif
}

static inline void spin_acquire(std::atomic_flag& f) noexcept
{
    while (f.test_and_set(std::memory_order_acquire)) {
        cpu_pause();
    }
}

static inline void spin_release(std::atomic_flag& f) noexcept
{
    f.clear(std::memory_order_release);
}

static inline bool deque_remove_u64(std::deque<uint64_t>& d, uint64_t target) noexcept
{
    for (auto it = d.begin(); it != d.end(); ++it) {
        if (*it == target) {
            d.erase(it);
            return true;
        }
    }
    return false;
}

} // namespace

// ----------------------------------------------------------------------------
// Inline Hole-Sifting Binary Min-Heap (16-byte entries: 4 per cache line)
// ----------------------------------------------------------------------------

inline void sc_mt_scheduler::heap_push(std::vector<timed_entry>& heap, timed_entry entry) noexcept
{
    std::size_t idx = heap.size();
    heap.push_back(entry);
    if (idx == 0u) {
        return;
    }
    timed_entry* data = heap.data();
    std::size_t cur = idx;
    while (cur > 0u) {
        const std::size_t parent = (cur - 1u) >> 1u;
        const timed_entry pe = data[parent];
        if (entry.time < pe.time) {
            data[cur] = pe;
            cur = parent;
        } else {
            break;
        }
    }
    if (cur != idx) {
        data[cur] = entry;
    }
}

inline sc_mt_scheduler::timed_entry sc_mt_scheduler::heap_pop(std::vector<timed_entry>& heap) noexcept
{
    const std::size_t n = heap.size();
    timed_entry* data = heap.data();
    const timed_entry top = data[0];
    const timed_entry last = data[n - 1u];
    heap.pop_back();
    const std::size_t new_len = n - 1u;
    if (new_len > 0u) {
        std::size_t cur = 0u;
        const std::size_t half = new_len >> 1u;
        while (cur < half) {
            const std::size_t left = (cur << 1u) + 1u;
            const std::size_t right = left + 1u;
            std::size_t child = left;
            timed_entry ce = data[left];
            if (right < new_len && data[right].time < ce.time) {
                child = right;
                ce = data[right];
            }
            if (ce.time < last.time) {
                data[cur] = ce;
                cur = child;
            } else {
                break;
            }
        }
        data[cur] = last;
    }
    return top;
}

// ----------------------------------------------------------------------------
// Lifecycle
// ----------------------------------------------------------------------------

sc_mt_scheduler::sc_mt_scheduler(sc_simcontext* simc)
    : m_simc(simc)
    , m_mode(parse_sched_mode())
    , m_num_threads(parse_sched_threads(m_mode))
    , m_suspended(false)
    , m_in_parallel_wave(false)
    , m_worker_batches(1)
    , m_batching_notify_pushes(false)
    , m_saw_slow_push(false)
    , m_pending_timestep_et(nullptr)
    , m_has_cross_cancels(false)
    , m_has_destroyed_imm(false)
    , m_partition_mode(parse_partition_mode())
    , m_quantum_ns(parse_quantum_ns())
{
    m_threads_push_fast.reserve(128);
    m_delta_events.reserve(128);
    m_delta_events_scratch.reserve(128);
    m_timed_heap.reserve(128);
    m_worker_batches[0].delta_evs.reserve(128);
    m_worker_batches[0].timed_entries.reserve(64);
    m_notify_thread_ptrs.reserve(128);
    m_notify_thread_islands.reserve(128);
    m_notify_method_ptrs.reserve(64);
    m_eval_threads_scratch.reserve(128);
    m_xfer_threads.reserve(128);
    m_step_cur_methods.reserve(64);
    m_step_imm_methods.reserve(64);
    m_step_imm_threads.reserve(64);
    m_timed_ets_scratch.reserve(64);
#if !defined(_WIN32)
    // Backward-compatibility bridge for channel libraries (e.g. arch2code a2cMtSync.h)
    // that probe SC_BLOOD_THREADS when launched with pure-C++ SC_MT_THREADS.
    if (m_num_threads > 1u && std::getenv("SC_BLOOD_THREADS") == nullptr) {
        std::string nstr = std::to_string(m_num_threads);
        ::setenv("SC_BLOOD_THREADS", nstr.c_str(), 0);
    }
#endif
}

sc_mt_scheduler::~sc_mt_scheduler()
{
    shutdown_async_pool();
    shutdown_worker_pool();
    for (const auto& te : m_timed_heap) {
        delete te.et;
    }
    m_timed_heap.clear();
    for (auto& wb : m_worker_batches) {
        for (const auto& te : wb.timed_entries) {
            delete te.et;
        }
        wb.timed_entries.clear();
    }
}

// ----------------------------------------------------------------------------
// Internal Runnable Queue Helpers
// ----------------------------------------------------------------------------

inline void sc_mt_scheduler::toggle_methods_locked() noexcept
{
    while (!m_methods_push.empty()) {
        m_methods_pop.push_back(m_methods_push.front());
        m_methods_push.pop_front();
    }
}

inline void sc_mt_scheduler::flush_fast_threads_locked() noexcept
{
    if (!m_threads_push_fast.empty()) {
        for (uint64_t p : m_threads_push_fast) {
            m_threads_push.push_back(queued_thread{p, 0u});
        }
        m_threads_push_fast.clear();
    }
}

inline void sc_mt_scheduler::toggle_threads_locked() noexcept
{
    while (!m_threads_push.empty()) {
        m_threads_pop.push_back(m_threads_push.front());
        m_threads_push.pop_front();
    }
    if (!m_threads_push_fast.empty()) {
        for (uint64_t p : m_threads_push_fast) {
            m_threads_pop.push_back(queued_thread{p, 0u});
        }
        m_threads_push_fast.clear();
    }
}

inline bool sc_mt_scheduler::core_runnable_empty_locked() const noexcept
{
    return m_methods_pop.empty() && m_methods_push.empty() &&
           m_threads_pop.empty() && m_threads_push.empty() &&
           m_threads_push_fast.empty();
}

// ----------------------------------------------------------------------------
// In-Coroutine Delta Chaining & Fused 1T Step (Zero FFI!)
// ----------------------------------------------------------------------------

bool sc_mt_scheduler::try_chain_next_delta_in_cor(
    std::vector<uint64_t>& out_threads, int32_t& exit_rc) noexcept
{
    if (SC_UNLIKELY_(m_saw_slow_push ||
                     m_has_cross_cancels.load(std::memory_order_relaxed))) {
        exit_rc = 0;
        return false;
    }

    // Empty Update Phase -> Notify Phase (exact IEEE 1666)
    m_simc->m_change_stamp++;
    m_simc->m_execution_phase = sc_simcontext::phase_notify;
    m_simc->m_delta_count++;

    auto& wb = m_worker_batches[0];
    if (wb.delta_evs.empty()) {
        exit_rc = STEP_FUSED_DELTA_DONE;
        return false;
    }

    // Clear curr_proc so trigger_waiters() never skips the thread that just yielded
    sc_tl_curr_proc_info.process_handle = nullptr;
    sc_tl_curr_proc_info.kind = SC_NO_PROC_;
    sc_tl_current_writer = nullptr;

    m_batching_notify_pushes = true;
    tl_sched_fast_notify_simc = m_simc;
    tl_sched_fast_notify_threads = &m_notify_thread_ptrs;
    tl_sched_fast_notify_methods = &m_notify_method_ptrs;
    try {
        sc_event** local_evs = wb.delta_evs.data();
        const std::size_t ln = wb.delta_evs.size();
        const bool had_cancel = wb.had_cancel;
        wb.had_cancel = false;
        if (SC_LIKELY_(!had_cancel)) {
            for (std::size_t i = ln; i > 0; --i) {
                local_evs[i - 1]->trigger();
            }
        } else {
            for (std::size_t i = ln; i > 0; --i) {
                sc_event* e = local_evs[i - 1];
                if (e != nullptr && e->m_notify_type == sc_event::DELTA &&
                    e->m_delta_event_index == BUFFERED_DELTA_INDEX) {
                    e->trigger();
                }
            }
        }
        wb.delta_evs.clear();
    } catch (...) {
        tl_sched_fast_notify_simc = nullptr;
        tl_sched_fast_notify_threads = nullptr;
        flush_notify_pushes();
        m_simc->set_error(sc_handle_exception());
        exit_rc = CB_ABORT;
        return false;
    }
    tl_sched_fast_notify_simc = nullptr;
    m_batching_notify_pushes = false;

    const std::size_t nt = m_notify_thread_ptrs.size();
    const std::size_t nm = m_notify_method_ptrs.size();

    if (SC_UNLIKELY_(m_simc->m_paused.load(std::memory_order_relaxed) ||
                     m_simc->m_forced_stop.load(std::memory_order_relaxed))) {
        flush_notify_pushes();
        exit_rc = STEP_FUSED_STOP_OR_PAUSE;
        return false;
    }
    if (SC_UNLIKELY_(m_saw_slow_push)) {
        flush_notify_pushes();
        exit_rc = STEP_FUSED_NEED_CRUNCH;
        return false;
    }
    if (SC_UNLIKELY_(nm > 0u)) {
        m_step_cur_methods.swap(m_notify_method_ptrs);
        m_notify_method_ptrs.clear();
        m_xfer_threads.swap(m_notify_thread_ptrs);
        m_notify_thread_ptrs.clear();
        exit_rc = STEP_CHAIN_HAS_METHODS;
        return false;
    }
    if (nt == 0u) {
        exit_rc = STEP_FUSED_DELTA_DONE;
        return false;
    }

    out_threads.swap(m_notify_thread_ptrs);
    m_notify_thread_ptrs.clear();
    m_simc->m_execution_phase = sc_simcontext::phase_evaluate;
    exit_rc = CB_OK;
    return true;
}

int32_t sc_mt_scheduler::step_1t(
    const uint64_t* cur_procs, std::size_t cur_len, bool can_fuse) noexcept
{
    sc_simcontext* simc = m_simc;
    uint64_t deltas_done = 0;
    uint64_t wakeups_done = 0;

    const bool can_chain = (can_fuse &&
                            !simc->m_something_to_trace &&
                            !simc->m_stage_cb_registry->has_update_callbacks() &&
                            simc->sched_profiler() == nullptr);

    m_step_imm_methods.clear();
    m_step_imm_threads.clear();

    auto flush_step_1t_queues = [&]() noexcept {
        m_in_step_1t_eval = false;
        if (!m_step_cur_methods.empty()) {
            for (uint64_t mp : m_step_cur_methods) {
                if (mp != 0u) {
                    m_methods_push.push_back(mp);
                }
            }
            m_step_cur_methods.clear();
        }
        if (!m_step_imm_methods.empty()) {
            for (uint64_t mp : m_step_imm_methods) {
                if (mp != 0u) {
                    m_methods_push.push_back(mp);
                }
            }
            m_step_imm_methods.clear();
        }
        if (!m_step_imm_threads.empty()) {
            if (m_threads_push.empty()) {
                for (uint64_t tp : m_step_imm_threads) {
                    if (tp != 0u) {
                        m_threads_push_fast.push_back(tp);
                    }
                }
            } else {
                flush_fast_threads_locked();
                for (uint64_t tp : m_step_imm_threads) {
                    if (tp != 0u) {
                        m_threads_push.push_back(queued_thread{tp, 0u});
                    }
                }
            }
            m_step_imm_threads.clear();
        }
    };

    tl_sched = this;
    tl_worker_id = 0;
    tl_sched_fast_delta_simc = simc;
    tl_sched_fast_delta_vec = &m_worker_batches[0].delta_evs;
    tl_sched_fast_notify_threads = &m_notify_thread_ptrs;
    tl_sched_fast_notify_methods = &m_notify_method_ptrs;
    const bool has_prof = (simc->sched_profiler() != nullptr);

    while (true) {
        simc->m_execution_phase = sc_simcontext::phase_evaluate;
        m_saw_slow_push = false;
        m_in_step_1t_eval = true;

        bool ran_any = false;
        int32_t chained_exit_rc = 0;

        // 1. EVALUATION PHASE (handles BOTH SC_METHODs and SC_THREADs + immediate notifies)
        while (true) {
            // 1a. Execute pending SC_METHODs (draining immediate-notified methods first)
            if (!m_step_cur_methods.empty()) {
                while (!m_step_cur_methods.empty()) {
                    const std::size_t nm_run = m_step_cur_methods.size();
                    for (std::size_t i = 0; i < nm_run; ++i) {
                        uint64_t mp = m_step_cur_methods[i];
                        if (SC_UNLIKELY_(mp == 0u)) {
                            continue;
                        }
                        m_step_cur_methods[i] = 0u;
                        auto* mh = reinterpret_cast<sc_method_handle>(static_cast<uintptr_t>(mp));
                        ran_any = true;
                        wakeups_done++;
                        mh->set_next_runnable(nullptr);
                        simc->set_curr_proc(static_cast<sc_process_b*>(mh));
                        if (SC_UNLIKELY_(has_prof)) simc->sched_profiler()->on_method_begin(mh);
                        bool ok = mh->run_process();
                        if (SC_UNLIKELY_(has_prof)) simc->sched_profiler()->on_method_end(mh);
                        if (SC_UNLIKELY_(!ok)) {
                            simc->reset_curr_proc();
                            m_in_step_1t_eval = false;
                            m_step_cur_methods.clear();
                            m_step_imm_methods.clear();
                            m_step_imm_threads.clear();
                            tl_sched_fast_delta_simc = nullptr;
                            tl_sched_fast_delta_vec = nullptr;
                            tl_sched = nullptr;
                            tl_worker_id = -1;
                            flush_worker_batches();
                            return CB_ABORT;
                        }
                        if (SC_UNLIKELY_(simc->m_forced_stop.load(std::memory_order_relaxed) &&
                                         sc_get_stop_mode() == SC_STOP_IMMEDIATE)) {
                            simc->reset_curr_proc();
                            m_in_step_1t_eval = false;
                            m_step_cur_methods.clear();
                            m_step_imm_methods.clear();
                            m_step_imm_threads.clear();
                            tl_sched_fast_delta_simc = nullptr;
                            tl_sched_fast_delta_vec = nullptr;
                            tl_sched = nullptr;
                            tl_worker_id = -1;
                            m_stat_delta_cycles += deltas_done;
                            m_stat_thread_wakeups += wakeups_done;
                            return CB_STOP_IMMEDIATE;
                        }
                    }
                    m_step_cur_methods.clear();
                    if (!m_step_imm_methods.empty()) {
                        m_step_cur_methods.swap(m_step_imm_methods);
                    }
                }
                simc->reset_curr_proc();
            }

            // Append any immediate threads woken by SC_METHODs to this wave's thread queue
            if (!m_step_imm_threads.empty()) {
                if (cur_len == 0u) {
                    m_xfer_threads.swap(m_step_imm_threads);
                    m_step_imm_threads.clear();
                } else {
                    if (cur_procs != m_xfer_threads.data()) {
                        m_xfer_threads.assign(cur_procs, cur_procs + cur_len);
                    }
                    m_xfer_threads.insert(
                        m_xfer_threads.end(),
                        m_step_imm_threads.begin(),
                        m_step_imm_threads.end());
                    m_step_imm_threads.clear();
                }
                cur_procs = m_xfer_threads.data();
                cur_len = m_xfer_threads.size();
            }

            // 1b. Execute pending SC_THREADs
            if (cur_len > 0u) {
                const bool allow_cor_chain = can_chain &&
                                             m_step_imm_methods.empty() &&
                                             m_step_imm_threads.empty();
                int32_t rc = simc->sched_run_threads_batch_1t_chained(
                    cur_procs, cur_len, allow_cor_chain, deltas_done, wakeups_done, chained_exit_rc);
                cur_len = 0u;
                cur_procs = nullptr;
                if (SC_UNLIKELY_(rc != 0)) {
                    if (rc == CB_ABORT || rc == CB_STOP_IMMEDIATE) {
                        m_in_step_1t_eval = false;
                        m_step_cur_methods.clear();
                        m_step_imm_methods.clear();
                        m_step_imm_threads.clear();
                        tl_sched_fast_delta_simc = nullptr;
                        tl_sched_fast_delta_vec = nullptr;
                        tl_sched = nullptr;
                        tl_worker_id = -1;
                        m_stat_delta_cycles += deltas_done;
                        m_stat_thread_wakeups += wakeups_done;
                        return rc;
                    }
                    if (!ran_any && m_step_imm_methods.empty() && m_step_imm_threads.empty()) {
                        flush_step_1t_queues();
                        if (deltas_done == 0u) {
                            return STEP_SKIPPED;
                        }
                        m_stat_delta_cycles += deltas_done;
                        m_stat_thread_wakeups += wakeups_done;
                        return STEP_CONTINUE_EMPTY_EVAL;
                    }
                } else {
                    ran_any = true;
                }
                if (chained_exit_rc != 0) {
                    break;
                }
            }

            // Drain any immediate notifications emitted during thread execution
            if (!m_step_imm_methods.empty()) {
                m_step_cur_methods.swap(m_step_imm_methods);
            }
            if (!m_step_imm_threads.empty()) {
                m_xfer_threads.swap(m_step_imm_threads);
                m_step_imm_threads.clear();
                cur_procs = m_xfer_threads.data();
                cur_len = m_xfer_threads.size();
            }
            if (m_step_cur_methods.empty() && cur_len == 0u) {
                break;
            }
        }

        m_in_step_1t_eval = false;

        if (chained_exit_rc == STEP_CHAIN_HAS_METHODS) {
            cur_procs = m_xfer_threads.empty() ? nullptr : m_xfer_threads.data();
            cur_len = m_xfer_threads.size();
            continue;
        }
        if (SC_LIKELY_(chained_exit_rc != 0)) {
            tl_sched_fast_delta_simc = nullptr;
            tl_sched_fast_delta_vec = nullptr;
            tl_sched = nullptr;
            tl_worker_id = -1;
            if (chained_exit_rc == CB_ABORT) {
                flush_worker_batches();
                return CB_ABORT;
            }
            m_stat_delta_cycles += deltas_done;
            m_stat_thread_wakeups += wakeups_done;
            return chained_exit_rc;
        }

        if (SC_UNLIKELY_(!ran_any)) {
            flush_step_1t_queues();
            if (deltas_done == 0u) {
                return STEP_SKIPPED;
            }
            m_stat_delta_cycles += deltas_done;
            m_stat_thread_wakeups += wakeups_done;
            return STEP_CONTINUE_EMPTY_EVAL;
        }

        if (SC_UNLIKELY_(!can_fuse ||
                         m_saw_slow_push ||
                         m_has_cross_cancels.load(std::memory_order_relaxed) ||
                         simc->m_forced_stop.load(std::memory_order_relaxed) ||
                         simc->m_paused.load(std::memory_order_relaxed) ||
                         simc->ext()->has_collectables.load(std::memory_order_relaxed) ||
                         simc->m_something_to_trace ||
                         simc->m_stage_cb_registry->has_update_callbacks() ||
                         simc->sched_profiler() != nullptr)) {
            flush_step_1t_queues();
            m_stat_delta_cycles += deltas_done;
            m_stat_thread_wakeups += wakeups_done;
            return CB_OK;
        }

        // 2. UPDATE PHASE (inline!)
        simc->m_change_stamp++;
        if (SC_UNLIKELY_(simc->m_prim_channel_registry->pending_updates())) {
            simc->m_execution_phase = sc_simcontext::phase_update;
            try {
                simc->m_prim_channel_registry->perform_update();
            } catch (...) {
                end_wave(false);
                simc->set_error(sc_handle_exception());
                return CB_ABORT;
            }
            if (SC_UNLIKELY_(simc->m_forced_stop.load(std::memory_order_relaxed) ||
                             m_saw_slow_push ||
                             m_has_cross_cancels.load(std::memory_order_relaxed))) {
                m_stat_delta_cycles += deltas_done;
                m_stat_thread_wakeups += wakeups_done;
                end_wave(false);
                return simc->m_forced_stop.load(std::memory_order_relaxed)
                           ? STEP_FUSED_STOP_OR_PAUSE
                           : STEP_FUSED_NEED_CRUNCH;
            }
        }

        // 3. NOTIFY PHASE (inline!)
        simc->m_execution_phase = sc_simcontext::phase_notify;
        simc->m_delta_count++;
        deltas_done++;

        auto& wb = m_worker_batches[0];
        if (wb.delta_evs.empty()) {
            tl_sched_fast_delta_simc = nullptr;
            tl_sched_fast_delta_vec = nullptr;
            tl_sched = nullptr;
            tl_worker_id = -1;
            m_stat_delta_cycles += deltas_done;
            m_stat_thread_wakeups += wakeups_done;
            return STEP_FUSED_DELTA_DONE;
        }

        // Trigger local delta events in exact IEEE 1666 reverse order
        m_batching_notify_pushes = true;
        tl_sched_fast_notify_simc = simc;
        try {
            sc_event** local_evs = wb.delta_evs.data();
            const std::size_t ln = wb.delta_evs.size();
            const bool had_cancel = wb.had_cancel;
            wb.had_cancel = false;
            if (SC_LIKELY_(!had_cancel)) {
                for (std::size_t i = ln; i > 0; --i) {
                    local_evs[i - 1]->trigger();
                }
            } else {
                for (std::size_t i = ln; i > 0; --i) {
                    sc_event* e = local_evs[i - 1];
                    if (e != nullptr && e->m_notify_type == sc_event::DELTA &&
                        e->m_delta_event_index == BUFFERED_DELTA_INDEX) {
                        e->trigger();
                    }
                }
            }
            wb.delta_evs.clear();
        } catch (...) {
            tl_sched_fast_notify_simc = nullptr;
            tl_sched_fast_notify_threads = nullptr;
            flush_notify_pushes();
            end_wave(false);
            simc->set_error(sc_handle_exception());
            return CB_ABORT;
        }
        tl_sched_fast_notify_simc = nullptr;
        m_batching_notify_pushes = false;

        const std::size_t nt = m_notify_thread_ptrs.size();
        const std::size_t nm = m_notify_method_ptrs.size();

        if (SC_UNLIKELY_(simc->m_paused.load(std::memory_order_relaxed) ||
                         simc->m_forced_stop.load(std::memory_order_relaxed))) {
            flush_notify_pushes();
            tl_sched_fast_delta_simc = nullptr;
            tl_sched_fast_delta_vec = nullptr;
            tl_sched = nullptr;
            tl_worker_id = -1;
            m_stat_delta_cycles += deltas_done;
            m_stat_thread_wakeups += wakeups_done;
            return STEP_FUSED_STOP_OR_PAUSE;
        }

        if (SC_UNLIKELY_(m_saw_slow_push)) {
            flush_notify_pushes();
            tl_sched_fast_delta_simc = nullptr;
            tl_sched_fast_delta_vec = nullptr;
            tl_sched = nullptr;
            tl_worker_id = -1;
            m_stat_delta_cycles += deltas_done;
            m_stat_thread_wakeups += wakeups_done;
            return STEP_FUSED_NEED_CRUNCH;
        }

        if (nt == 0u && nm == 0u) {
            tl_sched_fast_delta_simc = nullptr;
            tl_sched_fast_delta_vec = nullptr;
            tl_sched = nullptr;
            tl_worker_id = -1;
            m_stat_delta_cycles += deltas_done;
            m_stat_thread_wakeups += wakeups_done;
            return STEP_FUSED_DELTA_DONE;
        }

        // Chain immediately into next delta cycle (BOTH SC_METHODs and SC_THREADs!)
        if (nm > 0u) {
            m_step_cur_methods.swap(m_notify_method_ptrs);
            m_notify_method_ptrs.clear();
        }
        if (nt > 0u) {
            m_xfer_threads.swap(m_notify_thread_ptrs);
            m_notify_thread_ptrs.clear();
            cur_procs = m_xfer_threads.data();
            cur_len = nt;
        } else {
            cur_procs = nullptr;
            cur_len = 0u;
        }
    }
}

int32_t sc_mt_scheduler::trigger_events_batch_internal(
    const std::vector<sc_event*>& evs, bool inc_delta) noexcept
{
    m_batching_notify_pushes = true;
    if (m_num_threads <= 1u) {
        tl_sched_fast_notify_simc = m_simc;
        tl_sched_fast_notify_threads = &m_notify_thread_ptrs;
        tl_sched_fast_notify_methods = &m_notify_method_ptrs;
    }
    int32_t flags = 0;
    try {
        // First drain any 1T local delta_evs directly (zero copy!)
        if (m_worker_batches.size() == 1 && !m_worker_batches[0].delta_evs.empty()) {
            auto& wb = m_worker_batches[0];
            sc_event** local_evs = wb.delta_evs.data();
            const std::size_t ln = wb.delta_evs.size();
            const bool had_cancel = wb.had_cancel;
            wb.had_cancel = false;
            if (SC_LIKELY_(!had_cancel)) {
                for (std::size_t i = ln; i > 0; --i) {
                    local_evs[i - 1]->trigger();
                }
            } else {
                for (std::size_t i = ln; i > 0; --i) {
                    sc_event* e = local_evs[i - 1];
                    if (e != nullptr && e->m_notify_type == sc_event::DELTA &&
                        e->m_delta_event_index == BUFFERED_DELTA_INDEX) {
                        e->trigger();
                    }
                }
            }
            wb.delta_evs.clear();
        }
        // Then drain delta events from m_delta_events
        for (std::size_t i = evs.size(); i > 0; --i) {
            evs[i - 1]->trigger();
        }
    } catch (...) {
        m_simc->set_error(sc_handle_exception());
        flags |= STATUS_ERROR;
    }
    tl_sched_fast_notify_simc = nullptr;
    tl_sched_fast_notify_threads = nullptr;

    if (!m_notify_thread_ptrs.empty() || !m_notify_method_ptrs.empty()) {
        flags |= STATUS_HAS_MORE;
    }
    if (!((m_mode == 3u || m_mode == 4u) && m_num_threads >= 2u)) {
        flush_notify_pushes();
    }
    if (inc_delta) {
        m_simc->m_delta_count++;
    }
    if (m_simc->m_forced_stop.load(std::memory_order_relaxed)) {
        flags |= STATUS_FORCED_STOP;
    }
    if (m_simc->m_paused.load(std::memory_order_relaxed)) {
        flags |= STATUS_PAUSED;
    }
    return flags;
}

int32_t sc_mt_scheduler::crunch_1t(bool once, int start_empty_eval) noexcept
{
    const bool prof = (m_simc->sched_profiler() != nullptr);
    bool first_delta = true;

    while (true) {
        if (prof && !(first_delta && start_empty_eval >= 0)) {
            m_simc->sched_delta_hook(HOOK_DELTA_BEGIN, 0u);
        }

        // 1. EVALUATE PHASE
        bool empty_eval = (first_delta && start_empty_eval >= 0)
                              ? (start_empty_eval != 0)
                              : true;
        first_delta = false;
        bool abort_crunch = false;
        bool restart_delta = false;

        while (true) {
            // 1a. Execute runnable SC_METHODs
            if (!m_methods_push.empty() || !m_methods_pop.empty()) {
                toggle_methods_locked();
                if (!m_methods_pop.empty()) {
                    begin_wave(false);
                    while (!m_methods_pop.empty()) {
                        uint64_t mp = m_methods_pop.front();
                        m_methods_pop.pop_front();
                        m_stat_method_wakeups++;
                        empty_eval = false;
                        auto* mh = reinterpret_cast<sc_method_handle>(static_cast<uintptr_t>(mp));
                        int32_t rc = m_simc->sched_run_method(mh);
                        if (SC_UNLIKELY_(rc != CB_OK)) {
                            abort_crunch = true;
                            break;
                        }
                    }
                    if (abort_crunch) {
                        break;
                    }
                    int32_t st = m_simc->sched_delta_hook(HOOK_CHECK_STATUS, 0u);
                    if ((st & (STATUS_ERROR | STATUS_STOP_IMMEDIATE)) != 0) {
                        abort_crunch = true;
                        break;
                    }
                    continue;
                }
            }

            // 1b. Take runnable SC_THREADs wave
            const bool delta_empty = m_delta_events.empty();
            m_eval_threads_scratch.clear();
            if (m_threads_pop.empty() && m_threads_push.empty()) {
                if (!m_threads_push_fast.empty()) {
                    m_stat_thread_wakeups += m_threads_push_fast.size();
                    m_eval_threads_scratch.swap(m_threads_push_fast);
                }
            } else {
                toggle_threads_locked();
                const std::size_t n = m_threads_pop.size();
                if (n > 0u) {
                    m_stat_thread_wakeups += n;
                    while (!m_threads_pop.empty()) {
                        m_eval_threads_scratch.push_back(m_threads_pop.front().proc_ptr);
                        m_threads_pop.pop_front();
                    }
                }
            }

            const std::size_t tn = m_eval_threads_scratch.size();
            if (tn == 0u) {
                break;
            }

            // Fused 1T multi-delta fast path
            if (!once && !prof && delta_empty && empty_eval) {
                m_step_cur_methods.clear();
                int32_t rc = step_1t(m_eval_threads_scratch.data(), tn, /*can_fuse=*/true);
                if (rc == STEP_FUSED_DELTA_DONE) {
                    return 0;
                }
                if (rc == STEP_FUSED_STOP_OR_PAUSE) {
                    return STATUS_FORCED_STOP | STATUS_PAUSED;
                }
                if (rc == STEP_FUSED_NEED_CRUNCH) {
                    restart_delta = true;
                    break;
                }
                if (rc == STEP_CONTINUE_EMPTY_EVAL) {
                    empty_eval = true;
                    break;
                }
                if (rc == CB_OK) {
                    empty_eval = false;
                    continue;
                }
                if (rc == STEP_SKIPPED) {
                    continue;
                }
                abort_crunch = true;
                break;
            }

            // Standard 1T thread batch
            m_simc->m_execution_phase = sc_simcontext::phase_evaluate;
            begin_wave(false);
            int32_t rc = m_simc->sched_run_threads_batch(
                m_eval_threads_scratch.data(), tn, /*is_mt=*/false);
            if (rc != STEP_SKIPPED) {
                empty_eval = false;
                if (rc != CB_OK) {
                    abort_crunch = true;
                    break;
                }
            }
        }

        if (restart_delta) {
            continue;
        }

        if (abort_crunch) {
            end_wave(false);
            return STATUS_ERROR;
        }

        if (prof) {
            m_simc->sched_delta_hook(HOOK_EVAL_END, 0u);
        }

        // 2. UPDATE PHASE
        if (m_simc->sched_run_update_phase(empty_eval)) {
            return STATUS_FORCED_STOP;
        }

        // 3. NOTIFICATION PHASE
        if (!empty_eval) {
            m_stat_delta_cycles++;
        }
        m_delta_events_scratch.clear();
        m_delta_events_scratch.swap(m_delta_events);
        const std::size_t ev_n = m_delta_events_scratch.size();
        const bool already_runnable = !core_runnable_empty_locked();

        if (prof) {
            m_simc->sched_delta_hook(HOOK_NOTIFY_BEGIN, static_cast<uint64_t>(ev_n));
        }

        const bool inc_delta = (!prof && !empty_eval);
        const bool has_local_delta = (m_worker_batches.size() == 1 &&
                                      !m_worker_batches[0].delta_evs.empty());
        int32_t notify_flags = 0;
        if (ev_n > 0u || has_local_delta || inc_delta) {
            notify_flags = trigger_events_batch_internal(m_delta_events_scratch, inc_delta);
        }
        m_delta_events_scratch.clear();

        int32_t end_status = prof
            ? (m_simc->sched_delta_hook(HOOK_DELTA_END, empty_eval ? 1u : 0u) | notify_flags)
            : notify_flags;

        if ((end_status & (STATUS_ERROR | STATUS_FORCED_STOP | STATUS_PAUSED)) != 0) {
            return end_status;
        }

        const bool has_more = already_runnable || ((notify_flags & STATUS_HAS_MORE) != 0);
        if (!has_more && core_runnable_empty_locked()) {
            return 0;
        }
        if (once) {
            return 0;
        }
    }
}

void sc_mt_scheduler::simulate_1t(const sc_time& until_t)
{
    const uint64_t until_val = until_t.value();
    const bool prof = (m_simc->sched_profiler() != nullptr);

    if (crunch_1t(/*once=*/false, /*start_empty_eval=*/-1) != 0) {
        return;
    }

    while (true) {
        bool woke_direct = false;
        bool exit_sim = false;
        bool need_full_crunch = false;

        while (true) {
            if (m_timed_heap.empty() || m_suspended) {
                bool stop_async = false;
                try {
                    stop_async = m_simc->m_prim_channel_registry->async_suspend();
                } catch (...) {
                    m_simc->set_error(sc_handle_exception());
                    stop_async = true;
                }
                if (stop_async) {
                    exit_sim = true;
                } else {
                    need_full_crunch = true;
                }
                break;
            }

            const uint64_t top_t = m_timed_heap[0].time;
            if (top_t > until_val) {
                exit_sim = true;
                break;
            }

            const timed_entry first = heap_pop(m_timed_heap);

            // Fast path: single timed event at top_t (95%+ of clock edges & delays)
            if (SC_LIKELY_(m_timed_heap.empty() || m_timed_heap[0].time != top_t)) {
                sc_event_timed* et = first.et;
                sc_event* e = et->event();
                if (SC_UNLIKELY_(e == nullptr)) {
                    delete et;
                    continue; // cancelled; do NOT advance m_curr_time
                }

                m_saw_slow_push = false;
                const sc_time t = sc_time::from_value(top_t);
                if (SC_LIKELY_(t > m_simc->m_curr_time)) {
                    if (SC_LIKELY_(!m_simc->m_something_to_trace &&
                                   !m_simc->m_stage_cb_registry->has_timestep_callbacks() &&
                                   !prof)) {
                        m_simc->m_curr_time = t;
                        m_simc->m_change_stamp++;
                        m_simc->m_initial_delta_count_at_current_time = m_simc->m_delta_count;
                    } else {
                        m_pending_timestep_et = et;
                        try {
                            m_simc->do_timestep(t);
                        } catch (...) {
                            m_pending_timestep_et = nullptr;
                            delete et;
                            m_simc->set_error(sc_handle_exception());
                            exit_sim = true;
                            break;
                        }
                        m_pending_timestep_et = nullptr;
                        e = et->event();
                    }
                }

                delete et;
                if (SC_UNLIKELY_(e == nullptr)) {
                    if (!core_runnable_empty_locked()) {
                        if (top_t >= until_val) {
                            exit_sim = true;
                        } else {
                            need_full_crunch = true;
                        }
                        break;
                    }
                    continue;
                }

                m_batching_notify_pushes = true;
                tl_sched_fast_notify_simc = m_simc;
                tl_sched_fast_notify_threads = &m_notify_thread_ptrs;
                tl_sched_fast_notify_methods = &m_notify_method_ptrs;
                try {
                    e->trigger();
                } catch (...) {
                    tl_sched_fast_notify_simc = nullptr;
                    tl_sched_fast_notify_threads = nullptr;
                    flush_notify_pushes();
                    m_simc->set_error(sc_handle_exception());
                    exit_sim = true;
                    break;
                }
                tl_sched_fast_notify_simc = nullptr;
                tl_sched_fast_notify_threads = nullptr;
                m_batching_notify_pushes = false;
            } else {
                // Multi-event path: multiple timed events share top_t
                m_timed_ets_scratch.clear();
                m_timed_ets_scratch.push_back(first.et);
                while (!m_timed_heap.empty() && m_timed_heap[0].time == top_t) {
                    m_timed_ets_scratch.push_back(heap_pop(m_timed_heap).et);
                }

                sc_event_timed* first_valid = nullptr;
                for (sc_event_timed* et : m_timed_ets_scratch) {
                    if (et->event() != nullptr) {
                        first_valid = et;
                        break;
                    }
                }
                if (SC_UNLIKELY_(first_valid == nullptr)) {
                    for (sc_event_timed* et : m_timed_ets_scratch) {
                        delete et;
                    }
                    m_timed_ets_scratch.clear();
                    continue; // all cancelled; do NOT advance m_curr_time
                }

                m_saw_slow_push = false;
                const sc_time t = sc_time::from_value(top_t);
                if (t > m_simc->m_curr_time) {
                    if (SC_LIKELY_(!m_simc->m_something_to_trace &&
                                   !m_simc->m_stage_cb_registry->has_timestep_callbacks() &&
                                   !prof)) {
                        m_simc->m_curr_time = t;
                        m_simc->m_change_stamp++;
                        m_simc->m_initial_delta_count_at_current_time = m_simc->m_delta_count;
                    } else {
                        m_pending_timestep_et = first_valid;
                        try {
                            m_simc->do_timestep(t);
                        } catch (...) {
                            m_pending_timestep_et = nullptr;
                            for (sc_event_timed* et : m_timed_ets_scratch) {
                                delete et;
                            }
                            m_timed_ets_scratch.clear();
                            m_simc->set_error(sc_handle_exception());
                            exit_sim = true;
                            break;
                        }
                        m_pending_timestep_et = nullptr;
                    }
                }

                m_batching_notify_pushes = true;
                tl_sched_fast_notify_simc = m_simc;
                tl_sched_fast_notify_threads = &m_notify_thread_ptrs;
                tl_sched_fast_notify_methods = &m_notify_method_ptrs;
                try {
                    for (sc_event_timed* et : m_timed_ets_scratch) {
                        sc_event* e = et->event();
                        delete et;
                        if (e != nullptr) {
                            e->trigger();
                        }
                    }
                } catch (...) {
                    m_timed_ets_scratch.clear();
                    tl_sched_fast_notify_simc = nullptr;
                    tl_sched_fast_notify_threads = nullptr;
                    flush_notify_pushes();
                    m_simc->set_error(sc_handle_exception());
                    exit_sim = true;
                    break;
                }
                m_timed_ets_scratch.clear();
                tl_sched_fast_notify_simc = nullptr;
                tl_sched_fast_notify_threads = nullptr;
                m_batching_notify_pushes = false;
            }

            const std::size_t nt = m_notify_thread_ptrs.size();
            const std::size_t nm = m_notify_method_ptrs.size();

            // Direct zero-copy 1T handoff to step_1t (both SC_METHODs and SC_THREADs!)
            if (SC_LIKELY_(!prof && (nt > 0u || nm > 0u) && !m_saw_slow_push &&
                           !m_simc->m_forced_stop.load(std::memory_order_relaxed) &&
                           !m_simc->m_paused.load(std::memory_order_relaxed))) {
                if (SC_UNLIKELY_(top_t >= until_val)) {
                    // IEEE 1666: hold off on the delta for until_t
                    flush_notify_pushes();
                    exit_sim = true;
                } else {
                    m_step_cur_methods.clear();
                    if (nm > 0u) {
                        m_step_cur_methods.swap(m_notify_method_ptrs);
                        m_notify_method_ptrs.clear();
                    }
                    m_xfer_threads.clear();
                    if (nt > 0u) {
                        m_xfer_threads.swap(m_notify_thread_ptrs);
                        m_notify_thread_ptrs.clear();
                    }
                    woke_direct = true;
                }
                break;
            }

            // General 1T path
            const bool pushed_any = (nt > 0u || nm > 0u);
            if (pushed_any) {
                flush_notify_pushes();
            }
            if (pushed_any || !core_runnable_empty_locked()) {
                if (top_t >= until_val) {
                    exit_sim = true;
                } else {
                    need_full_crunch = true;
                }
                break;
            }
        }

        if (exit_sim) {
            break;
        }

        if (woke_direct) {
            const uint64_t* t_ptr = m_xfer_threads.empty() ? nullptr : m_xfer_threads.data();
            const std::size_t t_len = m_xfer_threads.size();
            int32_t step_rc = step_1t(t_ptr, t_len, /*can_fuse=*/true);
            if (SC_LIKELY_(step_rc == STEP_FUSED_DELTA_DONE)) {
                continue;
            }
            if (step_rc == STEP_FUSED_STOP_OR_PAUSE) {
                break;
            }
            if (step_rc == CB_ABORT || step_rc == CB_STOP_IMMEDIATE) {
                end_wave(false);
                break;
            }
            if (step_rc == STEP_FUSED_NEED_CRUNCH) {
                if (crunch_1t(/*once=*/false, /*start_empty_eval=*/-1) != 0) {
                    break;
                }
                continue;
            }
            int empty_init = (step_rc == STEP_SKIPPED || step_rc == STEP_CONTINUE_EMPTY_EVAL) ? 1 : 0;
            if (crunch_1t(/*once=*/false, empty_init) != 0) {
                break;
            }
            continue;
        }

        if (need_full_crunch) {
            if (crunch_1t(/*once=*/false, /*start_empty_eval=*/-1) != 0) {
                break;
            }
        }
    }
}

// ----------------------------------------------------------------------------
// Pure-C++ Work-Stealing Block-Island Worker Pool (block / parallel modes)
// ----------------------------------------------------------------------------

void sc_mt_scheduler::ensure_worker_pool()
{
    if (m_mt_pool_ready || m_mode == 0u || m_num_threads < 2u) {
        return;
    }
    if (m_mode == 1u && m_module_to_island.size() < 2u) {
        return;
    }
    const uint32_t w = m_num_threads > 32u ? 32u : m_num_threads;
    const std::size_t remote = static_cast<std::size_t>(w - 1u);

    m_worker_batches.resize(w);
    for (auto& wb : m_worker_batches) {
        wb.delta_evs.reserve(64);
        wb.imm_evs.reserve(16);
        wb.timed_entries.reserve(64);
    }
    m_island_procs.reserve(256);
    m_island_ranges.reserve(128);
    m_island_counts.assign(128, 0u);
    m_island_offsets.assign(128, 0u);
    m_active_islands.reserve(128);
    m_wave_threads_tmp.reserve(128);

    m_mt_slots.reset(new mt_worker_slot[remote]);
    m_mt_shutdown.store(false, std::memory_order_release);
    m_mt_wave_gen.store(0u, std::memory_order_release);
    m_mt_cur_gen = 0u;

    m_worker_threads.reserve(remote);
    for (std::size_t r = 0; r < remote; ++r) {
        const int32_t wid = static_cast<int32_t>(r + 1);
        m_worker_threads.emplace_back([this, r, wid]() {
            tl_sched = this;
            tl_worker_id = wid;
            uint64_t last_gen = 0u;
            while (true) {
                uint64_t gen = m_mt_wave_gen.load(std::memory_order_acquire);
                if (gen == last_gen) {
                    for (uint64_t sp = 0; sp < MT_WORKER_SPIN_ITERS; ++sp) {
                        gen = m_mt_wave_gen.load(std::memory_order_acquire);
                        if (gen != last_gen || m_mt_shutdown.load(std::memory_order_acquire)) {
                            break;
                        }
                        cpu_pause();
                    }
                }
                while (gen == last_gen) {
                    if (m_mt_shutdown.load(std::memory_order_acquire)) {
                        break;
                    }
                    m_mt_sleeping.fetch_add(1u, std::memory_order_seq_cst);
                    {
                        std::unique_lock<std::mutex> lk(m_mt_sleep_mtx);
                        m_mt_sleep_cv.wait(lk, [&]() {
                            return m_mt_wave_gen.load(std::memory_order_acquire) != last_gen ||
                                   m_mt_shutdown.load(std::memory_order_acquire);
                        });
                    }
                    m_mt_sleeping.fetch_sub(1u, std::memory_order_seq_cst);
                    gen = m_mt_wave_gen.load(std::memory_order_acquire);
                }
                if (gen == last_gen && m_mt_shutdown.load(std::memory_order_acquire)) {
                    break;
                }
                last_gen = gen;

                const uint64_t n_isl = m_mt_num_islands.load(std::memory_order_relaxed);
                const uint64_t* procs = m_mt_procs_ptr.load(std::memory_order_relaxed);
                const uint64_t* ranges = m_mt_ranges_ptr.load(std::memory_order_relaxed);
                auto res = run_work_stealing_wave(n_isl, procs, ranges);
                m_mt_slots[r].status.store(res.first, std::memory_order_relaxed);
                m_mt_slots[r].done_gen.store(gen, std::memory_order_release);
            }
            tl_sched = nullptr;
            tl_worker_id = -1;
        });
    }
    m_mt_pool_ready = true;
}

void sc_mt_scheduler::shutdown_worker_pool()
{
    if (!m_mt_pool_ready) {
        return;
    }
    m_mt_shutdown.store(true, std::memory_order_seq_cst);
    {
        std::lock_guard<std::mutex> lk(m_mt_sleep_mtx);
    }
    m_mt_sleep_cv.notify_all();
    for (auto& th : m_worker_threads) {
        if (th.joinable()) {
            th.join();
        }
    }
    m_worker_threads.clear();
    m_mt_slots.reset();
    m_mt_pool_ready = false;
}

void sc_mt_scheduler::pack_threads_into_islands(
    std::size_t& out_total, std::size_t& out_num_islands) noexcept
{
    m_island_procs.clear();
    m_island_ranges.clear();
    toggle_threads_locked();
    const std::size_t avail = m_threads_pop.size();
    if (avail == 0u) {
        out_total = 0u;
        out_num_islands = 0u;
        return;
    }
    m_stat_thread_wakeups += avail;

    // MODE_PARALLEL: each thread is its own 1-element task
    if (m_mode == 2u) {
        uint64_t i = 0u;
        while (!m_threads_pop.empty()) {
            m_island_procs.push_back(m_threads_pop.front().proc_ptr);
            m_threads_pop.pop_front();
            m_island_ranges.push_back((i << 32u) | 1u);
            ++i;
        }
        out_total = static_cast<std::size_t>(i);
        out_num_islands = static_cast<std::size_t>(i);
        return;
    }

    // Pass 1: count threads per leaf sc_module island
    m_wave_threads_tmp.clear();
    m_active_islands.clear();
    while (!m_threads_pop.empty()) {
        queued_thread qt = m_threads_pop.front();
        m_threads_pop.pop_front();
        const uint64_t id = qt.island_id;
        if (id >= m_island_counts.size()) {
            const std::size_t new_sz = static_cast<std::size_t>(id) + 16u;
            m_island_counts.resize(new_sz, 0u);
            m_island_offsets.resize(new_sz, 0u);
        }
        if (m_island_counts[id] == 0u) {
            m_active_islands.push_back(id);
        }
        m_island_counts[id]++;
        m_wave_threads_tmp.push_back(qt);
    }

    const std::size_t total = m_wave_threads_tmp.size();
    const std::size_t m = m_active_islands.size();

    // Single-island fast path
    if (m == 1u) {
        m_island_counts[m_active_islands[0]] = 0u;
        for (std::size_t i = 0; i < total; ++i) {
            m_island_procs.push_back(m_wave_threads_tmp[i].proc_ptr);
        }
        m_island_ranges.push_back(static_cast<uint64_t>(total));
        out_total = total;
        out_num_islands = 1u;
        return;
    }

    // Prefix sum + LPT heaviest-island-first
    uint64_t cursor = 0u;
    uint64_t max_cnt = 0u;
    std::size_t max_idx = 0u;
    for (std::size_t r = 0; r < m; ++r) {
        const uint64_t id = m_active_islands[r];
        const uint64_t cnt = m_island_counts[id];
        m_island_offsets[id] = static_cast<uint32_t>(cursor);
        m_island_counts[id] = 0u;
        m_island_ranges.push_back((cursor << 32u) | cnt);
        if (cnt > max_cnt) {
            max_cnt = cnt;
            max_idx = r;
        }
        cursor += cnt;
    }
    if (max_idx != 0u) {
        std::swap(m_island_ranges[0], m_island_ranges[max_idx]);
    }

    // Pass 2: scatter into contiguous per-island slices preserving intra-island FIFO
    m_island_procs.resize(total, 0u);
    for (std::size_t i = 0; i < total; ++i) {
        const queued_thread& qt = m_wave_threads_tmp[i];
        const uint32_t pos = m_island_offsets[qt.island_id]++;
        m_island_procs[pos] = qt.proc_ptr;
    }
    out_total = total;
    out_num_islands = m;
}

std::pair<int32_t, bool> sc_mt_scheduler::run_work_stealing_wave(
    uint64_t n_isl, const uint64_t* procs, const uint64_t* ranges) noexcept
{
    int32_t st = CB_OK;
    bool ran_any = false;
    while (true) {
        const uint64_t idx = m_mt_next_island.fetch_add(1u, std::memory_order_relaxed);
        if (idx >= n_isl) {
            break;
        }
        const uint64_t packed = ranges[idx];
        const uint64_t start = packed >> 32u;
        const uint64_t len = packed & 0xFFFFFFFFULL;
        int32_t rc = m_simc->sched_run_threads_batch(
            procs + start, static_cast<std::size_t>(len), /*is_mt=*/true);
        if (rc != STEP_SKIPPED) {
            ran_any = true;
            if (rc != CB_OK) {
                st = rc;
                break;
            }
        }
    }
    return {st, ran_any};
}

int32_t sc_mt_scheduler::crunch_mt(bool once) noexcept
{
    const std::size_t remote_n = m_worker_threads.size();
    const bool prof = (m_simc->sched_profiler() != nullptr);

    while (true) {
        if (prof) {
            m_simc->sched_delta_hook(HOOK_DELTA_BEGIN, 0u);
        }

        bool empty_eval = true;
        bool abort_crunch = false;

        while (true) {
            // 1a. Execute runnable SC_METHODs on coordinator
            toggle_methods_locked();
            while (!m_methods_pop.empty()) {
                uint64_t mp = m_methods_pop.front();
                m_methods_pop.pop_front();
                m_stat_method_wakeups++;
                empty_eval = false;
                auto* mh = reinterpret_cast<sc_method_handle>(static_cast<uintptr_t>(mp));
                if (m_simc->sched_run_method(mh) != CB_OK) {
                    abort_crunch = true;
                    break;
                }
            }
            if (abort_crunch) {
                break;
            }

            // 1b. Pack runnable SC_THREADs into per-island slices
            std::size_t total_threads = 0u;
            std::size_t num_active_islands = 0u;
            pack_threads_into_islands(total_threads, num_active_islands);

            if (total_threads > 0u) {
                if (num_active_islands <= 1u) {
                    begin_wave(false);
                    int32_t rc = m_simc->sched_run_threads_batch(
                        m_island_procs.data(), total_threads, /*is_mt=*/false);
                    if (rc != STEP_SKIPPED) {
                        empty_eval = false;
                        if (rc != CB_OK) {
                            abort_crunch = true;
                        }
                    }
                    end_wave(false);
                } else {
                    begin_wave(true);

                    m_mt_cur_gen++;
                    const uint64_t gen = m_mt_cur_gen;

                    m_mt_procs_ptr.store(m_island_procs.data(), std::memory_order_relaxed);
                    m_mt_ranges_ptr.store(m_island_ranges.data(), std::memory_order_relaxed);
                    m_mt_num_islands.store(static_cast<uint64_t>(num_active_islands), std::memory_order_relaxed);
                    m_mt_next_island.store(0u, std::memory_order_relaxed);

                    m_mt_wave_gen.store(gen, std::memory_order_seq_cst);
                    if (m_mt_sleeping.load(std::memory_order_seq_cst) > 0u) {
                        {
                            std::lock_guard<std::mutex> lk(m_mt_sleep_mtx);
                        }
                        m_mt_sleep_cv.notify_all();
                    }

                    auto c_res = run_work_stealing_wave(
                        static_cast<uint64_t>(num_active_islands),
                        m_island_procs.data(),
                        m_island_ranges.data());
                    if (c_res.first != CB_OK) {
                        abort_crunch = true;
                    }

                    for (std::size_t r = 0; r < remote_n; ++r) {
                        while (m_mt_slots[r].done_gen.load(std::memory_order_acquire) != gen) {
                            cpu_pause();
                        }
                        if (m_mt_slots[r].status.load(std::memory_order_relaxed) != CB_OK) {
                            abort_crunch = true;
                        }
                    }
                    empty_eval = false;
                    end_wave(true);
                }
            }

            if (abort_crunch) {
                break;
            }

            int32_t st = m_simc->sched_delta_hook(HOOK_CHECK_STATUS, 0u);
            if ((st & (STATUS_ERROR | STATUS_STOP_IMMEDIATE)) != 0) {
                abort_crunch = true;
                break;
            }

            if (core_runnable_empty_locked()) {
                break;
            }
        }

        if (abort_crunch) {
            return STATUS_ERROR;
        }

        if (prof) {
            m_simc->sched_delta_hook(HOOK_EVAL_END, 0u);
        }

        // 2. UPDATE PHASE
        if (m_simc->sched_run_update_phase(empty_eval)) {
            return STATUS_FORCED_STOP;
        }

        // 3. NOTIFICATION PHASE
        if (!empty_eval) {
            m_stat_delta_cycles++;
        }
        m_delta_events_scratch.clear();
        m_delta_events_scratch.swap(m_delta_events);
        const std::size_t ev_n = m_delta_events_scratch.size();
        const bool already_runnable = !core_runnable_empty_locked();

        if (prof) {
            m_simc->sched_delta_hook(HOOK_NOTIFY_BEGIN, static_cast<uint64_t>(ev_n));
        }

        const bool inc_delta = (!prof && !empty_eval);
        int32_t notify_flags = 0;
        if (ev_n > 0u || inc_delta) {
            notify_flags = trigger_events_batch_internal(m_delta_events_scratch, inc_delta);
        }
        m_delta_events_scratch.clear();

        int32_t end_status = prof
            ? (m_simc->sched_delta_hook(HOOK_DELTA_END, empty_eval ? 1u : 0u) | notify_flags)
            : notify_flags;

        if ((end_status & (STATUS_ERROR | STATUS_FORCED_STOP | STATUS_PAUSED)) != 0) {
            return end_status;
        }

        const bool has_more = already_runnable || ((notify_flags & STATUS_HAS_MORE) != 0);
        if (!has_more && core_runnable_empty_locked()) {
            return 0;
        }
        if (once) {
            return 0;
        }
    }
}

void sc_mt_scheduler::simulate_mt(const sc_time& until_t)
{
    const uint64_t until_val = until_t.value();

    while (true) {
        if (crunch_mt(/*once=*/false) != 0) {
            break;
        }

        bool exit_sim = false;
        while (true) {
            if (m_suspended || m_timed_heap.empty()) {
                bool stop_async = false;
                try {
                    stop_async = m_simc->m_prim_channel_registry->async_suspend();
                } catch (...) {
                    m_simc->set_error(sc_handle_exception());
                    stop_async = true;
                }
                if (stop_async) {
                    exit_sim = true;
                }
                break;
            }

            const uint64_t top_t = m_timed_heap[0].time;
            if (top_t > until_val) {
                exit_sim = true;
                break;
            }

            m_timed_ets_scratch.clear();
            while (!m_timed_heap.empty() && m_timed_heap[0].time == top_t) {
                m_timed_ets_scratch.push_back(heap_pop(m_timed_heap).et);
            }

            sc_event_timed* first_valid = nullptr;
            for (sc_event_timed* et : m_timed_ets_scratch) {
                if (et->event() != nullptr) {
                    first_valid = et;
                    break;
                }
            }
            if (first_valid == nullptr) {
                for (sc_event_timed* et : m_timed_ets_scratch) {
                    delete et;
                }
                m_timed_ets_scratch.clear();
                continue;
            }

            const sc_time t = sc_time::from_value(top_t);
            if (t > m_simc->m_curr_time) {
                m_pending_timestep_et = first_valid;
                try {
                    m_simc->do_timestep(t);
                } catch (...) {
                    m_pending_timestep_et = nullptr;
                    for (sc_event_timed* et : m_timed_ets_scratch) {
                        delete et;
                    }
                    m_timed_ets_scratch.clear();
                    m_simc->set_error(sc_handle_exception());
                    exit_sim = true;
                    break;
                }
                m_pending_timestep_et = nullptr;
            }

            m_batching_notify_pushes = true;
            try {
                for (sc_event_timed* et : m_timed_ets_scratch) {
                    sc_event* e = et->event();
                    delete et;
                    if (e != nullptr) {
                        e->trigger();
                    }
                }
            } catch (...) {
                m_timed_ets_scratch.clear();
                flush_notify_pushes();
                m_simc->set_error(sc_handle_exception());
                exit_sim = true;
                break;
            }
            m_timed_ets_scratch.clear();

            const bool woke_any = !m_notify_thread_ptrs.empty() || !m_notify_method_ptrs.empty();
            flush_notify_pushes();
            if (woke_any || !core_runnable_empty_locked()) {
                if (top_t >= until_val) {
                    exit_sim = true;
                }
                break;
            }
        }
        if (exit_sim) {
            break;
        }
    }
}

// ----------------------------------------------------------------------------
// Wave Bracketing & Deferred Immediate Notifications
// ----------------------------------------------------------------------------

void sc_mt_scheduler::begin_wave(bool is_mt) noexcept
{
    tl_sched = this;
    tl_worker_id = 0;
    if (is_mt) {
        m_simc->m_execution_phase = sc_simcontext::phase_evaluate;
        tl_sched_fast_delta_simc = nullptr;
        tl_sched_fast_delta_vec = nullptr;
        m_in_parallel_wave.store(true, std::memory_order_release);
        g_sc_mt_wave_active.store(true, std::memory_order_release);
    } else {
        tl_sched_fast_delta_simc = m_simc;
        tl_sched_fast_delta_vec = &m_worker_batches[0].delta_evs;
    }
}

void sc_mt_scheduler::end_wave(bool is_mt) noexcept
{
    tl_sched_fast_delta_simc = nullptr;
    tl_sched_fast_delta_vec = nullptr;
    if (is_mt) {
        g_sc_mt_wave_active.store(false, std::memory_order_release);
        m_in_parallel_wave.store(false, std::memory_order_release);
    }
    tl_sched = nullptr;
    tl_worker_id = -1;
    if (is_mt) {
        flush_deferred_immediates();
    }
    flush_worker_batches();
}

void sc_mt_scheduler::defer_immediate_notify(sc_event* e, sc_process_b* notifier) noexcept
{
    if (SC_UNLIKELY_(g_sc_async_mt_active.load(std::memory_order_relaxed))) {
        if (tl_sched == this && tl_worker_id >= 0) {
            m_async_workers[static_cast<std::size_t>(tl_worker_id)]->local_imm_evs.push_back(
                deferred_imm{e, notifier});
            return;
        }
        async_forward_event(e, (1ULL << m_async_workers.size()) - 1ULL, notifier);
        return;
    }
    if (tl_sched == this && tl_worker_id >= 0) {
        m_worker_batches[static_cast<std::size_t>(tl_worker_id)].imm_evs.push_back(
            deferred_imm{e, notifier});
        return;
    }
    sc_scoped_lock clk(m_cancel_mutex);
    m_worker_batches[0].imm_evs.push_back(deferred_imm{e, notifier});
}

void sc_mt_scheduler::cancel_deferred_immediate(sc_event* e) noexcept
{
    if (SC_UNLIKELY_(g_sc_async_mt_active.load(std::memory_order_relaxed))) {
        if (tl_sched == this && tl_worker_id >= 0) {
            auto& vec = m_async_workers[static_cast<std::size_t>(tl_worker_id)]->local_imm_evs;
            for (auto& item : vec) {
                if (item.ev == e) item.ev = nullptr;
            }
        }
        sc_scoped_lock clk(m_cancel_mutex);
        m_destroyed_imm_events.insert(e);
        m_has_destroyed_imm.store(true, std::memory_order_release);
        return;
    }
    if (tl_sched == this && tl_worker_id >= 0) {
        auto& vec = m_worker_batches[static_cast<std::size_t>(tl_worker_id)].imm_evs;
        for (auto& item : vec) {
            if (item.ev == e) {
                item.ev = nullptr;
            }
        }
    }
    sc_scoped_lock clk(m_cancel_mutex);
    m_destroyed_imm_events.insert(e);
    m_has_destroyed_imm.store(true, std::memory_order_release);
}

void sc_mt_scheduler::flush_deferred_immediates() noexcept
{
    bool any = false;
    for (const auto& wb : m_worker_batches) {
        if (!wb.imm_evs.empty()) {
            any = true;
            break;
        }
    }
    const bool has_destroyed = m_has_destroyed_imm.load(std::memory_order_acquire);
    if (!any) {
        if (has_destroyed) {
            m_destroyed_imm_events.clear();
            m_has_destroyed_imm.store(false, std::memory_order_relaxed);
        }
        return;
    }
    m_batching_notify_pushes = true;
    const sc_curr_proc_info saved = sc_tl_curr_proc_info;
    try {
        for (auto& wb : m_worker_batches) {
            for (const auto& item : wb.imm_evs) {
                if (item.ev == nullptr) {
                    continue;
                }
                if (has_destroyed &&
                    m_destroyed_imm_events.find(item.ev) != m_destroyed_imm_events.end()) {
                    continue;
                }
                sc_tl_curr_proc_info.process_handle = item.notifier;
                sc_tl_curr_proc_info.kind =
                    item.notifier ? item.notifier->proc_kind() : SC_NO_PROC_;
                item.ev->trigger_deferred_imm();
            }
            wb.imm_evs.clear();
        }
    } catch (...) {
        sc_tl_curr_proc_info = saved;
        if (has_destroyed) {
            m_destroyed_imm_events.clear();
            m_has_destroyed_imm.store(false, std::memory_order_relaxed);
        }
        flush_notify_pushes();
        m_simc->set_error(sc_handle_exception());
        return;
    }
    sc_tl_curr_proc_info = saved;
    if (has_destroyed) {
        m_destroyed_imm_events.clear();
        m_has_destroyed_imm.store(false, std::memory_order_relaxed);
    }
    flush_notify_pushes();
}

void sc_mt_scheduler::flush_pending_batches() noexcept
{
    flush_worker_batches();
}

void sc_mt_scheduler::finish_update_phase(bool force_flush) noexcept
{
    tl_sched_fast_delta_simc = nullptr;
    tl_sched_fast_delta_vec = nullptr;
    tl_sched = nullptr;
    tl_worker_id = -1;

    // In 1T mode with no stop/trace/profiler, keep delta_evs in m_worker_batches[0]
    // for zero-copy direct triggering in trigger_events_batch_internal.
    if (SC_LIKELY_(!force_flush && m_worker_batches.size() == 1 &&
                   !m_has_cross_cancels.load(std::memory_order_relaxed))) {
        auto& wb = m_worker_batches[0];
        if (SC_UNLIKELY_(!wb.timed_entries.empty())) {
            for (const auto& te : wb.timed_entries) {
                heap_push(m_timed_heap, te);
            }
            wb.timed_entries.clear();
        }
        return;
    }
    flush_worker_batches();
}

bool sc_mt_scheduler::has_local_delta_events() const noexcept
{
    return m_worker_batches.size() == 1 && !m_worker_batches[0].delta_evs.empty();
}

void sc_mt_scheduler::flush_notify_pushes() noexcept
{
    m_batching_notify_pushes = false;
    const std::size_t nt = m_notify_thread_ptrs.size();
    if (nt > 0) {
        if (m_num_threads <= 1u) {
            if (m_threads_push.empty()) {
                m_threads_push_fast.insert(
                    m_threads_push_fast.end(),
                    m_notify_thread_ptrs.begin(),
                    m_notify_thread_ptrs.end());
            } else {
                flush_fast_threads_locked();
                for (uint64_t p : m_notify_thread_ptrs) {
                    m_threads_push.push_back(queued_thread{p, 0u});
                }
            }
            m_notify_thread_ptrs.clear();
        } else {
            flush_fast_threads_locked();
            for (std::size_t i = 0; i < nt; ++i) {
                m_threads_push.push_back(queued_thread{
                    m_notify_thread_ptrs[i], m_notify_thread_islands[i]});
            }
            m_notify_thread_ptrs.clear();
            m_notify_thread_islands.clear();
        }
    }
    const std::size_t nm = m_notify_method_ptrs.size();
    if (nm > 0) {
        for (uint64_t p : m_notify_method_ptrs) {
            m_methods_push.push_back(p);
        }
        m_notify_method_ptrs.clear();
    }
}

void sc_mt_scheduler::flush_worker_batches() noexcept
{
    const bool has_cross = m_has_cross_cancels.load(std::memory_order_acquire);

    // Zero-copy 1T fast path
    if (SC_LIKELY_(!has_cross && m_worker_batches.size() == 1)) {
        auto& wb = m_worker_batches[0];
        if (SC_LIKELY_(!wb.had_cancel)) {
            const std::size_t nd = wb.delta_evs.size();
            if (nd > 0) {
                const int base = static_cast<int>(m_delta_events.size());
                m_delta_events.insert(
                    m_delta_events.end(), wb.delta_evs.begin(), wb.delta_evs.end());
                sc_event** evs = wb.delta_evs.data();
                for (std::size_t i = 0; i < nd; ++i) {
                    evs[i]->m_delta_event_index = base + static_cast<int>(i);
                }
                wb.delta_evs.clear();
            }
            if (!wb.timed_entries.empty()) {
                for (const auto& te : wb.timed_entries) {
                    heap_push(m_timed_heap, te);
                }
                wb.timed_entries.clear();
            }
            return;
        }
    }

    // Deterministic order: worker 0, 1, ..., W-1
    for (auto& wb : m_worker_batches) {
        wb.had_cancel = false;
        for (sc_event* e : wb.delta_evs) {
            if (e == nullptr) {
                continue;
            }
            if (has_cross && m_cross_cancelled_events.find(e) != m_cross_cancelled_events.end()) {
                continue;
            }
            if (e->m_notify_type != sc_event::DELTA || e->m_delta_event_index != BUFFERED_DELTA_INDEX) {
                continue;
            }
            const int idx = static_cast<int>(m_delta_events.size());
            e->m_delta_event_index = idx;
            m_delta_events.push_back(e);
        }
        wb.delta_evs.clear();

        if (!wb.timed_entries.empty()) {
            for (const auto& te : wb.timed_entries) {
                heap_push(m_timed_heap, te);
            }
            wb.timed_entries.clear();
        }
    }

    if (has_cross) {
        m_cross_cancelled_events.clear();
        m_has_cross_cancels.store(false, std::memory_order_relaxed);
    }
}

uint64_t sc_mt_scheduler::resolve_island_id(sc_process_b* proc)
{
    const bool parallel = m_in_parallel_wave.load(std::memory_order_acquire);
    const std::size_t slot =
        (reinterpret_cast<std::uintptr_t>(proc) >> 5) & ISLAND_CACHE_MASK;
    if (!parallel && m_island_cache[slot].proc == proc) {
        return m_island_cache[slot].island;
    }

    conditional_lock lock(m_mutex, parallel);
    auto it = m_proc_to_island.find(proc);
    if (it != m_proc_to_island.end()) {
        if (!parallel) {
            m_island_cache[slot].proc = proc;
            m_island_cache[slot].island = it->second;
        }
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
    uint64_t island_id = 0;
    if (mod != nullptr) {
        auto mit = m_module_to_island.find(mod);
        if (mit != m_module_to_island.end()) {
            island_id = mit->second;
        } else {
            island_id = static_cast<uint64_t>(m_module_to_island.size() + 1);
            m_module_to_island.emplace(mod, island_id);
        }
    }
    m_proc_to_island.emplace(proc, island_id);
    if (!parallel) {
        m_island_cache[slot].proc = proc;
        m_island_cache[slot].island = island_id;
    }
    return island_id;
}

// ----------------------------------------------------------------------------
// Runnable Queues
// ----------------------------------------------------------------------------

void sc_mt_scheduler::clear_runnables()
{
    for (auto* t : m_async_staged_threads) {
        if (t) t->set_next_runnable(nullptr);
    }
    m_async_staged_threads.clear();
    for (auto* m : m_async_staged_methods) {
        if (m) m->set_next_runnable(nullptr);
    }
    m_async_staged_methods.clear();

    conditional_lock lock(m_mutex, m_in_parallel_wave.load(std::memory_order_acquire));
    for (uint64_t p : m_methods_pop) {
        if (p) reinterpret_cast<sc_method_handle>(static_cast<uintptr_t>(p))->set_next_runnable(nullptr);
    }
    m_methods_pop.clear();
    for (uint64_t p : m_methods_push) {
        if (p) reinterpret_cast<sc_method_handle>(static_cast<uintptr_t>(p))->set_next_runnable(nullptr);
    }
    m_methods_push.clear();
    for (const auto& qt : m_threads_pop) {
        if (qt.proc_ptr) reinterpret_cast<sc_thread_handle>(static_cast<uintptr_t>(qt.proc_ptr))->set_next_runnable(nullptr);
    }
    m_threads_pop.clear();
    for (const auto& qt : m_threads_push) {
        if (qt.proc_ptr) reinterpret_cast<sc_thread_handle>(static_cast<uintptr_t>(qt.proc_ptr))->set_next_runnable(nullptr);
    }
    m_threads_push.clear();
    for (uint64_t p : m_threads_push_fast) {
        if (p) reinterpret_cast<sc_thread_handle>(static_cast<uintptr_t>(p))->set_next_runnable(nullptr);
    }
    m_threads_push_fast.clear();
}

bool sc_mt_scheduler::runnable_is_empty() const
{
    if (!m_async_staged_threads.empty() || !m_async_staged_methods.empty()) {
        return false;
    }
    if (!m_step_cur_methods.empty() || !m_step_imm_methods.empty() || !m_step_imm_threads.empty()) {
        return false;
    }
    if (sc_simcontext::sched_cor_batch_has_pending()) {
        return false;
    }
    if (m_batching_notify_pushes &&
        (!m_notify_thread_ptrs.empty() || !m_notify_method_ptrs.empty())) {
        return false;
    }
    conditional_lock lock(m_mutex, m_in_parallel_wave.load(std::memory_order_acquire));
    return core_runnable_empty_locked();
}

void sc_mt_scheduler::push_method(sc_method_handle method_h, bool front)
{
    if (SC_UNLIKELY_(g_sc_async_mt_active.load(std::memory_order_relaxed))) {
        method_h->set_next_runnable(queued_method_sentinel());
        int32_t target_w = resolve_worker_id(static_cast<sc_process_b*>(method_h));
        if (tl_sched == this && tl_worker_id == target_w) {
            m_async_workers[static_cast<std::size_t>(target_w)]->local_methods.push_back(method_h);
        } else {
            async_push_remote_method(target_w, method_h);
        }
        return;
    }
    if (SC_UNLIKELY_((m_mode == 3u || m_mode == 4u) && m_num_threads >= 2u && !m_batching_notify_pushes)) {
        method_h->set_next_runnable(queued_method_sentinel());
        if (front) {
            m_async_staged_methods.insert(m_async_staged_methods.begin(), method_h);
        } else {
            m_async_staged_methods.push_back(method_h);
        }
        return;
    }
    sc_simcontext::sched_cor_batch_mark_methods();
    if (SC_LIKELY_(m_batching_notify_pushes && !front)) {
        method_h->set_next_runnable(queued_method_sentinel());
        m_notify_method_ptrs.push_back(
            static_cast<uint64_t>(reinterpret_cast<uintptr_t>(method_h)));
        return;
    }
    if (SC_LIKELY_(m_in_step_1t_eval && !front && m_num_threads <= 1u)) {
        method_h->set_next_runnable(queued_method_sentinel());
        m_step_imm_methods.push_back(
            static_cast<uint64_t>(reinterpret_cast<uintptr_t>(method_h)));
        return;
    }
    m_saw_slow_push = true;
    conditional_lock lock(m_mutex, m_in_parallel_wave.load(std::memory_order_acquire));
    method_h->set_next_runnable(queued_method_sentinel());
    const uint64_t ptr = static_cast<uint64_t>(reinterpret_cast<uintptr_t>(method_h));
    if (front) {
        m_methods_push.push_front(ptr);
    } else {
        m_methods_push.push_back(ptr);
    }
}

void sc_mt_scheduler::execute_method_next(sc_method_handle method_h)
{
    sc_simcontext::sched_cor_batch_mark_methods();
    m_saw_slow_push = true;
    conditional_lock lock(m_mutex, m_in_parallel_wave.load(std::memory_order_acquire));
    method_h->set_next_runnable(queued_method_sentinel());
    const uint64_t ptr = static_cast<uint64_t>(reinterpret_cast<uintptr_t>(method_h));
    m_methods_pop.push_front(ptr);
}

void sc_mt_scheduler::remove_method(sc_method_handle method_h)
{
    const uint64_t ptr = static_cast<uint64_t>(reinterpret_cast<uintptr_t>(method_h));
    if (m_in_step_1t_eval) {
        bool found_local = false;
        for (uint64_t& mp : m_step_cur_methods) {
            if (mp == ptr) { mp = 0u; found_local = true; }
        }
        for (uint64_t& mp : m_step_imm_methods) {
            if (mp == ptr) { mp = 0u; found_local = true; }
        }
        if (found_local) {
            method_h->set_next_runnable(nullptr);
            return;
        }
    }
    m_saw_slow_push = true;
    conditional_lock lock(m_mutex, m_in_parallel_wave.load(std::memory_order_acquire));
    if (!deque_remove_u64(m_methods_push, ptr)) {
        (void)deque_remove_u64(m_methods_pop, ptr);
    }
    method_h->set_next_runnable(nullptr);
}

sc_method_handle sc_mt_scheduler::pop_method()
{
    conditional_lock lock(m_mutex, m_in_parallel_wave.load(std::memory_order_acquire));
    if (m_methods_pop.empty()) {
        return nullptr;
    }
    const uint64_t ptr = m_methods_pop.front();
    m_methods_pop.pop_front();
    m_stat_method_wakeups++;
    auto* m = reinterpret_cast<sc_method_handle>(static_cast<uintptr_t>(ptr));
    m->set_next_runnable(nullptr);
    return m;
}

void sc_mt_scheduler::push_thread(sc_thread_handle thread_h, bool front)
{
    if (SC_UNLIKELY_(g_sc_async_mt_active.load(std::memory_order_relaxed))) {
        thread_h->set_next_runnable(queued_thread_sentinel());
        int32_t target_w = resolve_worker_id(static_cast<sc_process_b*>(thread_h));
        if (tl_sched == this && tl_worker_id == target_w) {
            m_async_workers[static_cast<std::size_t>(target_w)]->local_runnable.push_back(thread_h);
        } else {
            async_push_remote_thread(target_w, thread_h);
        }
        return;
    }
    if (SC_UNLIKELY_((m_mode == 3u || m_mode == 4u) && m_num_threads >= 2u && !m_batching_notify_pushes)) {
        thread_h->set_next_runnable(queued_thread_sentinel());
        if (front) {
            m_async_staged_threads.insert(m_async_staged_threads.begin(), thread_h);
        } else {
            m_async_staged_threads.push_back(thread_h);
        }
        return;
    }
    if (SC_LIKELY_(m_batching_notify_pushes && !front)) {
        thread_h->set_next_runnable(queued_thread_sentinel());
        m_notify_thread_ptrs.push_back(
            static_cast<uint64_t>(reinterpret_cast<uintptr_t>(thread_h)));
        if (m_num_threads >= 2u) {
            m_notify_thread_islands.push_back(resolve_island_id(thread_h));
        }
        return;
    }
    if (!front && m_num_threads <= 1u && sc_simcontext::sched_cor_batch_push_next_wave(thread_h)) {
        return;
    }
    if (SC_LIKELY_(m_in_step_1t_eval && !front && m_num_threads <= 1u)) {
        thread_h->set_next_runnable(queued_thread_sentinel());
        m_step_imm_threads.push_back(
            static_cast<uint64_t>(reinterpret_cast<uintptr_t>(thread_h)));
        return;
    }
    m_saw_slow_push = true;
    const uint64_t island_id = (m_num_threads >= 2u) ? resolve_island_id(thread_h) : 0u;
    conditional_lock lock(m_mutex, m_in_parallel_wave.load(std::memory_order_acquire));
    thread_h->set_next_runnable(queued_thread_sentinel());
    const uint64_t ptr = static_cast<uint64_t>(reinterpret_cast<uintptr_t>(thread_h));
    if (!front && island_id == 0u && m_threads_push.empty()) {
        m_threads_push_fast.push_back(ptr);
    } else {
        flush_fast_threads_locked();
        if (front) {
            m_threads_push.push_front(queued_thread{ptr, island_id});
        } else {
            m_threads_push.push_back(queued_thread{ptr, island_id});
        }
    }
}

void sc_mt_scheduler::execute_thread_next(sc_thread_handle thread_h)
{
    if (sc_simcontext::sched_cor_batch_push_priority(thread_h)) {
        return;
    }
    m_saw_slow_push = true;
    const uint64_t island_id = (m_num_threads >= 2u) ? resolve_island_id(thread_h) : 0u;
    conditional_lock lock(m_mutex, m_in_parallel_wave.load(std::memory_order_acquire));
    thread_h->set_next_runnable(queued_thread_sentinel());
    const uint64_t ptr = static_cast<uint64_t>(reinterpret_cast<uintptr_t>(thread_h));
    m_threads_pop.push_front(queued_thread{ptr, island_id});
}

void sc_mt_scheduler::remove_thread(sc_thread_handle thread_h)
{
    sc_simcontext::sched_cor_batch_remove(thread_h);
    const uint64_t ptr = static_cast<uint64_t>(reinterpret_cast<uintptr_t>(thread_h));
    if (m_in_step_1t_eval) {
        bool found_local = false;
        for (uint64_t& tp : m_xfer_threads) {
            if (tp == ptr) { tp = 0u; found_local = true; }
        }
        for (uint64_t& tp : m_step_imm_threads) {
            if (tp == ptr) { tp = 0u; found_local = true; }
        }
        if (found_local) {
            thread_h->set_next_runnable(nullptr);
            return;
        }
    }
    m_saw_slow_push = true;
    conditional_lock lock(m_mutex, m_in_parallel_wave.load(std::memory_order_acquire));
    flush_fast_threads_locked();
    auto remove_qt = [](std::deque<queued_thread>& d, uint64_t target) -> bool {
        for (auto it = d.begin(); it != d.end(); ++it) {
            if (it->proc_ptr == target) {
                d.erase(it);
                return true;
            }
        }
        return false;
    };
    if (!remove_qt(m_threads_push, ptr)) {
        (void)remove_qt(m_threads_pop, ptr);
    }
    thread_h->set_next_runnable(nullptr);
}

sc_thread_handle sc_mt_scheduler::pop_thread()
{
    conditional_lock lock(m_mutex, m_in_parallel_wave.load(std::memory_order_acquire));
    if (m_threads_pop.empty()) {
        return nullptr;
    }
    const uint64_t ptr = m_threads_pop.front().proc_ptr;
    m_threads_pop.pop_front();
    m_stat_thread_wakeups++;
    auto* t = reinterpret_cast<sc_thread_handle>(static_cast<uintptr_t>(ptr));
    t->set_next_runnable(nullptr);
    return t;
}

// ----------------------------------------------------------------------------
// Delta Events
// ----------------------------------------------------------------------------

int sc_mt_scheduler::add_delta_event(sc_event* e)
{
    if (SC_UNLIKELY_(g_sc_async_mt_active.load(std::memory_order_relaxed))) {
        if (tl_sched == this && tl_worker_id >= 0) {
            m_async_workers[static_cast<std::size_t>(tl_worker_id)]->local_delta_evs.push_back(e);
            return BUFFERED_DELTA_INDEX;
        }
        async_forward_event(e, (1ULL << m_async_workers.size()) - 1ULL, nullptr);
        return BUFFERED_DELTA_INDEX;
    }
    if (tl_sched == this && tl_worker_id >= 0) {
        if (m_has_cross_cancels.load(std::memory_order_acquire)) {
            sc_scoped_lock clk(m_cancel_mutex);
            m_cross_cancelled_events.erase(e);
        }
        m_worker_batches[static_cast<std::size_t>(tl_worker_id)].delta_evs.push_back(e);
        return BUFFERED_DELTA_INDEX;
    }
    m_saw_slow_push = true;
    conditional_lock lock(m_mutex, m_in_parallel_wave.load(std::memory_order_acquire));
    const int idx = static_cast<int>(m_delta_events.size());
    m_delta_events.push_back(e);
    return idx;
}

void sc_mt_scheduler::remove_delta_event(sc_event* e)
{
    int idx = e->m_delta_event_index;
    if (SC_UNLIKELY_(g_sc_async_mt_active.load(std::memory_order_relaxed) && idx == BUFFERED_DELTA_INDEX)) {
        if (tl_sched == this && tl_worker_id >= 0) {
            auto& vec = m_async_workers[static_cast<std::size_t>(tl_worker_id)]->local_delta_evs;
            for (std::size_t i = vec.size(); i > 0; --i) {
                if (vec[i - 1] == e) {
                    vec[i - 1] = nullptr;
                    break;
                }
            }
        }
        e->m_delta_event_index = -1;
        return;
    }
    if (idx == BUFFERED_DELTA_INDEX) {
        bool found_local = false;
        int32_t slot_id = (tl_sched == this && tl_worker_id >= 0)
                              ? tl_worker_id
                              : (m_worker_batches.size() == 1 ? 0 : -1);
        if (slot_id >= 0) {
            auto& wb = m_worker_batches[static_cast<std::size_t>(slot_id)];
            wb.had_cancel = true;
            auto& vec = wb.delta_evs;
            for (std::size_t i = vec.size(); i > 0; --i) {
                if (vec[i - 1] == e) {
                    vec[i - 1] = nullptr;
                    found_local = true;
                    break;
                }
            }
        }
        if (!found_local) {
            sc_scoped_lock clk(m_cancel_mutex);
            m_cross_cancelled_events.insert(e);
            m_has_cross_cancels.store(true, std::memory_order_release);
        }
        e->m_delta_event_index = -1;
        return;
    }
    conditional_lock lock(m_mutex, m_in_parallel_wave.load(std::memory_order_acquire));
    if (idx >= 0 && static_cast<std::size_t>(idx) < m_delta_events.size() &&
        m_delta_events[static_cast<std::size_t>(idx)] == e) {
        const std::size_t last = m_delta_events.size() - 1u;
        if (static_cast<std::size_t>(idx) != last) {
            sc_event* moved = m_delta_events[last];
            m_delta_events[static_cast<std::size_t>(idx)] = moved;
            moved->m_delta_event_index = idx;
        }
        m_delta_events.pop_back();
    }
    e->m_delta_event_index = -1;
}

bool sc_mt_scheduler::delta_events_pending() const
{
    if (m_worker_batches.size() == 1 && !m_worker_batches[0].delta_evs.empty()) {
        for (sc_event* e : m_worker_batches[0].delta_evs) {
            if (e != nullptr) {
                return true;
            }
        }
    } else if (tl_sched == this && tl_worker_id >= 0) {
        const auto& vec = m_worker_batches[static_cast<std::size_t>(tl_worker_id)].delta_evs;
        for (sc_event* e : vec) {
            if (e != nullptr) {
                return true;
            }
        }
    }
    conditional_lock lock(m_mutex, m_in_parallel_wave.load(std::memory_order_acquire));
    return !m_delta_events.empty();
}

void sc_mt_scheduler::drain_delta_events()
{
    const bool already_batching = m_batching_notify_pushes;
    std::vector<sc_event*> evs;
    evs.swap(m_delta_events);
    if (!evs.empty()) {
        (void)trigger_events_batch_internal(evs, /*inc_delta=*/false);
    }
    if ((m_mode == 3u || m_mode == 4u) && m_num_threads >= 2u && !already_batching) {
        m_batching_notify_pushes = false;
        for (uint64_t p : m_notify_thread_ptrs) {
            m_async_staged_threads.push_back(
                reinterpret_cast<sc_thread_handle>(static_cast<uintptr_t>(p)));
        }
        for (uint64_t p : m_notify_method_ptrs) {
            m_async_staged_methods.push_back(
                reinterpret_cast<sc_method_handle>(static_cast<uintptr_t>(p)));
        }
        m_notify_thread_ptrs.clear();
        m_notify_thread_islands.clear();
        m_notify_method_ptrs.clear();
    }
}

// ----------------------------------------------------------------------------
// Timed Events
// ----------------------------------------------------------------------------

void sc_mt_scheduler::add_timed_event(sc_event_timed* et)
{
    const uint64_t t_val = et->notify_time().value();
    if (SC_LIKELY_(!g_sc_mt_wave_active.load(std::memory_order_relaxed))) {
        // 1T / coordinator fast path: single relaxed load, push directly into m_timed_heap!
        heap_push(m_timed_heap, timed_entry{t_val, et});
        return;
    }
    if (g_sc_quantum_mt_active.load(std::memory_order_relaxed)) {
        if (tl_sched == this && tl_worker_id >= 0) {
            auto* aw = m_async_workers[static_cast<std::size_t>(tl_worker_id)];
            heap_push(aw->local_timed_heap, timed_entry{t_val, et});
            return;
        }
    }
    if (g_sc_async_mt_active.load(std::memory_order_relaxed)) {
        if (tl_sched == this && tl_worker_id >= 0) {
            auto* aw = m_async_workers[static_cast<std::size_t>(tl_worker_id)];
            aw->timed_entries.push_back(timed_entry{t_val, et});
            return;
        }
    }
    if (tl_sched == this && tl_worker_id >= 0) {
        m_worker_batches[static_cast<std::size_t>(tl_worker_id)].timed_entries.push_back(
            timed_entry{t_val, et});
        return;
    }
    sc_scoped_lock lock(m_mutex);
    heap_push(m_timed_heap, timed_entry{t_val, et});
}

bool sc_mt_scheduler::next_time(sc_time& result) const
{
    bool found = false;
    sc_time best;

    if (m_pending_timestep_et != nullptr && m_pending_timestep_et->event() != nullptr) {
        best = m_pending_timestep_et->notify_time();
        found = true;
    }

    if (tl_sched == this && tl_worker_id >= 0) {
        const auto& wb = m_worker_batches[static_cast<std::size_t>(tl_worker_id)];
        for (const auto& te : wb.timed_entries) {
            if (te.et->event() != nullptr) {
                sc_time tt = sc_time::from_value(te.time);
                if (!found || tt < best) {
                    best = tt;
                    found = true;
                }
            }
        }
    }

    conditional_lock lock(m_mutex, m_in_parallel_wave.load(std::memory_order_acquire));
    while (!m_timed_heap.empty()) {
        sc_event_timed* et = m_timed_heap[0].et;
        if (et->event() != nullptr) {
            sc_time tt = sc_time::from_value(m_timed_heap[0].time);
            if (!found || tt < best) {
                best = tt;
                found = true;
            }
            break;
        }
        (void)heap_pop(m_timed_heap);
        delete et;
    }
    if (found) {
        result = best;
        return true;
    }
    return false;
}

bool sc_mt_scheduler::trigger_timed_events_at(const sc_time& t)
{
    const uint64_t target = t.value();
    m_batching_notify_pushes = true;
    if (m_num_threads <= 1u) {
        tl_sched_fast_notify_simc = m_simc;
        tl_sched_fast_notify_threads = &m_notify_thread_ptrs;
        tl_sched_fast_notify_methods = &m_notify_method_ptrs;
    }
    try {
        while (!m_timed_heap.empty() && m_timed_heap[0].time == target) {
            sc_event_timed* et = heap_pop(m_timed_heap).et;
            sc_event* e = et->event();
            delete et;
            if (e != nullptr) {
                e->trigger();
            }
        }
    } catch (...) {
        tl_sched_fast_notify_simc = nullptr;
        tl_sched_fast_notify_threads = nullptr;
        flush_notify_pushes();
        throw;
    }
    tl_sched_fast_notify_simc = nullptr;
    tl_sched_fast_notify_threads = nullptr;
    const bool woke_any = !m_notify_thread_ptrs.empty() || !m_notify_method_ptrs.empty();
    flush_notify_pushes();
    return woke_any;
}

// ----------------------------------------------------------------------------
// Top-Level Crunch & Simulate Entry Points
// ----------------------------------------------------------------------------

void sc_mt_scheduler::crunch(bool once)
{
    if ((m_mode == 3u || m_mode == 4u) && m_num_threads >= 2u) {
        if (once) {
            crunch_async_once();
        } else {
            crunch_async();
        }
        return;
    }
    ensure_worker_pool();
    if (m_mt_pool_ready) {
        (void)crunch_mt(once);
    } else {
        (void)crunch_1t(once, /*start_empty_eval=*/-1);
    }
}

void sc_mt_scheduler::simulate(const sc_time& until_t)
{
    if (m_mode == 4u && m_num_threads >= 2u) {
        simulate_quantum(until_t);
        return;
    }
    if (m_mode == 3u && m_num_threads >= 2u) {
        simulate_async(until_t);
        return;
    }
    ensure_worker_pool();
    if (m_mt_pool_ready) {
        simulate_mt(until_t);
    } else {
        simulate_1t(until_t);
    }
}

// ----------------------------------------------------------------------------
// Timestep-Synchronized Pinned-Worker MT Engine (SC_MT_MODE=async)
// ----------------------------------------------------------------------------

void sc_mt_scheduler::assign_async_workers()
{
    const uint32_t w = static_cast<uint32_t>(m_async_workers.size());
    if (w == 0u) return;

    auto discover_proc = [this](sc_process_b* proc) {
        if (proc == nullptr) return;
        if (m_proc_to_island.find(proc) != m_proc_to_island.end()) return;
        const sc_module* mod = nullptr;
        sc_object* obj = proc->get_parent_object();
        while (obj != nullptr) {
            if (auto* m = dynamic_cast<sc_module*>(obj)) {
                mod = m;
                break;
            }
            obj = obj->get_parent_object();
        }
        uint64_t island_id = 0;
        if (mod != nullptr) {
            auto mit = m_module_to_island.find(mod);
            if (mit != m_module_to_island.end()) {
                island_id = mit->second;
            } else {
                island_id = static_cast<uint64_t>(m_module_to_island.size() + 1);
                m_module_to_island.emplace(mod, island_id);
            }
        }
        m_proc_to_island.emplace(proc, island_id);
    };
    for (sc_thread_handle th : m_async_staged_threads) discover_proc(static_cast<sc_process_b*>(th));
    for (sc_method_handle mh : m_async_staged_methods) discover_proc(static_cast<sc_process_b*>(mh));

    std::unordered_map<uint64_t, const sc_module*> island_to_mod;
    std::unordered_map<uint64_t, std::size_t> island_proc_count;
    for (const auto& kv : m_module_to_island) {
        island_to_mod[kv.second] = kv.first;
    }
    std::size_t total_procs = 0;
    for (const auto& kv : m_proc_to_island) {
        island_proc_count[kv.second]++;
        total_procs++;
    }

    std::vector<uint64_t> islands;
    islands.reserve(m_module_to_island.size() + 1);
    for (const auto& kv : m_module_to_island) {
        islands.push_back(kv.second);
    }
    std::sort(islands.begin(), islands.end());
    islands.erase(std::unique(islands.begin(), islands.end()), islands.end());

    const std::size_t n = islands.size();
    m_island_to_worker.clear();
    m_island_to_worker[0] = 0;

    if (m_partition_mode == 0u && n >= w) {
        std::unordered_map<uint64_t, std::vector<const sc_module*>> chains;
        std::size_t max_depth = 0;
        for (uint64_t isl : islands) {
            std::vector<const sc_module*> ch;
            const sc_object* obj = island_to_mod[isl];
            while (obj != nullptr) {
                if (auto* m = dynamic_cast<const sc_module*>(obj)) {
                    ch.push_back(m);
                }
                obj = obj->get_parent_object();
            }
            std::reverse(ch.begin(), ch.end());
            if (ch.size() > max_depth) max_depth = ch.size();
            chains.emplace(isl, std::move(ch));
        }

        std::size_t chosen_depth = max_depth > 0 ? max_depth - 1 : 0;
        for (std::size_t d = 0; d < max_depth; ++d) {
            std::unordered_map<const sc_module*, std::size_t> grp_procs;
            for (uint64_t isl : islands) {
                const auto& ch = chains[isl];
                const sc_module* key = ch.empty() ? nullptr : ch[std::min(d, ch.size() - 1)];
                grp_procs[key] += island_proc_count[isl];
            }
            std::size_t max_grp = 0;
            for (const auto& g : grp_procs) {
                if (g.second > max_grp) max_grp = g.second;
            }
            if (grp_procs.size() >= w && (max_grp * 100 <= total_procs * 55 || d + 1 == max_depth)) {
                chosen_depth = d;
                break;
            }
        }

        if (chosen_depth == 0 && max_depth <= 1) {
            for (std::size_t i = 0; i < n; ++i) {
                m_island_to_worker[islands[i]] = static_cast<int32_t>((i * w) / n);
            }
        } else {
            struct SubsysGroup {
                const sc_module* key;
                std::size_t      procs;
                uint64_t         first_island;
                std::vector<uint64_t> member_islands;
            };
            std::unordered_map<const sc_module*, std::size_t> key_to_idx;
            std::vector<SubsysGroup> groups;
            for (uint64_t isl : islands) {
                const auto& ch = chains[isl];
                const sc_module* key = ch.empty() ? nullptr : ch[std::min(chosen_depth, ch.size() - 1)];
                auto it = key_to_idx.find(key);
                if (it == key_to_idx.end()) {
                    key_to_idx[key] = groups.size();
                    groups.push_back(SubsysGroup{key, island_proc_count[isl], isl, {isl}});
                } else {
                    auto& g = groups[it->second];
                    g.procs += island_proc_count[isl];
                    g.member_islands.push_back(isl);
                }
            }
            std::sort(groups.begin(), groups.end(), [](const SubsysGroup& a, const SubsysGroup& b) {
                if (a.procs != b.procs) return a.procs > b.procs;
                return a.first_island < b.first_island;
            });

            std::vector<std::vector<std::string>> map_rules;
            if (const char* sm = getenv_sched("SC_MT_SUBSYS_MAP", "SC_BLOOD_SUBSYS_MAP")) {
                std::string s(sm);
                std::size_t pos = 0;
                while (pos <= s.size()) {
                    std::size_t semi = s.find(';', pos);
                    std::string part = (semi == std::string::npos) ? s.substr(pos) : s.substr(pos, semi - pos);
                    std::vector<std::string> toks;
                    std::size_t cpos = 0;
                    while (cpos <= part.size()) {
                        std::size_t comma = part.find(',', cpos);
                        std::string tok = (comma == std::string::npos) ? part.substr(cpos) : part.substr(cpos, comma - cpos);
                        if (!tok.empty()) toks.push_back(tok);
                        if (comma == std::string::npos) break;
                        cpos = comma + 1;
                    }
                    map_rules.push_back(std::move(toks));
                    if (semi == std::string::npos) break;
                    pos = semi + 1;
                }
            }

            std::vector<std::size_t> worker_load(w, 0);
            auto match_rules = [&](const char* full_name, uint32_t& out_w) -> bool {
                if (map_rules.empty() || full_name == nullptr) return false;
                const char* dot = std::strrchr(full_name, '.');
                const char* leaf = (dot != nullptr) ? (dot + 1) : full_name;
                std::size_t best_len = 0;
                uint32_t winner = 0;
                for (uint32_t wi = 0; wi < w && wi < map_rules.size(); ++wi) {
                    for (const auto& tok : map_rules[wi]) {
                        if (std::strcmp(leaf, tok.c_str()) == 0) {
                            out_w = wi;
                            return true;
                        }
                        if (tok.size() > best_len && std::strstr(leaf, tok.c_str()) != nullptr) {
                            best_len = tok.size();
                            winner = wi;
                        }
                    }
                }
                if (best_len > 0) {
                    out_w = winner;
                    return true;
                }
                for (uint32_t wi = 0; wi < w && wi < map_rules.size(); ++wi) {
                    for (const auto& tok : map_rules[wi]) {
                        if (tok.size() > best_len && std::strstr(full_name, tok.c_str()) != nullptr) {
                            best_len = tok.size();
                            winner = wi;
                        }
                    }
                }
                if (best_len > 0) {
                    out_w = winner;
                    return true;
                }
                return false;
            };
            for (const auto& g : groups) {
                uint32_t grp_w = 0;
                bool grp_matched = match_rules(g.key ? g.key->name() : nullptr, grp_w);
                if (!grp_matched) {
                    for (uint32_t wi = 1; wi < w; ++wi) {
                        if (worker_load[wi] < worker_load[grp_w]) grp_w = wi;
                    }
                }
                bool split_any = false;
                if (!map_rules.empty()) {
                    for (uint64_t isl : g.member_islands) {
                        const sc_module* lm = island_to_mod[isl];
                        uint32_t mw = grp_w;
                        if (lm != nullptr && match_rules(lm->name(), mw) && mw != grp_w) {
                            split_any = true;
                        }
                        worker_load[mw] += island_proc_count[isl];
                        m_island_to_worker[isl] = static_cast<int32_t>(mw);
                        if (m_async_stats && mw != grp_w) {
                            std::fprintf(stderr, "  [subsys override] W%u <= %s (%zu procs)\n",
                                mw, lm ? lm->name() : "<root>", island_proc_count[isl]);
                        }
                    }
                } else {
                    worker_load[grp_w] += g.procs;
                    for (uint64_t isl : g.member_islands) {
                        m_island_to_worker[isl] = static_cast<int32_t>(grp_w);
                    }
                }
                if (m_async_stats) {
                    std::fprintf(stderr, "  [subsys depth=%zu] W%u <= %s (%zu procs, %zu modules%s)\n",
                        chosen_depth, grp_w, g.key ? g.key->name() : "<root>",
                        g.procs, g.member_islands.size(), split_any ? ", split" : "");
                }
            }
        }
    } else {
        for (std::size_t i = 0; i < n; ++i) {
            int32_t wid = (m_partition_mode == 2u)
                ? static_cast<int32_t>(i % w)
                : static_cast<int32_t>((i * w) / (n > 0 ? n : 1));
            m_island_to_worker[islands[i]] = wid;
        }
    }

    m_proc_to_worker.clear();
    for (std::size_t i = 0; i < PROC_WORKER_CACHE_SIZE; ++i) {
        m_proc_worker_cache[i].proc.store(nullptr, std::memory_order_relaxed);
        m_proc_worker_cache[i].worker = 0;
    }
    for (const auto& kv : m_proc_to_island) {
        auto it = m_island_to_worker.find(kv.second);
        int32_t wid = (it != m_island_to_worker.end()) ? it->second : static_cast<int32_t>(kv.second % w);
        m_proc_to_worker[kv.first] = wid;
        std::size_t base = (reinterpret_cast<std::uintptr_t>(kv.first) >> 5) & PROC_WORKER_CACHE_MASK;
        for (std::size_t step = 0; step < 32; ++step) {
            auto& sl = m_proc_worker_cache[(base + step) & PROC_WORKER_CACHE_MASK];
            if (sl.proc.load(std::memory_order_relaxed) == nullptr) {
                sl.worker = wid;
                sl.proc.store(kv.first, std::memory_order_release);
                break;
            }
        }
    }
    m_async_assigned = (n > 0);
}

void sc_mt_scheduler::ensure_async_pool()
{
    if (m_async_pool_ready) {
        return;
    }
    const uint32_t w = m_num_threads > 32u ? 32u : m_num_threads;
    m_spsc_rings.reset(new spsc_ring[static_cast<std::size_t>(w) * static_cast<std::size_t>(w)]);
    m_proc_worker_cache.reset(new proc_worker_slot[PROC_WORKER_CACHE_SIZE]);
    m_ev_route_table.reset(new ev_route_slot[EV_ROUTE_SIZE]);
    m_async_workers.resize(w, nullptr);
    for (uint32_t i = 0; i < w; ++i) {
        auto* aw = new async_worker();
        aw->local_runnable.reserve(128);
        aw->cur_run.reserve(128);
        aw->local_methods.reserve(32);
        aw->cur_methods.reserve(32);
        aw->local_delta_evs.reserve(128);
        aw->tmp_evs.reserve(128);
        aw->local_imm_evs.reserve(32);
        aw->tmp_imm.reserve(32);
        aw->timed_entries.reserve(64);
        aw->local_timed_heap.reserve(64);
        aw->inbox_evs.reserve(64);
        aw->inbox_threads.reserve(64);
        aw->inbox_methods.reserve(16);
        aw->drain_evs.reserve(64);
        aw->drain_threads.reserve(64);
        aw->drain_methods.reserve(16);
        m_async_workers[i] = aw;
    }
    if (parse_stats_enabled()) {
        m_async_stats = true;
    }
    assign_async_workers();

    m_async_shutdown.store(false, std::memory_order_release);
    m_async_threads.reserve(w - 1u);
    for (uint32_t i = 1u; i < w; ++i) {
        const int32_t my_w = static_cast<int32_t>(i);
        m_async_threads.emplace_back([this, my_w]() {
            tl_sched = this;
            tl_worker_id = my_w;
            uint64_t last_gen = 0;
            while (true) {
                uint64_t gen = m_async_wave_gen.load(std::memory_order_acquire);
                if (gen == last_gen) {
                    for (int sp = 0; sp < 8000; ++sp) {
                        gen = m_async_wave_gen.load(std::memory_order_acquire);
                        if (gen != last_gen || m_async_shutdown.load(std::memory_order_acquire)) {
                            break;
                        }
                        cpu_pause();
                    }
                }
                if (gen == last_gen) {
                    if (m_async_shutdown.load(std::memory_order_acquire)) {
                        break;
                    }
                    m_async_sleeping.fetch_add(1u, std::memory_order_seq_cst);
                    {
                        std::unique_lock<std::mutex> lk(m_async_sleep_mtx);
                        m_async_sleep_cv.wait(lk, [&]() {
                            return m_async_wave_gen.load(std::memory_order_acquire) != last_gen ||
                                   m_async_shutdown.load(std::memory_order_acquire);
                        });
                    }
                    m_async_sleeping.fetch_sub(1u, std::memory_order_seq_cst);
                    gen = m_async_wave_gen.load(std::memory_order_acquire);
                    if (gen == last_gen && m_async_shutdown.load(std::memory_order_acquire)) {
                        break;
                    }
                }
                last_gen = gen;
                if (m_mode == 4u && g_sc_quantum_mt_active.load(std::memory_order_acquire)) {
                    quantum_run_worker(my_w);
                } else {
                    async_run_worker_timestep(my_w);
                }
                m_async_workers[static_cast<std::size_t>(my_w)]->done_gen.store(gen, std::memory_order_release);
            }
            tl_sched = nullptr;
            tl_worker_id = -1;
        });
    }
    m_async_pool_ready = true;
}

void sc_mt_scheduler::report_async_stats() const noexcept
{
    if (!m_async_stats || m_async_workers.empty()) {
        return;
    }
    std::fprintf(stderr,
        "=== SC_MT_STATS (W=%zu timesteps=%llu waves=%llu updates=%llu) ===\n",
        m_async_workers.size(),
        static_cast<unsigned long long>(m_async_timestep_count),
        static_cast<unsigned long long>(m_async_wave_count),
        static_cast<unsigned long long>(m_async_update_count));
    for (std::size_t i = 0; i < m_async_workers.size(); ++i) {
        const auto* aw = m_async_workers[i];
        std::fprintf(stderr,
            "  W%zu: batches=%llu threads=%llu local_evs=%llu priv_evs=%llu remote_sent=%llu inbox_evs=%llu spins=%llu local_ts=%llu q_waits=%llu\n",
            i,
            static_cast<unsigned long long>(aw->stat_batches),
            static_cast<unsigned long long>(aw->stat_threads),
            static_cast<unsigned long long>(aw->stat_local_evs),
            static_cast<unsigned long long>(aw->stat_private_evs),
            static_cast<unsigned long long>(aw->stat_remote_sent),
            static_cast<unsigned long long>(aw->stat_inbox_evs),
            static_cast<unsigned long long>(aw->stat_spin_iters),
            static_cast<unsigned long long>(aw->stat_local_timesteps),
            static_cast<unsigned long long>(aw->stat_quantum_waits));
    }
}

void sc_mt_scheduler::shutdown_async_pool()
{
    if (!m_async_pool_ready) {
        return;
    }
    m_async_shutdown.store(true, std::memory_order_seq_cst);
    {
        std::lock_guard<std::mutex> lk(m_async_sleep_mtx);
    }
    m_async_sleep_cv.notify_all();
    for (auto& th : m_async_threads) {
        if (th.joinable()) {
            th.join();
        }
    }
    m_async_threads.clear();
    for (auto* aw : m_async_workers) {
        for (const auto& te : aw->timed_entries) delete te.et;
        for (const auto& te : aw->local_timed_heap) delete te.et;
        delete aw;
    }
    m_async_workers.clear();
    m_async_pool_ready = false;
}

int32_t sc_mt_scheduler::resolve_worker_id(sc_process_b* proc) noexcept
{
    const uint32_t w = static_cast<uint32_t>(m_async_workers.size());
    if (SC_UNLIKELY_(w <= 1u || proc == nullptr)) {
        return 0;
    }
    const std::size_t base = (reinterpret_cast<std::uintptr_t>(proc) >> 5) & PROC_WORKER_CACHE_MASK;
    for (std::size_t step = 0; step < 32; ++step) {
        const auto& sl = m_proc_worker_cache[(base + step) & PROC_WORKER_CACHE_MASK];
        sc_process_b* cur = sl.proc.load(std::memory_order_acquire);
        if (SC_LIKELY_(cur == proc)) {
            return sl.worker;
        }
        if (cur == nullptr) {
            break;
        }
    }
    sc_scoped_lock lock(m_mutex);
    int32_t wid = 0;
    auto it = m_proc_to_worker.find(proc);
    if (it != m_proc_to_worker.end()) {
        wid = it->second;
    } else {
        const sc_module* mod = nullptr;
        sc_object* obj = proc->get_parent_object();
        while (obj != nullptr) {
            if (auto* m = dynamic_cast<sc_module*>(obj)) {
                mod = m;
                break;
            }
            obj = obj->get_parent_object();
        }
        uint64_t island_id = 0;
        if (mod != nullptr) {
            auto mit = m_module_to_island.find(mod);
            if (mit != m_module_to_island.end()) {
                island_id = mit->second;
            } else {
                island_id = static_cast<uint64_t>(m_module_to_island.size() + 1);
                m_module_to_island.emplace(mod, island_id);
            }
        }
        auto wit = m_island_to_worker.find(island_id);
        wid = (wit != m_island_to_worker.end())
            ? wit->second
            : static_cast<int32_t>(island_id % w);
        m_island_to_worker[island_id] = wid;
        m_proc_to_island[proc] = island_id;
        m_proc_to_worker[proc] = wid;
    }
    for (std::size_t step = 0; step < 32; ++step) {
        auto& sl = m_proc_worker_cache[(base + step) & PROC_WORKER_CACHE_MASK];
        sc_process_b* cur = sl.proc.load(std::memory_order_relaxed);
        if (cur == proc) {
            break;
        }
        if (cur == nullptr) {
            sl.worker = wid;
            sl.proc.store(proc, std::memory_order_release);
            break;
        }
    }
    return wid;
}

uint64_t sc_mt_scheduler::get_event_workers(sc_event* e, uint64_t observed_mask) noexcept
{
    const uint64_t all_mask = (1ULL << m_async_workers.size()) - 1ULL;
    constexpr uint64_t WARMUP_STEP = 1ULL << 62;
    constexpr uint64_t WARMUP_MASK = 3ULL << 62;
    constexpr uint64_t WORKER_BITS = ~WARMUP_MASK;
    observed_mask &= WORKER_BITS;
    std::size_t idx = (reinterpret_cast<std::uintptr_t>(e) >> 6) & EV_ROUTE_MASK;
    for (std::size_t step = 0; step < 32; ++step) {
        auto& slot = m_ev_route_table[(idx + step) & EV_ROUTE_MASK];
        sc_event* cur = slot.ev.load(std::memory_order_acquire);
        if (SC_LIKELY_(cur == e)) {
            uint64_t val = slot.mask.load(std::memory_order_acquire);
            if (SC_UNLIKELY_((val & observed_mask) != observed_mask)) {
                val = slot.mask.fetch_or(observed_mask, std::memory_order_acq_rel) | observed_mask;
            }
            if (SC_UNLIKELY_((val & WARMUP_MASK) != WARMUP_MASK)) {
                uint64_t cur_v = val;
                while ((cur_v & WARMUP_MASK) != WARMUP_MASK) {
                    if (slot.mask.compare_exchange_weak(
                            cur_v, cur_v + WARMUP_STEP,
                            std::memory_order_acq_rel, std::memory_order_acquire)) {
                        break;
                    }
                }
                return all_mask;
            }
            return val & WORKER_BITS;
        }
        if (cur == nullptr) {
            sc_event* expected = nullptr;
            if (slot.ev.compare_exchange_strong(
                    expected, e, std::memory_order_acq_rel, std::memory_order_acquire) ||
                expected == e) {
                slot.mask.fetch_or(observed_mask | WARMUP_STEP, std::memory_order_acq_rel);
            }
            return all_mask;
        }
    }
    return all_mask;
}

void sc_mt_scheduler::async_record_event_waiter(sc_event* e, sc_process_b* proc) noexcept
{
    const int32_t w = resolve_worker_id(proc);
    const uint64_t bit = 1ULL << static_cast<unsigned>(w);
    std::size_t idx = (reinterpret_cast<std::uintptr_t>(e) >> 6) & EV_ROUTE_MASK;
    for (std::size_t step = 0; step < 32; ++step) {
        auto& slot = m_ev_route_table[(idx + step) & EV_ROUTE_MASK];
        sc_event* cur = slot.ev.load(std::memory_order_acquire);
        if (cur == e) {
            if ((slot.mask.load(std::memory_order_relaxed) & bit) == 0ULL) {
                slot.mask.fetch_or(bit, std::memory_order_acq_rel);
            }
            return;
        }
        if (cur == nullptr) {
            sc_event* expected = nullptr;
            if (slot.ev.compare_exchange_strong(expected, e, std::memory_order_acq_rel, std::memory_order_acquire) ||
                expected == e) {
                slot.mask.fetch_or(bit, std::memory_order_acq_rel);
                return;
            }
        }
    }
}

void sc_mt_scheduler::async_clear_event_route(sc_event* e) noexcept
{
    std::size_t idx = (reinterpret_cast<std::uintptr_t>(e) >> 6) & EV_ROUTE_MASK;
    for (std::size_t step = 0; step < 32; ++step) {
        auto& slot = m_ev_route_table[(idx + step) & EV_ROUTE_MASK];
        sc_event* cur = slot.ev.load(std::memory_order_acquire);
        if (cur == e) {
            slot.mask.store(0ULL, std::memory_order_release);
            return;
        }
        if (cur == nullptr) {
            return;
        }
    }
}

void sc_mt_scheduler::async_push_local_thread(int32_t w, sc_thread_handle t) noexcept
{
    t->set_next_runnable(queued_thread_sentinel());
    m_async_workers[static_cast<std::size_t>(w)]->local_runnable.push_back(t);
}

void sc_mt_scheduler::async_spsc_send(int32_t src_w, int32_t dst_w, sc_event* e, sc_process_b* notifier) noexcept
{
    const std::size_t W = m_async_workers.size();
    spsc_ring& r = m_spsc_rings[static_cast<std::size_t>(src_w) * W + static_cast<std::size_t>(dst_w)];
    const uint64_t t = r.tail.load(std::memory_order_relaxed);
    const uint64_t h = r.head.load(std::memory_order_acquire);
    const uint64_t stime = g_sc_quantum_mt_active.load(std::memory_order_relaxed) ? tl_sc_worker_time_val : 0ULL;
    if (SC_LIKELY_(t - h < SPSC_CAP)) {
        r.buf[t & SPSC_MASK] = deferred_imm{e, notifier, stime};
        r.tail.store(t + 1, std::memory_order_release);
        return;
    }
    auto* aw = m_async_workers[static_cast<std::size_t>(dst_w)];
    spin_acquire(aw->inbox_lock);
    aw->inbox_evs.push_back(deferred_imm{e, notifier, stime});
    aw->has_inbox.store(true, std::memory_order_release);
    spin_release(aw->inbox_lock);
}

void sc_mt_scheduler::async_wake_workers(uint64_t sent_mask) noexcept
{
    if (sent_mask == 0ULL) return;
    std::atomic_thread_fence(std::memory_order_seq_cst);
    const uint64_t notif_bits = sent_mask << 32;
    const uint64_t cur = m_async_active_mask.load(std::memory_order_relaxed);
    const uint64_t need = notif_bits & ~cur;
    if (SC_UNLIKELY_(need != 0ULL)) {
        m_async_active_mask.fetch_or(need, std::memory_order_seq_cst);
    }
}

bool sc_mt_scheduler::async_has_incoming(int32_t my_w, const async_worker& aw) const noexcept
{
    const uint64_t notif_bit = 1ULL << (32u + static_cast<unsigned>(my_w));
    return (m_async_active_mask.load(std::memory_order_acquire) & notif_bit) != 0ULL ||
           aw.has_inbox.load(std::memory_order_acquire);
}

void sc_mt_scheduler::async_forward_event(sc_event* e, uint64_t remote_mask, sc_process_b* notifier) noexcept
{
    const uint64_t orig_mask = remote_mask;
    if (tl_sched == this && tl_worker_id >= 0) {
        const int32_t src_w = tl_worker_id;
        while (remote_mask != 0ULL) {
            const int32_t dst_w = static_cast<int32_t>(__builtin_ctzll(remote_mask));
            remote_mask &= (remote_mask - 1ULL);
            async_spsc_send(src_w, dst_w, e, notifier);
        }
    } else {
        while (remote_mask != 0ULL) {
            const unsigned w = static_cast<unsigned>(__builtin_ctzll(remote_mask));
            remote_mask &= (remote_mask - 1ULL);
            auto* aw = m_async_workers[w];
            spin_acquire(aw->inbox_lock);
            aw->inbox_evs.push_back(deferred_imm{e, notifier});
            aw->has_inbox.store(true, std::memory_order_release);
            spin_release(aw->inbox_lock);
        }
    }
    async_wake_workers(orig_mask);
}

void sc_mt_scheduler::async_push_remote_thread(int32_t target_w, sc_thread_handle t) noexcept
{
    auto* aw = m_async_workers[static_cast<std::size_t>(target_w)];
    spin_acquire(aw->inbox_lock);
    aw->inbox_threads.push_back(t);
    aw->has_inbox.store(true, std::memory_order_release);
    spin_release(aw->inbox_lock);
    async_wake_workers(1ULL << static_cast<unsigned>(target_w));
}

void sc_mt_scheduler::async_push_remote_method(int32_t target_w, sc_method_handle m) noexcept
{
    auto* aw = m_async_workers[static_cast<std::size_t>(target_w)];
    spin_acquire(aw->inbox_lock);
    aw->inbox_methods.push_back(m);
    aw->has_inbox.store(true, std::memory_order_release);
    spin_release(aw->inbox_lock);
    async_wake_workers(1ULL << static_cast<unsigned>(target_w));
}

void sc_mt_scheduler::async_drain_inbox(int32_t my_w, async_worker& aw) noexcept
{
    const uint64_t notif_bit = 1ULL << (32u + static_cast<unsigned>(my_w));
    if ((m_async_active_mask.load(std::memory_order_acquire) & notif_bit) == 0ULL &&
        !aw.has_inbox.load(std::memory_order_acquire)) {
        return;
    }
    m_async_active_mask.fetch_and(~notif_bit, std::memory_order_seq_cst);

    const std::size_t W = m_async_workers.size();
    const std::size_t dst = static_cast<std::size_t>(my_w);
    const bool has_destroyed = m_has_destroyed_imm.load(std::memory_order_acquire);

    for (std::size_t s = 0; s < W; ++s) {
        if (s == dst) continue;
        spsc_ring& r = m_spsc_rings[s * W + dst];
        uint64_t h = r.head.load(std::memory_order_relaxed);
        const uint64_t t = r.tail.load(std::memory_order_acquire);
        if (h == t) continue;
        aw.stat_inbox_evs += (t - h);
        while (h != t) {
            const deferred_imm item = r.buf[h & SPSC_MASK];
            ++h;
            if (item.ev == nullptr) continue;
            if (SC_UNLIKELY_(has_destroyed)) {
                sc_scoped_lock clk(m_cancel_mutex);
                if (m_destroyed_imm_events.find(item.ev) != m_destroyed_imm_events.end()) {
                    continue;
                }
            }
            (void)item.ev->trigger_for_worker(my_w, this, /*clear_notify=*/false, item.notifier);
        }
        r.head.store(h, std::memory_order_release);
    }

    if (SC_UNLIKELY_(aw.has_inbox.load(std::memory_order_acquire))) {
        aw.drain_evs.clear();
        aw.drain_threads.clear();
        aw.drain_methods.clear();
        {
            spin_acquire(aw.inbox_lock);
            aw.drain_evs.swap(aw.inbox_evs);
            aw.drain_threads.swap(aw.inbox_threads);
            aw.drain_methods.swap(aw.inbox_methods);
            aw.has_inbox.store(false, std::memory_order_release);
            spin_release(aw.inbox_lock);
        }
        if (!aw.drain_threads.empty()) {
            aw.local_runnable.insert(aw.local_runnable.end(), aw.drain_threads.begin(), aw.drain_threads.end());
        }
        if (!aw.drain_methods.empty()) {
            aw.local_methods.insert(aw.local_methods.end(), aw.drain_methods.begin(), aw.drain_methods.end());
        }
        if (!aw.drain_evs.empty()) {
            aw.stat_inbox_evs += aw.drain_evs.size();
            for (const auto& item : aw.drain_evs) {
                if (item.ev == nullptr) continue;
                if (SC_UNLIKELY_(has_destroyed)) {
                    sc_scoped_lock clk(m_cancel_mutex);
                    if (m_destroyed_imm_events.find(item.ev) != m_destroyed_imm_events.end()) {
                        continue;
                    }
                }
                (void)item.ev->trigger_for_worker(my_w, this, /*clear_notify=*/false, item.notifier);
            }
        }
    }
}

void sc_mt_scheduler::async_run_worker_timestep(int32_t my_w) noexcept
{
    async_worker& aw = *m_async_workers[static_cast<std::size_t>(my_w)];
    const uint64_t my_bit = 1ULL << static_cast<unsigned>(my_w);

    while (true) {
        async_drain_inbox(my_w, aw);

        if (SC_UNLIKELY_(!aw.local_methods.empty())) {
            aw.cur_methods.swap(aw.local_methods);
            aw.local_methods.clear();
            for (sc_method_handle mh : aw.cur_methods) {
                if (mh != nullptr) {
                    int32_t rc = m_simc->sched_run_method(mh);
                    if (SC_UNLIKELY_(rc != 0)) {
                        m_async_abort.store(true, std::memory_order_release);
                        break;
                    }
                }
            }
            aw.cur_methods.clear();
        }

        if (!aw.local_runnable.empty()) {
            aw.cur_run.swap(aw.local_runnable);
            aw.local_runnable.clear();
            aw.stat_batches++;
            aw.stat_threads += aw.cur_run.size();
            int32_t rc = m_simc->sched_run_threads_batch(
                reinterpret_cast<const uint64_t*>(aw.cur_run.data()),
                aw.cur_run.size(),
                /*is_mt=*/true);
            aw.cur_run.clear();
            if (SC_UNLIKELY_(rc == CB_ABORT || rc == CB_STOP_IMMEDIATE)) {
                m_async_abort.store(true, std::memory_order_release);
            }
        }

        if (!aw.local_imm_evs.empty()) {
            aw.tmp_imm.swap(aw.local_imm_evs);
            aw.local_imm_evs.clear();
            uint64_t sent_mask = 0ULL;
            for (const auto& item : aw.tmp_imm) {
                if (item.ev == nullptr) continue;
                aw.stat_local_evs++;
                uint64_t seen = item.ev->trigger_for_worker(
                    my_w, this, /*clear_notify=*/false, item.notifier);
                uint64_t remote = (seen | get_event_workers(item.ev, seen)) & ~my_bit;
                if (remote != 0ULL) {
                    sent_mask |= remote;
                    while (remote != 0ULL) {
                        const int32_t dst_w = static_cast<int32_t>(__builtin_ctzll(remote));
                        remote &= (remote - 1ULL);
                        aw.stat_remote_sent++;
                        async_spsc_send(my_w, dst_w, item.ev, item.notifier);
                    }
                }
            }
            aw.tmp_imm.clear();
            if (sent_mask != 0ULL) {
                async_wake_workers(sent_mask);
            }
            if (!aw.local_runnable.empty() || !aw.local_methods.empty() ||
                !aw.local_imm_evs.empty()) {
                continue;
            }
        }

        if (!aw.local_delta_evs.empty()) {
            aw.tmp_evs.swap(aw.local_delta_evs);
            aw.local_delta_evs.clear();
            uint64_t sent_mask = 0ULL;
            for (std::size_t i = aw.tmp_evs.size(); i > 0; --i) {
                sc_event* ev = aw.tmp_evs[i - 1];
                if (ev == nullptr) continue;
                uint64_t seen = ev->trigger_for_worker(
                    my_w, this, /*clear_notify=*/true, nullptr);
                if (SC_LIKELY_(seen == (1ULL << 63))) {
                    aw.stat_private_evs++;
                    continue;
                }
                aw.stat_local_evs++;
                uint64_t remote = (seen | get_event_workers(ev, seen)) & ~my_bit;
                if (remote != 0ULL) {
                    sent_mask |= remote;
                    while (remote != 0ULL) {
                        const int32_t dst_w = static_cast<int32_t>(__builtin_ctzll(remote));
                        remote &= (remote - 1ULL);
                        aw.stat_remote_sent++;
                        async_spsc_send(my_w, dst_w, ev, nullptr);
                    }
                }
            }
            aw.tmp_evs.clear();
            if (sent_mask != 0ULL) {
                async_wake_workers(sent_mask);
            }
        }

        if (SC_UNLIKELY_(m_async_abort.load(std::memory_order_acquire))) {
            m_async_active_mask.fetch_and(~my_bit, std::memory_order_seq_cst);
            break;
        }

        if (!aw.local_runnable.empty() || !aw.local_methods.empty() ||
            !aw.local_delta_evs.empty() || !aw.local_imm_evs.empty() ||
            async_has_incoming(my_w, aw)) {
            continue;
        }

        const uint64_t notif_bit = 1ULL << (32u + static_cast<unsigned>(my_w));
        uint64_t after = m_async_active_mask.fetch_and(~my_bit, std::memory_order_seq_cst) & ~my_bit;
        if ((after & notif_bit) != 0ULL) {
            m_async_active_mask.fetch_or(my_bit, std::memory_order_seq_cst);
            continue;
        }
        if (after == 0ULL) {
            break;
        }
        bool woke = false;
        while (true) {
            uint64_t st = m_async_active_mask.load(std::memory_order_acquire);
            if ((st & notif_bit) != 0ULL) {
                m_async_active_mask.fetch_or(my_bit, std::memory_order_seq_cst);
                woke = true;
                break;
            }
            if (st == 0ULL || SC_UNLIKELY_(m_async_abort.load(std::memory_order_acquire))) {
                break;
            }
            aw.stat_spin_iters++;
            cpu_pause();
        }
        if (!woke) {
            break;
        }
    }
}

void sc_mt_scheduler::async_flush_timed_to_heap() noexcept
{
    for (auto* aw : m_async_workers) {
        if (!aw->timed_entries.empty()) {
            for (const auto& te : aw->timed_entries) {
                heap_push(m_timed_heap, te);
            }
            aw->timed_entries.clear();
        }
    }
}

bool sc_mt_scheduler::crunch_async_inner() noexcept
{
    const int64_t W = static_cast<int64_t>(m_async_workers.size());

    if (SC_UNLIKELY_(!m_async_assigned &&
                     (!m_async_staged_threads.empty() || !m_async_staged_methods.empty()))) {
        if (parse_stats_enabled()) {
            m_async_stats = true;
        }
        assign_async_workers();
    }

    if (!m_async_staged_threads.empty()) {
        for (sc_thread_handle th : m_async_staged_threads) {
            if (th != nullptr) {
                int32_t wid = resolve_worker_id(static_cast<sc_process_b*>(th));
                m_async_workers[static_cast<std::size_t>(wid)]->local_runnable.push_back(th);
            }
        }
        m_async_staged_threads.clear();
    }
    if (!m_async_staged_methods.empty()) {
        for (sc_method_handle mh : m_async_staged_methods) {
            if (mh != nullptr) {
                int32_t wid = resolve_worker_id(static_cast<sc_process_b*>(mh));
                m_async_workers[static_cast<std::size_t>(wid)]->local_methods.push_back(mh);
            }
        }
        m_async_staged_methods.clear();
    }
    while (sc_thread_handle th = pop_thread()) {
        int32_t wid = resolve_worker_id(static_cast<sc_process_b*>(th));
        th->set_next_runnable(queued_thread_sentinel());
        m_async_workers[static_cast<std::size_t>(wid)]->local_runnable.push_back(th);
    }
    while (sc_method_handle mh = pop_method()) {
        int32_t wid = resolve_worker_id(static_cast<sc_process_b*>(mh));
        mh->set_next_runnable(queued_method_sentinel());
        m_async_workers[static_cast<std::size_t>(wid)]->local_methods.push_back(mh);
    }

    while (true) {
        bool any_work = false;
        for (auto* aw : m_async_workers) {
            if (!aw->local_runnable.empty() || !aw->local_methods.empty() ||
                !aw->local_delta_evs.empty() || !aw->local_imm_evs.empty()) {
                any_work = true;
                break;
            }
        }

        if (any_work) {
            m_async_wave_count++;
            m_simc->m_execution_phase = sc_simcontext::phase_evaluate;
            m_async_abort.store(false, std::memory_order_relaxed);
            m_async_active_mask.store((1ULL << static_cast<unsigned>(W)) - 1ULL, std::memory_order_release);
            m_in_parallel_wave.store(true, std::memory_order_release);
            g_sc_mt_wave_active.store(true, std::memory_order_release);
            g_sc_async_mt_active.store(true, std::memory_order_release);

            const uint64_t gen = m_async_wave_gen.fetch_add(1, std::memory_order_acq_rel) + 1;
            if (m_async_sleeping.load(std::memory_order_seq_cst) > 0u) {
                {
                    std::lock_guard<std::mutex> lk(m_async_sleep_mtx);
                }
                m_async_sleep_cv.notify_all();
            }

            tl_sched = this;
            tl_worker_id = 0;
            async_run_worker_timestep(0);

            for (std::size_t i = 1; i < m_async_workers.size(); ++i) {
                while (m_async_workers[i]->done_gen.load(std::memory_order_acquire) != gen) {
                    cpu_pause();
                }
            }

            tl_sched = nullptr;
            tl_worker_id = -1;
            g_sc_async_mt_active.store(false, std::memory_order_release);
            g_sc_mt_wave_active.store(false, std::memory_order_release);
            m_in_parallel_wave.store(false, std::memory_order_release);

            if (m_has_destroyed_imm.load(std::memory_order_acquire)) {
                m_destroyed_imm_events.clear();
                m_has_destroyed_imm.store(false, std::memory_order_relaxed);
            }

            if (m_simc->m_error.load(std::memory_order_acquire) != nullptr) {
                async_flush_timed_to_heap();
                return false;
            }
            if (m_simc->m_forced_stop.load(std::memory_order_acquire) &&
                sc_get_stop_mode() == SC_STOP_IMMEDIATE) {
                async_flush_timed_to_heap();
                return false;
            }
        }

        // Single-threaded Update Phase
        if (SC_UNLIKELY_(m_simc->ext()->has_collectables.load(std::memory_order_relaxed))) {
            m_simc->do_collect_processes();
        }
        m_simc->m_change_stamp++;
        if (m_simc->m_prim_channel_registry->pending_updates() ||
            m_simc->m_prim_channel_registry->pending_async_updates()) {
            m_async_update_count++;
            m_simc->m_execution_phase = sc_simcontext::phase_update;
            begin_wave(false);
            try {
                m_simc->m_prim_channel_registry->perform_update();
            } catch (...) {
                tl_sched_fast_delta_simc = nullptr;
                tl_sched_fast_delta_vec = nullptr;
                tl_sched = nullptr;
                tl_worker_id = -1;
                m_simc->set_error(sc_handle_exception());
                async_flush_timed_to_heap();
                return false;
            }
            tl_sched_fast_delta_simc = nullptr;
            tl_sched_fast_delta_vec = nullptr;
            tl_sched = nullptr;
            tl_worker_id = -1;
        }

        // Trigger any delta events produced by perform_update() or left in m_delta_events
        m_simc->m_execution_phase = sc_simcontext::phase_notify;
        bool triggered_any = false;
        auto& wb0 = m_worker_batches[0];
        if (!wb0.delta_evs.empty() || !m_delta_events.empty()) {
            m_batching_notify_pushes = true;
            try {
                if (!wb0.delta_evs.empty()) {
                    for (std::size_t i = wb0.delta_evs.size(); i > 0; --i) {
                        sc_event* e = wb0.delta_evs[i - 1];
                        if (e != nullptr && e->m_notify_type == sc_event::DELTA) {
                            e->trigger();
                        }
                    }
                    wb0.delta_evs.clear();
                    wb0.had_cancel = false;
                }
                if (!m_delta_events.empty()) {
                    drain_delta_events();
                }
            } catch (...) {
                m_batching_notify_pushes = false;
                m_notify_thread_ptrs.clear();
                m_notify_thread_islands.clear();
                m_notify_method_ptrs.clear();
                m_simc->set_error(sc_handle_exception());
                async_flush_timed_to_heap();
                return false;
            }
            m_batching_notify_pushes = false;
            for (uint64_t p : m_notify_thread_ptrs) {
                auto* th = reinterpret_cast<sc_thread_handle>(static_cast<uintptr_t>(p));
                int32_t wid = resolve_worker_id(static_cast<sc_process_b*>(th));
                m_async_workers[static_cast<std::size_t>(wid)]->local_runnable.push_back(th);
                triggered_any = true;
            }
            for (uint64_t p : m_notify_method_ptrs) {
                auto* mh = reinterpret_cast<sc_method_handle>(static_cast<uintptr_t>(p));
                int32_t wid = resolve_worker_id(static_cast<sc_process_b*>(mh));
                m_async_workers[static_cast<std::size_t>(wid)]->local_methods.push_back(mh);
                triggered_any = true;
            }
            m_notify_thread_ptrs.clear();
            m_notify_thread_islands.clear();
            m_notify_method_ptrs.clear();
        }
        if (!wb0.timed_entries.empty()) {
            for (const auto& te : wb0.timed_entries) {
                heap_push(m_timed_heap, te);
            }
            wb0.timed_entries.clear();
        }

        m_simc->m_delta_count++;
        if (m_simc->m_forced_stop.load(std::memory_order_acquire) ||
            m_simc->m_paused.load(std::memory_order_acquire) ||
            m_simc->m_error.load(std::memory_order_acquire) != nullptr) {
            async_flush_timed_to_heap();
            return false;
        }
        if (!triggered_any) {
            break;
        }
    }

    async_flush_timed_to_heap();
    return true;
}

void sc_mt_scheduler::crunch_async_once() noexcept
{
    ensure_async_pool();
    if (!m_async_assigned &&
        (!m_async_staged_threads.empty() || !m_async_staged_methods.empty())) {
        if (parse_stats_enabled()) {
            m_async_stats = true;
        }
        assign_async_workers();
    }

    m_simc->m_execution_phase = sc_simcontext::phase_evaluate;
    begin_wave(false);

    while (!m_async_staged_methods.empty() || !m_async_staged_threads.empty()) {
        if (!m_async_staged_methods.empty()) {
            std::vector<sc_method_handle> ms;
            ms.swap(m_async_staged_methods);
            for (sc_method_handle mh : ms) {
                if (mh != nullptr) {
                    int32_t rc = m_simc->sched_run_method(mh);
                    if (rc != 0) break;
                }
            }
        }
        if (!m_async_staged_threads.empty()) {
            std::vector<sc_thread_handle> ts;
            ts.swap(m_async_staged_threads);
            int32_t rc = m_simc->sched_run_threads_batch(
                reinterpret_cast<const uint64_t*>(ts.data()), ts.size(), /*is_mt=*/false);
            if (rc == CB_ABORT || rc == CB_STOP_IMMEDIATE) break;
        }
        if (m_simc->m_error.load(std::memory_order_acquire) != nullptr ||
            (m_simc->m_forced_stop.load(std::memory_order_acquire) &&
             sc_get_stop_mode() == SC_STOP_IMMEDIATE)) {
            break;
        }
    }

    tl_sched_fast_delta_simc = nullptr;
    tl_sched_fast_delta_vec = nullptr;
    tl_sched = nullptr;
    tl_worker_id = -1;

    if (m_simc->m_error.load(std::memory_order_acquire) != nullptr ||
        (m_simc->m_forced_stop.load(std::memory_order_acquire) &&
         sc_get_stop_mode() == SC_STOP_IMMEDIATE)) {
        return;
    }

    if (m_simc->ext()->has_collectables.load(std::memory_order_relaxed)) {
        m_simc->do_collect_processes();
    }
    m_simc->m_change_stamp++;
    if (m_simc->m_prim_channel_registry->pending_updates() ||
        m_simc->m_prim_channel_registry->pending_async_updates()) {
        m_simc->m_execution_phase = sc_simcontext::phase_update;
        begin_wave(false);
        try {
            m_simc->m_prim_channel_registry->perform_update();
        } catch (...) {
            tl_sched_fast_delta_simc = nullptr;
            tl_sched_fast_delta_vec = nullptr;
            tl_sched = nullptr;
            tl_worker_id = -1;
            m_simc->set_error(sc_handle_exception());
            return;
        }
        tl_sched_fast_delta_simc = nullptr;
        tl_sched_fast_delta_vec = nullptr;
        tl_sched = nullptr;
        tl_worker_id = -1;
    }

    m_simc->m_execution_phase = sc_simcontext::phase_notify;
    auto& wb0 = m_worker_batches[0];
    if (!wb0.delta_evs.empty() || !m_delta_events.empty()) {
        m_batching_notify_pushes = true;
        try {
            if (!wb0.delta_evs.empty()) {
                for (std::size_t i = wb0.delta_evs.size(); i > 0; --i) {
                    sc_event* e = wb0.delta_evs[i - 1];
                    if (e != nullptr && e->m_notify_type == sc_event::DELTA) {
                        e->trigger();
                    }
                }
                wb0.delta_evs.clear();
                wb0.had_cancel = false;
            }
            if (!m_delta_events.empty()) {
                drain_delta_events();
            }
        } catch (...) {
            m_batching_notify_pushes = false;
            m_notify_thread_ptrs.clear();
            m_notify_thread_islands.clear();
            m_notify_method_ptrs.clear();
            m_simc->set_error(sc_handle_exception());
            return;
        }
        m_batching_notify_pushes = false;
        for (uint64_t p : m_notify_thread_ptrs) {
            auto* th = reinterpret_cast<sc_thread_handle>(static_cast<uintptr_t>(p));
            m_async_staged_threads.push_back(th);
        }
        for (uint64_t p : m_notify_method_ptrs) {
            auto* mh = reinterpret_cast<sc_method_handle>(static_cast<uintptr_t>(p));
            m_async_staged_methods.push_back(mh);
        }
        m_notify_thread_ptrs.clear();
        m_notify_thread_islands.clear();
        m_notify_method_ptrs.clear();
    }
    if (!wb0.timed_entries.empty()) {
        for (const auto& te : wb0.timed_entries) {
            heap_push(m_timed_heap, te);
        }
        wb0.timed_entries.clear();
    }
    m_simc->m_delta_count++;
}

void sc_mt_scheduler::crunch_async()
{
    ensure_async_pool();
    (void)crunch_async_inner();
}

void sc_mt_scheduler::simulate_async(const sc_time& until_t)
{
    ensure_async_pool();
    const uint64_t until_val = until_t.value();

    while (true) {
        if (!crunch_async_inner()) {
            break;
        }

        bool exit_sim = false;
        while (true) {
            if (m_suspended) {
                if (m_simc->m_prim_channel_registry->async_suspend()) {
                    exit_sim = true;
                }
                break;
            }

            // Peek earliest non-cancelled timed event
            sc_event_timed* valid_et = nullptr;
            uint64_t top_t = 0;
            while (!m_timed_heap.empty()) {
                sc_event_timed* et = m_timed_heap[0].et;
                if (et->event() != nullptr) {
                    valid_et = et;
                    top_t = m_timed_heap[0].time;
                    break;
                }
                (void)heap_pop(m_timed_heap);
                delete et;
            }

            if (valid_et == nullptr) {
                if (m_simc->m_prim_channel_registry->async_suspend()) {
                    exit_sim = true;
                }
                break;
            }
            if (top_t > until_val) {
                exit_sim = true;
                break;
            }

            m_timed_ets_scratch.clear();
            while (!m_timed_heap.empty() && m_timed_heap[0].time == top_t) {
                m_timed_ets_scratch.push_back(heap_pop(m_timed_heap).et);
            }

            sc_event_timed* first_valid = nullptr;
            for (auto* et : m_timed_ets_scratch) {
                if (et->event() != nullptr) {
                    first_valid = et;
                    break;
                }
            }
            if (first_valid == nullptr) {
                for (auto* et : m_timed_ets_scratch) delete et;
                m_timed_ets_scratch.clear();
                continue;
            }

            const sc_time target = sc_time::from_value(top_t);
            if (target > m_simc->m_curr_time) {
                m_async_timestep_count++;
                m_pending_timestep_et = first_valid;
                try {
                    m_simc->do_timestep(target);
                } catch (...) {
                    m_pending_timestep_et = nullptr;
                    for (auto* et : m_timed_ets_scratch) delete et;
                    m_timed_ets_scratch.clear();
                    m_simc->set_error(sc_handle_exception());
                    exit_sim = true;
                    break;
                }
                m_pending_timestep_et = nullptr;
            }

            m_batching_notify_pushes = true;
            try {
                for (auto* et : m_timed_ets_scratch) {
                    sc_event* e = et->event();
                    delete et;
                    if (e != nullptr) {
                        e->trigger();
                    }
                }
            } catch (...) {
                m_timed_ets_scratch.clear();
                m_batching_notify_pushes = false;
                m_notify_thread_ptrs.clear();
                m_notify_thread_islands.clear();
                m_notify_method_ptrs.clear();
                m_simc->set_error(sc_handle_exception());
                exit_sim = true;
                break;
            }
            m_timed_ets_scratch.clear();
            m_batching_notify_pushes = false;

            bool woke_any = false;
            for (uint64_t p : m_notify_thread_ptrs) {
                auto* th = reinterpret_cast<sc_thread_handle>(static_cast<uintptr_t>(p));
                int32_t wid = resolve_worker_id(static_cast<sc_process_b*>(th));
                m_async_workers[static_cast<std::size_t>(wid)]->local_runnable.push_back(th);
                woke_any = true;
            }
            for (uint64_t p : m_notify_method_ptrs) {
                auto* mh = reinterpret_cast<sc_method_handle>(static_cast<uintptr_t>(p));
                int32_t wid = resolve_worker_id(static_cast<sc_process_b*>(mh));
                m_async_workers[static_cast<std::size_t>(wid)]->local_methods.push_back(mh);
                woke_any = true;
            }
            m_notify_thread_ptrs.clear();
            m_notify_thread_islands.clear();
            m_notify_method_ptrs.clear();

            if (woke_any) {
                if (top_t >= until_val) {
                    (void)crunch_async_inner();
                    exit_sim = true;
                }
                break;
            }
        }
        if (exit_sim) {
            break;
        }
    }
}

// ----------------------------------------------------------------------------
// Quantum-Decoupled Subsystem MT Engine (SC_MT_MODE=quantum, Mode 4)
// ----------------------------------------------------------------------------

void sc_mt_scheduler::quantum_fire_local_timed_up_to(
    int32_t my_w, async_worker& aw, uint64_t target_t) noexcept
{
    const uint64_t my_bit = 1ULL << static_cast<unsigned>(my_w);
    uint64_t sent_mask = 0ULL;
    while (!aw.local_timed_heap.empty()) {
        const timed_entry top = aw.local_timed_heap[0];
        if (top.et->event() == nullptr) {
            delete top.et;
            (void)heap_pop(aw.local_timed_heap);
            continue;
        }
        if (top.time > target_t) {
            break;
        }
        (void)heap_pop(aw.local_timed_heap);
        if (top.time > aw.cur_time) {
            aw.cur_time = top.time;
            tl_sc_worker_time_val = aw.cur_time;
            aw.local_time.store(aw.cur_time, std::memory_order_release);
            aw.stat_local_timesteps++;
        }
        sc_event* ev = top.et->event();
        delete top.et;
        if (ev != nullptr) {
            uint64_t seen = ev->trigger_for_worker(my_w, this, /*clear_notify=*/true, nullptr);
            if (seen != (1ULL << 63)) {
                aw.stat_local_evs++;
                uint64_t remote = (seen | get_event_workers(ev, seen)) & ~my_bit;
                if (remote != 0ULL) {
                    sent_mask |= remote;
                    while (remote != 0ULL) {
                        const int32_t dst_w = static_cast<int32_t>(__builtin_ctzll(remote));
                        remote &= (remote - 1ULL);
                        aw.stat_remote_sent++;
                        async_spsc_send(my_w, dst_w, ev, nullptr);
                    }
                }
            } else {
                aw.stat_private_evs++;
            }
        }
    }
    if (sent_mask != 0ULL) {
        async_wake_workers(sent_mask);
    }
}

void sc_mt_scheduler::quantum_drain_inbox(
    int32_t my_w, async_worker& aw, uint64_t until_val) noexcept
{
    const uint64_t notif_bit = 1ULL << (32u + static_cast<unsigned>(my_w));
    if ((m_async_active_mask.load(std::memory_order_acquire) & notif_bit) == 0ULL &&
        !aw.has_inbox.load(std::memory_order_acquire)) {
        return;
    }
    m_async_active_mask.fetch_and(~notif_bit, std::memory_order_seq_cst);

    const std::size_t W = m_async_workers.size();
    const std::size_t dst = static_cast<std::size_t>(my_w);
    const bool has_destroyed = m_has_destroyed_imm.load(std::memory_order_acquire);

    for (std::size_t s = 0; s < W; ++s) {
        if (s == dst) continue;
        spsc_ring& r = m_spsc_rings[s * W + dst];
        uint64_t h = r.head.load(std::memory_order_relaxed);
        const uint64_t t = r.tail.load(std::memory_order_acquire);
        if (h == t) continue;
        aw.stat_inbox_evs += (t - h);
        while (h != t) {
            const deferred_imm item = r.buf[h & SPSC_MASK];
            ++h;
            if (item.ev == nullptr) continue;
            if (SC_UNLIKELY_(has_destroyed)) {
                sc_scoped_lock clk(m_cancel_mutex);
                if (m_destroyed_imm_events.find(item.ev) != m_destroyed_imm_events.end()) {
                    continue;
                }
            }
            if (item.sender_time > aw.cur_time) {
                const uint64_t cap_t = (item.sender_time <= until_val) ? item.sender_time : until_val;
                if (!aw.local_timed_heap.empty() && aw.local_timed_heap[0].time <= cap_t) {
                    quantum_fire_local_timed_up_to(my_w, aw, cap_t);
                }
                if (cap_t > aw.cur_time) {
                    aw.cur_time = cap_t;
                    tl_sc_worker_time_val = aw.cur_time;
                    aw.local_time.store(aw.cur_time, std::memory_order_release);
                }
            }
            (void)item.ev->trigger_for_worker(my_w, this, /*clear_notify=*/false, item.notifier);
        }
        r.head.store(h, std::memory_order_release);
    }

    if (SC_UNLIKELY_(aw.has_inbox.load(std::memory_order_acquire))) {
        aw.drain_evs.clear();
        aw.drain_threads.clear();
        aw.drain_methods.clear();
        {
            spin_acquire(aw.inbox_lock);
            aw.drain_evs.swap(aw.inbox_evs);
            aw.drain_threads.swap(aw.inbox_threads);
            aw.drain_methods.swap(aw.inbox_methods);
            aw.has_inbox.store(false, std::memory_order_release);
            spin_release(aw.inbox_lock);
        }
        if (!aw.drain_threads.empty()) {
            aw.local_runnable.insert(aw.local_runnable.end(), aw.drain_threads.begin(), aw.drain_threads.end());
        }
        if (!aw.drain_methods.empty()) {
            aw.local_methods.insert(aw.local_methods.end(), aw.drain_methods.begin(), aw.drain_methods.end());
        }
        if (!aw.drain_evs.empty()) {
            aw.stat_inbox_evs += aw.drain_evs.size();
            for (const auto& item : aw.drain_evs) {
                if (item.ev == nullptr) continue;
                if (SC_UNLIKELY_(has_destroyed)) {
                    sc_scoped_lock clk(m_cancel_mutex);
                    if (m_destroyed_imm_events.find(item.ev) != m_destroyed_imm_events.end()) {
                        continue;
                    }
                }
                if (item.sender_time > aw.cur_time) {
                    const uint64_t cap_t = (item.sender_time <= until_val) ? item.sender_time : until_val;
                    if (!aw.local_timed_heap.empty() && aw.local_timed_heap[0].time <= cap_t) {
                        quantum_fire_local_timed_up_to(my_w, aw, cap_t);
                    }
                    if (cap_t > aw.cur_time) {
                        aw.cur_time = cap_t;
                        tl_sc_worker_time_val = aw.cur_time;
                        aw.local_time.store(aw.cur_time, std::memory_order_release);
                    }
                }
                (void)item.ev->trigger_for_worker(my_w, this, /*clear_notify=*/false, item.notifier);
            }
        }
    }
}

void sc_mt_scheduler::quantum_run_worker(int32_t my_w) noexcept
{
    async_worker& aw = *m_async_workers[static_cast<std::size_t>(my_w)];
    const uint64_t my_bit = 1ULL << static_cast<unsigned>(my_w);
    const uint64_t notif_bit = 1ULL << (32u + static_cast<unsigned>(my_w));
    const uint64_t until_val = m_quantum_until_val;
    const uint64_t q_ticks = m_quantum_ticks;
    const std::size_t W = m_async_workers.size();

    tl_sc_worker_time_val = aw.cur_time;
    aw.local_time.store(aw.cur_time, std::memory_order_release);

    while (true) {
        quantum_drain_inbox(my_w, aw, until_val);
        if ((!aw.local_runnable.empty() || !aw.local_methods.empty() ||
             !aw.local_delta_evs.empty() || !aw.local_imm_evs.empty()) &&
            SC_UNLIKELY_(aw.local_time.load(std::memory_order_relaxed) != aw.cur_time)) {
            aw.local_time.store(aw.cur_time, std::memory_order_release);
        }

        if (SC_UNLIKELY_(!aw.local_methods.empty())) {
            aw.cur_methods.swap(aw.local_methods);
            aw.local_methods.clear();
            for (sc_method_handle mh : aw.cur_methods) {
                if (mh != nullptr) {
                    int32_t rc = m_simc->sched_run_method(mh);
                    if (SC_UNLIKELY_(rc != 0)) {
                        m_async_abort.store(true, std::memory_order_release);
                        break;
                    }
                }
            }
            aw.cur_methods.clear();
        }

        if (!aw.local_runnable.empty()) {
            aw.cur_run.swap(aw.local_runnable);
            aw.local_runnable.clear();
            aw.stat_batches++;
            aw.stat_threads += aw.cur_run.size();
            int32_t rc = m_simc->sched_run_threads_batch(
                reinterpret_cast<const uint64_t*>(aw.cur_run.data()),
                aw.cur_run.size(),
                /*is_mt=*/true);
            aw.cur_run.clear();
            if (SC_UNLIKELY_(rc == CB_ABORT || rc == CB_STOP_IMMEDIATE)) {
                m_async_abort.store(true, std::memory_order_release);
            }
        }

        if (SC_UNLIKELY_(m_simc->m_forced_stop.load(std::memory_order_relaxed) ||
                         m_simc->m_paused.load(std::memory_order_relaxed) ||
                         m_simc->m_error.load(std::memory_order_relaxed) != nullptr)) {
            m_async_abort.store(true, std::memory_order_release);
        }

        if (!aw.local_imm_evs.empty()) {
            aw.tmp_imm.swap(aw.local_imm_evs);
            aw.local_imm_evs.clear();
            uint64_t sent_mask = 0ULL;
            for (const auto& item : aw.tmp_imm) {
                if (item.ev == nullptr) continue;
                aw.stat_local_evs++;
                uint64_t seen = item.ev->trigger_for_worker(
                    my_w, this, /*clear_notify=*/false, item.notifier);
                uint64_t remote = (seen | get_event_workers(item.ev, seen)) & ~my_bit;
                if (remote != 0ULL) {
                    sent_mask |= remote;
                    while (remote != 0ULL) {
                        const int32_t dst_w = static_cast<int32_t>(__builtin_ctzll(remote));
                        remote &= (remote - 1ULL);
                        aw.stat_remote_sent++;
                        async_spsc_send(my_w, dst_w, item.ev, item.notifier);
                    }
                }
            }
            aw.tmp_imm.clear();
            if (sent_mask != 0ULL) {
                async_wake_workers(sent_mask);
            }
            if (!aw.local_runnable.empty() || !aw.local_methods.empty() ||
                !aw.local_imm_evs.empty()) {
                continue;
            }
        }

        if (!aw.local_delta_evs.empty()) {
            aw.tmp_evs.swap(aw.local_delta_evs);
            aw.local_delta_evs.clear();
            uint64_t sent_mask = 0ULL;
            for (std::size_t i = aw.tmp_evs.size(); i > 0; --i) {
                sc_event* ev = aw.tmp_evs[i - 1];
                if (ev == nullptr) continue;
                uint64_t seen = ev->trigger_for_worker(
                    my_w, this, /*clear_notify=*/true, nullptr);
                if (SC_LIKELY_(seen == (1ULL << 63))) {
                    aw.stat_private_evs++;
                    continue;
                }
                aw.stat_local_evs++;
                uint64_t remote = (seen | get_event_workers(ev, seen)) & ~my_bit;
                if (remote != 0ULL) {
                    sent_mask |= remote;
                    while (remote != 0ULL) {
                        const int32_t dst_w = static_cast<int32_t>(__builtin_ctzll(remote));
                        remote &= (remote - 1ULL);
                        aw.stat_remote_sent++;
                        async_spsc_send(my_w, dst_w, ev, nullptr);
                    }
                }
            }
            aw.tmp_evs.clear();
            if (sent_mask != 0ULL) {
                async_wake_workers(sent_mask);
            }
        }

        if (SC_UNLIKELY_(m_simc->m_prim_channel_registry->pending_updates())) {
            spin_acquire(m_quantum_update_lock);
            if (m_simc->m_prim_channel_registry->pending_updates()) {
                m_async_update_count++;
                try {
                    m_simc->m_prim_channel_registry->perform_update();
                } catch (...) {
                    m_simc->set_error(sc_handle_exception());
                    m_async_abort.store(true, std::memory_order_release);
                }
            }
            spin_release(m_quantum_update_lock);
        }

        if (SC_UNLIKELY_(m_async_abort.load(std::memory_order_acquire))) {
            aw.local_time.store(std::numeric_limits<uint64_t>::max(), std::memory_order_release);
            m_async_active_mask.fetch_and(~my_bit, std::memory_order_seq_cst);
            break;
        }

        if (!aw.local_runnable.empty() || !aw.local_methods.empty() ||
            !aw.local_delta_evs.empty() || !aw.local_imm_evs.empty() ||
            async_has_incoming(my_w, aw)) {
            continue;
        }

        while (!aw.local_timed_heap.empty() && aw.local_timed_heap[0].et->event() == nullptr) {
            delete aw.local_timed_heap[0].et;
            (void)heap_pop(aw.local_timed_heap);
        }

        if (!aw.local_timed_heap.empty() && aw.local_timed_heap[0].time <= until_val) {
            const uint64_t next_t = aw.local_timed_heap[0].time;
            const uint64_t mask = m_async_active_mask.load(std::memory_order_acquire);
            uint64_t other_gvt = std::numeric_limits<uint64_t>::max();
            for (std::size_t j = 0; j < W; ++j) {
                if (static_cast<int32_t>(j) == my_w) continue;
                uint64_t lt = m_async_workers[j]->local_time.load(std::memory_order_acquire);
                if (lt == std::numeric_limits<uint64_t>::max()) {
                    const uint64_t j_active = (1ULL << j) | (1ULL << (32u + j));
                    if ((mask & j_active) != 0ULL) {
                        lt = aw.cur_time;
                    }
                }
                if (lt < other_gvt) other_gvt = lt;
            }
            const bool within_quantum =
                (other_gvt == std::numeric_limits<uint64_t>::max()) ||
                (next_t <= other_gvt) ||
                ((next_t - other_gvt) <= q_ticks);
            if (within_quantum) {
                quantum_fire_local_timed_up_to(my_w, aw, next_t);
                continue;
            }
            if (aw.local_time.load(std::memory_order_relaxed) != next_t) {
                aw.local_time.store(next_t, std::memory_order_release);
            }
            aw.stat_quantum_waits++;
            cpu_pause();
            continue;
        }

        aw.local_time.store(std::numeric_limits<uint64_t>::max(), std::memory_order_release);

        uint64_t after = m_async_active_mask.fetch_and(~my_bit, std::memory_order_seq_cst) & ~my_bit;
        if ((after & notif_bit) != 0ULL) {
            m_async_active_mask.fetch_or(my_bit, std::memory_order_seq_cst);
            aw.local_time.store(aw.cur_time, std::memory_order_release);
            continue;
        }
        if (after == 0ULL) {
            break;
        }
        bool woke = false;
        while (true) {
            uint64_t st = m_async_active_mask.load(std::memory_order_acquire);
            if ((st & notif_bit) != 0ULL) {
                m_async_active_mask.fetch_or(my_bit, std::memory_order_seq_cst);
                aw.local_time.store(aw.cur_time, std::memory_order_release);
                woke = true;
                break;
            }
            if (st == 0ULL || SC_UNLIKELY_(m_async_abort.load(std::memory_order_acquire))) {
                break;
            }
            aw.stat_spin_iters++;
            cpu_pause();
        }
        if (!woke) {
            break;
        }
    }
}

void sc_mt_scheduler::simulate_quantum(const sc_time& until_t)
{
    ensure_async_pool();
    const uint64_t until_val = until_t.value();
    const std::size_t W = m_async_workers.size();

    if (SC_UNLIKELY_(!m_async_assigned &&
                     (!m_async_staged_threads.empty() || !m_async_staged_methods.empty()))) {
        if (parse_stats_enabled()) {
            m_async_stats = true;
        }
        assign_async_workers();
    }

    if (!m_async_staged_threads.empty()) {
        for (sc_thread_handle th : m_async_staged_threads) {
            if (th != nullptr) {
                int32_t wid = resolve_worker_id(static_cast<sc_process_b*>(th));
                m_async_workers[static_cast<std::size_t>(wid)]->local_runnable.push_back(th);
            }
        }
        m_async_staged_threads.clear();
    }
    if (!m_async_staged_methods.empty()) {
        for (sc_method_handle mh : m_async_staged_methods) {
            if (mh != nullptr) {
                int32_t wid = resolve_worker_id(static_cast<sc_process_b*>(mh));
                m_async_workers[static_cast<std::size_t>(wid)]->local_methods.push_back(mh);
            }
        }
        m_async_staged_methods.clear();
    }
    while (sc_thread_handle th = pop_thread()) {
        int32_t wid = resolve_worker_id(static_cast<sc_process_b*>(th));
        th->set_next_runnable(queued_thread_sentinel());
        m_async_workers[static_cast<std::size_t>(wid)]->local_runnable.push_back(th);
    }
    while (sc_method_handle mh = pop_method()) {
        int32_t wid = resolve_worker_id(static_cast<sc_process_b*>(mh));
        mh->set_next_runnable(queued_method_sentinel());
        m_async_workers[static_cast<std::size_t>(wid)]->local_methods.push_back(mh);
    }

    // Drain any pre-existing timed events onto W0's local timed heap
    while (!m_timed_heap.empty()) {
        timed_entry te = heap_pop(m_timed_heap);
        if (te.et->event() != nullptr) {
            heap_push(m_async_workers[0]->local_timed_heap, te);
        } else {
            delete te.et;
        }
    }

    const uint64_t start_val = m_simc->m_curr_time.value();
    for (auto* aw : m_async_workers) {
        aw->cur_time = start_val;
        aw->local_time.store(start_val, std::memory_order_release);
    }

    m_quantum_ticks = sc_time(static_cast<double>(m_quantum_ns), SC_NS).value();
    m_quantum_until_val = until_val;
    m_async_wave_count++;
    m_simc->m_execution_phase = sc_simcontext::phase_evaluate;
    m_async_abort.store(false, std::memory_order_relaxed);
    m_async_active_mask.store((1ULL << static_cast<unsigned>(W)) - 1ULL, std::memory_order_release);
    m_in_parallel_wave.store(true, std::memory_order_release);
    g_sc_mt_wave_active.store(true, std::memory_order_release);
    g_sc_async_mt_active.store(true, std::memory_order_release);
    g_sc_quantum_mt_active.store(true, std::memory_order_release);

    const uint64_t gen = m_async_wave_gen.fetch_add(1, std::memory_order_acq_rel) + 1;
    if (m_async_sleeping.load(std::memory_order_seq_cst) > 0u) {
        {
            std::lock_guard<std::mutex> lk(m_async_sleep_mtx);
        }
        m_async_sleep_cv.notify_all();
    }

    tl_sched = this;
    tl_worker_id = 0;
    quantum_run_worker(0);

    for (std::size_t i = 1; i < W; ++i) {
        while (m_async_workers[i]->done_gen.load(std::memory_order_acquire) != gen) {
            cpu_pause();
        }
    }

    tl_sched = nullptr;
    tl_worker_id = -1;
    g_sc_quantum_mt_active.store(false, std::memory_order_release);
    g_sc_async_mt_active.store(false, std::memory_order_release);
    g_sc_mt_wave_active.store(false, std::memory_order_release);
    m_in_parallel_wave.store(false, std::memory_order_release);

    uint64_t max_t = start_val;
    uint64_t tot_ts = 0;
    for (auto* aw : m_async_workers) {
        if (aw->cur_time > max_t) max_t = aw->cur_time;
        tot_ts += aw->stat_local_timesteps;
        for (const auto& te : aw->local_timed_heap) {
            if (te.et->event() != nullptr) {
                heap_push(m_timed_heap, te);
            } else {
                delete te.et;
            }
        }
        aw->local_timed_heap.clear();
    }
    m_async_timestep_count += tot_ts;
    if (max_t > start_val) {
        m_simc->m_curr_time = sc_time::from_value(max_t);
    }
}

} // namespace sc_core

#else

namespace sc_core {

SC_FAST_TLS sc_simcontext*          tl_sched_fast_delta_simc     = nullptr;
SC_FAST_TLS std::vector<sc_event*>* tl_sched_fast_delta_vec      = nullptr;
SC_FAST_TLS sc_simcontext*          tl_sched_fast_notify_simc    = nullptr;
SC_FAST_TLS std::vector<uint64_t>*  tl_sched_fast_notify_threads = nullptr;
SC_FAST_TLS std::vector<uint64_t>*  tl_sched_fast_notify_methods = nullptr;

sc_mt_scheduler::sc_mt_scheduler(sc_simcontext* simc)
    : m_simc(simc), m_mode(0), m_num_threads(1), m_suspended(false),
      m_in_parallel_wave(false), m_batching_notify_pushes(false),
      m_saw_slow_push(false), m_pending_timestep_et(nullptr),
      m_has_cross_cancels(false), m_has_destroyed_imm(false)
{}

sc_mt_scheduler::~sc_mt_scheduler() = default;
void sc_mt_scheduler::begin_wave(bool) noexcept {}
void sc_mt_scheduler::end_wave(bool) noexcept {}
void sc_mt_scheduler::defer_immediate_notify(sc_event*, sc_process_b*) noexcept {}
void sc_mt_scheduler::cancel_deferred_immediate(sc_event*) noexcept {}
void sc_mt_scheduler::flush_deferred_immediates() noexcept {}
void sc_mt_scheduler::flush_pending_batches() noexcept {}
void sc_mt_scheduler::finish_update_phase(bool) noexcept {}
bool sc_mt_scheduler::has_local_delta_events() const noexcept { return false; }
void sc_mt_scheduler::flush_worker_batches() noexcept {}
void sc_mt_scheduler::flush_notify_pushes() noexcept {}

uint64_t sc_mt_scheduler::resolve_island_id(sc_process_b*) { return 0; }
int32_t sc_mt_scheduler::resolve_worker_id(sc_process_b*) noexcept { return 0; }
void sc_mt_scheduler::async_record_event_waiter(sc_event*, sc_process_b*) noexcept {}
void sc_mt_scheduler::async_clear_event_route(sc_event*) noexcept {}
void sc_mt_scheduler::async_push_local_thread(int32_t, sc_thread_handle) noexcept {}
void sc_mt_scheduler::clear_runnables() {}
bool sc_mt_scheduler::runnable_is_empty() const { return true; }
void sc_mt_scheduler::push_method(sc_method_handle, bool) {}
void sc_mt_scheduler::execute_method_next(sc_method_handle) {}
void sc_mt_scheduler::remove_method(sc_method_handle) {}
sc_method_handle sc_mt_scheduler::pop_method() { return nullptr; }
void sc_mt_scheduler::push_thread(sc_thread_handle, bool) {}
void sc_mt_scheduler::execute_thread_next(sc_thread_handle) {}
void sc_mt_scheduler::remove_thread(sc_thread_handle) {}
sc_thread_handle sc_mt_scheduler::pop_thread() { return nullptr; }
int sc_mt_scheduler::add_delta_event(sc_event*) { return -1; }
void sc_mt_scheduler::remove_delta_event(sc_event*) {}
bool sc_mt_scheduler::delta_events_pending() const { return false; }
void sc_mt_scheduler::drain_delta_events() {}
void sc_mt_scheduler::add_timed_event(sc_event_timed*) {}
bool sc_mt_scheduler::next_time(sc_time&) const { return false; }
bool sc_mt_scheduler::trigger_timed_events_at(const sc_time&) { return false; }
void sc_mt_scheduler::crunch(bool) {}
void sc_mt_scheduler::simulate(const sc_time&) {}
void sc_mt_scheduler::report_async_stats() const noexcept {}
bool sc_mt_scheduler::try_chain_next_delta_in_cor(std::vector<uint64_t>&, int32_t&) noexcept { return false; }

} // namespace sc_core

#endif // SC_ENABLE_MT_SCHED
