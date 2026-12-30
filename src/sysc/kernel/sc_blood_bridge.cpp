/*****************************************************************************
  sc_blood_bridge.cpp -- Internal C++ bridge to the Blood scheduler backend.
 *****************************************************************************/

#include "sysc/kernel/sc_blood_bridge.h"

#ifdef SC_ENABLE_BLOOD_SCHEDULER

#include "sc_blood_sched.h"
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
#include <cstdlib>
#include <cstring>
#include <functional>
#include <limits>
#include <string>
#include <thread>

namespace sc_core {

SC_FAST_TLS sc_simcontext*          tl_blood_fast_delta_simc     = nullptr;
SC_FAST_TLS std::vector<sc_event*>* tl_blood_fast_delta_vec      = nullptr;
SC_FAST_TLS sc_simcontext*          tl_blood_fast_notify_simc    = nullptr;
SC_FAST_TLS std::vector<uint64_t>*  tl_blood_fast_notify_threads = nullptr;
SC_FAST_TLS std::vector<uint64_t>*  tl_blood_fast_notify_methods = nullptr;

namespace {

// Non-null sentinel written to sc_process_b::m_runnable_p while queued in Blood
// so existing O(1) is_runnable() / next_runnable() != nullptr checks stay valid.
inline sc_method_handle queued_method_sentinel()
{
    return reinterpret_cast<sc_method_handle>(static_cast<uintptr_t>(1));
}

inline sc_thread_handle queued_thread_sentinel()
{
    return reinterpret_cast<sc_thread_handle>(static_cast<uintptr_t>(1));
}

uint32_t parse_blood_mode()
{
    const char* env = std::getenv("SC_BLOOD_MODE");
    if (!env || !env[0]) {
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

uint64_t parse_quantum_ns()
{
    const char* env = std::getenv("SC_BLOOD_QUANTUM_NS");
    if (!env || !env[0]) {
        return 2000u; // 2 us default sliding quantum window
    }
    long long v = std::atoll(env);
    return (v >= 0) ? static_cast<uint64_t>(v) : 2000u;
}

uint32_t parse_partition_mode()
{
    const char* env = std::getenv("SC_BLOOD_PARTITION");
    if (!env || !env[0] || std::strcmp(env, "subsys") == 0) {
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

uint32_t parse_blood_threads(uint32_t mode)
{
    if (mode == 0u) {
        return 1u;
    }
    const char* env = std::getenv("SC_BLOOD_THREADS");
    if (env && env[0]) {
        long val = std::strtol(env, nullptr, 10);
        if (val >= 1 && val <= 64) {
            return static_cast<uint32_t>(val);
        }
    }
    // Default to 1 thread unless SC_BLOOD_THREADS is explicitly requested,
    // or auto-scale up to 8 when SC_BLOOD_THREADS=auto.
    if (env && std::strcmp(env, "auto") == 0) {
        unsigned int hw = std::thread::hardware_concurrency();
        return hw > 8u ? 8u : (hw > 0u ? hw : 1u);
    }
    return 1u;
}

void check_blood_trap(const char* op)
{
    int32_t code = sc_blood_last_trap_code();
    if (code != 0) {
        const char* msg = sc_blood_last_trap_msg();
        std::string full = std::string("Blood scheduler trap in ") + op +
                           " (code=" + std::to_string(code) + "): " +
                           (msg ? msg : "<no message>");
        SC_REPORT_FATAL(SC_ID_INTERNAL_ERROR_, full.c_str());
    }
}

struct blood_thread_guard
{
    blood_thread_guard()  { (void)sc_blood_thread_enter(); }
    ~blood_thread_guard() { sc_blood_thread_leave(); }
};

inline void ensure_blood_thread()
{
    thread_local blood_thread_guard guard;
    (void)guard;
}

// Per-OS-thread worker slot binding for zero-lock delta/timed event batching
static thread_local sc_blood_bridge* tl_blood_bridge    = nullptr;
static thread_local int32_t          tl_blood_worker_id = -1;

// Sentinel written to sc_event::m_delta_event_index while buffered in a worker batch
constexpr int BUFFERED_DELTA_INDEX = -2;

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

// ----------------------------------------------------------------------------
// noexcept extern "C" trampolines invoked by Blood via @indirect callbacks.
// C++ exceptions MUST NEVER unwind across Blood frames.
// ----------------------------------------------------------------------------

extern "C" int32_t blood_cb_clear_proc(uint64_t proc_ptr) noexcept
{
    return sc_blood_bridge::cb_clear_proc(proc_ptr);
}

extern "C" int32_t blood_cb_run_method(uint64_t simc_u64, uint64_t method_u64) noexcept
{
    return sc_blood_bridge::cb_run_method(simc_u64, method_u64);
}

extern "C" int32_t blood_cb_run_thread_batch_1t(uint64_t simc_u64, const uint64_t* procs, std::size_t len) noexcept
{
    return sc_blood_bridge::cb_run_thread_batch_1t(simc_u64, procs, len);
}

extern "C" int32_t blood_cb_run_thread_batch_raw_mt(uint64_t simc_u64, uint64_t procs_ptr, uint64_t procs_len) noexcept
{
    return sc_blood_bridge::cb_run_thread_batch_raw_mt(simc_u64, procs_ptr, procs_len);
}

// Word indices matching Blood's EX_* constants in lib.blood
enum BloodExIdx : std::size_t
{
    EX_T0 = 0,
    EX_E0 = 1,
    EX_T1 = 2,
    EX_E1 = 3,
    EX_TIMED_TIMES_PTR = 4,
    EX_TIMED_ETS_PTR = 5,
    EX_TIMED_LEN = 6,
    EX_THREADS_PTR = 7,
    EX_THREADS_LEN = 8,
    EX_METHODS_PTR = 9,
    EX_METHODS_LEN = 10,
    EX_HEAP_TOP_TIME = 11,
    EX_HEAP_TOP_ET = 12,
    EX_HEAP_PTR = 13,
    EX_HEAP_LEN = 14,
    EX_DELTA_ADD = 15,
    EX_WAKE_ADD = 16
};

struct BloodTimedEntryView
{
    uint64_t notify_time;
    uint64_t et_ptr;
};

extern "C" int32_t blood_cb_step_1t(uint64_t simc_u64, uint64_t procs_ptr, uint64_t procs_len, uint32_t can_fuse) noexcept
{
    return sc_blood_bridge::cb_step_1t(simc_u64, procs_ptr, procs_len, can_fuse);
}

extern "C" int32_t blood_cb_trigger_timed_one(uint64_t simc_u64, uint64_t target_t, uint64_t et_u64) noexcept
{
    return sc_blood_bridge::cb_trigger_timed_one(simc_u64, target_t, et_u64);
}

extern "C" int32_t blood_cb_trigger_timed(uint64_t simc_u64, uint64_t target_t, const uint64_t* ets, std::size_t len) noexcept
{
    return sc_blood_bridge::cb_trigger_timed(simc_u64, target_t, ets, len);
}

extern "C" int32_t blood_cb_async_suspend(uint64_t simc_u64) noexcept
{
    return sc_blood_bridge::cb_async_suspend(simc_u64);
}

extern "C" int32_t blood_cb_run_update(uint64_t simc_u64, uint32_t empty_eval) noexcept
{
    return sc_blood_bridge::cb_run_update(simc_u64, empty_eval);
}

extern "C" int32_t blood_cb_trigger_events_batch(uint64_t simc_u64, const uint64_t* evs, std::size_t len, uint32_t inc_delta) noexcept
{
    return sc_blood_bridge::cb_trigger_events_batch(simc_u64, evs, len, inc_delta);
}

extern "C" int32_t blood_cb_delta_hook(uint64_t simc_u64, uint32_t kind, uint64_t arg) noexcept
{
    return sc_blood_bridge::cb_delta_hook(simc_u64, kind, arg);
}

extern "C" uint64_t blood_cb_slice_addr(const uint64_t* ptr, std::size_t len) noexcept
{
    return sc_blood_bridge::cb_slice_addr(ptr, len);
}

} // namespace

int32_t sc_blood_bridge::cb_clear_proc(uint64_t proc_ptr) noexcept
{
    auto* proc = reinterpret_cast<sc_process_b*>(static_cast<uintptr_t>(proc_ptr));
    if (proc != nullptr) {
        if (proc->proc_kind() == SC_METHOD_PROC_) {
            static_cast<sc_method_handle>(proc)->set_next_runnable(nullptr);
        } else {
            static_cast<sc_thread_handle>(proc)->set_next_runnable(nullptr);
        }
    }
    return 0;
}

int32_t sc_blood_bridge::cb_run_method(uint64_t simc_u64, uint64_t method_u64) noexcept
{
    auto* simc = reinterpret_cast<sc_simcontext*>(static_cast<uintptr_t>(simc_u64));
    auto* method_h = reinterpret_cast<sc_method_handle>(static_cast<uintptr_t>(method_u64));
    return simc->blood_run_method(method_h);
}

int32_t sc_blood_bridge::cb_run_thread_batch_1t(uint64_t simc_u64, const uint64_t* procs, std::size_t len) noexcept
{
    auto* simc = reinterpret_cast<sc_simcontext*>(static_cast<uintptr_t>(simc_u64));
    simc->m_execution_phase = sc_simcontext::phase_evaluate;
    if (simc->blood_bridge() != nullptr) {
        simc->blood_bridge()->begin_wave(false);
    }
    return simc->blood_run_threads_batch(procs, len, /*is_mt=*/false);
}

int32_t sc_blood_bridge::cb_run_thread_batch_raw_mt(uint64_t simc_u64, uint64_t procs_ptr, uint64_t procs_len) noexcept
{
    auto* simc = reinterpret_cast<sc_simcontext*>(static_cast<uintptr_t>(simc_u64));
    auto* procs = reinterpret_cast<const uint64_t*>(static_cast<uintptr_t>(procs_ptr));
    return simc->blood_run_threads_batch(procs, static_cast<std::size_t>(procs_len), /*is_mt=*/true);
}

bool sc_blood_bridge::try_chain_next_delta_in_cor(
    std::vector<uint64_t>& out_threads, int32_t& exit_rc) noexcept
{
    if (SC_UNLIKELY_(m_saw_blood_push ||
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
        exit_rc = 4; // STEP_FUSED_DELTA_DONE
        return false;
    }

    // Clear curr_proc so trigger_waiters() never skips the thread that just yielded
    sc_tl_curr_proc_info.process_handle = nullptr;
    sc_tl_curr_proc_info.kind = SC_NO_PROC_;
    sc_tl_current_writer = nullptr;

    m_batching_notify_pushes = true;
    tl_blood_fast_notify_simc = m_simc;
    tl_blood_fast_notify_threads = &m_notify_thread_ptrs;
    tl_blood_fast_notify_methods = &m_notify_method_ptrs;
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
        tl_blood_fast_notify_simc = nullptr;
        tl_blood_fast_notify_threads = nullptr;
        flush_notify_pushes();
        m_simc->set_error(sc_handle_exception());
        exit_rc = 1;
        return false;
    }
    tl_blood_fast_notify_simc = nullptr;
    tl_blood_fast_notify_threads = nullptr;
    m_batching_notify_pushes = false;

    const std::size_t nt = m_notify_thread_ptrs.size();
    const std::size_t nm = m_notify_method_ptrs.size();

    if (SC_UNLIKELY_(m_simc->m_paused.load(std::memory_order_relaxed) ||
                     m_simc->m_forced_stop.load(std::memory_order_relaxed))) {
        flush_notify_pushes();
        exit_rc = 5; // STEP_FUSED_STOP_OR_PAUSE
        return false;
    }
    if (SC_UNLIKELY_(m_saw_blood_push)) {
        flush_notify_pushes();
        exit_rc = 6; // STEP_FUSED_NEED_CRUNCH
        return false;
    }
    if (SC_UNLIKELY_(nm > 0u)) {
        m_step_cur_methods.swap(m_notify_method_ptrs);
        m_notify_method_ptrs.clear();
        m_xfer_threads.swap(m_notify_thread_ptrs);
        m_notify_thread_ptrs.clear();
        exit_rc = 8; // STEP_CHAIN_HAS_METHODS (handled directly in cb_step_1t, 0 FFI!)
        return false;
    }
    if (nt == 0u) {
        exit_rc = 4; // STEP_FUSED_DELTA_DONE
        return false;
    }

    out_threads.swap(m_notify_thread_ptrs);
    m_notify_thread_ptrs.clear();
    m_simc->m_execution_phase = sc_simcontext::phase_evaluate;
    exit_rc = 0;
    return true;
}

int32_t sc_blood_bridge::cb_step_1t(
    uint64_t simc_u64, uint64_t procs_ptr, uint64_t procs_len,
    uint32_t can_fuse) noexcept
{
    auto* simc = reinterpret_cast<sc_simcontext*>(static_cast<uintptr_t>(simc_u64));
    const uint64_t* cur_procs = reinterpret_cast<const uint64_t*>(static_cast<uintptr_t>(procs_ptr));
    std::size_t cur_len = static_cast<std::size_t>(procs_len);
    sc_blood_bridge* bridge = simc->blood_bridge();
    uint64_t* ex = bridge->m_ex;
    uint64_t deltas_done = 0;
    uint64_t wakeups_done = 0;

    auto pack_timed_to_ex = [&](worker_batch& wb) noexcept {
        ex[EX_DELTA_ADD] = deltas_done;
        ex[EX_WAKE_ADD] = wakeups_done;
        const std::size_t nt = wb.timed_times.size();
        ex[EX_TIMED_LEN] = static_cast<uint64_t>(nt);
        if (nt == 1u) {
            ex[EX_T0] = wb.timed_times[0];
            ex[EX_E0] = wb.timed_ets[0];
            wb.timed_times.clear();
            wb.timed_ets.clear();
        } else if (nt == 2u) {
            ex[EX_T0] = wb.timed_times[0];
            ex[EX_E0] = wb.timed_ets[0];
            ex[EX_T1] = wb.timed_times[1];
            ex[EX_E1] = wb.timed_ets[1];
            wb.timed_times.clear();
            wb.timed_ets.clear();
        } else if (nt > 2u) {
            bridge->m_xfer_timed_times.swap(wb.timed_times);
            bridge->m_xfer_timed_ets.swap(wb.timed_ets);
            wb.timed_times.clear();
            wb.timed_ets.clear();
            ex[EX_TIMED_TIMES_PTR] = static_cast<uint64_t>(reinterpret_cast<uintptr_t>(bridge->m_xfer_timed_times.data()));
            ex[EX_TIMED_ETS_PTR] = static_cast<uint64_t>(reinterpret_cast<uintptr_t>(bridge->m_xfer_timed_ets.data()));
        }
    };

    const bool can_chain = (can_fuse != 0u &&
                            !simc->m_something_to_trace &&
                            !simc->m_stage_cb_registry->has_update_callbacks() &&
                            simc->sched_profiler() == nullptr);

    bridge->m_step_cur_methods.clear();
    bridge->m_step_imm_methods.clear();
    bridge->m_step_imm_threads.clear();
    if (bridge->m_has_step_methods) {
        bridge->m_has_step_methods = false;
        bridge->m_step_cur_methods.swap(bridge->m_xfer_methods);
        bridge->m_xfer_methods.clear();
    }

    auto flush_step_1t_queues_to_blood = [&]() noexcept {
        bridge->m_in_step_1t_eval = false;
        if (!bridge->m_step_cur_methods.empty()) {
            for (uint64_t mp : bridge->m_step_cur_methods) {
                if (mp != 0u) {
                    (void)sc_blood_sched_push_method(bridge->m_handle, mp, 0u);
                }
            }
            bridge->m_step_cur_methods.clear();
        }
        if (!bridge->m_step_imm_methods.empty()) {
            for (uint64_t mp : bridge->m_step_imm_methods) {
                if (mp != 0u) {
                    (void)sc_blood_sched_push_method(bridge->m_handle, mp, 0u);
                }
            }
            bridge->m_step_imm_methods.clear();
        }
        if (!bridge->m_step_imm_threads.empty()) {
            for (uint64_t tp : bridge->m_step_imm_threads) {
                if (tp != 0u) {
                    (void)sc_blood_sched_push_thread(bridge->m_handle, tp, 0u, 0u);
                }
            }
            bridge->m_step_imm_threads.clear();
        }
    };

    while (true) {
        simc->m_execution_phase = sc_simcontext::phase_evaluate;
        bridge->m_saw_blood_push = false;
        bridge->begin_wave(false);
        bridge->m_in_step_1t_eval = true;

        bool ran_any = false;
        int32_t chained_exit_rc = 0;

        // 1. EVALUATION PHASE (handles BOTH SC_METHODs and SC_THREADs + immediate notifies, 0 FFI!)
        while (true) {
            // 1a. Execute pending SC_METHODs (draining immediate-notified methods first)
            if (!bridge->m_step_cur_methods.empty()) {
                const bool has_prof = (simc->sched_profiler() != nullptr);
                while (!bridge->m_step_cur_methods.empty()) {
                    const std::size_t nm_run = bridge->m_step_cur_methods.size();
                    for (std::size_t i = 0; i < nm_run; ++i) {
                        uint64_t mp = bridge->m_step_cur_methods[i];
                        if (SC_UNLIKELY_(mp == 0u)) {
                            continue;
                        }
                        bridge->m_step_cur_methods[i] = 0u;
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
                            bridge->m_in_step_1t_eval = false;
                            bridge->m_step_cur_methods.clear();
                            bridge->m_step_imm_methods.clear();
                            bridge->m_step_imm_threads.clear();
                            tl_blood_fast_delta_simc = nullptr;
                            tl_blood_fast_delta_vec = nullptr;
                            tl_blood_bridge = nullptr;
                            tl_blood_worker_id = -1;
                            bridge->flush_worker_batches();
                            return 1;
                        }
                        if (SC_UNLIKELY_(simc->m_forced_stop.load(std::memory_order_relaxed) &&
                                         sc_get_stop_mode() == SC_STOP_IMMEDIATE)) {
                            simc->reset_curr_proc();
                            bridge->m_in_step_1t_eval = false;
                            bridge->m_step_cur_methods.clear();
                            bridge->m_step_imm_methods.clear();
                            bridge->m_step_imm_threads.clear();
                            tl_blood_fast_delta_simc = nullptr;
                            tl_blood_fast_delta_vec = nullptr;
                            tl_blood_bridge = nullptr;
                            tl_blood_worker_id = -1;
                            pack_timed_to_ex(bridge->m_worker_batches[0]);
                            return 2;
                        }
                    }
                    bridge->m_step_cur_methods.clear();
                    if (!bridge->m_step_imm_methods.empty()) {
                        bridge->m_step_cur_methods.swap(bridge->m_step_imm_methods);
                    }
                }
                simc->reset_curr_proc();
            }

            // Append any immediate threads woken by SC_METHODs to this wave's thread queue
            // (exact IEEE 1666: threads woken during method wave run in the same thread toggle)
            if (!bridge->m_step_imm_threads.empty()) {
                if (cur_len == 0u) {
                    bridge->m_xfer_threads.swap(bridge->m_step_imm_threads);
                    bridge->m_step_imm_threads.clear();
                } else {
                    if (cur_procs != bridge->m_xfer_threads.data()) {
                        bridge->m_xfer_threads.assign(cur_procs, cur_procs + cur_len);
                    }
                    bridge->m_xfer_threads.insert(
                        bridge->m_xfer_threads.end(),
                        bridge->m_step_imm_threads.begin(),
                        bridge->m_step_imm_threads.end());
                    bridge->m_step_imm_threads.clear();
                }
                cur_procs = bridge->m_xfer_threads.data();
                cur_len = bridge->m_xfer_threads.size();
            }

            // 1b. Execute pending SC_THREADs
            if (cur_len > 0u) {
                const bool allow_cor_chain = can_chain &&
                                             bridge->m_step_imm_methods.empty() &&
                                             bridge->m_step_imm_threads.empty();
                int32_t rc = simc->blood_run_threads_batch_1t_chained(
                    cur_procs, cur_len, allow_cor_chain, deltas_done, wakeups_done, chained_exit_rc);
                cur_len = 0u;
                cur_procs = nullptr;
                if (SC_UNLIKELY_(rc != 0)) {
                    if (rc == 1 || rc == 2) {
                        bridge->m_in_step_1t_eval = false;
                        bridge->m_step_cur_methods.clear();
                        bridge->m_step_imm_methods.clear();
                        bridge->m_step_imm_threads.clear();
                        tl_blood_fast_delta_simc = nullptr;
                        tl_blood_fast_delta_vec = nullptr;
                        tl_blood_bridge = nullptr;
                        tl_blood_worker_id = -1;
                        if (deltas_done > 0u) {
                            ex[EX_DELTA_ADD] = deltas_done;
                            ex[EX_WAKE_ADD] = wakeups_done;
                        }
                        return rc;
                    }
                    // rc == STEP_SKIPPED (3): thread(s) had no coroutine; only empty if no methods ran
                    if (!ran_any && bridge->m_step_imm_methods.empty() &&
                        bridge->m_step_imm_threads.empty()) {
                        flush_step_1t_queues_to_blood();
                        if (deltas_done == 0u) {
                            return rc;
                        }
                        ex[EX_DELTA_ADD] = deltas_done;
                        ex[EX_WAKE_ADD] = wakeups_done;
                        return 7; // STEP_CONTINUE_EMPTY_EVAL
                    }
                } else {
                    ran_any = true;
                }
                if (chained_exit_rc != 0) {
                    break;
                }
            }

            // Drain any immediate notifications emitted during thread execution
            if (!bridge->m_step_imm_methods.empty()) {
                bridge->m_step_cur_methods.swap(bridge->m_step_imm_methods);
            }
            if (!bridge->m_step_imm_threads.empty()) {
                bridge->m_xfer_threads.swap(bridge->m_step_imm_threads);
                bridge->m_step_imm_threads.clear();
                cur_procs = bridge->m_xfer_threads.data();
                cur_len = bridge->m_xfer_threads.size();
            }
            if (bridge->m_step_cur_methods.empty() && cur_len == 0u) {
                break;
            }
        }

        bridge->m_in_step_1t_eval = false;

        if (chained_exit_rc == 8) {
            // In-coroutine Notify Phase woke SC_METHOD(s) (+ optional SC_THREADs):
            // continue immediately into next delta cycle with 0 FFI!
            cur_procs = bridge->m_xfer_threads.empty() ? nullptr : bridge->m_xfer_threads.data();
            cur_len = bridge->m_xfer_threads.size();
            continue;
        }
        if (SC_LIKELY_(chained_exit_rc != 0)) {
            tl_blood_fast_delta_simc = nullptr;
            tl_blood_fast_delta_vec = nullptr;
            tl_blood_bridge = nullptr;
            tl_blood_worker_id = -1;
            if (chained_exit_rc == 1) {
                bridge->flush_worker_batches();
                return 1;
            }
            pack_timed_to_ex(bridge->m_worker_batches[0]);
            return chained_exit_rc;
        }

        if (SC_UNLIKELY_(!ran_any)) {
            flush_step_1t_queues_to_blood();
            if (deltas_done == 0u) {
                return 3; // STEP_SKIPPED
            }
            ex[EX_DELTA_ADD] = deltas_done;
            ex[EX_WAKE_ADD] = wakeups_done;
            return 7; // STEP_CONTINUE_EMPTY_EVAL
        }

        if (SC_UNLIKELY_(can_fuse == 0u ||
                         bridge->m_saw_blood_push ||
                         bridge->m_has_cross_cancels.load(std::memory_order_relaxed) ||
                         simc->m_forced_stop.load(std::memory_order_relaxed) ||
                         simc->m_paused.load(std::memory_order_relaxed) ||
                         simc->ext()->has_collectables.load(std::memory_order_relaxed) ||
                         simc->m_something_to_trace ||
                         simc->m_stage_cb_registry->has_update_callbacks() ||
                         simc->sched_profiler() != nullptr)) {
            flush_step_1t_queues_to_blood();
            ex[EX_DELTA_ADD] = deltas_done;
            ex[EX_WAKE_ADD] = wakeups_done;
            return 0;
        }

        // 2. UPDATE PHASE (inline, zero FFI!)
        simc->m_change_stamp++;
        if (SC_UNLIKELY_(simc->m_prim_channel_registry->pending_updates())) {
            simc->m_execution_phase = sc_simcontext::phase_update;
            try {
                simc->m_prim_channel_registry->perform_update();
            } catch (...) {
                bridge->end_wave(false);
                simc->set_error(sc_handle_exception());
                return 1;
            }
            if (SC_UNLIKELY_(simc->m_forced_stop.load(std::memory_order_relaxed) ||
                             bridge->m_saw_blood_push ||
                             bridge->m_has_cross_cancels.load(std::memory_order_relaxed))) {
                ex[EX_DELTA_ADD] = deltas_done;
                ex[EX_WAKE_ADD] = wakeups_done;
                ex[EX_TIMED_LEN] = 0u;
                bridge->end_wave(false);
                return simc->m_forced_stop.load(std::memory_order_relaxed) ? 5 : 6;
            }
        }

        // 3. NOTIFY PHASE (inline, zero FFI!)
        simc->m_execution_phase = sc_simcontext::phase_notify;
        simc->m_delta_count++;
        deltas_done++;

        auto& wb = bridge->m_worker_batches[0];
        if (wb.delta_evs.empty()) {
            tl_blood_fast_delta_simc = nullptr;
            tl_blood_fast_delta_vec = nullptr;
            tl_blood_bridge = nullptr;
            tl_blood_worker_id = -1;
            pack_timed_to_ex(wb);
            return 4; // STEP_FUSED_DELTA_DONE
        }

        // Trigger local delta events in exact IEEE 1666 reverse order
        bridge->m_batching_notify_pushes = true;
        tl_blood_fast_notify_simc = simc;
        tl_blood_fast_notify_threads = &bridge->m_notify_thread_ptrs;
        tl_blood_fast_notify_methods = &bridge->m_notify_method_ptrs;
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
            tl_blood_fast_notify_simc = nullptr;
            tl_blood_fast_notify_threads = nullptr;
            bridge->flush_notify_pushes();
            bridge->end_wave(false);
            simc->set_error(sc_handle_exception());
            return 1;
        }
        tl_blood_fast_notify_simc = nullptr;
        tl_blood_fast_notify_threads = nullptr;
        bridge->m_batching_notify_pushes = false;

        const std::size_t nt = bridge->m_notify_thread_ptrs.size();
        const std::size_t nm = bridge->m_notify_method_ptrs.size();

        if (SC_UNLIKELY_(simc->m_paused.load(std::memory_order_relaxed) ||
                         simc->m_forced_stop.load(std::memory_order_relaxed))) {
            bridge->flush_notify_pushes();
            tl_blood_fast_delta_simc = nullptr;
            tl_blood_fast_delta_vec = nullptr;
            tl_blood_bridge = nullptr;
            tl_blood_worker_id = -1;
            pack_timed_to_ex(wb);
            return 5; // STEP_FUSED_STOP_OR_PAUSE
        }

        if (SC_UNLIKELY_(bridge->m_saw_blood_push)) {
            bridge->flush_notify_pushes();
            tl_blood_fast_delta_simc = nullptr;
            tl_blood_fast_delta_vec = nullptr;
            tl_blood_bridge = nullptr;
            tl_blood_worker_id = -1;
            pack_timed_to_ex(wb);
            return 6; // STEP_FUSED_NEED_CRUNCH
        }

        if (nt == 0u && nm == 0u) {
            tl_blood_fast_delta_simc = nullptr;
            tl_blood_fast_delta_vec = nullptr;
            tl_blood_bridge = nullptr;
            tl_blood_worker_id = -1;
            pack_timed_to_ex(wb);
            return 4; // STEP_FUSED_DELTA_DONE
        }

        // Chain immediately into next delta cycle (BOTH SC_METHODs and SC_THREADs, 0 FFI!)
        if (nm > 0u) {
            bridge->m_step_cur_methods.swap(bridge->m_notify_method_ptrs);
            bridge->m_notify_method_ptrs.clear();
        }
        if (nt > 0u) {
            bridge->m_xfer_threads.swap(bridge->m_notify_thread_ptrs);
            bridge->m_notify_thread_ptrs.clear();
            cur_procs = bridge->m_xfer_threads.data();
            cur_len = nt;
        } else {
            cur_procs = nullptr;
            cur_len = 0u;
        }
    }
}

int32_t sc_blood_bridge::cb_trigger_timed_one(
    uint64_t simc_u64, uint64_t target_t, uint64_t et_u64) noexcept
{
    auto* et = reinterpret_cast<sc_event_timed*>(static_cast<uintptr_t>(et_u64));
    sc_event* e = et->event();
    if (SC_UNLIKELY_(e == nullptr)) {
        delete et;
        return 0; // cancelled; do NOT advance m_curr_time
    }

    auto* simc = reinterpret_cast<sc_simcontext*>(static_cast<uintptr_t>(simc_u64));
    sc_blood_bridge* bridge = simc->blood_bridge();
    bridge->m_saw_blood_push = false;

    const sc_time t = sc_time::from_value(target_t);
    if (SC_LIKELY_(t > simc->m_curr_time)) {
        if (SC_LIKELY_(!simc->m_something_to_trace &&
                       !simc->m_stage_cb_registry->has_timestep_callbacks() &&
                       simc->sched_profiler() == nullptr)) {
            simc->m_curr_time = t;
            simc->m_change_stamp++;
            simc->m_initial_delta_count_at_current_time = simc->m_delta_count;
        } else {
            bridge->m_pending_timestep_et = et;
            try {
                simc->do_timestep(t);
            } catch (...) {
                bridge->m_pending_timestep_et = nullptr;
                delete et;
                simc->set_error(sc_handle_exception());
                return -1;
            }
            bridge->m_pending_timestep_et = nullptr;
            e = et->event();
        }
    }

    delete et;
    if (SC_UNLIKELY_(e == nullptr)) {
        bridge->m_ex[EX_THREADS_LEN] = 0u;
        bridge->m_ex[EX_METHODS_LEN] = 0u;
        bridge->m_ex[EX_THREADS_PTR] = 0u;
        bridge->m_ex[EX_METHODS_PTR] = 0u;
        return 1;
    }

    bridge->m_batching_notify_pushes = true;
    tl_blood_fast_notify_simc = simc;
    tl_blood_fast_notify_threads = &bridge->m_notify_thread_ptrs;
    tl_blood_fast_notify_methods = &bridge->m_notify_method_ptrs;
    try {
        e->trigger();
    } catch (...) {
        tl_blood_fast_notify_simc = nullptr;
        tl_blood_fast_notify_threads = nullptr;
        bridge->flush_notify_pushes();
        simc->set_error(sc_handle_exception());
        return -1;
    }
    tl_blood_fast_notify_simc = nullptr;
    tl_blood_fast_notify_threads = nullptr;
    bridge->m_batching_notify_pushes = false;

    uint64_t* ex = bridge->m_ex;
    const std::size_t nt = bridge->m_notify_thread_ptrs.size();
    const std::size_t nm = bridge->m_notify_method_ptrs.size();
    ex[EX_THREADS_LEN] = static_cast<uint64_t>(nt);
    ex[EX_METHODS_LEN] = static_cast<uint64_t>(nm);
    if (nt > 0u) {
        bridge->m_xfer_threads.swap(bridge->m_notify_thread_ptrs);
        bridge->m_notify_thread_ptrs.clear();
        ex[EX_THREADS_PTR] = static_cast<uint64_t>(reinterpret_cast<uintptr_t>(bridge->m_xfer_threads.data()));
    } else {
        ex[EX_THREADS_PTR] = 0u;
    }
    if (nm > 0u) {
        bridge->m_xfer_methods.swap(bridge->m_notify_method_ptrs);
        bridge->m_notify_method_ptrs.clear();
        ex[EX_METHODS_PTR] = static_cast<uint64_t>(reinterpret_cast<uintptr_t>(bridge->m_xfer_methods.data()));
    } else {
        ex[EX_METHODS_PTR] = 0u;
    }
    if (SC_LIKELY_((nt > 0u || nm > 0u) && !bridge->m_saw_blood_push &&
                   bridge->m_worker_batches[0].timed_times.empty() &&
                   !simc->m_forced_stop.load(std::memory_order_relaxed) &&
                   !simc->m_paused.load(std::memory_order_relaxed))) {
        bridge->m_has_step_methods = (nm > 0u);
        return 2; // 1T direct fast handoff to step_1t (threads + methods)
    }
    return 1;
}

int32_t sc_blood_bridge::cb_trigger_timed(
    uint64_t simc_u64, uint64_t target_t,
    const uint64_t* ets, std::size_t len) noexcept
{
    auto* simc = reinterpret_cast<sc_simcontext*>(static_cast<uintptr_t>(simc_u64));
    sc_blood_bridge* bridge = simc->blood_bridge();

    sc_event_timed* first_valid_et = nullptr;
    for (std::size_t i = 0; i < len; ++i) {
        auto* et = reinterpret_cast<sc_event_timed*>(static_cast<uintptr_t>(ets[i]));
        if (et->event() != nullptr) {
            first_valid_et = et;
            break;
        }
    }
    if (SC_UNLIKELY_(first_valid_et == nullptr)) {
        for (std::size_t i = 0; i < len; ++i) {
            auto* et = reinterpret_cast<sc_event_timed*>(static_cast<uintptr_t>(ets[i]));
            delete et;
        }
        return 0; // all cancelled; do NOT advance m_curr_time
    }

    bridge->m_saw_blood_push = false;
    const sc_time t = sc_time::from_value(target_t);
    if (t > simc->m_curr_time) {
        bridge->m_pending_timestep_et = first_valid_et;
        try {
            simc->do_timestep(t);
        } catch (...) {
            bridge->m_pending_timestep_et = nullptr;
            simc->set_error(sc_handle_exception());
            return -1;
        }
        bridge->m_pending_timestep_et = nullptr;
    }

    bridge->m_batching_notify_pushes = true;
    const bool is_1t = (bridge->m_num_threads <= 1u);
    if (is_1t) {
        tl_blood_fast_notify_simc = simc;
        tl_blood_fast_notify_threads = &bridge->m_notify_thread_ptrs;
        tl_blood_fast_notify_methods = &bridge->m_notify_method_ptrs;
    }
    try {
        for (std::size_t i = 0; i < len; ++i) {
            auto* et = reinterpret_cast<sc_event_timed*>(static_cast<uintptr_t>(ets[i]));
            sc_event* e = et->event();
            delete et;
            if (e != nullptr) {
                e->trigger();
            }
        }
    } catch (...) {
        tl_blood_fast_notify_simc = nullptr;
        tl_blood_fast_notify_threads = nullptr;
        bridge->flush_notify_pushes();
        simc->set_error(sc_handle_exception());
        return -1;
    }
    tl_blood_fast_notify_simc = nullptr;
    tl_blood_fast_notify_threads = nullptr;

    if (SC_LIKELY_(is_1t)) {
        bridge->m_batching_notify_pushes = false;
        uint64_t* ex = bridge->m_ex;
        const std::size_t nt = bridge->m_notify_thread_ptrs.size();
        const std::size_t nm = bridge->m_notify_method_ptrs.size();
        ex[EX_THREADS_LEN] = static_cast<uint64_t>(nt);
        ex[EX_METHODS_LEN] = static_cast<uint64_t>(nm);
        if (nt > 0u) {
            bridge->m_xfer_threads.swap(bridge->m_notify_thread_ptrs);
            bridge->m_notify_thread_ptrs.clear();
            ex[EX_THREADS_PTR] = static_cast<uint64_t>(reinterpret_cast<uintptr_t>(bridge->m_xfer_threads.data()));
        } else {
            ex[EX_THREADS_PTR] = 0u;
        }
        if (nm > 0u) {
            bridge->m_xfer_methods.swap(bridge->m_notify_method_ptrs);
            bridge->m_notify_method_ptrs.clear();
            ex[EX_METHODS_PTR] = static_cast<uint64_t>(reinterpret_cast<uintptr_t>(bridge->m_xfer_methods.data()));
        } else {
            ex[EX_METHODS_PTR] = 0u;
        }
        if (SC_LIKELY_((nt > 0u || nm > 0u) && !bridge->m_saw_blood_push &&
                       bridge->m_worker_batches[0].timed_times.empty() &&
                       !simc->m_forced_stop.load(std::memory_order_relaxed) &&
                       !simc->m_paused.load(std::memory_order_relaxed))) {
            bridge->m_has_step_methods = (nm > 0u);
            return 2; // 1T direct fast handoff to step_1t (threads + methods)
        }
        return 1;
    }

    const bool woke_any = !bridge->m_notify_thread_ptrs.empty() || !bridge->m_notify_method_ptrs.empty();
    bridge->flush_notify_pushes();
    return woke_any ? 3 : 1;
}

int32_t sc_blood_bridge::cb_async_suspend(uint64_t simc_u64) noexcept
{
    auto* simc = reinterpret_cast<sc_simcontext*>(static_cast<uintptr_t>(simc_u64));
    try {
        return simc->m_prim_channel_registry->async_suspend() ? 1 : 0;
    } catch (...) {
        simc->set_error(sc_handle_exception());
        return 1;
    }
}

int32_t sc_blood_bridge::cb_run_update(uint64_t simc_u64, uint32_t empty_eval) noexcept
{
    auto* simc = reinterpret_cast<sc_simcontext*>(static_cast<uintptr_t>(simc_u64));
    return simc->blood_run_update_phase(empty_eval != 0u) ? 1 : 0;
}

int32_t sc_blood_bridge::cb_trigger_events_batch(uint64_t simc_u64, const uint64_t* evs, std::size_t len, uint32_t inc_delta) noexcept
{
    auto* simc = reinterpret_cast<sc_simcontext*>(static_cast<uintptr_t>(simc_u64));
    sc_blood_bridge* bridge = simc->blood_bridge();
    if (bridge != nullptr) {
        bridge->m_batching_notify_pushes = true;
        if (bridge->m_num_threads <= 1u) {
            tl_blood_fast_notify_simc = simc;
            tl_blood_fast_notify_threads = &bridge->m_notify_thread_ptrs;
            tl_blood_fast_notify_methods = &bridge->m_notify_method_ptrs;
        }
    }
    int32_t flags = 0;
    try {
        // First drain any 1T local delta_evs directly (zero Blood copy round-trip!)
        if (bridge != nullptr && bridge->m_worker_batches.size() == 1 &&
            !bridge->m_worker_batches[0].delta_evs.empty()) {
            auto& wb = bridge->m_worker_batches[0];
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
        // Then drain any delta events held in Blood's delta_events buffer
        for (std::size_t i = len; i > 0; --i) {
            auto* ev = reinterpret_cast<sc_event*>(static_cast<uintptr_t>(evs[i - 1]));
            ev->trigger();
        }
    } catch (...) {
        simc->set_error(sc_handle_exception());
        flags |= 1;
    }
    tl_blood_fast_notify_simc = nullptr;
    tl_blood_fast_notify_threads = nullptr;
    if (bridge != nullptr) {
        if (!bridge->m_notify_thread_ptrs.empty() || !bridge->m_notify_method_ptrs.empty()) {
            flags |= 16; // STATUS_HAS_MORE
        }
        if (!((bridge->m_mode == 3u || bridge->m_mode == 4u) && bridge->m_num_threads >= 2u)) {
            bridge->flush_notify_pushes();
        }
    }
    if (inc_delta != 0u) {
        simc->m_delta_count++;
    }
    if (simc->m_forced_stop.load(std::memory_order_relaxed)) {
        flags |= 4; // STATUS_FORCED_STOP
    }
    if (simc->m_paused.load(std::memory_order_relaxed)) {
        flags |= 8; // STATUS_PAUSED
    }
    return flags;
}

int32_t sc_blood_bridge::cb_delta_hook(uint64_t simc_u64, uint32_t kind, uint64_t arg) noexcept
{
    auto* simc = reinterpret_cast<sc_simcontext*>(static_cast<uintptr_t>(simc_u64));
    return simc->blood_delta_hook(kind, arg);
}

uint64_t sc_blood_bridge::cb_slice_addr(const uint64_t* ptr, std::size_t /*len*/) noexcept
{
    return static_cast<uint64_t>(reinterpret_cast<uintptr_t>(ptr));
}

sc_blood_bridge::sc_blood_bridge(sc_simcontext* simc)
    : m_simc(simc)
    , m_handle(0)
    , m_pool_client(0)
    , m_worker_threads()
    , m_mode(parse_blood_mode())
    , m_num_threads(parse_blood_threads(m_mode))
    , m_in_parallel_wave(false)
    , m_worker_batches(1)
    , m_batching_notify_pushes(false)
    , m_saw_blood_push(false)
    , m_in_simulate_1t(false)
    , m_pending_timestep_et(nullptr)
    , m_ex{}
    , m_has_cross_cancels(false)
    , m_has_destroyed_imm(false)
    , m_partition_mode(parse_partition_mode())
    , m_quantum_ns(parse_quantum_ns())
{
    ensure_blood_thread();
    m_handle = sc_blood_sched_create((m_mode == 3u || m_mode == 4u) ? 1u : m_mode, m_num_threads);
    check_blood_trap("sc_blood_sched_create");
    sc_assert(m_handle != 0);

    // Pre-allocate 1T batch & bulk flush scratch buffers (zero per-delta mallocs)
    m_worker_batches[0].delta_evs.reserve(128);
    m_worker_batches[0].timed_times.reserve(64);
    m_worker_batches[0].timed_ets.reserve(64);
    m_flush_delta_ptrs.reserve(128);
    m_flush_delta_u64.reserve(128);
    m_flush_delta_idx.reserve(128);
    m_flush_timed_times.reserve(128);
    m_flush_timed_ets.reserve(128);
    m_notify_thread_ptrs.reserve(128);
    m_notify_thread_islands.reserve(128);
    m_notify_method_ptrs.reserve(64);
    m_xfer_timed_times.reserve(64);
    m_xfer_timed_ets.reserve(64);
    m_xfer_threads.reserve(128);
    m_xfer_methods.reserve(64);
}

sc_blood_bridge::~sc_blood_bridge()
{
    shutdown_async_pool();
    shutdown_worker_pool();
    if (m_handle != 0) {
        ensure_blood_thread();
        // Clean up any remaining timed event wrappers still in Blood's heap
        uint64_t t_val = 0;
        uint64_t et_u64 = 0;
        while (sc_blood_sched_pop_timed_top(m_handle, &t_val, &et_u64) != 0) {
            auto* et = reinterpret_cast<sc_event_timed*>(static_cast<uintptr_t>(et_u64));
            delete et;
        }
        (void)sc_blood_sched_destroy(m_handle);
        m_handle = 0;
    }
}

void sc_blood_bridge::ensure_worker_pool()
{
    if (m_pool_client != 0 || m_mode == 0u || m_num_threads < 2u) {
        return;
    }
    if (m_mode == 1u && m_module_to_island.size() < 2u) {
        return;
    }
    ensure_blood_thread();
    const uint32_t w = m_num_threads > 32u ? 32u : m_num_threads;
    const std::size_t remote = static_cast<std::size_t>(w - 1u);
    std::vector<uint64_t> worker_handles(remote, 0);
    m_pool_client = sc_blood_sched_pool_create(w, worker_handles.data(), worker_handles.size());
    check_blood_trap("sc_blood_sched_pool_create");
    if (m_pool_client != 0) {
        m_worker_batches.resize(w);
        for (auto& wb : m_worker_batches) {
            wb.delta_evs.reserve(64);
            wb.imm_evs.reserve(16);
            wb.timed_times.reserve(64);
            wb.timed_ets.reserve(64);
        }
        m_flush_delta_ptrs.reserve(128);
        m_flush_delta_u64.reserve(128);
        m_flush_delta_idx.reserve(128);
        m_flush_timed_times.reserve(128);
        m_flush_timed_ets.reserve(128);

        m_worker_threads.reserve(remote);
        for (std::size_t r = 0; r < remote; ++r) {
            const uint64_t wh = worker_handles[r];
            const int32_t wid = static_cast<int32_t>(r + 1);
            m_worker_threads.emplace_back([this, wh, wid]() {
                ensure_blood_thread();
                tl_blood_bridge = this;
                tl_blood_worker_id = wid;
                (void)sc_blood_sched_worker_main(wh);
                tl_blood_bridge = nullptr;
                tl_blood_worker_id = -1;
            });
        }
    }
}

void sc_blood_bridge::shutdown_worker_pool()
{
    if (m_pool_client != 0) {
        ensure_blood_thread();
        (void)sc_blood_sched_pool_shutdown(m_pool_client);
        m_pool_client = 0;
    }
    for (auto& th : m_worker_threads) {
        if (th.joinable()) {
            th.join();
        }
    }
    m_worker_threads.clear();
}

uint32_t sc_blood_bridge::abi_version() const
{
    ensure_blood_thread();
    return sc_blood_sched_abi_version();
}

uint64_t sc_blood_bridge::register_island(uint64_t tag)
{
    ensure_blood_thread();
    uint64_t id = sc_blood_sched_register_island(m_handle, tag);
    check_blood_trap("sc_blood_sched_register_island");
    return id;
}

uint64_t sc_blood_bridge::register_process(uint64_t island_id, uint32_t kind, uint64_t cpp_handle)
{
    ensure_blood_thread();
    uint64_t id = sc_blood_sched_register_process(m_handle, island_id, kind, cpp_handle);
    check_blood_trap("sc_blood_sched_register_process");
    return id;
}

uint64_t sc_blood_bridge::register_event(uint64_t cpp_handle)
{
    ensure_blood_thread();
    uint64_t id = sc_blood_sched_register_event(m_handle, cpp_handle);
    check_blood_trap("sc_blood_sched_register_event");
    return id;
}

void sc_blood_bridge::begin_wave(bool is_mt) noexcept
{
    tl_blood_bridge = this;
    tl_blood_worker_id = 0;
    if (is_mt) {
        m_simc->m_execution_phase = sc_simcontext::phase_evaluate;
        tl_blood_fast_delta_simc = nullptr;
        tl_blood_fast_delta_vec = nullptr;
        m_in_parallel_wave.store(true, std::memory_order_release);
        g_sc_mt_wave_active.store(true, std::memory_order_release);
    } else {
        tl_blood_fast_delta_simc = m_simc;
        tl_blood_fast_delta_vec = &m_worker_batches[0].delta_evs;
    }
}

void sc_blood_bridge::end_wave(bool is_mt) noexcept
{
    tl_blood_fast_delta_simc = nullptr;
    tl_blood_fast_delta_vec = nullptr;
    if (is_mt) {
        g_sc_mt_wave_active.store(false, std::memory_order_release);
        m_in_parallel_wave.store(false, std::memory_order_release);
    }
    tl_blood_bridge = nullptr;
    tl_blood_worker_id = -1;
    if (is_mt) {
        flush_deferred_immediates();
    }
    flush_worker_batches();
}

void sc_blood_bridge::defer_immediate_notify(sc_event* e, sc_process_b* notifier) noexcept
{
    if (SC_UNLIKELY_(g_sc_async_mt_active.load(std::memory_order_relaxed))) {
        if (tl_blood_bridge == this && tl_blood_worker_id >= 0) {
            m_async_workers[static_cast<std::size_t>(tl_blood_worker_id)]->local_imm_evs.push_back(
                deferred_imm{e, notifier});
            return;
        }
        async_forward_event(e, (1ULL << m_async_workers.size()) - 1ULL, notifier);
        return;
    }
    if (tl_blood_bridge == this && tl_blood_worker_id >= 0) {
        m_worker_batches[static_cast<std::size_t>(tl_blood_worker_id)].imm_evs.push_back(
            deferred_imm{e, notifier});
        return;
    }
    // Fallback if called outside a bound worker slot
    sc_scoped_lock clk(m_cancel_mutex);
    m_worker_batches[0].imm_evs.push_back(deferred_imm{e, notifier});
}

void sc_blood_bridge::cancel_deferred_immediate(sc_event* e) noexcept
{
    if (SC_UNLIKELY_(g_sc_async_mt_active.load(std::memory_order_relaxed))) {
        if (tl_blood_bridge == this && tl_blood_worker_id >= 0) {
            auto& vec = m_async_workers[static_cast<std::size_t>(tl_blood_worker_id)]->local_imm_evs;
            for (auto& item : vec) {
                if (item.ev == e) item.ev = nullptr;
            }
        }
        sc_scoped_lock clk(m_cancel_mutex);
        m_destroyed_imm_events.insert(e);
        m_has_destroyed_imm.store(true, std::memory_order_release);
        return;
    }
    if (tl_blood_bridge == this && tl_blood_worker_id >= 0) {
        auto& vec = m_worker_batches[static_cast<std::size_t>(tl_blood_worker_id)].imm_evs;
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

void sc_blood_bridge::flush_deferred_immediates() noexcept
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

void sc_blood_bridge::flush_pending_batches() noexcept
{
    flush_worker_batches();
}

void sc_blood_bridge::finish_update_phase(bool force_flush) noexcept
{
    tl_blood_fast_delta_simc = nullptr;
    tl_blood_fast_delta_vec = nullptr;
    tl_blood_bridge = nullptr;
    tl_blood_worker_id = -1;

    // In 1T mode with no stop/trace/profiler, keep delta_evs in m_worker_batches[0]
    // for zero-copy direct triggering in cb_trigger_events_batch (flush timed events only!).
    if (SC_LIKELY_(!force_flush && m_worker_batches.size() == 1 &&
                   !m_has_cross_cancels.load(std::memory_order_relaxed))) {
        auto& wb = m_worker_batches[0];
        const std::size_t nt = wb.timed_times.size();
        if (nt > 0) {
            (void)sc_blood_sched_add_timed_events_batch(
                m_handle, wb.timed_times.data(), nt, wb.timed_ets.data(), nt);
            wb.timed_times.clear();
            wb.timed_ets.clear();
        }
        return;
    }
    flush_worker_batches();
}

bool sc_blood_bridge::has_local_delta_events() const noexcept
{
    return m_worker_batches.size() == 1 && !m_worker_batches[0].delta_evs.empty();
}

void sc_blood_bridge::flush_notify_pushes() noexcept
{
    m_batching_notify_pushes = false;
    const std::size_t nt = m_notify_thread_ptrs.size();
    if (nt > 0) {
        if (m_num_threads <= 1u) {
            (void)sc_blood_sched_push_threads_batch_1t(
                m_handle, m_notify_thread_ptrs.data(), nt);
            m_notify_thread_ptrs.clear();
        } else {
            (void)sc_blood_sched_push_threads_batch(
                m_handle,
                m_notify_thread_ptrs.data(), nt,
                m_notify_thread_islands.data(), nt);
            m_notify_thread_ptrs.clear();
            m_notify_thread_islands.clear();
        }
    }
    const std::size_t nm = m_notify_method_ptrs.size();
    if (nm > 0) {
        (void)sc_blood_sched_push_methods_batch(
            m_handle, m_notify_method_ptrs.data(), nm);
        m_notify_method_ptrs.clear();
    }
}

void sc_blood_bridge::flush_worker_batches() noexcept
{
    const bool has_cross = m_has_cross_cancels.load(std::memory_order_acquire);

    // Zero-copy 1T fast path: no cancels & single batch slot -> pass delta_evs.data() directly!
    if (SC_LIKELY_(!has_cross && m_worker_batches.size() == 1)) {
        auto& wb = m_worker_batches[0];
        if (SC_LIKELY_(!wb.had_cancel)) {
            const std::size_t nd = wb.delta_evs.size();
            if (nd > 0) {
                static_assert(sizeof(sc_event*) == sizeof(uint64_t), "64-bit pointers required");
                int32_t base = sc_blood_sched_add_delta_events_batch(
                    m_handle,
                    reinterpret_cast<const uint64_t*>(wb.delta_evs.data()), nd,
                    nullptr, 0);
                if (base >= 0) {
                    sc_event** evs = wb.delta_evs.data();
                    for (std::size_t i = 0; i < nd; ++i) {
                        evs[i]->m_delta_event_index = static_cast<int>(base) + static_cast<int>(i);
                    }
                }
                wb.delta_evs.clear();
            }
            const std::size_t nt = wb.timed_times.size();
            if (nt > 0) {
                (void)sc_blood_sched_add_timed_events_batch(
                    m_handle, wb.timed_times.data(), nt, wb.timed_ets.data(), nt);
                wb.timed_times.clear();
                wb.timed_ets.clear();
            }
            return;
        }
    }

    m_flush_delta_ptrs.clear();
    m_flush_delta_u64.clear();
    m_flush_timed_times.clear();
    m_flush_timed_ets.clear();

    // Deterministic order: worker 0, 1, ..., W-1 (all workers are parked here, zero locks needed)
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
            // Mark temporary in-progress sentinel to deduplicate if same event was queued twice
            e->m_delta_event_index = -3;
            m_flush_delta_ptrs.push_back(e);
            m_flush_delta_u64.push_back(static_cast<uint64_t>(reinterpret_cast<uintptr_t>(e)));
        }
        wb.delta_evs.clear();

        if (!wb.timed_times.empty()) {
            m_flush_timed_times.insert(
                m_flush_timed_times.end(), wb.timed_times.begin(), wb.timed_times.end());
            m_flush_timed_ets.insert(
                m_flush_timed_ets.end(), wb.timed_ets.begin(), wb.timed_ets.end());
            wb.timed_times.clear();
            wb.timed_ets.clear();
        }
    }

    if (has_cross) {
        m_cross_cancelled_events.clear();
        m_has_cross_cancels.store(false, std::memory_order_relaxed);
    }

    const std::size_t nd = m_flush_delta_u64.size();
    if (nd > 0) {
        int32_t base = sc_blood_sched_add_delta_events_batch(
            m_handle, m_flush_delta_u64.data(), nd, nullptr, 0);
        if (base >= 0) {
            for (std::size_t i = 0; i < nd; ++i) {
                m_flush_delta_ptrs[i]->m_delta_event_index = static_cast<int>(base) + static_cast<int>(i);
            }
        }
    }

    const std::size_t nt = m_flush_timed_times.size();
    if (nt > 0) {
        (void)sc_blood_sched_add_timed_events_batch(
            m_handle, m_flush_timed_times.data(), nt, m_flush_timed_ets.data(), nt);
    }
}

uint64_t sc_blood_bridge::resolve_island_id(sc_process_b* proc)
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
            ensure_blood_thread();
            island_id = sc_blood_sched_register_island(
                m_handle, static_cast<uint64_t>(reinterpret_cast<uintptr_t>(mod)));
            check_blood_trap("sc_blood_sched_register_island");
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

void sc_blood_bridge::clear_runnables()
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
    ensure_blood_thread();
    auto cb = static_cast<uint64_t>(reinterpret_cast<uintptr_t>(&blood_cb_clear_proc));
    (void)sc_blood_sched_clear_runnables(m_handle, cb);
    check_blood_trap("sc_blood_sched_clear_runnables");
}

bool sc_blood_bridge::runnable_is_empty() const
{
    if (!m_async_staged_threads.empty() || !m_async_staged_methods.empty()) {
        return false;
    }
    if (!m_step_cur_methods.empty() || !m_step_imm_methods.empty() || !m_step_imm_threads.empty()) {
        return false;
    }
    if (sc_simcontext::blood_cor_batch_has_pending()) {
        return false;
    }
    if (m_batching_notify_pushes &&
        (!m_notify_thread_ptrs.empty() || !m_notify_method_ptrs.empty())) {
        return false;
    }
    conditional_lock lock(m_mutex, m_in_parallel_wave.load(std::memory_order_acquire));
    ensure_blood_thread();
    return sc_blood_sched_runnable_is_empty(m_handle) != 0;
}

void sc_blood_bridge::push_method(sc_method_handle method_h, bool front)
{
    if (SC_UNLIKELY_(g_sc_async_mt_active.load(std::memory_order_relaxed))) {
        method_h->set_next_runnable(queued_method_sentinel());
        int32_t target_w = resolve_worker_id(static_cast<sc_process_b*>(method_h));
        if (tl_blood_bridge == this && tl_blood_worker_id == target_w) {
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
    sc_simcontext::blood_cor_batch_mark_methods();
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
    m_saw_blood_push = true;
    conditional_lock lock(m_mutex, m_in_parallel_wave.load(std::memory_order_acquire));
    ensure_blood_thread();
    method_h->set_next_runnable(queued_method_sentinel());
    auto ptr = static_cast<uint64_t>(reinterpret_cast<uintptr_t>(method_h));
    (void)sc_blood_sched_push_method(m_handle, ptr, front ? 1u : 0u);
    check_blood_trap("sc_blood_sched_push_method");
}

void sc_blood_bridge::execute_method_next(sc_method_handle method_h)
{
    sc_simcontext::blood_cor_batch_mark_methods();
    m_saw_blood_push = true;
    conditional_lock lock(m_mutex, m_in_parallel_wave.load(std::memory_order_acquire));
    ensure_blood_thread();
    method_h->set_next_runnable(queued_method_sentinel());
    auto ptr = static_cast<uint64_t>(reinterpret_cast<uintptr_t>(method_h));
    (void)sc_blood_sched_exec_method_next(m_handle, ptr);
    check_blood_trap("sc_blood_sched_exec_method_next");
}

void sc_blood_bridge::remove_method(sc_method_handle method_h)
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
    m_saw_blood_push = true;
    conditional_lock lock(m_mutex, m_in_parallel_wave.load(std::memory_order_acquire));
    ensure_blood_thread();
    (void)sc_blood_sched_remove_method(m_handle, ptr);
    method_h->set_next_runnable(nullptr);
}

sc_method_handle sc_blood_bridge::pop_method()
{
    conditional_lock lock(m_mutex, m_in_parallel_wave.load(std::memory_order_acquire));
    ensure_blood_thread();
    uint64_t ptr = sc_blood_sched_pop_method(m_handle);
    if (ptr == 0) {
        return nullptr;
    }
    auto* m = reinterpret_cast<sc_method_handle>(static_cast<uintptr_t>(ptr));
    m->set_next_runnable(nullptr);
    return m;
}

void sc_blood_bridge::push_thread(sc_thread_handle thread_h, bool front)
{
    if (SC_UNLIKELY_(g_sc_async_mt_active.load(std::memory_order_relaxed))) {
        thread_h->set_next_runnable(queued_thread_sentinel());
        int32_t target_w = resolve_worker_id(static_cast<sc_process_b*>(thread_h));
        if (tl_blood_bridge == this && tl_blood_worker_id == target_w) {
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
    if (!front && m_num_threads <= 1u && sc_simcontext::blood_cor_batch_push_next_wave(thread_h)) {
        return;
    }
    if (SC_LIKELY_(m_in_step_1t_eval && !front && m_num_threads <= 1u)) {
        thread_h->set_next_runnable(queued_thread_sentinel());
        m_step_imm_threads.push_back(
            static_cast<uint64_t>(reinterpret_cast<uintptr_t>(thread_h)));
        return;
    }
    m_saw_blood_push = true;
    const uint64_t island_id = (m_num_threads >= 2u) ? resolve_island_id(thread_h) : 0u;
    conditional_lock lock(m_mutex, m_in_parallel_wave.load(std::memory_order_acquire));
    ensure_blood_thread();
    thread_h->set_next_runnable(queued_thread_sentinel());
    auto ptr = static_cast<uint64_t>(reinterpret_cast<uintptr_t>(thread_h));
    (void)sc_blood_sched_push_thread(m_handle, ptr, island_id, front ? 1u : 0u);
    check_blood_trap("sc_blood_sched_push_thread");
}

void sc_blood_bridge::execute_thread_next(sc_thread_handle thread_h)
{
    if (sc_simcontext::blood_cor_batch_push_priority(thread_h)) {
        return;
    }
    m_saw_blood_push = true;
    const uint64_t island_id = (m_num_threads >= 2u) ? resolve_island_id(thread_h) : 0u;
    conditional_lock lock(m_mutex, m_in_parallel_wave.load(std::memory_order_acquire));
    ensure_blood_thread();
    thread_h->set_next_runnable(queued_thread_sentinel());
    auto ptr = static_cast<uint64_t>(reinterpret_cast<uintptr_t>(thread_h));
    (void)sc_blood_sched_exec_thread_next(m_handle, ptr, island_id);
    check_blood_trap("sc_blood_sched_exec_thread_next");
}

void sc_blood_bridge::remove_thread(sc_thread_handle thread_h)
{
    sc_simcontext::blood_cor_batch_remove(thread_h);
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
    m_saw_blood_push = true;
    conditional_lock lock(m_mutex, m_in_parallel_wave.load(std::memory_order_acquire));
    ensure_blood_thread();
    (void)sc_blood_sched_remove_thread(m_handle, ptr);
    thread_h->set_next_runnable(nullptr);
}

sc_thread_handle sc_blood_bridge::pop_thread()
{
    conditional_lock lock(m_mutex, m_in_parallel_wave.load(std::memory_order_acquire));
    ensure_blood_thread();
    uint64_t ptr = sc_blood_sched_pop_thread(m_handle);
    if (ptr == 0) {
        return nullptr;
    }
    auto* t = reinterpret_cast<sc_thread_handle>(static_cast<uintptr_t>(ptr));
    t->set_next_runnable(nullptr);
    return t;
}

// ----------------------------------------------------------------------------
// Delta Events
// ----------------------------------------------------------------------------

int sc_blood_bridge::add_delta_event(sc_event* e)
{
    if (SC_UNLIKELY_(g_sc_async_mt_active.load(std::memory_order_relaxed))) {
        if (tl_blood_bridge == this && tl_blood_worker_id >= 0) {
            m_async_workers[static_cast<std::size_t>(tl_blood_worker_id)]->local_delta_evs.push_back(e);
            return BUFFERED_DELTA_INDEX;
        }
        async_forward_event(e, (1ULL << m_async_workers.size()) - 1ULL, nullptr);
        return BUFFERED_DELTA_INDEX;
    }
    // Lock-free per-worker buffering during parallel waves
    if (tl_blood_bridge == this && tl_blood_worker_id >= 0) {
        if (m_has_cross_cancels.load(std::memory_order_acquire)) {
            sc_scoped_lock clk(m_cancel_mutex);
            m_cross_cancelled_events.erase(e);
        }
        m_worker_batches[static_cast<std::size_t>(tl_blood_worker_id)].delta_evs.push_back(e);
        return BUFFERED_DELTA_INDEX;
    }
    m_saw_blood_push = true;
    conditional_lock lock(m_mutex, m_in_parallel_wave.load(std::memory_order_acquire));
    ensure_blood_thread();
    auto ptr = static_cast<uint64_t>(reinterpret_cast<uintptr_t>(e));
    int32_t idx = sc_blood_sched_add_delta_event(m_handle, ptr);
    check_blood_trap("sc_blood_sched_add_delta_event");
    return static_cast<int>(idx);
}

void sc_blood_bridge::remove_delta_event(sc_event* e)
{
    int idx = e->m_delta_event_index;
    if (SC_UNLIKELY_(g_sc_async_mt_active.load(std::memory_order_relaxed) && idx == BUFFERED_DELTA_INDEX)) {
        if (tl_blood_bridge == this && tl_blood_worker_id >= 0) {
            auto& vec = m_async_workers[static_cast<std::size_t>(tl_blood_worker_id)]->local_delta_evs;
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
        // Cancel a buffered event without touching m_mutex or Blood
        bool found_local = false;
        int32_t slot_id = (tl_blood_bridge == this && tl_blood_worker_id >= 0)
                              ? tl_blood_worker_id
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
    ensure_blood_thread();
    auto ptr = static_cast<uint64_t>(reinterpret_cast<uintptr_t>(e));
    uint64_t moved_ptr = sc_blood_sched_remove_delta_event(m_handle, static_cast<int32_t>(idx), ptr);
    if (moved_ptr != 0) {
        auto* moved_ev = reinterpret_cast<sc_event*>(static_cast<uintptr_t>(moved_ptr));
        moved_ev->m_delta_event_index = idx;
    }
    e->m_delta_event_index = -1;
}

bool sc_blood_bridge::delta_events_pending() const
{
    if (m_worker_batches.size() == 1 && !m_worker_batches[0].delta_evs.empty()) {
        for (sc_event* e : m_worker_batches[0].delta_evs) {
            if (e != nullptr) {
                return true;
            }
        }
    } else if (tl_blood_bridge == this && tl_blood_worker_id >= 0) {
        const auto& vec = m_worker_batches[static_cast<std::size_t>(tl_blood_worker_id)].delta_evs;
        for (sc_event* e : vec) {
            if (e != nullptr) {
                return true;
            }
        }
    }
    conditional_lock lock(m_mutex, m_in_parallel_wave.load(std::memory_order_acquire));
    ensure_blood_thread();
    return sc_blood_sched_delta_count_pending(m_handle) != 0;
}

void sc_blood_bridge::drain_delta_events()
{
    ensure_blood_thread();
    const bool already_batching = m_batching_notify_pushes;
    auto simc_u64 = static_cast<uint64_t>(reinterpret_cast<uintptr_t>(m_simc));
    auto trig_fn  = static_cast<uint64_t>(reinterpret_cast<uintptr_t>(&blood_cb_trigger_events_batch));
    (void)sc_blood_sched_drain_delta_events(m_handle, simc_u64, trig_fn);
    check_blood_trap("sc_blood_sched_drain_delta_events");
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

void sc_blood_bridge::add_timed_event(sc_event_timed* et)
{
    uint64_t t_val = et->notify_time().value();
    auto ptr = static_cast<uint64_t>(reinterpret_cast<uintptr_t>(et));
    if (SC_UNLIKELY_(g_sc_quantum_mt_active.load(std::memory_order_relaxed))) {
        if (tl_blood_bridge == this && tl_blood_worker_id >= 0) {
            auto* aw = m_async_workers[static_cast<std::size_t>(tl_blood_worker_id)];
            aw->local_timed_heap.push_back(local_timed_entry{t_val, et});
            std::push_heap(aw->local_timed_heap.begin(), aw->local_timed_heap.end(), std::greater<local_timed_entry>{});
            return;
        }
    }
    if (SC_UNLIKELY_(g_sc_async_mt_active.load(std::memory_order_relaxed))) {
        if (tl_blood_bridge == this && tl_blood_worker_id >= 0) {
            auto* aw = m_async_workers[static_cast<std::size_t>(tl_blood_worker_id)];
            aw->timed_times.push_back(t_val);
            aw->timed_ets.push_back(ptr);
            return;
        }
    }
    if (tl_blood_bridge == this && tl_blood_worker_id >= 0) {
        auto& wb = m_worker_batches[static_cast<std::size_t>(tl_blood_worker_id)];
        wb.timed_times.push_back(t_val);
        wb.timed_ets.push_back(ptr);
        return;
    }
    if (m_in_simulate_1t && m_num_threads <= 1u) {
        auto& wb = m_worker_batches[0];
        wb.timed_times.push_back(t_val);
        wb.timed_ets.push_back(ptr);
        return;
    }
    conditional_lock lock(m_mutex, m_in_parallel_wave.load(std::memory_order_acquire));
    ensure_blood_thread();
    (void)sc_blood_sched_add_timed_event(m_handle, t_val, ptr);
    check_blood_trap("sc_blood_sched_add_timed_event");
}

bool sc_blood_bridge::next_time(sc_time& result) const
{
    bool found = false;
    sc_time best;

    if (m_pending_timestep_et != nullptr && m_pending_timestep_et->event() != nullptr) {
        best = m_pending_timestep_et->notify_time();
        found = true;
    }

    // Include any timed events still buffered in the active worker batch
    if (tl_blood_bridge == this && tl_blood_worker_id >= 0) {
        const auto& wb = m_worker_batches[static_cast<std::size_t>(tl_blood_worker_id)];
        for (uint64_t et_u64 : wb.timed_ets) {
            auto* et = reinterpret_cast<sc_event_timed*>(static_cast<uintptr_t>(et_u64));
            if (et->event() != nullptr) {
                if (!found || et->notify_time() < best) {
                    best = et->notify_time();
                    found = true;
                }
            }
        }
    } else if (m_in_simulate_1t && !m_worker_batches[0].timed_ets.empty()) {
        for (uint64_t et_u64 : m_worker_batches[0].timed_ets) {
            auto* et = reinterpret_cast<sc_event_timed*>(static_cast<uintptr_t>(et_u64));
            if (et->event() != nullptr) {
                if (!found || et->notify_time() < best) {
                    best = et->notify_time();
                    found = true;
                }
            }
        }
    }

    // Include Blood's local 1T simulate heap if currently checked out on the stack
    if (m_in_simulate_1t && m_ex[EX_HEAP_LEN] > 0u && m_ex[EX_HEAP_TOP_ET] != 0u) {
        auto* top_et = reinterpret_cast<sc_event_timed*>(static_cast<uintptr_t>(m_ex[EX_HEAP_TOP_ET]));
        if (top_et->event() != nullptr) {
            sc_time tt = sc_time::from_value(m_ex[EX_HEAP_TOP_TIME]);
            if (!found || tt < best) {
                best = tt;
                found = true;
            }
        } else if (m_ex[EX_HEAP_PTR] != 0u) {
            auto* arr = reinterpret_cast<const BloodTimedEntryView*>(static_cast<uintptr_t>(m_ex[EX_HEAP_PTR]));
            const uint64_t n = m_ex[EX_HEAP_LEN];
            for (uint64_t i = 0; i < n; ++i) {
                auto* et = reinterpret_cast<sc_event_timed*>(static_cast<uintptr_t>(arr[i].et_ptr));
                if (et->event() != nullptr) {
                    sc_time tt = sc_time::from_value(arr[i].notify_time);
                    if (!found || tt < best) {
                        best = tt;
                        found = true;
                    }
                }
            }
        }
    }

    conditional_lock lock(m_mutex, m_in_parallel_wave.load(std::memory_order_acquire));
    ensure_blood_thread();
    uint64_t t_val = 0;
    uint64_t et_u64 = 0;
    while (sc_blood_sched_peek_timed_top(m_handle, &t_val, &et_u64) != 0) {
        auto* et = reinterpret_cast<sc_event_timed*>(static_cast<uintptr_t>(et_u64));
        if (et->event() != nullptr) {
            if (!found || et->notify_time() < best) {
                best = et->notify_time();
                found = true;
            }
            break;
        }
        (void)sc_blood_sched_pop_timed_top(m_handle, &t_val, &et_u64);
        delete et;
    }
    if (found) {
        result = best;
        return true;
    }
    return false;
}

bool sc_blood_bridge::trigger_timed_events_at(const sc_time& t)
{
    ensure_blood_thread();
    const uint64_t target = t.value();
    m_batching_notify_pushes = true;
    if (m_num_threads <= 1u) {
        tl_blood_fast_notify_simc = m_simc;
        tl_blood_fast_notify_threads = &m_notify_thread_ptrs;
        tl_blood_fast_notify_methods = &m_notify_method_ptrs;
    }
    try {
        uint64_t batch[64];
        while (true) {
            uint64_t got = sc_blood_sched_pop_timed_at(m_handle, target, batch, 64);
            if (got == 0) {
                break;
            }
            for (uint64_t i = 0; i < got; ++i) {
                auto* et = reinterpret_cast<sc_event_timed*>(static_cast<uintptr_t>(batch[i]));
                sc_event* e = et->event();
                delete et;
                if (e != nullptr) {
                    e->trigger();
                }
            }
            if (got < 64) {
                break;
            }
        }
    } catch (...) {
        tl_blood_fast_notify_simc = nullptr;
        tl_blood_fast_notify_threads = nullptr;
        flush_notify_pushes();
        throw;
    }
    tl_blood_fast_notify_simc = nullptr;
    tl_blood_fast_notify_threads = nullptr;
    const bool woke_any = !m_notify_thread_ptrs.empty() || !m_notify_method_ptrs.empty();
    flush_notify_pushes();
    return woke_any;
}

// ----------------------------------------------------------------------------
// Core Crunch & Full Simulation Loops
// ----------------------------------------------------------------------------

static CrunchCallbacks make_crunch_callbacks(bool has_profiler, uint64_t* ex_buf) noexcept
{
    CrunchCallbacks cb{};
    cb.run_method_fn           = static_cast<uint64_t>(reinterpret_cast<uintptr_t>(&blood_cb_run_method));
    cb.run_thread_batch_fn     = static_cast<uint64_t>(reinterpret_cast<uintptr_t>(&blood_cb_run_thread_batch_1t));
    cb.run_thread_batch_raw_fn = static_cast<uint64_t>(reinterpret_cast<uintptr_t>(&blood_cb_run_thread_batch_raw_mt));
    cb.step_1t_fn              = static_cast<uint64_t>(reinterpret_cast<uintptr_t>(&blood_cb_step_1t));
    cb.trigger_timed_one_fn    = static_cast<uint64_t>(reinterpret_cast<uintptr_t>(&blood_cb_trigger_timed_one));
    cb.trigger_timed_fn        = static_cast<uint64_t>(reinterpret_cast<uintptr_t>(&blood_cb_trigger_timed));
    cb.async_suspend_fn        = static_cast<uint64_t>(reinterpret_cast<uintptr_t>(&blood_cb_async_suspend));
    cb.run_update_fn           = static_cast<uint64_t>(reinterpret_cast<uintptr_t>(&blood_cb_run_update));
    cb.trigger_events_batch_fn = static_cast<uint64_t>(reinterpret_cast<uintptr_t>(&blood_cb_trigger_events_batch));
    cb.delta_hook_fn           = static_cast<uint64_t>(reinterpret_cast<uintptr_t>(&blood_cb_delta_hook));
    cb.slice_addr_fn           = static_cast<uint64_t>(reinterpret_cast<uintptr_t>(&blood_cb_slice_addr));
    cb.ex_addr                 = static_cast<uint64_t>(reinterpret_cast<uintptr_t>(ex_buf));
    cb.has_profiler            = has_profiler ? 1u : 0u;
    cb.reserved_pad            = 0u;
    return cb;
}

void sc_blood_bridge::crunch(bool once)
{
    ensure_blood_thread();
    if ((m_mode == 3u || m_mode == 4u) && m_num_threads >= 2u) {
        if (once) {
            crunch_async_once();
        } else {
            crunch_async();
        }
        return;
    }
    ensure_worker_pool();

    CrunchCallbacks cb = make_crunch_callbacks(m_simc->sched_profiler() != nullptr, m_ex);
    auto simc_u64 = static_cast<uint64_t>(reinterpret_cast<uintptr_t>(m_simc));
    if (m_pool_client != 0) {
        (void)sc_blood_sched_crunch_mt(m_handle, m_pool_client, simc_u64, &cb, once ? 1u : 0u);
        check_blood_trap("sc_blood_sched_crunch_mt");
    } else {
        (void)sc_blood_sched_crunch(m_handle, simc_u64, &cb, once ? 1u : 0u);
        check_blood_trap("sc_blood_sched_crunch");
    }
}

void sc_blood_bridge::simulate(const sc_time& until_t)
{
    ensure_blood_thread();
    if (m_mode == 4u && m_num_threads >= 2u) {
        simulate_quantum(until_t);
        return;
    }
    if (m_mode == 3u && m_num_threads >= 2u) {
        simulate_async(until_t);
        return;
    }
    ensure_worker_pool();

    CrunchCallbacks cb = make_crunch_callbacks(m_simc->sched_profiler() != nullptr, m_ex);
    auto simc_u64 = static_cast<uint64_t>(reinterpret_cast<uintptr_t>(m_simc));
    m_in_simulate_1t = (m_pool_client == 0 && m_num_threads <= 1u);
    (void)sc_blood_sched_simulate(m_handle, m_pool_client, simc_u64, &cb, until_t.value());
    m_in_simulate_1t = false;
    check_blood_trap("sc_blood_sched_simulate");
}

// ----------------------------------------------------------------------------
// Timestep-Synchronized Pinned-Worker MT Engine (SC_BLOOD_MODE=async)
// ----------------------------------------------------------------------------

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

void sc_blood_bridge::assign_async_workers()
{
    const uint32_t w = static_cast<uint32_t>(m_async_workers.size());
    if (w == 0u) return;

    // Discover all leaf modules from staged processes before partitioning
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

    // Build reverse map island_id -> leaf sc_module* and process counts per island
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

    // Collect all registered leaf islands in deterministic elaboration order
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
        // Hierarchical subsystem-grouped LPT partitioning:
        // Find the shallowest sc_module hierarchy depth D where there are >= W distinct
        // subsystem groups and no single group dominates >55% of all processes.
        // Keeping entire subsystems (e.g. uFlash, uFTL, uNVMe, uTransform, external)
        // on one worker minimizes cross-worker channel traffic and preserves intra-subsystem
        // shared-buffer ordering.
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
            std::reverse(ch.begin(), ch.end()); // root -> ... -> leaf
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

        // If chosen_depth == 0 (flat top-level blocks like a2c_block_bench), chunk contiguously
        // to preserve pipeline-lane locality; otherwise pack subsystem groups via greedy LPT.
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
            // Optional explicit subsystem-to-worker pinning map:
            // SC_BLOOD_SUBSYS_MAP="uFTL,uDRAM;uFlash;uNVMe,uMisc;uPCIe,uTransform,uHostTransferAscari,external"
            std::vector<std::vector<std::string>> map_rules;
            if (const char* sm = std::getenv("SC_BLOOD_SUBSYS_MAP"); sm != nullptr && sm[0] != '\0') {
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
                // Pass 1: exact or substring match on leaf module name (most specific)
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
                // Pass 2: match on full hierarchical path (e.g. parent subsystem name)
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

    // Populate write-once lock-free proc->worker table for all known processes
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

void sc_blood_bridge::ensure_async_pool()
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
        aw->timed_times.reserve(64);
        aw->timed_ets.reserve(64);
        aw->inbox_evs.reserve(64);
        aw->inbox_threads.reserve(64);
        aw->inbox_methods.reserve(16);
        aw->drain_evs.reserve(64);
        aw->drain_threads.reserve(64);
        aw->drain_methods.reserve(16);
        m_async_workers[i] = aw;
    }
    if (const char* st = std::getenv("SC_BLOOD_ASYNC_STATS"); st != nullptr && st[0] != '\0' && st[0] != '0') {
        m_async_stats = true;
    }
    assign_async_workers();

    m_async_shutdown.store(false, std::memory_order_release);
    m_async_threads.reserve(w - 1u);
    for (uint32_t i = 1u; i < w; ++i) {
        const int32_t my_w = static_cast<int32_t>(i);
        m_async_threads.emplace_back([this, my_w]() {
            tl_blood_bridge = this;
            tl_blood_worker_id = my_w;
            uint64_t last_gen = 0;
            while (true) {
                // Spin briefly (~30-50 us) waiting for next timestep, then sleep on CV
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
            tl_blood_bridge = nullptr;
            tl_blood_worker_id = -1;
        });
    }
    m_async_pool_ready = true;
}

void sc_blood_bridge::report_async_stats() const noexcept
{
    if (!m_async_stats || m_async_workers.empty()) {
        return;
    }
    std::fprintf(stderr,
        "=== SC_BLOOD_ASYNC_STATS (W=%zu timesteps=%llu waves=%llu updates=%llu) ===\n",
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

void sc_blood_bridge::shutdown_async_pool()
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
        delete aw;
    }
    m_async_workers.clear();
    m_async_pool_ready = false;
}

int32_t sc_blood_bridge::resolve_worker_id(sc_process_b* proc) noexcept
{
    const uint32_t w = static_cast<uint32_t>(m_async_workers.size());
    if (SC_UNLIKELY_(w <= 1u || proc == nullptr)) {
        return 0;
    }
    // Write-once open-addressed lock-free lookup (slots are NEVER overwritten during a wave -> zero torn reads!)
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
        // Resolve leaf sc_module parent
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
    // Insert into first empty write-once cache slot (worker written BEFORE release-store of proc)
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

uint64_t sc_blood_bridge::get_event_workers(sc_event* e, uint64_t observed_mask) noexcept
{
    const uint64_t all_mask = (1ULL << m_async_workers.size()) - 1ULL;
    // Top 2 bits (62..63) hold a 0..3 warmup counter so the first 3 notifications of any
    // event broadcast to all workers while waiters register their worker bits.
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

void sc_blood_bridge::async_record_event_waiter(sc_event* e, sc_process_b* proc) noexcept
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

void sc_blood_bridge::async_clear_event_route(sc_event* e) noexcept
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

void sc_blood_bridge::async_push_local_thread(int32_t w, sc_thread_handle t) noexcept
{
    t->set_next_runnable(queued_thread_sentinel());
    m_async_workers[static_cast<std::size_t>(w)]->local_runnable.push_back(t);
}

void sc_blood_bridge::async_spsc_send(int32_t src_w, int32_t dst_w, sc_event* e, sc_process_b* notifier) noexcept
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

void sc_blood_bridge::async_wake_workers(uint64_t sent_mask) noexcept
{
    if (sent_mask == 0ULL) return;
    // seq_cst fence pairs with receiver's seq_cst fetch_and(~notified_bit) before draining SPSC rings.
    std::atomic_thread_fence(std::memory_order_seq_cst);
    const uint64_t notif_bits = sent_mask << 32;
    const uint64_t cur = m_async_active_mask.load(std::memory_order_relaxed);
    const uint64_t need = notif_bits & ~cur;
    if (SC_UNLIKELY_(need != 0ULL)) {
        m_async_active_mask.fetch_or(need, std::memory_order_seq_cst);
    }
}

bool sc_blood_bridge::async_has_incoming(int32_t my_w, const async_worker& aw) const noexcept
{
    const uint64_t notif_bit = 1ULL << (32u + static_cast<unsigned>(my_w));
    return (m_async_active_mask.load(std::memory_order_acquire) & notif_bit) != 0ULL ||
           aw.has_inbox.load(std::memory_order_acquire);
}

void sc_blood_bridge::async_forward_event(sc_event* e, uint64_t remote_mask, sc_process_b* notifier) noexcept
{
    const uint64_t orig_mask = remote_mask;
    if (tl_blood_bridge == this && tl_blood_worker_id >= 0) {
        const int32_t src_w = tl_blood_worker_id;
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

void sc_blood_bridge::async_push_remote_thread(int32_t target_w, sc_thread_handle t) noexcept
{
    auto* aw = m_async_workers[static_cast<std::size_t>(target_w)];
    spin_acquire(aw->inbox_lock);
    aw->inbox_threads.push_back(t);
    aw->has_inbox.store(true, std::memory_order_release);
    spin_release(aw->inbox_lock);
    async_wake_workers(1ULL << static_cast<unsigned>(target_w));
}

void sc_blood_bridge::async_push_remote_method(int32_t target_w, sc_method_handle m) noexcept
{
    auto* aw = m_async_workers[static_cast<std::size_t>(target_w)];
    spin_acquire(aw->inbox_lock);
    aw->inbox_methods.push_back(m);
    aw->has_inbox.store(true, std::memory_order_release);
    spin_release(aw->inbox_lock);
    async_wake_workers(1ULL << static_cast<unsigned>(target_w));
}

void sc_blood_bridge::async_drain_inbox(int32_t my_w, async_worker& aw) noexcept
{
    const uint64_t notif_bit = 1ULL << (32u + static_cast<unsigned>(my_w));
    if ((m_async_active_mask.load(std::memory_order_acquire) & notif_bit) == 0ULL &&
        !aw.has_inbox.load(std::memory_order_acquire)) {
        return;
    }
    // Clear our notified bit BEFORE reading SPSC tails (pairs with sender's seq_cst fence).
    m_async_active_mask.fetch_and(~notif_bit, std::memory_order_seq_cst);

    const std::size_t W = m_async_workers.size();
    const std::size_t dst = static_cast<std::size_t>(my_w);
    const bool has_destroyed = m_has_destroyed_imm.load(std::memory_order_acquire);

    // 1. Drain lock-free SPSC rings from all other workers (zero locks!)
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

    // 2. Drain locked overflow / remote-thread inbox (rare)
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

void sc_blood_bridge::async_run_worker_timestep(int32_t my_w) noexcept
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
                    int32_t rc = m_simc->blood_run_method(mh);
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
            int32_t rc = m_simc->blood_run_threads_batch(
                reinterpret_cast<const uint64_t*>(aw.cur_run.data()),
                aw.cur_run.size(),
                /*is_mt=*/true);
            aw.cur_run.clear();
            if (SC_UNLIKELY_(rc == 1 || rc == 2)) {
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
            // IEEE 1666: immediate notifications MUST execute before local delta events
            // (e.g. workerThread's notify() + wait(SC_ZERO_TIME) handoff).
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
                    continue; // private wait(SC_ZERO_TIME) timeout event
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

        // Exact quiescence via 64-bit state word:
        // bits 0..31 = active workers, bits 32..63 = workers with unconsumed notifications.
        // State == 0 iff ALL workers are idle AND ALL SPSC rings are empty!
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

void sc_blood_bridge::async_flush_timed_to_blood() noexcept
{
    m_flush_timed_times.clear();
    m_flush_timed_ets.clear();
    for (auto* aw : m_async_workers) {
        if (!aw->timed_times.empty()) {
            m_flush_timed_times.insert(
                m_flush_timed_times.end(), aw->timed_times.begin(), aw->timed_times.end());
            m_flush_timed_ets.insert(
                m_flush_timed_ets.end(), aw->timed_ets.begin(), aw->timed_ets.end());
            aw->timed_times.clear();
            aw->timed_ets.clear();
        }
    }
    const std::size_t nt = m_flush_timed_times.size();
    if (nt > 0) {
        (void)sc_blood_sched_add_timed_events_batch(
            m_handle, m_flush_timed_times.data(), nt, m_flush_timed_ets.data(), nt);
    }
}

bool sc_blood_bridge::crunch_async_inner() noexcept
{
    const int64_t W = static_cast<int64_t>(m_async_workers.size());

    if (SC_UNLIKELY_(!m_async_assigned &&
                     (!m_async_staged_threads.empty() || !m_async_staged_methods.empty()))) {
        if (const char* st = std::getenv("SC_BLOOD_ASYNC_STATS"); st != nullptr && st[0] != '\0' && st[0] != '0') {
        m_async_stats = true;
    }
    assign_async_workers();
    }

    // Pull any staged runnable processes into their pinned workers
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
    // Also drain any process already toggled in Blood's pop queue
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

            tl_blood_bridge = this;
            tl_blood_worker_id = 0;
            async_run_worker_timestep(0);

            for (std::size_t i = 1; i < m_async_workers.size(); ++i) {
                while (m_async_workers[i]->done_gen.load(std::memory_order_acquire) != gen) {
                    cpu_pause();
                }
            }

            tl_blood_bridge = nullptr;
            tl_blood_worker_id = -1;
            g_sc_async_mt_active.store(false, std::memory_order_release);
            g_sc_mt_wave_active.store(false, std::memory_order_release);
            m_in_parallel_wave.store(false, std::memory_order_release);

            if (m_has_destroyed_imm.load(std::memory_order_acquire)) {
                m_destroyed_imm_events.clear();
                m_has_destroyed_imm.store(false, std::memory_order_relaxed);
            }

            if (m_simc->m_error.load(std::memory_order_acquire) != nullptr) {
                async_flush_timed_to_blood();
                return false;
            }
            if (m_simc->m_forced_stop.load(std::memory_order_acquire) &&
                sc_get_stop_mode() == SC_STOP_IMMEDIATE) {
                async_flush_timed_to_blood();
                return false;
            }
        }

        // Single-threaded Update Phase (for sc_signal / sc_clock / BFM channels / async_request_update)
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
                tl_blood_fast_delta_simc = nullptr;
                tl_blood_fast_delta_vec = nullptr;
                tl_blood_bridge = nullptr;
                tl_blood_worker_id = -1;
                m_simc->set_error(sc_handle_exception());
                async_flush_timed_to_blood();
                return false;
            }
            tl_blood_fast_delta_simc = nullptr;
            tl_blood_fast_delta_vec = nullptr;
            tl_blood_bridge = nullptr;
            tl_blood_worker_id = -1;
        }

        // Trigger any delta events produced by perform_update() or left in Blood
        m_simc->m_execution_phase = sc_simcontext::phase_notify;
        bool triggered_any = false;
        auto& wb0 = m_worker_batches[0];
        if (!wb0.delta_evs.empty() || sc_blood_sched_delta_count_pending(m_handle) != 0) {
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
                if (sc_blood_sched_delta_count_pending(m_handle) != 0) {
                    drain_delta_events();
                }
            } catch (...) {
                m_batching_notify_pushes = false;
                m_notify_thread_ptrs.clear();
                m_notify_thread_islands.clear();
                m_notify_method_ptrs.clear();
                m_simc->set_error(sc_handle_exception());
                async_flush_timed_to_blood();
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
        // Flush any timed events scheduled during perform_update()
        if (!wb0.timed_times.empty()) {
            (void)sc_blood_sched_add_timed_events_batch(
                m_handle, wb0.timed_times.data(), wb0.timed_times.size(),
                wb0.timed_ets.data(), wb0.timed_ets.size());
            wb0.timed_times.clear();
            wb0.timed_ets.clear();
        }

        m_simc->m_delta_count++;
        if (m_simc->m_forced_stop.load(std::memory_order_acquire) ||
            m_simc->m_paused.load(std::memory_order_acquire) ||
            m_simc->m_error.load(std::memory_order_acquire) != nullptr) {
            async_flush_timed_to_blood();
            return false;
        }
        if (!triggered_any) {
            break;
        }
    }

    async_flush_timed_to_blood();
    return true;
}

void sc_blood_bridge::crunch_async_once() noexcept
{
    ensure_async_pool();
    if (!m_async_assigned &&
        (!m_async_staged_threads.empty() || !m_async_staged_methods.empty())) {
        if (const char* st = std::getenv("SC_BLOOD_ASYNC_STATS"); st != nullptr && st[0] != '\0' && st[0] != '0') {
        m_async_stats = true;
    }
    assign_async_workers();
    }

    m_simc->m_execution_phase = sc_simcontext::phase_evaluate;
    begin_wave(false);

    // Run exactly one IEEE 1666 evaluation phase (including immediate notifications)
    while (!m_async_staged_methods.empty() || !m_async_staged_threads.empty()) {
        if (!m_async_staged_methods.empty()) {
            std::vector<sc_method_handle> ms;
            ms.swap(m_async_staged_methods);
            for (sc_method_handle mh : ms) {
                if (mh != nullptr) {
                    int32_t rc = m_simc->blood_run_method(mh);
                    if (rc != 0) break;
                }
            }
        }
        if (!m_async_staged_threads.empty()) {
            std::vector<sc_thread_handle> ts;
            ts.swap(m_async_staged_threads);
            int32_t rc = m_simc->blood_run_threads_batch(
                reinterpret_cast<const uint64_t*>(ts.data()), ts.size(), /*is_mt=*/false);
            if (rc == 1 || rc == 2) break;
        }
        if (m_simc->m_error.load(std::memory_order_acquire) != nullptr ||
            (m_simc->m_forced_stop.load(std::memory_order_acquire) &&
             sc_get_stop_mode() == SC_STOP_IMMEDIATE)) {
            break;
        }
    }

    tl_blood_fast_delta_simc = nullptr;
    tl_blood_fast_delta_vec = nullptr;
    tl_blood_bridge = nullptr;
    tl_blood_worker_id = -1;

    if (m_simc->m_error.load(std::memory_order_acquire) != nullptr ||
        (m_simc->m_forced_stop.load(std::memory_order_acquire) &&
         sc_get_stop_mode() == SC_STOP_IMMEDIATE)) {
        return;
    }

    // Update phase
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
            tl_blood_fast_delta_simc = nullptr;
            tl_blood_fast_delta_vec = nullptr;
            tl_blood_bridge = nullptr;
            tl_blood_worker_id = -1;
            m_simc->set_error(sc_handle_exception());
            return;
        }
        tl_blood_fast_delta_simc = nullptr;
        tl_blood_fast_delta_vec = nullptr;
        tl_blood_bridge = nullptr;
        tl_blood_worker_id = -1;
    }

    // Notify phase: stage newly woken processes for the next sc_start()
    m_simc->m_execution_phase = sc_simcontext::phase_notify;
    auto& wb0 = m_worker_batches[0];
    if (!wb0.delta_evs.empty() || sc_blood_sched_delta_count_pending(m_handle) != 0) {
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
            if (sc_blood_sched_delta_count_pending(m_handle) != 0) {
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
    if (!wb0.timed_times.empty()) {
        (void)sc_blood_sched_add_timed_events_batch(
            m_handle, wb0.timed_times.data(), wb0.timed_times.size(),
            wb0.timed_ets.data(), wb0.timed_ets.size());
        wb0.timed_times.clear();
        wb0.timed_ets.clear();
    }
    m_simc->m_delta_count++;
}

void sc_blood_bridge::crunch_async()
{
    ensure_async_pool();
    (void)crunch_async_inner();
}

void sc_blood_bridge::simulate_async(const sc_time& until_t)
{
    ensure_async_pool();
    const uint64_t until_val = until_t.value();

    while (true) {
        if (!crunch_async_inner()) {
            break;
        }

        bool exit_sim = false;
        while (true) {
            if (m_ex[17] != 0u) {
                if (m_simc->m_prim_channel_registry->async_suspend()) {
                    exit_sim = true;
                }
                break;
            }

            // Peek earliest non-cancelled timed event
            uint64_t top_t = 0;
            uint64_t top_et_u64 = 0;
            sc_event_timed* valid_et = nullptr;
            while (sc_blood_sched_peek_timed_top(m_handle, &top_t, &top_et_u64) != 0) {
                auto* et = reinterpret_cast<sc_event_timed*>(static_cast<uintptr_t>(top_et_u64));
                if (et->event() != nullptr) {
                    valid_et = et;
                    break;
                }
                (void)sc_blood_sched_pop_timed_top(m_handle, &top_t, &top_et_u64);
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

            // Pop all timed events at top_t
            std::vector<sc_event_timed*> ets;
            uint64_t batch[64];
            while (true) {
                uint64_t got = sc_blood_sched_pop_timed_at(m_handle, top_t, batch, 64);
                if (got == 0) break;
                for (uint64_t i = 0; i < got; ++i) {
                    ets.push_back(reinterpret_cast<sc_event_timed*>(static_cast<uintptr_t>(batch[i])));
                }
                if (got < 64) break;
            }

            sc_event_timed* first_valid = nullptr;
            for (auto* et : ets) {
                if (et->event() != nullptr) {
                    first_valid = et;
                    break;
                }
            }
            if (first_valid == nullptr) {
                for (auto* et : ets) delete et;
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
                    for (auto* et : ets) delete et;
                    m_simc->set_error(sc_handle_exception());
                    exit_sim = true;
                    break;
                }
                m_pending_timestep_et = nullptr;
            }

            m_batching_notify_pushes = true;
            try {
                for (auto* et : ets) {
                    sc_event* e = et->event();
                    delete et;
                    if (e != nullptr) {
                        e->trigger();
                    }
                }
            } catch (...) {
                m_batching_notify_pushes = false;
                m_notify_thread_ptrs.clear();
                m_notify_thread_islands.clear();
                m_notify_method_ptrs.clear();
                m_simc->set_error(sc_handle_exception());
                exit_sim = true;
                break;
            }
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
                    // Run final delta cycles at until_t then exit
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
// Quantum-Decoupled Subsystem MT Engine (SC_BLOOD_MODE=quantum, Mode 4)
// ----------------------------------------------------------------------------

void sc_blood_bridge::quantum_fire_local_timed_up_to(
    int32_t my_w, async_worker& aw, uint64_t target_t) noexcept
{
    const uint64_t my_bit = 1ULL << static_cast<unsigned>(my_w);
    uint64_t sent_mask = 0ULL;
    while (!aw.local_timed_heap.empty()) {
        local_timed_entry top = aw.local_timed_heap.front();
        if (top.et->event() == nullptr) {
            delete top.et;
            std::pop_heap(aw.local_timed_heap.begin(), aw.local_timed_heap.end(), std::greater<local_timed_entry>{});
            aw.local_timed_heap.pop_back();
            continue;
        }
        if (top.time > target_t) {
            break;
        }
        std::pop_heap(aw.local_timed_heap.begin(), aw.local_timed_heap.end(), std::greater<local_timed_entry>{});
        aw.local_timed_heap.pop_back();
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

void sc_blood_bridge::quantum_drain_inbox(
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
                if (!aw.local_timed_heap.empty() && aw.local_timed_heap.front().time <= cap_t) {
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
                    if (!aw.local_timed_heap.empty() && aw.local_timed_heap.front().time <= cap_t) {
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

void sc_blood_bridge::quantum_run_worker(int32_t my_w) noexcept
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
                    int32_t rc = m_simc->blood_run_method(mh);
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
            int32_t rc = m_simc->blood_run_threads_batch(
                reinterpret_cast<const uint64_t*>(aw.cur_run.data()),
                aw.cur_run.size(),
                /*is_mt=*/true);
            aw.cur_run.clear();
            if (SC_UNLIKELY_(rc == 1 || rc == 2)) {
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

        // Rare primitive-channel update phase (e.g. rdy_vld external arb or sc_signal)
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

        // Prune cancelled entries at top of private timed-event min-heap
        while (!aw.local_timed_heap.empty() && aw.local_timed_heap.front().et->event() == nullptr) {
            delete aw.local_timed_heap.front().et;
            std::pop_heap(aw.local_timed_heap.begin(), aw.local_timed_heap.end(), std::greater<local_timed_entry>{});
            aw.local_timed_heap.pop_back();
        }

        // Advance private local_time freely within sliding quantum window Q (ZERO global barriers!)
        if (!aw.local_timed_heap.empty() && aw.local_timed_heap.front().time <= until_val) {
            const uint64_t next_t = aw.local_timed_heap.front().time;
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
            // Publish next_t (not stale cur_time) so peer workers see we have no event before next_t
            if (aw.local_time.load(std::memory_order_relaxed) != next_t) {
                aw.local_time.store(next_t, std::memory_order_release);
            }
            aw.stat_quantum_waits++;
            cpu_pause();
            continue;
        }

        // No local delta work AND no eligible local timed events:
        // publish UINT64_MAX so we NEVER hold back other workers' GVT!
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

void sc_blood_bridge::simulate_quantum(const sc_time& until_t)
{
    ensure_async_pool();
    const uint64_t until_val = until_t.value();
    const std::size_t W = m_async_workers.size();

    if (SC_UNLIKELY_(!m_async_assigned &&
                     (!m_async_staged_threads.empty() || !m_async_staged_methods.empty()))) {
        if (const char* st = std::getenv("SC_BLOOD_ASYNC_STATS"); st != nullptr && st[0] != '\0' && st[0] != '0') {
            m_async_stats = true;
        }
        assign_async_workers();
    }

    // Pull staged processes & any Blood-queued runnables into pinned workers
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

    // Drain any pre-existing Blood timed events onto W0's local timed heap
    {
        uint64_t t_val = 0;
        uint64_t et_u64 = 0;
        while (sc_blood_sched_pop_timed_top(m_handle, &t_val, &et_u64) != 0) {
            auto* et = reinterpret_cast<sc_event_timed*>(static_cast<uintptr_t>(et_u64));
            if (et->event() != nullptr) {
                m_async_workers[0]->local_timed_heap.push_back(local_timed_entry{t_val, et});
                std::push_heap(m_async_workers[0]->local_timed_heap.begin(),
                               m_async_workers[0]->local_timed_heap.end(),
                               std::greater<local_timed_entry>{});
            } else {
                delete et;
            }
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

    tl_blood_bridge = this;
    tl_blood_worker_id = 0;
    quantum_run_worker(0);

    for (std::size_t i = 1; i < W; ++i) {
        while (m_async_workers[i]->done_gen.load(std::memory_order_acquire) != gen) {
            cpu_pause();
        }
    }

    tl_blood_bridge = nullptr;
    tl_blood_worker_id = -1;
    g_sc_quantum_mt_active.store(false, std::memory_order_release);
    g_sc_async_mt_active.store(false, std::memory_order_release);
    g_sc_mt_wave_active.store(false, std::memory_order_release);
    m_in_parallel_wave.store(false, std::memory_order_release);

    // Advance global simulation time to the highest causal worker time & return leftover timed events
    uint64_t max_t = start_val;
    uint64_t tot_ts = 0;
    m_flush_timed_times.clear();
    m_flush_timed_ets.clear();
    for (auto* aw : m_async_workers) {
        if (aw->cur_time > max_t) max_t = aw->cur_time;
        tot_ts += aw->stat_local_timesteps;
        for (const auto& te : aw->local_timed_heap) {
            if (te.et->event() != nullptr) {
                m_flush_timed_times.push_back(te.time);
                m_flush_timed_ets.push_back(static_cast<uint64_t>(reinterpret_cast<uintptr_t>(te.et)));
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
    if (!m_flush_timed_times.empty()) {
        (void)sc_blood_sched_add_timed_events_batch(
            m_handle, m_flush_timed_times.data(), m_flush_timed_times.size(),
            m_flush_timed_ets.data(), m_flush_timed_ets.size());
    }
}

} // namespace sc_core

#else

namespace sc_core {

sc_blood_bridge::sc_blood_bridge(sc_simcontext* simc)
    : m_simc(simc), m_handle(0), m_pool_client(0), m_worker_threads(), m_mode(0), m_num_threads(1), m_in_parallel_wave(false), m_batching_notify_pushes(false), m_saw_blood_push(false), m_in_simulate_1t(false), m_pending_timestep_et(nullptr), m_ex{}, m_has_cross_cancels(false), m_has_destroyed_imm(false)
{}

sc_blood_bridge::~sc_blood_bridge() = default;
void sc_blood_bridge::begin_wave(bool) noexcept {}
void sc_blood_bridge::end_wave(bool) noexcept {}
void sc_blood_bridge::defer_immediate_notify(sc_event*, sc_process_b*) noexcept {}
void sc_blood_bridge::cancel_deferred_immediate(sc_event*) noexcept {}
void sc_blood_bridge::flush_deferred_immediates() noexcept {}
void sc_blood_bridge::flush_pending_batches() noexcept {}
void sc_blood_bridge::finish_update_phase(bool) noexcept {}
bool sc_blood_bridge::has_local_delta_events() const noexcept { return false; }
void sc_blood_bridge::flush_worker_batches() noexcept {}
void sc_blood_bridge::flush_notify_pushes() noexcept {}

uint32_t sc_blood_bridge::abi_version() const { return 0; }
uint64_t sc_blood_bridge::register_island(uint64_t) { return 0; }
uint64_t sc_blood_bridge::register_process(uint64_t, uint32_t, uint64_t) { return 0; }
uint64_t sc_blood_bridge::register_event(uint64_t) { return 0; }
uint64_t sc_blood_bridge::resolve_island_id(sc_process_b*) { return 0; }
int32_t sc_blood_bridge::resolve_worker_id(sc_process_b*) noexcept { return 0; }
void sc_blood_bridge::async_record_event_waiter(sc_event*, sc_process_b*) noexcept {}
void sc_blood_bridge::async_clear_event_route(sc_event*) noexcept {}
void sc_blood_bridge::async_push_local_thread(int32_t, sc_thread_handle) noexcept {}
void sc_blood_bridge::clear_runnables() {}
bool sc_blood_bridge::runnable_is_empty() const { return true; }
void sc_blood_bridge::push_method(sc_method_handle, bool) {}
void sc_blood_bridge::execute_method_next(sc_method_handle) {}
void sc_blood_bridge::remove_method(sc_method_handle) {}
sc_method_handle sc_blood_bridge::pop_method() { return nullptr; }
void sc_blood_bridge::push_thread(sc_thread_handle, bool) {}
void sc_blood_bridge::execute_thread_next(sc_thread_handle) {}
void sc_blood_bridge::remove_thread(sc_thread_handle) {}
sc_thread_handle sc_blood_bridge::pop_thread() { return nullptr; }
int sc_blood_bridge::add_delta_event(sc_event*) { return -1; }
void sc_blood_bridge::remove_delta_event(sc_event*) {}
bool sc_blood_bridge::delta_events_pending() const { return false; }
void sc_blood_bridge::drain_delta_events() {}
void sc_blood_bridge::add_timed_event(sc_event_timed*) {}
bool sc_blood_bridge::next_time(sc_time&) const { return false; }
bool sc_blood_bridge::trigger_timed_events_at(const sc_time&) { return false; }
void sc_blood_bridge::crunch(bool) {}
void sc_blood_bridge::simulate(const sc_time&) {}
void sc_blood_bridge::report_async_stats() const noexcept {}
bool sc_blood_bridge::try_chain_next_delta_in_cor(std::vector<uint64_t>&, int32_t&) noexcept { return false; }

} // namespace sc_core

#endif // SC_ENABLE_BLOOD_SCHEDULER
