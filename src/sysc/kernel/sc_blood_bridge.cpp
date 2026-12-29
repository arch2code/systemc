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

#include <cstdlib>
#include <cstring>
#include <string>
#include <thread>

namespace sc_core {

SC_FAST_TLS sc_simcontext*          tl_blood_fast_delta_simc     = nullptr;
SC_FAST_TLS std::vector<sc_event*>* tl_blood_fast_delta_vec      = nullptr;
SC_FAST_TLS sc_simcontext*          tl_blood_fast_notify_simc    = nullptr;
SC_FAST_TLS std::vector<uint64_t>*  tl_blood_fast_notify_threads = nullptr;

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
    return 1u; // MODE_BLOCK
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

    while (true) {
        simc->m_execution_phase = sc_simcontext::phase_evaluate;
        bridge->m_saw_blood_push = false;
        bridge->begin_wave(false);

        int32_t rc = simc->blood_run_threads_batch(cur_procs, cur_len, /*is_mt=*/false);
        if (SC_UNLIKELY_(rc != 0)) {
            if (deltas_done == 0u) {
                return rc;
            }
            ex[EX_DELTA_ADD] = deltas_done;
            ex[EX_WAKE_ADD] = wakeups_done;
            if (rc == 1 || rc == 2) {
                return rc;
            }
            return 7; // STEP_CONTINUE_EMPTY_EVAL
        }
        wakeups_done += static_cast<uint64_t>(cur_len);

        if (SC_UNLIKELY_(can_fuse == 0u ||
                         bridge->m_saw_blood_push ||
                         bridge->m_has_cross_cancels.load(std::memory_order_relaxed) ||
                         simc->m_forced_stop.load(std::memory_order_relaxed) ||
                         simc->m_paused.load(std::memory_order_relaxed) ||
                         simc->ext()->has_collectables.load(std::memory_order_relaxed) ||
                         simc->m_something_to_trace ||
                         simc->m_stage_cb_registry->has_update_callbacks() ||
                         simc->sched_profiler() != nullptr)) {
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

        if (SC_UNLIKELY_(nm > 0u || bridge->m_saw_blood_push)) {
            bridge->flush_notify_pushes();
            tl_blood_fast_delta_simc = nullptr;
            tl_blood_fast_delta_vec = nullptr;
            tl_blood_bridge = nullptr;
            tl_blood_worker_id = -1;
            pack_timed_to_ex(wb);
            return 6; // STEP_FUSED_NEED_CRUNCH
        }

        if (nt == 0u) {
            tl_blood_fast_delta_simc = nullptr;
            tl_blood_fast_delta_vec = nullptr;
            tl_blood_bridge = nullptr;
            tl_blood_worker_id = -1;
            pack_timed_to_ex(wb);
            return 4; // STEP_FUSED_DELTA_DONE
        }

        // Chain immediately into next delta cycle's thread wave (0 FFI!)
        bridge->m_xfer_threads.swap(bridge->m_notify_thread_ptrs);
        bridge->m_notify_thread_ptrs.clear();
        cur_procs = bridge->m_xfer_threads.data();
        cur_len = nt;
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
    if (SC_LIKELY_(nt > 0u && nm == 0u && !bridge->m_saw_blood_push &&
                   bridge->m_worker_batches[0].timed_times.empty() &&
                   !simc->m_forced_stop.load(std::memory_order_relaxed) &&
                   !simc->m_paused.load(std::memory_order_relaxed))) {
        return 2; // 1T direct fast handoff to step_1t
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
        if (SC_LIKELY_(nt > 0u && nm == 0u && !bridge->m_saw_blood_push &&
                       bridge->m_worker_batches[0].timed_times.empty() &&
                       !simc->m_forced_stop.load(std::memory_order_relaxed) &&
                       !simc->m_paused.load(std::memory_order_relaxed))) {
            return 2; // 1T direct fast handoff to step_1t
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
        bridge->flush_notify_pushes();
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
{
    ensure_blood_thread();
    m_handle = sc_blood_sched_create(m_mode, m_num_threads);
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
    const uint32_t w = m_num_threads > 64u ? 64u : m_num_threads;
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
    conditional_lock lock(m_mutex, m_in_parallel_wave.load(std::memory_order_acquire));
    ensure_blood_thread();
    auto cb = static_cast<uint64_t>(reinterpret_cast<uintptr_t>(&blood_cb_clear_proc));
    (void)sc_blood_sched_clear_runnables(m_handle, cb);
    check_blood_trap("sc_blood_sched_clear_runnables");
}

bool sc_blood_bridge::runnable_is_empty() const
{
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
    sc_simcontext::blood_cor_batch_mark_methods();
    if (SC_LIKELY_(m_batching_notify_pushes && !front)) {
        method_h->set_next_runnable(queued_method_sentinel());
        m_notify_method_ptrs.push_back(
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
    m_saw_blood_push = true;
    conditional_lock lock(m_mutex, m_in_parallel_wave.load(std::memory_order_acquire));
    ensure_blood_thread();
    auto ptr = static_cast<uint64_t>(reinterpret_cast<uintptr_t>(method_h));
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
    m_saw_blood_push = true;
    conditional_lock lock(m_mutex, m_in_parallel_wave.load(std::memory_order_acquire));
    ensure_blood_thread();
    auto ptr = static_cast<uint64_t>(reinterpret_cast<uintptr_t>(thread_h));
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
    auto simc_u64 = static_cast<uint64_t>(reinterpret_cast<uintptr_t>(m_simc));
    auto trig_fn  = static_cast<uint64_t>(reinterpret_cast<uintptr_t>(&blood_cb_trigger_events_batch));
    (void)sc_blood_sched_drain_delta_events(m_handle, simc_u64, trig_fn);
    check_blood_trap("sc_blood_sched_drain_delta_events");
}

// ----------------------------------------------------------------------------
// Timed Events
// ----------------------------------------------------------------------------

void sc_blood_bridge::add_timed_event(sc_event_timed* et)
{
    uint64_t t_val = et->notify_time().value();
    auto ptr = static_cast<uint64_t>(reinterpret_cast<uintptr_t>(et));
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
    ensure_worker_pool();

    CrunchCallbacks cb = make_crunch_callbacks(m_simc->sched_profiler() != nullptr, m_ex);
    auto simc_u64 = static_cast<uint64_t>(reinterpret_cast<uintptr_t>(m_simc));
    m_in_simulate_1t = (m_pool_client == 0 && m_num_threads <= 1u);
    (void)sc_blood_sched_simulate(m_handle, m_pool_client, simc_u64, &cb, until_t.value());
    m_in_simulate_1t = false;
    check_blood_trap("sc_blood_sched_simulate");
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

} // namespace sc_core

#endif // SC_ENABLE_BLOOD_SCHEDULER
