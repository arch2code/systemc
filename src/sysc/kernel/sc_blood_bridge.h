/*****************************************************************************
  sc_blood_bridge.h -- Internal C++ bridge to the Blood scheduler backend.
                       DO NOT EXPORT THIS INCLUDE FILE.
 *****************************************************************************/

#ifndef SC_BLOOD_BRIDGE_H
#define SC_BLOOD_BRIDGE_H

#include <atomic>
#include <condition_variable>
#include <cstdint>
#include <memory>
#include <mutex>
#include <thread>
#include <unordered_map>
#include <unordered_set>
#include <vector>
#include "sysc/communication/sc_host_mutex.h"

namespace sc_core {

class sc_event;
class sc_event_timed;
class sc_method_process;
class sc_module;
class sc_process_b;
class sc_simcontext;
class sc_thread_process;
class sc_time;

typedef sc_method_process* sc_method_handle;
typedef sc_thread_process* sc_thread_handle;

#if defined(__GNUC__) || defined(__clang__)
#  define SC_FAST_TLS __thread
#else
#  define SC_FAST_TLS thread_local
#endif

// Internal 1T fast-path POD TLS pointers shared between sc_blood_bridge.cpp and sc_event.cpp
// (initial-exec __thread: 1-cycle %fs: load, zero _ZTH init guard, zero cross-TU calls).
extern SC_FAST_TLS sc_simcontext*          tl_blood_fast_delta_simc;
extern SC_FAST_TLS std::vector<sc_event*>* tl_blood_fast_delta_vec;
extern SC_FAST_TLS sc_simcontext*          tl_blood_fast_notify_simc;
extern SC_FAST_TLS std::vector<uint64_t>*  tl_blood_fast_notify_threads;
extern SC_FAST_TLS std::vector<uint64_t>*  tl_blood_fast_notify_methods;

class sc_blood_bridge
{
public:
    explicit sc_blood_bridge(sc_simcontext* simc);
    ~sc_blood_bridge();

    bool     is_active() const { return m_handle != 0; }
    uint64_t handle() const { return m_handle; }
    uint32_t abi_version() const;
    uint32_t mode() const { return m_mode; }
    uint32_t num_threads() const { return m_num_threads; }

    // Registration & block-island mapping
    uint64_t register_island(uint64_t tag);
    uint64_t register_process(uint64_t island_id, uint32_t kind, uint64_t cpp_handle);
    uint64_t register_event(uint64_t cpp_handle);
    uint64_t resolve_island_id(sc_process_b* proc);
    int32_t  resolve_worker_id(sc_process_b* proc) noexcept;

    // Async-delta (timestep-synchronized pinned-worker) helpers
    void async_record_event_waiter(sc_event* e, sc_process_b* proc) noexcept;
    void async_clear_event_route(sc_event* e) noexcept;
    void async_push_local_thread(int32_t w, sc_thread_handle t) noexcept;

    // Runnable queues (Blood-owned)
    void             clear_runnables();
    bool             runnable_is_empty() const;
    void             push_method(sc_method_handle method_h, bool front);
    void             execute_method_next(sc_method_handle method_h);
    void             remove_method(sc_method_handle method_h);
    sc_method_handle pop_method();

    void             push_thread(sc_thread_handle thread_h, bool front);
    void             execute_thread_next(sc_thread_handle thread_h);
    void             remove_thread(sc_thread_handle thread_h);
    sc_thread_handle pop_thread();

    // Delta event queue (Blood-owned)
    int  add_delta_event(sc_event* e);
    void remove_delta_event(sc_event* e);
    bool delta_events_pending() const;
    void drain_delta_events();

    // Timed event min-heap (Blood-owned)
    void add_timed_event(sc_event_timed* et);
    bool next_time(sc_time& result) const;
    bool trigger_timed_events_at(const sc_time& t);

    // Core delta-cycle & full simulation loops (Blood-orchestrated)
    void crunch(bool once);
    void simulate(const sc_time& until_t);
    void report_async_stats() const noexcept;
    bool try_chain_next_delta_in_cor(std::vector<uint64_t>& out_threads, int32_t& exit_rc) noexcept;
    void sync_suspended(bool suspended) noexcept { m_ex[17] = suspended ? 1u : 0u; }

    // Wave bracketing (is_mt=false for 1T bulk batching, is_mt=true for MT parallel wave)
    void begin_wave(bool is_mt) noexcept;
    void end_wave(bool is_mt) noexcept;
    void defer_immediate_notify(sc_event* e, sc_process_b* notifier) noexcept;
    void cancel_deferred_immediate(sc_event* e) noexcept;
    void flush_pending_batches() noexcept;
    void finish_update_phase(bool force_flush) noexcept;
    bool has_local_delta_events() const noexcept;

    // Internal trampoline helpers (invoked by extern "C" callbacks)
    static int32_t cb_clear_proc(uint64_t proc_ptr) noexcept;
    static int32_t cb_run_method(uint64_t simc_u64, uint64_t method_u64) noexcept;
    static int32_t cb_run_thread_batch_1t(uint64_t simc_u64, const uint64_t* procs, std::size_t len) noexcept;
    static int32_t cb_run_thread_batch_raw_mt(uint64_t simc_u64, uint64_t procs_ptr, uint64_t procs_len) noexcept;
    static int32_t cb_step_1t(uint64_t simc_u64, uint64_t procs_ptr, uint64_t procs_len, uint32_t can_fuse) noexcept;
    static int32_t cb_trigger_timed_one(uint64_t simc_u64, uint64_t target_t, uint64_t et_u64) noexcept;
    static int32_t cb_trigger_timed(uint64_t simc_u64, uint64_t target_t, const uint64_t* ets, std::size_t len) noexcept;
    static int32_t cb_async_suspend(uint64_t simc_u64) noexcept;
    static int32_t cb_run_update(uint64_t simc_u64, uint32_t empty_eval) noexcept;
    static int32_t cb_trigger_events_batch(uint64_t simc_u64, const uint64_t* evs, std::size_t len, uint32_t inc_delta) noexcept;
    static int32_t cb_delta_hook(uint64_t simc_u64, uint32_t kind, uint64_t arg) noexcept;
    static uint64_t cb_slice_addr(const uint64_t* ptr, std::size_t len) noexcept;

private:
    sc_blood_bridge(const sc_blood_bridge&) = delete;
    sc_blood_bridge& operator=(const sc_blood_bridge&) = delete;

    struct deferred_imm
    {
        sc_event*     ev;
        sc_process_b* notifier;
        uint64_t      sender_time = 0;
    };

    struct alignas(64) worker_batch
    {
        std::vector<sc_event*>    delta_evs;
        std::vector<deferred_imm> imm_evs;
        std::vector<uint64_t>     timed_times;
        std::vector<uint64_t>     timed_ets;
        bool                      had_cancel = false;
    };

    struct island_cache_slot
    {
        sc_process_b* proc   = nullptr;
        uint64_t      island = 0;
    };
    static constexpr std::size_t ISLAND_CACHE_SIZE = 1024;
    static constexpr std::size_t ISLAND_CACHE_MASK = ISLAND_CACHE_SIZE - 1;

    struct proc_worker_slot
    {
        std::atomic<sc_process_b*> proc{nullptr};
        int32_t                    worker = 0;
    };
    static constexpr std::size_t PROC_WORKER_CACHE_SIZE = 16384;
    static constexpr std::size_t PROC_WORKER_CACHE_MASK = PROC_WORKER_CACHE_SIZE - 1;

    struct ev_route_slot
    {
        std::atomic<sc_event*> ev{nullptr};
        std::atomic<uint64_t>  mask{0};
    };
    static constexpr std::size_t EV_ROUTE_SIZE = 32768;
    static constexpr std::size_t EV_ROUTE_MASK = EV_ROUTE_SIZE - 1;

    static constexpr std::size_t SPSC_CAP = 1024;
    static constexpr std::size_t SPSC_MASK = SPSC_CAP - 1;

    struct alignas(64) spsc_ring
    {
        alignas(64) std::atomic<uint64_t> tail{0};
        alignas(64) std::atomic<uint64_t> head{0};
        deferred_imm                      buf[SPSC_CAP];
    };

    struct local_timed_entry
    {
        uint64_t        time;
        sc_event_timed* et;
        bool operator>(const local_timed_entry& o) const noexcept { return time > o.time; }
    };

    struct alignas(64) async_worker
    {
        std::vector<sc_thread_handle>  local_runnable;
        std::vector<sc_thread_handle>  cur_run;
        std::vector<sc_method_handle>  local_methods;
        std::vector<sc_method_handle>  cur_methods;
        std::vector<sc_event*>         local_delta_evs;
        std::vector<sc_event*>         tmp_evs;
        std::vector<deferred_imm>      local_imm_evs;
        std::vector<deferred_imm>      tmp_imm;
        std::vector<uint64_t>          timed_times;
        std::vector<uint64_t>          timed_ets;
        std::vector<local_timed_entry> local_timed_heap;

        alignas(64) std::atomic_flag  inbox_lock = ATOMIC_FLAG_INIT;
        std::vector<deferred_imm>     inbox_evs;
        std::vector<sc_thread_handle> inbox_threads;
        std::vector<sc_method_handle> inbox_methods;
        std::vector<deferred_imm>     drain_evs;
        std::vector<sc_thread_handle> drain_threads;
        std::vector<sc_method_handle> drain_methods;
        std::atomic<bool>             has_inbox{false};

        alignas(64) std::atomic<uint64_t> local_time{0};
        uint64_t                          cur_time = 0;

        alignas(64) std::atomic<uint64_t> done_gen{0};
        uint64_t stat_batches = 0;
        uint64_t stat_threads = 0;
        uint64_t stat_local_evs = 0;
        uint64_t stat_private_evs = 0;
        uint64_t stat_remote_sent = 0;
        uint64_t stat_inbox_evs = 0;
        uint64_t stat_spin_iters = 0;
        uint64_t stat_local_timesteps = 0;
        uint64_t stat_quantum_waits = 0;
    };

    void ensure_worker_pool();
    void shutdown_worker_pool();
    void ensure_async_pool();
    void shutdown_async_pool();
    void assign_async_workers();
    uint64_t get_event_workers(sc_event* e, uint64_t observed_mask) noexcept;
    void async_spsc_send(int32_t src_w, int32_t dst_w, sc_event* e, sc_process_b* notifier) noexcept;
    void async_wake_workers(uint64_t sent_mask) noexcept;
    bool async_has_incoming(int32_t my_w, const async_worker& aw) const noexcept;
    void async_forward_event(sc_event* e, uint64_t remote_mask, sc_process_b* notifier) noexcept;
    void async_push_remote_thread(int32_t target_w, sc_thread_handle t) noexcept;
    void async_push_remote_method(int32_t target_w, sc_method_handle m) noexcept;
    void async_drain_inbox(int32_t my_w, async_worker& aw) noexcept;
    void async_run_worker_timestep(int32_t my_w) noexcept;
    void async_flush_timed_to_blood() noexcept;
    bool crunch_async_inner() noexcept;
    void crunch_async_once() noexcept;
    void crunch_async();
    void simulate_async(const sc_time& until_t);
    void quantum_fire_local_timed_up_to(int32_t my_w, async_worker& aw, uint64_t target_t) noexcept;
    void quantum_drain_inbox(int32_t my_w, async_worker& aw, uint64_t until_val) noexcept;
    void quantum_run_worker(int32_t my_w) noexcept;
    void simulate_quantum(const sc_time& until_t);
    void flush_deferred_immediates() noexcept;
    void flush_worker_batches() noexcept;
    void flush_notify_pushes() noexcept;

    sc_simcontext*           m_simc;
    uint64_t                 m_handle;
    uint64_t                 m_pool_client;
    std::vector<std::thread> m_worker_threads;
    uint32_t                 m_mode;
    uint32_t                 m_num_threads;

    std::atomic<bool>         m_in_parallel_wave;
    std::vector<worker_batch> m_worker_batches;

    // Reusable coordinator scratch buffers for bulk post-wave Blood flushes
    std::vector<sc_event*>   m_flush_delta_ptrs;
    std::vector<uint64_t>    m_flush_delta_u64;
    std::vector<int32_t>     m_flush_delta_idx;
    std::vector<uint64_t>    m_flush_timed_times;
    std::vector<uint64_t>    m_flush_timed_ets;

    // Bulk notify-phase push batching (coordinator-only, zero locks)
    bool                     m_batching_notify_pushes;
    bool                     m_saw_blood_push;
    bool                     m_in_simulate_1t;
    std::vector<uint64_t>    m_notify_thread_ptrs;
    std::vector<uint64_t>    m_notify_thread_islands;
    std::vector<uint64_t>    m_notify_method_ptrs;

    // Zero-copy swap transfer buffers + shared 18-word exchange block with Blood
    std::vector<uint64_t>    m_xfer_timed_times;
    std::vector<uint64_t>    m_xfer_timed_ets;
    std::vector<uint64_t>    m_xfer_threads;
    std::vector<uint64_t>    m_xfer_methods;
    bool                     m_has_step_methods = false;
    bool                     m_in_step_1t_eval = false;
    std::vector<uint64_t>    m_step_cur_methods;
    std::vector<uint64_t>    m_step_imm_methods;
    std::vector<uint64_t>    m_step_imm_threads;
    sc_event_timed*          m_pending_timestep_et;
    alignas(64) uint64_t     m_ex[18];

    std::atomic<bool>              m_has_cross_cancels;
    std::atomic<bool>              m_has_destroyed_imm;
    sc_host_mutex                  m_cancel_mutex;
    std::unordered_set<sc_event*>  m_cross_cancelled_events;
    std::unordered_set<sc_event*>  m_destroyed_imm_events;

    mutable sc_host_mutex                          m_mutex;
    std::unordered_map<const sc_module*, uint64_t> m_module_to_island;
    std::unordered_map<sc_process_b*, uint64_t>    m_proc_to_island;
    island_cache_slot                              m_island_cache[ISLAND_CACHE_SIZE];

    // Async-delta pinned worker pool state
    uint32_t                                       m_partition_mode = 0; // 0=subsys, 1=chunk, 2=stripe
    bool                                           m_async_pool_ready = false;
    bool                                           m_async_assigned = false;
    bool                                           m_async_stats = false;
    uint64_t                                       m_async_wave_count = 0;
    uint64_t                                       m_async_update_count = 0;
    uint64_t                                       m_async_timestep_count = 0;
    uint64_t                                       m_quantum_ns = 2000;
    uint64_t                                       m_quantum_ticks = 0;
    uint64_t                                       m_quantum_until_val = 0;
    std::atomic_flag                               m_quantum_update_lock = ATOMIC_FLAG_INIT;
    std::vector<sc_thread_handle>                  m_async_staged_threads;
    std::vector<sc_method_handle>                  m_async_staged_methods;
    std::vector<std::thread>                       m_async_threads;
    std::vector<async_worker*>                     m_async_workers;
    std::unique_ptr<spsc_ring[]>                   m_spsc_rings;
    std::unique_ptr<proc_worker_slot[]>            m_proc_worker_cache;
    std::unique_ptr<ev_route_slot[]>               m_ev_route_table;
    std::unordered_map<uint64_t, int32_t>          m_island_to_worker;
    std::unordered_map<sc_process_b*, int32_t>     m_proc_to_worker;
    alignas(64) std::atomic<uint64_t>              m_async_wave_gen{0};
    alignas(64) std::atomic<uint64_t>              m_async_active_mask{0};
    alignas(64) std::atomic<bool>                  m_async_abort{false};
    alignas(64) std::atomic<bool>                  m_async_shutdown{false};
    alignas(64) std::atomic<uint32_t>              m_async_sleeping{0};
    std::mutex                                     m_async_sleep_mtx;
    std::condition_variable                        m_async_sleep_cv;
};

} // namespace sc_core

#endif // SC_BLOOD_BRIDGE_H
