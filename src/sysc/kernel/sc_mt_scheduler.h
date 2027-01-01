/*****************************************************************************
  sc_mt_scheduler.h -- Internal pure-C++ high-performance 1T and multithreaded
                       scheduler for SystemC 3.0.3.
                       DO NOT EXPORT THIS INCLUDE FILE.
 *****************************************************************************/

#ifndef SC_MT_SCHEDULER_H
#define SC_MT_SCHEDULER_H

#include <atomic>
#include <condition_variable>
#include <cstdint>
#include <deque>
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

// Internal 1T fast-path POD TLS pointers shared between sc_mt_scheduler.cpp and sc_event.cpp
// (initial-exec __thread: 1-cycle %fs: load, zero _ZTH init guard, zero cross-TU calls).
extern SC_FAST_TLS sc_simcontext*          tl_sched_fast_delta_simc;
extern SC_FAST_TLS std::vector<sc_event*>* tl_sched_fast_delta_vec;
extern SC_FAST_TLS sc_simcontext*          tl_sched_fast_notify_simc;
extern SC_FAST_TLS std::vector<uint64_t>*  tl_sched_fast_notify_threads;
extern SC_FAST_TLS std::vector<uint64_t>*  tl_sched_fast_notify_methods;

class sc_mt_scheduler
{
public:
    explicit sc_mt_scheduler(sc_simcontext* simc);
    ~sc_mt_scheduler();

    uint32_t mode() const { return m_mode; }
    uint32_t num_threads() const { return m_num_threads; }

    // Block-island & pinned-worker mapping
    uint64_t resolve_island_id(sc_process_b* proc);
    int32_t  resolve_worker_id(sc_process_b* proc) noexcept;

    // Async/quantum pinned-worker helpers
    void async_record_event_waiter(sc_event* e, sc_process_b* proc) noexcept;
    void async_clear_event_route(sc_event* e) noexcept;
    void async_push_local_thread(int32_t w, sc_thread_handle t) noexcept;

    // Runnable queues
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

    // Delta event queue
    int  add_delta_event(sc_event* e);
    void remove_delta_event(sc_event* e);
    bool delta_events_pending() const;
    void drain_delta_events();

    // Timed event min-heap
    void add_timed_event(sc_event_timed* et);
    bool next_time(sc_time& result) const;
    bool trigger_timed_events_at(const sc_time& t);

    // Core delta-cycle & full simulation loops
    void crunch(bool once);
    void simulate(const sc_time& until_t);
    void report_async_stats() const noexcept;
    bool try_chain_next_delta_in_cor(std::vector<uint64_t>& out_threads, int32_t& exit_rc) noexcept;
    void sync_suspended(bool suspended) noexcept { m_suspended = suspended; }

    // Wave bracketing (is_mt=false for 1T bulk batching, is_mt=true for MT parallel wave)
    void begin_wave(bool is_mt) noexcept;
    void end_wave(bool is_mt) noexcept;
    void defer_immediate_notify(sc_event* e, sc_process_b* notifier) noexcept;
    void cancel_deferred_immediate(sc_event* e) noexcept;
    void flush_pending_batches() noexcept;
    void finish_update_phase(bool force_flush) noexcept;
    bool has_local_delta_events() const noexcept;

private:
    sc_mt_scheduler(const sc_mt_scheduler&) = delete;
    sc_mt_scheduler& operator=(const sc_mt_scheduler&) = delete;

    struct queued_thread
    {
        uint64_t proc_ptr;
        uint64_t island_id;
    };

    struct timed_entry
    {
        uint64_t        time;
        sc_event_timed* et;
    };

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
        std::vector<timed_entry>  timed_entries;
        bool                      had_cancel = false;
    };

    struct alignas(64) mt_worker_slot
    {
        std::atomic<uint64_t> done_gen{0};
        std::atomic<int32_t>  status{0};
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

    struct alignas(64) async_worker
    {
        std::vector<sc_thread_handle> local_runnable;
        std::vector<sc_thread_handle> cur_run;
        std::vector<sc_method_handle> local_methods;
        std::vector<sc_method_handle> cur_methods;
        std::vector<sc_event*>        local_delta_evs;
        std::vector<sc_event*>        tmp_evs;
        std::vector<deferred_imm>     local_imm_evs;
        std::vector<deferred_imm>     tmp_imm;
        std::vector<timed_entry>      timed_entries;
        std::vector<timed_entry>      local_timed_heap;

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

    // Internal inline heap helpers (hole-sifting binary min-heap, 1 write/level)
    static void heap_push(std::vector<timed_entry>& heap, timed_entry entry) noexcept;
    static timed_entry heap_pop(std::vector<timed_entry>& heap) noexcept;

    // Internal runnable queue helpers (caller holds lock if m_in_parallel_wave)
    void toggle_methods_locked() noexcept;
    void flush_fast_threads_locked() noexcept;
    void toggle_threads_locked() noexcept;
    bool core_runnable_empty_locked() const noexcept;

    // Internal 1T crunch & simulate helpers
    int32_t step_1t(const uint64_t* cur_procs, std::size_t cur_len, bool can_fuse) noexcept;
    int32_t trigger_events_batch_internal(const std::vector<sc_event*>& evs, bool inc_delta) noexcept;
    int32_t crunch_1t(bool once, int start_empty_eval) noexcept;
    void    simulate_1t(const sc_time& until_t);

    // Internal work-stealing MT wave helpers (block/parallel modes)
    void ensure_worker_pool();
    void shutdown_worker_pool();
    void pack_threads_into_islands(std::size_t& out_total, std::size_t& out_num_islands) noexcept;
    std::pair<int32_t, bool> run_work_stealing_wave(
        uint64_t n_isl, const uint64_t* procs, const uint64_t* ranges) noexcept;
    int32_t crunch_mt(bool once) noexcept;
    void    simulate_mt(const sc_time& until_t);

    // Internal async & quantum pinned-worker MT helpers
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
    void async_flush_timed_to_heap() noexcept;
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
    uint32_t                 m_mode;
    uint32_t                 m_num_threads;
    bool                     m_suspended;

    // Core scheduler queues (pure C++ — zero FFI, zero box locks)
    std::deque<uint64_t>          m_methods_pop;
    std::deque<uint64_t>          m_methods_push;
    std::deque<queued_thread>     m_threads_pop;
    std::deque<queued_thread>     m_threads_push;
    std::vector<uint64_t>         m_threads_push_fast;
    std::vector<sc_event*>        m_delta_events;
    std::vector<sc_event*>        m_delta_events_scratch;
    mutable std::vector<timed_entry> m_timed_heap;

    // Stats
    uint64_t m_stat_delta_cycles   = 0;
    uint64_t m_stat_thread_wakeups = 0;
    uint64_t m_stat_method_wakeups = 0;

    // Per-worker batching state
    std::atomic<bool>         m_in_parallel_wave;
    std::vector<worker_batch> m_worker_batches;

    // Bulk notify-phase push batching (coordinator-only, zero locks)
    bool                     m_batching_notify_pushes;
    bool                     m_saw_slow_push;
    std::vector<uint64_t>    m_notify_thread_ptrs;
    std::vector<uint64_t>    m_notify_thread_islands;
    std::vector<uint64_t>    m_notify_method_ptrs;

    // 1T fused step scratch buffers
    std::vector<uint64_t>        m_eval_threads_scratch;
    std::vector<uint64_t>        m_xfer_threads;
    std::vector<uint64_t>        m_step_cur_methods;
    std::vector<uint64_t>        m_step_imm_methods;
    std::vector<uint64_t>        m_step_imm_threads;
    std::vector<sc_event_timed*> m_timed_ets_scratch;
    bool                         m_in_step_1t_eval = false;
    sc_event_timed*              m_pending_timestep_et;

    std::atomic<bool>              m_has_cross_cancels;
    std::atomic<bool>              m_has_destroyed_imm;
    sc_host_mutex                  m_cancel_mutex;
    std::unordered_set<sc_event*>  m_cross_cancelled_events;
    std::unordered_set<sc_event*>  m_destroyed_imm_events;

    mutable sc_host_mutex                          m_mutex;
    std::unordered_map<const sc_module*, uint64_t> m_module_to_island;
    std::unordered_map<sc_process_b*, uint64_t>    m_proc_to_island;
    island_cache_slot                              m_island_cache[ISLAND_CACHE_SIZE];

    // Work-stealing MT wave pool state (block / parallel modes)
    bool                          m_mt_pool_ready = false;
    uint64_t                      m_mt_cur_gen = 0;
    std::vector<std::thread>      m_worker_threads;
    std::unique_ptr<mt_worker_slot[]> m_mt_slots;
    alignas(64) std::atomic<uint64_t> m_mt_wave_gen{0};
    alignas(64) std::atomic<uint64_t> m_mt_next_island{0};
    std::atomic<uint64_t>             m_mt_num_islands{0};
    std::atomic<const uint64_t*>      m_mt_procs_ptr{nullptr};
    std::atomic<const uint64_t*>      m_mt_ranges_ptr{nullptr};
    std::atomic<uint32_t>             m_mt_sleeping{0};
    std::atomic<bool>                 m_mt_shutdown{false};
    std::mutex                        m_mt_sleep_mtx;
    std::condition_variable           m_mt_sleep_cv;
    std::vector<uint64_t>             m_island_procs;
    std::vector<uint64_t>             m_island_ranges;
    std::vector<uint32_t>             m_island_counts;
    std::vector<uint32_t>             m_island_offsets;
    std::vector<uint64_t>             m_active_islands;
    std::vector<queued_thread>        m_wave_threads_tmp;

    // Async-delta & quantum pinned-worker pool state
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

#endif // SC_MT_SCHEDULER_H
