/*****************************************************************************
  sc_blood_bridge.h -- Internal C++ bridge to the Blood scheduler backend.
                       DO NOT EXPORT THIS INCLUDE FILE.
 *****************************************************************************/

#ifndef SC_BLOOD_BRIDGE_H
#define SC_BLOOD_BRIDGE_H

#include <cstdint>
#include <unordered_map>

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
    void trigger_timed_events_at(const sc_time& t);

    // Core delta-cycle loop (Blood-orchestrated)
    void crunch(bool once);

    // Internal trampoline helpers (invoked by extern "C" callbacks)
    static int32_t cb_clear_proc(uint64_t proc_ptr) noexcept;
    static int32_t cb_run_method(uint64_t simc_u64, uint64_t method_u64) noexcept;
    static int32_t cb_run_thread(uint64_t simc_u64, uint64_t thread_u64) noexcept;
    static int32_t cb_run_update(uint64_t simc_u64, uint32_t empty_eval) noexcept;
    static int32_t cb_trigger_event(uint64_t simc_u64, uint64_t ev_u64) noexcept;
    static int32_t cb_delta_hook(uint64_t simc_u64, uint32_t kind, uint64_t arg) noexcept;

private:
    sc_blood_bridge(const sc_blood_bridge&) = delete;
    sc_blood_bridge& operator=(const sc_blood_bridge&) = delete;

    sc_simcontext* m_simc;
    uint64_t       m_handle;
    uint32_t       m_mode;
    uint32_t       m_num_threads;

    std::unordered_map<const sc_module*, uint64_t> m_module_to_island;
    std::unordered_map<sc_process_b*, uint64_t>    m_proc_to_island;
};

} // namespace sc_core

#endif // SC_BLOOD_BRIDGE_H
