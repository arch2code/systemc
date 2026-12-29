/*****************************************************************************
  sc_blood_bridge.cpp -- Internal C++ bridge to the Blood scheduler backend.
 *****************************************************************************/

#include "sysc/kernel/sc_blood_bridge.h"

#ifdef SC_ENABLE_BLOOD_SCHEDULER

#include "sc_blood_sched.h"
#include "sysc/kernel/sc_event.h"
#include "sysc/kernel/sc_kernel_ids.h"
#include "sysc/kernel/sc_method_process.h"
#include "sysc/kernel/sc_module.h"
#include "sysc/kernel/sc_object.h"
#include "sysc/kernel/sc_process.h"
#include "sysc/kernel/sc_sched_profiler.h"
#include "sysc/kernel/sc_simcontext.h"
#include "sysc/kernel/sc_simcontext_int.h"
#include "sysc/kernel/sc_thread_process.h"
#include "sysc/kernel/sc_time.h"
#include "sysc/utils/sc_report.h"

#include <cstdlib>
#include <cstring>
#include <string>
#include <thread>

namespace sc_core {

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
        if (val >= 1 && val <= 1024) {
            return static_cast<uint32_t>(val);
        }
    }
    unsigned int hw = std::thread::hardware_concurrency();
    return hw > 0 ? static_cast<uint32_t>(hw) : 1u;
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

extern "C" int32_t blood_cb_run_thread(uint64_t simc_u64, uint64_t thread_u64) noexcept
{
    return sc_blood_bridge::cb_run_thread(simc_u64, thread_u64);
}

extern "C" int32_t blood_cb_run_update(uint64_t simc_u64, uint32_t empty_eval) noexcept
{
    return sc_blood_bridge::cb_run_update(simc_u64, empty_eval);
}

extern "C" int32_t blood_cb_trigger_event(uint64_t simc_u64, uint64_t ev_u64) noexcept
{
    return sc_blood_bridge::cb_trigger_event(simc_u64, ev_u64);
}

extern "C" int32_t blood_cb_delta_hook(uint64_t simc_u64, uint32_t kind, uint64_t arg) noexcept
{
    return sc_blood_bridge::cb_delta_hook(simc_u64, kind, arg);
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

int32_t sc_blood_bridge::cb_run_thread(uint64_t simc_u64, uint64_t thread_u64) noexcept
{
    auto* simc = reinterpret_cast<sc_simcontext*>(static_cast<uintptr_t>(simc_u64));
    auto* thread_h = reinterpret_cast<sc_thread_handle>(static_cast<uintptr_t>(thread_u64));
    return simc->blood_run_thread(thread_h);
}

int32_t sc_blood_bridge::cb_run_update(uint64_t simc_u64, uint32_t empty_eval) noexcept
{
    auto* simc = reinterpret_cast<sc_simcontext*>(static_cast<uintptr_t>(simc_u64));
    return simc->blood_run_update_phase(empty_eval != 0u) ? 1 : 0;
}

int32_t sc_blood_bridge::cb_trigger_event(uint64_t simc_u64, uint64_t ev_u64) noexcept
{
    auto* ev = reinterpret_cast<sc_event*>(static_cast<uintptr_t>(ev_u64));
    try {
        ev->trigger();
        return 0;
    } catch (...) {
        auto* simc = reinterpret_cast<sc_simcontext*>(static_cast<uintptr_t>(simc_u64));
        simc->set_error(sc_handle_exception());
        return 1;
    }
}

int32_t sc_blood_bridge::cb_delta_hook(uint64_t simc_u64, uint32_t kind, uint64_t arg) noexcept
{
    auto* simc = reinterpret_cast<sc_simcontext*>(static_cast<uintptr_t>(simc_u64));
    return simc->blood_delta_hook(kind, arg);
}

sc_blood_bridge::sc_blood_bridge(sc_simcontext* simc)
    : m_simc(simc)
    , m_handle(0)
    , m_mode(parse_blood_mode())
    , m_num_threads(parse_blood_threads(m_mode))
{
    ensure_blood_thread();
    m_handle = sc_blood_sched_create(m_mode, m_num_threads);
    check_blood_trap("sc_blood_sched_create");
    sc_assert(m_handle != 0);
}

sc_blood_bridge::~sc_blood_bridge()
{
    if (m_handle != 0) {
        ensure_blood_thread();
        // Clean up any remaining timed event wrappers still in Blood's heap
        uint64_t t_val = 0;
        uint64_t et_u64 = 0;
        while (sc_blood_sched_pop_timed_top(m_handle, &t_val, &et_u64) != 0) {
            // Note: sc_event::~sc_event cancels m_timed; delete remaining wrapper
            auto* et = reinterpret_cast<sc_event_timed*>(static_cast<uintptr_t>(et_u64));
            delete et;
        }
        (void)sc_blood_sched_destroy(m_handle);
        m_handle = 0;
    }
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

uint64_t sc_blood_bridge::resolve_island_id(sc_process_b* proc)
{
    auto it = m_proc_to_island.find(proc);
    if (it != m_proc_to_island.end()) {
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
            island_id = register_island(static_cast<uint64_t>(reinterpret_cast<uintptr_t>(mod)));
            m_module_to_island.emplace(mod, island_id);
        }
    }
    m_proc_to_island.emplace(proc, island_id);
    return island_id;
}

// ----------------------------------------------------------------------------
// Runnable Queues
// ----------------------------------------------------------------------------

void sc_blood_bridge::clear_runnables()
{
    ensure_blood_thread();
    auto cb = static_cast<uint64_t>(reinterpret_cast<uintptr_t>(&blood_cb_clear_proc));
    (void)sc_blood_sched_clear_runnables(m_handle, cb);
    check_blood_trap("sc_blood_sched_clear_runnables");
}

bool sc_blood_bridge::runnable_is_empty() const
{
    ensure_blood_thread();
    return sc_blood_sched_runnable_is_empty(m_handle) != 0;
}

void sc_blood_bridge::push_method(sc_method_handle method_h, bool front)
{
    ensure_blood_thread();
    method_h->set_next_runnable(queued_method_sentinel());
    auto ptr = static_cast<uint64_t>(reinterpret_cast<uintptr_t>(method_h));
    (void)sc_blood_sched_push_method(m_handle, ptr, front ? 1u : 0u);
    check_blood_trap("sc_blood_sched_push_method");
}

void sc_blood_bridge::execute_method_next(sc_method_handle method_h)
{
    ensure_blood_thread();
    method_h->set_next_runnable(queued_method_sentinel());
    auto ptr = static_cast<uint64_t>(reinterpret_cast<uintptr_t>(method_h));
    (void)sc_blood_sched_exec_method_next(m_handle, ptr);
    check_blood_trap("sc_blood_sched_exec_method_next");
}

void sc_blood_bridge::remove_method(sc_method_handle method_h)
{
    ensure_blood_thread();
    auto ptr = static_cast<uint64_t>(reinterpret_cast<uintptr_t>(method_h));
    (void)sc_blood_sched_remove_method(m_handle, ptr);
    method_h->set_next_runnable(nullptr);
}

sc_method_handle sc_blood_bridge::pop_method()
{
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
    ensure_blood_thread();
    uint64_t island_id = resolve_island_id(thread_h);
    thread_h->set_next_runnable(queued_thread_sentinel());
    auto ptr = static_cast<uint64_t>(reinterpret_cast<uintptr_t>(thread_h));
    (void)sc_blood_sched_push_thread(m_handle, ptr, island_id, front ? 1u : 0u);
    check_blood_trap("sc_blood_sched_push_thread");
}

void sc_blood_bridge::execute_thread_next(sc_thread_handle thread_h)
{
    ensure_blood_thread();
    uint64_t island_id = resolve_island_id(thread_h);
    thread_h->set_next_runnable(queued_thread_sentinel());
    auto ptr = static_cast<uint64_t>(reinterpret_cast<uintptr_t>(thread_h));
    (void)sc_blood_sched_exec_thread_next(m_handle, ptr, island_id);
    check_blood_trap("sc_blood_sched_exec_thread_next");
}

void sc_blood_bridge::remove_thread(sc_thread_handle thread_h)
{
    ensure_blood_thread();
    auto ptr = static_cast<uint64_t>(reinterpret_cast<uintptr_t>(thread_h));
    (void)sc_blood_sched_remove_thread(m_handle, ptr);
    thread_h->set_next_runnable(nullptr);
}

sc_thread_handle sc_blood_bridge::pop_thread()
{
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
    ensure_blood_thread();
    auto ptr = static_cast<uint64_t>(reinterpret_cast<uintptr_t>(e));
    int32_t idx = sc_blood_sched_add_delta_event(m_handle, ptr);
    check_blood_trap("sc_blood_sched_add_delta_event");
    return static_cast<int>(idx);
}

void sc_blood_bridge::remove_delta_event(sc_event* e)
{
    ensure_blood_thread();
    int idx = e->m_delta_event_index;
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
    ensure_blood_thread();
    return sc_blood_sched_delta_count_pending(m_handle) != 0;
}

void sc_blood_bridge::drain_delta_events()
{
    ensure_blood_thread();
    auto simc_u64 = static_cast<uint64_t>(reinterpret_cast<uintptr_t>(m_simc));
    auto trig_fn  = static_cast<uint64_t>(reinterpret_cast<uintptr_t>(&blood_cb_trigger_event));
    (void)sc_blood_sched_drain_delta_events(m_handle, simc_u64, trig_fn);
    check_blood_trap("sc_blood_sched_drain_delta_events");
}

// ----------------------------------------------------------------------------
// Timed Events
// ----------------------------------------------------------------------------

void sc_blood_bridge::add_timed_event(sc_event_timed* et)
{
    ensure_blood_thread();
    uint64_t t_val = et->notify_time().value();
    auto ptr = static_cast<uint64_t>(reinterpret_cast<uintptr_t>(et));
    (void)sc_blood_sched_add_timed_event(m_handle, t_val, ptr);
    check_blood_trap("sc_blood_sched_add_timed_event");
}

bool sc_blood_bridge::next_time(sc_time& result) const
{
    ensure_blood_thread();
    uint64_t t_val = 0;
    uint64_t et_u64 = 0;
    while (sc_blood_sched_peek_timed_top(m_handle, &t_val, &et_u64) != 0) {
        auto* et = reinterpret_cast<sc_event_timed*>(static_cast<uintptr_t>(et_u64));
        if (et->event() != nullptr) {
            result = et->notify_time();
            return true;
        }
        (void)sc_blood_sched_pop_timed_top(m_handle, &t_val, &et_u64);
        delete et;
    }
    return false;
}

void sc_blood_bridge::trigger_timed_events_at(const sc_time& t)
{
    ensure_blood_thread();
    const uint64_t target = t.value();
    uint64_t t_val = 0;
    uint64_t et_u64 = 0;
    while (sc_blood_sched_peek_timed_top(m_handle, &t_val, &et_u64) != 0 && t_val == target) {
        (void)sc_blood_sched_pop_timed_top(m_handle, &t_val, &et_u64);
        auto* et = reinterpret_cast<sc_event_timed*>(static_cast<uintptr_t>(et_u64));
        sc_event* e = et->event();
        delete et;
        if (e != nullptr) {
            e->trigger();
        }
    }
}

// ----------------------------------------------------------------------------
// Core Crunch Loop
// ----------------------------------------------------------------------------

void sc_blood_bridge::crunch(bool once)
{
    ensure_blood_thread();
    CrunchCallbacks cb{};
    cb.run_method_fn    = static_cast<uint64_t>(reinterpret_cast<uintptr_t>(&blood_cb_run_method));
    cb.run_thread_fn    = static_cast<uint64_t>(reinterpret_cast<uintptr_t>(&blood_cb_run_thread));
    cb.run_update_fn    = static_cast<uint64_t>(reinterpret_cast<uintptr_t>(&blood_cb_run_update));
    cb.trigger_event_fn = static_cast<uint64_t>(reinterpret_cast<uintptr_t>(&blood_cb_trigger_event));
    cb.delta_hook_fn    = static_cast<uint64_t>(reinterpret_cast<uintptr_t>(&blood_cb_delta_hook));

    auto simc_u64 = static_cast<uint64_t>(reinterpret_cast<uintptr_t>(m_simc));
    (void)sc_blood_sched_crunch(m_handle, simc_u64, &cb, once ? 1u : 0u);
    check_blood_trap("sc_blood_sched_crunch");
}

} // namespace sc_core

#else

namespace sc_core {

sc_blood_bridge::sc_blood_bridge(sc_simcontext* simc)
    : m_simc(simc), m_handle(0), m_mode(0), m_num_threads(1)
{}

sc_blood_bridge::~sc_blood_bridge() = default;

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
void sc_blood_bridge::trigger_timed_events_at(const sc_time&) {}
void sc_blood_bridge::crunch(bool) {}

} // namespace sc_core

#endif // SC_ENABLE_BLOOD_SCHEDULER
