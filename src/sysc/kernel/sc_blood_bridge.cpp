/*****************************************************************************
  sc_blood_bridge.cpp -- Internal C++ bridge to the Blood scheduler backend.
 *****************************************************************************/

#include "sysc/kernel/sc_blood_bridge.h"

#ifdef SC_ENABLE_BLOOD_SCHEDULER

#include "sc_blood_sched.h"
#include "sysc/utils/sc_report.h"
#include "sysc/kernel/sc_kernel_ids.h"

#include <cstdlib>
#include <cstring>
#include <string>
#include <thread>

namespace sc_core {

namespace {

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

// Register calling OS thread with the Blood runtime once per thread.
struct blood_thread_guard
{
    blood_thread_guard()  { (void)sc_blood_thread_enter(); }
    ~blood_thread_guard() { sc_blood_thread_leave(); }
};

void ensure_blood_thread()
{
    thread_local blood_thread_guard guard;
    (void)guard;
}

} // namespace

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

} // namespace sc_core

#endif // SC_ENABLE_BLOOD_SCHEDULER
