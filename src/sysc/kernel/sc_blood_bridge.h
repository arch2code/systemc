/*****************************************************************************
  sc_blood_bridge.h -- Internal C++ bridge to the Blood scheduler backend.
                       DO NOT EXPORT THIS INCLUDE FILE.
 *****************************************************************************/

#ifndef SC_BLOOD_BRIDGE_H
#define SC_BLOOD_BRIDGE_H

#include <cstdint>

namespace sc_core {

class sc_simcontext;

class sc_blood_bridge
{
public:
    explicit sc_blood_bridge(sc_simcontext* simc);
    ~sc_blood_bridge();

    bool is_active() const { return m_handle != 0; }
    uint64_t handle() const { return m_handle; }
    uint32_t abi_version() const;
    uint32_t mode() const { return m_mode; }
    uint32_t num_threads() const { return m_num_threads; }

    uint64_t register_island(uint64_t tag);
    uint64_t register_process(uint64_t island_id, uint32_t kind, uint64_t cpp_handle);
    uint64_t register_event(uint64_t cpp_handle);

private:
    sc_blood_bridge(const sc_blood_bridge&) = delete;
    sc_blood_bridge& operator=(const sc_blood_bridge&) = delete;

    sc_simcontext* m_simc;
    uint64_t       m_handle;
    uint32_t       m_mode;
    uint32_t       m_num_threads;
};

} // namespace sc_core

#endif // SC_BLOOD_BRIDGE_H
