/*****************************************************************************

  Licensed to Accellera Systems Initiative Inc. (Accellera) under one or
  more contributor license agreements.  See the NOTICE file distributed
  with this work for additional information regarding copyright ownership.
  Accellera licenses this file to you under the Apache License, Version 2.0
  (the "License"); you may not use this file except in compliance with the
  License.  You may obtain a copy of the License at

    http://www.apache.org/licenses/LICENSE-2.0

  Unless required by applicable law or agreed to in writing, software
  distributed under the License is distributed on an "AS IS" BASIS,
  WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or
  implied.  See the License for the specific language governing
  permissions and limitations under the License.

 *****************************************************************************/

/*****************************************************************************

  sc_event.cpp --

  Original Author: Martin Janssen, Synopsys, Inc., 2001-05-21

 CHANGE LOG APPEARS AT THE END OF THE FILE
 *****************************************************************************/

#include <atomic>
#include <cstdint>
#include <cstdlib>
#include <cstring>

#include "sysc/kernel/sc_event.h"
#include "sysc/kernel/sc_mt_scheduler.h"
#include "sysc/kernel/sc_kernel_ids.h"
#include "sysc/kernel/sc_stage_callback_registry.h"
#include "sysc/kernel/sc_process.h"
#include "sysc/kernel/sc_process_handle.h"
#include "sysc/kernel/sc_simcontext_int.h"
#include "sysc/kernel/sc_object_manager.h"
#include "sysc/utils/sc_utils_ids.h"

#include <sstream>

namespace sc_core {

namespace {
struct alignas(64) padded_spinlock {
    std::atomic_flag flag = ATOMIC_FLAG_INIT;
};

constexpr std::size_t EVENT_LOCK_STRIPES = 256;
padded_spinlock g_event_locks[EVENT_LOCK_STRIPES];

struct event_stripe_lock {
    std::atomic_flag* f;
    explicit event_stripe_lock(const void* ptr)
        : f(nullptr)
    {
        if (SC_UNLIKELY_(g_sc_mt_wave_active.load(std::memory_order_relaxed))) {
            f = &g_event_locks[(reinterpret_cast<std::uintptr_t>(ptr) >> 6) & (EVENT_LOCK_STRIPES - 1)].flag;
            while (f->test_and_set(std::memory_order_acquire)) {}
        }
    }
    ~event_stripe_lock()
    {
        if (SC_UNLIKELY_(f != nullptr)) {
            f->clear(std::memory_order_release);
        }
    }
};
} // namespace

using std::malloc;
using std::strrchr;

// ----------------------------------------------------------------------------
//  CLASS : sc_event
//
//  The event class.
// ----------------------------------------------------------------------------

const char*
sc_event::basename() const
{
    const char* p = strrchr( m_name.c_str(), SC_HIERARCHY_CHAR );
    return p ? (p + 1) : m_name.c_str();
}

void
sc_event::cancel()
{
    event_stripe_lock lk( this );
    // cancel a delta or timed notification
    switch( m_notify_type ) {
    case DELTA: {
        // remove this event from the delta events set
        m_simc->remove_delta_event( this );
        m_notify_type = NONE;
        break;
    }
    case TIMED: {
        // remove this event from the timed events set
        sc_assert( m_timed != 0 );
        m_timed->m_event = 0;
        m_timed = 0;
        m_notify_type = NONE;
        break;
    }
    default:
        ;
    }
}


void
sc_event::notify()
{
    // immediate notification
    if( SC_UNLIKELY_( !m_simc->evaluation_phase() ) )
        // coming from
        //  * elaboration
        //  * sc_prim_channel::update
        //  * phase callbacks
    {
        SC_REPORT_ERROR( SC_ID_IMMEDIATE_NOTIFICATION_, "" );
        return;
    }
#ifdef SC_ENABLE_MT_SCHED
    if( SC_LIKELY_( !g_sc_mt_wave_active.load( std::memory_order_relaxed ) ) ) {
        if( SC_UNLIKELY_( m_notify_type != NONE ) ) {
            cancel();
        }
        m_trigger_stamp = m_simc->change_stamp();
        // Fast 1T single-dynamic-thread-waiter path (99%+ of channel handshakes):
        // skips cancel(), skips multi-vector scan, pushes straight into cor next_wave.
        if( SC_LIKELY_( m_methods_static.empty() &&
                        m_methods_dynamic.empty() &&
                        m_threads_static.empty() &&
                        m_threads_dynamic.size() == 1 ) ) {
            sc_thread_handle thread_h = m_threads_dynamic[0];
            if( SC_LIKELY_( thread_h->m_state == sc_process_b::ps_normal &&
                            thread_h->m_trigger_type == sc_process_b::EVENT &&
                            !thread_h->is_runnable() &&
                            sc_tl_curr_proc_info.process_handle != static_cast<sc_process_b*>(thread_h) ) ) {
                thread_h->m_timed_out = false;
                thread_h->m_event_p = 0;
                thread_h->m_trigger_type = sc_process_b::STATIC;
                m_threads_dynamic.clear();
                sc_mt_scheduler* sched = m_simc->mt_sched();
                if( SC_LIKELY_( sched != nullptr && sched->num_threads() <= 1u &&
                                sc_simcontext::sched_cor_batch_push_next_wave( thread_h ) ) ) {
                    return;
                }
                m_simc->push_runnable_thread( thread_h );
                return;
            }
        }
        trigger_waiters();
        return;
    }
    cancel();
    if( sc_mt_scheduler* b = m_simc->mt_sched() ) {
        b->defer_immediate_notify( this, sc_tl_curr_proc_info.process_handle );
        return;
    }
    trigger();
#else
    cancel();
    trigger();
#endif
}

#if defined(__GNUC__) || defined(__clang__)
__attribute__((noinline, cold))
#endif
static void sc_warn_stage_forbidden( sc_stage stage, const char* kind, const char* ev_name )
{
    std::stringstream msg;
    msg << "sc_stage = " << stage
        << ":\n\t " << kind << " notification of `"
        << ev_name << "' ignored";
    SC_REPORT_WARNING( SC_ID_STAGE_CALLBACK_FORBIDDEN_, msg.str().c_str() );
}

void
sc_event::notify( const sc_time& t )
{
    if( SC_LIKELY_( !g_sc_mt_wave_active.load( std::memory_order_relaxed ) ) ) {
        if( m_notify_type == DELTA ) {
            return;
        }
        if( SC_LIKELY_( t == SC_ZERO_TIME ) ) {
            if( SC_UNLIKELY_( m_simc->get_stage() ) ) {
                sc_warn_stage_forbidden( m_simc->get_stage(), "delta", name() );
                return;
            }
            if( SC_UNLIKELY_( m_notify_type == TIMED ) ) {
                sc_assert( m_timed != 0 );
                m_timed->m_event = 0;
                m_timed = 0;
            }
#ifdef SC_ENABLE_MT_SCHED
            if( SC_LIKELY_( tl_sched_fast_delta_simc == m_simc ) ) {
                tl_sched_fast_delta_vec->push_back( this );
                m_delta_event_index = -2;
                m_notify_type = DELTA;
                return;
            }
#endif
            m_delta_event_index = m_simc->add_delta_event( this );
            m_notify_type = DELTA;
            return;
        }
        if( SC_UNLIKELY_( m_simc->get_stage() ) ) {
            sc_warn_stage_forbidden( m_simc->get_stage(), "timed", name() );
            return;
        }
        if( m_notify_type == TIMED ) {
            sc_assert( m_timed != 0 );
            if( m_timed->m_notify_time <= m_simc->time_stamp() + t ) {
                return;
            }
            m_timed->m_event = 0;
            m_timed = 0;
        }
        sc_event_timed* et = new sc_event_timed( this, m_simc->time_stamp() + t );
#ifdef SC_ENABLE_MT_SCHED
        if( SC_LIKELY_( m_simc->mt_sched() != nullptr ) ) {
            m_simc->mt_sched()->add_timed_event( et );
        } else
#endif
        m_simc->add_timed_event( et );
        m_timed = et;
        m_notify_type = TIMED;
        return;
    }

    // Multithreaded wave path (striped per-event spinlock)
    event_stripe_lock lk( this );
    if( m_notify_type == DELTA ) {
        return;
    }
    if( t == SC_ZERO_TIME ) {
        if( SC_UNLIKELY_( m_simc->get_stage() ) ) {
            sc_warn_stage_forbidden( m_simc->get_stage(), "delta", name() );
            return;
        }
        if( m_notify_type == TIMED ) {
            sc_assert( m_timed != 0 );
            m_timed->m_event = 0;
            m_timed = 0;
        }
        m_delta_event_index = m_simc->add_delta_event( this );
        m_notify_type = DELTA;
        return;
    }
    if( SC_UNLIKELY_( m_simc->get_stage() ) ) {
        sc_warn_stage_forbidden( m_simc->get_stage(), "timed", name() );
        return;
    }
    if( m_notify_type == TIMED ) {
        sc_assert( m_timed != 0 );
        if( m_timed->m_notify_time <= m_simc->time_stamp() + t ) {
            return;
        }
        m_timed->m_event = 0;
        m_timed = 0;
    }
    sc_event_timed* et = new sc_event_timed( this, m_simc->time_stamp() + t );
    m_simc->add_timed_event( et );
    m_timed = et;
    m_notify_type = TIMED;
}

static void sc_warn_notify_delayed()
{
    static bool warn_notify_delayed=true;
    if ( warn_notify_delayed )
    {
        warn_notify_delayed = false;
        SC_REPORT_INFO(SC_ID_IEEE_1666_DEPRECATION_,
      "notify_delayed(...) is deprecated, use notify(sc_time) instead" );
    }
}

void
sc_event::notify_delayed()
{
    sc_warn_notify_delayed();
    event_stripe_lock lk( this );
    if( m_notify_type != NONE ) {
        SC_REPORT_ERROR( SC_ID_NOTIFY_DELAYED_, 0 );
    }
    // add this event to the delta events set
    m_delta_event_index = m_simc->add_delta_event( this );
    m_notify_type = DELTA;
}

void
sc_event::notify_delayed( const sc_time& t )
{
    sc_warn_notify_delayed();
    event_stripe_lock lk( this );
    if( m_notify_type != NONE ) {
        SC_REPORT_ERROR( SC_ID_NOTIFY_DELAYED_, 0 );
    }
    if( t == SC_ZERO_TIME ) {
        // add this event to the delta events set
        m_delta_event_index = m_simc->add_delta_event( this );
        m_notify_type = DELTA;
    } else {
        // add this event to the timed events set
        sc_event_timed* et = new sc_event_timed( this,
                                                 m_simc->time_stamp() + t );
        m_simc->add_timed_event( et );
        m_timed = et;
        m_notify_type = TIMED;
    }
}

#define SC_KERNEL_EVENT_PREFIX "$$$$kernel_event$$$$_"
sc_event::kernel_tag sc_event::kernel_event;

// +----------------------------------------------------------------------------
// |"sc_event::register_event"
// |
// | This method sets the name of this object instance and optionally adds
// | it to the object manager's hierarchy. The object instance will be
// | inserted into the object manager's hierarchy if one of the following is
// | true:
// |   (a) the leaf name is non-null and is_kernel_event == false
// |   (b) the event is being created before the start of simulation.
// |
// | Arguments:
// |     leaf_name = leaf name of the object or NULL.
// +----------------------------------------------------------------------------
void
sc_event::register_event( const char* leaf_name, bool is_kernel_event /* = false */ )
{
    sc_object_manager* object_manager = m_simc->get_object_manager();
    m_parent_with_hierarchy_flag = m_simc->active_object();

    // No name provided, if we are not executing then create a name:

    if( !leaf_name || !leaf_name[0] )
    {
        if ( sc_is_running( m_simc ) ) return;
        leaf_name = sc_gen_unique_name
            ( is_kernel_event ? SC_KERNEL_EVENT_PREFIX : "event" );
    }

    // prepend kernel events with internal prefix
    else if ( is_kernel_event )
    {
        m_name = SC_KERNEL_EVENT_PREFIX;
        m_name.append( leaf_name );
        leaf_name = m_name.c_str();
    }

    // Create a hierarchichal name and place it into the object manager if
    // its not a kernel event:

    object_manager->create_name( leaf_name ).swap( m_name );

    if ( !is_kernel_event )
    {
        m_parent_with_hierarchy_flag.set_flag( true );
        object_manager->insert_event(m_name, this);
        if ( m_parent_with_hierarchy_flag != NULL )
            m_parent_with_hierarchy_flag->add_child_event( this );
        else
            m_simc->add_child_event( this );
    }
}

void
sc_event::reset()
{
    m_notify_type = NONE;
    m_delta_event_index = -1;
    m_timed = 0;
    // clear the dynamic sensitive methods
    m_methods_dynamic.resize(0);
    // clear the dynamic sensitive threads
    m_threads_dynamic.resize(0);
}

// +----------------------------------------------------------------------------
// |"sc_event::sc_event(name)"
// |
// | This is the object instance constructor for named sc_event instances.
// | If the name is non-null or this is during elaboration add the
// | event to the object hierarchy.
// |
// | Arguments:
// |     name = name of the event.
// +----------------------------------------------------------------------------
sc_event::sc_event( const char* name )
  : m_simc( sc_get_curr_simcontext() )
  , m_trigger_stamp( ~sc_dt::UINT64_ZERO )
  , m_notify_type( NONE )
  , m_delta_event_index( -1 )
  , m_timed( 0 )
  , m_methods_static()
  , m_methods_dynamic()
  , m_threads_static()
  , m_threads_dynamic()
  , m_name()
  , m_parent_with_hierarchy_flag(NULL)
{
    register_event( name );
}

// +----------------------------------------------------------------------------
// |"sc_event::sc_event()"
// |
// | This is the object instance constructor for non-named sc_event instances.
// | If this is during elaboration create a name and add it to the object
// | hierarchy.
// +----------------------------------------------------------------------------
sc_event::sc_event()
  : m_simc( sc_get_curr_simcontext() )
  , m_trigger_stamp( ~sc_dt::UINT64_ZERO )
  , m_notify_type( NONE )
  , m_delta_event_index( -1 )
  , m_timed( 0 )
  , m_methods_static()
  , m_methods_dynamic()
  , m_threads_static()
  , m_threads_dynamic()
  , m_name()
  , m_parent_with_hierarchy_flag(NULL)
{
    register_event( NULL );
}

// +----------------------------------------------------------------------------
// |"sc_event::sc_event(kernel_event, name)"
// |
// | This is the object instance constructor for kernel sc_event instances.
// | If this is during elaboration create an implementation-defined name and
// | do NOT add it to the object hierarchy.
// +----------------------------------------------------------------------------
sc_event::sc_event( kernel_tag, const char* name )
  : m_simc( sc_get_curr_simcontext() )
  , m_trigger_stamp( ~sc_dt::UINT64_ZERO )
  , m_notify_type( NONE )
  , m_delta_event_index( -1 )
  , m_timed( 0 )
  , m_methods_static()
  , m_methods_dynamic()
  , m_threads_static()
  , m_threads_dynamic()
  , m_name()
  , m_parent_with_hierarchy_flag(NULL)
{
    register_event( name, /* is_kernel_event = */ true );
}

// +----------------------------------------------------------------------------
// |"sc_event::~sc_event"
// |
// | This is the object instance destructor for this class. It cancels any
// | outstanding waits and removes the event from the object manager's
// | instance table if it has a name.
// +----------------------------------------------------------------------------
sc_event::~sc_event()
{
    cancel();
#ifdef SC_ENABLE_MT_SCHED
    if( SC_UNLIKELY_( g_sc_mt_wave_active.load( std::memory_order_relaxed ) ) ) {
        if( sc_mt_scheduler* b = m_simc->mt_sched() ) {
            b->cancel_deferred_immediate( this );
            if( g_sc_async_mt_active.load( std::memory_order_relaxed ) ) {
                b->async_clear_event_route( this );
            }
        }
    }
#endif
    if( in_hierarchy() )
    {
        sc_object_manager* object_manager_p = m_simc->get_object_manager();
        object_manager_p->remove_event( m_name );

        if ( m_parent_with_hierarchy_flag != NULL )
            m_parent_with_hierarchy_flag->remove_child_event( this );
        else
            m_simc->remove_child_event( this );
    }

    for(size_t i = 0; i < m_threads_dynamic.size(); ++i ) {
        if( m_threads_dynamic[i]->m_event_p == this )
            m_threads_dynamic[i]->m_event_p = 0;
    }
    for(size_t i = 0; i < m_methods_dynamic.size(); ++i ) {
        if( m_methods_dynamic[i]->m_event_p == this )
            m_methods_dynamic[i]->m_event_p = 0;
    }
}

// +----------------------------------------------------------------------------
// |"sc_event::trigger"
// |
// | This method "triggers" this object instance. This consists of scheduling
// | for execution all the processes that are schedulable and waiting on this
// | event.
// +----------------------------------------------------------------------------
void
sc_event::trigger()
{
    m_trigger_stamp = m_simc->change_stamp();
    m_notify_type = NONE;
    m_delta_event_index = -1;
    m_timed = 0;
    trigger_waiters();
}

void
sc_event::trigger_deferred_imm()
{
    m_trigger_stamp = m_simc->change_stamp();
    trigger_waiters();
}

inline void
sc_event::trigger_waiters()
{
    int       last_i; // index of last element in vector now accessing.
    int       size;   // size of vector now accessing.


    // trigger the static sensitive methods

    if( SC_UNLIKELY_( !m_methods_static.empty() ) )
    {
        size = static_cast<int>( m_methods_static.size() );
        sc_method_handle* l_methods_static = &m_methods_static[0];
        int i = size - 1;
        do {
            sc_method_handle method_h = l_methods_static[i];
#ifdef SC_ENABLE_MT_SCHED
            if ( SC_LIKELY_( method_h->m_state == sc_process_b::ps_normal &&
                             method_h->m_trigger_type == sc_process_b::STATIC &&
                             !method_h->is_runnable() &&
                             sc_tl_curr_proc_info.process_handle != static_cast<sc_process_b*>( method_h ) &&
                             tl_sched_fast_notify_simc == m_simc ) ) {
                method_h->set_next_runnable(
                    reinterpret_cast<sc_method_handle>( static_cast<uintptr_t>( 1 ) ) );
                tl_sched_fast_notify_methods->push_back(
                    static_cast<uint64_t>( reinterpret_cast<uintptr_t>( method_h ) ) );
            } else
#endif
            {
                method_h->trigger_static();
            }
        } while( -- i >= 0 );
    }

    // trigger the dynamic sensitive methods

    if( SC_UNLIKELY_( !m_methods_dynamic.empty() ) )
    {
        size = static_cast<int>( m_methods_dynamic.size() );
        last_i = size - 1;
        sc_method_handle* l_methods_dynamic = &m_methods_dynamic[0];
        for ( int i = 0; i <= last_i; i++ )
        {
            sc_method_handle method_h = l_methods_dynamic[i];
            if ( method_h->trigger_dynamic( this ) )
            {
                l_methods_dynamic[i] = l_methods_dynamic[last_i];
                last_i--;
                i--;
            }
        }
        m_methods_dynamic.resize(last_i+1);
    }

    // trigger the static sensitive threads

    if( SC_UNLIKELY_( !m_threads_static.empty() ) )
    {
        size = static_cast<int>( m_threads_static.size() );
        sc_thread_handle* l_threads_static = &m_threads_static[0];
        int i = size - 1;
        do {
            sc_thread_handle thread_h = l_threads_static[i];
            thread_h->trigger_static();
        } while( -- i >= 0 );
    }

    // trigger the dynamic sensitive threads

    if( SC_LIKELY_( !m_threads_dynamic.empty() ) )
    {
        size = static_cast<int>( m_threads_dynamic.size() );
        sc_thread_handle* l_threads_dynamic = &m_threads_dynamic[0];
        if( SC_LIKELY_( size == 1 ) ) {
            sc_thread_handle thread_h = l_threads_dynamic[0];
            if ( SC_LIKELY_( thread_h->m_state == sc_process_b::ps_normal &&
                             thread_h->m_trigger_type == sc_process_b::EVENT &&
                             !thread_h->is_runnable() &&
                             sc_tl_curr_proc_info.process_handle != static_cast<sc_process_b*>(thread_h) ) ) {
                thread_h->m_timed_out = false;
                thread_h->m_event_p = 0;
                thread_h->m_trigger_type = sc_process_b::STATIC;
#ifdef SC_ENABLE_MT_SCHED
                if ( SC_LIKELY_( tl_sched_fast_notify_simc == m_simc ) ) {
                    thread_h->set_next_runnable(
                        reinterpret_cast<sc_thread_handle>( static_cast<uintptr_t>( 1 ) ) );
                    tl_sched_fast_notify_threads->push_back(
                        static_cast<uint64_t>( reinterpret_cast<uintptr_t>( thread_h ) ) );
                } else
#endif
                {
                    m_simc->push_runnable_thread( thread_h );
                }
                m_threads_dynamic.clear();
            } else if( thread_h->trigger_dynamic( this ) ) {
                m_threads_dynamic.clear();
            }
        } else {
            last_i = size - 1;
            for ( int i = 0; i <= last_i; i++ )
            {
                sc_thread_handle thread_h = l_threads_dynamic[i];
                if ( SC_LIKELY_( thread_h->m_state == sc_process_b::ps_normal &&
                                 thread_h->m_trigger_type == sc_process_b::EVENT &&
                                 !thread_h->is_runnable() &&
                                 sc_tl_curr_proc_info.process_handle != static_cast<sc_process_b*>(thread_h) ) ) {
                    thread_h->m_timed_out = false;
                    thread_h->m_event_p = 0;
                    thread_h->m_trigger_type = sc_process_b::STATIC;
#ifdef SC_ENABLE_MT_SCHED
                    if ( SC_LIKELY_( tl_sched_fast_notify_simc == m_simc ) ) {
                        thread_h->set_next_runnable(
                            reinterpret_cast<sc_thread_handle>( static_cast<uintptr_t>( 1 ) ) );
                        tl_sched_fast_notify_threads->push_back(
                            static_cast<uint64_t>( reinterpret_cast<uintptr_t>( thread_h ) ) );
                    } else
#endif
                    {
                        m_simc->push_runnable_thread( thread_h );
                    }
                    l_threads_dynamic[i] = l_threads_dynamic[last_i];
                    i--;
                    last_i--;
                } else if ( thread_h->trigger_dynamic( this ) ) {
                    l_threads_dynamic[i] = l_threads_dynamic[last_i];
                    i--;
                    last_i--;
                }
            }
            if( last_i < 0 ) {
                m_threads_dynamic.clear();
            } else {
                m_threads_dynamic.resize(last_i+1);
            }
        }
    }
}

uint64_t
sc_event::trigger_for_worker( int32_t my_w, sc_mt_scheduler* b,
                              bool clear_notify, sc_process_b* skip_notifier )
{
#ifdef SC_ENABLE_MT_SCHED
    // Ultra-fast zero-lock path for private wait(SC_ZERO_TIME) timeout events:
    // m_timeout_event_p is 100% private to a single thread pinned to my_w.
    if ( clear_notify &&
         m_threads_dynamic.size() == 1 &&
         m_methods_static.empty() &&
         m_methods_dynamic.empty() &&
         m_threads_static.empty() ) {
        sc_thread_handle th = m_threads_dynamic[0];
        if ( SC_UNLIKELY_( th->m_timeout_event_p == this ) &&
             SC_LIKELY_( th->m_state == sc_process_b::ps_normal &&
                         th->m_trigger_type == sc_process_b::TIMEOUT &&
                         !th->is_runnable() ) ) {
            m_trigger_stamp = m_simc->change_stamp();
            m_notify_type = NONE;
            m_delta_event_index = -1;
            m_timed = 0;
            th->m_timed_out = true;
            th->m_trigger_type = sc_process_b::STATIC;
            m_threads_dynamic.clear();
            b->async_push_local_thread( my_w, th );
            return (1ULL << 63); // private event: no remote workers possible
        }
    }

    // Stack buffers so we NEVER hold event_stripe_lock while invoking
    // trigger_dynamic() / trigger_static() (which may lock another event stripe).
    sc_method_handle  static_methods_buf[16];
    std::size_t       n_static_methods = 0;
    std::vector<sc_method_handle> static_methods_overflow;

    sc_method_handle  dyn_methods_buf[16];
    std::size_t       n_dyn_methods = 0;
    std::vector<sc_method_handle> dyn_methods_overflow;

    sc_thread_handle  static_threads_buf[16];
    std::size_t       n_static_threads = 0;
    std::vector<sc_thread_handle> static_threads_overflow;

    sc_thread_handle  slow_threads_buf[16];
    std::size_t       n_slow_threads = 0;
    std::vector<sc_thread_handle> slow_threads_overflow;

    uint64_t seen_mask = 0ULL;

    {
        event_stripe_lock lk( this );
        m_trigger_stamp = m_simc->change_stamp();
        if ( clear_notify ) {
            m_notify_type = NONE;
            m_delta_event_index = -1;
            m_timed = 0;
        }

        if ( SC_UNLIKELY_( !m_methods_static.empty() ) ) {
            const int size = static_cast<int>( m_methods_static.size() );
            sc_method_handle* arr = &m_methods_static[0];
            for ( int i = size - 1; i >= 0; --i ) {
                sc_method_handle mh = arr[i];
                const int32_t wid = b->resolve_worker_id( static_cast<sc_process_b*>( mh ) );
                seen_mask |= (1ULL << static_cast<unsigned>( wid ));
                if ( wid == my_w ) {
                    if ( n_static_methods < 16 ) static_methods_buf[n_static_methods++] = mh;
                    else static_methods_overflow.push_back( mh );
                }
            }
        }

        if ( SC_UNLIKELY_( !m_methods_dynamic.empty() ) ) {
            const int size = static_cast<int>( m_methods_dynamic.size() );
            sc_method_handle* arr = &m_methods_dynamic[0];
            for ( int i = 0; i < size; ++i ) {
                sc_method_handle mh = arr[i];
                const int32_t wid = b->resolve_worker_id( static_cast<sc_process_b*>( mh ) );
                seen_mask |= (1ULL << static_cast<unsigned>( wid ));
                if ( wid == my_w ) {
                    if ( n_dyn_methods < 16 ) dyn_methods_buf[n_dyn_methods++] = mh;
                    else dyn_methods_overflow.push_back( mh );
                }
            }
        }

        if ( SC_UNLIKELY_( !m_threads_static.empty() ) ) {
            const int size = static_cast<int>( m_threads_static.size() );
            sc_thread_handle* arr = &m_threads_static[0];
            for ( int i = size - 1; i >= 0; --i ) {
                sc_thread_handle th = arr[i];
                const int32_t wid = b->resolve_worker_id( static_cast<sc_process_b*>( th ) );
                seen_mask |= (1ULL << static_cast<unsigned>( wid ));
                if ( wid == my_w ) {
                    if ( n_static_threads < 16 ) static_threads_buf[n_static_threads++] = th;
                    else static_threads_overflow.push_back( th );
                }
            }
        }

        if ( SC_LIKELY_( !m_threads_dynamic.empty() ) ) {
            int last_i = static_cast<int>( m_threads_dynamic.size() ) - 1;
            sc_thread_handle* arr = &m_threads_dynamic[0];
            for ( int i = 0; i <= last_i; ++i ) {
                sc_thread_handle th = arr[i];
                const int32_t wid = b->resolve_worker_id( static_cast<sc_process_b*>( th ) );
                seen_mask |= (1ULL << static_cast<unsigned>( wid ));
                if ( wid != my_w ) {
                    continue;
                }
                if ( SC_LIKELY_( th->m_state == sc_process_b::ps_normal &&
                                 th->m_trigger_type == sc_process_b::EVENT &&
                                 !th->is_runnable() &&
                                 skip_notifier != static_cast<sc_process_b*>( th ) ) ) {
                    th->m_timed_out = false;
                    th->m_event_p = 0;
                    th->m_trigger_type = sc_process_b::STATIC;
                    b->async_push_local_thread( my_w, th );
                    arr[i] = arr[last_i];
                    --i;
                    --last_i;
                } else {
                    if ( n_slow_threads < 16 ) slow_threads_buf[n_slow_threads++] = th;
                    else slow_threads_overflow.push_back( th );
                }
            }
            if ( last_i < 0 ) {
                m_threads_dynamic.clear();
            } else if ( static_cast<std::size_t>( last_i + 1 ) != m_threads_dynamic.size() ) {
                m_threads_dynamic.resize( static_cast<std::size_t>( last_i + 1 ) );
            }
        }
    } // release event_stripe_lock BEFORE calling any slow trigger paths!

    const sc_curr_proc_info saved = sc_tl_curr_proc_info;
    if ( skip_notifier != nullptr ) {
        sc_tl_curr_proc_info.process_handle = skip_notifier;
        sc_tl_curr_proc_info.kind = skip_notifier->proc_kind();
    } else {
        sc_tl_curr_proc_info.process_handle = nullptr;
        sc_tl_curr_proc_info.kind = SC_NO_PROC_;
    }

    for ( std::size_t i = 0; i < n_static_methods; ++i ) static_methods_buf[i]->trigger_static();
    for ( auto* mh : static_methods_overflow ) mh->trigger_static();

    for ( std::size_t i = 0; i < n_dyn_methods; ++i ) {
        if ( dyn_methods_buf[i]->trigger_dynamic( this ) ) remove_dynamic( dyn_methods_buf[i] );
    }
    for ( auto* mh : dyn_methods_overflow ) {
        if ( mh->trigger_dynamic( this ) ) remove_dynamic( mh );
    }

    for ( std::size_t i = 0; i < n_static_threads; ++i ) static_threads_buf[i]->trigger_static();
    for ( auto* th : static_threads_overflow ) th->trigger_static();

    for ( std::size_t i = 0; i < n_slow_threads; ++i ) {
        if ( slow_threads_buf[i]->trigger_dynamic( this ) ) remove_dynamic( slow_threads_buf[i] );
    }
    for ( auto* th : slow_threads_overflow ) {
        if ( th->trigger_dynamic( this ) ) remove_dynamic( th );
    }

    sc_tl_curr_proc_info = saved;
    return seen_mask;
#else
    (void)my_w; (void)b; (void)clear_notify; (void)skip_notifier;
    return 0ULL;
#endif
}

bool sc_event::triggered() const
{
    return m_trigger_stamp == m_simc->change_stamp();
}

void
sc_event::add_static_mt( sc_method_handle method_h ) const
{
    event_stripe_lock lk( this );
    m_methods_static.push_back( method_h );
#ifdef SC_ENABLE_MT_SCHED
    if ( SC_UNLIKELY_( g_sc_async_mt_active.load( std::memory_order_relaxed ) ) ) {
        if ( sc_mt_scheduler* b = m_simc->mt_sched() ) {
            b->async_record_event_waiter( const_cast<sc_event*>( this ),
                                          static_cast<sc_process_b*>( method_h ) );
        }
    }
#endif
}

void
sc_event::add_static_mt( sc_thread_handle thread_h ) const
{
    event_stripe_lock lk( this );
    m_threads_static.push_back( thread_h );
#ifdef SC_ENABLE_MT_SCHED
    if ( SC_UNLIKELY_( g_sc_async_mt_active.load( std::memory_order_relaxed ) ) ) {
        if ( sc_mt_scheduler* b = m_simc->mt_sched() ) {
            b->async_record_event_waiter( const_cast<sc_event*>( this ),
                                          static_cast<sc_process_b*>( thread_h ) );
        }
    }
#endif
}

void
sc_event::add_dynamic_mt( sc_method_handle method_h ) const
{
    event_stripe_lock lk( this );
    m_methods_dynamic.push_back( method_h );
#ifdef SC_ENABLE_MT_SCHED
    if ( SC_UNLIKELY_( g_sc_async_mt_active.load( std::memory_order_relaxed ) ) ) {
        if ( sc_mt_scheduler* b = m_simc->mt_sched() ) {
            b->async_record_event_waiter( const_cast<sc_event*>( this ),
                                          static_cast<sc_process_b*>( method_h ) );
        }
    }
#endif
}

void
sc_event::add_dynamic_mt( sc_thread_handle thread_h ) const
{
    event_stripe_lock lk( this );
    m_threads_dynamic.push_back( thread_h );
#ifdef SC_ENABLE_MT_SCHED
    if ( SC_UNLIKELY_( g_sc_async_mt_active.load( std::memory_order_relaxed ) ) ) {
        if ( sc_mt_scheduler* b = m_simc->mt_sched() ) {
            b->async_record_event_waiter( const_cast<sc_event*>( this ),
                                          static_cast<sc_process_b*>( thread_h ) );
        }
    }
#endif
}

bool
sc_event::remove_static( sc_method_handle method_h_ ) const
{
    event_stripe_lock lk( this );
    int size;
    if ( ( size = m_methods_static.size() ) != 0 ) {
      sc_method_handle* l_methods_static = &m_methods_static[0];
      for( int i = size - 1; i >= 0; -- i ) {
          if( l_methods_static[i] == method_h_ ) {
              l_methods_static[i] = l_methods_static[size - 1];
              m_methods_static.resize(size-1);
              return true;
          }
      }
    }
    return false;
}

bool
sc_event::remove_static( sc_thread_handle thread_h_ ) const
{
    event_stripe_lock lk( this );
    int size;
    if ( ( size = m_threads_static.size() ) != 0 ) {
      sc_thread_handle* l_threads_static = &m_threads_static[0];
      for( int i = size - 1; i >= 0; -- i ) {
          if( l_threads_static[i] == thread_h_ ) {
              l_threads_static[i] = l_threads_static[size - 1];
              m_threads_static.resize(size-1);
              return true;
          }
      }
    }
    return false;
}

bool
sc_event::remove_dynamic( sc_method_handle method_h_ ) const
{
    event_stripe_lock lk( this );
    int size;
    if ( ( size = m_methods_dynamic.size() ) != 0 ) {
      sc_method_handle* l_methods_dynamic = &m_methods_dynamic[0];
      for( int i = size - 1; i >= 0; -- i ) {
          if( l_methods_dynamic[i] == method_h_ ) {
              l_methods_dynamic[i] = l_methods_dynamic[size - 1];
              m_methods_dynamic.resize(size-1);
              return true;
          }
      }
    }
    return false;
}

bool
sc_event::remove_dynamic( sc_thread_handle thread_h_ ) const
{
    event_stripe_lock lk( this );
    int size;
    if ( ( size= m_threads_dynamic.size() ) != 0 ) {
      sc_thread_handle* l_threads_dynamic = &m_threads_dynamic[0];
      for( int i = size - 1; i >= 0; -- i ) {
          if( l_threads_dynamic[i] == thread_h_ ) {
              l_threads_dynamic[i] = l_threads_dynamic[size - 1];
              m_threads_dynamic.resize(size-1);
              return true;
          }
      }
    }
    return false;
}


// ----------------------------------------------------------------------------
//  CLASS : sc_event_timed
//
//  Class for storing the time to notify a timed event.
// ----------------------------------------------------------------------------

// dedicated memory management: zero-atomic fast path in 1T, TLS batch cache in MT

union sc_event_timed_u
{
    sc_event_timed_u* next;
    char              dummy[sizeof( sc_event_timed )];
};

static
sc_event_timed_u* free_list = 0;

static
padded_spinlock g_event_timed_lock;

#if defined(__GNUC__) || defined(__clang__)
static __thread sc_event_timed_u* tl_timed_free_list = 0;
#else
static thread_local sc_event_timed_u* tl_timed_free_list = 0;
#endif

static sc_event_timed_u*
alloc_timed_slab( int count )
{
    sc_event_timed_u* slab =
        (sc_event_timed_u*) malloc( static_cast<std::size_t>(count) * sizeof( sc_event_timed_u ) );
    int i = 0;
    for( ; i < count - 1; ++ i ) {
        slab[i].next = &slab[i + 1];
    }
    slab[i].next = 0;
    return slab;
}

static thread_local int tl_timed_free_count = 0;

void*
sc_event_timed::allocate()
{
    const int ALLOC_SIZE = 64;

    if( SC_UNLIKELY_( g_sc_mt_wave_active.load( std::memory_order_relaxed ) ) ) {
        if( SC_UNLIKELY_( tl_timed_free_list == 0 ) ) {
            const int BATCH = 32;
            while( g_event_timed_lock.flag.test_and_set( std::memory_order_acquire ) ) {}
            if( free_list == 0 ) {
                free_list = alloc_timed_slab( ALLOC_SIZE );
            }
            sc_event_timed_u* head = free_list;
            sc_event_timed_u* tail = head;
            int got = 1;
            for( ; got < BATCH && tail->next != 0; ++got ) {
                tail = tail->next;
            }
            free_list = tail->next;
            tail->next = 0;
            g_event_timed_lock.flag.clear( std::memory_order_release );
            tl_timed_free_list = head;
            tl_timed_free_count = got;
        }
        sc_event_timed_u* q = tl_timed_free_list;
        tl_timed_free_list = q->next;
        tl_timed_free_count--;
        return q;
    }

    // Single-threaded / coordinator-only fast path: zero atomics
    if( free_list == 0 ) {
        free_list = alloc_timed_slab( ALLOC_SIZE );
    }
    sc_event_timed_u* q = free_list;
    free_list = free_list->next;
    return q;
}

void
sc_event_timed::deallocate( void* p )
{
    if( p != 0 ) {
        sc_event_timed_u* q = reinterpret_cast<sc_event_timed_u*>( p );
        if( SC_UNLIKELY_( g_sc_mt_wave_active.load( std::memory_order_relaxed ) ) ) {
            q->next = tl_timed_free_list;
            tl_timed_free_list = q;
            if( SC_UNLIKELY_( ++tl_timed_free_count > 96 ) ) {
                sc_event_timed_u* head = tl_timed_free_list;
                sc_event_timed_u* tail = head;
                int spill = 1;
                for( ; spill < 32 && tail->next != 0; ++spill ) {
                    tail = tail->next;
                }
                tl_timed_free_list = tail->next;
                tl_timed_free_count -= spill;
                while( g_event_timed_lock.flag.test_and_set( std::memory_order_acquire ) ) {}
                tail->next = free_list;
                free_list = head;
                g_event_timed_lock.flag.clear( std::memory_order_release );
            }
        } else {
            q->next = free_list;
            free_list = q;
        }
    }
}


// ----------------------------------------------------------------------------
//  CLASS : sc_event_list
//
//  Base class for lists of events.
// ----------------------------------------------------------------------------

void
sc_event_list::push_back( const sc_event& e )
{
    // make sure e is not already in the list
    if ( m_events.size() != 0 ) {
      const sc_event** l_events = &m_events[0];
      for( int i = m_events.size() - 1; i >= 0; -- i ) {
          if( &e == l_events[i] ) {
              // event already in the list; ignore
              return;
          }
      }
    }
    m_events.push_back( &e );
}

void
sc_event_list::push_back( const sc_event_list& el )
{
    m_events.reserve( size() + el.size() );
    for ( int i = el.m_events.size() - 1; i >= 0; --i )
    {
        push_back( *el.m_events[i] );
    }
    el.auto_delete();
}

void
sc_event_list::add_dynamic( sc_method_handle method_h ) const
{
    m_busy++;
    if ( m_events.size() != 0 ) {
      const sc_event* const * l_events = &m_events[0];
      for( int i = m_events.size() - 1; i >= 0; -- i ) {
          l_events[i]->add_dynamic( method_h );
      }
  }
}

void
sc_event_list::add_dynamic( sc_thread_handle thread_h ) const
{
    m_busy++;
    if ( m_events.size() != 0 ) {
      const sc_event* const* l_events = &m_events[0];
      for( int i = m_events.size() - 1; i >= 0; -- i ) {
          l_events[i]->add_dynamic( thread_h );
      }
  }
}

void
sc_event_list::remove_dynamic( sc_method_handle method_h,
                               const sc_event* e_not ) const
{
    if ( m_events.size() != 0 ) {
      const sc_event* const* l_events = &m_events[0];
      for( int i = m_events.size() - 1; i >= 0; -- i ) {
          const sc_event* e = l_events[i];
          if( e != e_not ) {
              e->remove_dynamic( method_h );
          }
      }
  }
}

void
sc_event_list::remove_dynamic( sc_thread_handle thread_h,
                               const sc_event* e_not ) const
{
    if ( m_events.size() != 0 ) {
      const sc_event* const* l_events = &m_events[0];
      for( int i = m_events.size() - 1; i >= 0; -- i ) {
          const sc_event* e = l_events[i];
          if( e != e_not ) {
              e->remove_dynamic( thread_h );
          }
      }
  }
}

void
sc_event_list::report_premature_destruction() const
{
    // TDB: reliably detect premature destruction
    //
    // If an event list is used as a member of a module,
    // its lifetime may (correctly) end, although there
    // are processes currently waiting for it.
    //
    // Detecting (and ignoring) this corner-case is quite
    // difficult for similar reasons to the sc_is_running()
    // return value during the destruction of the module
    // hierarchy.
    //
    // Ignoring the lifetime checks for now, if no process
    // is currently running (which is only part of the story):

    if( sc_get_current_process_handle().valid() ) {
        // called from a destructor, can't throw
        SC_REPORT_FATAL( SC_ID_EVENT_LIST_FAILED_
                       , "list prematurely destroyed" );
        sc_abort();
    }
}

void
sc_event_list::report_invalid_modification() const
{
    SC_REPORT_ERROR( SC_ID_EVENT_LIST_FAILED_
                   , "list modified while being waited on" );
    // may continue, if suppressed
}

// ----------------------------------------------------------------------------
//  Deprecated functional notation for notifying events.
// ----------------------------------------------------------------------------

static void sc_warn_notify()
{
    static bool warn_notify=true;
    if ( warn_notify )
    {
  SC_REPORT_INFO(SC_ID_IEEE_1666_DEPRECATION_,
      "the notify() function is deprecated use sc_event::notify()" );
  warn_notify = false;
    }
}

void
notify( sc_event& e )
{
    sc_warn_notify();
    e.notify();
}

void
notify( const sc_time& t, sc_event& e )
{
    sc_warn_notify();
    e.notify( t );
}

void
notify( double v, sc_time_unit tu, sc_event& e )
{
    sc_warn_notify();
    e.notify( v, tu );
}

} // namespace sc_core

// $Log: sc_event.cpp,v $
// Revision 1.17  2011/08/26 20:46:09  acg
//  Andy Goodrich: moved the modification log to the end of the file to
//  eliminate source line number skew when check-ins are done.
//
// Revision 1.16  2011/08/24 22:05:50  acg
//  Torsten Maehne: initialization changes to remove warnings.
//
// Revision 1.15  2011/03/12 21:07:51  acg
//  Andy Goodrich: changes to kernel generated event support.
//
// Revision 1.14  2011/03/06 15:55:52  acg
//  Andy Goodrich: changes for named events.
//
// Revision 1.13  2011/03/05 01:39:21  acg
//  Andy Goodrich: changes for named events.
//
// Revision 1.12  2011/02/19 08:33:25  acg
//  Andy Goodrich: remove }'s that should have been removed before.
//
// Revision 1.11  2011/02/19 08:30:53  acg
//  Andy Goodrich: Moved process queueing into trigger_static from
//  sc_event::notify.
//
// Revision 1.10  2011/02/18 20:27:14  acg
//  Andy Goodrich: Updated Copyrights.
//
// Revision 1.9  2011/02/17 19:49:51  acg
//  Andy Goodrich:
//    (1) Changed signature of trigger_dynamic() to return a bool again.
//    (2) Moved process run queue processing into trigger_dynamic().
//
// Revision 1.8  2011/02/16 22:37:30  acg
//  Andy Goodrich: clean up to remove need for ps_disable_pending.
//
// Revision 1.7  2011/02/13 21:47:37  acg
//  Andy Goodrich: update copyright notice.
//
// Revision 1.6  2011/02/01 21:02:28  acg
//  Andy Goodrich: new return code for trigger_dynamic() calls.
//
// Revision 1.5  2011/01/18 20:10:44  acg
//  Andy Goodrich: changes for IEEE1666_2011 semantics.
//
// Revision 1.4  2011/01/06 18:04:05  acg
//  Andy Goodrich: added code to leave disabled processes on the dynamic
//  method and thread queues.
//
// Revision 1.3  2008/05/22 17:06:25  acg
//  Andy Goodrich: updated copyright notice to include 2008.
//
// Revision 1.2  2007/01/17 22:44:30  acg
//  Andy Goodrich: fix for Microsoft compiler.
//
// Revision 1.7  2006/04/11 23:13:20  acg
//   Andy Goodrich: Changes for reduced reset support that only includes
//   sc_cthread, but has preliminary hooks for expanding to method and thread
//   processes also.
//
// Revision 1.6  2006/01/25 00:31:19  acg
//  Andy Goodrich: Changed over to use a standard message id of
//  SC_ID_IEEE_1666_DEPRECATION for all deprecation messages.
//
// Revision 1.5  2006/01/24 20:59:11  acg
//  Andy Goodrich: fix up of CVS comments, new version roll.
//
// Revision 1.4  2006/01/24 20:48:14  acg
// Andy Goodrich: added deprecation warnings for notify_delayed(). Added two
// new implementation-dependent methods, notify_next_delta() & notify_internal()
// to replace calls to notify_delayed() from within the simulator. These two
// new methods are simpler than notify_delayed() and should speed up simulations
//
// Revision 1.3  2006/01/13 18:44:29  acg
// Added $Log to record CVS changes into the source.

// Taf!
