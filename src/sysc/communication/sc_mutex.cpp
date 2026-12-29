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

  sc_mutex.cpp -- The sc_mutex primitive channel class.

  Original Author: Martin Janssen, Synopsys, Inc., 2001-05-21

  CHANGE LOG IS AT THE END OF THE FILE
 *****************************************************************************/

#include <atomic>
#include <cstdint>
#include "sysc/communication/sc_mutex.h"
#include "sysc/kernel/sc_simcontext.h"
#include "sysc/kernel/sc_simcontext_int.h"

namespace sc_core {

namespace {
struct alignas(64) mutex_spinlock {
    std::atomic_flag flag = ATOMIC_FLAG_INIT;
};

constexpr std::size_t MUTEX_LOCK_STRIPES = 64;
mutex_spinlock g_mutex_locks[MUTEX_LOCK_STRIPES];

struct mutex_stripe_lock {
    std::atomic_flag* f;
    explicit mutex_stripe_lock(const void* ptr) noexcept : f(nullptr)
    {
        if (SC_UNLIKELY_(g_sc_mt_wave_active.load(std::memory_order_relaxed))) {
            f = &g_mutex_locks[(reinterpret_cast<std::uintptr_t>(ptr) >> 6) & (MUTEX_LOCK_STRIPES - 1)].flag;
            while (f->test_and_set(std::memory_order_acquire)) {}
        }
    }
    ~mutex_stripe_lock() noexcept
    {
        if (SC_UNLIKELY_(f != nullptr)) {
            f->clear(std::memory_order_release);
        }
    }
    void unlock() noexcept
    {
        if (SC_UNLIKELY_(f != nullptr)) {
            f->clear(std::memory_order_release);
            f = nullptr;
        }
    }
    void relock(const void* ptr) noexcept
    {
        if (SC_UNLIKELY_(g_sc_mt_wave_active.load(std::memory_order_relaxed))) {
            f = &g_mutex_locks[(reinterpret_cast<std::uintptr_t>(ptr) >> 6) & (MUTEX_LOCK_STRIPES - 1)].flag;
            while (f->test_and_set(std::memory_order_acquire)) {}
        }
    }
};
} // namespace

// ----------------------------------------------------------------------------
//  CLASS : sc_mutex
//
//  The sc_mutex primitive channel class.
// ----------------------------------------------------------------------------

// constructors

sc_mutex::sc_mutex()
: sc_object( sc_gen_unique_name( "mutex" ) ),
  m_owner( 0 ),
  m_free( sc_event::kernel_event, "free_event" )
{}

sc_mutex::sc_mutex( const char* name_ )
: sc_object( name_ ),
  m_owner( 0 ),
  m_free( sc_event::kernel_event, "free_event" )
{}


// destructor

sc_mutex::~sc_mutex()
{}

// interface methods

// blocks until mutex could be locked

int
sc_mutex::lock()
{
    sc_process_b* me = sc_get_current_process_b();
    mutex_stripe_lock lk( this );
    if ( m_owner == me ) return 0;
    while( in_use() ) {
	lk.unlock();
	sc_core::wait( m_free, sc_get_curr_simcontext() );
	lk.relock( this );
    }
    m_owner = me;
    return 0;
}


// returns -1 if mutex could not be locked

int
sc_mutex::trylock()
{
    sc_process_b* me = sc_get_current_process_b();
    mutex_stripe_lock lk( this );
    if ( m_owner == me ) return 0;
    if( in_use() ) {
	return -1;
    }
    m_owner = me;
    return 0;
}


// returns -1 if mutex was not locked by caller

int
sc_mutex::unlock()
{
    sc_process_b* me = sc_get_current_process_b();
    mutex_stripe_lock lk( this );
    if( m_owner != me ) {
	return -1;
    }
    m_owner = 0;
    lk.unlock();
    m_free.notify();
    return 0;
}

} // namespace sc_core

// $Log: sc_mutex.cpp,v $
// Revision 1.7  2011/08/26 20:45:40  acg
//  Andy Goodrich: moved the modification log to the end of the file to
//  eliminate source line number skew when check-ins are done.
//
// Revision 1.6  2011/03/28 13:02:29  acg
//  Andy Goodrich: removed sc_event in sc_mutex class from the object
//  hierarchy since it is considered a "kernel" event.
//
// Revision 1.5  2011/02/18 20:23:45  acg
//  Andy Goodrich: Copyright update.
//
// Revision 1.4  2010/11/02 16:31:01  acg
//  Andy Goodrich: changed object derivation to use sc_object rather than
//  sc_prim_channel as the parent class.
//
// Revision 1.3  2008/11/13 15:29:46  acg
//  David C. Black, ESLX, Inc: lock & trylock now allow owner to apply
//  lock more than once without incident. Previous behavior locked up the
//  owning process.
//
// Revision 1.2  2008/05/20 16:46:18  acg
//  Andy Goodrich: added checks for multiple writers.
//
// Revision 1.1.1.1  2006/12/15 20:20:04  acg
// SystemC 2.3
//
// Revision 1.4  2006/03/21 00:00:27  acg
//   Andy Goodrich: changed name of sc_get_current_process_base() to be
//   sc_get_current_process_b() since its returning an sc_process_b instance.
//
// Revision 1.3  2006/01/13 18:47:42  acg
// Added $Log command so that CVS comments are reproduced in the source.
//

// Taf!
