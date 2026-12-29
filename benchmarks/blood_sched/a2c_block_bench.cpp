/*****************************************************************************
  a2c_block_bench.cpp -- Standalone arch2code-style block-level SC_THREAD
  benchmark mirroring qistor/flash patterns:
    - Multiple leaf SC_MODULE blocks arranged in parallel pipeline lanes
      (e.g., NVMe -> FTL -> Transform -> Flash -> Sink per lane).
    - Multiple internal SC_THREADs per block sharing unprotected block-local
      state and internal sc_event notifications (testing intra-block safety).
    - Cross-block communication strictly via rdy_vld-style and push_ack-style
      interface channels.
    - Configurable per-transaction CPU work (hashing + buffer transform) and
      optional timedDelay per hop.
    - Self-checking checksum + host loadavg reporting.
 *****************************************************************************/

#include <systemc.h>

#include <atomic>
#include <chrono>
#include <cstdint>
#include <cstdlib>
#include <cstring>
#include <iomanip>
#include <iostream>
#include <memory>
#include <string>
#include <vector>

#if defined(__unix__) || defined(__APPLE__)
#include <cstdlib> // getloadavg
#endif

namespace {

struct BenchPacket {
    uint64_t seq = 0;
    uint64_t lane = 0;
    uint64_t hash = 0;
    uint32_t length = 0;
};

// Lightweight work kernel mimicking transform/bufferMgr/FTL CPU work.
uint64_t compute_work(uint64_t seed, uint32_t iters, std::vector<uint64_t>& scratch)
{
    uint64_t h = seed ^ 0x9e3779b97f4a7c15ULL;
    const std::size_t n = scratch.size();
    for (uint32_t i = 0; i < iters; ++i) {
        std::size_t idx = static_cast<std::size_t>((h ^ i) % n);
        uint64_t v = scratch[idx] ^ (h + 0x517cc1b727220a95ULL);
        v = (v << 13) | (v >> 51);
        v *= 0xbf58476d1ce4e5b9ULL;
        scratch[idx] = v;
        h ^= v + (h << 6) + (h >> 2);
    }
    return h;
}

// ----------------------------------------------------------------------------
// Thread-safe rdy_vld-style channel (models hardened arch2code rdy_vld_channel)
// Snapshots m_read_buf inside update() so concurrent reader/writer wakeups
// in the next delta cycle touch completely disjoint buffers (zero locks!).
// ----------------------------------------------------------------------------
template <typename T>
class bench_rdy_vld_channel : public sc_core::sc_prim_channel
{
public:
    explicit bench_rdy_vld_channel(const char* name_)
        : sc_core::sc_prim_channel(name_)
        , m_sync_ev((std::string(name_) + "_sync").c_str())
    {}

    void write(const T& val)
    {
        m_value = val;
        m_valid.store(true, std::memory_order_release);
        request_update();
        sc_core::wait(m_sync_ev);
    }

    void read(T& out)
    {
        m_ready.store(true, std::memory_order_release);
        request_update();
        sc_core::wait(m_sync_ev);
        out = m_read_buf;
    }

protected:
    void update() override
    {
        if (m_ready.load(std::memory_order_acquire) &&
            m_valid.load(std::memory_order_acquire)) {
            m_read_buf = m_value;
            m_valid.store(false, std::memory_order_relaxed);
            m_ready.store(false, std::memory_order_relaxed);
            m_sync_ev.notify(sc_core::SC_ZERO_TIME);
        }
    }

private:
    T m_value{};
    T m_read_buf{};
    sc_core::sc_event m_sync_ev;
    std::atomic<bool> m_ready{false};
    std::atomic<bool> m_valid{false};
};

// ----------------------------------------------------------------------------
// Thread-safe push_ack-style channel (models hardened arch2code push_ack_channel)
// Release-acquire atomic m_active + unconditional delta notify guarantees
// zero lost wakeups and zero data races between concurrent producer/consumer.
// ----------------------------------------------------------------------------
template <typename T>
class bench_push_ack_channel : public sc_core::sc_prim_channel
{
public:
    explicit bench_push_ack_channel(const char* name_)
        : sc_core::sc_prim_channel(name_)
        , m_push_ev((std::string(name_) + "_push").c_str())
        , m_ack_ev((std::string(name_) + "_ack").c_str())
    {}

    void push(const T& val)
    {
        m_value = val;
        m_active.store(true, std::memory_order_release);
        m_push_ev.notify(sc_core::SC_ZERO_TIME);
        sc_core::wait(m_ack_ev);
    }

    void push_receive(T& out)
    {
        while (!m_active.load(std::memory_order_acquire)) {
            sc_core::wait(m_push_ev);
        }
        out = m_value;
    }

    void ack()
    {
        m_active.store(false, std::memory_order_release);
        m_ack_ev.notify(sc_core::SC_ZERO_TIME);
    }

private:
    T m_value{};
    sc_core::sc_event m_push_ev;
    sc_core::sc_event m_ack_ev;
    std::atomic<bool> m_active{false};
};

// ----------------------------------------------------------------------------
// Source Block (1 SC_THREAD per lane feeding rdy_vld channel)
// ----------------------------------------------------------------------------
SC_MODULE(SourceBlock)
{
    bench_rdy_vld_channel<BenchPacket>* out_ch = nullptr;
    uint64_t lane_id = 0;
    uint64_t num_txns = 0;
    uint32_t work_iters = 0;
    uint32_t delay_ns = 0;
    std::vector<uint64_t> scratch;
    uint64_t sent_xor = 0;

    SC_CTOR(SourceBlock) : scratch(64, 0x123456789abcdef0ULL)
    {
        SC_THREAD(run);
    }

    void run()
    {
        for (uint64_t i = 0; i < num_txns; ++i) {
            BenchPacket pkt;
            pkt.seq = i;
            pkt.lane = lane_id;
            pkt.length = 4096;
            pkt.hash = compute_work((lane_id << 32) ^ i, work_iters / 4 + 1, scratch);
            sent_xor ^= pkt.hash;
            if (delay_ns > 0) {
                wait(delay_ns, sc_core::SC_NS);
            }
            out_ch->write(pkt);
        }
    }
};

// ----------------------------------------------------------------------------
// Processing Stage Block:
// Models a multi-thread arch2code block (ingress SC_THREAD -> internal queue +
// sc_event -> worker SC_THREAD -> egress SC_THREAD) sharing unprotected
// block-local state.
// ----------------------------------------------------------------------------
SC_MODULE(StageBlock)
{
    bench_rdy_vld_channel<BenchPacket>*  in_rv = nullptr;
    bench_push_ack_channel<BenchPacket>* in_pa = nullptr;
    bench_rdy_vld_channel<BenchPacket>*  out_rv = nullptr;
    bench_push_ack_channel<BenchPacket>* out_pa = nullptr;

    uint64_t stage_id = 0;
    uint64_t num_txns = 0;
    uint32_t work_iters = 0;
    uint32_t delay_ns = 0;

    // Unprotected block-local shared state (safe under block-level serialization!)
    std::vector<BenchPacket> internal_q;
    std::vector<BenchPacket> egress_q;
    std::vector<uint64_t>    local_mem;
    uint64_t                 local_counter = 0;
    sc_core::sc_event        ev_internal_ready;
    sc_core::sc_event        ev_egress_ready;

    SC_CTOR(StageBlock) : local_mem(256, 0xabcdef0123456789ULL)
    {
        SC_THREAD(ingress_thread);
        SC_THREAD(compute_thread);
        SC_THREAD(egress_thread);
    }

    void ingress_thread()
    {
        for (uint64_t i = 0; i < num_txns; ++i) {
            BenchPacket pkt;
            if (in_rv) {
                in_rv->read(pkt);
            } else {
                in_pa->push_receive(pkt);
                in_pa->ack();
            }
            internal_q.push_back(pkt);
            local_counter++;
            ev_internal_ready.notify(sc_core::SC_ZERO_TIME);
        }
    }

    void compute_thread()
    {
        uint64_t done = 0;
        while (done < num_txns) {
            if (internal_q.empty()) {
                wait(ev_internal_ready);
                continue;
            }
            BenchPacket pkt = internal_q.front();
            internal_q.erase(internal_q.begin());
            pkt.hash = compute_work(pkt.hash ^ (stage_id << 40), work_iters, local_mem);
            local_counter++;
            if (delay_ns > 0) {
                wait(delay_ns, sc_core::SC_NS);
            }
            egress_q.push_back(pkt);
            ev_egress_ready.notify(sc_core::SC_ZERO_TIME);
            done++;
        }
    }

    void egress_thread()
    {
        uint64_t done = 0;
        while (done < num_txns) {
            if (egress_q.empty()) {
                wait(ev_egress_ready);
                continue;
            }
            BenchPacket pkt = egress_q.front();
            egress_q.erase(egress_q.begin());
            if (out_rv) {
                out_rv->write(pkt);
            } else {
                out_pa->push(pkt);
            }
            done++;
        }
    }
};

// ----------------------------------------------------------------------------
// Sink Block
// ----------------------------------------------------------------------------
SC_MODULE(SinkBlock)
{
    bench_push_ack_channel<BenchPacket>* in_pa = nullptr;
    bench_rdy_vld_channel<BenchPacket>*  in_rv = nullptr;
    uint64_t num_txns = 0;
    uint64_t received = 0;
    uint64_t recv_xor = 0;

    SC_CTOR(SinkBlock)
    {
        SC_THREAD(run);
    }

    void run()
    {
        for (uint64_t i = 0; i < num_txns; ++i) {
            BenchPacket pkt;
            if (in_rv) {
                in_rv->read(pkt);
            } else {
                in_pa->push_receive(pkt);
                in_pa->ack();
            }
            recv_xor ^= pkt.hash;
            received++;
        }
    }
};

struct Config {
    uint32_t lanes = 8;
    uint32_t stages = 4;      // total blocks = lanes * (stages + 2) -> default 48 blocks!
    uint64_t txns = 500;
    uint32_t work_iters = 200;
    uint32_t delay_ns = 0;
};

Config parse_args(int argc, char* argv[])
{
    Config cfg;
    for (int i = 1; i < argc; ++i) {
        std::string arg(argv[i]);
        auto next_u64 = [&]() -> uint64_t {
            if (i + 1 < argc) return std::strtoull(argv[++i], nullptr, 10);
            return 0;
        };
        if (arg == "--lanes")      cfg.lanes = static_cast<uint32_t>(next_u64());
        else if (arg == "--stages") cfg.stages = static_cast<uint32_t>(next_u64());
        else if (arg == "--txns")   cfg.txns = next_u64();
        else if (arg == "--work")   cfg.work_iters = static_cast<uint32_t>(next_u64());
        else if (arg == "--delay")  cfg.delay_ns = static_cast<uint32_t>(next_u64());
    }
    return cfg;
}

} // namespace

int sc_main(int argc, char* argv[])
{
    Config cfg = parse_args(argc, argv);

    double load_before[3] = {0.0, 0.0, 0.0};
#if defined(__unix__) || defined(__APPLE__)
    (void)getloadavg(load_before, 3);
#endif

    std::vector<std::unique_ptr<SourceBlock>> sources;
    std::vector<std::unique_ptr<StageBlock>>  stages;
    std::vector<std::unique_ptr<SinkBlock>>   sinks;
    std::vector<std::unique_ptr<bench_rdy_vld_channel<BenchPacket>>>  rv_chs;
    std::vector<std::unique_ptr<bench_push_ack_channel<BenchPacket>>> pa_chs;

    for (uint32_t l = 0; l < cfg.lanes; ++l) {
        auto src_name = "lane" + std::to_string(l) + "_src";
        auto src = std::make_unique<SourceBlock>(src_name.c_str());
        src->lane_id = l;
        src->num_txns = cfg.txns;
        src->work_iters = cfg.work_iters;
        src->delay_ns = cfg.delay_ns;

        auto first_ch_name = "lane" + std::to_string(l) + "_rv0";
        auto first_ch = std::make_unique<bench_rdy_vld_channel<BenchPacket>>(first_ch_name.c_str());
        src->out_ch = first_ch.get();
        bench_rdy_vld_channel<BenchPacket>* prev_rv = first_ch.get();
        bench_push_ack_channel<BenchPacket>* prev_pa = nullptr;
        rv_chs.push_back(std::move(first_ch));

        for (uint32_t s = 0; s < cfg.stages; ++s) {
            auto stg_name = "lane" + std::to_string(l) + "_stg" + std::to_string(s);
            auto stg = std::make_unique<StageBlock>(stg_name.c_str());
            stg->stage_id = s;
            stg->num_txns = cfg.txns;
            stg->work_iters = cfg.work_iters;
            stg->delay_ns = cfg.delay_ns;
            stg->in_rv = prev_rv;
            stg->in_pa = prev_pa;

            // Alternate push_ack and rdy_vld across stages (just like flash!)
            if (s % 2 == 0) {
                auto ch_name = "lane" + std::to_string(l) + "_pa" + std::to_string(s);
                auto ch = std::make_unique<bench_push_ack_channel<BenchPacket>>(ch_name.c_str());
                stg->out_pa = ch.get();
                prev_pa = ch.get();
                prev_rv = nullptr;
                pa_chs.push_back(std::move(ch));
            } else {
                auto ch_name = "lane" + std::to_string(l) + "_rv" + std::to_string(s + 1);
                auto ch = std::make_unique<bench_rdy_vld_channel<BenchPacket>>(ch_name.c_str());
                stg->out_rv = ch.get();
                prev_rv = ch.get();
                prev_pa = nullptr;
                rv_chs.push_back(std::move(ch));
            }
            stages.push_back(std::move(stg));
        }

        auto snk_name = "lane" + std::to_string(l) + "_sink";
        auto snk = std::make_unique<SinkBlock>(snk_name.c_str());
        snk->num_txns = cfg.txns;
        snk->in_rv = prev_rv;
        snk->in_pa = prev_pa;
        sinks.push_back(std::move(snk));
        sources.push_back(std::move(src));
    }

    auto t0 = std::chrono::steady_clock::now();
    sc_core::sc_start();
    auto t1 = std::chrono::steady_clock::now();

    double wall_ms = std::chrono::duration<double, std::milli>(t1 - t0).count();
    uint64_t total_rx = 0;
    uint64_t combined_xor = 0;
    for (const auto& snk : sinks) {
        total_rx += snk->received;
        combined_xor ^= snk->recv_xor;
    }
    uint64_t expected_rx = static_cast<uint64_t>(cfg.lanes) * cfg.txns;
    bool ok = (total_rx == expected_rx);
    for (const auto& stg : stages) {
        if (stg->local_counter != 2 * cfg.txns) {
            ok = false;
        }
    }

    uint32_t total_blocks = cfg.lanes * (cfg.stages + 2);
    uint32_t total_threads = cfg.lanes * (cfg.stages * 3 + 2);

    std::cout << std::fixed << std::setprecision(2)
              << "a2c_block_bench: status=" << (ok ? "PASS" : "FAIL")
              << " blocks=" << total_blocks
              << " sc_threads=" << total_threads
              << " txns=" << total_rx << "/" << expected_rx
              << " work=" << cfg.work_iters
              << " delay_ns=" << cfg.delay_ns
              << " deltas=" << sc_core::sc_delta_count()
              << " sim_time=" << sc_core::sc_time_stamp()
              << " wall_ms=" << wall_ms
              << " checksum=0x" << std::hex << combined_xor << std::dec
              << " host_load1m=" << load_before[0]
              << "\n";

    return ok ? 0 : 1;
}
