#include "include/RedisDatabase.h"
#include <algorithm>
#include <atomic>
#include <chrono>
#include <cmath>
#include <cstdint>
#include <fstream>
#include <iomanip>
#include <iostream>
#include <sstream>
#include <string>
#include <thread>
#include <vector>

#ifdef __APPLE__
#include <mach/mach.h>
#else
#include <unistd.h>
#endif

using Clock = std::chrono::steady_clock;

// ANSI colors
const std::string RESET  = "\033[0m";
const std::string BOLD   = "\033[1m";
const std::string DIM    = "\033[2m";
const std::string CYAN   = "\033[36m";
const std::string GREEN  = "\033[32m";
const std::string YELLOW = "\033[33m";
const std::string RED    = "\033[31m";

// Prevents -O3 from optimizing away GET / keys() results
volatile uint64_t g_sink = 0;

// Fast thread-local PRNG (avoids std::mt19937 overhead & sequential cache prefetching)
inline uint64_t fastRand(uint64_t& s) {
    s ^= s << 13;
    s ^= s >> 7;
    s ^= s << 17;
    return s;
}

double getCurrentRSSMB() {
#ifdef __APPLE__
    mach_task_basic_info_data_t info{};
    mach_msg_type_number_t count = MACH_TASK_BASIC_INFO_COUNT;
    if (task_info(mach_task_self(), MACH_TASK_BASIC_INFO,
                  reinterpret_cast<task_info_t>(&info), &count) == KERN_SUCCESS) {
        return static_cast<double>(info.resident_size) / (1024.0 * 1024.0);
    }
    return 0.0;
#else
    std::ifstream statm("/proc/self/statm");
    long vsize = 0, rss = 0;
    if (statm >> vsize >> rss) {
        return static_cast<double>(rss * sysconf(_SC_PAGE_SIZE)) / (1024.0 * 1024.0);
    }
    return 0.0;
#endif
}

// Ensures thread spawn latency is excluded from timed runs (C++17 compatible)
struct StartGate {
    std::atomic<int> ready{0};
    std::atomic<bool> go{false};
    int total;
    explicit StartGate(int n) : total(n) {}

    void workerWait() {
        ready.fetch_add(1, std::memory_order_release);
        while (!go.load(std::memory_order_acquire)) {
            std::this_thread::yield();
        }
    }
    void waitAllReady() {
        while (ready.load(std::memory_order_acquire) < total) {
            std::this_thread::yield();
        }
    }
    void release() {
        go.store(true, std::memory_order_release);
    }
};

struct LatencyStats {
    double avgNs = 0, p50Ns = 0, p99Ns = 0, p999Ns = 0, maxNs = 0;
};

LatencyStats computeStats(std::vector<double>& samples, double totalMs, uint64_t totalOps) {
    LatencyStats st;
    st.avgNs = (totalOps > 0) ? (totalMs * 1e6) / static_cast<double>(totalOps) : 0.0;
    if (samples.empty()) return st;
    std::sort(samples.begin(), samples.end());
    auto pct = [&](double p) -> double {
        size_t idx = static_cast<size_t>((p / 100.0) * static_cast<double>(samples.size() - 1));
        return samples[idx];
    };
    st.p50Ns  = pct(50.0);
    st.p99Ns  = pct(99.0);
    st.p999Ns = pct(99.9);
    st.maxNs  = samples.back();
    return st;
}

std::string fmtOps(double ops) {
    std::ostringstream oss;
    if (ops >= 1e6) oss << std::fixed << std::setprecision(2) << (ops / 1e6) << "M/s";
    else if (ops >= 1e3) oss << std::fixed << std::setprecision(1) << (ops / 1e3) << "K/s";
    else oss << std::fixed << std::setprecision(0) << ops << "/s";
    return oss.str();
}

std::string fmtNs(double ns) {
    std::ostringstream oss;
    if (ns >= 1e6)      oss << std::fixed << std::setprecision(2) << (ns / 1e6) << "ms";
    else if (ns >= 1e3) oss << std::fixed << std::setprecision(1) << (ns / 1e3) << "us";
    else                oss << std::fixed << std::setprecision(0) << ns << "ns";
    return oss.str();
}

std::vector<std::string> buildKeys(size_t count, const std::string& prefix) {
    std::vector<std::string> v;
    v.reserve(count);
    for (size_t i = 0; i < count; ++i) v.push_back(prefix + std::to_string(i));
    return v;
}

std::vector<std::string> buildVals(size_t count, size_t bytes) {
    std::vector<std::string> v;
    v.reserve(count);
    for (size_t i = 0; i < count; ++i) {
        std::string s = "v" + std::to_string(i) + "_";
        if (s.size() < bytes) s.append(bytes - s.size(), static_cast<char>('a' + (i % 26)));
        else s.resize(bytes);
        v.push_back(std::move(s));
    }
    return v;
}

void printSep(const char* l, const char* m, const char* r) {
    const int widths[] = {30, 12, 10, 10, 10, 11, 10};
    std::cout << DIM << l;
    for (int i = 0; i < 7; ++i) {
        for (int j = 0; j < widths[i]; ++j) std::cout << "─";
        std::cout << (i == 6 ? r : m);
    }
    std::cout << RESET << "\n";
}

void printRow(const std::string& name, double opsPerSec, const LatencyStats& st, double deltaMB) {
    std::string p99Col = (st.p99Ns >= 1e5) ? RED : ((st.p99Ns >= 1e4) ? YELLOW : RESET);
    std::string maxCol = (st.maxNs >= 1e6) ? RED : ((st.maxNs >= 1e5) ? YELLOW : RESET);

    std::ostringstream rssOss;
    if (std::abs(deltaMB) < 0.05) rssOss << "0.0MB";
    else rssOss << std::fixed << std::setprecision(1) << (deltaMB > 0 ? "+" : "") << deltaMB << "MB";
    std::string rssStr = rssOss.str();
    std::string rssCol = (deltaMB >= 50.0) ? YELLOW : DIM;

    std::cout << DIM << "│ " << RESET
              << std::left  << std::setw(28) << name << DIM << " │ " << RESET
              << GREEN << BOLD << std::right << std::setw(10) << fmtOps(opsPerSec) << RESET << DIM << " │ " << RESET
              << std::right << std::setw(8) << fmtNs(st.avgNs) << DIM << " │ " << RESET
              << std::right << std::setw(8) << fmtNs(st.p50Ns) << DIM << " │ " << RESET
              << p99Col << std::right << std::setw(8) << fmtNs(st.p99Ns) << RESET << DIM << " │ " << RESET
              << maxCol << std::right << std::setw(9) << fmtNs(st.maxNs) << RESET << DIM << " │ " << RESET
              << rssCol << std::right << std::setw(8) << rssStr << RESET << DIM << " │\n" << RESET;
}

// Pure throughput run (no per-op clock overhead) for capacity scaling
// writePct: 0 = 100% GET, 20 = 80R/20W, 100 = 100% SET
double runThroughput(RedisDatabase& db,
                     const std::vector<std::string>& keys,
                     const std::vector<std::string>& vals,
                     int numThreads,
                     size_t totalOps,
                     int writePct) {
    size_t opsPerThread = totalOps / static_cast<size_t>(numThreads);
    size_t keyCount = keys.size();
    size_t valCount = vals.size();

    StartGate gate(numThreads);
    std::vector<std::thread> threads;
    threads.reserve(numThreads);
    std::vector<uint64_t> checksums(numThreads, 0);

    for (int t = 0; t < numThreads; ++t) {
        threads.emplace_back([&, t]() {
            uint64_t rng = 0x9e3779b97f4a7c15ULL ^ (static_cast<uint64_t>(t + 1) * 0xbf58476d1ce4e5b9ULL);
            std::string out;
            uint64_t sum = 0;
            gate.workerWait();

            for (size_t i = 0; i < opsPerThread; ++i) {
                uint64_t r = fastRand(rng);
                const std::string& k = keys[r % keyCount];
                if (writePct == 100 || (writePct > 0 && static_cast<int>(r % 100) < writePct)) {
                    db.set(k, vals[i % valCount]);
                } else {
                    db.get(k, out);
                    sum += out.size();
                }
            }
            checksums[t] = sum;
        });
    }

    gate.waitAllReady();
    auto s = Clock::now();
    gate.release();
    for (auto& th : threads) th.join();
    double ms = std::chrono::duration<double, std::milli>(Clock::now() - s).count();

    uint64_t totalSum = 0;
    for (uint64_t c : checksums) totalSum += c;
    g_sink += totalSum;
    return ((static_cast<double>(opsPerThread * numThreads) / ms) * 1000.0);
}

// Mixed probe measuring real throughput + sampled p50/p99/max latency
// sampleMask: 0 = time every op, 15 = 1-in-16, 31 = 1-in-32
LatencyStats runProbe(RedisDatabase& db,
                      const std::vector<std::string>& keys,
                      const std::vector<std::string>& vals,
                      int numThreads,
                      size_t totalOps,
                      int writePct,
                      size_t activeKeyLimit,
                      uint64_t sampleMask,
                      double& outOpsPerSec) {
    size_t opsPerThread = totalOps / static_cast<size_t>(numThreads);
    size_t keyMod = std::min(activeKeyLimit, keys.size());
    size_t valCount = vals.size();

    StartGate gate(numThreads);
    std::vector<std::vector<double>> perThreadSamples(numThreads);
    std::vector<uint64_t> checksums(numThreads, 0);
    std::vector<std::thread> threads;
    threads.reserve(numThreads);

    size_t expectedSamples = opsPerThread / (sampleMask + 1) + 4;
    for (int t = 0; t < numThreads; ++t) perThreadSamples[t].reserve(expectedSamples);

    for (int t = 0; t < numThreads; ++t) {
        threads.emplace_back([&, t]() {
            uint64_t rng = 0x9e3779b97f4a7c15ULL ^ (static_cast<uint64_t>(t + 1) * 0x517cc1b727220a95ULL);
            std::string out;
            uint64_t sum = 0;
            auto& samples = perThreadSamples[t];
            gate.workerWait();

            for (size_t i = 0; i < opsPerThread; ++i) {
                uint64_t r = fastRand(rng);
                const std::string& k = keys[r % keyMod];
                bool isWrite = (writePct == 100) || (writePct > 0 && static_cast<int>(r % 100) < writePct);

                if ((i & sampleMask) == 0) {
                    auto t0 = Clock::now();
                    if (isWrite) db.set(k, vals[i % valCount]);
                    else { db.get(k, out); sum += out.size(); }
                    auto t1 = Clock::now();
                    samples.push_back(std::chrono::duration<double, std::nano>(t1 - t0).count());
                } else {
                    if (isWrite) db.set(k, vals[i % valCount]);
                    else { db.get(k, out); sum += out.size(); }
                }
            }
            checksums[t] = sum;
        });
    }

    gate.waitAllReady();
    auto s = Clock::now();
    gate.release();
    for (auto& th : threads) th.join();
    double ms = std::chrono::duration<double, std::milli>(Clock::now() - s).count();

    uint64_t totalSum = 0;
    for (uint64_t c : checksums) totalSum += c;
    g_sink += totalSum;

    size_t actualOps = opsPerThread * static_cast<size_t>(numThreads);
    outOpsPerSec = (static_cast<double>(actualOps) / ms) * 1000.0;

    std::vector<double> merged;
    merged.reserve(expectedSamples * static_cast<size_t>(numThreads));
    for (const auto& v : perThreadSamples) merged.insert(merged.end(), v.begin(), v.end());
    return computeStats(merged, ms, actualOps);
}

void printScalingSection(const std::string& title,
                         RedisDatabase& db,
                         const std::vector<std::string>& keys,
                         const std::vector<std::string>& vals,
                         int writePct,
                         size_t totalOps) {
    int threadCounts[] = {1, 2, 4, 8, 16, 32};
    double results[6] = {};
    double peak = 1.0;

    for (int i = 0; i < 6; ++i) {
        results[i] = runThroughput(db, keys, vals, threadCounts[i], totalOps, writePct);
        if (results[i] > peak) peak = results[i];
    }

    std::cout << BOLD << CYAN << "  " << title << RESET << "\n";
    for (int i = 0; i < 6; ++i) {
        int barLen = std::min(36, std::max(1, static_cast<int>((results[i] / peak) * 36.0)));
        bool isPeak = (results[i] >= peak * 0.999);
        std::cout << "  " << std::setw(2) << threadCounts[i]
                  << (threadCounts[i] == 1 ? " thread  " : " threads ")
                  << (isPeak ? YELLOW : GREEN);
        for (int b = 0; b < barLen; ++b) std::cout << "█";
        std::cout << DIM;
        for (int b = barLen; b < 36; ++b) std::cout << "░";
        std::cout << RESET << " " << BOLD << std::setw(9) << fmtOps(results[i]) << RESET
                  << (isPeak ? (YELLOW + "  ◀ peak" + RESET) : "") << "\n";
    }
    std::cout << "\n";
}

int main() {
    auto& db = RedisDatabase::getInstance();
    unsigned hwThreads = std::thread::hardware_concurrency();
    double baseRSS = getCurrentRSSMB();

    std::cout << "\n" << BOLD << CYAN
              << "  C++ Redis Engine — Capacity & Real-World Bottleneck Suite\n" << RESET
              << DIM << "  Hardware threads: " << hwThreads
              << "  |  Shards: 32  |  Baseline RSS: " << std::fixed << std::setprecision(1) << baseRSS << " MB\n"
              << "  Keys/values pre-allocated outside timed loops; barrier-synced thread starts.\n\n" << RESET;

    // Pre-generate datasets once (outside all timed regions)
    auto keys10K   = buildKeys(10000, "k_");
    auto keys100K  = buildKeys(100000, "m_");
    auto keys200K  = buildKeys(200000, "t_");
    auto keys500K  = buildKeys(500000, "b_");
    auto keys200R  = buildKeys(200, "r_");
    auto keysList  = buildKeys(32, "l_");
    auto vals16B   = buildVals(128, 16);
    auto vals1KB   = buildVals(64, 1024);

    // ─── SECTION 1: TRUE SCALING & OVERSUBSCRIPTION (1 -> 32 threads) ───
    db.flushAll();
    for (size_t i = 0; i < keys10K.size(); ++i) db.set(keys10K[i], vals16B[i % vals16B.size()]);
    // Quick warmup pass
    runThroughput(db, keys10K, vals16B, 4, 200000, 20);

    const size_t kScaleOps = 1280000; // divisible by 1,2,4,8,16,32
    printScalingSection("Scaling: 100% GET (tests mutex reader blocking)", db, keys10K, vals16B, 0, kScaleOps);
    printScalingSection("Scaling: 80% GET / 20% SET (mixed steady-state)", db, keys10K, vals16B, 20, kScaleOps);
    printScalingSection("Scaling: 100% SET (tests write lock contention)", db, keys10K, vals16B, 100, kScaleOps);

    // ─── SECTION 2: REAL-WORLD BOTTLENECK PROBES ───
    std::cout << BOLD << CYAN << "  Real-World Bottleneck Probes (tail latency + live RSS delta)\n" << RESET;
    printSep("┌", "┬", "┐");
    std::cout << DIM << "│ " << RESET << BOLD << std::left  << std::setw(28) << "Probe"
              << DIM << " │ " << RESET << BOLD << std::right << std::setw(10) << "Throughput"
              << DIM << " │ " << RESET << BOLD << std::right << std::setw(8)  << "Avg"
              << DIM << " │ " << RESET << BOLD << std::right << std::setw(8)  << "p50"
              << DIM << " │ " << RESET << BOLD << std::right << std::setw(8)  << "p99"
              << DIM << " │ " << RESET << BOLD << std::right << std::setw(9)  << "Max"
              << DIM << " │ " << RESET << BOLD << std::right << std::setw(8)  << "dRSS"
              << DIM << " │\n" << RESET;
    printSep("├", "┼", "┤");

    // 1. Uniform 10K (cache-resident baseline)
    {
        double ops = 0;
        auto st = runProbe(db, keys10K, vals16B, 8, 800000, 20, 10000, 31, ops);
        printRow("Uniform 10K (16B, 8T)", ops, st, 0.0);
    }

    // 2. Mild hot-key skew (10 keys, 8 threads)
    {
        double ops = 0;
        auto st = runProbe(db, keys10K, vals16B, 8, 800000, 20, 10, 31, ops);
        printRow("Hot-Key 10 keys (8T)", ops, st, 0.0);
    }

    // 3. Extreme viral hot key (ALL 8 threads hammering 1 shard mutex!)
    {
        double ops = 0;
        auto st = runProbe(db, keys10K, vals16B, 8, 800000, 20, 1, 31, ops);
        printRow("Viral 1 Hot Key (8T, 1 shd)", ops, st, 0.0);
    }

    // 4. Cache-busting 500K keys (16B values — tests DRAM pointer chasing & RAM overhead)
    double rss500KDelta = 0.0;
    {
        db.flushAll();
        double r0 = getCurrentRSSMB();
        for (size_t i = 0; i < keys500K.size(); ++i) db.set(keys500K[i], vals16B[i % vals16B.size()]);
        rss500KDelta = getCurrentRSSMB() - r0;

        double ops = 0;
        auto st = runProbe(db, keys500K, vals16B, 8, 800000, 20, 500000, 31, ops);
        printRow("Cache-Bust 500K (16B, 8T)", ops, st, rss500KDelta);
    }

    // 5. Large payloads (100K × 1KB values — tests malloc + memcpy + memory bandwidth)
    double rss1KBDelta = 0.0;
    {
        db.flushAll();
        double r0 = getCurrentRSSMB();
        for (size_t i = 0; i < keys100K.size(); ++i) db.set(keys100K[i], vals1KB[i % vals1KB.size()]);
        rss1KBDelta = getCurrentRSSMB() - r0;

        double ops = 0;
        auto st = runProbe(db, keys100K, vals1KB, 8, 400000, 20, 100000, 31, ops);
        printRow("Large 100K (1KB val, 8T)", ops, st, rss1KBDelta);
    }

    // 6. Dynamic insert flood 1T (times EVERY op to catch unordered_map rehash spikes)
    {
        db.flushAll();
        double r0 = getCurrentRSSMB();
        std::vector<double> samples;
        samples.reserve(keys500K.size());
        auto s = Clock::now();
        for (size_t i = 0; i < keys500K.size(); ++i) {
            auto t0 = Clock::now();
            db.set(keys500K[i], vals16B[i % vals16B.size()]);
            auto t1 = Clock::now();
            samples.push_back(std::chrono::duration<double, std::nano>(t1 - t0).count());
        }
        double ms = std::chrono::duration<double, std::milli>(Clock::now() - s).count();
        double drss = getCurrentRSSMB() - r0;
        double ops = (static_cast<double>(keys500K.size()) / ms) * 1000.0;
        auto st = computeStats(samples, ms, keys500K.size());
        printRow("Insert Flood 500K (1T rehash)", ops, st, drss);
    }

    // 7. Dynamic insert flood 4T (concurrent heap allocator + bucket rehashing)
    {
        db.flushAll();
        double r0 = getCurrentRSSMB();
        const int nT = 4;
        const size_t perT = keys500K.size() / nT;
        StartGate gate(nT);
        std::vector<std::vector<double>> perThreadSamples(nT);
        std::vector<std::thread> threads;

        for (int t = 0; t < nT; ++t) {
            perThreadSamples[t].reserve(perT / 8 + 4);
            threads.emplace_back([&, t]() {
                size_t base = static_cast<size_t>(t) * perT;
                auto& samples = perThreadSamples[t];
                gate.workerWait();
                for (size_t i = 0; i < perT; ++i) {
                    const std::string& k = keys500K[base + i];
                    const std::string& v = vals16B[i % vals16B.size()];
                    if ((i & 7) == 0) {
                        auto t0 = Clock::now();
                        db.set(k, v);
                        auto t1 = Clock::now();
                        samples.push_back(std::chrono::duration<double, std::nano>(t1 - t0).count());
                    } else {
                        db.set(k, v);
                    }
                }
            });
        }
        gate.waitAllReady();
        auto s = Clock::now();
        gate.release();
        for (auto& th : threads) th.join();
        double ms = std::chrono::duration<double, std::milli>(Clock::now() - s).count();
        double drss = getCurrentRSSMB() - r0;

        std::vector<double> merged;
        for (const auto& v : perThreadSamples) merged.insert(merged.end(), v.begin(), v.end());
        double ops = (static_cast<double>(perT * nT) / ms) * 1000.0;
        auto st = computeStats(merged, ms, perT * nT);
        printRow("Insert Flood 500K (4T alloc)", ops, st, drss);
    }

    // 8. Cross-shard RENAME storm (8T hammering std::scoped_lock across 200 keys)
    {
        db.flushAll();
        for (size_t i = 0; i < keys200R.size(); ++i) db.set(keys200R[i], vals16B[i % vals16B.size()]);
        const int nT = 8;
        const size_t perT = 50000;
        StartGate gate(nT);
        std::vector<std::vector<double>> perThreadSamples(nT);
        std::vector<std::thread> threads;

        for (int t = 0; t < nT; ++t) {
            perThreadSamples[t].reserve(perT / 16 + 4);
            threads.emplace_back([&, t]() {
                uint64_t rng = 0x123456789abcdefULL ^ static_cast<uint64_t>(t + 1) * 0x9e3779b9ULL;
                auto& samples = perThreadSamples[t];
                gate.workerWait();
                for (size_t i = 0; i < perT; ++i) {
                    const std::string& a = keys200R[fastRand(rng) % keys200R.size()];
                    const std::string& b = keys200R[fastRand(rng) % keys200R.size()];
                    if ((i & 15) == 0) {
                        auto t0 = Clock::now();
                        db.rename(a, b);
                        auto t1 = Clock::now();
                        samples.push_back(std::chrono::duration<double, std::nano>(t1 - t0).count());
                    } else {
                        db.rename(a, b);
                    }
                }
            });
        }
        gate.waitAllReady();
        auto s = Clock::now();
        gate.release();
        for (auto& th : threads) th.join();
        double ms = std::chrono::duration<double, std::milli>(Clock::now() - s).count();

        std::vector<double> merged;
        for (const auto& v : perThreadSamples) merged.insert(merged.end(), v.begin(), v.end());
        double ops = (static_cast<double>(perT * nT) / ms) * 1000.0;
        auto st = computeStats(merged, ms, perT * nT);
        printRow("RENAME Storm (200 keys, 8T)", ops, st, 0.0);
    }

    // 9a & 9b. LPUSH Hot List (1 key) vs Spread (32 lists)
    auto runLpush = [&](const std::string& label, size_t listCount) {
        db.flushAll();
        const int nT = 4;
        const size_t perT = 50000;
        StartGate gate(nT);
        std::vector<std::vector<double>> perThreadSamples(nT);
        std::vector<std::thread> threads;

        for (int t = 0; t < nT; ++t) {
            perThreadSamples[t].reserve(perT / 16 + 4);
            threads.emplace_back([&, t]() {
                auto& samples = perThreadSamples[t];
                gate.workerWait();
                for (size_t i = 0; i < perT; ++i) {
                    const std::string& k = keysList[(static_cast<size_t>(t) + i) % listCount];
                    const std::string& v = vals16B[i % vals16B.size()];
                    if ((i & 15) == 0) {
                        auto t0 = Clock::now();
                        db.lpush(k, v);
                        auto t1 = Clock::now();
                        samples.push_back(std::chrono::duration<double, std::nano>(t1 - t0).count());
                    } else {
                        db.lpush(k, v);
                    }
                }
            });
        }
        gate.waitAllReady();
        auto s = Clock::now();
        gate.release();
        for (auto& th : threads) th.join();
        double ms = std::chrono::duration<double, std::milli>(Clock::now() - s).count();

        std::vector<double> merged;
        for (const auto& v : perThreadSamples) merged.insert(merged.end(), v.begin(), v.end());
        double ops = (static_cast<double>(perT * nT) / ms) * 1000.0;
        auto st = computeStats(merged, ms, perT * nT);
        printRow(label, ops, st, 0.0);
    };
    runLpush("LPUSH Hot List (1 key, 4T)", 1);
    runLpush("LPUSH Spread (32 lists, 4T)", 32);

    // 10 & 11. Disruptor overlap tests: 200K active TTLs while 1 thread calls purgeExpired() or keys()
    auto runDisruptorTest = [&](const std::string& label, bool callKeys) -> double {
        db.flushAll();
        for (size_t i = 0; i < keys200K.size(); ++i) {
            db.set(keys200K[i], vals16B[i % vals16B.size()]);
            db.expire(keys200K[i], 60);
        }

        std::atomic<bool> stop{false};
        std::atomic<uint64_t> calls{0};
        double disruptorTotalMs = 0.0;

        std::thread disruptor([&]() {
            auto t0 = Clock::now();
            uint64_t localSum = 0;
            do {
                if (callKeys) {
                    auto res = db.keys();
                    localSum += res.size();
                } else {
                    db.purgeExpired();
                }
                calls.fetch_add(1, std::memory_order_relaxed);
            } while (!stop.load(std::memory_order_acquire));
            disruptorTotalMs = std::chrono::duration<double, std::milli>(Clock::now() - t0).count();
            g_sink += localSum;
        });

        double ops = 0;
        auto st = runProbe(db, keys200K, vals16B, 7, 700000, 20, 200000, 15, ops);
        stop.store(true, std::memory_order_release);
        disruptor.join();

        printRow(label, ops, st, 0.0);
        return (calls.load() > 0) ? (disruptorTotalMs / static_cast<double>(calls.load())) : 0.0;
    };

    double purgeMs = runDisruptorTest("200K TTL + purgeExpired()", false);
    double keysMs  = runDisruptorTest("200K TTL + keys() storm", true);
    printSep("└", "┴", "┘");

    // ─── SECTION 3: MEMORY & DISRUPTOR SUMMARY ───
    double endRSS = getCurrentRSSMB();
    std::cout << "\n" << BOLD << CYAN << "  Memory & Maintenance Overhead\n" << RESET;
    std::cout << "  • 500K keys (16B val) RAM delta : " << BOLD << std::fixed << std::setprecision(1)
              << rss500KDelta << " MB" << RESET
              << DIM << "  (~" << std::setprecision(0)
              << (rss500KDelta > 0 ? (rss500KDelta * 1024.0 * 1024.0) / 500000.0 : 0.0)
              << " bytes/key incl. map + heap overhead)\n" << RESET;
    std::cout << "  • 100K keys (1KB val) RAM delta : " << BOLD << std::fixed << std::setprecision(1)
              << rss1KBDelta << " MB" << RESET
              << DIM << "  (raw payload = 97.7 MB)\n" << RESET;
    std::cout << "  • Avg purgeExpired() (200K TTL) : " << BOLD << std::setprecision(2) << purgeMs << " ms/call\n" << RESET;
    std::cout << "  • Avg keys() scan    (200K TTL) : " << BOLD << std::setprecision(2) << keysMs  << " ms/call\n" << RESET;
    std::cout << "  • Process RSS at exit           : " << BOLD << std::setprecision(1) << endRSS  << " MB" << RESET
              << DIM << "  (no LRU/maxmemory eviction yet)\n\n" << RESET;

    return 0;
}