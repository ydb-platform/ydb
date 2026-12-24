#include <util/system/platform.h>

#include <iostream>
#include <string_view>

#ifdef _linux_
#include <ydb/library/actors/core/actor.h>
#include <ydb/library/actors/core/actorsystem.h>
#include <ydb/library/actors/core/events.h>
#include <ydb/library/actors/core/scheduler_basic.h>

#include <util/generic/scope.h>
#include <util/generic/yexception.h>
#include <util/system/event.h>

#include <atomic>
#include <cerrno>
#include <chrono>
#include <thread>

#include <sched.h>
#include <sys/syscall.h>
#include <unistd.h>
#endif

namespace {

constexpr char Usage[] = "Usage: united_jail [--mode all|off|isolate|reserve] [--order both|before|after]\n"
                         "       united_jail --help\n"
                         "Defaults: --mode all --order both. Exit: 0 pass/help, 1 fail, 2 usage, 77 skip.\n";

struct TOptions {
    std::string_view Mode;
    std::string_view Order;

    bool Parse(int argc, char** argv) {
        for (int i = 1; i < argc; i += 2) {
            if (i + 1 == argc) {
                return false;
            }
            std::string_view key = argv[i];
            std::string_view value = argv[i + 1];
            if (key == "--mode" && Mode.empty() &&
                    (value == "all" || value == "off" || value == "isolate" || value == "reserve")) {
                Mode = value;
            } else if (key == "--order" && Order.empty() &&
                    (value == "both" || value == "before" || value == "after")) {
                Order = value;
            } else {
                return false;
            }
        }
        if (Mode.empty()) {
            Mode = "all";
        }
        if (Order.empty()) {
            Order = "both";
        }
        return true;
    }
};

#ifdef _linux_
using namespace NActors;
using namespace std::chrono_literals;
using TClock = std::chrono::steady_clock;

constexpr std::chrono::milliseconds Threshold = 250ms;
constexpr TDuration WaitLimit = TDuration::Seconds(5);

struct TSample {
    TClock::time_point At;
    pid_t Tid = 0;
    cpu_set_t Mask{};
    int Error = 0;

    // Do not throw from a Receive. Report syscall failures on the driver thread.
    void Take(pid_t tid = 0) {
        Tid = tid ? tid : static_cast<pid_t>(syscall(SYS_gettid));
        CPU_ZERO(&Mask);
        Error = sched_getaffinity(Tid, sizeof(Mask), &Mask) == 0 ? 0 : errno;
        At = TClock::now();
    }

    void CheckRead() const {
        Y_ENSURE(!Error, "sched_getaffinity tid=" << Tid << " errno=" << Error);
    }

    void Show(TClock::time_point start, const char* stage) const {
        CheckRead();
        std::cout << "  elapsed_ms=" << std::chrono::duration_cast<std::chrono::milliseconds>(At - start).count()
                  << ' ' << stage << " tid=" << Tid << " mask={";
        const char* separator = "";
        for (int cpu = 0; cpu < CPU_SETSIZE; ++cpu) {
            if (CPU_ISSET(cpu, &Mask)) {
                std::cout << separator << cpu;
                separator = ",";
            }
        }
        std::cout << "}" << std::endl;
    }
};

struct TGate {
    TManualEvent Entered;
    TManualEvent Resume;
    TManualEvent Leaving;
    std::atomic<ui32> Calls = 0;
    TSample Entry;
    TSample OrdinaryAtEntry;
    TSample Exit;
    bool TimedOut = false;

    void WaitEntered(TClock::time_point start, const char* stage) {
        Y_ENSURE(Entered.WaitT(WaitLimit), "timeout waiting for " << stage);
        Entry.Show(start, stage);
    }
};

class TProbe final : public TActor<TProbe> {
    TGate& Gate;
    const TGate* Ordinary;

public:
    explicit TProbe(TGate& gate, const TGate* ordinary = nullptr)
        : TActor(&TThis::ReceivePing)
        , Gate(gate)
        , Ordinary(ordinary)
    {}

    STATEFN(ReceivePing) {
        Y_UNUSED(ev);
        if (Gate.Calls.fetch_add(1) != 0) {
            return;
        }
        Gate.Entry.Take();
        if (Ordinary) {
            Gate.OrdinaryAtEntry.Take(Ordinary->Entry.Tid);
        }
        Gate.Entered.Signal();
        Gate.TimedOut = !Gate.Resume.WaitT(TDuration::Seconds(30));
        Gate.Exit.Take();
        Gate.Leaving.Signal();
    }
};

struct TMasks {
    cpu_set_t Baseline{};
    cpu_set_t Jail{};
    int First = -1;
    int Second = -1;

    bool Select(const cpu_set_t& allowed) {
        for (int cpu = 0; cpu < CPU_SETSIZE; ++cpu) {
            if (!CPU_ISSET(cpu, &allowed)) {
                continue;
            }
            CPU_SET(cpu, &Baseline);
            if (First == -1) {
                First = cpu;
                CPU_SET(cpu, &Jail);
            } else {
                Second = cpu;
                return true;
            }
        }
        return false;
    }
};

THolder<TActorSystemSetup> MakeSetup(std::string_view mode, const TMasks& masks) {
    THolder<TActorSystemSetup> setup = MakeHolder<TActorSystemSetup>();
    setup->NodeId = 1;
    setup->Scheduler = CreateSchedulerThread(TSchedulerConfig());
    setup->CpuManager.Basic.push_back(TBasicExecutorPoolConfig{
        .PoolId = 0,
        .PoolName = "Manual",
        .Threads = 1,
        .MaxThreadCount = 1,
        .DefaultThreadCount = 1,
        .HasSharedThread = true,
        .AllThreadsAreShared = true,
        .EnableWaker = true,
    });
    TSharedExecutorPoolConfig& shared = setup->CpuManager.Shared;
    shared.United = true;
    shared.Affinity.Set(masks.First);
    shared.Affinity.Set(masks.Second);
    if (mode != "off") {
        TUnitedExecutorJailConfig& jail = shared.Jail.emplace();
        jail.ReceiveTimeout = TDuration::MilliSeconds(Threshold.count());
        jail.ScanPeriod = TDuration::MilliSeconds(5);
        jail.Affinity.Set(masks.First);
        if (mode == "reserve") {
            jail.ReserveThreads = 1;
            jail.CompensationPools.push_back(0);
        }
    }
    return setup;
}

void SetCurrentMask(const cpu_set_t& mask) {
    Y_ENSURE(sched_setaffinity(0, sizeof(mask), &mask) == 0, "sched_setaffinity errno=" << errno);
    TSample actual;
    actual.Take();
    actual.CheckRead();
    Y_ENSURE(CPU_EQUAL(&actual.Mask, &mask), "driver affinity mismatch");
}

void Start(TActorSystem& system, const cpu_set_t& baseline) {
    // Shared workers inherit the launching thread's mask, not Shared.Affinity().
    TSample original;
    original.Take();
    original.CheckRead();
    try {
        SetCurrentMask(baseline);
        system.Start();
    } catch (...) {
        SetCurrentMask(original.Mask);
        throw;
    }
    SetCurrentMask(original.Mask);
}

void SendPing(TActorSystem& system, TActorId id) {
    Y_ENSURE(id && system.Send(id, NActors::NewEvent<TEvents::TEvPing>()), "cannot send ping");
}

void RunCase(std::string_view mode, std::string_view order, const TMasks& masks) {
    bool enabled = mode != "off";
    bool reserve = mode == "reserve";
    TClock::time_point start = TClock::now();
    THolder<TActorSystemSetup> setup = MakeSetup(mode, masks);
    TGate ordinary, probe, next;
    TActorSystem system(setup);
    // Release every barrier before ~TActorSystem calls Stop on exceptional paths.
    Y_DEFER {
        ordinary.Resume.Signal();
        probe.Resume.Signal();
        next.Resume.Signal();
    };
    Start(system, masks.Baseline);
    TActorId longId = system.Register(new TProbe(ordinary));
    TActorId probeId = system.Register(new TProbe(probe, reserve ? &ordinary : nullptr));
    TActorId nextId;
    if (reserve) {
        nextId = system.Register(new TProbe(next));
        next.Resume.Signal();
    } else {
        probe.Resume.Signal();
    }
    SendPing(system, longId);
    ordinary.WaitEntered(start, "long.enter");
    Y_ENSURE(CPU_EQUAL(&ordinary.Entry.Mask, &masks.Baseline), "wrong initial worker mask");
    pid_t tid = ordinary.Entry.Tid;
    TClock::time_point threshold = ordinary.Entry.At + Threshold;
    const cpu_set_t& expected = enabled ? masks.Jail : masks.Baseline;
    TSample sampling;
    if (order == "before") {
        SendPing(system, probeId);
        sampling.Take(tid);
        sampling.Show(start, "ordinary.after_send");
        Y_ENSURE(CPU_EQUAL(&sampling.Mask, &masks.Baseline) && (enabled || sampling.At < threshold),
            "missed the before window");
    }

    // Observe the actual OS mask, not a notification from the controller.
    TClock::time_point deadline = TClock::now() + 5s;
    for (;;) {
        sampling.Take(tid);
        sampling.CheckRead();
        if (enabled && CPU_EQUAL(&sampling.Mask, &masks.Jail)) {
            break;
        }
        Y_ENSURE(CPU_EQUAL(&sampling.Mask, &masks.Baseline), "unexpected ordinary mask");
        if (!enabled && sampling.At >= threshold) {
            break;
        }
        Y_ENSURE(sampling.At < deadline, "timeout waiting for jail mask");
        std::this_thread::sleep_for(1ms);
    }
    sampling.Show(start, enabled ? "ordinary.jailed" : "ordinary.threshold");
    if (order == "after") {
        SendPing(system, probeId);
        sampling.Take(tid);
        sampling.Show(start, "ordinary.after_send");
        Y_ENSURE(CPU_EQUAL(&sampling.Mask, &expected), "worker mask changed during send");
    }
    if (reserve) {
        probe.WaitEntered(start, "probe.enter");
        probe.OrdinaryAtEntry.Show(start, "ordinary.at_probe");
        Y_ENSURE(probe.Entry.Tid != tid && CPU_EQUAL(&probe.Entry.Mask, &masks.Baseline), "wrong reserve TID/mask");
        Y_ENSURE(CPU_EQUAL(&probe.OrdinaryAtEntry.Mask, &masks.Jail), "probe ran without isolation");
        // Keep the reserve inside this mailbox until the ordinary worker runs again.
        SendPing(system, nextId);
    } else {
        Y_ENSURE(!probe.Entered.WaitT(TDuration::MilliSeconds(250)), "probe ran while ordinary worker was held");
    }
    ordinary.Resume.Signal();
    Y_ENSURE(ordinary.Leaving.WaitT(WaitLimit), "long Receive did not finish");
    ordinary.Exit.Show(start, "long.exit");
    Y_ENSURE(CPU_EQUAL(&ordinary.Exit.Mask, &expected), "wrong mask before leaving long Receive");
    TGate& follow = reserve ? next : probe;
    follow.WaitEntered(start, reserve ? "next.enter" : "probe.enter");
    Y_ENSURE(follow.Entry.At >= ordinary.Exit.At && follow.Entry.Tid == tid &&
        CPU_EQUAL(&follow.Entry.Mask, &masks.Baseline), "ordinary TID/mask not restored");
    probe.Resume.Signal();
    Y_ENSURE(probe.Leaving.WaitT(WaitLimit), "probe did not finish");
    system.Stop();
    Y_ENSURE(!ordinary.TimedOut && !probe.TimedOut && !next.TimedOut, "Receive barrier timed out");
    Y_ENSURE(ordinary.Calls == 1 && probe.Calls == 1 && next.Calls == (reserve ? 1u : 0u), "wrong delivery count");
}
#endif

} // namespace

int main(int argc, char** argv) {
    if (argc == 2 && std::string_view(argv[1]) == "--help") {
        std::cout << Usage;
        return 0;
    }
    TOptions options;
    if (!options.Parse(argc, argv)) {
        std::cerr << "FAIL invalid arguments\n" << Usage;
        return 2;
    }
#ifdef _linux_
    try {
        TSample allowed;
        allowed.Take();
        allowed.Show(allowed.At, "driver");
        TMasks masks;
        if (!masks.Select(allowed.Mask)) {
            std::cout << "SKIP need at least two available CPUs\n";
            return 77;
        }
        for (std::string_view mode : {"off", "isolate", "reserve"}) {
            for (std::string_view order : {"before", "after"}) {
                if ((options.Mode == "all" || options.Mode == mode) && (options.Order == "both" || options.Order == order)) {
                    std::cout << "mode=" << mode << " order=" << order << std::endl;
                    RunCase(mode, order, masks);
                    std::cout << "PASS mode=" << mode << " order=" << order << std::endl;
                }
            }
        }
        return 0;
    } catch (...) {
        std::cerr << "FAIL " << CurrentExceptionMessage().c_str() << std::endl;
        return 1;
    }
#else
    std::cout << "SKIP Linux required\n";
    return 77;
#endif
}
