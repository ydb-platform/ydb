#include "actor.h"
#include "actorsystem.h"
#include "debug.h"
#include "events.h"
#include "executor_pool_basic.h"
#include "executor_pool_jail.h"
#include "executor_pool_shared.h"
#include "harmonizer/harmonizer.h"
#include "hfunc.h"
#include "scheduler_basic.h"
#include "thread_context.h"

#include <ydb/library/actors/util/should_continue.h>

#include <library/cpp/testing/unittest/registar.h>

#include <util/generic/scope.h>
#include <util/system/event.h>
#include <util/system/thread.h>

#include <array>
#include <atomic>
#include <chrono>
#include <thread>

#ifdef _linux_
#include <mutex>
#include <sys/syscall.h>
#include <unistd.h>
#endif

using namespace NActors;


namespace {


constexpr EDebugLevel TestLogLevel = EDebugLevel::None;


#define TEST_LOG(...) ACTORLIB_DEBUG(TestLogLevel, __VA_ARGS__)


struct TOverriddenThreadContext {
    std::optional<bool> IsNeededToWaitNextActivation;
};

class TThreadContextGuard {
private:
    TThreadContext* OriginalContext;
    std::optional<TOverriddenThreadContext> PreviousChangedContext;

public:
    TThreadContextGuard(TThreadContext* newContext, std::optional<TOverriddenThreadContext> overridenContext = std::nullopt)
        : OriginalContext(TlsThreadContext)
    {
        TlsThreadContext = newContext;
        if (overridenContext) {
            PreviousChangedContext = OverrideContext(newContext, overridenContext.value());
        }
    }

    TOverriddenThreadContext OverrideContext(TThreadContext *context, TOverriddenThreadContext overridenContext) {
        TOverriddenThreadContext previousContext;
        if (overridenContext.IsNeededToWaitNextActivation) {
            previousContext.IsNeededToWaitNextActivation = std::exchange(context->ExecutionContext.IsNeededToWaitNextActivation, overridenContext.IsNeededToWaitNextActivation.value());
        }
        return previousContext;
    }

    ~TThreadContextGuard() {
        if (PreviousChangedContext) {
            OverrideContext(TlsThreadContext, PreviousChangedContext.value());
        }
        TlsThreadContext = OriginalContext;
    }
};

struct TWorkerIdentity {
    IExecutorPool* Pool;
    TWorkerId WorkerId;
};

class TThreadContexts {
private:
    using TContextKey = std::pair<IExecutorPool*, TWorkerId>;

    std::map<TContextKey, std::unique_ptr<TThreadContext>> Contexts;
    std::vector<IExecutorPool*> Pools;
    std::map<TContextKey, TExecutionStats> ExecutionStats;
    std::vector<TExecutorThreadStats> ExecutorThreadStats;
    TSharedExecutorPool* SharedPool;

public:
    TThreadContexts(std::vector<IExecutorPool*> pools, TSharedExecutorPool* sharedPool)
        : Pools(pools)
        , SharedPool(sharedPool)
    {
        ExecutorThreadStats.resize(SumThreadCount());
        InitContexts();
    }

private:
    TExecutionStats* MakeExecutionStats(TWorkerIdentity workerIdentity) {
        auto it = ExecutionStats.find(TContextKey(workerIdentity.Pool, workerIdentity.WorkerId));
        if (it == ExecutionStats.end()) {
            ui32 nextIdx = ExecutionStats.size();
            it = ExecutionStats.emplace(TContextKey(workerIdentity.Pool, workerIdentity.WorkerId), TExecutionStats()).first;
            it->second.Stats = &ExecutorThreadStats[nextIdx];
            return &it->second;
        }
        return &it->second;
    }

    ui32 SumThreadCount() {
        ui32 threadCount = 0;
        for (auto pool : Pools) {
            threadCount += pool->GetMaxFullThreadCount();
        }
        if (SharedPool) {
            threadCount += SharedPool->GetThreads();
        }
        return threadCount;
    }

    void InitContexts() {
        for (auto pool : Pools) {
            for (TWorkerId workerId = 0; workerId < pool->GetMaxFullThreadCount(); ++workerId) {
                Contexts[TContextKey(pool, workerId)] = std::make_unique<TThreadContext>(workerId, pool, nullptr);
                Contexts[TContextKey(pool, workerId)]->ExecutionStats = MakeExecutionStats(TWorkerIdentity{pool, workerId});
            }
        }
        if (!SharedPool) {
            return;
        }
        TPoolManager poolManager = SharedPool->GetPoolManager();
        for (auto poolId : poolManager.PriorityOrder) {
            for (TWorkerId workerId = poolManager.PoolThreadRanges[poolId].Begin; workerId < poolManager.PoolThreadRanges[poolId].End; ++workerId) {
                Contexts[TContextKey(SharedPool, workerId)] = std::make_unique<TThreadContext>(workerId, Pools[poolId], SharedPool);
                Contexts[TContextKey(SharedPool, workerId)]->ExecutionStats = MakeExecutionStats(TWorkerIdentity{SharedPool, workerId});
            }
        }
    }

public:
    TThreadContext* GetContext(TWorkerIdentity workerIdentity) {
        auto it = Contexts.find(TContextKey(workerIdentity.Pool, workerIdentity.WorkerId));
        UNIT_ASSERT(it != Contexts.end());
        return it->second.get();
    }
};


class TThreadEmulator {
private:
    TThreadContexts Contexts;

public:
    TThreadEmulator(std::vector<IExecutorPool*> pools, TSharedExecutorPool* sharedPool)
        : Contexts(pools, sharedPool)
    {
    }

    TMailbox* GetReadyActivation(TWorkerIdentity workerIdentity, ui64 revolvingReadCounter, std::optional<TOverriddenThreadContext> overridenContext = std::nullopt) {
        UNIT_ASSERT(workerIdentity.Pool);
        UNIT_ASSERT(workerIdentity.WorkerId < workerIdentity.Pool->GetMaxFullThreadCount());

        TThreadContext* context = GetContext(workerIdentity);
        UNIT_ASSERT(context);

        TThreadContextGuard guard(context, overridenContext);
        if (context->IsShared()) {
            return context->SharedPool()->GetReadyActivation(revolvingReadCounter);
        }
        return context->Pool()->GetReadyActivation(revolvingReadCounter);
    }

    void ScheduleActivation(std::optional<TWorkerIdentity> workerIdentity, IExecutorPool* pool, TMailbox* mailbox, ui64 revolvingWriteCounter, std::optional<TOverriddenThreadContext> overridenContext = std::nullopt) {
        UNIT_ASSERT(pool);
        UNIT_ASSERT(mailbox);

        TThreadContext* context = nullptr;
        if (workerIdentity) {
            context = GetContext(workerIdentity.value());
        }
        UNIT_ASSERT(context);

        TThreadContextGuard guard(context, overridenContext);
        pool->ScheduleActivationEx(mailbox, revolvingWriteCounter);
    }

    TThreadContext* GetContext(TWorkerIdentity workerIdentity) {
        return Contexts.GetContext(workerIdentity);
    }

    IExecutorPool* GetActualPool(TWorkerIdentity workerIdentity) {
        return Contexts.GetContext(workerIdentity)->Pool();
    }
};

void PreparePool(IExecutorPool* pool) {
    NActors::NSchedulerQueue::TReader* scheduleReaders = nullptr;
    ui32 scheduleSz = 0;
    pool->Prepare(nullptr, &scheduleReaders, &scheduleSz);
}

void PreparePools(std::vector<IExecutorPool*> pools) {
    for (auto pool : pools) {
        PreparePool(pool);
    }
}

template <typename TPoolPtr>
void PreparePools(std::vector<TPoolPtr>& pools) {
    for (auto &pool : pools) {
        PreparePool(pool.get());
    }
}

void TieBasicPoolsAndSharedPool(std::initializer_list<TBasicExecutorPool*> pools, TSharedExecutorPool* sharedPool) {
    for (auto pool : pools) {
        pool->SetSharedPool(sharedPool);
        sharedPool->SetBasicPool(pool);
    }
}

void TieBasicPoolsAndSharedPool(const std::vector<std::unique_ptr<TBasicExecutorPool>>& pools, TSharedExecutorPool* sharedPool) {
    for (auto &pool : pools) {
        pool->SetSharedPool(sharedPool);
        sharedPool->SetBasicPool(pool.get());
    }
}

} // namespace



////////////////////////////////////////////////////////////////////////////////

Y_UNIT_TEST_SUITE(ExecutorPoolsTests) {

    Y_UNIT_TEST(JailRegistersLastValidPool) {
        // An empty CPU mask avoids changing the current thread's affinity.
        TExecutorPoolJail jail(2, {});
        jail.AddPool(1, {0});
        jail.Arrest(1, 0);
        UNIT_ASSERT(!jail.ReevaluateJailCpuMask());
        jail.Free(1, 0);
        UNIT_ASSERT(jail.ReevaluateJailCpuMask());
    }

    Y_UNIT_TEST(UnitedPoolSlotLimitIncludesOwnedAndForeignSlots) {
        auto harmonizer = MakeHarmonizer(0);
        auto sharedPool = std::make_unique<TSharedExecutorPool>(TSharedExecutorPoolConfig{
            .United = true,
        }, std::vector<TPoolShortInfo>{
            TPoolShortInfo{
                .PoolId = 0,
                .SharedThreadCount = 4,
                .InPriorityOrder = true,
                .PoolName = "User",
            },
            TPoolShortInfo{
                .PoolId = 1,
                .SharedThreadCount = 4,
                .InPriorityOrder = true,
                .PoolName = "Other",
            },
        });
        harmonizer->SetSharedPool(sharedPool.get());

        TBasicExecutorPool pool(TBasicExecutorPoolConfig{
            .PoolId = 0,
            .PoolName = "User",
            .Threads = 8,
            .MaxThreadCount = 8,
            .DefaultThreadCount = 4,
            .HasSharedThread = true,
            .AllThreadsAreShared = true,
        }, harmonizer.get());
        harmonizer->AddPool(&pool);

        std::vector<i16> ownedThreads;
        std::vector<i16> foreignThreadsAllowed;
        sharedPool->FillOwnedThreads(ownedThreads);
        sharedPool->FillForeignThreadsAllowed(foreignThreadsAllowed);

        UNIT_ASSERT_VALUES_EQUAL(pool.GetFullThreadCount(), 0);
        UNIT_ASSERT_VALUES_EQUAL(pool.GetDefaultThreadCount(), 4);
        UNIT_ASSERT_VALUES_EQUAL(pool.GetMinThreadCount(), 4);
        UNIT_ASSERT_VALUES_EQUAL(pool.GetMaxThreadCount(), 8);
        UNIT_ASSERT_VALUES_EQUAL(ownedThreads[0], 4);
        UNIT_ASSERT_VALUES_EQUAL(foreignThreadsAllowed[0], 4);

        pool.SetSharedCpuQuota(4);
        TExecutorPoolState state;
        pool.GetExecutorPoolState(state);
        UNIT_ASSERT_VALUES_EQUAL(state.CurrentLimit, 4);
        UNIT_ASSERT_VALUES_EQUAL(state.MaxLimit, 8);
        UNIT_ASSERT_VALUES_EQUAL(state.PossibleMaxLimit, 8);
        UNIT_ASSERT_LE(state.CurrentLimit, state.MaxLimit);
        UNIT_ASSERT_LE(state.PossibleMaxLimit, state.MaxLimit);
    }

    Y_UNIT_TEST(JailReturnsUnassignedCpuCount) {
        TExecutorPoolJailConfig config;
        config.JailAffinity.Set(1);
        config.JailAffinity.Set(4);
        TExecutorPoolJail jail(1, config);

        UNIT_ASSERT_VALUES_EQUAL(jail.SetJailCpuMask(0), 0u);
        UNIT_ASSERT_VALUES_EQUAL(jail.SetJailCpuMask(2), 0u);
        UNIT_ASSERT_VALUES_EQUAL(jail.SetJailCpuMask(3), 1u);
    }

    Y_UNIT_TEST(SharedPoolReportsUnitedMode) {
        for (const bool united : {false, true}) {
            TSharedExecutorPoolConfig config;
            config.United = united;

            const TSharedExecutorPool sharedPool(config, {});

            UNIT_ASSERT_VALUES_EQUAL(sharedPool.IsUnited(), united);
        }
    }

    Y_UNIT_TEST(CpuAllocationMaskIncludesAllowedPools) {
        TCpuAllocation allocation{};
        UNIT_ASSERT_VALUES_EQUAL(allocation.GetPoolsMask(), 0ull);

        allocation.AllowedPools = {{1}, {3}, {3}, {MaxPools}};
        UNIT_ASSERT_VALUES_EQUAL(allocation.GetPoolsMask(), (1ull << 1) | (1ull << 3));
    }

    Y_UNIT_TEST(ReceiveActivationForEachRevolvingCounter) {
        std::unique_ptr<IExecutorPool> pool = std::make_unique<TBasicExecutorPool>(TBasicExecutorPoolConfig{
            .Threads = 1
        }, nullptr);
        PreparePool(pool.get());

        TThreadEmulator emulator({pool.get()}, nullptr);

        TMailbox* mailbox = pool->GetMailboxTable()->Allocate();
        TWorkerIdentity workerIdentity{pool.get(), 0};

        for (ui64 readCounter = 0; readCounter < 10; ++readCounter) {
            for (ui64 writeCounter = 0; writeCounter < 10; ++writeCounter) {
                emulator.ScheduleActivation(workerIdentity, pool.get(), mailbox, writeCounter);
                TMailbox* activation = emulator.GetReadyActivation(workerIdentity, readCounter);

                UNIT_ASSERT(activation);
                UNIT_ASSERT_EQUAL(activation->Hint, mailbox->Hint);
                UNIT_ASSERT_EQUAL(activation, mailbox);
            }
        }
    }

    TString ToString(std::vector<ui64> counters) {
        TStringStream ss;
        ss << "[";
        bool first = true;
        for (auto counter : counters) {
            if (!first) {
                ss << ", ";
            }
            ss << counter;
            first = false;
        }
        ss << "]";
        return ss.Str();
    }

    template <typename T>
    TString ToString(const T& value) {
        TStringStream ss;
        ss << value;
        return ss.Str();
    }

    Y_UNIT_TEST(OrderingOfRingQueue) {
        std::unique_ptr<IExecutorPool> pool = std::make_unique<TBasicExecutorPool>(TBasicExecutorPoolConfig{
            .Threads = 1
        }, nullptr);

        PreparePool(pool.get());

        TThreadEmulator emulator({pool.get()}, nullptr);

        std::vector<TMailbox*> mailboxes;
        for (ui32 i = 0; i < 4; ++i) {
            mailboxes.push_back(pool->GetMailboxTable()->Allocate());
        }

        std::vector<ui64> readCounters {0, 1, 2, 3};
        std::vector<ui64> writeCounters {0, 1, 2, 3};
        TWorkerIdentity workerIdentity{pool.get(), 0};

        while (std::next_permutation(readCounters.begin(), readCounters.end())) {
            std::sort(writeCounters.begin(), writeCounters.end());
            while (std::next_permutation(writeCounters.begin(), writeCounters.end())) {
                for (ui64 idx = 0; idx < 4; ++idx) {
                    emulator.ScheduleActivation(workerIdentity, pool.get(), mailboxes[idx], writeCounters[idx]);
                }
                for (ui64 idx = 0; idx < 4; ++idx) {
                    TMailbox* activation = emulator.GetReadyActivation(workerIdentity, readCounters[idx]);
                    UNIT_ASSERT(activation);
                    UNIT_ASSERT_VALUES_EQUAL_C(activation->Hint, mailboxes[idx]->Hint,
                        "idx: " << idx
                        << ", readCounters: " << ToString(readCounters)
                        << ", writeCounters: " << ToString(writeCounters));
                    UNIT_ASSERT_EQUAL_C(activation, mailboxes[idx],
                        "idx: " << idx
                        << ", readCounters: " << ToString(readCounters)
                        << ", writeCounters: " << ToString(writeCounters));
                }
            }
        }
    }

    Y_UNIT_TEST(SharedPoolWith1Thread1Pool) {
        std::unique_ptr<TSharedExecutorPool> sharedPool = std::make_unique<TSharedExecutorPool>(TSharedExecutorPoolConfig{
            .Threads = 1
        }, std::vector<TPoolShortInfo>{
            TPoolShortInfo{
                .PoolId = 0,
                .SharedThreadCount = 1,
                .InPriorityOrder = true,
                .PoolName = "SharedPool",
            }
        });

        std::unique_ptr<TBasicExecutorPool> pool = std::make_unique<TBasicExecutorPool>(TBasicExecutorPoolConfig{
            .Threads = 1,
            .HasSharedThread = true
        }, nullptr);

        TieBasicPoolsAndSharedPool({pool.get()}, sharedPool.get());
        PreparePools({pool.get(), sharedPool.get()});

        TThreadEmulator emulator({pool.get()}, sharedPool.get());
        TWorkerIdentity workerIdentity{sharedPool.get(), 0};

        std::vector<TMailbox*> mailboxes;
        for (ui32 i = 0; i < 4; ++i) {
            mailboxes.push_back(pool->GetMailboxTable()->Allocate());
        }

        for (ui64 i = 0; i < 8; ++i) {
            emulator.ScheduleActivation(workerIdentity, pool.get(), mailboxes[i % 4], i);
        }

        for (ui64 i = 0; i < 8; ++i) {
            TMailbox* activation = emulator.GetReadyActivation(workerIdentity, i);
            UNIT_ASSERT(activation);
            UNIT_ASSERT_VALUES_EQUAL_C(activation->Hint, mailboxes[i % 4]->Hint,
                "i: " << i);
            UNIT_ASSERT_EQUAL_C(activation, mailboxes[i % 4],
                "i: " << i);
        }
    }

    Y_UNIT_TEST(SharedPoolWithMultiplePools) {
        std::unique_ptr<TSharedExecutorPool> sharedPool = std::make_unique<TSharedExecutorPool>(TSharedExecutorPoolConfig{
            .Threads = 3,
            .United = false,
        }, std::vector<TPoolShortInfo>{
            TPoolShortInfo{
                .PoolId = 0,
                .SharedThreadCount = 1,
                .ForeignSlots = 3,
                .InPriorityOrder = true,
                .PoolName = "Pool0",
            },
            TPoolShortInfo{
                .PoolId = 1,
                .SharedThreadCount = 1,
                .ForeignSlots = 3,
                .InPriorityOrder = true,
                .PoolName = "Pool1",
            },
            TPoolShortInfo{
                .PoolId = 2,
                .SharedThreadCount = 1,
                .ForeignSlots = 3,
                .InPriorityOrder = true,
                .PoolName = "Pool2",
            }
        });
        UNIT_ASSERT(!sharedPool->IsUnited());

        std::vector<std::unique_ptr<TBasicExecutorPool>> pools;
        for (ui32 i = 0; i < 3; ++i) {
            pools.push_back(std::make_unique<TBasicExecutorPool>(TBasicExecutorPoolConfig{
                .PoolId = i,
                .PoolName = "Pool" + ToString(i),
                .Threads = 1,
                .HasSharedThread = true
            }, nullptr));
        }

        TieBasicPoolsAndSharedPool(pools, sharedPool.get());
        PreparePools(pools);
        PreparePool(sharedPool.get());

        std::vector<IExecutorPool*> poolsForEmulator = {pools[0].get(), pools[1].get(), pools[2].get()};
        TThreadEmulator emulator(poolsForEmulator, sharedPool.get());

        std::vector<TWorkerIdentity> workers {
            {sharedPool.get(), 0},
            {sharedPool.get(), 1},
            {sharedPool.get(), 2},
        };

        TEST_LOG("Allocate mailboxes");
        std::vector<TMailbox*> mailboxes(3);
        for (auto identity : workers) {
            IExecutorPool* pool = emulator.GetActualPool(identity);
            mailboxes[pool->PoolId] = pool->GetMailboxTable()->Allocate();
        }
        UNIT_ASSERT(std::all_of(mailboxes.begin(), mailboxes.end(), [](TMailbox* mailbox) { return mailbox != nullptr; }));

        auto scheduleActivation = [&](TWorkerIdentity workerIdentity, IExecutorPool* pool) {
            TEST_LOG("Schedule activation ", mailboxes[pool->PoolId]->Hint, " for pool ", pool->PoolId, " (", pool->GetName(), ") with worker [", workerIdentity.Pool->GetName(), ", ", workerIdentity.WorkerId, "]");
            emulator.ScheduleActivation(workerIdentity, pool, mailboxes[pool->PoolId], 0);
        };

        auto initialScheduleActivations = [&]() {
            for (ui32 i = 0; i < 3; ++i) {
                scheduleActivation(workers[i], pools[i].get());
            }
        };

        auto getReadyActivation = [&](TWorkerIdentity workerIdentity) {
            TEST_LOG("Get ready activation for pool ", workerIdentity.Pool->GetName(), " with worker [", workerIdentity.Pool->GetName(), ", ", workerIdentity.WorkerId, "]");
            return emulator.GetReadyActivation(workerIdentity, 0);
        };

        TEST_LOG("Check order of pools for high priority pool worker");
        initialScheduleActivations();
        UNIT_ASSERT_EQUAL(getReadyActivation(workers[0]), mailboxes[0]);
        scheduleActivation(workers[0], pools[0].get());
        UNIT_ASSERT_EQUAL(getReadyActivation(workers[0]), mailboxes[0]);
        UNIT_ASSERT_EQUAL(getReadyActivation(workers[0]), mailboxes[1]);
        scheduleActivation(workers[0], pools[0].get());
        UNIT_ASSERT_EQUAL(getReadyActivation(workers[0]), mailboxes[0]);
        UNIT_ASSERT_EQUAL(getReadyActivation(workers[0]), mailboxes[2]);

        TEST_LOG("Check order of pools for mid priority pool worker");
        initialScheduleActivations();
        UNIT_ASSERT_EQUAL(getReadyActivation(workers[1]), mailboxes[1]);
        scheduleActivation(workers[1], pools[1].get());
        UNIT_ASSERT_EQUAL(getReadyActivation(workers[1]), mailboxes[1]);
        UNIT_ASSERT_EQUAL(getReadyActivation(workers[1]), mailboxes[0]);
        scheduleActivation(workers[1], pools[1].get());
        UNIT_ASSERT_EQUAL(getReadyActivation(workers[1]), mailboxes[1]);
        UNIT_ASSERT_EQUAL(getReadyActivation(workers[1]), mailboxes[2]);

        TEST_LOG("Check order of pools for low priority pool worker");
        initialScheduleActivations();
        UNIT_ASSERT_EQUAL(getReadyActivation(workers[2]), mailboxes[2]);
        scheduleActivation(workers[2], pools[2].get());
        UNIT_ASSERT_EQUAL(getReadyActivation(workers[2]), mailboxes[2]);
        UNIT_ASSERT_EQUAL(getReadyActivation(workers[2]), mailboxes[0]);
        scheduleActivation(workers[2], pools[2].get());
        UNIT_ASSERT_EQUAL(getReadyActivation(workers[2]), mailboxes[2]);
        UNIT_ASSERT_EQUAL(getReadyActivation(workers[2]), mailboxes[1]);
    }

    Y_UNIT_TEST(ForeignSlotsLimitation) {
        std::unique_ptr<TSharedExecutorPool> sharedPool = std::make_unique<TSharedExecutorPool>(TSharedExecutorPoolConfig{
            .Threads = 5,
            .United = false,
        }, std::vector<TPoolShortInfo>{
            TPoolShortInfo{
                .PoolId = 0,
                .SharedThreadCount = 1,
                .ForeignSlots = 0,
                .InPriorityOrder = true,
                .PoolName = "WorkerPool0",
            },
            TPoolShortInfo{
                .PoolId = 1,
                .SharedThreadCount = 1,
                .ForeignSlots = 0,
                .InPriorityOrder = true,
                .PoolName = "WorkerPool1",
            },
            TPoolShortInfo{
                .PoolId = 2,
                .SharedThreadCount = 1,
                .ForeignSlots = 1,
                .InPriorityOrder = true,
                .PoolName = "TaskPool2",
            },
            TPoolShortInfo{
                .PoolId = 3,
                .SharedThreadCount = 1,
                .ForeignSlots = 1,
                .InPriorityOrder = true,
                .PoolName = "TaskPool3",
            },
            TPoolShortInfo{
                .PoolId = 4,
                .SharedThreadCount = 1,
                .ForeignSlots = 1,
                .InPriorityOrder = true,
                .PoolName = "TaskPool4",
            }
        });
        UNIT_ASSERT(!sharedPool->IsUnited());

        std::vector<std::unique_ptr<TBasicExecutorPool>> pools;
        for (ui32 i = 0; i < 5; ++i) {
            pools.push_back(std::make_unique<TBasicExecutorPool>(TBasicExecutorPoolConfig{
                .PoolId = i,
                .PoolName = i < 2 ? "WorkerPool" + ToString(i) : "TaskPool" + ToString(i),
                .Threads = 1,
                .HasSharedThread = true
            }, nullptr));
        }

        TieBasicPoolsAndSharedPool(pools, sharedPool.get());
        PreparePools(pools);
        PreparePool(sharedPool.get());

        std::vector<IExecutorPool*> poolsForEmulator = {pools[0].get(), pools[1].get(), pools[2].get(), pools[3].get(), pools[4].get()};
        TThreadEmulator emulator(poolsForEmulator, sharedPool.get());

        std::vector<TWorkerIdentity> workers {
            {sharedPool.get(), 0},
            {sharedPool.get(), 1},
            {sharedPool.get(), 2},
            {sharedPool.get(), 3},
            {sharedPool.get(), 4},
        };

        TEST_LOG("Allocate mailboxes");
        std::vector<TMailbox*> mailboxes(5);
        for (ui32 i = 0; i < 5; ++i) {
            mailboxes[i] = pools[i]->GetMailboxTable()->Allocate();
        }
        UNIT_ASSERT(std::all_of(mailboxes.begin(), mailboxes.end(), [](TMailbox* mailbox) { return mailbox != nullptr; }));

        TEST_LOG("Schedule activations for work pools");
        for (ui32 i = 2; i < 5; ++i) {
            for (ui32 j = 0; j < 3; ++j) {
                emulator.ScheduleActivation(workers[i], pools[i].get(), mailboxes[i], j);
            }
        }

        TEST_LOG("Test ForeignSlots limitation");
        UNIT_ASSERT_EQUAL(emulator.GetReadyActivation(workers[0], 0), mailboxes[2]);
        // worker 1 can't take task from pool 2, because it has only 1 foreign slot and it already acquired by worker 0
        UNIT_ASSERT_EQUAL(emulator.GetReadyActivation(workers[1], 0), mailboxes[3]);
        UNIT_ASSERT_EQUAL(emulator.GetReadyActivation(workers[0], 0), mailboxes[2]);
        UNIT_ASSERT_EQUAL(emulator.GetReadyActivation(workers[0], 0), mailboxes[2]);
        // worker 0 can't take a task from pool 3 because its only foreign slot is held by worker 1, so it takes work from pool 4
        UNIT_ASSERT_EQUAL(emulator.GetReadyActivation(workers[0], 0), mailboxes[4]);

        {
            TThreadContextGuard guard(emulator.GetContext(workers[0]));
            sharedPool->SwitchToPool(0, 0);
        }
        // worker 2 can acquire pool 4 after worker 0 returns its foreign lease
        UNIT_ASSERT_EQUAL(emulator.GetReadyActivation(workers[2], 0), mailboxes[4]);
    }
}

#ifdef _linux_
namespace NActors {

struct TUnitedJailTestAccess {
    static std::array<ui32, 3> State(const TSharedExecutorPool& pool) {
        return pool.GetJailStateForTests();
    }

    static i16 ReserveCount(const TSharedExecutorPool& pool) {
        // Both sizes are immutable between Prepare and Shutdown.
        return pool.PhysicalThreads() - pool.GetSharedThreadCount();
    }

    static std::mutex& AdmissionLock(TSharedExecutorPool& pool) {
        return pool.JailAdmissionLockForTests();
    }

    static bool RunWithOneAvailableWorker(TSharedExecutorPool& pool) {
        // No worker threads have been started. Worker 1 is busy; only 0
        // can be selected. Two credits therefore leave one for AssignReserve.
        pool.Threads[1].SetWorkForWaker();
        pool.RequestWaker(0);
        pool.RunWaker(0);
        return !pool.WakerPending.load() && pool.WakerWorkerId.load() == pool.InvalidWakerWorkerId
            && pool.Threads[0].GetStateInt() == static_cast<ui64>(EThreadState::None)
            && pool.Threads[1].GetStateInt() == static_cast<ui64>(EThreadState::Work);
    }

    static void Jail(TSharedExecutorPool& pool, TWorkerId worker, ui64 generation) {
        pool.OnWorkerJailed(worker, 0, generation);
    }

    static void Release(TSharedExecutorPool& pool, TWorkerId worker, ui64 generation) {
        pool.OnWorkerReleased(worker, generation);
    }
};

} // namespace NActors

namespace {

TCpuMask CurrentMask() {
    TAffinity affinity;
    affinity.Current();
    return affinity;
}

THolder<TActorSystemSetup> MakeUnitedSetup(TDuration timeout, bool compensate = true) {
    THolder<TActorSystemSetup> setup = MakeHolder<TActorSystemSetup>();
    setup->NodeId = 1;
    setup->Scheduler = CreateSchedulerThread(TSchedulerConfig());
    setup->CpuManager.Basic.push_back(TBasicExecutorPoolConfig{
        .PoolId = 0,
        .PoolName = "Test",
        .Threads = 1,
        .MaxThreadCount = 1,
        .DefaultThreadCount = 1,
        .HasSharedThread = true,
        .AllThreadsAreShared = true,
        .EnableWaker = true,
    });
    TSharedExecutorPoolConfig& shared = setup->CpuManager.Shared;
    shared.United = true;
    TUnitedExecutorJailConfig& jail = shared.Jail.emplace();
    jail.ReceiveTimeout = timeout;
    jail.ScanPeriod = TDuration::MilliSeconds(5);
    jail.ReserveThreads = 1;
    if (compensate) {
        jail.CompensationPools.push_back(0);
    }
    TCpuMask allowed = CurrentMask();
    for (TCpuId cpu = 0; cpu < allowed.Size(); ++cpu) {
        if (allowed.IsSet(cpu)) {
            jail.Affinity.Set(cpu);
            break;
        }
    }
    return setup;
}

// Each probe has its own mailbox. A second delivery must not overwrite the
// observations published by the first one, even if an assertion fails.
struct TReceiveGate {
    TManualEvent Entered;
    TManualEvent Resume;
    TManualEvent Leaving;
    std::atomic<ui32> Calls = 0;
    TSharedExecutorPool* Pool = nullptr;
    TWorkerId Worker = 0;
    TThread::TId Thread = 0;
    TCpuMask Before;
    TCpuMask After;
    bool TimedOut = false;
    TActorId TailTarget;
    bool CapturedTail = false;

    void WaitEntered() {
        UNIT_ASSERT_C(Entered.WaitT(TDuration::Seconds(10)), "Receive did not start");
    }
};

class TJailProbe final : public TActor<TJailProbe> {
    TReceiveGate& Gate;

public:
    explicit TJailProbe(TReceiveGate& gate)
        : TActor(&TThis::ReceivePing)
        , Gate(gate)
    {}

    STATEFN(ReceivePing) {
        Y_UNUSED(ev);
        if (Gate.Calls.fetch_add(1) != 0) {
            return;
        }
        Gate.Pool = static_cast<TSharedExecutorPool*>(TlsThreadContext->SharedPool());
        Gate.Worker = TlsThreadContext->WorkerId();
        Gate.Thread = TThread::CurrentThreadId();
        Gate.Before = CurrentMask();
        Gate.Entered.Signal();
        Gate.TimedOut = !Gate.Resume.WaitT(TDuration::Seconds(45));
        if (Gate.TailTarget) {
            Send<ESendingType::Tail>(Gate.TailTarget, NActors::NewEvent<TEvents::TEvPing>());
            Gate.CapturedTail = TlsThreadContext->CheckCapturedSendingType(ESendingType::Tail);
        }
        Gate.After = CurrentMask();
        Gate.Leaving.Signal();
    }
};

void PostProbe(TActorSystem& system, TReceiveGate& gate) {
    TActorId id = system.Register(new TJailProbe(gate));
    UNIT_ASSERT(system.Send(id, NActors::NewEvent<TEvents::TEvPing>()));
}

void CheckUnitedCompensation(bool enqueueFirst) {
    // Drive the observer callbacks explicitly. Neither ordering depends on
    // whether the watchdog manages to run during the Send call.
    THolder<TActorSystemSetup> setup = MakeUnitedSetup(TDuration::Minutes(5));
    TReceiveGate regular, reserve, next;
    TActorSystem system(setup);
    system.Start();
    Y_DEFER {
        regular.Resume.Signal();
        reserve.Resume.Signal();
        next.Resume.Signal();
        system.Stop();
    };
    PostProbe(system, regular);
    regular.WaitEntered();
    UNIT_ASSERT(regular.Pool);
    TSharedExecutorPool& pool = *regular.Pool;
    UNIT_ASSERT_VALUES_EQUAL(pool.GetSharedThreadCount(), 1);
    next.Resume.Signal();
    if (enqueueFirst) {
        PostProbe(system, reserve);
    } else {
        // Tail is sent from the reserve only after the admission is revoked.
        reserve.TailTarget = system.Register(new TJailProbe(next));
    }
    TUnitedJailTestAccess::Jail(pool, regular.Worker, 17);
    if (!enqueueFirst) {
        PostProbe(system, reserve);
    }
    reserve.WaitEntered();
    UNIT_ASSERT(reserve.Thread != regular.Thread);
    TUnitedJailTestAccess::Release(pool, regular.Worker, 16); // stale completion
    auto [jailed, admitted, busy] = TUnitedJailTestAccess::State(pool);
    UNIT_ASSERT_VALUES_EQUAL(jailed, 1);
    UNIT_ASSERT(admitted <= 1);
    UNIT_ASSERT_VALUES_EQUAL(busy, 1);

    if (enqueueFirst) {
        PostProbe(system, next);
    }
    TUnitedJailTestAccess::Release(pool, regular.Worker, 17);
    // The reserve owns its current mailbox but cannot take another one.
    std::array<ui32, 3> revoked{0, 0, 1};
    UNIT_ASSERT(TUnitedJailTestAccess::State(pool) == revoked);
    reserve.Resume.Signal();
    UNIT_ASSERT(reserve.Leaving.WaitT(TDuration::Seconds(10)));
    if (!enqueueFirst) {
        UNIT_ASSERT(reserve.CapturedTail);
    }
    using TClock = std::chrono::steady_clock;
    TClock::time_point deadline = TClock::now() + std::chrono::seconds(10);
    std::array<ui32, 3> idle{};
    while (TUnitedJailTestAccess::State(pool) != idle && TClock::now() < deadline) {
        std::this_thread::yield();
    }
    UNIT_ASSERT(TUnitedJailTestAccess::State(pool) == idle);
    UNIT_ASSERT_VALUES_EQUAL(next.Calls.load(), 0);
    regular.Resume.Signal();
    next.WaitEntered();
    system.Stop();
    UNIT_ASSERT_VALUES_EQUAL(next.Thread, regular.Thread);
    UNIT_ASSERT_VALUES_EQUAL(regular.Calls.load(), 1);
    UNIT_ASSERT_VALUES_EQUAL(reserve.Calls.load(), 1);
    UNIT_ASSERT_VALUES_EQUAL(next.Calls.load(), 1);
    UNIT_ASSERT(!regular.TimedOut && !reserve.TimedOut);
}

class TBarrierObserver final : public IUnitedJailObserver {
public:
    TManualEvent Claimed;
    TManualEvent Resume;
    std::atomic<bool> TimedOut = false;
    std::atomic<ui64> Jailed = 0;
    std::atomic<ui64> Released = 0;

    void OnWorkerJailed(TWorkerId worker, i16, ui64 generation) noexcept override {
        if (worker == 0) {
            Jailed.store(generation);
            Claimed.Signal();
            if (!Resume.WaitT(TDuration::Seconds(30))) {
                TimedOut.store(true);
            }
        }
    }

    void OnWorkerReleased(TWorkerId worker, ui64 generation) noexcept override {
        if (worker == 0) {
            Released.store(generation);
        }
    }
};

// Always unlock before joining, including on the old, blocking implementation.
template <typename TOperation>
bool CompletesWithAdmissionLocked(TSharedExecutorPool& shared, TOperation operation) {
    TManualEvent done;
    std::unique_lock<std::mutex> lock(TUnitedJailTestAccess::AdmissionLock(shared));
    std::thread thread([&] {
        operation();
        done.Signal();
    });
    Y_DEFER {
        lock.unlock();
        thread.join();
    };
    return done.WaitT(TDuration::Seconds(10));
}

void CheckDisabledJail(THolder<TActorSystemSetup> setup) {
    TReceiveGate regular;
    TActorSystem system(setup);
    system.Start();
    Y_DEFER {
        regular.Resume.Signal();
        system.Stop();
    };
    PostProbe(system, regular);
    regular.WaitEntered();
    UNIT_ASSERT(regular.Pool);
    TUnitedJailTestAccess::Jail(*regular.Pool, regular.Worker, 17);
    std::array<ui32, 3> idle{};
    UNIT_ASSERT(TUnitedJailTestAccess::State(*regular.Pool) == idle);
}

} // namespace

Y_UNIT_TEST_SUITE(UnitedJailTests) {
    Y_UNIT_TEST(DisabledByDefault) {
        UNIT_ASSERT(!TSharedExecutorPoolConfig{}.Jail);
        UNIT_ASSERT_VALUES_EQUAL(TUnitedExecutorJailConfig{}.ReserveThreads, 0);
        UNIT_ASSERT(TUnitedExecutorJailConfig{}.CompensationPools.empty());
        THolder<TActorSystemSetup> setup = MakeUnitedSetup(TDuration::Minutes(5));
        setup->CpuManager.Shared.Jail.reset();
        CheckDisabledJail(std::move(setup));
    }

    Y_UNIT_TEST(DisabledWithDedicatedThreads) {
        THolder<TActorSystemSetup> setup = MakeUnitedSetup(TDuration::Minutes(5));
        setup->CpuManager.Basic.push_back(TBasicExecutorPoolConfig{
            .PoolId = 1,
            .PoolName = "Dedicated",
            .Threads = 1,
            .MaxThreadCount = 1,
            .DefaultThreadCount = 1,
            .EnableWaker = true,
        });
        CheckDisabledJail(std::move(setup));
    }

    Y_UNIT_TEST(EmptyAllowlistDoesNotCompensate) {
        THolder<TActorSystemSetup> setup = MakeUnitedSetup(TDuration::Minutes(5), false);
        TReceiveGate regular, next;
        TActorSystem system(setup);
        system.Start();
        Y_DEFER {
            regular.Resume.Signal();
            next.Resume.Signal();
            system.Stop();
        };
        PostProbe(system, regular);
        regular.WaitEntered();
        UNIT_ASSERT(regular.Pool);
        TUnitedJailTestAccess::Jail(*regular.Pool, regular.Worker, 17);
        next.Resume.Signal();
        PostProbe(system, next);
        auto [jailed, admitted, busy] = TUnitedJailTestAccess::State(*regular.Pool);
        UNIT_ASSERT_VALUES_EQUAL(jailed, 1);
        UNIT_ASSERT_VALUES_EQUAL(TUnitedJailTestAccess::ReserveCount(*regular.Pool), 0);
        UNIT_ASSERT_VALUES_EQUAL(admitted, 0);
        UNIT_ASSERT_VALUES_EQUAL(busy, 0);
        TUnitedJailTestAccess::Release(*regular.Pool, regular.Worker, 17);
        regular.Resume.Signal();
        next.WaitEntered();
        system.Stop();
        UNIT_ASSERT_VALUES_EQUAL(next.Thread, regular.Thread);
        UNIT_ASSERT_VALUES_EQUAL(next.Calls.load(), 1);
    }

    Y_UNIT_TEST(OneReserveForTwoJailedWorkers) {
        THolder<TActorSystemSetup> setup = MakeUnitedSetup(TDuration::Minutes(5));
        TBasicExecutorPoolConfig& basic = setup->CpuManager.Basic.front();
        basic.Threads = 2;
        basic.DefaultThreadCount = 2;
        basic.MaxThreadCount = 2;
        setup->CpuManager.Shared.Threads = 2;
        TReceiveGate first, second, reserve, pending;
        TActorSystem system(setup);
        system.Start();
        Y_DEFER {
            first.Resume.Signal();
            second.Resume.Signal();
            reserve.Resume.Signal();
            pending.Resume.Signal();
            system.Stop();
        };
        PostProbe(system, first);
        PostProbe(system, second);
        first.WaitEntered();
        second.WaitEntered();
        UNIT_ASSERT(first.Pool && first.Pool == second.Pool);
        UNIT_ASSERT(first.Worker != second.Worker);
        TSharedExecutorPool& pool = *first.Pool;
        UNIT_ASSERT_VALUES_EQUAL(pool.GetSharedThreadCount(), 2);
        UNIT_ASSERT_VALUES_EQUAL(TUnitedJailTestAccess::ReserveCount(pool), 1);
        TUnitedJailTestAccess::Jail(pool, first.Worker, 17);
        PostProbe(system, reserve);
        reserve.WaitEntered();
        pending.Resume.Signal();
        PostProbe(system, pending);
        TUnitedJailTestAccess::Jail(pool, second.Worker, 18);
        auto [jailed, admitted, busy] = TUnitedJailTestAccess::State(pool);
        UNIT_ASSERT_VALUES_EQUAL(jailed, 2);
        UNIT_ASSERT(admitted <= 1);
        UNIT_ASSERT_VALUES_EQUAL(busy, 1);
        TUnitedJailTestAccess::Release(pool, first.Worker, 17);
        TUnitedJailTestAccess::Release(pool, second.Worker, 18);
        first.Resume.Signal();
        pending.WaitEntered();
        UNIT_ASSERT_VALUES_EQUAL(pending.Thread, first.Thread);
        UNIT_ASSERT_VALUES_EQUAL(pending.Calls.load(), 1);
    }

    Y_UNIT_TEST(EnqueueAndOrdinaryWakerDoNotWaitForAdmission) {
        THolder<TActorSystemSetup> setup = MakeUnitedSetup(TDuration::Minutes(5));
        TBasicExecutorPoolConfig& config = setup->CpuManager.Basic.front();
        config.Threads = 2;
        config.DefaultThreadCount = 2;
        config.MaxThreadCount = 2;
        setup->CpuManager.Shared.Threads = 2;
        TSharedExecutorPool shared(setup->CpuManager.Shared, std::vector<TPoolShortInfo>{
            TPoolShortInfo{.PoolId = 0, .SharedThreadCount = 2, .InPriorityOrder = true, .PoolName = "Test"},
        });
        TBasicExecutorPool basic(config, nullptr);
        TieBasicPoolsAndSharedPool({&basic}, &shared);
        PreparePools({&basic, &shared});
        UNIT_ASSERT_VALUES_EQUAL(shared.GetSharedThreadCount(), 2);
        UNIT_ASSERT_VALUES_EQUAL(TUnitedJailTestAccess::ReserveCount(shared), 1);
        TMailbox* first = basic.GetMailboxTable()->Allocate();
        TMailbox* second = basic.GetMailboxTable()->Allocate();
        UNIT_ASSERT_C(CompletesWithAdmissionLocked(shared, [&] {
            basic.ScheduleActivationEx(first, 1);
            basic.ScheduleActivationEx(second, 2);
        }), "enqueue took the admission lock without compensation");
        UNIT_ASSERT_VALUES_EQUAL(basic.GetSemaphore().OldSemaphore, 2);
        bool completedPass = false;
        UNIT_ASSERT_C(CompletesWithAdmissionLocked(shared, [&] {
            completedPass = TUnitedJailTestAccess::RunWithOneAvailableWorker(shared);
        }), "Waker with residual demand waited for the admission lock");
        UNIT_ASSERT(completedPass);
        UNIT_ASSERT_VALUES_EQUAL(basic.GetSemaphore().OldSemaphore, 2);
        std::array<ui32, 3> idle{};
        UNIT_ASSERT(TUnitedJailTestAccess::State(shared) == idle);
    }

    Y_UNIT_TEST(ClaimedReceiveDoesNotBlockAnotherWorker) {
        if (CurrentMask().CpuCount() < 2) {
            return;
        }
        THolder<TActorSystemSetup> setup = MakeUnitedSetup(TDuration::MilliSeconds(20));
        TBarrierObserver observer;
        TUnitedJailController controller(*setup->CpuManager.Shared.Jail, 2, observer);
        controller.Start();
        TManualEvent registered, enter, done;
        bool otherRegistered = false;
        std::thread other([&] {
            otherRegistered = controller.RegisterWorker(1, syscall(SYS_gettid));
            registered.Signal();
            if (otherRegistered) {
                if (enter.WaitT(TDuration::Seconds(30))) {
                    controller.EnterReceive(1, 0);
                    controller.LeaveReceive(1);
                    done.Signal();
                }
                controller.UnregisterWorker(1);
            }
        });
        Y_DEFER {
            observer.Resume.Signal();
            enter.Signal();
            other.join();
            controller.Stop();
        };
        UNIT_ASSERT(registered.WaitT(TDuration::Seconds(10)));
        UNIT_ASSERT(otherRegistered);
        UNIT_ASSERT(controller.RegisterWorker(0, syscall(SYS_gettid)));
        controller.EnterReceive(0, 0);
        // A blocked observer owns worker 0. No timeout or scheduling order
        // is used to infer that a claim has happened.
        bool claimed = observer.Claimed.WaitT(TDuration::Seconds(10));
        enter.Signal();
        bool independent = done.WaitT(TDuration::Seconds(10));
        observer.Resume.Signal();
        controller.LeaveReceive(0);
        controller.UnregisterWorker(0);
        UNIT_ASSERT(claimed && !observer.TimedOut.load());
        UNIT_ASSERT_C(independent, "unrelated Receive blocked on worker 0");
        UNIT_ASSERT_VALUES_EQUAL(observer.Released.load(), observer.Jailed.load());
    }

    Y_UNIT_TEST(GenerationSurvivesWorkerRegistration) {
        TCpuMask baseline = CurrentMask();
        if (baseline.CpuCount() < 2) {
            return;
        }
        THolder<TActorSystemSetup> setup = MakeUnitedSetup(TDuration::MilliSeconds(20));
        TBarrierObserver observer;
        observer.Resume.Signal();
        TUnitedJailController controller(*setup->CpuManager.Shared.Jail, 1, observer);
        controller.Start();
        Y_DEFER { controller.Stop(); };
        ui64 previous = 0;
        for (ui32 attempt = 0; attempt < 2; ++attempt) {
            observer.Claimed.Reset();
            UNIT_ASSERT(controller.RegisterWorker(0, syscall(SYS_gettid)));
            controller.EnterReceive(0, 0);
            bool claimed = observer.Claimed.WaitT(TDuration::Seconds(10));
            controller.LeaveReceive(0);
            controller.UnregisterWorker(0);
            UNIT_ASSERT(claimed);
            ui64 generation = observer.Jailed.load();
            UNIT_ASSERT(generation > previous);
            UNIT_ASSERT_VALUES_EQUAL(observer.Released.load(), generation);
            UNIT_ASSERT(CurrentMask().Cpus == baseline.Cpus);
            previous = generation;
        }
    }

    Y_UNIT_TEST(QueuedBeforeJail) {
        CheckUnitedCompensation(true);
    }

    Y_UNIT_TEST(QueuedAfterJailRequeuesTailOnRevocation) {
        CheckUnitedCompensation(false);
    }

    Y_UNIT_TEST(RestoresAffinityBeforeNextReceive) {
        TCpuMask allowed = CurrentMask();
        if (allowed.CpuCount() < 2) {
            return; // Cannot observe a narrower nonempty mask on one CPU.
        }
        TCpuMask baseline;
        for (TCpuId cpu = 0; cpu < allowed.Size() && baseline.CpuCount() < 2; ++cpu) {
            if (allowed.IsSet(cpu)) {
                baseline.Set(cpu);
            }
        }
        THolder<TActorSystemSetup> setup = MakeUnitedSetup(TDuration::MilliSeconds(250));
        setup->CpuManager.Shared.Affinity = baseline;
        TCpuMask jailMask = setup->CpuManager.Shared.Jail->Affinity;
        TReceiveGate regular, reserve, next;
        TActorSystem system(setup);
        {
            // Shared::Affinity() currently returns nullptr. Start the workers
            // with a known inherited mask, then restore the calling thread.
            TAffinity affinity(baseline);
            TAffinityGuard guard(&affinity);
            UNIT_ASSERT(CurrentMask().Cpus == baseline.Cpus);
            system.Start();
        }
        Y_DEFER {
            regular.Resume.Signal();
            reserve.Resume.Signal();
            next.Resume.Signal();
            system.Stop();
        };
        PostProbe(system, regular);
        regular.WaitEntered();
        PostProbe(system, reserve);
        reserve.WaitEntered(); // Only the real observer can admit a reserve.
        UNIT_ASSERT(reserve.Thread != regular.Thread);
        next.Resume.Signal();
        PostProbe(system, next);
        regular.Resume.Signal();
        UNIT_ASSERT(regular.Leaving.WaitT(TDuration::Seconds(10)));
        UNIT_ASSERT(regular.After.Cpus == jailMask.Cpus);
        next.WaitEntered(); // The reserve is still inside its own Receive.
        UNIT_ASSERT_VALUES_EQUAL(next.Thread, regular.Thread);
        UNIT_ASSERT(next.Before.Cpus == baseline.Cpus);
        reserve.Resume.Signal();
        system.Stop();
        UNIT_ASSERT(!regular.TimedOut && !reserve.TimedOut);
    }
}
#endif
