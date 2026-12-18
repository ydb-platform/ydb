#include "flat_executor_ut_common.h"

#include <shared_cache_counters.h>
#include <util/system/sanitizers.h>
#include <ydb/core/base/counters.h>
#include <ydb/core/cms/console/console.h>
#include <ydb/core/testlib/actors/block_events.h>
#include <ydb/core/testlib/actors/wait_events.h>
#include <ydb/library/testlib/helpers.h>

namespace NKikimr::NSharedCache {

using namespace NTabletFlatExecutor;

enum : ui32  {
    TableId = 101,
    Table2Id = 102,
    KeyColumnId = 1,
    ValueColumnId = 2,
    // Family of the value column, in its own room, when a test needs it cached separately
    ValueFamilyId = 202,
    ValueFamilyRoom = 103,
    ValueFamilyChannel = 3,
};

using TRetriedCounters = TVector<ui32>;
using namespace NSharedCache;

enum class EValueRoom {
    Default,   // the value column stays in the leader family
    Regular,   // the value column gets its own room and family, kept regular
    InMemory,  // the value column gets its own room and family, kept in memory
};

void Increment(TRetriedCounters& retried, ui32 attempts) {
    if (attempts >= retried.size()) {
        retried.resize(attempts + 1);
    }
    retried.at(attempts)++;
}

struct TTxInitSchema : public ITransaction {

    TTxInitSchema(ui32 tableId = NSharedCache::TableId, bool tryKeepInMemory = false, std::optional<ui32> channel = {},
            EValueRoom valueRoom = EValueRoom::Default)
        : TableId(tableId)
        , TryKeepInMemory(tryKeepInMemory)
        , Channel(channel)
        , ValueRoom(valueRoom)
    {}

    bool Execute(TTransactionContext& txc, const TActorContext&) override {
        if (txc.DB.GetScheme().GetTableInfo(TableId))
            return true;

        CompactionPolicy->MinBTreeIndexNodeSize = 128;

        txc.DB.Alter()
            .AddTable("test" + ToString(ui32(TableId)), TableId)
            .AddColumn(TableId, "key", KeyColumnId, NScheme::TInt64::TypeId, false, false)
            .AddColumn(TableId, "value", ValueColumnId, NScheme::TString::TypeId, false, false)
            .AddColumnToKey(TableId, KeyColumnId)
            .SetCompactionPolicy(TableId, *CompactionPolicy);

        if (TryKeepInMemory) {
            txc.DB.Alter()
                .SetFamilyCacheMode(TableId, NTable::TColumn::LeaderFamily, NTable::NPage::ECacheMode::TryKeepInMemory);
        }

        if (ValueRoom != EValueRoom::Default) {
            // The value column gets its own room, so its pages and the table's B-tree live in
            // different page collections.
            txc.DB.Alter()
                .SetRoom(TableId, ValueFamilyRoom, ValueFamilyChannel, {ValueFamilyChannel}, ValueFamilyChannel)
                .AddFamily(TableId, ValueFamilyId, ValueFamilyRoom)
                .AddColumnToFamily(TableId, ValueColumnId, ValueFamilyId);

            if (ValueRoom == EValueRoom::InMemory) {
                txc.DB.Alter()
                    .SetFamilyCacheMode(TableId, ValueFamilyId, NTable::NPage::ECacheMode::TryKeepInMemory);
            }
        }

        if (Channel) {
            txc.DB.Alter()
                .SetRoom(TableId, 1, *Channel, {*Channel}, *Channel)
                .AddFamily(TableId, NTable::TColumn::LeaderFamily, 1);
        }

        return true;
    }

    void Complete(const TActorContext& ctx) override {
        ctx.Send(ctx.SelfID, new NFake::TEvReturn);
    }

    NLocalDb::TCompactionPolicyPtr CompactionPolicy = NLocalDb::CreateDefaultUserTablePolicy();
    ui32 TableId;
    bool TryKeepInMemory;
    std::optional<ui32> Channel;
    EValueRoom ValueRoom = EValueRoom::Default;
};

struct TTxWriteRow : public ITransaction {
    ui32 TableId;
    i64 Key;
    TString Value;

    explicit TTxWriteRow(ui32 tableId, i64 key, TString value)
        : TableId(tableId)
        , Key(key)
        , Value(std::move(value))
    { }

    explicit TTxWriteRow(i64 key, TString value)
        : TTxWriteRow(NSharedCache::TableId, key, std::move(value))
    { }

    bool Execute(TTransactionContext& txc, const TActorContext&) override {
        const auto key = NScheme::TInt64::TInstance(Key);

        const auto val = NScheme::TString::TInstance(Value);
        NTable::TUpdateOp ops{ ValueColumnId, NTable::ECellOp::Set, val };

        txc.DB.Update(TableId, NTable::ERowOp::Upsert, { key }, { ops });

        return true;
    }

    void Complete(const TActorContext&ctx) override {
        ctx.Send(ctx.SelfID, new NFake::TEvReturn);
    }
};

struct TTxReadRows : public ITransaction {
    ui32 TableId;
    TVector<i64> Keys;
    TRetriedCounters& Retried;
    ui32 Attempts = 0;
    bool& Completed;

    TTxReadRows(ui32 tableId, TVector<i64> keys, TRetriedCounters& retried, bool& completed)
        : TableId(tableId)
        , Keys(keys)
        , Retried(retried)
        , Completed(completed)
    {
        Completed = false;
    }

    TTxReadRows(ui32 tableId, i64 key, TRetriedCounters& retried)
        : TTxReadRows(tableId, TVector<i64>{key}, retried, Completed_)
    { }

    TTxReadRows(TVector<i64> keys, TRetriedCounters& retried, bool& completed)
        : TTxReadRows(NSharedCache::TableId, keys, retried, completed)
    { }

    TTxReadRows(TVector<i64> keys, TRetriedCounters& retried)
        : TTxReadRows(keys, retried, Completed_)
    { }

    TTxReadRows(i64 key, TRetriedCounters& retried)
        : TTxReadRows(TVector<i64>{key}, retried)
    { }

    bool Execute(TTransactionContext& txc, const TActorContext&) override {
        Increment(Retried, Attempts);
        Attempts++;

        bool ready = true;
        for (auto key : Keys) {
            TVector<TRawTypeValue> rawKey;
            rawKey.emplace_back(&key, sizeof(key), NScheme::TInt64::TypeId);

            TVector<NTable::TTag> tags;
            tags.push_back(KeyColumnId);
            tags.push_back(ValueColumnId);

            NTable::TRowState row;
            if (txc.DB.Select(TableId, rawKey, tags, row) == NTable::EReady::Page) {
                ready = false;
            }
        }

        return ready;
    }

    void Complete(const TActorContext& ctx) override {
        Completed = true;
        ctx.Send(ctx.SelfID, new NFake::TEvReturn);
    }

private:
    bool Completed_;
};

struct TTxTryKeepInMemory : public ITransaction {
    ui32 TableId;
    bool TryKeepInMemory;

    TTxTryKeepInMemory(ui32 tableId, bool tryKeepInMemory)
        : TableId(tableId)
        , TryKeepInMemory(tryKeepInMemory)
    { }

    TTxTryKeepInMemory(bool tryKeepInMemory)
        : TTxTryKeepInMemory(NSharedCache::TableId, tryKeepInMemory)
    { }

    bool Execute(TTransactionContext &txc, const TActorContext &) override
    {
        using namespace NTable::NPage;

        txc.DB.Alter()
            .SetFamilyCacheMode(TableId, 0, TryKeepInMemory ? ECacheMode::TryKeepInMemory : ECacheMode::Regular);

        return true;
    }

    void Complete(const TActorContext &ctx) override
    {
        ctx.Send(ctx.SelfID, new NFake::TEvReturn);
    }
};

THolder<TSharedPageCacheCounters> GetSharedPageCounters(TMyEnvBase& env) {
    return MakeHolder<TSharedPageCacheCounters>(GetServiceCounters(env->GetDynamicCounters(), "tablets")->GetSubgroup("type", "S_CACHE"));
};

void LogCounters(THolder<TSharedPageCacheCounters>& counters) {
    Cerr << "Counters: Active:" << counters->ActiveBytes->Val() << "/" << counters->ActiveLimitBytes->Val()
        << ", Passive:" << counters->PassiveBytes->Val()
        << ", Metadata:" << counters->MetadataBytes->Val()
        << ", Used:" << counters->UsedBytes->Val()
        << ", MemLimit:" << counters->MemLimitBytes->Val()
        << Endl;
}

void CheckCacheUsageWithMetadata(const TSharedPageCacheCounters& counters) {
    const i64 metadataBytes = counters.MetadataBytes->Val();
    const i64 usedBytes = counters.UsedBytes->Val();
    UNIT_ASSERT_GT(metadataBytes, 0);
    UNIT_ASSERT_LE(usedBytes, counters.ActiveLimitBytes->Val());
}

void WaitEvent(TMyEnvBase& env, ui32 eventType, ui32 requiredCount = 1) {
    TDispatchOptions options;
    options.FinalEvents.push_back(TDispatchOptions::TFinalEventCondition(eventType, requiredCount));
    env->DispatchEvents(options);
}

void RestartAndClearCache(TMyEnvBase& env, ui64 memoryLimit = Max<ui64>()) {
    env.SendSync(new TEvents::TEvPoison, false, true);
    env->Send(MakeSharedPageCacheId(), TActorId{}, new NMemory::TEvConsumerLimit(NMemory::EMemoryConsumerKind::SharedCache, 0_MB));
    WaitEvent(env, NMemory::EvConsumerLimit);
    env->Send(MakeSharedPageCacheId(), TActorId{}, new NMemory::TEvConsumerLimit(NMemory::EMemoryConsumerKind::SharedCache, memoryLimit));
    WaitEvent(env, NMemory::EvConsumerLimit);
    env.FireDummyTablet(ui32(NFake::TDummy::EFlg::Comp));
}

void SetupSharedCache(TMyEnvBase& env, ui64 limit = 8_MB, bool resetMemoryLimit = false,
        ui64 inMemoryInFlyLimit = 0, double tryKeepInMemoryMaxRatio = 1.0) {
    auto request = MakeHolder<NConsole::TEvConsole::TEvConfigNotificationRequest>();

    auto config = request->Record.MutableConfig()->MutableSharedCacheConfig();
    config->SetMemoryLimit(limit);
    config->SetTryKeepInMemoryMaxRatio(tryKeepInMemoryMaxRatio);
    if (inMemoryInFlyLimit) {
        config->SetInMemoryInFlyLimit(inMemoryInFlyLimit);
    }

    env->Send(MakeSharedPageCacheId(), TActorId{}, request.Release());
    WaitEvent(env, NConsole::TEvConsole::EvConfigNotificationRequest);

    if (resetMemoryLimit) {
        env->Send(MakeSharedPageCacheId(), TActorId{}, new NMemory::TEvConsumerLimit(NMemory::EMemoryConsumerKind::SharedCache, Max<ui64>()));
        WaitEvent(env, NMemory::EvConsumerLimit);
    }
}

// simulates other tablet shared cache usage
void WakeupSharedCache(TMyEnvBase& env) {
    env->Send(MakeSharedPageCacheId(), TActorId{}, new TKikimrEvents::TEvWakeup(static_cast<ui64>(EWakeupTag::DoGCManual)));
    TWaitForFirstEvent<TKikimrEvents::TEvWakeup>(*env, [&](const auto& ev) {
        return ev->Get()->Tag == static_cast<ui64>(EWakeupTag::DoGCManual)
            && env->FindActorName(ev->GetRecipientRewrite()) == "SAUSAGE_CACHE";
    }).Wait(TDuration::Seconds(5));
}

// Waits until the shared cache has nothing in flight, i.e. the in-memory preload (and the walk
// feeding it) has finished.
void WaitInFlyDrain(TMyEnvBase& env, THolder<TSharedPageCacheCounters>& counters) {
    for (ui32 i = 0; i < 400 && counters->LoadInFlyPages->Val() != 0; ++i) {
        WakeupSharedCache(env);
    }

    UNIT_ASSERT_VALUES_EQUAL(counters->LoadInFlyPages->Val(), 0);
}

void CheckNoIdlePageFetches(TMyEnvBase& env, THolder<TSharedPageCacheCounters>& counters) {
    WaitInFlyDrain(env, counters);
    UNIT_ASSERT_GT(counters->TargetInMemoryBytes->Val(), counters->ActiveInMemoryBytes->Val());

    ui64 fetchedPages = 0;
    auto observer = env->AddObserver<NBlockIO::TEvFetch>([&](const auto& ev) {
        fetchedPages += ev->Get()->Pages.size();
    });
    for (ui32 i = 0; i < 10; ++i) {
        WakeupSharedCache(env);
    }
    UNIT_ASSERT_VALUES_EQUAL(fetchedPages, 0);
    UNIT_ASSERT_VALUES_EQUAL(counters->LoadInFlyPages->Val(), 0);
}

void DoReadRows(TMyEnvBase& env, TTxReadRows* read, bool retry = false) {
    env.SendSync(new NFake::TEvExecute{ read }, retry);

    WakeupSharedCache(env);
}

Y_UNIT_TEST_SUITE(TSharedPageCache) {

Y_UNIT_TEST(Limits) {
    TMyEnvBase env;
    env->SetLogPriority(NKikimrServices::TABLET_SAUSAGECACHE, NActors::NLog::PRI_TRACE);
    env->SetLogPriority(NKikimrServices::TABLET_EXECUTOR, NActors::NLog::PRI_TRACE);
    env->SetLogPriority(NKikimrServices::TX_DATASHARD, NActors::NLog::PRI_TRACE);
    auto counters = GetSharedPageCounters(env);

    bool bTreeIndex = env->GetAppData().FeatureFlags.GetEnableLocalDBBtreeIndex();
    ui32 passiveBytes = bTreeIndex ? sizeof(TPage) + 27 : 7772;

    env.FireDummyTablet(ui32(NFake::TDummy::EFlg::Comp));
    env.SendSync(new NFake::TEvExecute{ new TTxInitSchema() });

    SetupSharedCache(env);

    // write 300 rows, each ~100KB (~30MB)
    for (i64 key = 0; key < 300; ++key) {
        TString value(size_t(100 * 1024), char('a' + key % 26));
        env.SendSync(new NFake::TEvExecute{ new TTxWriteRow(key, std::move(value)) });
    }

    Cerr << "...compacting" << Endl;
    env.SendSync(new NFake::TEvCompact(TableId));
    Cerr << "...waiting until compacted" << Endl;
    env.WaitFor<NFake::TEvCompacted>();

    TRetriedCounters retried;
    for (i64 key = 0; key < 100; ++key) {
        DoReadRows(env, new TTxReadRows(key, retried));
    }
    LogCounters(counters);
    UNIT_ASSERT_VALUES_EQUAL(counters->LoadInFlyBytes->Val(), 0);
    UNIT_ASSERT_DOUBLES_EQUAL(counters->ActiveBytes->Val(), static_cast<i64>(8_MB), static_cast<i64>(1_MB / 3));
    UNIT_ASSERT_VALUES_EQUAL(counters->ActiveLimitBytes->Val(), 8_MB);
    UNIT_ASSERT_VALUES_EQUAL(counters->PassiveBytes->Val(), passiveBytes);
    UNIT_ASSERT_VALUES_EQUAL(counters->MemLimitBytes->Val(), 0);

    env->Send(MakeSharedPageCacheId(), TActorId{}, new NMemory::TEvConsumerLimit(NMemory::EMemoryConsumerKind::SharedCache, 100_MB));
    WaitEvent(env, NMemory::EvConsumerLimit);
    LogCounters(counters);
    UNIT_ASSERT_DOUBLES_EQUAL(counters->ActiveBytes->Val(), static_cast<i64>(8_MB), static_cast<i64>(1_MB / 3));
    UNIT_ASSERT_VALUES_EQUAL(counters->ActiveLimitBytes->Val(), 8_MB);
    UNIT_ASSERT_VALUES_EQUAL(counters->PassiveBytes->Val(), passiveBytes);
    UNIT_ASSERT_VALUES_EQUAL(counters->MemLimitBytes->Val(), 100_MB);

    env->Send(MakeSharedPageCacheId(), TActorId{}, new NMemory::TEvConsumerLimit(NMemory::EMemoryConsumerKind::SharedCache, 6_MB));
    WaitEvent(env, NMemory::EvConsumerLimit);
    LogCounters(counters);
    UNIT_ASSERT_DOUBLES_EQUAL(counters->ActiveBytes->Val(), static_cast<i64>(6_MB), static_cast<i64>(1_MB / 3));
    UNIT_ASSERT_VALUES_EQUAL(counters->ActiveLimitBytes->Val(), 6_MB);
    UNIT_ASSERT_VALUES_EQUAL(counters->PassiveBytes->Val(), passiveBytes);
    UNIT_ASSERT_VALUES_EQUAL(counters->MemLimitBytes->Val(), 6_MB);

    env->Send(MakeSharedPageCacheId(), TActorId{}, new NMemory::TEvConsumerLimit(NMemory::EMemoryConsumerKind::SharedCache, 3_MB));
    WaitEvent(env, NMemory::EvConsumerLimit);
    UNIT_ASSERT_DOUBLES_EQUAL(counters->ActiveBytes->Val(), static_cast<i64>(3_MB), static_cast<i64>(1_MB / 3));
    UNIT_ASSERT_VALUES_EQUAL(counters->ActiveLimitBytes->Val(), 3_MB);
    UNIT_ASSERT_VALUES_EQUAL(counters->PassiveBytes->Val(), passiveBytes);
    UNIT_ASSERT_VALUES_EQUAL(counters->MemLimitBytes->Val(), 3_MB);

    env->Send(MakeSharedPageCacheId(), TActorId{}, new NMemory::TEvConsumerLimit(NMemory::EMemoryConsumerKind::SharedCache, 0_MB));
    WaitEvent(env, NMemory::EvConsumerLimit);
    UNIT_ASSERT_VALUES_EQUAL(counters->ActiveBytes->Val(), 0_MB);
    UNIT_ASSERT_VALUES_EQUAL(counters->ActiveLimitBytes->Val(), 0_MB);
    UNIT_ASSERT_VALUES_EQUAL(counters->PassiveBytes->Val(), passiveBytes);
    UNIT_ASSERT_VALUES_EQUAL(counters->MemLimitBytes->Val(), 0_MB);
}

Y_UNIT_TEST(Limits_Config) {
    TMyEnvBase env;
    env->SetLogPriority(NKikimrServices::TABLET_SAUSAGECACHE, NActors::NLog::PRI_TRACE);
    env->SetLogPriority(NKikimrServices::TABLET_EXECUTOR, NActors::NLog::PRI_TRACE);
    env->SetLogPriority(NKikimrServices::TX_DATASHARD, NActors::NLog::PRI_TRACE);
    auto counters = GetSharedPageCounters(env);

    bool bTreeIndex = env->GetAppData().FeatureFlags.GetEnableLocalDBBtreeIndex();
    ui32 passiveBytes = bTreeIndex ? sizeof(TPage) + 27 : 7772;

    env.FireDummyTablet(ui32(NFake::TDummy::EFlg::Comp));
    env.SendSync(new NFake::TEvExecute{ new TTxInitSchema() });

    SetupSharedCache(env);

    // write 300 rows, each ~100KB (~30MB)
    for (i64 key = 0; key < 300; ++key) {
        TString value(size_t(100 * 1024), char('a' + key % 26));
        env.SendSync(new NFake::TEvExecute{ new TTxWriteRow(key, std::move(value)) });
    }

    Cerr << "...compacting" << Endl;
    env.SendSync(new NFake::TEvCompact(TableId));
    Cerr << "...waiting until compacted" << Endl;
    env.WaitFor<NFake::TEvCompacted>();

    TRetriedCounters retried;
    for (i64 key = 0; key < 100; ++key) {
        DoReadRows(env, new TTxReadRows(key, retried));
    }
    LogCounters(counters);
    UNIT_ASSERT_VALUES_EQUAL(counters->LoadInFlyBytes->Val(), 0);
    UNIT_ASSERT_DOUBLES_EQUAL(counters->ActiveBytes->Val(), static_cast<i64>(8_MB), static_cast<i64>(1_MB / 3)); // 2 full layers (fresh & staging)
    UNIT_ASSERT_VALUES_EQUAL(counters->ActiveLimitBytes->Val(), 8_MB);
    UNIT_ASSERT_VALUES_EQUAL(counters->PassiveBytes->Val(), passiveBytes);
    UNIT_ASSERT_VALUES_EQUAL(counters->ConfigLimitBytes->Val(), 8_MB);

    SetupSharedCache(env, 100_MB);
    LogCounters(counters);
    UNIT_ASSERT_DOUBLES_EQUAL(counters->ActiveBytes->Val(), static_cast<i64>(8_MB), static_cast<i64>(1_MB / 3));
    UNIT_ASSERT_VALUES_EQUAL(counters->ActiveLimitBytes->Val(), 8_MB);
    UNIT_ASSERT_VALUES_EQUAL(counters->PassiveBytes->Val(), passiveBytes);
    UNIT_ASSERT_VALUES_EQUAL(counters->ConfigLimitBytes->Val(), 100_MB);

    SetupSharedCache(env, 2_MB);
    LogCounters(counters);
    UNIT_ASSERT_DOUBLES_EQUAL(counters->ActiveBytes->Val(), static_cast<i64>(2_MB), static_cast<i64>(1_MB / 3));
    UNIT_ASSERT_VALUES_EQUAL(counters->ActiveLimitBytes->Val(), 2_MB);
    UNIT_ASSERT_VALUES_EQUAL(counters->PassiveBytes->Val(), passiveBytes);
    UNIT_ASSERT_VALUES_EQUAL(counters->ConfigLimitBytes->Val(), 2_MB);

    env->Send(MakeSharedPageCacheId(), TActorId{}, new NMemory::TEvConsumerLimit(NMemory::EMemoryConsumerKind::SharedCache, 1_MB));
    WaitEvent(env, NMemory::EvConsumerLimit);
    UNIT_ASSERT_DOUBLES_EQUAL(counters->ActiveBytes->Val(), static_cast<i64>(1_MB), static_cast<i64>(1_MB / 3));
    UNIT_ASSERT_VALUES_EQUAL(counters->ActiveLimitBytes->Val(), 1_MB);
    UNIT_ASSERT_VALUES_EQUAL(counters->PassiveBytes->Val(), passiveBytes);
    UNIT_ASSERT_VALUES_EQUAL(counters->MemLimitBytes->Val(), 1_MB);
    UNIT_ASSERT_VALUES_EQUAL(counters->ConfigLimitBytes->Val(), 2_MB);

    SetupSharedCache(env, 0_MB);
    LogCounters(counters);
    UNIT_ASSERT_DOUBLES_EQUAL(counters->ActiveBytes->Val(), static_cast<i64>(0_MB), static_cast<i64>(1_MB / 3));
    UNIT_ASSERT_VALUES_EQUAL(counters->ActiveLimitBytes->Val(), 0_MB);
    UNIT_ASSERT_VALUES_EQUAL(counters->PassiveBytes->Val(), passiveBytes);
    UNIT_ASSERT_VALUES_EQUAL(counters->ConfigLimitBytes->Val(), 0_MB);
}

Y_UNIT_TEST(S3FIFO) {
    TMyEnvBase env;
    env->SetLogPriority(NKikimrServices::TABLET_SAUSAGECACHE, NActors::NLog::PRI_TRACE);
    env->SetLogPriority(NKikimrServices::TABLET_EXECUTOR, NActors::NLog::PRI_TRACE);
    env->SetLogPriority(NKikimrServices::TX_DATASHARD, NActors::NLog::PRI_TRACE);
    auto counters = GetSharedPageCounters(env);

    env.FireDummyTablet(ui32(NFake::TDummy::EFlg::Comp));
    env.SendSync(new NFake::TEvExecute{ new TTxInitSchema() });

    SetupSharedCache(env, 8_MB, true);

    // write 100 rows, each ~100KB (~10MB)
    for (i64 key = 0; key < 100; ++key) {
        TString value(size_t(100 * 1024), char('a' + key % 26));
        env.SendSync(new NFake::TEvExecute{ new TTxWriteRow(key, std::move(value)) });
    }

    Cerr << "...compacting" << Endl;
    env.SendSync(new NFake::TEvCompact(TableId));
    Cerr << "...waiting until compacted" << Endl;
    env.WaitFor<NFake::TEvCompacted>();

    LogCounters(counters);
    UNIT_ASSERT_DOUBLES_EQUAL(counters->ActiveBytes->Val(), static_cast<i64>(8_MB), static_cast<i64>(1_MB / 3));
    UNIT_ASSERT_VALUES_EQUAL(counters->PassiveBytes->Val(), sizeof(TPage) + 27);

    TRetriedCounters retried;
    for (i64 key = 99; key >= 0; --key) {
        DoReadRows(env, new TTxReadRows(key, retried));
    }
    LogCounters(counters);
    UNIT_ASSERT_DOUBLES_EQUAL(counters->ActiveBytes->Val(), static_cast<i64>(8_MB), static_cast<i64>(1_MB / 3));
    UNIT_ASSERT_VALUES_EQUAL(retried, (TVector<ui32>{100, 19, 2}));

    RestartAndClearCache(env);

    retried = {};
    for (i64 key = 0; key < 100; ++key) {
        DoReadRows(env, new TTxReadRows(key, retried), true);
    }
    LogCounters(counters);
    UNIT_ASSERT_DOUBLES_EQUAL(counters->ActiveBytes->Val(), static_cast<i64>(8_MB), static_cast<i64>(1_MB / 3));
    UNIT_ASSERT_VALUES_EQUAL(retried, (TVector<ui32>{100, 100, 14, 2}));

    retried = {};
    for (i64 key = 99; key >= 0; --key) {
        DoReadRows(env, new TTxReadRows(key, retried), true);
    }
    LogCounters(counters);
    UNIT_ASSERT_DOUBLES_EQUAL(counters->ActiveBytes->Val(), static_cast<i64>(8_MB), static_cast<i64>(1_MB / 3));
    UNIT_ASSERT_VALUES_EQUAL(retried, (TVector<ui32>{100, 38}));

    retried = {};
    for (i64 key = 99; key >= 0; --key) {
        DoReadRows(env, new TTxReadRows(key, retried), true);
    }
    LogCounters(counters);
    UNIT_ASSERT_DOUBLES_EQUAL(counters->ActiveBytes->Val(), static_cast<i64>(8_MB), static_cast<i64>(1_MB / 3));
    UNIT_ASSERT_VALUES_EQUAL(retried, (TVector<ui32>{100, 59, 2}));

    RestartAndClearCache(env);

    // read some key twice
    retried = {};
    DoReadRows(env, new TTxReadRows(0, retried), true);
    UNIT_ASSERT_VALUES_EQUAL(retried, (TVector<ui32>{1, 1, 1, 1}));

    retried = {};
    DoReadRows(env, new TTxReadRows(0, retried), true);
    UNIT_ASSERT_VALUES_EQUAL(retried, (TVector<ui32>{1}));

    // simulate scan
    retried = {};
    for (i64 key = 1; key < 100; ++key) {
        DoReadRows(env, new TTxReadRows(key, retried), true);
    }
    LogCounters(counters);
    UNIT_ASSERT_DOUBLES_EQUAL(counters->ActiveBytes->Val(), static_cast<i64>(8_MB), static_cast<i64>(1_MB / 3));
    UNIT_ASSERT_VALUES_EQUAL(retried, (TVector<ui32>{99, 99, 13, 1}));

    // read the key again
    retried = {};
    DoReadRows(env, new TTxReadRows(0, retried), true);
    UNIT_ASSERT_VALUES_EQUAL(retried, (TVector<ui32>{1}));

    RestartAndClearCache(env);

    retried = {};
    for (i64 key = 0; key < 100; ++key) {
        DoReadRows(env, new TTxReadRows(key, retried), true);
        DoReadRows(env, new TTxReadRows(key, retried), true);
    }
    LogCounters(counters);
    UNIT_ASSERT_DOUBLES_EQUAL(counters->ActiveBytes->Val(), static_cast<i64>(8_MB), static_cast<i64>(1_MB / 3));
    UNIT_ASSERT_VALUES_EQUAL(retried, (TVector<ui32>{200, 101, 14, 2}));

    retried = {};
    for (i64 key = 0; key < 100; ++key) {
        DoReadRows(env, new TTxReadRows(key, retried), true);
    }
    LogCounters(counters);
    UNIT_ASSERT_DOUBLES_EQUAL(counters->ActiveBytes->Val(), static_cast<i64>(8_MB), static_cast<i64>(1_MB / 3));
    UNIT_ASSERT_VALUES_EQUAL(retried, (TVector<ui32>{100, 28, 4, 1}));
}

Y_UNIT_TEST(BigCache_BTreeIndex) {
    TMyEnvBase env;
    env->SetLogPriority(NKikimrServices::TABLET_SAUSAGECACHE, NActors::NLog::PRI_TRACE);
    env->SetLogPriority(NKikimrServices::TABLET_EXECUTOR, NActors::NLog::PRI_TRACE);
    env->SetLogPriority(NKikimrServices::TX_DATASHARD, NActors::NLog::PRI_TRACE);
    auto counters = GetSharedPageCounters(env);

    env->GetAppData().FeatureFlags.SetEnableLocalDBBtreeIndex(true);
    env.FireDummyTablet(ui32(NFake::TDummy::EFlg::Comp));
    env.SendSync(new NFake::TEvExecute{ new TTxInitSchema() });

    SetupSharedCache(env, 20_MB, true);

    // write 100 rows, each ~100KB (~10MB)
    for (i64 key = 0; key < 100; ++key) {
        TString value(size_t(100 * 1024), char('a' + key % 26));
        env.SendSync(new NFake::TEvExecute{ new TTxWriteRow(key, std::move(value)) });
    }

    Cerr << "...compacting" << Endl;
    env.SendSync(new NFake::TEvCompact(TableId));
    Cerr << "...waiting until compacted" << Endl;
    env.WaitFor<NFake::TEvCompacted>();

    LogCounters(counters);
    UNIT_ASSERT_DOUBLES_EQUAL(counters->ActiveBytes->Val(), static_cast<i64>(10_MB), static_cast<i64>(1_MB / 3));
    UNIT_ASSERT_VALUES_EQUAL(counters->ActivePages->Val(), 118);
    UNIT_ASSERT_DOUBLES_EQUAL(counters->PassiveBytes->Val(), static_cast<i64>(0_MB), static_cast<i64>(1_MB / 3));
    UNIT_ASSERT_VALUES_EQUAL(counters->PassivePages->Val(), 0);
    UNIT_ASSERT_DOUBLES_EQUAL(counters->CacheHitBytes->Val(), static_cast<i64>(0_MB), static_cast<i64>(1_MB / 3));
    UNIT_ASSERT_VALUES_EQUAL(counters->CacheHitPages->Val(), 0);
    UNIT_ASSERT_DOUBLES_EQUAL(counters->CacheMissBytes->Val(), static_cast<i64>(0_MB), static_cast<i64>(1_MB / 3));
    UNIT_ASSERT_VALUES_EQUAL(counters->CacheMissPages->Val(), 0);

    TRetriedCounters retried;
    for (i64 key = 99; key >= 0; --key) {
        DoReadRows(env, new TTxReadRows(key, retried));
    }
    LogCounters(counters);
    UNIT_ASSERT_VALUES_EQUAL(retried, (TVector<ui32>{100}));
    UNIT_ASSERT_DOUBLES_EQUAL(counters->ActiveBytes->Val(), static_cast<i64>(10_MB), static_cast<i64>(1_MB / 3));
    UNIT_ASSERT_VALUES_EQUAL(counters->ActivePages->Val(), 118);
    UNIT_ASSERT_DOUBLES_EQUAL(counters->PassiveBytes->Val(), static_cast<i64>(0_MB), static_cast<i64>(1_MB / 3));
    UNIT_ASSERT_VALUES_EQUAL(counters->PassivePages->Val(), 0);
    UNIT_ASSERT_DOUBLES_EQUAL(counters->CacheHitBytes->Val(), static_cast<i64>(0_MB), static_cast<i64>(1_MB / 3));
    UNIT_ASSERT_VALUES_EQUAL(counters->CacheHitPages->Val(), 0);
    UNIT_ASSERT_DOUBLES_EQUAL(counters->CacheMissBytes->Val(), static_cast<i64>(0_MB), static_cast<i64>(1_MB / 3));
    UNIT_ASSERT_VALUES_EQUAL(counters->CacheMissPages->Val(), 0);

    RestartAndClearCache(env);
    LogCounters(counters);
    retried = {};
    for (i64 key = 99; key >= 0; --key) {
        DoReadRows(env, new TTxReadRows(key, retried), true);
    }
    LogCounters(counters);
    UNIT_ASSERT_VALUES_EQUAL(retried, (TVector<ui32>{100, 100, 14, 2}));
    UNIT_ASSERT_DOUBLES_EQUAL(counters->ActiveBytes->Val(), static_cast<i64>(10_MB), static_cast<i64>(1_MB / 3));
    UNIT_ASSERT_VALUES_EQUAL(counters->ActivePages->Val(), 118);
    UNIT_ASSERT_DOUBLES_EQUAL(counters->PassiveBytes->Val(), static_cast<i64>(0_MB), static_cast<i64>(1_MB / 3));
    UNIT_ASSERT_VALUES_EQUAL(counters->PassivePages->Val(), 0);
    UNIT_ASSERT_DOUBLES_EQUAL(counters->CacheHitBytes->Val(), static_cast<i64>(0_MB), static_cast<i64>(1_MB / 3));
    UNIT_ASSERT_VALUES_EQUAL(counters->CacheHitPages->Val(), 0);
    UNIT_ASSERT_DOUBLES_EQUAL(counters->CacheMissBytes->Val(), static_cast<i64>(10_MB), static_cast<i64>(1_MB / 3));
    UNIT_ASSERT_VALUES_EQUAL(counters->CacheMissPages->Val(), 118);
}

// Section 3.5: V2 shared cache test.
// V2 parts absorb data/btree pages into EPage::Skip entries, so TMeta only
// declares structural pages. The page collection carries the real page count
// (structural + skip-absorbed) so the shared cache accounts for every page
// saved via TEvSaveCompactedPages. This test exercises the real compaction ->
// shared cache round-trip with V2 enabled.
Y_UNIT_TEST(BigCache_BTreeIndex_V2) {
    TMyEnvBase env;
    env->SetLogPriority(NKikimrServices::TABLET_SAUSAGECACHE, NActors::NLog::PRI_TRACE);
    env->SetLogPriority(NKikimrServices::TABLET_EXECUTOR, NActors::NLog::PRI_TRACE);
    env->SetLogPriority(NKikimrServices::TX_DATASHARD, NActors::NLog::PRI_TRACE);
    auto counters = GetSharedPageCounters(env);

    env->GetAppData().FeatureFlags.SetEnableLocalDBBtreeIndex(true);
    env->GetAppData().FeatureFlags.SetEnableLocalDBBtreeIndexV2(true);
    env.FireDummyTablet(ui32(NFake::TDummy::EFlg::Comp));
    env.SendSync(new NFake::TEvExecute{ new TTxInitSchema() });

    SetupSharedCache(env, 20_MB, true);

    // write 100 rows, each ~100KB (~10MB)
    for (i64 key = 0; key < 100; ++key) {
        TString value(size_t(100 * 1024), char('a' + key % 26));
        env.SendSync(new NFake::TEvExecute{ new TTxWriteRow(key, std::move(value)) });
    }

    Cerr << "...compacting (v2)" << Endl;
    env.SendSync(new NFake::TEvCompact(TableId));
    Cerr << "...waiting until compacted (v2)" << Endl;
    env.WaitFor<NFake::TEvCompacted>();

    LogCounters(counters);
    // The compaction must not crash the shared cache. After compaction all
    // compacted pages are resident (active), nothing passive or evicted.
    UNIT_ASSERT_DOUBLES_EQUAL(counters->PassiveBytes->Val(), static_cast<i64>(0_MB), static_cast<i64>(1_MB / 3));
    UNIT_ASSERT_VALUES_EQUAL(counters->PassivePages->Val(), 0);
    UNIT_ASSERT_VALUES_EQUAL(counters->CacheMissPages->Val(), 0);
    UNIT_ASSERT_GT(counters->ActivePages->Val(), 0);

    // Reads should be served from the resident compacted pages (cache hits).
    TRetriedCounters retried;
    for (i64 key = 99; key >= 0; --key) {
        DoReadRows(env, new TTxReadRows(key, retried));
    }
    LogCounters(counters);
    UNIT_ASSERT_VALUES_EQUAL(retried, (TVector<ui32>{100}));
    UNIT_ASSERT_VALUES_EQUAL(counters->CacheMissPages->Val(), 0);

    // After a cache restart, reads must re-fetch from blob storage and
    // repopulate the cache — the V2 page collection must still declare the
    // right page count so TEvRequest/TEvResult round-trips correctly.
    RestartAndClearCache(env);
    LogCounters(counters);
    retried = {};
    for (i64 key = 99; key >= 0; --key) {
        DoReadRows(env, new TTxReadRows(key, retried), true);
    }
    LogCounters(counters);
    UNIT_ASSERT_GT(counters->CacheMissPages->Val(), 0);
    UNIT_ASSERT_GT(counters->ActivePages->Val(), 0);
}

Y_UNIT_TEST(BTreeIndexV2RequiresBTreeIndex) {
    TMyEnvBase env;

    env->GetAppData().FeatureFlags.SetEnableLocalDBBtreeIndex(false);
    env->GetAppData().FeatureFlags.SetEnableLocalDBBtreeIndexV2(true);
    env->GetAppData().FeatureFlags.SetEnableLocalDBFlatIndex(true);
    env.FireDummyTablet(ui32(NFake::TDummy::EFlg::Comp));
    env.SendSync(new NFake::TEvExecute{ new TTxInitSchema() });
    SetupSharedCache(env, 1_MB, true);

    for (i64 key = 0; key < 10; ++key) {
        env.SendSync(new NFake::TEvExecute{
            new TTxWriteRow(key, TString(1024, char('a' + key))) });
    }

    env.SendSync(new NFake::TEvCompact(TableId));
    env.WaitFor<NFake::TEvCompacted>();

    TRetriedCounters retried;
    for (i64 key = 0; key < 10; ++key) {
        DoReadRows(env, new TTxReadRows(key, retried), true);
    }
    UNIT_ASSERT_VALUES_EQUAL(retried, (TVector<ui32>{10}));
}

//
// Column group integration test: V2 + column groups through compaction,
// shared cache, and reads from multiple page collections.
//
namespace {
    const ui32 GroupsValueColumn2Id = 3;

    struct TTxInitSchemaV2Groups : public ITransaction {
        bool Execute(TTransactionContext& txc, const TActorContext&) override {
            if (txc.DB.GetScheme().GetTableInfo(TableId))
                return true;

            CompactionPolicy->MinBTreeIndexNodeSize = 128;

            txc.DB.Alter()
                .AddTable("test_v2_groups", TableId)
                .AddColumn(TableId, "key", KeyColumnId, NScheme::TInt64::TypeId, false, false)
                .AddColumn(TableId, "val1", ValueColumnId, NScheme::TString::TypeId, false, false)
                .AddColumn(TableId, "val2", GroupsValueColumn2Id, NScheme::TString::TypeId, false, false)
                .AddColumnToKey(TableId, KeyColumnId)
                .SetCompactionPolicy(TableId, *CompactionPolicy);

            // Room 1 for column group 1, using channel 2
            txc.DB.Alter()
                .SetRoom(TableId, 1, 2, {2}, 2)
                .AddFamily(TableId, 1, 1)
                .AddColumnToFamily(TableId, GroupsValueColumn2Id, 1);

            return true;
        }

        void Complete(const TActorContext& ctx) override {
            ctx.Send(ctx.SelfID, new NFake::TEvReturn);
        }

        NLocalDb::TCompactionPolicyPtr CompactionPolicy = NLocalDb::CreateDefaultUserTablePolicy();
    };

    struct TTxWriteTwoValues : public ITransaction {
        i64 Key;
        TString Val1;
        TString Val2;

        TTxWriteTwoValues(i64 key, TString val1, TString val2)
            : Key(key), Val1(std::move(val1)), Val2(std::move(val2))
        {}

        bool Execute(TTransactionContext& txc, const TActorContext&) override {
            const auto key = NScheme::TInt64::TInstance(Key);
            const auto v1 = NScheme::TString::TInstance(Val1);
            const auto v2 = NScheme::TString::TInstance(Val2);
            NTable::TUpdateOp ops[] = {
                { ValueColumnId, NTable::ECellOp::Set, v1 },
                { GroupsValueColumn2Id, NTable::ECellOp::Set, v2 },
            };
            txc.DB.Update(TableId, NTable::ERowOp::Upsert, { key }, ops);
            return true;
        }

        void Complete(const TActorContext& ctx) override {
            ctx.Send(ctx.SelfID, new NFake::TEvReturn);
        }
    };

    struct TTxReadTwoValues : public ITransaction {
        i64 ReadKey;
        bool& Completed;

        TTxReadTwoValues(i64 key, bool& completed)
            : ReadKey(key), Completed(completed)
        {
            Completed = false;
        }

        bool Execute(TTransactionContext& txc, const TActorContext&) override {
            TVector<TRawTypeValue> rawKey;
            rawKey.emplace_back(&ReadKey, sizeof(ReadKey), NScheme::TInt64::TypeId);

            TVector<NTable::TTag> tags = { KeyColumnId, ValueColumnId, GroupsValueColumn2Id };
            NTable::TRowState row;
            return txc.DB.Select(TableId, rawKey, tags, row) != NTable::EReady::Page;
        }

        void Complete(const TActorContext& ctx) override {
            Completed = true;
            ctx.Send(ctx.SelfID, new NFake::TEvReturn);
        }
    };
}

Y_UNIT_TEST(BigCache_BTreeIndex_V2_Groups) {
    TMyEnvBase env;
    env->SetLogPriority(NKikimrServices::TABLET_SAUSAGECACHE, NActors::NLog::PRI_TRACE);
    env->SetLogPriority(NKikimrServices::TABLET_EXECUTOR, NActors::NLog::PRI_TRACE);
    auto counters = GetSharedPageCounters(env);

    env->GetAppData().FeatureFlags.SetEnableLocalDBBtreeIndex(true);
    env->GetAppData().FeatureFlags.SetEnableLocalDBBtreeIndexV2(true);
    env.FireDummyTablet(ui32(NFake::TDummy::EFlg::Comp));
    env.SendSync(new NFake::TEvExecute{ new TTxInitSchemaV2Groups() });

    SetupSharedCache(env, 20_MB, true);

    // Write 100 rows, each with 50KB in group 0 and 50KB in group 1 (~10MB total)
    for (i64 key = 0; key < 100; ++key) {
        TString val1(size_t(50 * 1024), char('a' + key % 26));
        TString val2(size_t(50 * 1024), char('A' + key % 26));
        env.SendSync(new NFake::TEvExecute{
            new TTxWriteTwoValues(key, std::move(val1), std::move(val2)) });
    }

    Cerr << "...compacting (v2 with column groups)" << Endl;
    env.SendSync(new NFake::TEvCompact(TableId));
    Cerr << "...waiting until compacted" << Endl;
    env.WaitFor<NFake::TEvCompacted>();

    LogCounters(counters);
    // Compaction must not crash and all compacted page collections must be
    // accepted by the shared cache.
    UNIT_ASSERT_GT(counters->ActivePages->Val(), 0);
    UNIT_ASSERT_VALUES_EQUAL(counters->CacheMissPages->Val(), 0);

    // Read back both column values — exercises both groups' data pages
    bool readOk = false;
    env.SendSync(new NFake::TEvExecute{ new TTxReadTwoValues(42, readOk) });
    UNIT_ASSERT_C(readOk, "Read of two column values failed after compaction");

    // Re-read — should be served from cache (no retries needed)
    TRetriedCounters retried;
    for (i64 key = 99; key >= 0; --key) {
        DoReadRows(env, new TTxReadRows(key, retried));
    }
    LogCounters(counters);
    UNIT_ASSERT_VALUES_EQUAL(retried, (TVector<ui32>{100}));
    UNIT_ASSERT_VALUES_EQUAL(counters->CacheMissPages->Val(), 0);

    // After a cache restart, reads must still work (page count round-trips correctly)
    RestartAndClearCache(env);
    LogCounters(counters);
    retried = {};
    for (i64 key = 99; key >= 0; --key) {
        DoReadRows(env, new TTxReadRows(key, retried), true);
    }
    LogCounters(counters);
    UNIT_ASSERT_GT(counters->CacheMissPages->Val(), 0);
    UNIT_ASSERT_GT(counters->ActivePages->Val(), 0);
}

Y_UNIT_TEST(BigCache_FlatIndex) {
    TMyEnvBase env;
    env->SetLogPriority(NKikimrServices::TABLET_SAUSAGECACHE, NActors::NLog::PRI_TRACE);
    env->SetLogPriority(NKikimrServices::TABLET_EXECUTOR, NActors::NLog::PRI_TRACE);
    env->SetLogPriority(NKikimrServices::TX_DATASHARD, NActors::NLog::PRI_TRACE);
    auto counters = GetSharedPageCounters(env);

    env->GetAppData().FeatureFlags.SetEnableLocalDBBtreeIndex(false);
    env.FireDummyTablet(ui32(NFake::TDummy::EFlg::Comp));
    env.SendSync(new NFake::TEvExecute{ new TTxInitSchema() });

    SetupSharedCache(env, 20_MB, true);

    // write 100 rows, each ~100KB (~10MB)
    for (i64 key = 0; key < 100; ++key) {
        TString value(size_t(100 * 1024), char('a' + key % 26));
        env.SendSync(new NFake::TEvExecute{ new TTxWriteRow(key, std::move(value)) });
    }

    Cerr << "...compacting" << Endl;
    env.SendSync(new NFake::TEvCompact(TableId));
    Cerr << "...waiting until compacted" << Endl;
    env.WaitFor<NFake::TEvCompacted>();

    LogCounters(counters);
    UNIT_ASSERT_DOUBLES_EQUAL(counters->ActiveBytes->Val(), static_cast<i64>(10_MB), static_cast<i64>(1_MB / 3));
    UNIT_ASSERT_VALUES_EQUAL(counters->ActivePages->Val(), 102);
    UNIT_ASSERT_DOUBLES_EQUAL(counters->PassiveBytes->Val(), static_cast<i64>(0_MB), static_cast<i64>(1_MB / 3));
    UNIT_ASSERT_VALUES_EQUAL(counters->PassivePages->Val(), 0);
    UNIT_ASSERT_DOUBLES_EQUAL(counters->CacheHitBytes->Val(), static_cast<i64>(0_MB), static_cast<i64>(1_MB / 3));
    UNIT_ASSERT_VALUES_EQUAL(counters->CacheHitPages->Val(), 0);
    UNIT_ASSERT_DOUBLES_EQUAL(counters->CacheMissBytes->Val(), static_cast<i64>(0_MB), static_cast<i64>(1_MB / 3));
    UNIT_ASSERT_VALUES_EQUAL(counters->CacheMissPages->Val(), 0);

    TRetriedCounters retried;
    for (i64 key = 99; key >= 0; --key) {
        DoReadRows(env, new TTxReadRows(key, retried));
    }
    LogCounters(counters);
    UNIT_ASSERT_VALUES_EQUAL(retried, (TVector<ui32>{100}));
    UNIT_ASSERT_DOUBLES_EQUAL(counters->ActiveBytes->Val(), static_cast<i64>(10_MB), static_cast<i64>(1_MB / 3));
    UNIT_ASSERT_VALUES_EQUAL(counters->ActivePages->Val(), 102);
    UNIT_ASSERT_DOUBLES_EQUAL(counters->PassiveBytes->Val(), static_cast<i64>(0_MB), static_cast<i64>(1_MB / 3));
    UNIT_ASSERT_VALUES_EQUAL(counters->PassivePages->Val(), 0);
    UNIT_ASSERT_DOUBLES_EQUAL(counters->CacheHitBytes->Val(), static_cast<i64>(0_MB), static_cast<i64>(1_MB / 3));
    UNIT_ASSERT_VALUES_EQUAL(counters->CacheHitPages->Val(), 0);
    UNIT_ASSERT_DOUBLES_EQUAL(counters->CacheMissBytes->Val(), static_cast<i64>(0_MB), static_cast<i64>(1_MB / 3));
    UNIT_ASSERT_VALUES_EQUAL(counters->CacheMissPages->Val(), 0);

    RestartAndClearCache(env);
    LogCounters(counters);
    retried = {};
    for (i64 key = 99; key >= 0; --key) {
        DoReadRows(env, new TTxReadRows(key, retried), true);
    }
    LogCounters(counters);
    UNIT_ASSERT_VALUES_EQUAL(retried, (TVector<ui32>{100, 100}));
    UNIT_ASSERT_DOUBLES_EQUAL(counters->ActiveBytes->Val(), static_cast<i64>(10_MB), static_cast<i64>(1_MB / 3));
    UNIT_ASSERT_VALUES_EQUAL(counters->ActivePages->Val(), 102);
    UNIT_ASSERT_DOUBLES_EQUAL(counters->PassiveBytes->Val(), static_cast<i64>(0_MB), static_cast<i64>(1_MB / 3));
    UNIT_ASSERT_VALUES_EQUAL(counters->PassivePages->Val(), 0);
    UNIT_ASSERT_DOUBLES_EQUAL(counters->CacheHitBytes->Val(), static_cast<i64>(0_MB), static_cast<i64>(1_MB / 3));
    UNIT_ASSERT_VALUES_EQUAL(counters->CacheHitPages->Val(), 0);
    UNIT_ASSERT_DOUBLES_EQUAL(counters->CacheMissBytes->Val(), static_cast<i64>(10_MB), static_cast<i64>(1_MB / 3));
    UNIT_ASSERT_VALUES_EQUAL(counters->CacheMissPages->Val(), 102);
}

Y_UNIT_TEST(MiddleCache_BTreeIndex) {
    TMyEnvBase env;
    env->SetLogPriority(NKikimrServices::TABLET_SAUSAGECACHE, NActors::NLog::PRI_TRACE);
    env->SetLogPriority(NKikimrServices::TABLET_EXECUTOR, NActors::NLog::PRI_TRACE);
    env->SetLogPriority(NKikimrServices::TX_DATASHARD, NActors::NLog::PRI_TRACE);
    auto counters = GetSharedPageCounters(env);

    env->GetAppData().FeatureFlags.SetEnableLocalDBBtreeIndex(true);
    env.FireDummyTablet(ui32(NFake::TDummy::EFlg::Comp));
    env.SendSync(new NFake::TEvExecute{ new TTxInitSchema() });

    SetupSharedCache(env, 8_MB, true);

    // write 100 rows, each ~100KB (~10MB)
    for (i64 key = 0; key < 100; ++key) {
        TString value(size_t(100 * 1024), char('a' + key % 26));
        env.SendSync(new NFake::TEvExecute{ new TTxWriteRow(key, std::move(value)) });
    }

    Cerr << "...compacting" << Endl;
    env.SendSync(new NFake::TEvCompact(TableId));
    Cerr << "...waiting until compacted" << Endl;
    env.WaitFor<NFake::TEvCompacted>();

    LogCounters(counters);
    UNIT_ASSERT_DOUBLES_EQUAL(counters->ActiveBytes->Val(), static_cast<i64>(8_MB), static_cast<i64>(1_MB / 3));
    UNIT_ASSERT_VALUES_EQUAL(counters->ActivePages->Val(), 97);
    UNIT_ASSERT_DOUBLES_EQUAL(counters->PassiveBytes->Val(), static_cast<i64>(0_MB), static_cast<i64>(1_MB / 3));
    UNIT_ASSERT_VALUES_EQUAL(counters->PassivePages->Val(), 1);
    UNIT_ASSERT_DOUBLES_EQUAL(counters->CacheHitBytes->Val(), static_cast<i64>(0_MB), static_cast<i64>(1_MB / 3));
    UNIT_ASSERT_VALUES_EQUAL(counters->CacheHitPages->Val(), 0);
    UNIT_ASSERT_DOUBLES_EQUAL(counters->CacheMissBytes->Val(), static_cast<i64>(0_MB), static_cast<i64>(1_MB / 3));
    UNIT_ASSERT_VALUES_EQUAL(counters->CacheMissPages->Val(), 0);

    TRetriedCounters retried;
    for (i64 key = 99; key >= 0; --key) {
        DoReadRows(env, new TTxReadRows(key, retried));
    }
    LogCounters(counters);
    UNIT_ASSERT_VALUES_EQUAL(retried, (TVector<ui32>{100, 19, 2}));
    UNIT_ASSERT_DOUBLES_EQUAL(counters->ActiveBytes->Val(), static_cast<i64>(8_MB), static_cast<i64>(1_MB / 3));
    UNIT_ASSERT_VALUES_EQUAL(counters->ActivePages->Val(), 97);
    UNIT_ASSERT_DOUBLES_EQUAL(counters->PassiveBytes->Val(), static_cast<i64>(0_MB), static_cast<i64>(1_MB / 3));
    UNIT_ASSERT_VALUES_EQUAL(counters->PassivePages->Val(), 1);
    UNIT_ASSERT_DOUBLES_EQUAL(counters->CacheHitBytes->Val(), static_cast<i64>(0_MB), static_cast<i64>(1_MB / 3));
    UNIT_ASSERT_VALUES_EQUAL(counters->CacheHitPages->Val(), 0);
    UNIT_ASSERT_DOUBLES_EQUAL(counters->CacheMissBytes->Val(), static_cast<i64>(2_MB), static_cast<i64>(1_MB / 3));
    UNIT_ASSERT_VALUES_EQUAL(counters->CacheMissPages->Val(), 21);

    RestartAndClearCache(env);
    LogCounters(counters);
    retried = {};
    for (i64 key = 99; key >= 0; --key) {
        DoReadRows(env, new TTxReadRows(key, retried), true);
    }
    LogCounters(counters);
    UNIT_ASSERT_VALUES_EQUAL(retried, (TVector<ui32>{100, 100, 14, 2}));
    UNIT_ASSERT_DOUBLES_EQUAL(counters->ActiveBytes->Val(), static_cast<i64>(8_MB), static_cast<i64>(1_MB / 3));
    UNIT_ASSERT_VALUES_EQUAL(counters->ActivePages->Val(), 99);
    UNIT_ASSERT_DOUBLES_EQUAL(counters->PassiveBytes->Val(), static_cast<i64>(0_MB), static_cast<i64>(1_MB / 3));
    UNIT_ASSERT_VALUES_EQUAL(counters->PassivePages->Val(), 0);
    UNIT_ASSERT_DOUBLES_EQUAL(counters->CacheHitBytes->Val(), static_cast<i64>(0_MB), static_cast<i64>(1_MB / 3));
    UNIT_ASSERT_VALUES_EQUAL(counters->CacheHitPages->Val(), 0);
    UNIT_ASSERT_DOUBLES_EQUAL(counters->CacheMissBytes->Val(), static_cast<i64>(12_MB), static_cast<i64>(1_MB));
    UNIT_ASSERT_VALUES_EQUAL(counters->CacheMissPages->Val(), 139);
}

Y_UNIT_TEST(MiddleCache_FlatIndex) {
    TMyEnvBase env;
    env->SetLogPriority(NKikimrServices::TABLET_SAUSAGECACHE, NActors::NLog::PRI_TRACE);
    env->SetLogPriority(NKikimrServices::TABLET_EXECUTOR, NActors::NLog::PRI_TRACE);
    env->SetLogPriority(NKikimrServices::TX_DATASHARD, NActors::NLog::PRI_TRACE);
    auto counters = GetSharedPageCounters(env);

    env->GetAppData().FeatureFlags.SetEnableLocalDBBtreeIndex(false);
    env.FireDummyTablet(ui32(NFake::TDummy::EFlg::Comp));
    env.SendSync(new NFake::TEvExecute{ new TTxInitSchema() });

    SetupSharedCache(env, 8_MB, true);

    // write 100 rows, each ~100KB (~10MB)
    for (i64 key = 0; key < 100; ++key) {
        TString value(size_t(100 * 1024), char('a' + key % 26));
        env.SendSync(new NFake::TEvExecute{ new TTxWriteRow(key, std::move(value)) });
    }

    Cerr << "...compacting" << Endl;
    env.SendSync(new NFake::TEvCompact(TableId));
    Cerr << "...waiting until compacted" << Endl;
    env.WaitFor<NFake::TEvCompacted>();

    LogCounters(counters);
    UNIT_ASSERT_DOUBLES_EQUAL(counters->ActiveBytes->Val(), static_cast<i64>(8_MB), static_cast<i64>(1_MB / 3));
    UNIT_ASSERT_VALUES_EQUAL(counters->ActivePages->Val(), 81);
    UNIT_ASSERT_DOUBLES_EQUAL(counters->PassiveBytes->Val(), static_cast<i64>(0_MB), static_cast<i64>(1_MB / 3));
    UNIT_ASSERT_VALUES_EQUAL(counters->PassivePages->Val(), 2);
    UNIT_ASSERT_DOUBLES_EQUAL(counters->CacheHitBytes->Val(), static_cast<i64>(0_MB), static_cast<i64>(1_MB / 3));
    UNIT_ASSERT_VALUES_EQUAL(counters->CacheHitPages->Val(), 0);
    UNIT_ASSERT_DOUBLES_EQUAL(counters->CacheMissBytes->Val(), static_cast<i64>(0_MB), static_cast<i64>(1_MB / 3));
    UNIT_ASSERT_VALUES_EQUAL(counters->CacheMissPages->Val(), 0);

    TRetriedCounters retried;
    for (i64 key = 99; key >= 0; --key) {
        DoReadRows(env, new TTxReadRows(key, retried));
    }
    LogCounters(counters);
    UNIT_ASSERT_VALUES_EQUAL(retried, (TVector<ui32>{100, 19}));
    UNIT_ASSERT_DOUBLES_EQUAL(counters->ActiveBytes->Val(), static_cast<i64>(8_MB), static_cast<i64>(1_MB / 3));
    UNIT_ASSERT_VALUES_EQUAL(counters->ActivePages->Val(), 81);
    UNIT_ASSERT_DOUBLES_EQUAL(counters->PassiveBytes->Val(), static_cast<i64>(0_MB), static_cast<i64>(1_MB / 3));
    UNIT_ASSERT_VALUES_EQUAL(counters->PassivePages->Val(), 2);
    UNIT_ASSERT_DOUBLES_EQUAL(counters->CacheHitBytes->Val(), static_cast<i64>(0_MB), static_cast<i64>(1_MB / 3));
    UNIT_ASSERT_VALUES_EQUAL(counters->CacheHitPages->Val(), 0);
    UNIT_ASSERT_DOUBLES_EQUAL(counters->CacheMissBytes->Val(), static_cast<i64>(2_MB), static_cast<i64>(1_MB / 3));
    UNIT_ASSERT_VALUES_EQUAL(counters->CacheMissPages->Val(), 19);

    RestartAndClearCache(env);
    LogCounters(counters);
    retried = {};
    for (i64 key = 99; key >= 0; --key) {
        DoReadRows(env, new TTxReadRows(key, retried), true);
    }
    LogCounters(counters);
    UNIT_ASSERT_VALUES_EQUAL(retried, (TVector<ui32>{100, 100}));
    UNIT_ASSERT_DOUBLES_EQUAL(counters->ActiveBytes->Val(), static_cast<i64>(8_MB), static_cast<i64>(1_MB / 3));
    UNIT_ASSERT_VALUES_EQUAL(counters->ActivePages->Val(), 83);
    UNIT_ASSERT_DOUBLES_EQUAL(counters->PassiveBytes->Val(), static_cast<i64>(0_MB), static_cast<i64>(1_MB / 3));
    UNIT_ASSERT_VALUES_EQUAL(counters->PassivePages->Val(), 0);
    UNIT_ASSERT_DOUBLES_EQUAL(counters->CacheHitBytes->Val(), static_cast<i64>(0_MB), static_cast<i64>(1_MB / 3));
    UNIT_ASSERT_VALUES_EQUAL(counters->CacheHitPages->Val(), 0);
    UNIT_ASSERT_DOUBLES_EQUAL(counters->CacheMissBytes->Val(), static_cast<i64>(12_MB), static_cast<i64>(1_MB));
    UNIT_ASSERT_VALUES_EQUAL(counters->CacheMissPages->Val(), 121);
}

Y_UNIT_TEST(ZeroCache_BTreeIndex) {
    TMyEnvBase env;
    env->SetLogPriority(NKikimrServices::TABLET_SAUSAGECACHE, NActors::NLog::PRI_TRACE);
    env->SetLogPriority(NKikimrServices::TABLET_EXECUTOR, NActors::NLog::PRI_TRACE);
    env->SetLogPriority(NKikimrServices::TX_DATASHARD, NActors::NLog::PRI_TRACE);
    auto counters = GetSharedPageCounters(env);

    env->GetAppData().FeatureFlags.SetEnableLocalDBBtreeIndex(true);
    env.FireDummyTablet(ui32(NFake::TDummy::EFlg::Comp));
    env.SendSync(new NFake::TEvExecute{ new TTxInitSchema() });

    SetupSharedCache(env, 0_MB, true);

    // write 100 rows, each ~100KB (~10MB)
    for (i64 key = 0; key < 100; ++key) {
        TString value(size_t(100 * 1024), char('a' + key % 26));
        env.SendSync(new NFake::TEvExecute{ new TTxWriteRow(key, std::move(value)) });
    }

    Cerr << "...compacting" << Endl;
    env.SendSync(new NFake::TEvCompact(TableId));
    Cerr << "...waiting until compacted" << Endl;
    env.WaitFor<NFake::TEvCompacted>();

    LogCounters(counters);
    UNIT_ASSERT_VALUES_EQUAL(counters->ActiveBytes->Val(), 0_MB);
    UNIT_ASSERT_VALUES_EQUAL(counters->ActivePages->Val(), 0);
    UNIT_ASSERT_DOUBLES_EQUAL(counters->PassiveBytes->Val(), static_cast<i64>(0_MB), static_cast<i64>(1_MB / 3));
    UNIT_ASSERT_VALUES_EQUAL(counters->PassivePages->Val(), 1);
    UNIT_ASSERT_DOUBLES_EQUAL(counters->CacheHitBytes->Val(), static_cast<i64>(0_MB), static_cast<i64>(1_MB / 3));
    UNIT_ASSERT_VALUES_EQUAL(counters->CacheHitPages->Val(), 0);
    UNIT_ASSERT_DOUBLES_EQUAL(counters->CacheMissBytes->Val(), static_cast<i64>(0_MB), static_cast<i64>(1_MB / 3));
    UNIT_ASSERT_VALUES_EQUAL(counters->CacheMissPages->Val(), 0);

    TRetriedCounters retried;
    for (i64 key = 99; key >= 0; --key) {
        DoReadRows(env, new TTxReadRows(key, retried));
    }
    LogCounters(counters);
    UNIT_ASSERT_VALUES_EQUAL(retried, (TVector<ui32>{100, 100, 100, 100, 100}));
    UNIT_ASSERT_VALUES_EQUAL(counters->ActiveBytes->Val(), 0_MB);
    UNIT_ASSERT_VALUES_EQUAL(counters->ActivePages->Val(), 0);
    UNIT_ASSERT_DOUBLES_EQUAL(counters->PassiveBytes->Val(), static_cast<i64>(0_MB), static_cast<i64>(1_MB / 3));
    UNIT_ASSERT_VALUES_EQUAL(counters->PassivePages->Val(), 1);
    UNIT_ASSERT_DOUBLES_EQUAL(counters->CacheHitBytes->Val(), static_cast<i64>(0_MB), static_cast<i64>(1_MB / 3));
    UNIT_ASSERT_VALUES_EQUAL(counters->CacheHitPages->Val(), 0);
    UNIT_ASSERT_DOUBLES_EQUAL(counters->CacheMissBytes->Val(), static_cast<i64>(10_MB), static_cast<i64>(1_MB / 3));
    UNIT_ASSERT_VALUES_EQUAL(counters->CacheMissPages->Val(), 400);

    RestartAndClearCache(env);
    LogCounters(counters);
    retried = {};
    for (i64 key = 99; key >= 0; --key) {
        DoReadRows(env, new TTxReadRows(key, retried), true);
    }
    LogCounters(counters);
    UNIT_ASSERT_VALUES_EQUAL(retried, (TVector<ui32>{100, 100, 100, 100, 100}));
    UNIT_ASSERT_VALUES_EQUAL(counters->ActiveBytes->Val(), 0_MB);
    UNIT_ASSERT_VALUES_EQUAL(counters->ActivePages->Val(), 0);
    UNIT_ASSERT_DOUBLES_EQUAL(counters->PassiveBytes->Val(), static_cast<i64>(0_MB), static_cast<i64>(1_MB / 3));
    UNIT_ASSERT_VALUES_EQUAL(counters->PassivePages->Val(), 1);
    UNIT_ASSERT_DOUBLES_EQUAL(counters->CacheHitBytes->Val(), static_cast<i64>(0_MB), static_cast<i64>(1_MB / 3));
    UNIT_ASSERT_VALUES_EQUAL(counters->CacheHitPages->Val(), 0);
    UNIT_ASSERT_DOUBLES_EQUAL(counters->CacheMissBytes->Val(), static_cast<i64>(20_MB), static_cast<i64>(1_MB / 3));
    UNIT_ASSERT_VALUES_EQUAL(counters->CacheMissPages->Val(), 802);
}

Y_UNIT_TEST(ZeroCache_FlatIndex) {
    TMyEnvBase env;
    env->SetLogPriority(NKikimrServices::TABLET_SAUSAGECACHE, NActors::NLog::PRI_TRACE);
    env->SetLogPriority(NKikimrServices::TABLET_EXECUTOR, NActors::NLog::PRI_TRACE);
    env->SetLogPriority(NKikimrServices::TX_DATASHARD, NActors::NLog::PRI_TRACE);
    auto counters = GetSharedPageCounters(env);

    env->GetAppData().FeatureFlags.SetEnableLocalDBBtreeIndex(false);
    env.FireDummyTablet(ui32(NFake::TDummy::EFlg::Comp));
    env.SendSync(new NFake::TEvExecute{ new TTxInitSchema() });

    SetupSharedCache(env, 0_MB, true);

    // write 100 rows, each ~100KB (~10MB)
    for (i64 key = 0; key < 100; ++key) {
        TString value(size_t(100 * 1024), char('a' + key % 26));
        env.SendSync(new NFake::TEvExecute{ new TTxWriteRow(key, std::move(value)) });
    }

    Cerr << "...compacting" << Endl;
    env.SendSync(new NFake::TEvCompact(TableId));
    Cerr << "...waiting until compacted" << Endl;
    env.WaitFor<NFake::TEvCompacted>();

    LogCounters(counters);
    UNIT_ASSERT_VALUES_EQUAL(counters->ActiveBytes->Val(), 0_MB);
    UNIT_ASSERT_VALUES_EQUAL(counters->ActivePages->Val(), 0);
    UNIT_ASSERT_DOUBLES_EQUAL(counters->PassiveBytes->Val(), static_cast<i64>(0_MB), static_cast<i64>(1_MB / 3));
    UNIT_ASSERT_VALUES_EQUAL(counters->PassivePages->Val(), 2);
    UNIT_ASSERT_DOUBLES_EQUAL(counters->CacheHitBytes->Val(), static_cast<i64>(0_MB), static_cast<i64>(1_MB / 3));
    UNIT_ASSERT_VALUES_EQUAL(counters->CacheHitPages->Val(), 0);
    UNIT_ASSERT_DOUBLES_EQUAL(counters->CacheMissBytes->Val(), static_cast<i64>(0_MB), static_cast<i64>(1_MB / 3));
    UNIT_ASSERT_VALUES_EQUAL(counters->CacheMissPages->Val(), 0);

    TRetriedCounters retried;
    for (i64 key = 99; key >= 0; --key) {
        DoReadRows(env, new TTxReadRows(key, retried));
    }
    LogCounters(counters);
    UNIT_ASSERT_VALUES_EQUAL(retried, (TVector<ui32>{100, 100}));
    UNIT_ASSERT_VALUES_EQUAL(counters->ActiveBytes->Val(), 0_MB);
    UNIT_ASSERT_VALUES_EQUAL(counters->ActivePages->Val(), 0);
    UNIT_ASSERT_DOUBLES_EQUAL(counters->PassiveBytes->Val(), static_cast<i64>(0_MB), static_cast<i64>(1_MB / 3));
    UNIT_ASSERT_VALUES_EQUAL(counters->PassivePages->Val(), 2);
    UNIT_ASSERT_DOUBLES_EQUAL(counters->CacheHitBytes->Val(), static_cast<i64>(0_MB), static_cast<i64>(1_MB / 3));
    UNIT_ASSERT_VALUES_EQUAL(counters->CacheHitPages->Val(), 0);
    UNIT_ASSERT_DOUBLES_EQUAL(counters->CacheMissBytes->Val(), static_cast<i64>(10_MB), static_cast<i64>(1_MB / 3));
    UNIT_ASSERT_VALUES_EQUAL(counters->CacheMissPages->Val(), 100);

    RestartAndClearCache(env);
    LogCounters(counters);
    retried = {};
    for (i64 key = 99; key >= 0; --key) {
        DoReadRows(env, new TTxReadRows(key, retried), true);
    }
    LogCounters(counters);
    UNIT_ASSERT_VALUES_EQUAL(retried, (TVector<ui32>{100, 100}));
    UNIT_ASSERT_VALUES_EQUAL(counters->ActiveBytes->Val(), 0_MB);
    UNIT_ASSERT_VALUES_EQUAL(counters->ActivePages->Val(), 0);
    UNIT_ASSERT_DOUBLES_EQUAL(counters->PassiveBytes->Val(), static_cast<i64>(0_MB), static_cast<i64>(1_MB / 3));
    UNIT_ASSERT_VALUES_EQUAL(counters->PassivePages->Val(), 2);
    UNIT_ASSERT_DOUBLES_EQUAL(counters->CacheHitBytes->Val(), static_cast<i64>(0_MB), static_cast<i64>(1_MB / 3));
    UNIT_ASSERT_VALUES_EQUAL(counters->CacheHitPages->Val(), 0);
    UNIT_ASSERT_DOUBLES_EQUAL(counters->CacheMissBytes->Val(), static_cast<i64>(20_MB), static_cast<i64>(1_MB));
    UNIT_ASSERT_VALUES_EQUAL(counters->CacheMissPages->Val(), 202);
}

Y_UNIT_TEST(TryKeepInMemoryMode_Basics) {
    TMyEnvBase env;
    env->SetLogPriority(NKikimrServices::TABLET_SAUSAGECACHE, NActors::NLog::PRI_TRACE);
    env->SetLogPriority(NKikimrServices::TABLET_EXECUTOR, NActors::NLog::PRI_TRACE);
    env->SetLogPriority(NKikimrServices::TX_DATASHARD, NActors::NLog::PRI_TRACE);
    auto counters = GetSharedPageCounters(env);

    env.FireDummyTablet(ui32(NFake::TDummy::EFlg::Comp));
    SetupSharedCache(env, 10_MB, true);

    env.SendSync(new NFake::TEvExecute{ new TTxInitSchema(TableId, true) });
    // write 100 rows, each ~100KB (~10MB)
    for (i64 key = 0; key < 100; ++key) {
        TString value(size_t(100 * 1024), char('a' + key % 26));
        env.SendSync(new NFake::TEvExecute{ new TTxWriteRow(TableId, key, std::move(value)) });
    }
    Cerr << "...compacting first table" << Endl;
    env.SendSync(new NFake::TEvCompact(TableId));
    Cerr << "...waiting until first table compacted" << Endl;
    env.WaitFor<NFake::TEvCompacted>();

    LogCounters(counters);
    UNIT_ASSERT_DOUBLES_EQUAL(counters->ActiveBytes->Val(), static_cast<i64>(10_MB), static_cast<i64>(1_MB / 3));
    UNIT_ASSERT_VALUES_EQUAL(counters->ActivePages->Val(), 119);
    UNIT_ASSERT_DOUBLES_EQUAL(counters->PassiveBytes->Val(), static_cast<i64>(0_MB), static_cast<i64>(1_MB / 3));
    UNIT_ASSERT_VALUES_EQUAL(counters->PassivePages->Val(), 0);
    UNIT_ASSERT_DOUBLES_EQUAL(counters->CacheHitBytes->Val(), static_cast<i64>(0_MB), static_cast<i64>(1_MB / 3));
    UNIT_ASSERT_VALUES_EQUAL(counters->CacheHitPages->Val(), 0);
    UNIT_ASSERT_DOUBLES_EQUAL(counters->CacheMissBytes->Val(), static_cast<i64>(0_MB), static_cast<i64>(1_MB / 3));
    UNIT_ASSERT_VALUES_EQUAL(counters->CacheMissPages->Val(), 0);
    UNIT_ASSERT_DOUBLES_EQUAL(counters->TargetInMemoryBytes->Val(), static_cast<i64>(10_MB), static_cast<i64>(1_MB / 3));
    UNIT_ASSERT_DOUBLES_EQUAL(counters->ActiveInMemoryBytes->Val(), static_cast<i64>(10_MB), static_cast<i64>(1_MB / 3));

    // make second table to try to preempt first table from cache
    env.SendSync(new NFake::TEvExecute{ new TTxInitSchema(Table2Id, false) });
    // write 100 rows, each ~100KB (~10MB)
    for (i64 key = 0; key < 100; ++key) {
        TString value(size_t(100 * 1024), char('a' + key % 26));
        env.SendSync(new NFake::TEvExecute{ new TTxWriteRow(Table2Id, key, std::move(value)) });
    }
    Cerr << "...compacting second table" << Endl;
    env.SendSync(new NFake::TEvCompact(Table2Id));
    Cerr << "...waiting until second table compacted" << Endl;
    env.WaitFor<NFake::TEvCompacted>();

    TRetriedCounters retried;
    for (i64 key = 99; key >= 0; --key) {
        DoReadRows(env, new TTxReadRows(Table2Id, key, retried), true);
    }
    LogCounters(counters);
    UNIT_ASSERT_VALUES_EQUAL(retried, (TVector<ui32>{100, 98, 13, 1}));
    UNIT_ASSERT_DOUBLES_EQUAL(counters->ActiveBytes->Val(), static_cast<i64>(10_MB), static_cast<i64>(1_MB / 3));
    // Metadata shares the 10 MiB budget, leaving room for one fewer page.
    UNIT_ASSERT_VALUES_EQUAL(counters->ActivePages->Val(), 137);
    CheckCacheUsageWithMetadata(*counters);
    UNIT_ASSERT_DOUBLES_EQUAL(counters->PassiveBytes->Val(), static_cast<i64>(0_MB), static_cast<i64>(1_MB / 3));
    UNIT_ASSERT_VALUES_EQUAL(counters->PassivePages->Val(), 1);
    UNIT_ASSERT_DOUBLES_EQUAL(counters->CacheHitBytes->Val(), static_cast<i64>(0_MB), static_cast<i64>(1_MB / 3));
    UNIT_ASSERT_VALUES_EQUAL(counters->CacheHitPages->Val(), 0);
    UNIT_ASSERT_DOUBLES_EQUAL(counters->CacheMissBytes->Val(), static_cast<i64>(10'000_KB), static_cast<i64>(1_MB / 3));
    UNIT_ASSERT_VALUES_EQUAL(counters->CacheMissPages->Val(), 112);
    UNIT_ASSERT_DOUBLES_EQUAL(counters->TargetInMemoryBytes->Val(), static_cast<i64>(10_MB), static_cast<i64>(1_MB / 3));
    UNIT_ASSERT_DOUBLES_EQUAL(counters->ActiveInMemoryBytes->Val(), static_cast<i64>(10_MB), static_cast<i64>(1_MB / 3));

    // read from in-memory table, should be no more cache misses
    retried = {};
    for (i64 key = 99; key >= 0; --key) {
        DoReadRows(env, new TTxReadRows(TableId, key, retried), true);
    }

    LogCounters(counters);
    UNIT_ASSERT_VALUES_EQUAL(retried, (TVector<ui32>{100}));
    UNIT_ASSERT_DOUBLES_EQUAL(counters->ActiveBytes->Val(), static_cast<i64>(10_MB), static_cast<i64>(1_MB / 3));
    UNIT_ASSERT_VALUES_EQUAL(counters->ActivePages->Val(), 137);
    CheckCacheUsageWithMetadata(*counters);
    UNIT_ASSERT_DOUBLES_EQUAL(counters->PassiveBytes->Val(), static_cast<i64>(0_MB), static_cast<i64>(1_MB / 3));
    UNIT_ASSERT_VALUES_EQUAL(counters->PassivePages->Val(), 1);
    UNIT_ASSERT_DOUBLES_EQUAL(counters->CacheHitBytes->Val(), static_cast<i64>(0_MB), static_cast<i64>(1_MB / 3));
    UNIT_ASSERT_VALUES_EQUAL(counters->CacheHitPages->Val(), 0);
    UNIT_ASSERT_DOUBLES_EQUAL(counters->CacheMissBytes->Val(), static_cast<i64>(10'000_KB), static_cast<i64>(1_MB / 3));
    UNIT_ASSERT_VALUES_EQUAL(counters->CacheMissPages->Val(), 112);
    UNIT_ASSERT_DOUBLES_EQUAL(counters->TargetInMemoryBytes->Val(), static_cast<i64>(10_MB), static_cast<i64>(1_MB / 3));
    UNIT_ASSERT_DOUBLES_EQUAL(counters->ActiveInMemoryBytes->Val(), static_cast<i64>(10_MB), static_cast<i64>(1_MB / 3));
    UNIT_ASSERT_DOUBLES_EQUAL(counters->CacheMissInMemoryBytes->Val(), static_cast<i64>(0_MB), static_cast<i64>(1_MB / 3));
    UNIT_ASSERT_VALUES_EQUAL(counters->CacheMissInMemoryPages->Val(), 0);

    RestartAndClearCache(env, 10_MB);

    retried = {};
    for (i64 key = 99; key >= 0; --key) {
        env.SendSync(new NFake::TEvExecute{ new TTxReadRows(Table2Id, key, retried) }, true);
    }
    LogCounters(counters);
    UNIT_ASSERT_VALUES_EQUAL(retried, (TVector<ui32>{100, 100, 14, 2}));
    UNIT_ASSERT_DOUBLES_EQUAL(counters->ActiveBytes->Val(), static_cast<i64>(10_MB), static_cast<i64>(1_MB / 3));
    UNIT_ASSERT_VALUES_EQUAL(counters->ActivePages->Val(), 137);
    CheckCacheUsageWithMetadata(*counters);
    UNIT_ASSERT_DOUBLES_EQUAL(counters->PassiveBytes->Val(), static_cast<i64>(0_MB), static_cast<i64>(1_MB / 3));
    UNIT_ASSERT_VALUES_EQUAL(counters->PassivePages->Val(), 1);
    UNIT_ASSERT_DOUBLES_EQUAL(counters->CacheHitBytes->Val(), static_cast<i64>(0_MB), static_cast<i64>(1_MB / 3));
    UNIT_ASSERT_VALUES_EQUAL(counters->CacheHitPages->Val(), 0);
    UNIT_ASSERT_DOUBLES_EQUAL(counters->CacheMissBytes->Val(), static_cast<i64>(20'000_KB), static_cast<i64>(1_MB / 3));
    UNIT_ASSERT_VALUES_EQUAL(counters->CacheMissPages->Val(), 232);
    UNIT_ASSERT_DOUBLES_EQUAL(counters->TargetInMemoryBytes->Val(), static_cast<i64>(10_MB), static_cast<i64>(1_MB / 3));
    UNIT_ASSERT_DOUBLES_EQUAL(counters->ActiveInMemoryBytes->Val(), static_cast<i64>(10_MB), static_cast<i64>(1_MB / 3));

    // read from in-memory table, should be no more cache misses and all read should be from private cache (no more CacheHit*)
    retried = {};
    for (i64 key = 99; key >= 0; --key) {
        env.SendSync(new NFake::TEvExecute{ new TTxReadRows(TableId, key, retried) }, true);
    }
    LogCounters(counters);
    UNIT_ASSERT_VALUES_EQUAL(retried, (TVector<ui32>{100}));
    UNIT_ASSERT_DOUBLES_EQUAL(counters->ActiveBytes->Val(), static_cast<i64>(10_MB), static_cast<i64>(1_MB / 3));
    UNIT_ASSERT_VALUES_EQUAL(counters->ActivePages->Val(), 137);
    CheckCacheUsageWithMetadata(*counters);
    UNIT_ASSERT_DOUBLES_EQUAL(counters->PassiveBytes->Val(), static_cast<i64>(0_MB), static_cast<i64>(1_MB / 3));
    UNIT_ASSERT_VALUES_EQUAL(counters->PassivePages->Val(), 1);
    UNIT_ASSERT_DOUBLES_EQUAL(counters->CacheHitBytes->Val(), static_cast<i64>(0_MB), static_cast<i64>(1_MB / 3));
    UNIT_ASSERT_VALUES_EQUAL(counters->CacheHitPages->Val(), 0);
    UNIT_ASSERT_DOUBLES_EQUAL(counters->CacheMissBytes->Val(), static_cast<i64>(20'000_KB), static_cast<i64>(1_MB / 3));
    UNIT_ASSERT_VALUES_EQUAL(counters->CacheMissPages->Val(), 232);
    UNIT_ASSERT_DOUBLES_EQUAL(counters->TargetInMemoryBytes->Val(), static_cast<i64>(10_MB), static_cast<i64>(1_MB / 3));
    UNIT_ASSERT_DOUBLES_EQUAL(counters->ActiveInMemoryBytes->Val(), static_cast<i64>(10_MB), static_cast<i64>(1_MB / 3));
    UNIT_ASSERT_DOUBLES_EQUAL(counters->CacheMissInMemoryBytes->Val(), static_cast<i64>(0_MB), static_cast<i64>(1_MB / 3));
    UNIT_ASSERT_VALUES_EQUAL(counters->CacheMissInMemoryPages->Val(), 0);
}

Y_UNIT_TEST(TryKeepInMemoryMode_BTreeIndex_V2) {
    TMyEnvBase env;
    auto counters = GetSharedPageCounters(env);

    env->GetAppData().FeatureFlags.SetEnableLocalDBBtreeIndex(false);
    env->GetAppData().FeatureFlags.SetEnableLocalDBBtreeIndexV2(true);
    env.FireDummyTablet(ui32(NFake::TDummy::EFlg::Comp));
    SetupSharedCache(env, 10_MB, true);

    auto writeAndCompact = [&](ui32 tableId, bool tryKeepInMemory) {
        env.SendSync(new NFake::TEvExecute{ new TTxInitSchema(tableId, tryKeepInMemory) });
        for (i64 key = 0; key < 100; ++key) {
            TString value(size_t(100 * 1024), char('a' + key % 26));
            env.SendSync(new NFake::TEvExecute{ new TTxWriteRow(tableId, key, std::move(value)) });
        }
        env.SendSync(new NFake::TEvCompact(tableId));
        env.WaitFor<NFake::TEvCompacted>();
    };

    writeAndCompact(TableId, true);
    UNIT_ASSERT_DOUBLES_EQUAL(counters->TargetInMemoryBytes->Val(), static_cast<i64>(10_MB), static_cast<i64>(1_MB / 3));
    UNIT_ASSERT_DOUBLES_EQUAL(counters->ActiveInMemoryBytes->Val(), static_cast<i64>(10_MB), static_cast<i64>(1_MB / 3));

    writeAndCompact(Table2Id, false);

    TRetriedCounters retried;
    for (i64 key = 99; key >= 0; --key) {
        DoReadRows(env, new TTxReadRows(Table2Id, key, retried), true);
    }

    retried.clear();
    for (i64 key = 99; key >= 0; --key) {
        DoReadRows(env, new TTxReadRows(TableId, key, retried), true);
    }

    UNIT_ASSERT_VALUES_EQUAL(retried, (TVector<ui32>{100}));
    UNIT_ASSERT_VALUES_EQUAL(counters->CacheMissInMemoryPages->Val(), 0);

    RestartAndClearCache(env, 10_MB);

    retried.clear();
    for (i64 key = 99; key >= 0; --key) {
        DoReadRows(env, new TTxReadRows(Table2Id, key, retried), true);
    }

    retried.clear();
    for (i64 key = 99; key >= 0; --key) {
        DoReadRows(env, new TTxReadRows(TableId, key, retried), true);
    }

    UNIT_ASSERT_VALUES_EQUAL(retried, (TVector<ui32>{100}));
}

Y_UNIT_TEST(TryKeepInMemoryMode_BTreeIndex_V2_Enabling) {
    // Enabling in-memory mode after the part is loaded must load the V2 tree, not just the
    // pages enumerated in meta.
    TMyEnvBase env;
    auto counters = GetSharedPageCounters(env);

    env->GetAppData().FeatureFlags.SetEnableLocalDBBtreeIndex(false);
    env->GetAppData().FeatureFlags.SetEnableLocalDBBtreeIndexV2(true);
    env.FireDummyTablet(ui32(NFake::TDummy::EFlg::Comp));
    SetupSharedCache(env, 10_MB, true);

    env.SendSync(new NFake::TEvExecute{ new TTxInitSchema(TableId, false) });
    // write 100 rows, each ~100KB (~10MB)
    for (i64 key = 0; key < 100; ++key) {
        TString value(size_t(100 * 1024), char('a' + key % 26));
        env.SendSync(new NFake::TEvExecute{ new TTxWriteRow(TableId, key, std::move(value)) });
    }
    env.SendSync(new NFake::TEvCompact(TableId));
    env.WaitFor<NFake::TEvCompacted>();

    // Nothing of the part stays in the cache: the pages must be found by walking the tree.
    RestartAndClearCache(env, 10_MB);
    UNIT_ASSERT_DOUBLES_EQUAL(counters->ActiveInMemoryBytes->Val(), static_cast<i64>(0_MB), static_cast<i64>(1_MB / 3));

    env.SendSync(new NFake::TEvExecute{ new TTxTryKeepInMemory(TableId, true) });

    WaitInFlyDrain(env, counters);

    UNIT_ASSERT_DOUBLES_EQUAL(counters->TargetInMemoryBytes->Val(), static_cast<i64>(10_MB), static_cast<i64>(1_MB / 3));
    UNIT_ASSERT_DOUBLES_EQUAL(counters->ActiveInMemoryBytes->Val(), static_cast<i64>(10_MB), static_cast<i64>(1_MB / 3));

    TRetriedCounters retried;
    for (i64 key = 99; key >= 0; --key) {
        DoReadRows(env, new TTxReadRows(TableId, key, retried), true);
    }

    UNIT_ASSERT_VALUES_EQUAL(retried, (TVector<ui32>{100}));
    UNIT_ASSERT_VALUES_EQUAL(counters->CacheMissInMemoryPages->Val(), 0);
}

Y_UNIT_TEST(TryKeepInMemoryMode_BTreeIndex_V2_AltRoom) {
    // The in-memory group is not the main one, so the B-tree itself belongs to the regular main
    // collection: the tree must still be walked, and its index pages fetched as ordinary pages.
    TMyEnvBase env;
    env->SetLogPriority(NKikimrServices::TABLET_SAUSAGECACHE, NActors::NLog::PRI_TRACE);
    env->SetLogPriority(NKikimrServices::TABLET_EXECUTOR, NActors::NLog::PRI_TRACE);
    env->SetLogPriority(NKikimrServices::TX_DATASHARD, NActors::NLog::PRI_TRACE);
    auto counters = GetSharedPageCounters(env);

    env->GetAppData().FeatureFlags.SetEnableLocalDBBtreeIndex(false);
    env->GetAppData().FeatureFlags.SetEnableLocalDBBtreeIndexV2(true);
    env.FireDummyTablet(ui32(NFake::TDummy::EFlg::Comp));
    SetupSharedCache(env, 12_MB, true);

    env.SendSync(new NFake::TEvExecute{ new TTxInitSchema(TableId, false, {}, EValueRoom::InMemory) });
    // write 100 rows, each ~100KB (~10MB)
    for (i64 key = 0; key < 100; ++key) {
        TString value(size_t(100 * 1024), char('a' + key % 26));
        env.SendSync(new NFake::TEvExecute{ new TTxWriteRow(TableId, key, std::move(value)) });
    }
    env.SendSync(new NFake::TEvCompact(TableId));
    env.WaitFor<NFake::TEvCompacted>();

    // Drop everything the compaction left in the cache: the tree has to be discovered again.
    RestartAndClearCache(env, 12_MB);
    WaitInFlyDrain(env, counters);

    TRetriedCounters retried;
    for (i64 key = 99; key >= 0; --key) {
        DoReadRows(env, new TTxReadRows(TableId, key, retried), true);
    }

    // Reads also touch the key, which lives in the regular main group and is loaded on demand.
    UNIT_ASSERT_VALUES_EQUAL(counters->CacheMissInMemoryPages->Val(), 0);
    UNIT_ASSERT_DOUBLES_EQUAL(counters->TargetInMemoryBytes->Val(), static_cast<i64>(10_MB), static_cast<i64>(1_MB / 3));
    UNIT_ASSERT_DOUBLES_EQUAL(counters->ActiveInMemoryBytes->Val(), static_cast<i64>(10_MB), static_cast<i64>(1_MB / 3));

    // Making the main collection in-memory must restart the already completed alternate-room walk,
    // because its index pages now have to be reloaded into the in-memory tier.
    env->Send(MakeSharedPageCacheId(), TActorId{}, new NMemory::TEvConsumerLimit(NMemory::EMemoryConsumerKind::SharedCache, 0_MB));
    WaitEvent(env, NMemory::EvConsumerLimit);
    env->Send(MakeSharedPageCacheId(), TActorId{}, new NMemory::TEvConsumerLimit(NMemory::EMemoryConsumerKind::SharedCache, 12_MB));
    WaitEvent(env, NMemory::EvConsumerLimit);
    env.SendSync(new NFake::TEvExecute{ new TTxTryKeepInMemory(TableId, true) });
    WakeupSharedCache(env);
    WaitInFlyDrain(env, counters);

    const ui64 missesBeforeRead = counters->CacheMissInMemoryPages->Val();
    for (i64 key = 99; key >= 0; --key) {
        DoReadRows(env, new TTxReadRows(TableId, key, retried), true);
    }
    UNIT_ASSERT_VALUES_EQUAL(counters->CacheMissInMemoryPages->Val(), missesBeforeRead);
}

Y_UNIT_TEST(TryKeepInMemoryMode_BTreeIndex_V2_IndexOnly) {
    // The in-memory group is the main one, so the B-trees of all groups live in the in-memory
    // collection: the tree of the regular group must be preloaded as well, without its data pages.
    TMyEnvBase env;
    env->SetLogPriority(NKikimrServices::TABLET_SAUSAGECACHE, NActors::NLog::PRI_TRACE);
    env->SetLogPriority(NKikimrServices::TABLET_EXECUTOR, NActors::NLog::PRI_TRACE);
    auto counters = GetSharedPageCounters(env);

    env->GetAppData().FeatureFlags.SetEnableLocalDBBtreeIndex(false);
    env->GetAppData().FeatureFlags.SetEnableLocalDBBtreeIndexV2(true);
    env.FireDummyTablet(ui32(NFake::TDummy::EFlg::Comp));
    SetupSharedCache(env, 10_MB, true);

    env.SendSync(new NFake::TEvExecute{ new TTxInitSchema(TableId, true, {}, EValueRoom::Regular) });
    // write 100 rows, each ~100KB (~10MB)
    for (i64 key = 0; key < 100; ++key) {
        TString value(size_t(100 * 1024), char('a' + key % 26));
        env.SendSync(new NFake::TEvExecute{ new TTxWriteRow(TableId, key, std::move(value)) });
    }
    env.SendSync(new NFake::TEvCompact(TableId));
    env.WaitFor<NFake::TEvCompacted>();

    // Drop everything the compaction left in the cache: the trees have to be discovered again.
    RestartAndClearCache(env, 10_MB);
    WaitInFlyDrain(env, counters);

    TRetriedCounters retried;
    for (i64 key = 99; key >= 0; --key) {
        DoReadRows(env, new TTxReadRows(TableId, key, retried), true);
    }

    // The regular group's pages are fetched on demand, but its B-tree is not: no in-memory page
    // may be missed.
    UNIT_ASSERT_VALUES_EQUAL(counters->CacheMissInMemoryPages->Val(), 0);

    // ...and nothing of the regular group is pulled into the in-memory collection: only the pages of
    // the main collection (its own data and all groups' index nodes) are kept there.
    UNIT_ASSERT_LT(counters->ActiveInMemoryBytes->Val(), static_cast<i64>(1_MB));
}

Y_UNIT_TEST(TryKeepInMemoryMode_BTreeIndex_V2_IndexOnlyEnabling) {
    // Same as above, but the main collection becomes in-memory after the part is loaded: enabling it
    // must walk the trees of the other groups too, they live in that collection.
    TMyEnvBase env;
    auto counters = GetSharedPageCounters(env);

    env->GetAppData().FeatureFlags.SetEnableLocalDBBtreeIndex(false);
    env->GetAppData().FeatureFlags.SetEnableLocalDBBtreeIndexV2(true);
    env.FireDummyTablet(ui32(NFake::TDummy::EFlg::Comp));
    SetupSharedCache(env, 10_MB, true);

    env.SendSync(new NFake::TEvExecute{ new TTxInitSchema(TableId, false, {}, EValueRoom::Regular) });
    // write 100 rows, each ~100KB (~10MB)
    for (i64 key = 0; key < 100; ++key) {
        TString value(size_t(100 * 1024), char('a' + key % 26));
        env.SendSync(new NFake::TEvExecute{ new TTxWriteRow(TableId, key, std::move(value)) });
    }
    env.SendSync(new NFake::TEvCompact(TableId));
    env.WaitFor<NFake::TEvCompacted>();

    RestartAndClearCache(env, 10_MB);

    // Keep the main family in memory; the value family stays in its own regular room.
    env.SendSync(new NFake::TEvExecute{ new TTxTryKeepInMemory(TableId, true) });
    WakeupSharedCache(env);
    WaitInFlyDrain(env, counters);

    TRetriedCounters retried;
    for (i64 key = 99; key >= 0; --key) {
        DoReadRows(env, new TTxReadRows(TableId, key, retried), true);
    }

    UNIT_ASSERT_VALUES_EQUAL(counters->CacheMissInMemoryPages->Val(), 0);
}

Y_UNIT_TEST(TryKeepInMemoryMode_BTreeIndex_V2_IndexOnlyReenabling) {
    TMyEnvBase env;
    auto counters = GetSharedPageCounters(env);

    env->GetAppData().FeatureFlags.SetEnableLocalDBBtreeIndex(false);
    env->GetAppData().FeatureFlags.SetEnableLocalDBBtreeIndexV2(true);
    env.FireDummyTablet(ui32(NFake::TDummy::EFlg::Comp));
    SetupSharedCache(env, 10_MB, true);

    env.SendSync(new NFake::TEvExecute{ new TTxInitSchema(TableId, false, {}, EValueRoom::Regular) });
    for (i64 key = 0; key < 100; ++key) {
        TString value(size_t(100 * 1024), char('a' + key % 26));
        env.SendSync(new NFake::TEvExecute{ new TTxWriteRow(TableId, key, std::move(value)) });
    }
    env.SendSync(new NFake::TEvCompact(TableId));
    env.WaitFor<NFake::TEvCompacted>();
    RestartAndClearCache(env, 10_MB);

    env.SendSync(new NFake::TEvExecute{ new TTxTryKeepInMemory(TableId, true) });
    WakeupSharedCache(env);
    WaitInFlyDrain(env, counters);
    env.SendSync(new NFake::TEvExecute{ new TTxTryKeepInMemory(TableId, false) });

    env->Send(MakeSharedPageCacheId(), TActorId{}, new NMemory::TEvConsumerLimit(NMemory::EMemoryConsumerKind::SharedCache, 0_MB));
    WaitEvent(env, NMemory::EvConsumerLimit);
    env->Send(MakeSharedPageCacheId(), TActorId{}, new NMemory::TEvConsumerLimit(NMemory::EMemoryConsumerKind::SharedCache, 10_MB));
    WaitEvent(env, NMemory::EvConsumerLimit);

    env.SendSync(new NFake::TEvExecute{ new TTxTryKeepInMemory(TableId, true) });
    WakeupSharedCache(env);
    WaitInFlyDrain(env, counters);

    const ui64 missesBeforeRead = counters->CacheMissInMemoryPages->Val();
    TRetriedCounters retried;
    for (i64 key = 99; key >= 0; --key) {
        DoReadRows(env, new TTxReadRows(TableId, key, retried), true);
    }

    UNIT_ASSERT_VALUES_EQUAL(counters->CacheMissInMemoryPages->Val(), missesBeforeRead);
}

Y_UNIT_TEST(TryKeepInMemoryMode_BTreeIndex_V2_TinyInFlyLimit) {
    // A tight in-memory in-fly budget must only slow the preload down, not stall it: both the walk and
    // the loader send what fits and are re-driven as the fetches complete.
    TMyEnvBase env;
    auto counters = GetSharedPageCounters(env);
    bool watchFetches = false;
    bool sawSequentialIndexBatch = false;
    auto fetchObserver = env->AddObserver<NBlockIO::TEvFetch>([&](const auto& ev) {
        if (!watchFetches || ev->Get()->Priority != NBlockIO::EPriority::Bulk) {
            return;
        }

        ui64 indexBytes = 0;
        ui32 indexPages = 0;
        TPageOffset previous;
        for (const auto& page : ev->Get()->Pages) {
            if (page.Type != NTable::NPage::EPage::BTreeIndexV2) {
                continue;
            }
            UNIT_ASSERT(page.Offset.IsByteOffset());
            if (indexPages) {
                UNIT_ASSERT_LT(previous.AsByteOffset(), page.Offset.AsByteOffset());
            }
            previous = page.Offset;
            indexBytes += page.Size;
            ++indexPages;
        }
        if (indexPages >= 2) {
            UNIT_ASSERT_LE(indexBytes, NBlockIO::BlockSize);
            sawSequentialIndexBatch = true;
        }
    });

    env->GetAppData().FeatureFlags.SetEnableLocalDBBtreeIndex(false);
    env->GetAppData().FeatureFlags.SetEnableLocalDBBtreeIndexV2(true);
    env.FireDummyTablet(ui32(NFake::TDummy::EFlg::Comp));
    SetupSharedCache(env, 10_MB, true, /*inMemoryInFlyLimit=*/160_KB);

    env.SendSync(new NFake::TEvExecute{ new TTxInitSchema(TableId, true) });
    // write 100 rows, each ~100KB (~10MB)
    for (i64 key = 0; key < 100; ++key) {
        TString value(size_t(100 * 1024), char('a' + key % 26));
        env.SendSync(new NFake::TEvExecute{ new TTxWriteRow(TableId, key, std::move(value)) });
    }
    env.SendSync(new NFake::TEvCompact(TableId));
    env.WaitFor<NFake::TEvCompacted>();

    watchFetches = true;
    RestartAndClearCache(env, 10_MB);
    WaitInFlyDrain(env, counters);
    UNIT_ASSERT(sawSequentialIndexBatch);

    UNIT_ASSERT_DOUBLES_EQUAL(counters->ActiveInMemoryBytes->Val(), static_cast<i64>(10_MB), static_cast<i64>(1_MB / 3));

    TRetriedCounters retried;
    for (i64 key = 99; key >= 0; --key) {
        DoReadRows(env, new TTxReadRows(TableId, key, retried), true);
    }

    UNIT_ASSERT_VALUES_EQUAL(counters->CacheMissInMemoryPages->Val(), 0);
}

Y_UNIT_TEST_TWIN(TryKeepInMemoryMode_BTreeIndex_V2_TableLargerThanMemory, LimitedRatio) {
    // A TryKeepInMemory table larger than its tier: load what fits, park the rest.
    TMyEnvBase env;
    env->SetLogPriority(NKikimrServices::TABLET_SAUSAGECACHE, NActors::NLog::PRI_TRACE);
    env->SetLogPriority(NKikimrServices::TABLET_EXECUTOR, NActors::NLog::PRI_TRACE);
    env->SetLogPriority(NKikimrServices::TX_DATASHARD, NActors::NLog::PRI_TRACE);
    auto counters = GetSharedPageCounters(env);

    env->GetAppData().FeatureFlags.SetEnableLocalDBBtreeIndex(false);
    env->GetAppData().FeatureFlags.SetEnableLocalDBBtreeIndexV2(true);
    env.FireDummyTablet(ui32(NFake::TDummy::EFlg::Comp));
    const ui64 cacheLimit = LimitedRatio ? 32_MB : 2_MB;
    // With a ratio cap the table fits the overall cache, but only 2 MiB is available to its tier.
    SetupSharedCache(env, cacheLimit, true, 0, LimitedRatio ? 0.0625 : 1.0);

    env.SendSync(new NFake::TEvExecute{ new TTxInitSchema(TableId, true) });
    // write 200 rows, each ~100KB (~20MB), ~10x the in-memory tier limit
    for (i64 key = 0; key < 200; ++key) {
        TString value(size_t(100 * 1024), char('a' + key % 26));
        env.SendSync(new NFake::TEvExecute{ new TTxWriteRow(TableId, key, std::move(value)) });
    }
    Cerr << "...compacting table" << Endl;
    env.SendSync(new NFake::TEvCompact(TableId));
    Cerr << "...waiting until table compacted" << Endl;
    env.WaitFor<NFake::TEvCompacted>();

    LogCounters(counters);

    // The shared cache and its in-memory tier must stay within their respective limits.
    UNIT_ASSERT_LE(counters->ActiveBytes->Val(), static_cast<i64>(cacheLimit));
    UNIT_ASSERT_LT(counters->ActiveInMemoryBytes->Val(), static_cast<i64>(2_MB));
    UNIT_ASSERT_GT(counters->TargetInMemoryBytes->Val(), static_cast<i64>(0_MB));

    // Reads must still work: the part is much larger than the cache, so retries are expected.
    TRetriedCounters retried;
    for (i64 key = 199; key >= 0; --key) {
        DoReadRows(env, new TTxReadRows(TableId, key, retried), true);
        UNIT_ASSERT_LE(counters->ActiveInMemoryBytes->Val(), static_cast<i64>(2_MB));
    }

    UNIT_ASSERT_VALUES_EQUAL(retried.at(0), 200);
    UNIT_ASSERT(retried.size() <= 10);
    CheckNoIdlePageFetches(env, counters);
}

Y_UNIT_TEST_TWIN(TryKeepInMemoryMode_TableLargerThanMemory, LimitedRatio) {
    // The same oversized case without the V2 index: the reload/reload-evict hazard lives in the
    // target-versus-capacity pair, so it is not V2 specific.
    TMyEnvBase env;
    env->SetLogPriority(NKikimrServices::TABLET_SAUSAGECACHE, NActors::NLog::PRI_TRACE);
    env->SetLogPriority(NKikimrServices::TABLET_EXECUTOR, NActors::NLog::PRI_TRACE);
    env->SetLogPriority(NKikimrServices::TX_DATASHARD, NActors::NLog::PRI_TRACE);
    auto counters = GetSharedPageCounters(env);

    env.FireDummyTablet(ui32(NFake::TDummy::EFlg::Comp));
    const ui64 cacheLimit = LimitedRatio ? 32_MB : 2_MB;
    SetupSharedCache(env, cacheLimit, true, 0, LimitedRatio ? 0.0625 : 1.0);

    env.SendSync(new NFake::TEvExecute{ new TTxInitSchema(TableId, true) });
    // write 200 rows, each ~100KB (~20MB), ~10x the in-memory tier limit
    for (i64 key = 0; key < 200; ++key) {
        TString value(size_t(100 * 1024), char('a' + key % 26));
        env.SendSync(new NFake::TEvExecute{ new TTxWriteRow(TableId, key, std::move(value)) });
    }
    env.SendSync(new NFake::TEvCompact(TableId));
    env.WaitFor<NFake::TEvCompacted>();

    // The shared cache and its in-memory tier must stay within their respective limits.
    UNIT_ASSERT_LE(counters->ActiveBytes->Val(), static_cast<i64>(cacheLimit));
    UNIT_ASSERT_LT(counters->ActiveInMemoryBytes->Val(), static_cast<i64>(2_MB));
    UNIT_ASSERT_GT(counters->TargetInMemoryBytes->Val(), static_cast<i64>(0_MB));

    // Reads must still work: the part is much larger than the cache, so retries are expected.
    TRetriedCounters retried;
    for (i64 key = 199; key >= 0; --key) {
        DoReadRows(env, new TTxReadRows(TableId, key, retried), true);
        UNIT_ASSERT_LE(counters->ActiveInMemoryBytes->Val(), static_cast<i64>(2_MB));
    }

    UNIT_ASSERT_VALUES_EQUAL(retried.at(0), 200);
    UNIT_ASSERT(retried.size() <= 10);
    CheckNoIdlePageFetches(env, counters);
}

Y_UNIT_TEST(TryKeepInMemoryMode_ReloadEvictedPage_Touched) {
    // Regression: reloading a touched page into a full in-memory tier must not keep evicting partners.
    // Precondition: the table is larger than the in-memory tier, so the tier stays full.
    // Detector: no new evictions while the workload only re-reads already resident pages.
    TMyEnvBase env;
    env->SetLogPriority(NKikimrServices::TABLET_SAUSAGECACHE, NActors::NLog::PRI_TRACE);
    env->SetLogPriority(NKikimrServices::TABLET_EXECUTOR, NActors::NLog::PRI_TRACE);
    env->SetLogPriority(NKikimrServices::TX_DATASHARD, NActors::NLog::PRI_TRACE);
    auto counters = GetSharedPageCounters(env);

    env.FireDummyTablet(ui32(NFake::TDummy::EFlg::Comp));
    SetupSharedCache(env, 2_MB, true);

    env.SendSync(new NFake::TEvExecute{ new TTxInitSchema(TableId, true) });
    // write 200 rows, each ~100KB (~20MB), ~10x the shared cache limit
    for (i64 key = 0; key < 200; ++key) {
        TString value(size_t(100 * 1024), char('a' + key % 26));
        env.SendSync(new NFake::TEvExecute{ new TTxWriteRow(TableId, key, std::move(value)) });
    }
    env.SendSync(new NFake::TEvCompact(TableId));
    env.WaitFor<NFake::TEvCompacted>();

    // The in-memory tier is full: target in-memory reserved exceeds the cache capacity.
    UNIT_ASSERT_GT(counters->TargetInMemoryBytes->Val(), static_cast<i64>(0_MB));
    UNIT_ASSERT_GE(counters->ActiveInMemoryBytes->Val(), static_cast<i64>(2_MB - 1_MB / 2));
    LogCounters(counters);

    // A scan over the table: the first pass populates and exercises the in-memory tier, retries
    // are expected because a part larger than the cache cannot be fully resident.
    TRetriedCounters retried;
    for (i64 key = 199; key >= 0; --key) {
        DoReadRows(env, new TTxReadRows(TableId, key, retried), true);
    }
    LogCounters(counters);
    UNIT_ASSERT_VALUES_EQUAL(retried.at(0), 200);

    // Repeated scans must not turn into runaway eviction churn (the table is ~10x the cache).
    const i64 evictOpsAfterLoad = counters->S3FIFOEvictOps->Val();
    for (ui32 round = 0; round < 20; ++round) {
        retried = {};
        for (i64 key = 199; key >= 0; --key) {
            DoReadRows(env, new TTxReadRows(TableId, key, retried), true);
        }
        UNIT_ASSERT_VALUES_EQUAL(retried.at(0), 200);
        // Each WakeupSharedCache forces a ProcessGCList pass.
        WakeupSharedCache(env);
    }
    LogCounters(counters);

    // Measured steady state is ~1 eviction per reloaded page (~200 per round); allow 3x margin.
    const i64 evictOpsGrowth = counters->S3FIFOEvictOps->Val() - evictOpsAfterLoad;
    UNIT_ASSERT_LE(evictOpsGrowth, static_cast<i64>(20 * 200 * 3));
    UNIT_ASSERT_LE(counters->EvictedPages->Val(), static_cast<i64>(10000));

    // GC passes alone, with no new reads, must not keep evicting: the guard refuses the reload.
    const i64 evictOpsBeforeIdle = counters->S3FIFOEvictOps->Val();
    for (ui32 i = 0; i < 10; ++i) {
        WakeupSharedCache(env);
    }
    UNIT_ASSERT_VALUES_EQUAL(counters->S3FIFOEvictOps->Val(), evictOpsBeforeIdle);
}

Y_UNIT_TEST(TryKeepInMemoryMode_Enabling) {
    TMyEnvBase env;
    env->SetLogPriority(NKikimrServices::TABLET_SAUSAGECACHE, NActors::NLog::PRI_TRACE);
    env->SetLogPriority(NKikimrServices::TABLET_EXECUTOR, NActors::NLog::PRI_TRACE);
    env->SetLogPriority(NKikimrServices::TX_DATASHARD, NActors::NLog::PRI_TRACE);
    auto counters = GetSharedPageCounters(env);

    env.FireDummyTablet(ui32(NFake::TDummy::EFlg::Comp));
    SetupSharedCache(env, 10_MB, true);

    env.SendSync(new NFake::TEvExecute{ new TTxInitSchema(TableId, false) });
    // write 100 rows, each ~100KB (~10MB)
    for (i64 key = 0; key < 100; ++key) {
        TString value(size_t(100 * 1024), char('a' + key % 26));
        env.SendSync(new NFake::TEvExecute{ new TTxWriteRow(TableId, key, std::move(value)) });
    }
    Cerr << "...compacting first table" << Endl;
    env.SendSync(new NFake::TEvCompact(TableId));
    Cerr << "...waiting until first table compacted" << Endl;
    env.WaitFor<NFake::TEvCompacted>();

    LogCounters(counters);
    UNIT_ASSERT_DOUBLES_EQUAL(counters->ActiveBytes->Val(), static_cast<i64>(10_MB), static_cast<i64>(1_MB / 3));
    UNIT_ASSERT_VALUES_EQUAL(counters->ActivePages->Val(), 118);
    UNIT_ASSERT_DOUBLES_EQUAL(counters->PassiveBytes->Val(), static_cast<i64>(0_MB), static_cast<i64>(1_MB / 3));
    UNIT_ASSERT_VALUES_EQUAL(counters->PassivePages->Val(), 0);
    UNIT_ASSERT_DOUBLES_EQUAL(counters->CacheHitBytes->Val(), static_cast<i64>(0_MB), static_cast<i64>(1_MB / 3));
    UNIT_ASSERT_VALUES_EQUAL(counters->CacheHitPages->Val(), 0);
    UNIT_ASSERT_DOUBLES_EQUAL(counters->CacheMissBytes->Val(), static_cast<i64>(0_MB), static_cast<i64>(1_MB / 3));
    UNIT_ASSERT_VALUES_EQUAL(counters->CacheMissPages->Val(), 0);
    UNIT_ASSERT_DOUBLES_EQUAL(counters->TargetInMemoryBytes->Val(), static_cast<i64>(0_MB), static_cast<i64>(1_MB / 3));
    UNIT_ASSERT_DOUBLES_EQUAL(counters->ActiveInMemoryBytes->Val(), static_cast<i64>(0_MB), static_cast<i64>(1_MB / 3));

    // Enable in-memory for first table
    env.SendSync(new NFake::TEvExecute{ new TTxTryKeepInMemory(TableId, true) });

    // make second table to try to preempt first table from cache
    env.SendSync(new NFake::TEvExecute{ new TTxInitSchema(Table2Id, false) });
    // write 100 rows, each ~100KB (~10MB)
    for (i64 key = 0; key < 100; ++key) {
        TString value(size_t(100 * 1024), char('a' + key % 26));
        env.SendSync(new NFake::TEvExecute{ new TTxWriteRow(Table2Id, key, std::move(value)) });
    }
    Cerr << "...compacting second table" << Endl;
    env.SendSync(new NFake::TEvCompact(Table2Id));
    Cerr << "...waiting until second table compacted" << Endl;
    env.WaitFor<NFake::TEvCompacted>();

    TRetriedCounters retried;
    for (i64 key = 99; key >= 0; --key) {
        DoReadRows(env, new TTxReadRows(Table2Id, key, retried), true);
    }
    LogCounters(counters);
    UNIT_ASSERT_VALUES_EQUAL(retried, (TVector<ui32>{100, 98, 13, 1}));
    UNIT_ASSERT_DOUBLES_EQUAL(counters->ActiveBytes->Val(), static_cast<i64>(10_MB), static_cast<i64>(1_MB / 3));
    // Metadata shares the 10 MiB budget, leaving room for one fewer page.
    UNIT_ASSERT_VALUES_EQUAL(counters->ActivePages->Val(), 137);
    CheckCacheUsageWithMetadata(*counters);
    UNIT_ASSERT_DOUBLES_EQUAL(counters->PassiveBytes->Val(), static_cast<i64>(0_MB), static_cast<i64>(1_MB / 3));
    UNIT_ASSERT_VALUES_EQUAL(counters->PassivePages->Val(), 1);
    UNIT_ASSERT_DOUBLES_EQUAL(counters->CacheHitBytes->Val(), static_cast<i64>(0_MB), static_cast<i64>(1_MB / 3));
    UNIT_ASSERT_VALUES_EQUAL(counters->CacheHitPages->Val(), 0);
    UNIT_ASSERT_DOUBLES_EQUAL(counters->CacheMissBytes->Val(), static_cast<i64>(10'000_KB), static_cast<i64>(1_MB / 3));
    UNIT_ASSERT_VALUES_EQUAL(counters->CacheMissPages->Val(), 112);
    UNIT_ASSERT_DOUBLES_EQUAL(counters->TargetInMemoryBytes->Val(), static_cast<i64>(10_MB), static_cast<i64>(1_MB / 3));
    UNIT_ASSERT_DOUBLES_EQUAL(counters->ActiveInMemoryBytes->Val(), static_cast<i64>(10_MB), static_cast<i64>(1_MB / 3));

    // read from in-memory table, should be no more cache misses
    retried = {};
    for (i64 key = 99; key >= 0; --key) {
        DoReadRows(env, new TTxReadRows(TableId, key, retried), true);
    }

    LogCounters(counters);
    UNIT_ASSERT_VALUES_EQUAL(retried, (TVector<ui32>{100}));
    UNIT_ASSERT_DOUBLES_EQUAL(counters->ActiveBytes->Val(), static_cast<i64>(10_MB), static_cast<i64>(1_MB / 3));
    UNIT_ASSERT_VALUES_EQUAL(counters->ActivePages->Val(), 137);
    CheckCacheUsageWithMetadata(*counters);
    UNIT_ASSERT_DOUBLES_EQUAL(counters->PassiveBytes->Val(), static_cast<i64>(0_MB), static_cast<i64>(1_MB / 3));
    UNIT_ASSERT_VALUES_EQUAL(counters->PassivePages->Val(), 1);
    UNIT_ASSERT_DOUBLES_EQUAL(counters->CacheHitBytes->Val(), static_cast<i64>(0_MB), static_cast<i64>(1_MB / 3));
    UNIT_ASSERT_VALUES_EQUAL(counters->CacheHitPages->Val(), 0);
    UNIT_ASSERT_DOUBLES_EQUAL(counters->CacheMissBytes->Val(), static_cast<i64>(10'000_KB), static_cast<i64>(1_MB / 3));
    UNIT_ASSERT_VALUES_EQUAL(counters->CacheMissPages->Val(), 112);
    UNIT_ASSERT_DOUBLES_EQUAL(counters->TargetInMemoryBytes->Val(), static_cast<i64>(10_MB), static_cast<i64>(1_MB / 3));
    UNIT_ASSERT_DOUBLES_EQUAL(counters->ActiveInMemoryBytes->Val(), static_cast<i64>(10_MB), static_cast<i64>(1_MB / 3));
    UNIT_ASSERT_DOUBLES_EQUAL(counters->CacheMissInMemoryBytes->Val(), static_cast<i64>(0_MB), static_cast<i64>(1_MB / 3));
    UNIT_ASSERT_VALUES_EQUAL(counters->CacheMissInMemoryPages->Val(), 0);

    RestartAndClearCache(env, 10_MB);

    retried = {};
    for (i64 key = 99; key >= 0; --key) {
        env.SendSync(new NFake::TEvExecute{ new TTxReadRows(Table2Id, key, retried) }, true);
    }
    LogCounters(counters);
    UNIT_ASSERT_VALUES_EQUAL(retried, (TVector<ui32>{100, 100, 14, 2}));
    UNIT_ASSERT_DOUBLES_EQUAL(counters->ActiveBytes->Val(), static_cast<i64>(10_MB), static_cast<i64>(1_MB / 3));
    UNIT_ASSERT_VALUES_EQUAL(counters->ActivePages->Val(), 137);
    CheckCacheUsageWithMetadata(*counters);
    UNIT_ASSERT_DOUBLES_EQUAL(counters->PassiveBytes->Val(), static_cast<i64>(0_MB), static_cast<i64>(1_MB / 3));
    UNIT_ASSERT_VALUES_EQUAL(counters->PassivePages->Val(), 1);
    UNIT_ASSERT_DOUBLES_EQUAL(counters->CacheHitBytes->Val(), static_cast<i64>(0_MB), static_cast<i64>(1_MB / 3));
    UNIT_ASSERT_VALUES_EQUAL(counters->CacheHitPages->Val(), 0);
    UNIT_ASSERT_DOUBLES_EQUAL(counters->CacheMissBytes->Val(), static_cast<i64>(20'000_KB), static_cast<i64>(1_MB / 3));
    UNIT_ASSERT_VALUES_EQUAL(counters->CacheMissPages->Val(), 232);
    UNIT_ASSERT_DOUBLES_EQUAL(counters->TargetInMemoryBytes->Val(), static_cast<i64>(10_MB), static_cast<i64>(1_MB / 3));
    UNIT_ASSERT_DOUBLES_EQUAL(counters->ActiveInMemoryBytes->Val(), static_cast<i64>(10_MB), static_cast<i64>(1_MB / 3));

    // read from in-memory table, should be preloaded
    retried = {};
    for (i64 key = 99; key >= 0; --key) {
        env.SendSync(new NFake::TEvExecute{ new TTxReadRows(TableId, key, retried) }, true);
    }
    LogCounters(counters);
    UNIT_ASSERT_VALUES_EQUAL(retried, (TVector<ui32>{100}));
    UNIT_ASSERT_DOUBLES_EQUAL(counters->ActiveBytes->Val(), static_cast<i64>(10_MB), static_cast<i64>(1_MB / 3));
    UNIT_ASSERT_VALUES_EQUAL(counters->ActivePages->Val(), 137);
    CheckCacheUsageWithMetadata(*counters);
    UNIT_ASSERT_DOUBLES_EQUAL(counters->PassiveBytes->Val(), static_cast<i64>(0_MB), static_cast<i64>(1_MB / 3));
    UNIT_ASSERT_VALUES_EQUAL(counters->PassivePages->Val(), 1);
    UNIT_ASSERT_DOUBLES_EQUAL(counters->CacheHitBytes->Val(), static_cast<i64>(0_MB), static_cast<i64>(1_MB / 3));
    UNIT_ASSERT_VALUES_EQUAL(counters->CacheHitPages->Val(), 0);
    UNIT_ASSERT_DOUBLES_EQUAL(counters->CacheMissBytes->Val(), static_cast<i64>(20'000_KB), static_cast<i64>(1_MB / 3));
    UNIT_ASSERT_VALUES_EQUAL(counters->CacheMissPages->Val(), 232);
    UNIT_ASSERT_DOUBLES_EQUAL(counters->TargetInMemoryBytes->Val(), static_cast<i64>(10_MB), static_cast<i64>(1_MB / 3));
    UNIT_ASSERT_DOUBLES_EQUAL(counters->ActiveInMemoryBytes->Val(), static_cast<i64>(10_MB), static_cast<i64>(1_MB / 3));
    UNIT_ASSERT_DOUBLES_EQUAL(counters->CacheMissInMemoryBytes->Val(), static_cast<i64>(0_MB), static_cast<i64>(1_MB / 3));
    UNIT_ASSERT_VALUES_EQUAL(counters->CacheMissInMemoryPages->Val(), 0);
}

Y_UNIT_TEST(TryKeepInMemoryMode_Disabling) {
    TMyEnvBase env;
    env->SetLogPriority(NKikimrServices::TABLET_SAUSAGECACHE, NActors::NLog::PRI_TRACE);
    env->SetLogPriority(NKikimrServices::TABLET_EXECUTOR, NActors::NLog::PRI_TRACE);

    env->SetLogPriority(NKikimrServices::TX_DATASHARD, NActors::NLog::PRI_TRACE);
    auto counters = GetSharedPageCounters(env);

    env.FireDummyTablet(ui32(NFake::TDummy::EFlg::Comp));
    SetupSharedCache(env, 10_MB, true);

    env.SendSync(new NFake::TEvExecute{ new TTxInitSchema(TableId, true) });
    // write 100 rows, each ~100KB (~10MB)
    for (i64 key = 0; key < 100; ++key) {
        TString value(size_t(100 * 1024), char('a' + key % 26));
        env.SendSync(new NFake::TEvExecute{ new TTxWriteRow(TableId, key, std::move(value)) });
    }
    Cerr << "...compacting first table" << Endl;
    env.SendSync(new NFake::TEvCompact(TableId));
    Cerr << "...waiting until first table compacted" << Endl;
    env.WaitFor<NFake::TEvCompacted>();

    LogCounters(counters);
    UNIT_ASSERT_DOUBLES_EQUAL(counters->ActiveBytes->Val(), static_cast<i64>(10_MB), static_cast<i64>(1_MB / 3));
    UNIT_ASSERT_VALUES_EQUAL(counters->ActivePages->Val(), 119);
    UNIT_ASSERT_DOUBLES_EQUAL(counters->PassiveBytes->Val(), static_cast<i64>(0_MB), static_cast<i64>(1_MB / 3));
    UNIT_ASSERT_VALUES_EQUAL(counters->PassivePages->Val(), 0);
    UNIT_ASSERT_DOUBLES_EQUAL(counters->CacheHitBytes->Val(), static_cast<i64>(0_MB), static_cast<i64>(1_MB / 3));
    UNIT_ASSERT_VALUES_EQUAL(counters->CacheHitPages->Val(), 0);
    UNIT_ASSERT_DOUBLES_EQUAL(counters->CacheMissBytes->Val(), static_cast<i64>(0_MB), static_cast<i64>(1_MB / 3));
    UNIT_ASSERT_VALUES_EQUAL(counters->CacheMissPages->Val(), 0);
    UNIT_ASSERT_DOUBLES_EQUAL(counters->TargetInMemoryBytes->Val(), static_cast<i64>(10_MB), static_cast<i64>(1_MB / 3));
    UNIT_ASSERT_DOUBLES_EQUAL(counters->ActiveInMemoryBytes->Val(), static_cast<i64>(10_MB), static_cast<i64>(1_MB / 3));

    // Disable in-memory
    env.SendSync(new NFake::TEvExecute{ new TTxTryKeepInMemory(TableId, false) });

    // make second table to try to preempt first table from cache
    env.SendSync(new NFake::TEvExecute{ new TTxInitSchema(Table2Id, false) });
    // write 100 rows, each ~100KB (~10MB)
    for (i64 key = 0; key < 100; ++key) {
        TString value(size_t(100 * 1024), char('a' + key % 26));
        env.SendSync(new NFake::TEvExecute{ new TTxWriteRow(Table2Id, key, std::move(value)) });
    }
    Cerr << "...compacting second table" << Endl;
    env.SendSync(new NFake::TEvCompact(Table2Id));
    Cerr << "...waiting until second table compacted" << Endl;
    env.WaitFor<NFake::TEvCompacted>();

    TRetriedCounters retried;
    for (i64 key = 99; key >= 0; --key) {
        DoReadRows(env, new TTxReadRows(Table2Id, key, retried), true);
    }
    LogCounters(counters);
    UNIT_ASSERT_VALUES_EQUAL(retried, (TVector<ui32>{100}));
    UNIT_ASSERT_DOUBLES_EQUAL(counters->ActiveBytes->Val(), static_cast<i64>(10_MB), static_cast<i64>(1_MB / 3));
    UNIT_ASSERT_VALUES_EQUAL(counters->ActivePages->Val(), 120);
    UNIT_ASSERT_DOUBLES_EQUAL(counters->PassiveBytes->Val(), static_cast<i64>(sizeof(TPage) + 27), static_cast<i64>(1_MB / 3));
    UNIT_ASSERT_VALUES_EQUAL(counters->PassivePages->Val(), 1);
    UNIT_ASSERT_DOUBLES_EQUAL(counters->CacheHitBytes->Val(), static_cast<i64>(0_MB), static_cast<i64>(1_MB / 3));
    UNIT_ASSERT_VALUES_EQUAL(counters->CacheHitPages->Val(), 0);
    UNIT_ASSERT_DOUBLES_EQUAL(counters->CacheMissBytes->Val(), static_cast<i64>(0_MB), static_cast<i64>(1_MB / 3));
    UNIT_ASSERT_VALUES_EQUAL(counters->CacheMissPages->Val(), 0);
    UNIT_ASSERT_DOUBLES_EQUAL(counters->TargetInMemoryBytes->Val(), static_cast<i64>(0_MB), static_cast<i64>(1_MB / 3));
    UNIT_ASSERT_DOUBLES_EQUAL(counters->ActiveInMemoryBytes->Val(), static_cast<i64>(0_MB), static_cast<i64>(1_MB / 3));

    // read from previously-in-memory table, should be preempted
    retried = {};
    for (i64 key = 99; key >= 0; --key) {
        DoReadRows(env, new TTxReadRows(TableId, key, retried), true);
    }

    LogCounters(counters);
    // N.B.: because the sizeof(TPage) increase (112→120)
    // can get one extra retry round and  shifted GC timing
    // one page can stay Evicted (Passive) at the check point, needing an extra I/O.
    UNIT_ASSERT_VALUES_EQUAL(retried, (TVector<ui32>{100, 100, 14, 2, 1}));
    UNIT_ASSERT_DOUBLES_EQUAL(counters->ActiveBytes->Val(), static_cast<i64>(10_MB), static_cast<i64>(1_MB / 3));
    UNIT_ASSERT_VALUES_EQUAL(counters->ActivePages->Val(), 125);
    UNIT_ASSERT_DOUBLES_EQUAL(counters->PassiveBytes->Val(), static_cast<i64>(sizeof(TPage) + 27), static_cast<i64>(1_MB / 3));
    UNIT_ASSERT_VALUES_EQUAL(counters->PassivePages->Val(), 2);
    UNIT_ASSERT_DOUBLES_EQUAL(counters->CacheHitBytes->Val(), static_cast<i64>(0_MB), static_cast<i64>(1_MB / 3));
    UNIT_ASSERT_VALUES_EQUAL(counters->CacheHitPages->Val(), 0);
    UNIT_ASSERT_DOUBLES_EQUAL(counters->CacheMissBytes->Val(), static_cast<i64>(10'000_KB), static_cast<i64>(1_MB / 3));
    UNIT_ASSERT_VALUES_EQUAL(counters->CacheMissPages->Val(), 117);
    UNIT_ASSERT_DOUBLES_EQUAL(counters->TargetInMemoryBytes->Val(), static_cast<i64>(0_MB), static_cast<i64>(1_MB / 3));
    UNIT_ASSERT_DOUBLES_EQUAL(counters->ActiveInMemoryBytes->Val(), static_cast<i64>(0_MB), static_cast<i64>(1_MB / 3));
    UNIT_ASSERT_DOUBLES_EQUAL(counters->CacheMissInMemoryBytes->Val(), static_cast<i64>(0_MB), static_cast<i64>(1_MB / 3));
    UNIT_ASSERT_VALUES_EQUAL(counters->CacheMissInMemoryPages->Val(), 0);

    RestartAndClearCache(env, 10_MB);

    retried = {};
    for (i64 key = 99; key >= 0; --key) {
        env.SendSync(new NFake::TEvExecute{ new TTxReadRows(Table2Id, key, retried) }, true);
    }
    LogCounters(counters);
    UNIT_ASSERT_VALUES_EQUAL(retried, (TVector<ui32>{100, 100, 14, 2}));
    UNIT_ASSERT_DOUBLES_EQUAL(counters->ActiveBytes->Val(), static_cast<i64>(10_MB), static_cast<i64>(1_MB / 3));
    UNIT_ASSERT_VALUES_EQUAL(counters->ActivePages->Val(), 120);
    UNIT_ASSERT_DOUBLES_EQUAL(counters->PassiveBytes->Val(), static_cast<i64>(0_MB), static_cast<i64>(1_MB / 3));
    UNIT_ASSERT_VALUES_EQUAL(counters->PassivePages->Val(), 0);
    UNIT_ASSERT_DOUBLES_EQUAL(counters->CacheHitBytes->Val(), static_cast<i64>(0_MB), static_cast<i64>(1_MB / 3));
    UNIT_ASSERT_VALUES_EQUAL(counters->CacheHitPages->Val(), 0);
    UNIT_ASSERT_DOUBLES_EQUAL(counters->CacheMissBytes->Val(), static_cast<i64>(20'000_KB), static_cast<i64>(1_MB / 3));
    UNIT_ASSERT_VALUES_EQUAL(counters->CacheMissPages->Val(), 237);
    UNIT_ASSERT_DOUBLES_EQUAL(counters->TargetInMemoryBytes->Val(), static_cast<i64>(0_MB), static_cast<i64>(1_MB / 3));
    UNIT_ASSERT_DOUBLES_EQUAL(counters->ActiveInMemoryBytes->Val(), static_cast<i64>(0_MB), static_cast<i64>(1_MB / 3));

    // read from previously-in-memory table, should not be preloaded
    retried = {};
    for (i64 key = 99; key >= 0; --key) {
        env.SendSync(new NFake::TEvExecute{ new TTxReadRows(TableId, key, retried) }, true);
    }
    LogCounters(counters);
    UNIT_ASSERT_VALUES_EQUAL(retried, (TVector<ui32>{100, 100, 14, 2}));
    UNIT_ASSERT_DOUBLES_EQUAL(counters->ActiveBytes->Val(), static_cast<i64>(10_MB), static_cast<i64>(1_MB / 3));
    UNIT_ASSERT_VALUES_EQUAL(counters->ActivePages->Val(), 138);
    UNIT_ASSERT_DOUBLES_EQUAL(counters->PassiveBytes->Val(), static_cast<i64>(0_MB), static_cast<i64>(1_MB / 3));
    UNIT_ASSERT_VALUES_EQUAL(counters->PassivePages->Val(), 0);
    UNIT_ASSERT_DOUBLES_EQUAL(counters->CacheHitBytes->Val(), static_cast<i64>(0_MB), static_cast<i64>(1_MB / 3));
    UNIT_ASSERT_VALUES_EQUAL(counters->CacheHitPages->Val(), 0);
    UNIT_ASSERT_DOUBLES_EQUAL(counters->CacheMissBytes->Val(), static_cast<i64>(29_MB), static_cast<i64>(1_MB / 3));
    UNIT_ASSERT_VALUES_EQUAL(counters->CacheMissPages->Val(), 353);
    UNIT_ASSERT_DOUBLES_EQUAL(counters->TargetInMemoryBytes->Val(), static_cast<i64>(0_MB), static_cast<i64>(1_MB / 3));
    UNIT_ASSERT_DOUBLES_EQUAL(counters->ActiveInMemoryBytes->Val(), static_cast<i64>(0_MB), static_cast<i64>(1_MB / 3));
    UNIT_ASSERT_DOUBLES_EQUAL(counters->CacheMissInMemoryBytes->Val(), static_cast<i64>(0_MB), static_cast<i64>(1_MB / 3));
    UNIT_ASSERT_VALUES_EQUAL(counters->CacheMissInMemoryPages->Val(), 0);
}

Y_UNIT_TEST(TryKeepInMemoryMode_AfterCompaction) {
    TMyEnvBase env;
    env->SetLogPriority(NKikimrServices::TABLET_SAUSAGECACHE, NActors::NLog::PRI_TRACE);
    env->SetLogPriority(NKikimrServices::TABLET_EXECUTOR, NActors::NLog::PRI_TRACE);
    env->SetLogPriority(NKikimrServices::TX_DATASHARD, NActors::NLog::PRI_TRACE);
    auto counters = GetSharedPageCounters(env);

    env.FireDummyTablet(ui32(NFake::TDummy::EFlg::Comp));
    // x2 mem of in-mem table to prevent eviction during compaction
    SetupSharedCache(env, 20_MB, true);

    // count shared cache fetches of data pages of in-mem table
    ui64 inMemFetchesCount = 0;
    auto inMemFetchesObserver = env.Env.AddObserver<NBlockIO::TEvFetch>([&inMemFetchesCount] (const auto& ev) {
        // in-mem table will be created with channel 2
        if (ev->Get()->PageCollection->Label().Channel() == 2) {
            ++inMemFetchesCount;
        }
    });

    auto* firstSchema = new TTxInitSchema(TableId, true, 2);
    firstSchema->CompactionPolicy->InMemForceSizeToSnapshot = Max<ui64>();
    env.SendSync(new NFake::TEvExecute{ firstSchema });
    // write 100 rows, each ~100KB (~10MB)
    for (i64 key = 0; key < 100; ++key) {
        TString value(size_t(100 * 1024), char('a' + key % 26));
        env.SendSync(new NFake::TEvExecute{ new TTxWriteRow(TableId, key, std::move(value)) });
    }
    Cerr << "...compacting first table" << Endl;
    env.SendSync(new NFake::TEvCompact(TableId));
    Cerr << "...waiting until first table gen 0 compacted" << Endl;
    env.WaitFor<NFake::TEvCompacted>();
    env.SendSync(new NFake::TEvCompact(TableId));
    Cerr << "...waiting until first table gen 1 compacted" << Endl;
    env.WaitFor<NFake::TEvCompacted>();
    // generations 2+ are not preserved in memory in the default user table compaction policy
    env.SendSync(new NFake::TEvCompact(TableId));
    Cerr << "...waiting until first table gen 2 compacted" << Endl;
    env.WaitFor<NFake::TEvCompacted>();

    LogCounters(counters);
    UNIT_ASSERT_DOUBLES_EQUAL(counters->ActiveBytes->Val(), static_cast<i64>(20_MB), static_cast<i64>(1_MB / 3));
    UNIT_ASSERT_VALUES_EQUAL(counters->ActivePages->Val(), 242);
    UNIT_ASSERT_DOUBLES_EQUAL(counters->PassiveBytes->Val(), static_cast<i64>(0_MB), static_cast<i64>(1_MB / 3));
    UNIT_ASSERT_VALUES_EQUAL(counters->PassivePages->Val(), 0);
    UNIT_ASSERT_DOUBLES_EQUAL(counters->CacheHitBytes->Val(), static_cast<i64>(20'000_KB), static_cast<i64>(1_MB / 3));
    UNIT_ASSERT_VALUES_EQUAL(counters->CacheHitPages->Val(), 234);
    UNIT_ASSERT_DOUBLES_EQUAL(counters->CacheMissBytes->Val(), static_cast<i64>(0_MB), static_cast<i64>(1_MB / 3));
    UNIT_ASSERT_VALUES_EQUAL(counters->CacheMissPages->Val(), 0);
    UNIT_ASSERT_DOUBLES_EQUAL(counters->TargetInMemoryBytes->Val(), static_cast<i64>(10_MB), static_cast<i64>(1_MB / 3));
    UNIT_ASSERT_DOUBLES_EQUAL(counters->ActiveInMemoryBytes->Val(), static_cast<i64>(10_MB), static_cast<i64>(1_MB / 3));

    // make second table to try to preempt first table from cache
    auto* secondSchema = new TTxInitSchema(Table2Id, false, 3);
    // Preserve the first part's payload size independently of memtable arena capacity
    secondSchema->CompactionPolicy->InMemForceSizeToSnapshot = Max<ui64>();
    secondSchema->CompactionPolicy->InMemForceStepsToSnapshot = (16_MB + 200_KB - 1) / 200_KB;
    env.SendSync(new NFake::TEvExecute{ secondSchema });
    // write 100 rows, each ~200KB (~20MB)
    for (i64 key = 0; key < 100; ++key) {
        TString value(size_t(200 * 1024), char('a' + key % 26));
        env.SendSync(new NFake::TEvExecute{ new TTxWriteRow(Table2Id, key, std::move(value)) });
    }
    Cerr << "...compacting second table" << Endl;
    env.SendSync(new NFake::TEvCompact(Table2Id));
    Cerr << "...waiting until second table compacted" << Endl;
    env.WaitFor<NFake::TEvCompacted>();

    TRetriedCounters retried;
    for (i64 key = 99; key >= 0; --key) {
        DoReadRows(env, new TTxReadRows(Table2Id, key, retried), true);
    }
    LogCounters(counters);
    UNIT_ASSERT_VALUES_EQUAL(retried, (TVector<ui32>{100, 49, 6}));
    UNIT_ASSERT_DOUBLES_EQUAL(counters->ActiveBytes->Val(), static_cast<i64>(20_MB), static_cast<i64>(1_MB / 3));
    UNIT_ASSERT_VALUES_EQUAL(counters->ActivePages->Val(), 183);
    UNIT_ASSERT_DOUBLES_EQUAL(counters->PassiveBytes->Val(), static_cast<i64>(0_MB), static_cast<i64>(1_MB / 3));
    UNIT_ASSERT_VALUES_EQUAL(counters->PassivePages->Val(), 1);
    UNIT_ASSERT_DOUBLES_EQUAL(counters->CacheHitBytes->Val(), static_cast<i64>(26_MB), static_cast<i64>(1_MB / 3));
    UNIT_ASSERT_VALUES_EQUAL(counters->CacheHitPages->Val(), 275);
    UNIT_ASSERT_DOUBLES_EQUAL(counters->CacheMissBytes->Val(), static_cast<i64>(23'000_KB), static_cast<i64>(1_MB / 3));
    UNIT_ASSERT_VALUES_EQUAL(counters->CacheMissPages->Val(), 129);
    UNIT_ASSERT_DOUBLES_EQUAL(counters->TargetInMemoryBytes->Val(), static_cast<i64>(10_MB), static_cast<i64>(1_MB / 3));
    UNIT_ASSERT_DOUBLES_EQUAL(counters->ActiveInMemoryBytes->Val(), static_cast<i64>(10_MB), static_cast<i64>(1_MB / 3));

    // read from in-memory table, should be no more cache misses
    retried = {};
    for (i64 key = 99; key >= 0; --key) {
        DoReadRows(env, new TTxReadRows(TableId, key, retried), true);
    }

    LogCounters(counters);
    UNIT_ASSERT_VALUES_EQUAL(retried, (TVector<ui32>{100}));
    UNIT_ASSERT_DOUBLES_EQUAL(counters->ActiveBytes->Val(), static_cast<i64>(20_MB), static_cast<i64>(1_MB / 3));
    UNIT_ASSERT_VALUES_EQUAL(counters->ActivePages->Val(), 183);
    UNIT_ASSERT_DOUBLES_EQUAL(counters->PassiveBytes->Val(), static_cast<i64>(0_MB), static_cast<i64>(1_MB / 3));
    UNIT_ASSERT_VALUES_EQUAL(counters->PassivePages->Val(), 1);
    UNIT_ASSERT_DOUBLES_EQUAL(counters->CacheHitBytes->Val(), static_cast<i64>(26_MB), static_cast<i64>(1_MB / 3));
    UNIT_ASSERT_VALUES_EQUAL(counters->CacheHitPages->Val(), 275);
    UNIT_ASSERT_DOUBLES_EQUAL(counters->CacheMissBytes->Val(), static_cast<i64>(23'000_KB), static_cast<i64>(1_MB / 3));
    UNIT_ASSERT_VALUES_EQUAL(counters->CacheMissPages->Val(), 129);
    UNIT_ASSERT_DOUBLES_EQUAL(counters->TargetInMemoryBytes->Val(), static_cast<i64>(10_MB), static_cast<i64>(1_MB / 3));
    UNIT_ASSERT_DOUBLES_EQUAL(counters->ActiveInMemoryBytes->Val(), static_cast<i64>(10_MB), static_cast<i64>(1_MB / 3));
    UNIT_ASSERT_DOUBLES_EQUAL(counters->CacheMissInMemoryBytes->Val(), static_cast<i64>(0_MB), static_cast<i64>(1_MB / 3));
    UNIT_ASSERT_VALUES_EQUAL(counters->CacheMissInMemoryPages->Val(), 0);

    // should not be fetches for in-mem table
    UNIT_ASSERT_VALUES_EQUAL(inMemFetchesCount, 0);

    RestartAndClearCache(env, 10_MB);

    // there are some fetches after restart and cache cleaning (the exact number of fetch
    // batches depends on how index and data loads are split)
    UNIT_ASSERT_GT(inMemFetchesCount, 0);
    const ui64 inMemFetchesAfterRestart = inMemFetchesCount;

    // read from regular table, sould be some cache misses
    retried = {};
    for (i64 key = 99; key >= 0; --key) {
        env.SendSync(new NFake::TEvExecute{ new TTxReadRows(Table2Id, key, retried) }, true);
    }
    LogCounters(counters);
    UNIT_ASSERT_VALUES_EQUAL(retried, (TVector<ui32>{100, 100, 14, 2}));
    UNIT_ASSERT_DOUBLES_EQUAL(counters->ActiveBytes->Val(), static_cast<i64>(10_MB), static_cast<i64>(1_MB / 3));
    // Metadata shares the 10 MiB budget, reducing the number of retained index pages.
    UNIT_ASSERT_VALUES_EQUAL(counters->ActivePages->Val(), 136);
    CheckCacheUsageWithMetadata(*counters);
    UNIT_ASSERT_DOUBLES_EQUAL(counters->PassiveBytes->Val(), static_cast<i64>(0_MB), static_cast<i64>(1_MB / 3));
    UNIT_ASSERT_VALUES_EQUAL(counters->PassivePages->Val(), 1);
    UNIT_ASSERT_DOUBLES_EQUAL(counters->CacheHitBytes->Val(), static_cast<i64>(26_MB), static_cast<i64>(1_MB / 3));
    UNIT_ASSERT_VALUES_EQUAL(counters->CacheHitPages->Val(), 275);
    UNIT_ASSERT_DOUBLES_EQUAL(counters->CacheMissBytes->Val(), static_cast<i64>(42_MB), static_cast<i64>(1_MB / 3));
    UNIT_ASSERT_VALUES_EQUAL(counters->CacheMissPages->Val(), 249);
    UNIT_ASSERT_DOUBLES_EQUAL(counters->TargetInMemoryBytes->Val(), static_cast<i64>(10_MB), static_cast<i64>(1_MB / 3));
    UNIT_ASSERT_DOUBLES_EQUAL(counters->ActiveInMemoryBytes->Val(), static_cast<i64>(10_MB), static_cast<i64>(1_MB / 3));

    // read from in-memory table, should be no more cache misses and all read should be from private cache (no more CacheHit*)
    retried = {};
    for (i64 key = 99; key >= 0; --key) {
        env.SendSync(new NFake::TEvExecute{ new TTxReadRows(TableId, key, retried) }, true);
    }
    LogCounters(counters);
    UNIT_ASSERT_VALUES_EQUAL(retried, (TVector<ui32>{100}));
    UNIT_ASSERT_DOUBLES_EQUAL(counters->ActiveBytes->Val(), static_cast<i64>(10_MB), static_cast<i64>(1_MB / 3));
    UNIT_ASSERT_VALUES_EQUAL(counters->ActivePages->Val(), 136);
    CheckCacheUsageWithMetadata(*counters);
    UNIT_ASSERT_DOUBLES_EQUAL(counters->PassiveBytes->Val(), static_cast<i64>(0_MB), static_cast<i64>(1_MB / 3));
    UNIT_ASSERT_VALUES_EQUAL(counters->PassivePages->Val(), 1);
    UNIT_ASSERT_DOUBLES_EQUAL(counters->CacheHitBytes->Val(), static_cast<i64>(26_MB), static_cast<i64>(1_MB / 3));
    UNIT_ASSERT_VALUES_EQUAL(counters->CacheHitPages->Val(), 275);
    UNIT_ASSERT_DOUBLES_EQUAL(counters->CacheMissBytes->Val(), static_cast<i64>(42_MB), static_cast<i64>(1_MB / 3));
    UNIT_ASSERT_VALUES_EQUAL(counters->CacheMissPages->Val(), 249);
    UNIT_ASSERT_DOUBLES_EQUAL(counters->TargetInMemoryBytes->Val(), static_cast<i64>(10_MB), static_cast<i64>(1_MB / 3));
    UNIT_ASSERT_DOUBLES_EQUAL(counters->ActiveInMemoryBytes->Val(), static_cast<i64>(10_MB), static_cast<i64>(1_MB / 3));
    UNIT_ASSERT_DOUBLES_EQUAL(counters->CacheMissInMemoryBytes->Val(), static_cast<i64>(0_MB), static_cast<i64>(1_MB / 3));
    UNIT_ASSERT_VALUES_EQUAL(counters->CacheMissInMemoryPages->Val(), 0);

    // no more fetches
    UNIT_ASSERT_VALUES_EQUAL(inMemFetchesCount, inMemFetchesAfterRestart);
}

}

Y_UNIT_TEST_SUITE(TSharedPageCache_Transactions) {

void BasicSetup(TMyEnvBase& env) {
    env->SetLogPriority(NKikimrServices::TABLET_SAUSAGECACHE, NActors::NLog::PRI_TRACE);
    env->SetLogPriority(NKikimrServices::TABLET_EXECUTOR, NActors::NLog::PRI_TRACE);
    env->SetLogPriority(NKikimrServices::TX_DATASHARD, NActors::NLog::PRI_TRACE);

    env->GetAppData().FeatureFlags.SetEnableLocalDBBtreeIndex(true);
    env.FireDummyTablet(ui32(NFake::TDummy::EFlg::Comp));
    env.SendSync(new NFake::TEvExecute{ new TTxInitSchema() });

    SetupSharedCache(env, 0_MB, true);

    // write 100 rows, each ~100KB (~10MB)
    for (i64 key = 0; key < 100; ++key) {
        TString value(size_t(100 * 1024), char('a' + key % 26));
        env.SendSync(new NFake::TEvExecute{ new TTxWriteRow(key, std::move(value)) });
    }

    Cerr << "...compacting" << Endl;
    env.SendSync(new NFake::TEvCompact(TableId));
    Cerr << "...waiting until compacted" << Endl;
    env.WaitFor<NFake::TEvCompacted>();
}

void ManyPartsSetup(TMyEnvBase& env) {
    env->SetLogPriority(NKikimrServices::TABLET_SAUSAGECACHE, NActors::NLog::PRI_TRACE);
    env->SetLogPriority(NKikimrServices::TABLET_EXECUTOR, NActors::NLog::PRI_TRACE);
    env->SetLogPriority(NKikimrServices::TX_DATASHARD, NActors::NLog::PRI_TRACE);

    env->GetAppData().FeatureFlags.SetEnableLocalDBBtreeIndex(false);
    env.FireDummyTablet(ui32(NFake::TDummy::EFlg::Comp));
    TAutoPtr<TTxInitSchema> initSchema = new TTxInitSchema();
    initSchema->CompactionPolicy = NLocalDb::CreateDefaultUserTablePolicy();
    initSchema->CompactionPolicy->InMemForceStepsToSnapshot = 1;
    for (auto& gen : initSchema->CompactionPolicy->Generations) {
        gen.ExtraCompactionPercent = 0;
        gen.ExtraCompactionMinSize = 100;
        gen.ExtraCompactionExpPercent = 0;
        gen.ExtraCompactionExpMaxSize = 0;
        gen.UpliftPartSize = 0;
    }
    env.SendSync(new NFake::TEvExecute{ initSchema });

    SetupSharedCache(env, 0_MB, true);

    // write 100 rows, each ~100KB (~10MB)
    for (i64 key = 0; key < 100; ++key) {
        TString value(size_t(100 * 1024), char('a' + key % 26));
        env.SendSync(new NFake::TEvExecute{ new TTxWriteRow(key, std::move(value)) });
    }
}

Y_UNIT_TEST(One_Transaction_One_Key) {
    TMyEnvBase env;
    auto counters = GetSharedPageCounters(env);

    BasicSetup(env);

    Cerr << "...making read" << Endl;
    TRetriedCounters retried;
    env.SendSync(new NFake::TEvExecute{ new TTxReadRows(33, retried) });
    LogCounters(counters);
    UNIT_ASSERT_VALUES_EQUAL(retried, (TVector<ui32>{1, 1, 1, 1, 1}));
    UNIT_ASSERT_VALUES_EQUAL(counters->CacheMissPages->Val(), 4);
}

Y_UNIT_TEST(One_Transaction_Two_Keys) {
    TMyEnvBase env;
    auto counters = GetSharedPageCounters(env);

    BasicSetup(env);

    Cerr << "...making read" << Endl;
    TRetriedCounters retried;
    env.SendSync(new NFake::TEvExecute{ new TTxReadRows({33, 66}, retried) });
    LogCounters(counters);
    UNIT_ASSERT_VALUES_EQUAL(retried, (TVector<ui32>{1, 1, 1, 1, 1}));
    UNIT_ASSERT_VALUES_EQUAL(counters->CacheMissPages->Val(), 7);
}

Y_UNIT_TEST(One_Transaction_Two_Keys_Many_Parts) {
    TMyEnvBase env;
    auto counters = GetSharedPageCounters(env);

    ManyPartsSetup(env);

    UNIT_ASSERT_VALUES_EQUAL(counters->CacheMissPages->Val(), 96);

    Cerr << "...making read" << Endl;
    TRetriedCounters retried;
    env.SendSync(new NFake::TEvExecute{ new TTxReadRows({33, 66}, retried) });
    LogCounters(counters);
    UNIT_ASSERT_VALUES_EQUAL(retried, (TVector<ui32>{1, 1}));
    UNIT_ASSERT_VALUES_EQUAL(counters->CacheMissPages->Val(), 98);
}

Y_UNIT_TEST(Two_Transactions_One_Key) {
    TMyEnvBase env;
    auto counters = GetSharedPageCounters(env);

    BasicSetup(env);

    Cerr << "...making read" << Endl;

    TBlockEvents<NSharedCache::TEvRequest> block(env.Env);

    TRetriedCounters retried1, retried2;
    bool completed1, completed2;
    env.SendAsync(new NFake::TEvExecute{ new TTxReadRows({33}, retried1, completed1) });
    env.SendAsync(new NFake::TEvExecute{ new TTxReadRows({33}, retried2, completed2) });

    env.Env.WaitFor("blocked TEvRequest 1", [&]{ return block.size() == 2; }, TDuration::Seconds(10));
    LogCounters(counters);
    UNIT_ASSERT_VALUES_EQUAL(retried1, (TVector<ui32>{1}));
    UNIT_ASSERT_VALUES_EQUAL(retried2, (TVector<ui32>{1}));
    UNIT_ASSERT_VALUES_EQUAL(completed1, false);
    UNIT_ASSERT_VALUES_EQUAL(completed2, false);
    UNIT_ASSERT_VALUES_EQUAL(counters->CacheMissPages->Val(), 0);

    block.Unblock();
    env.Env.WaitFor("blocked TEvRequest 2", [&]{ return block.size() == 2; }, TDuration::Seconds(10));
    LogCounters(counters);
    UNIT_ASSERT_VALUES_EQUAL(retried1, (TVector<ui32>{1, 1}));
    UNIT_ASSERT_VALUES_EQUAL(retried2, (TVector<ui32>{1, 1}));
    UNIT_ASSERT_VALUES_EQUAL(completed1, false);
    UNIT_ASSERT_VALUES_EQUAL(completed2, false);
    UNIT_ASSERT_VALUES_EQUAL(counters->CacheMissPages->Val(), 2);

    block.Unblock();
    env.Env.WaitFor("blocked TEvRequest 3", [&]{ return block.size() == 2; }, TDuration::Seconds(10));
    LogCounters(counters);
    UNIT_ASSERT_VALUES_EQUAL(retried1, (TVector<ui32>{1, 1, 1}));
    UNIT_ASSERT_VALUES_EQUAL(retried2, (TVector<ui32>{1, 1, 1}));
    UNIT_ASSERT_VALUES_EQUAL(completed1, false);
    UNIT_ASSERT_VALUES_EQUAL(completed2, false);
    UNIT_ASSERT_VALUES_EQUAL(counters->CacheMissPages->Val(), 4);

    block.Unblock();
    env.Env.WaitFor("blocked TEvRequest 3", [&]{ return block.size() == 2; }, TDuration::Seconds(10));
    LogCounters(counters);
    UNIT_ASSERT_VALUES_EQUAL(retried1, (TVector<ui32>{1, 1, 1, 1}));
    UNIT_ASSERT_VALUES_EQUAL(retried2, (TVector<ui32>{1, 1, 1, 1}));
    UNIT_ASSERT_VALUES_EQUAL(completed1, false);
    UNIT_ASSERT_VALUES_EQUAL(completed2, false);
    UNIT_ASSERT_VALUES_EQUAL(counters->CacheMissPages->Val(), 6);

    block.Unblock();
    env.Env.WaitFor("blocked TEvRequest 4", [&]{ return completed1 && completed2; }, TDuration::Seconds(10));
    LogCounters(counters);
    UNIT_ASSERT(block.empty());
    UNIT_ASSERT_VALUES_EQUAL(retried1, (TVector<ui32>{1, 1, 1, 1, 1}));
    UNIT_ASSERT_VALUES_EQUAL(retried2, (TVector<ui32>{1, 1, 1, 1, 1}));
    UNIT_ASSERT_VALUES_EQUAL(counters->CacheMissPages->Val(), 8);
}

Y_UNIT_TEST(Two_Transactions_Two_Keys) {
    TMyEnvBase env;
    auto counters = GetSharedPageCounters(env);

    BasicSetup(env);

    Cerr << "...making read" << Endl;

    TBlockEvents<NSharedCache::TEvRequest> block(env.Env);

    TRetriedCounters retried1, retried2;
    bool completed1, completed2;
    env.SendAsync(new NFake::TEvExecute{ new TTxReadRows({33}, retried1, completed1) });
    env.SendAsync(new NFake::TEvExecute{ new TTxReadRows({66}, retried2, completed2) });

    // b-tree index root is common page:
    env.Env.WaitFor("blocked TEvRequest 1", [&]{ return block.size() == 2; }, TDuration::Seconds(10));
    LogCounters(counters);
    UNIT_ASSERT_VALUES_EQUAL(retried1, (TVector<ui32>{1}));
    UNIT_ASSERT_VALUES_EQUAL(retried2, (TVector<ui32>{1}));
    UNIT_ASSERT_VALUES_EQUAL(completed1, false);
    UNIT_ASSERT_VALUES_EQUAL(completed2, false);
    UNIT_ASSERT_VALUES_EQUAL(counters->CacheMissPages->Val(), 0);

    block.Unblock();
    env.Env.WaitFor("blocked TEvRequest 2", [&]{ return block.size() == 2; }, TDuration::Seconds(10));
    LogCounters(counters);
    UNIT_ASSERT_VALUES_EQUAL(retried1, (TVector<ui32>{1, 1}));
    UNIT_ASSERT_VALUES_EQUAL(retried2, (TVector<ui32>{1, 1}));
    UNIT_ASSERT_VALUES_EQUAL(completed1, false);
    UNIT_ASSERT_VALUES_EQUAL(completed2, false);
    UNIT_ASSERT_VALUES_EQUAL(counters->CacheMissPages->Val(), 2);

    block.Unblock();
    env.Env.WaitFor("blocked TEvRequest 3", [&]{ return block.size() == 2; }, TDuration::Seconds(10));
    LogCounters(counters);
    UNIT_ASSERT_VALUES_EQUAL(retried1, (TVector<ui32>{1, 1, 1}));
    UNIT_ASSERT_VALUES_EQUAL(retried2, (TVector<ui32>{1, 1, 1}));
    UNIT_ASSERT_VALUES_EQUAL(completed1, false);
    UNIT_ASSERT_VALUES_EQUAL(completed2, false);
    UNIT_ASSERT_VALUES_EQUAL(counters->CacheMissPages->Val(), 4);

    block.Unblock();
    env.Env.WaitFor("blocked TEvRequest 3", [&]{ return block.size() == 2; }, TDuration::Seconds(10));
    LogCounters(counters);
    UNIT_ASSERT_VALUES_EQUAL(retried1, (TVector<ui32>{1, 1, 1, 1}));
    UNIT_ASSERT_VALUES_EQUAL(retried2, (TVector<ui32>{1, 1, 1, 1}));
    UNIT_ASSERT_VALUES_EQUAL(completed1, false);
    UNIT_ASSERT_VALUES_EQUAL(completed2, false);
    UNIT_ASSERT_VALUES_EQUAL(counters->CacheMissPages->Val(), 6);

    block.Unblock();
    env.Env.WaitFor("blocked TEvRequest 4", [&]{ return completed1 && completed2; }, TDuration::Seconds(10));
    LogCounters(counters);
    UNIT_ASSERT(block.empty());
    UNIT_ASSERT_VALUES_EQUAL(retried1, (TVector<ui32>{1, 1, 1, 1, 1}));
    UNIT_ASSERT_VALUES_EQUAL(retried2, (TVector<ui32>{1, 1, 1, 1, 1}));
    UNIT_ASSERT_VALUES_EQUAL(counters->CacheMissPages->Val(), 8);
}

Y_UNIT_TEST(Compaction) {
    TMyEnvBase env;
    auto counters = GetSharedPageCounters(env);

    BasicSetup(env);

    Cerr << "...making read" << Endl;

    TBlockEvents<NSharedCache::TEvRequest> block(env.Env);

    TRetriedCounters retried;
    bool completed;
    env.SendAsync(new NFake::TEvExecute{ new TTxReadRows({33}, retried, completed) });

    env.Env.WaitFor("blocked TEvRequest 1", [&]{ return block.size() == 1; }, TDuration::Seconds(10));
    LogCounters(counters);
    UNIT_ASSERT_VALUES_EQUAL(retried, (TVector<ui32>{1}));
    UNIT_ASSERT_VALUES_EQUAL(completed, false);
    UNIT_ASSERT_VALUES_EQUAL(counters->CacheMissPages->Val(), 0);

    block.Stop();

    Cerr << "...compacting" << Endl;
    env.SendSync(new NFake::TEvCompact(TableId));
    Cerr << "...waiting until compacted" << Endl;
    env.WaitFor<NFake::TEvCompacted>();

    block.Unblock();

    // page collection invalidation activates waiting transactions:
    env.Env.WaitFor("blocked TEvRequest 2", [&]{ return completed; }, TDuration::Seconds(10));
    LogCounters(counters);
    UNIT_ASSERT_VALUES_EQUAL(retried, (TVector<ui32>{1, 1, 1, 1, 1, 1}));
    UNIT_ASSERT_VALUES_EQUAL(counters->CacheMissPages->Val(), 122);

    env->SimulateSleep(TDuration::Seconds(3));
    // nothing should crash
}

Y_UNIT_TEST(MiddleCache_BTreeIndex_V2) {
    TMyEnvBase env;
    env->SetLogPriority(NKikimrServices::TABLET_SAUSAGECACHE, NActors::NLog::PRI_TRACE);
    env->SetLogPriority(NKikimrServices::TABLET_EXECUTOR, NActors::NLog::PRI_TRACE);
    env->SetLogPriority(NKikimrServices::TX_DATASHARD, NActors::NLog::PRI_TRACE);
    auto counters = GetSharedPageCounters(env);

    env->GetAppData().FeatureFlags.SetEnableLocalDBBtreeIndex(true);
    env->GetAppData().FeatureFlags.SetEnableLocalDBBtreeIndexV2(true);
    env.FireDummyTablet(ui32(NFake::TDummy::EFlg::Comp));
    env.SendSync(new NFake::TEvExecute{ new TTxInitSchema() });

    SetupSharedCache(env, 8_MB, true);

    // write 100 rows, each ~100KB (~10MB)
    for (i64 key = 0; key < 100; ++key) {
        TString value(size_t(100 * 1024), char('a' + key % 26));
        env.SendSync(new NFake::TEvExecute{ new TTxWriteRow(key, std::move(value)) });
    }

    Cerr << "...compacting (v2)" << Endl;
    env.SendSync(new NFake::TEvCompact(TableId));
    Cerr << "...waiting until compacted (v2)" << Endl;
    env.WaitFor<NFake::TEvCompacted>();

    LogCounters(counters);
    // After compaction some pages must be in the active set (fit within 8MB cache).
    // A small number of passive pages is acceptable when data is close to cache limit,
    // matching the V1 MiddleCache behavior (PassivePages=1).
    UNIT_ASSERT_GT(counters->ActivePages->Val(), 0);
    UNIT_ASSERT_LE(counters->PassivePages->Val(), 1);
    UNIT_ASSERT_VALUES_EQUAL(counters->CacheMissPages->Val(), 0);

    TRetriedCounters retried;
    for (i64 key = 99; key >= 0; --key) {
        DoReadRows(env, new TTxReadRows(key, retried));
    }
    LogCounters(counters);
    // With a middling cache (8MB for ~10MB of data), reads cause eviction
    // and retries. The first retry count must be 100 (every read needed a page fetch).
    UNIT_ASSERT_VALUES_EQUAL(retried[0], 100);
    UNIT_ASSERT_GT(counters->ActivePages->Val(), 0);
    UNIT_ASSERT_VALUES_EQUAL(counters->CacheMissPages->Val(), retried[1] + retried[2]);

    RestartAndClearCache(env);
    LogCounters(counters);
    retried = {};
    for (i64 key = 99; key >= 0; --key) {
        DoReadRows(env, new TTxReadRows(key, retried), true);
    }
    LogCounters(counters);
    UNIT_ASSERT_VALUES_EQUAL(retried[0], 100);
    UNIT_ASSERT_GT(counters->ActivePages->Val(), 0);
    // After restart, all pages must be re-fetched from blob storage
    UNIT_ASSERT_GT(counters->CacheMissPages->Val(), 0);
}

Y_UNIT_TEST(ZeroCache_BTreeIndex_V2) {
    TMyEnvBase env;
    env->SetLogPriority(NKikimrServices::TABLET_SAUSAGECACHE, NActors::NLog::PRI_TRACE);
    env->SetLogPriority(NKikimrServices::TABLET_EXECUTOR, NActors::NLog::PRI_TRACE);
    env->SetLogPriority(NKikimrServices::TX_DATASHARD, NActors::NLog::PRI_TRACE);
    auto counters = GetSharedPageCounters(env);

    env->GetAppData().FeatureFlags.SetEnableLocalDBBtreeIndex(true);
    env->GetAppData().FeatureFlags.SetEnableLocalDBBtreeIndexV2(true);
    env.FireDummyTablet(ui32(NFake::TDummy::EFlg::Comp));
    env.SendSync(new NFake::TEvExecute{ new TTxInitSchema() });

    SetupSharedCache(env, 0_MB, true);

    // write 100 rows, each ~100KB (~10MB)
    for (i64 key = 0; key < 100; ++key) {
        TString value(size_t(100 * 1024), char('a' + key % 26));
        env.SendSync(new NFake::TEvExecute{ new TTxWriteRow(key, std::move(value)) });
    }

    Cerr << "...compacting (v2)" << Endl;
    env.SendSync(new NFake::TEvCompact(TableId));
    Cerr << "...waiting until compacted (v2)" << Endl;
    env.WaitFor<NFake::TEvCompacted>();

    LogCounters(counters);
    // No shared cache — nothing resident after compaction.
    // A single passive page (sticky-pinned during compaction) persists, matching V1.
    UNIT_ASSERT_VALUES_EQUAL(counters->ActiveBytes->Val(), 0_MB);
    UNIT_ASSERT_VALUES_EQUAL(counters->ActivePages->Val(), 0);
    UNIT_ASSERT_VALUES_EQUAL(counters->PassivePages->Val(), 1);

    TRetriedCounters retried;
    for (i64 key = 99; key >= 0; --key) {
        DoReadRows(env, new TTxReadRows(key, retried));
    }
    LogCounters(counters);
    // Every read retries many times — no shared cache
    UNIT_ASSERT_VALUES_EQUAL(retried[0], 100);
    UNIT_ASSERT_VALUES_EQUAL(counters->ActiveBytes->Val(), 0_MB);
    UNIT_ASSERT_VALUES_EQUAL(counters->ActivePages->Val(), 0);
    UNIT_ASSERT_VALUES_EQUAL(counters->PassivePages->Val(), 1);

    RestartAndClearCache(env);
    LogCounters(counters);
    retried = {};
    for (i64 key = 99; key >= 0; --key) {
        DoReadRows(env, new TTxReadRows(key, retried), true);
    }
    LogCounters(counters);
    UNIT_ASSERT_VALUES_EQUAL(retried[0], 100);
    UNIT_ASSERT_VALUES_EQUAL(counters->ActiveBytes->Val(), 0_MB);
    UNIT_ASSERT_VALUES_EQUAL(counters->ActivePages->Val(), 0);
    UNIT_ASSERT_VALUES_EQUAL(counters->PassivePages->Val(), 1);
}

}

}
