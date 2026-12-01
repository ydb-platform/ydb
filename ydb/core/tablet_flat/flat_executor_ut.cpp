#include "flat_dbase_sz_env.h"
#include "flat_executor_ut_common.h"
#include "flat_page_blobs.h"
#include "flat_redo_observer.h"
#include "flat_scan_actor.h"
#include "flat_scan_events.h"
#include "util_fmt_abort.h"
#include "shared_cache_counters.h"
#include <ydb/core/base/counters.h>
#include <ydb/core/cms/console/console.h>
#include <ydb/core/tablet/tablet_counters_aggregator.h>
#include <ydb/core/testlib/actors/block_events.h>
#include <ydb/core/testlib/actors/wait_events.h>
#include <ydb/library/testlib/helpers.h>
#include <util/generic/scope.h>

namespace NKikimr {
namespace NTabletFlatExecutor {

    struct TRowsModel {
        enum : ui32  {
            TableId = 101,
            ColumnKeyId = 1,
            ColumnValueId = 20,
            AltFamilyId = 1,
        };

        struct TTxSchema : public ITransaction {

            TTxSchema(TIntrusiveConstPtr<TCompactionPolicy> policy, bool groups = false)
                : Policy(std::move(policy))
                , Groups(groups)
            { }

            bool Execute(TTransactionContext &txc, const TActorContext &) override
            {
                if (txc.DB.GetScheme().GetTableInfo(TableId))
                    return true;

                txc.DB.Alter()
                    .AddTable("test" + ToString(ui32(TableId)), TableId)
                    .AddColumn(TableId, "key", ColumnKeyId, NScheme::TInt64::TypeId, false, false)
                    .AddColumn(TableId, "value", ColumnValueId, NScheme::TString::TypeId, false, false)
                    .AddColumnToKey(TableId, ColumnKeyId)
                    .SetCompactionPolicy(TableId, *Policy);

                if (Groups) {
                    txc.DB.Alter()
                        .AddFamily(TableId, AltFamilyId, NTable::TScheme::DefaultRoom)
                        .AddColumnToFamily(TableId, ColumnValueId, AltFamilyId);
                }

                return true;
            }

            void Complete(const TActorContext &ctx) override
            {
                ctx.Send(ctx.SelfID, new NFake::TEvReturn);
            }

            TIntrusiveConstPtr<TCompactionPolicy> Policy;
            const bool Groups;
        };

        struct TTxAddRows : public ITransaction {

            TTxAddRows(ui64 key, ui64 rows, ui64 pack, ui32 bytes, TRowVersion writeVersion)
                : Key(key), Rows(rows), Pack(pack), Bytes(bytes), WriteVersion(writeVersion)
            {}

            bool Execute(TTransactionContext &txc, const TActorContext &) override
            {
                for (auto end = Key + Min(Pack, Rows); Key < end; Key++, Rows--) {
                    const auto key = NScheme::TInt64::TInstance(Key);

                    TString str = Bytes ? TString(Bytes, (char)Key) : "value";
                    const auto val = NScheme::TString::TInstance(str);
                    NTable::TUpdateOp ops{ ColumnValueId, NTable::ECellOp::Set, val };

                    txc.DB.Update(TableId, NTable::ERowOp::Upsert, { key }, { ops }, WriteVersion);
                }

                return true;
            }

            void Complete(const TActorContext &ctx) override
            {
                if (Rows > 0) {
                    auto *next = new TTxAddRows(Key, Rows, Pack, Bytes, WriteVersion);

                    ctx.Send(ctx.SelfID, new NFake::TEvExecute{ next });
                } else {
                    ctx.Send(ctx.SelfID, new NFake::TEvReturn);
                }
            }

        private:
            ui64 Key = 0;
            ui64 Rows = 0;
            const ui64 Pack = 1;
            const ui32 Bytes = 0;
            const TRowVersion WriteVersion;
        };

        struct TTxEraseRows : public ITransaction {
            TTxEraseRows(ui64 key, ui64 rows, ui64 pack, TRowVersion writeVersion)
                : Key(key), Rows(rows), Pack(pack), WriteVersion(writeVersion)
            {}

            bool Execute(TTransactionContext &txc, const TActorContext &) override
            {
                for (auto end = Key + Min(Pack, Rows); Key < end; Key++, Rows--) {
                    const auto key = NScheme::TInt64::TInstance(Key);

                    txc.DB.Update(TableId, NTable::ERowOp::Erase, { key }, { }, WriteVersion);
                }

                return true;
            }

            void Complete(const TActorContext &ctx) override
            {
                if (Rows > 0) {
                    auto *next = new TTxEraseRows(Key, Rows, Pack, WriteVersion);

                    ctx.Send(ctx.SelfID, new NFake::TEvExecute{ next });
                } else {
                    ctx.Send(ctx.SelfID, new NFake::TEvReturn);
                }
            }

        private:
            ui64 Key = 0;
            ui64 Rows = 0;
            const ui64 Pack = 1;
            const TRowVersion WriteVersion;
        };

        NFake::TEvExecute* MakeScheme(TIntrusiveConstPtr<TCompactionPolicy> policy, bool groups = false)
        {
            return new NFake::TEvExecute{ new TTxSchema(std::move(policy), groups) };
        }

        NFake::TEvExecute* MakeRows(ui32 rows, ui32 bytes = 0, ui32 pack = 1)
        {
            auto key = std::exchange(Key, Key + rows);

            return
                new NFake::TEvExecute{ new TTxAddRows(key, rows, pack, bytes, WriteVersion) };
        }

        NFake::TEvExecute* MakeErase(ui32 rows, ui32 pack = 1)
        {
            auto key = std::exchange(Key, Key + rows);

            return
                new NFake::TEvExecute{ new TTxEraseRows(key, rows, pack, WriteVersion) };
        }

        TRowsModel& RowTo(ui64 key) noexcept
        {
            return Key = key, *this;
        }

        TRowsModel& VersionTo(TRowVersion writeVersion) noexcept
        {
            WriteVersion = writeVersion;
            return *this;
        }

        ui64 Rows() const { return Key - 1; };

        ui64 Key = 1;
        TRowVersion WriteVersion = TRowVersion::Min();
    };

    class TSnapshotModel : public NFake::TDummySnapshotContext {
    public:
        static TIntrusivePtr<TSnapshotModel> Create(ui32 tableId = TRowsModel::TableId) {
            return new TSnapshotModel(tableId);
        }

        NFake::TEvExecute* Start() {
            return new NFake::TEvExecute{ new TTxPrepare(this) };
        }

        const NTable::TSubset& Result() const {
            Y_ENSURE(Subset);
            return *Subset;
        }

    private:
        TSnapshotModel(ui32 tableId) {
            Tables.push_back(tableId);
        }

        TConstArrayRef<ui32> TablesToSnapshot() const override {
            return Tables;
        }

        NFake::TEvExecute* OnFinished() override {
            return new NFake::TEvExecute{ new TTxFinished(this) };
        }

        struct TTxPrepare : public ITransaction {
            TTxPrepare(TSnapshotModel* self)
                : Self(self)
            { }

            bool Execute(TTransactionContext &txc, const TActorContext &) override
            {
                txc.Env.MakeSnapshot(Self);
                return true;
            }

            void Complete(const TActorContext &) override
            {
                // nothing
            }

        private:
            TSnapshotModel* Self;
        };

        struct TTxFinished : public ITransaction {
            TTxFinished(TSnapshotModel* self)
                : Self(self)
            { }

            bool Execute(TTransactionContext &txc, const TActorContext &) override
            {
                const ui32 table = Self->Tables.at(0);
                Self->Subset = txc.DB.Subset(table, Self->Edge(table).Head, { }, { });
                Y_ENSURE(Self->Subset != nullptr);
                Y_ENSURE(Self->Subset->Frozen.empty());
                txc.Env.DropSnapshot(Self);
                return true;
            }

            void Complete(const TActorContext &ctx) override
            {
                ctx.Send(ctx.SelfID, new NFake::TEvReturn);
            }

        private:
            TSnapshotModel* Self;
        };

    private:
        TVector<ui32> Tables;
        TAutoPtr<NTable::TSubset> Subset;
    };

struct TDummyResult: public IDestructable {
    TDummyResult(ui64 count, ui64 expect)
        : Count(count), Expect(expect)
    {}

    ui64 Count = 0;
    ui64 Expect = 0;
};

class TDummyScan : public TActor<TDummyScan>, public NTable::IScan {
public:
    TDummyScan(TActorId tablet, bool postponed, EStatus status, ui32 rows)
        : TActor(&TThis::StateWork)
        , Tablet(tablet)
        , ExpectedRows(rows)
        , Postponed(postponed)
        , Status(status)
    {}
    ~TDummyScan() {}

    void Describe(IOutputStream &out) const override
    {
        out << "DummyScan";
    }

    void Handle(TEvents::TEvWakeup::TPtr &, const TActorContext &)
    {
        Driver->Touch(EScan::Feed);
    }

    STFUNC(StateWork) {
        switch (ev->GetTypeRewrite()) {
            HFunc(TEvents::TEvWakeup, Handle);
        default:
            break;
        }
    }

private:
    TInitialState Prepare(IDriver *driver, TIntrusiveConstPtr<TScheme> scheme) override
    {
        Driver = driver;
        Scheme = std::move(scheme);

        auto ctx = TActivationContext::AsActorContext();
        ctx.RegisterWithSameMailbox(this);

        if (Postponed) {
            ctx.Send(Tablet, new NFake::TEvReturn);
            return { EScan::Sleep, { } };
        } else {
            return { EScan::Feed, { } };
        }
    }

    EScan Seek(TLead &lead, ui64 seq) override
    {
        if (seq && Status == EStatus::Done)
            return EScan::Final;

        lead.To(Scheme->Tags(), LeadKey, NTable::ESeek::Lower);
        if (LeadKey) {
            ExpectedRowId = LeadKey[0].AsValue<ui64>();
        }
        return EScan::Feed;
    }

    EScan Feed(TArrayRef<const TCell> key, const TRow &row) override
    {
        Y_ENSURE(key[0].AsValue<ui64>() == ExpectedRowId);
        if (CheckRow) {
            CheckRow(*Scheme, row);
        }
        ++ExpectedRowId;
        ++StoredRows;
        return EScan::Feed;
    }

    EScan PageFault() override {
        PageFaults++;
        return EScan::Feed;
    }

    TAutoPtr<IDestructable> Finish(EStatus status) override
    {
        Y_ENSURE((int)Status == (int)status);

        auto ctx = ActorContext();
        if (status == EStatus::Done) {
            if (ExpectedRows != StoredRows) {
                Cerr << "Expected " << ExpectedRows << " rows but got " << StoredRows << Endl;
            }
            Y_ENSURE(ExpectedRows == StoredRows);
            if (ExpectedPageFaults != Max<ui64>() && ExpectedPageFaults != PageFaults) {
                Cerr << "Expected " << ExpectedPageFaults << " page faults but got " << PageFaults << Endl;
            }
            Y_ENSURE(ExpectedPageFaults == Max<ui64>() || ExpectedPageFaults == PageFaults);
        }

        Die(ctx);

        return new TDummyResult(StoredRows, ExpectedRows);
    }

public:
    using TCheckRow = std::function<void(const TScheme&, const TRow&)>;
    TCheckRow CheckRow;
    TArrayRef<const TCell> LeadKey;
    ui64 ExpectedPageFaults = Max<ui64>();

private:
    TActorId Tablet;
    IDriver *Driver = nullptr;
    TIntrusiveConstPtr<TScheme> Scheme;
    ui64 StoredRows = 0;
    ui64 PageFaults = 0;
    ui64 ExpectedRowId = 1;
    ui64 ExpectedRows = 0;
    bool Postponed = false;
    EStatus Status;
};

struct TEvTestFlatTablet {
    enum EEv {
        EvScanFinished = 2015 + EventSpaceBegin(TKikimrEvents::ES_TABLET),
        EvQueueScan,
        EvStartQueuedScan,
        EvMakeScanSnapshot,
        EvCancelScan,
        EvSnapshotComplete,

        EvEnd
    };

    struct TEvScanFinished : public TEventLocal<TEvScanFinished, EvScanFinished> {};
    struct TEvQueueScan : public TEventLocal<TEvQueueScan, EvQueueScan> {
        TEvQueueScan(ui32 rows, bool postponed = false, bool snap = false, NTable::EStatus status = NTable::EStatus::Done)
            : Postponed(postponed)
            , UseSnapshot(snap)
            , Status(status)
            , ReadVersion(TRowVersion::Max())
            , ExpectRows(rows)
        {}

        TEvQueueScan(ui32 rows, TRowVersion snapshot, bool postponed = false, NTable::EStatus status = NTable::EStatus::Done)
            : Postponed(postponed)
            , UseSnapshot(false)
            , Status(status)
            , ReadVersion(snapshot)
            , ExpectRows(rows)
        {}

        bool Postponed;
        bool UseSnapshot;
        NTable::EStatus Status;
        const TRowVersion ReadVersion;
        const ui32 ExpectRows = 0;
        ui64 ExpectedPageFaults = Max<ui64>();

        std::optional<std::pair<ui64, ui64>> ReadAhead;
        TDummyScan::TCheckRow CheckRow;
        TArrayRef<const TCell> LeadKey;
    };
    struct TEvStartQueuedScan : public TEventLocal<TEvStartQueuedScan, EvStartQueuedScan> {};
    struct TEvMakeScanSnapshot : public TEventLocal<TEvMakeScanSnapshot, EvMakeScanSnapshot> {};
    struct TEvCancelScan : public TEventLocal<TEvCancelScan, EvCancelScan> {};

    struct TEvSnapshotComplete : public TEventLocal<TEvSnapshotComplete, EvSnapshotComplete> {
        TIntrusivePtr<TTableSnapshotContext> SnapContext;

        TEvSnapshotComplete(TIntrusivePtr<TTableSnapshotContext> snapContext)
            : SnapContext(std::move(snapContext))
        { }
    };
};

class TTestTableSnapshotContext : public TTableSnapshotContext {
public:
    TTestTableSnapshotContext(TVector<ui32> tables)
        : Tables(std::move(tables))
    { }

    TConstArrayRef<ui32> TablesToSnapshot() const override {
        return Tables;
    }

private:
    TVector<ui32> Tables;
};

class ITransactionWithExecutor : public ITransaction {
    friend class TTestFlatTablet;

protected:
    NFlatExecutorSetup::IExecutor* Executor = nullptr;
};

class TTestFlatTablet : public TActor<TTestFlatTablet>, public TTabletExecutedFlat {
public:
    static constexpr ui64 ScanCookie = 123;

private:
    TDummyScan *Scan;
    ui64 ScanTaskId;
    ui64 SnapshotId;
    TActorId Sender;

    void SnapshotComplete(TIntrusivePtr<TTableSnapshotContext> snapContext, const TActorContext&) override {
        Send(Sender, new TEvTestFlatTablet::TEvSnapshotComplete(std::move(snapContext)));
    }

    void CompactionComplete(ui32 table, const TActorContext&) override {
        Send(Sender, new NFake::TEvCompacted(table));
    }

    void VacuumComplete(ui64 vacuumComplete, const TActorContext&) override {
        Send(Sender, new NFake::TEvDataCleaned(vacuumComplete));
    }

    void ScanComplete(NTable::EStatus, TAutoPtr<IDestructable>, ui64 cookie, const TActorContext&) override
    {
        if (cookie == 12345) {
            // TEmptyScan in follower tests
            return;
        }
        UNIT_ASSERT_VALUES_EQUAL(cookie, ScanCookie);
        Send(Sender, new TEvTestFlatTablet::TEvScanFinished);
    }

    void Handle(TEvTestFlatTablet::TEvMakeScanSnapshot::TPtr&) {
        SnapshotId = Executor()->MakeScanSnapshot(TRowsModel::TableId);
        UNIT_ASSERT(SnapshotId);
        Send(Sender, new TEvents::TEvWakeup);
    }

    void Handle(TEvTestFlatTablet::TEvCancelScan::TPtr &/*ev*/, const TActorContext &ctx) {
        Executor()->CancelScan(TRowsModel::TableId, ScanTaskId);
        ctx.Send(Sender, new TEvents::TEvWakeup);
    }

    void Handle(TEvTestFlatTablet::TEvQueueScan::TPtr &ev) {
        bool postpone = ev->Get()->Postponed;
        ui64 snap = ev->Get()->UseSnapshot ? SnapshotId : 0;
        auto abort = ev->Get()->Status;
        auto rows = abort != NTable::EStatus::Done ? 0 : ev->Get()->ExpectRows;
        Scan = new TDummyScan(SelfId(), postpone, abort, rows);
        Scan->CheckRow = std::move(ev->Get()->CheckRow);
        Scan->LeadKey = ev->Get()->LeadKey;
        Scan->ExpectedPageFaults = ev->Get()->ExpectedPageFaults;
        TScanOptions options;
        if (snap) {
            Y_ENSURE(ev->Get()->ReadVersion.IsMax(), "Cannot combine multiple snapshot techniques");
            options.SetSnapshotId(snap);
        } else if (!ev->Get()->ReadVersion.IsMax()) {
            options.SetSnapshotRowVersion(ev->Get()->ReadVersion);
        }
        if (auto readAhead = ev->Get()->ReadAhead) {
            options.SetReadAhead(readAhead->first, readAhead->second);
        }
        ScanTaskId = Executor()->QueueScan(TRowsModel::TableId, Scan, ScanCookie, options);
    }

    void Handle(TEvTestFlatTablet::TEvStartQueuedScan::TPtr &/*ev*/, const TActorContext &ctx) {
        ctx.Send(Scan->SelfId(), new TEvents::TEvWakeup);
    }

    void Handle(NFake::TEvExecute::TPtr &ev, const TActorContext &ctx) {
        for (auto& tx : ev->Get()->Txs) {
            if (auto* e = dynamic_cast<ITransactionWithExecutor*>(tx.Get())) {
                e->Executor = Executor();
            }
            Execute(tx.Release(), ctx);
        }
        for (auto& lambda : ev->Get()->Lambdas) {
            std::move(lambda)(Executor(), ctx);
        }
    }

    void Handle(NFake::TEvCompact::TPtr &ev, const TActorContext&) {
        if (ev->Get()->MemOnly) {
            Executor()->CompactMemTable(ev->Get()->Table);
        } else {
            Executor()->CompactTable(ev->Get()->Table);
        }
        Send(Sender, new TEvents::TEvWakeup);
    }

    void Handle(NFake::TEvReturn::TPtr&, const TActorContext&) {
        Send(Sender, new TEvents::TEvWakeup);
    }

    void Handle(TEvents::TEvPoison::TPtr &, const TActorContext &ctx) {
        Become(&TThis::StateBroken);
        Executor()->DetachTablet(), Detach(ctx); /* see TDummy tablet */
        ctx.Send(Sender, new TEvents::TEvGone);
    }

    void DefaultSignalTabletActive(const TActorContext&) override {
        // must be empty
    }

    void OnActivateExecutor(const TActorContext&) override {
        Become(&TThis::StateWork);
        SignalTabletActive(SelfId());
        Send(Sender, new TEvents::TEvWakeup);
    }

    void OnDetach(const TActorContext &ctx) override {
        Die(ctx);
    }

    void OnTabletDead(TEvTablet::TEvTabletDead::TPtr &, const TActorContext &ctx) override {
        Die(ctx);
    }

public:
    TTestFlatTablet(const TActorId &sender, const TActorId &tablet, TTabletStorageInfo *info)
        : TActor(&TThis::StateInit)
        , TTabletExecutedFlat(info, tablet, nullptr)
        , Scan(nullptr)
        , ScanTaskId(0)
        , SnapshotId(0)
        , Sender(sender)
    {}

    STFUNC(StateInit) {
        StateInitImpl(ev, SelfId());
    }

    STFUNC(StateWork) {
        switch (ev->GetTypeRewrite()) {
            hFunc(TEvTestFlatTablet::TEvQueueScan, Handle);
            HFunc(TEvTestFlatTablet::TEvStartQueuedScan, Handle);
            hFunc(TEvTestFlatTablet::TEvMakeScanSnapshot, Handle);
            HFunc(TEvTestFlatTablet::TEvCancelScan, Handle);
            HFunc(NFake::TEvExecute, Handle);
            HFunc(NFake::TEvCompact, Handle);
            HFunc(TEvTablet::TEvTabletDead, HandleTabletDead);
            HFunc(NFake::TEvReturn, Handle);
            hFunc(TEvTablet::TEvMoveData, TTabletExecutedFlat::Handle);
            HFunc(TEvents::TEvPoison, Handle);
        default:
            HandleDefaultEvents(ev, SelfId());
            break;
        }
    }

    STFUNC(StateBroken) {
        switch (ev->GetTypeRewrite()) {
            HFunc(TEvTablet::TEvTabletDead, HandleTabletDead);
        }
    }
};

THolder<TSharedPageCacheCounters> GetSharedPageCounters(TMyEnvBase& env) {
    return MakeHolder<TSharedPageCacheCounters>(GetServiceCounters(env->GetDynamicCounters(), "tablets")->GetSubgroup("type", "S_CACHE"));
};

void ZeroSharedCache(TMyEnvBase &env) {
    env->Send(MakeSharedPageCacheId(), TActorId{}, new NMemory::TEvConsumerLimit(0));
}

void SetSharedCacheSize(TMyEnvBase &env, ui64 memoryLimit) {
    TWaitForFirstEvent<NMemory::TEvConsumerLimit> wait(*env);
    env->Send(MakeSharedPageCacheId(), TActorId{}, new NMemory::TEvConsumerLimit(memoryLimit));
    wait.Wait();
}

// simulates other tablet shared cache usage
void WakeupSharedCache(TMyEnvBase& env) {
    env->Send(MakeSharedPageCacheId(), TActorId{}, new TKikimrEvents::TEvWakeup(static_cast<ui64>(EWakeupTag::DoGCManual)));
    TWaitForFirstEvent<TKikimrEvents::TEvWakeup>(*env, [&](const auto& ev) {
        return ev->Get()->Tag == static_cast<ui64>(EWakeupTag::DoGCManual)
            && env->FindActorName(ev->GetRecipientRewrite()) == "SAUSAGE_CACHE";
    }).Wait(TDuration::Seconds(5));
}

/**
 * Test scan going in parallel with compactions.
 *
 * 1. Fill table with rows so that one more row will cause three cascading compaction.
 * 2. Create scan. When scan is activated it sends wake-up to tablet and then sleeps.
 * 3. Add one more row and wait for compactions to finish.
 * 4. Resume scan.
 * 5. Check number of scanned rows.
 */
Y_UNIT_TEST_SUITE(TFlatTableExecutor_CompactionScan) {
    Y_UNIT_TEST(TestCompactionScan) {
        TMyEnvBase env;
        TRowsModel data;
        auto counters = GetSharedPageCounters(env);

        env->SetLogPriority(NKikimrServices::RESOURCE_BROKER, NActors::NLog::PRI_DEBUG);
        env->SetLogPriority(NKikimrServices::TABLET_EXECUTOR, NActors::NLog::PRI_DEBUG);
        env->SetLogPriority(NKikimrServices::TABLET_SAUSAGECACHE, NActors::NLog::PRI_TRACE);

        env.FireTablet(env.Edge, env.Tablet, [&env](const TActorId &tablet, TTabletStorageInfo *info) {
            return new TTestFlatTablet(env.Edge, tablet, info);
        });

        env.WaitForWakeUp();

        TIntrusivePtr<TCompactionPolicy> policy = new TCompactionPolicy();
        policy->InMemSizeToSnapshot = 40 * 1024 *1024;
        policy->InMemStepsToSnapshot = 10;
        policy->InMemForceStepsToSnapshot = 10;
        policy->InMemForceSizeToSnapshot = 64 * 1024 * 1024;
        policy->InMemResourceBrokerTask = NLocalDb::LegacyQueueIdToTaskName(0);
        policy->ReadAheadHiThreshold = 100000;
        policy->ReadAheadLoThreshold = 50000;
        policy->Generations.push_back({100 * 1024 * 1024, 5, 5, 200 * 1024 * 1024, NLocalDb::LegacyQueueIdToTaskName(1), true});
        policy->Generations.push_back({400 * 1024 * 1024, 5, 5, 800 * 1024 * 1024, NLocalDb::LegacyQueueIdToTaskName(2), false});
        for (auto& gen : policy->Generations) {
            gen.ExtraCompactionPercent = 0;
            gen.ExtraCompactionMinSize = 0;
            gen.ExtraCompactionExpPercent = 0;
            gen.ExtraCompactionExpMaxSize = 0;
            gen.UpliftPartSize = 0;
        }

        env.SendSync(data.MakeScheme(std::move(policy)));
        env.SendAsync(data.MakeRows(249));
        env.WaitFor<NFake::TEvCompacted>(28);
        env.WaitForWakeUp();

        auto queueScan = new TEvTestFlatTablet::TEvQueueScan(data.Rows(), true);
        queueScan->ExpectedPageFaults = 8;
        env.SendSync(std::move(queueScan));
        env.SendAsync(data.MakeRows(1));
        env.WaitFor<NFake::TEvCompacted>(3);
        env.WaitForWakeUp();

        auto cacheHitsBefore = counters->CacheHitPages->Val();
        auto cacheMissBefore = counters->CacheMissPages->Val();
        env.SendAsync(new TEvTestFlatTablet::TEvStartQueuedScan());
        TAutoPtr<IEventHandle> handle;
        env->GrabEdgeEventRethrow<TEvTestFlatTablet::TEvScanFinished>(handle);
        UNIT_ASSERT_VALUES_EQUAL(cacheHitsBefore + 8, counters->CacheHitPages->Val());
        UNIT_ASSERT_VALUES_EQUAL(cacheMissBefore, counters->CacheMissPages->Val());

        env.SendSync(new TEvents::TEvPoison, false, true);
    }
}

// MakeTabletCountersAggregatorID(...) is a named-service ActorId: sends to it go through the real
// ActorSystem, bypassing TTestActorRuntime's mailbox-dispatch loop (so AddObserver never sees them).
// Register a catcher in its place that forwards the raw message to an edge actor instead.
class TCountersCatcher : public TActor<TCountersCatcher> {
public:
    explicit TCountersCatcher(TActorId forwardTo)
        : TActor(&TThis::StateWork)
        , ForwardTo(forwardTo)
    {}

    STFUNC(StateWork) {
        switch (ev->GetTypeRewrite()) {
            hFunc(TEvTabletCounters::TEvTabletAddCounters, Handle);
            hFunc(TEvents::TEvPoison, HandlePoison);
        default:
            break;
        }
    }

    void Handle(TEvTabletCounters::TEvTabletAddCounters::TPtr &ev) {
        Send(ForwardTo, ev->Release().Release());
    }

    void HandlePoison(TEvents::TEvPoison::TPtr &ev) {
        Send(ev->Sender, new TEvents::TEvGone);
        PassAway();
    }

private:
    TActorId ForwardTo;
};

Y_UNIT_TEST_SUITE(TFlatTableExecutor_DetailedMetricsCounters) {
    Y_UNIT_TEST(TestAddCountersStampsLeaderFollowerId) {
        TMyEnvBase env;
        env.RunOn(2, MakeTabletCountersAggregatorID(env.NodeId, false), new TCountersCatcher(env.Edge), NFake::EMail::Simple);

        env.FireTablet(env.Edge, env.Tablet, [&env](const TActorId &tablet, TTabletStorageInfo *info) {
            return new TTestFlatTablet(env.Edge, tablet, info);
        });
        env.WaitForWakeUp();

        // DetachTablet() (reached via TEvPoison) unconditionally calls ForceSendCounters().
        env.SendSync(new TEvents::TEvPoison, false, true);

        auto ev = env.GrabEdgeEvent<TEvTabletCounters::TEvTabletAddCounters>();
        UNIT_ASSERT_VALUES_EQUAL(ev->Get()->FollowerId, 0u);
    }

    Y_UNIT_TEST(TestAddCountersStampsFollowerId) {
        TMyEnvBase env;
        // Followers report to the *follower* aggregator, so only the follower's messages
        // land in this catcher and the leader's cannot be mistaken for them.
        env.RunOn(2, MakeTabletCountersAggregatorID(env.NodeId, true), new TCountersCatcher(env.Edge), NFake::EMail::Simple);

        env.FireTablet(env.Edge, env.Tablet, [&env](const TActorId &tablet, TTabletStorageInfo *info) {
            return new TTestFlatTablet(env.Edge, tablet, info);
        });
        env.WaitForWakeUp();

        env.FireFollower(env.Edge, env.Tablet, [&env](const TActorId &tablet, TTabletStorageInfo *info) {
            return new TTestFlatTablet(env.Edge, tablet, info);
        }, /* followerId */ 1);
        env.WaitForWakeUp();

        // Exercises the periodic path: TExecutor::UpdateCounters() is driven by a 15s timer.
        env->SimulateSleep(TDuration::Seconds(16));

        auto ev = env.GrabEdgeEvent<TEvTabletCounters::TEvTabletAddCounters>();
        UNIT_ASSERT_VALUES_EQUAL(ev->Get()->FollowerId, 1u);
    }
}

Y_UNIT_TEST_SUITE(TFlatTableExecutor_ExecutorTxLimit) {

    struct TTxSchema : public ITransaction {
        TTxSchema(TActorId owner) : Owner(owner) { }

        bool Execute(TTransactionContext &txc, const TActorContext&) override
        {
            txc.DB.Alter().SetExecutorLimitInFlyTx(2);

            return true;
        }

        void Complete(const TActorContext &ctx) override
        {
            ctx.Send(Owner, new NFake::TEvResult);
        }

        const TActorId Owner;
    };

    struct TTxNoop : public ITransaction {
        TTxNoop(TActorId owner) : Owner(owner) { }

        bool Execute(TTransactionContext&, const TActorContext&) override
        {
            return true;
        }

        void Complete(const TActorContext &ctx) override
        {
            ctx.Send(Owner, new NFake::TEvResult);
        }

        const TActorId Owner;
    };

    Y_UNIT_TEST(TestExecutorTxLimit) {
        TMyEnvBase env;

        env.FireDummyTablet();
        env.SendAsync(new NFake::TEvExecute{ new TTxSchema(env.Edge) });
        env.WaitFor<NFake::TEvResult>();

        for (size_t seq = 0; seq++ < 5;)
           env.SendAsync(new NFake::TEvExecute{ new TTxNoop(env.Edge) });

        env.WaitFor<NFake::TEvResult>(5);
        env.SendSync(new TEvents::TEvPoison, false, true);
    }
}


Y_UNIT_TEST_SUITE(TFlatTableExecutor_Reschedule) {

    class TTxRollbackOnReschedule : public ITransaction {
    public:
        bool Execute(TTransactionContext& txc, const TActorContext&) override {
            Y_ENSURE(!Done);

            i64 keyId = 42;

            int attempt = ++Attempt;
            if (attempt >= 2) {
                TVector<NTable::TTag> tags;
                tags.push_back(TRowsModel::ColumnValueId);
                TVector<TRawTypeValue> key;
                key.emplace_back(&keyId, sizeof(keyId), NScheme::TInt64::TypeId);
                NTable::TRowState row;
                auto ready = txc.DB.Select(TRowsModel::TableId, key, tags, row);
                if (ready == NTable::EReady::Page) {
                    return false;
                }
                Y_ENSURE(ready == NTable::EReady::Gone);
            }

            TString valueText = "value";
            const auto key = NScheme::TInt64::TInstance(keyId);
            const auto val = NScheme::TString::TInstance(valueText);
            NTable::TUpdateOp updateOp{ TRowsModel::ColumnValueId, NTable::ECellOp::Set, val };
            txc.DB.Update(TRowsModel::TableId, NTable::ERowOp::Upsert, { key }, { updateOp });

            if (attempt == 1) {
                txc.Reschedule();
                return false;
            }

            Done = true;
            return true;
        }

        void Complete(const TActorContext& ctx) override {
            Y_ENSURE(Done);
            ctx.Send(ctx.SelfID, new NFake::TEvReturn);
        }

    private:
        int Attempt = 0;
        bool Done = false;
    };

    Y_UNIT_TEST(TestExecuteReschedule) {
        TMyEnvBase env;
        TRowsModel rows;

        env.FireDummyTablet();
        env.SendSync(rows.MakeScheme(new TCompactionPolicy()));
        env.SendSync(new NFake::TEvExecute{ new TTxRollbackOnReschedule });
    }

} // namespace Y_UNIT_TEST_SUITE(TFlatTableExecuteReschedule)


Y_UNIT_TEST_SUITE(TFlatTableExecutor_BackgroundCompactions) {

    using namespace NKikimrResourceBroker;
    using namespace NResourceBroker;

    struct TIsTaskSubmission {
        TIsTaskSubmission(const TString &type, ui32 maxPriority = Max<ui32>())
            : Type(type)
            , MaxPriority(maxPriority)
        {}

        bool operator()(IEventHandle &ev) {
            if (ev.GetTypeRewrite() == NResourceBroker::TEvResourceBroker::EvSubmitTask) {
                auto *e = ev.Get<NResourceBroker::TEvResourceBroker::TEvSubmitTask>();
                if (e->Task.Type == Type && e->Task.Priority <= MaxPriority) {
                    return true;
                }
            }

            return false;
        }

        TString Type;
        ui32 MaxPriority;
    };

    struct TIsTaskUpdate {
        TIsTaskUpdate(const TString &type, ui32 maxPriority = Max<ui32>())
            : Type(type)
            , MaxPriority(maxPriority)
        {}

        bool operator()(IEventHandle &ev) {
            if (ev.GetTypeRewrite() == NResourceBroker::TEvResourceBroker::EvUpdateTask) {
                auto *e = ev.Get<NResourceBroker::TEvResourceBroker::TEvUpdateTask>();
                if (e->Type == Type && e->Priority <= MaxPriority)
                    return true;
            }

            return false;
        }

        TString Type;
        ui32 MaxPriority;
    };

    struct TIsResourceAllocation {
        TIsResourceAllocation()
        {}

        bool operator()(IEventHandle &ev) {
            if (ev.GetTypeRewrite() == NResourceBroker::TEvResourceBroker::EvResourceAllocated)
                return true;

            return false;
        }
    };

    struct TMyEnvCompaction : public TMyEnvBase {
        TMyEnvCompaction()
        {
            Env.SetLogPriority(NKikimrServices::RESOURCE_BROKER, NActors::NLog::PRI_DEBUG);
            FireDummyTablet();
            SendSync(Rows.MakeScheme(MakeCompactionPolicy()));
        }

        ~TMyEnvCompaction()
        {
            SendSync(new TEvents::TEvPoison, false, true);
        }

        void BlockBackgroundQueue(ui64 block = 0, ui64 level = 0, bool instant = true)
        {
            ui64 id = 987987987987 + block;
            TAutoPtr<TEvResourceBroker::TEvSubmitTask> event
                = new TEvResourceBroker::TEvSubmitTask(id,
                                                       "bckg-block",
                                                       {{1, 0}},
                                                       "background_compaction",
                                                       level,
                                                       nullptr);
            SendEv(MakeResourceBrokerID(), event.Release());

            if (instant) {
                TAutoPtr<IEventHandle> handle;
                auto reply = Env.GrabEdgeEventRethrow<TEvResourceBroker::TEvResourceAllocated>(handle);
                UNIT_ASSERT_VALUES_EQUAL(reply->TaskId, id);
            }
        }

        void UnblockBackgroundQueue(ui64 block = 0)
        {
            ui64 id = 987987987987 + block;
            TAutoPtr<TEvResourceBroker::TEvFinishTask> event
                = new TEvResourceBroker::TEvFinishTask(id);
            SendEv(MakeResourceBrokerID(), event.Release());
        }

        static TCompactionPolicy* MakeCompactionPolicy()
        {
            auto *policy = new TCompactionPolicy();
            policy->InMemSizeToSnapshot = 40 * 1024 *1024;
            policy->InMemStepsToSnapshot = 10;
            policy->InMemForceStepsToSnapshot = 10;
            policy->InMemForceSizeToSnapshot = 64 * 1024 * 1024;
            policy->InMemResourceBrokerTask = NLocalDb::LegacyQueueIdToTaskName(0);
            policy->ReadAheadHiThreshold = 100000;
            policy->ReadAheadLoThreshold = 50000;
            policy->BackgroundSnapshotPolicy.Threshold = 50;
            policy->BackgroundSnapshotPolicy.ResourceBrokerTask = "background_compaction_gen0";
            policy->Generations.push_back({100 * 1024 * 1024, 10, 10, 200 * 1024 * 1024, NLocalDb::LegacyQueueIdToTaskName(1), true,
                        {50, 100, 0.0, "background_compaction_gen1"}});
            policy->Generations.push_back({400 * 1024 * 1024, 10, 10, 800 * 1024 * 1024, NLocalDb::LegacyQueueIdToTaskName(2), false,
                        {50, 200, 1.0, "background_compaction_gen2"}});
            for (auto& gen : policy->Generations) {
                gen.ExtraCompactionPercent = 0;
                gen.ExtraCompactionMinSize = 0;
                gen.ExtraCompactionExpPercent = 0;
                gen.ExtraCompactionExpMaxSize = 0;
                gen.UpliftPartSize = 0;
            }
            return policy;
        }

        TRowsModel Rows;
    };

    Y_UNIT_TEST(TestRunBackgroundSnapshot) {
        TMyEnvCompaction env;

        env.SendAsync(env.Rows.MakeRows(5));
        TDispatchOptions options;
        options.FinalEvents.emplace_back(TIsTaskSubmission("background_compaction_gen0"));
        env->DispatchEvents(options);
    }

    Y_UNIT_TEST(TestChangeBackgroundSnapshotToRegular) {
        TMyEnvCompaction env;

        env.BlockBackgroundQueue();

        env.SendAsync(env.Rows.MakeRows(5));
        TDispatchOptions options1;
        options1.FinalEvents.emplace_back(TIsTaskSubmission("background_compaction_gen0"));
        env->DispatchEvents(options1);

        env.SendAsync(env.Rows.MakeRows(5));
        TDispatchOptions options2;
        options2.FinalEvents.emplace_back(TIsTaskUpdate("compaction_gen0", 5));
        env->DispatchEvents(options2);
    }

    Y_UNIT_TEST(TestRunBackgroundCompactionGen1) {
        TMyEnvCompaction env;

        env.BlockBackgroundQueue();
        env.SendAsync(env.Rows.MakeRows(50));
        TDispatchOptions options;
        options.FinalEvents.emplace_back(TIsTaskSubmission("background_compaction_gen1"));
        env->DispatchEvents(options);
    }

    Y_UNIT_TEST(TestChangeBackgroundCompactionToRegular) {
        TMyEnvCompaction env;

        env.BlockBackgroundQueue();
        env.SendAsync(env.Rows.MakeRows(50));

        TDispatchOptions options1;
        options1.FinalEvents.emplace_back(TIsTaskSubmission("background_compaction_gen1"));
        env->DispatchEvents(options1);

        env.SendAsync(env.Rows.MakeRows(50));

        TDispatchOptions options2;
        options2.FinalEvents.emplace_back(TIsTaskUpdate("compaction_gen1", 5));
        env->DispatchEvents(options2);
    }

    Y_UNIT_TEST(TestRunBackgroundCompactionGen2) {
        TMyEnvCompaction env;

        env.BlockBackgroundQueue();
        env.SendAsync(env.Rows.MakeRows(500));

        TDispatchOptions options;
        options.FinalEvents.emplace_back(TIsTaskSubmission("background_compaction_gen2"));
        env->DispatchEvents(options);
    }

    Y_UNIT_TEST(TestChangeBackgroundSnapshotPriorityByTime) {
        TMyEnvCompaction env;

        env.BlockBackgroundQueue();
        env.SendAsync(env.Rows.MakeRows(5));

        TDispatchOptions options1;
        options1.FinalEvents.emplace_back(TIsTaskSubmission("background_compaction_gen0"));
        env->DispatchEvents(options1);

        TDispatchOptions options2;
        options2.FinalEvents.emplace_back(TIsTaskUpdate("background_compaction_gen0", 50));
        env->SetDispatchTimeout(TDuration::Minutes(1));
        env->DispatchEvents(options2);
    }

    Y_UNIT_TEST(TestChangeBackgroundCompactionPriorityByTime) {
        TMyEnvCompaction env;

        env.BlockBackgroundQueue();
        env.SendAsync(env.Rows.MakeRows(550));

        TDispatchOptions options1;
        options1.FinalEvents.emplace_back(TIsTaskSubmission("background_compaction_gen1"), 6);
        options1.FinalEvents.emplace_back(TIsTaskSubmission("background_compaction_gen2"));
        env->DispatchEvents(options1);

        TDispatchOptions options2;
        options2.FinalEvents.emplace_back(TIsTaskUpdate("background_compaction_gen2", 100));

        env->SetDispatchTimeout(TDuration::Minutes(1));
        env->DispatchEvents(options2);

        // GEN2 compaction should become more prioritized due to time factor.
        TDispatchOptions options3;
        env.BlockBackgroundQueue(1, 150, false);
        env.UnblockBackgroundQueue();
        options3.FinalEvents.emplace_back(TIsResourceAllocation());
        env->DispatchEvents(options3);

        env.SendAsync(env.Rows.MakeRows(10));

        TDispatchOptions options4;
        options4.FinalEvents.emplace_back(TIsTaskUpdate("background_compaction_gen1", 170));
        env->DispatchEvents(options4);
    }
}


Y_UNIT_TEST_SUITE(TFlatTableExecutor_PostponedScan) {

    using namespace NKikimrResourceBroker;
    using namespace NResourceBroker;

    struct TMyEnvScans : public TMyEnvBase {

        TMyEnvScans()
        {
            Env.SetLogPriority(NKikimrServices::RESOURCE_BROKER, NActors::NLog::PRI_INFO);
            Env.SetLogPriority(NKikimrServices::TABLET_EXECUTOR, NActors::NLog::PRI_INFO);
            Env.SetLogPriority(NKikimrServices::TABLET_OPS_HOST, NActors::NLog::PRI_INFO);

            FireTablet(Edge, Tablet, [this](const TActorId &tablet, TTabletStorageInfo *info) {
                return new TTestFlatTablet(Edge, tablet, info);
            });

            WaitForWakeUp();

            SendSync(Rows.MakeScheme(MakeCompactionPolicy()));
        }

        ~TMyEnvScans()
        {
            SendSync(new TEvents::TEvPoison, false, true);
        }

        static TCompactionPolicy* MakeCompactionPolicy()
        {
            auto *policy = new TCompactionPolicy();
            policy->InMemSizeToSnapshot = 40 * 1024 *1024;
            policy->InMemStepsToSnapshot = 10;
            policy->InMemForceStepsToSnapshot = 10;
            policy->InMemForceSizeToSnapshot = 64 * 1024 * 1024;
            policy->InMemResourceBrokerTask = NLocalDb::LegacyQueueIdToTaskName(0);
            policy->ReadAheadHiThreshold = 100000;
            policy->ReadAheadLoThreshold = 50000;
            policy->Generations.push_back({100 * 1024 * 1024, 10, 10, 200 * 1024 * 1024, NLocalDb::LegacyQueueIdToTaskName(1), true});
            return policy;
        }

        TRowsModel Rows;
    };

    Y_UNIT_TEST(TestPostponedScan) {
        TMyEnvScans env;
        TAutoPtr<IEventHandle> handle;

        env.SendSync(env.Rows.MakeRows(111));
        env.SendSync(new TEvTestFlatTablet::TEvMakeScanSnapshot);
        env.SendSync(env.Rows.MakeRows(111));
        env.SendAsync(new TEvTestFlatTablet::TEvQueueScan(111, false, true));
        env->GrabEdgeEventRethrow<TEvTestFlatTablet::TEvScanFinished>(handle);
    }

    Y_UNIT_TEST(TestCancelFinishedScan) {
        TMyEnvScans env;
        TAutoPtr<IEventHandle> handle;

        env.SendSync(env.Rows.MakeRows(111));
        env.SendSync(new TEvTestFlatTablet::TEvMakeScanSnapshot);
        env.SendAsync(new TEvTestFlatTablet::TEvQueueScan(111, false, true));
        env->GrabEdgeEventRethrow<TEvTestFlatTablet::TEvScanFinished>(handle);

        env.SendSync(new TEvTestFlatTablet::TEvCancelScan);
    }

    Y_UNIT_TEST(TestCancelRunningPostponedScan) {
        TMyEnvScans env;
        TAutoPtr<IEventHandle> handle;

        env.SendSync(env.Rows.MakeRows(111));
        env.SendSync(new TEvTestFlatTablet::TEvMakeScanSnapshot);
        env.SendSync(new TEvTestFlatTablet::TEvQueueScan(111, true, true, NTable::EStatus::Term));
        env.SendSync(new TEvTestFlatTablet::TEvCancelScan);
//        env->GrabEdgeEventRethrow<TEvTestFlatTablet::TEvScanFinished>(handle);
    }

    class TThrowingDescriptionScan : public NTable::IScan {
    public:
        explicit TThrowingDescriptionScan(bool& destroyed)
            : Destroyed(destroyed)
        {}

        ~TThrowingDescriptionScan() override {
            Destroyed = true;
        }

        void Describe(IOutputStream&) const override {
            ythrow yexception() << "Cannot describe test scan";
        }

        TInitialState Prepare(IDriver*, TIntrusiveConstPtr<TScheme>) override {
            return {EScan::Final, {}};
        }

        EScan Seek(TLead&, ui64) override { return EScan::Final; }
        EScan Feed(TArrayRef<const TCell>, const TRow&) override { return EScan::Final; }

        TAutoPtr<IDestructable> Finish(EStatus) override {
            delete this;
            return nullptr;
        }

    private:
        bool& Destroyed;
    };

    Y_UNIT_TEST(ScanDriverAcceptsMovedSnapshot) {
        bool destroyed = false;
        TAutoPtr<NTable::IScan> scan = new TThrowingDescriptionScan(destroyed);
        TAutoPtr<NTable::TSubset> subset = new NTable::TSubset(NTable::TEpoch::Zero(), nullptr);
        auto snapshot = THolder<TScanSnapshot>(new TScanSnapshot{TRowsModel::TableId, {}, subset, TRowVersion::Max()});
        {
            auto driver = MakeHolder<NOps::TDriver>(1, scan, NOps::TConf{}, std::move(snapshot));
            UNIT_ASSERT(!scan);
            UNIT_ASSERT(!snapshot);
        }
        UNIT_ASSERT(destroyed);
    }

    struct TRetainedScanPayloads {
        std::shared_ptr<void> Upload;
        std::shared_ptr<void> CompletedUpload;
        std::shared_ptr<void> Response;
        bool Finished = false;
    };

    class TRetainedPayloadOverrunScan : public NTable::IScan {
    public:
        explicit TRetainedPayloadOverrunScan(TRetainedScanPayloads& payloads)
            : Payloads(payloads)
        {}

        void Describe(IOutputStream& out) const override {
            out << "retained payload overrun";
        }

        TInitialState Prepare(IDriver*, TIntrusiveConstPtr<TScheme>) override {
            Payloads.Upload = RetainResourceReservation(3_KB);
            Payloads.CompletedUpload = RetainResourceReservation(3_KB);
            // While running, charge the overrun and restore the original
            // reservation when this temporary payload is released.
            auto temporary = RetainResourceReservation(4_KB);
            temporary.reset();
            return {EScan::Final, {}};
        }

        EScan Seek(TLead&, ui64) override { return EScan::Final; }
        EScan Feed(TArrayRef<const TCell>, const TRow&) override { return EScan::Final; }

        TAutoPtr<IDestructable> Finish(EStatus status) override {
            UNIT_ASSERT_VALUES_EQUAL(status, EStatus::Done);
            // A response can overlap both uploads during teardown. Exceeding
            // the estimate here must not escape from IScan::Finish().
            Payloads.Response = RetainResourceReservation(4_KB);
            Payloads.Finished = true;
            delete this;
            return nullptr;
        }

    private:
        TRetainedScanPayloads& Payloads;
    };

    Y_UNIT_TEST(RetainedPayloadOverrunIsChargedDuringFinish) {
        TMyEnvScans env;
        TRetainedScanPayloads payloads;
        TVector<TResourceValues> updates;
        TActorId client;
        ui64 taskId = 0;
        bool finished = false;
        struct TOverrunWarning {
            NActors::NLog::EPrio Priority;
            TMaybe<NActors::NStructuredLog::TStructuredMessage> Fields;
        };
        TVector<TOverrunWarning> overrunWarnings;
        TTestActorRuntimeBase::TEventFilter previousFilter;
        previousFilter = env->SetEventFilter([&](TTestActorRuntimeBase& runtime, TAutoPtr<IEventHandle>& event) {
            if (event->GetTypeRewrite() == NActors::NLog::TEvLog::EventType) {
                const auto* log = event->Get<NActors::NLog::TEvLog>();
                if (log->Component == NKikimrServices::TABLET_OPS_HOST &&
                    log->Line == "Retained scan payload exceeds admitted memory reservation") {
                    overrunWarnings.push_back({log->Level.ToPrio(), log->StructuredMessage});
                }
            }
            return previousFilter(runtime, event);
        });
        Y_DEFER { env->SetEventFilter(previousFilter); };
        auto submissions = env->AddObserver<TEvResourceBroker::TEvSubmitTask>([&](auto& event) {
            if (event->Get()->Task.Type == "build_index") {
                client = event->Sender;
                taskId = event->Get()->Task.TaskId;
            }
        });
        auto updateObserver = env->AddObserver<TEvResourceBroker::TEvUpdateTask>([&](auto& event) {
            if (event->Sender == client && event->Get()->TaskId == taskId) {
                updates.push_back(event->Get()->RequiredResources);
            }
        });
        auto finishes = env->AddObserver<TEvResourceBroker::TEvFinishTask>([&](auto& event) {
            if (event->Sender == client && event->Get()->TaskId == taskId) {
                finished = true;
            }
        });
        env.SendAsync(new NFake::TEvExecute([&](auto* executor, const auto&) {
            TScanOptions options;
            options.SetResourceBroker("build_index", 10, 8_KB);
            options.Factory = [&](TScanOptions&) -> TAutoPtr<NTable::IScan> {
                return new TRetainedPayloadOverrunScan(payloads);
            };
            executor->QueueScan(TRowsModel::TableId, {}, 12345, options);
        }));
        env->WaitFor("finished scan retains its full payload charge without CPU", [&] { return updates.size() >= 4; });
        UNIT_ASSERT(payloads.Finished);
        UNIT_ASSERT_VALUES_EQUAL(updates[0][CPU], 1);
        UNIT_ASSERT_VALUES_EQUAL(updates[0][MEMORY], 10_KB);
        UNIT_ASSERT_VALUES_EQUAL(updates[1][CPU], 1);
        UNIT_ASSERT_VALUES_EQUAL(updates[1][MEMORY], 8_KB);
        UNIT_ASSERT_VALUES_EQUAL(updates[2][CPU], 1);
        UNIT_ASSERT_VALUES_EQUAL(updates[2][MEMORY], 10_KB);
        UNIT_ASSERT_VALUES_EQUAL(updates[3][CPU], 0);
        UNIT_ASSERT_VALUES_EQUAL(updates[3][MEMORY], 10_KB);
        UNIT_ASSERT(!finished);
        payloads.Response.reset();
        env->WaitFor("response memory released", [&] { return updates.size() >= 5; });
        UNIT_ASSERT_VALUES_EQUAL(updates[4][CPU], 0);
        UNIT_ASSERT_VALUES_EQUAL(updates[4][MEMORY], 6_KB);
        payloads.CompletedUpload.reset();
        env->WaitFor("completed upload memory released", [&] { return updates.size() >= 6; });
        UNIT_ASSERT_VALUES_EQUAL(updates[5][MEMORY], 3_KB);
        payloads.Upload.reset();
        env->WaitFor("last payload finishes the broker task", [&] { return finished; });
        // Prepare() and Finish() both exceed the estimate, but only the first
        // occurrence should warn, and payload cleanup must not repeat it.
        UNIT_ASSERT_VALUES_EQUAL(overrunWarnings.size(), 1);
        UNIT_ASSERT(overrunWarnings[0].Priority == NActors::NLog::EPrio::Warn);
        UNIT_ASSERT(overrunWarnings[0].Fields);
        const auto& fields = *overrunWarnings[0].Fields;
        UNIT_ASSERT_VALUES_EQUAL(fields.GetValue<TString>("scanType").value_or(""), "build_index");
        UNIT_ASSERT_VALUES_EQUAL(fields.GetValue<ui64>("taskId").value_or(0), taskId);
        UNIT_ASSERT_VALUES_EQUAL(fields.GetValue<ui64>("admittedBytes").value_or(0), 8_KB);
        UNIT_ASSERT_VALUES_EQUAL(fields.GetValue<ui64>("retainedBytes").value_or(0), 10_KB);
        UNIT_ASSERT_VALUES_EQUAL(fields.GetValue<ui64>("overrunBytes").value_or(0), 2_KB);
    }

    Y_UNIT_TEST(RetainedScanPayloadsCanOutliveActorSystem) {
        TRetainedScanPayloads payloads;
        {
            TMyEnvScans env;
            TBlockEvents<NOps::TEvResult> results(env.Env, [](const auto& event) {
                return bool(event->Get()->ResourceReservation);
            });
            bool releasedCpu = false;
            auto updates = env->AddObserver<TEvResourceBroker::TEvUpdateTask>([&](auto& ev) {
                const auto& resources = ev->Get()->RequiredResources;
                releasedCpu |= ev->Get()->Type == "build_index" && resources[CPU] == 0 && resources[MEMORY] == 10_KB;
            });
            env.SendAsync(new NFake::TEvExecute([&](auto* executor, const auto&) {
                TScanOptions options;
                options.SetResourceBroker("build_index", 10, 8_KB);
                options.Factory = [&](TScanOptions&) -> TAutoPtr<NTable::IScan> {
                    return new TRetainedPayloadOverrunScan(payloads);
                };
                executor->QueueScan(TRowsModel::TableId, {}, 12345, options);
            }));
            env->WaitFor("driver releases CPU with its result held", [&] { return releasedCpu && !results.empty(); });
            UNIT_ASSERT(payloads.Finished);
            results.Stop().Unblock();
        }
        UNIT_ASSERT(payloads.Finished);
        UNIT_ASSERT(payloads.Upload && payloads.CompletedUpload && payloads.Response);
        // The first release would update the broker and the final one would finish its task.
        payloads = {};
    }

    class TAdmissionReadyScan : public NTable::IScan {
    public:
        explicit TAdmissionReadyScan(bool& finished)
            : Finished(finished)
        {}
        void Describe(IOutputStream& out) const override { out << "deferred readiness scan"; }
        TInitialState Prepare(IDriver*, TIntrusiveConstPtr<TScheme>) override { return {EScan::Final, {}}; }
        EScan Seek(TLead&, ui64) override { return EScan::Final; }
        EScan Feed(TArrayRef<const TCell>, const TRow&) override { return EScan::Final; }
        TAutoPtr<IDestructable> Finish(EStatus status) override {
            Finished = status == EStatus::Done;
            delete this;
            return nullptr;
        }
    private:
        bool& Finished;
    };

    Y_UNIT_TEST_TWIN(BrokerLimitReductionRejectsQueuedDeferredScan, Readmission) {
        TMyEnvScans env;
        auto configure = [&](ui64 memory) {
            auto event = MakeHolder<TEvResourceBroker::TEvConfigure>();
            event->Merge = true;
            auto* queue = event->Record.AddQueues();
            queue->SetName("queue_build_index");
            queue->SetStrictMemoryLimit(true);
            queue->MutableLimit()->SetMemory(memory);
            env.SendEv(MakeResourceBrokerID(), event.Release());
            UNIT_ASSERT(env->GrabEdgeEventRethrow<TEvResourceBroker::TEvConfigureResult>(env.Edge)->Get()->Record.GetSuccess());
        };
        configure(2_MB);

        auto blockMemory = [&] {
            env.SendEv(MakeResourceBrokerID(), new TEvResourceBroker::TEvSubmitTask(
                1, "block index scans", {{0, 2_MB}}, "build_index", 0, {}));
            UNIT_ASSERT_VALUES_EQUAL(env->GrabEdgeEventRethrow<TEvResourceBroker::TEvResourceAllocated>(env.Edge)->Get()->TaskId, 1);
        };
        if (!Readmission) {
            blockMemory();
        }

        bool ready = !Readmission;
        bool finished = false;
        ui32 constructed = 0;
        ui32 failures = 0;
        ui32 submitted = 0;
        ui64 memoryLimit = 0;
        TActorId client;
        ui64 taskId = 0;
        bool resubmitted = false;
        std::weak_ptr<void> pending;
        std::unique_ptr<IEventHandle> resume;
        auto submissions = env->AddObserver<TEvResourceBroker::TEvSubmitTask>([&](auto& event) {
            if (event->Sender != env.Edge && event->Get()->Task.Type == "build_index") {
                client = event->Sender;
                taskId = event->Get()->Task.TaskId;
                ++submitted;
            }
        });
        auto updates = env->AddObserver<TEvResourceBroker::TEvUpdateTask>([&](auto& event) {
            if (event->Sender == client && event->Get()->TaskId == taskId && event->Get()->Resubmit) {
                resubmitted = true;
            }
        });
        auto queueScan = [&](ui64 memory) {
            env.SendAsync(new NFake::TEvExecute([&, memory](auto* executor, const auto&) {
                TScanOptions options;
                options.SetResourceBroker("build_index", 10, memory);
                options.PendingReservation = std::make_shared<int>(1);
                pending = options.PendingReservation;
                options.OnAdmissionReady = [&](TScanOptions&, std::unique_ptr<IEventHandle> event) {
                    if (!ready) {
                        resume = std::move(event);
                    }
                    return ready;
                };
                options.OnAdmissionFailure = [&](const TString& reason, bool retry) {
                    UNIT_ASSERT(retry);
                    UNIT_ASSERT_STRING_CONTAINS(reason, "memory reservation exceeds");
                    ++failures;
                };
                options.OnMemoryLimitExceeded = [&](ui64 limit) {
                    memoryLimit = limit;
                    ythrow yexception() << "Test memory limit callback failure";
                };
                options.Factory = [&](TScanOptions&) -> TAutoPtr<NTable::IScan> {
                    ++constructed;
                    return new TAdmissionReadyScan(finished);
                };
                executor->QueueScan(TRowsModel::TableId, {}, 12345, options);
            }));
        };
        queueScan(1_MB);
        env->WaitFor("deferred scan submitted", [&] { return submitted == 1; });
        if (Readmission) {
            env->WaitFor("deferred scan suspended before construction", [&] { return bool(resume); });
            blockMemory();
            ready = true;
            env->Send(resume.release());
            env->WaitFor("deferred scan queued for readmission", [&] { return resubmitted; });
        }
        // Synchronize with the broker before lowering its limit so the scan is
        // rejected by reconfiguration, rather than by its initial submission.
        env.SendEv(MakeResourceBrokerID(), new TEvResourceBroker::TEvResourceBrokerRequest());
        env->GrabEdgeEventRethrow<TEvResourceBroker::TEvResourceBrokerResponse>(env.Edge);
        configure(512_KB);
        env->WaitFor("queued scan receives retryable rejection", [&] { return failures == 1; });
        UNIT_ASSERT_VALUES_EQUAL(memoryLimit, 512_KB);
        UNIT_ASSERT_VALUES_EQUAL(constructed, 0);
        UNIT_ASSERT(pending.expired());
        UNIT_ASSERT(!finished);

        env.SendEv(MakeResourceBrokerID(), new TEvResourceBroker::TEvFinishTask(1));
        queueScan(256_KB);
        env->WaitFor("smaller scan succeeds after reconfiguration", [&] { return finished; });
        UNIT_ASSERT_VALUES_EQUAL(constructed, 1);
        UNIT_ASSERT_VALUES_EQUAL(failures, 1);
        UNIT_ASSERT(pending.expired());
    }

    Y_UNIT_TEST_TWIN(CancelledInitialSubmissionIgnoresLateBrokerErrors, Timeout) {
        for (const bool beforeSubmit : {false, true}) {
            TMyEnvScans env;
            auto configure = [&](ui64 memory) {
                auto event = MakeHolder<TEvResourceBroker::TEvConfigure>();
                event->Merge = true;
                auto* queue = event->Record.AddQueues();
                queue->SetName("queue_build_index");
                queue->SetWeight(1);
                queue->SetStrictMemoryLimit(true);
                queue->MutableLimit()->SetMemory(memory);
                auto* task = event->Record.AddTasks();
                task->SetName("build_index");
                task->SetQueueName("queue_build_index");
                task->SetDefaultDuration(TDuration::Seconds(1).GetValue());
                env.SendEv(MakeResourceBrokerID(), event.Release());
                UNIT_ASSERT(env->GrabEdgeEventRethrow<TEvResourceBroker::TEvConfigureResult>(env.Edge)->Get()->Record.GetSuccess());
            };
            configure(0);
            TActorId client;
            ui64 taskId = 0;
            ui64 serial = 0;
            ui32 finishes = 0;
            ui32 unknownErrors = 0;
            ui32 failures = 0;
            ui32 constructed = 0;
            bool finished = false;
            auto submitted = env->AddObserver<TEvResourceBroker::TEvSubmitTask>([&](auto& event) {
                if (event->Get()->Task.Type == "build_index") {
                    client = event->Sender;
                    taskId = event->Get()->Task.TaskId;
                }
            });
            auto cleanup = env->AddObserver<TEvResourceBroker::TEvFinishTask>([&](auto& event) {
                if (event->Sender == client && event->Get()->TaskId == taskId) {
                    ++finishes;
                }
            });
            auto errors = env->AddObserver<TEvResourceBroker::TEvTaskOperationError>([&](auto& event) {
                if (event->Recipient == client && event->Get()->TaskId == taskId &&
                    event->Get()->Status.Code == TEvResourceBroker::TStatus::UNKNOWN_TASK) {
                    ++unknownErrors;
                }
            });
            TBlockEvents<TEvResourceBroker::TEvSubmitTask> submissions(env.Env, [&](const auto& event) {
                return beforeSubmit && event->Get()->Task.Type == "build_index";
            });
            TBlockEvents<TEvResourceBroker::TEvTaskOperationError> rejections(env.Env, [&](const auto& event) {
                return !beforeSubmit && event->Recipient == client && event->Get()->TaskId == taskId &&
                    event->Get()->Status.Code == TEvResourceBroker::TStatus::MEMORY_LIMIT_EXCEEDED;
            });
            auto queueScan = [&] {
                env.SendAsync(new NFake::TEvExecute([&](auto* executor, const auto&) {
                    TScanOptions options;
                    options.SetResourceBroker("build_index", 10, 1_MB);
                    options.QueueTimeout = TDuration::MilliSeconds(100);
                    options.OnAdmissionFailure = [&](const TString& reason, bool retry) {
                        UNIT_ASSERT(Timeout);
                        UNIT_ASSERT(retry);
                        UNIT_ASSERT_VALUES_EQUAL(reason, "Timed out waiting for scan admission");
                        ++failures;
                    };
                    options.Factory = [&](TScanOptions&) -> TAutoPtr<NTable::IScan> {
                        ++constructed;
                        return new TAdmissionReadyScan(finished);
                    };
                    serial = executor->QueueScan(TRowsModel::TableId, {}, 12345, options);
                }));
            };
            queueScan();
            env->WaitFor("initial submit or its rejection held", [&] {
                return beforeSubmit ? !submissions.empty() : !rejections.empty();
            });
            if constexpr (Timeout) {
                env->WaitFor("admission timeout erases the scan before rejection", [&] { return failures == 1; });
            } else {
                env.SendAsync(new NFake::TEvExecute([&](auto* executor, const auto& ctx) {
                    UNIT_ASSERT(executor->CancelScan(TRowsModel::TableId, serial));
                    ctx.Send(env.Edge, new TEvents::TEvWakeup);
                }));
                env.WaitForWakeUp();
            }
            env->WaitFor("erased scan sends cancellation", [&] { return finishes == 1; });
            env->SimulateSleep(TDuration::MilliSeconds(10));
            // Cancellation racing with a rejected or delayed submit retains
            // the broker's UNKNOWN_TASK diagnostic; the erased scan ignores it.
            UNIT_ASSERT_VALUES_EQUAL(unknownErrors, 1);
            if (beforeSubmit) {
                // This is the production expired-owner state: the executor
                // has really released the lease while the submit is delayed.
                UNIT_ASSERT(submissions.front()->Get()->Task.OwnerLease);
                UNIT_ASSERT(submissions.front()->Get()->Task.OwnerLease->expired());
            }
            submissions.Stop().Unblock();
            rejections.Stop().Unblock();
            env->SimulateSleep(TDuration::MilliSeconds(100));
            UNIT_ASSERT_VALUES_EQUAL(unknownErrors, beforeSubmit ? 2 : 1);
            UNIT_ASSERT_VALUES_EQUAL(finishes, 1);
            UNIT_ASSERT_VALUES_EQUAL(failures, Timeout ? 1 : 0);
            UNIT_ASSERT_VALUES_EQUAL(constructed, 0);
            UNIT_ASSERT(!finished);
            configure(2_MB);
            queueScan();
            env->WaitFor("new scan succeeds after delayed rejection", [&] { return finished; });
            UNIT_ASSERT_VALUES_EQUAL(constructed, 1);
        }
    }

    Y_UNIT_TEST_TWIN(DeferredReadinessResumesOnlyLiveScans, Cancel) {
        TMyEnvScans env;
        bool ready = false;
        bool finished = false;
        ui32 constructed = 0;
        ui64 serial = 0;
        std::unique_ptr<IEventHandle> resume;
        env.SendAsync(new NFake::TEvExecute([&](auto* executor, const auto&) {
            TScanOptions options;
            options.SetResourceBroker("build_index", 10, 1_MB);
            options.OnAdmissionReady = [&](TScanOptions&, std::unique_ptr<IEventHandle> event) {
                if (!ready) {
                    resume = std::move(event);
                    return false;
                }
                return true;
            };
            options.Factory = [&](TScanOptions&) -> TAutoPtr<NTable::IScan> {
                ++constructed;
                return new TAdmissionReadyScan(finished);
            };
            serial = executor->QueueScan(TRowsModel::TableId, {}, 12345, options);
        }));
        env->WaitFor("scan awaits readiness without construction", [&] { return bool(resume); });
        UNIT_ASSERT_VALUES_EQUAL(constructed, 0);
        if (Cancel) {
            env.SendAsync(new NFake::TEvExecute([&](auto* executor, const auto& ctx) {
                executor->CancelScan(TRowsModel::TableId, serial);
                ctx.Send(env.Edge, new TEvents::TEvWakeup);
            }));
            env.WaitForWakeUp();
        }
        ready = true;
        env->Send(resume.release());
        if (Cancel) {
            env->SimulateSleep(TDuration::MilliSeconds(100));
            UNIT_ASSERT_VALUES_EQUAL(constructed, 0);
            UNIT_ASSERT(!finished);
        } else {
            env->WaitFor("ready scan completes", [&] { return finished; });
            UNIT_ASSERT_VALUES_EQUAL(constructed, 1);
        }
    }

    Y_UNIT_TEST_TWIN(CancelFromDeferredAdmissionCallback, InFactory) {
        TMyEnvScans env;
        env.SendSync(env.Rows.MakeRows(1));
        bool cancelled = false;
        bool destroyed = false;
        bool failed = false;
        ui64 serial = 0;
        env.SendAsync(new NFake::TEvExecute([&](auto* executor, const auto&) {
            const ui64 snapshot = executor->MakeScanSnapshot(TRowsModel::TableId);
            const auto cancel = [&, executor, snapshot](TScanOptions& options) {
                UNIT_ASSERT(executor->CancelScan(TRowsModel::TableId, serial));
                options.SetSnapshotId(snapshot);
                cancelled = true;
            };
            TScanOptions options;
            options.SetResourceBroker("build_index", 10, 1_MB);
            if (!InFactory) {
                options.OnAdmissionReady = [cancel](TScanOptions& options, std::unique_ptr<IEventHandle>) {
                    cancel(options);
                    return false;
                };
            }
            options.Factory = [&, cancel](TScanOptions& options) -> TAutoPtr<NTable::IScan> {
                UNIT_ASSERT(InFactory);
                cancel(options);
                return new TThrowingDescriptionScan(destroyed);
            };
            options.OnAdmissionFailure = [&](const TString&, bool) { failed = true; };
            serial = executor->QueueScan(TRowsModel::TableId, {}, 12345, options);
        }));
        env->WaitFor("callback cancelled the scan", [&] { return cancelled; });
        UNIT_ASSERT_VALUES_EQUAL(destroyed, InFactory);
        UNIT_ASSERT(!failed);
        env.SendAsync(new NFake::TEvExecute([](auto* executor, const auto&) {
            executor->StartVacuum(123ull);
        }));
        env.WaitFor<NFake::TEvDataCleaned>();
    }

    void TestReadinessSnapshotReadmission(bool expire, bool throwOnExpiry) {
        TMyEnvScans env;
        env.SendSync(env.Rows.MakeRows(1));
        bool ready = false;
        bool expired = false;
        bool failed = false;
        bool finished = false;
        std::unique_ptr<IEventHandle> resume;
        TBlockEvents<TEvResourceBroker::TEvResourceAllocated> grants(env.Env, [](const auto& event) {
            const auto* resource = dynamic_cast<TResource*>(event->Get()->Cookie.Get());
            return resource && resource->Source == TResource::ESource::Scan;
        });
        env.SendAsync(new NFake::TEvExecute([&](auto* executor, const auto&) {
            TScanOptions options;
            options.SetResourceBroker("build_index", 10, 1_MB);
            options.QueueTimeout = TDuration::Seconds(60);
            options.OnAdmissionReady = [&, executor](TScanOptions& options, std::unique_ptr<IEventHandle> event) {
                if (ready) {
                    options.SetSnapshotId(executor->MakeScanSnapshot(TRowsModel::TableId));
                    return true;
                }
                resume = std::move(event);
                return false;
            };
            options.OnReadinessExpired = [&] {
                expired = true;
                if (throwOnExpiry) {
                    ythrow yexception() << "Test readiness expiry failure";
                }
            };
            options.OnAdmissionFailure = [&](const TString& reason, bool) {
                UNIT_ASSERT_STRING_CONTAINS(reason, "Test readiness expiry failure");
                failed = true;
            };
            options.Factory = [&](TScanOptions&) -> TAutoPtr<NTable::IScan> {
                return new TAdmissionReadyScan(finished);
            };
            executor->QueueScan(TRowsModel::TableId, {}, 12345, options);
        }));
        env->WaitFor("initial admission grant", [&] { return !grants.empty(); });
        grants.Unblock(1);
        env->WaitFor("scan parked for readiness", [&] { return bool(resume); });
        env->SimulateSleep(TDuration::Seconds(59));
        ready = true;
        env->Send(resume.release());
        env->WaitFor("readmission grant held", [&] { return !grants.empty(); });
        if (expire) {
            env->SimulateSleep(TDuration::Seconds(2));
        }
        UNIT_ASSERT_VALUES_EQUAL(expired, expire);
        UNIT_ASSERT_VALUES_EQUAL(failed, throwOnExpiry);
        UNIT_ASSERT(!finished);
        grants.Stop().Unblock();
        if (!throwOnExpiry) {
            env->WaitFor("scan finishes after readmission", [&] { return finished; });
        }
        env.SendAsync(new NFake::TEvExecute([](auto* executor, const auto&) {
            executor->StartVacuum(123ull);
        }));
        env.WaitFor<NFake::TEvDataCleaned>();
        UNIT_ASSERT_VALUES_EQUAL(finished, !throwOnExpiry);
        UNIT_ASSERT_VALUES_EQUAL(failed, throwOnExpiry);
        UNIT_ASSERT_VALUES_EQUAL(expired, expire);
    }

    Y_UNIT_TEST_TWIN(ReadinessExpiryKeepsReadmissionQueued, ThrowOnExpiry) {
        TestReadinessSnapshotReadmission(true, ThrowOnExpiry);
    }

    Y_UNIT_TEST(TimelyReadmissionRefreshesReadinessSnapshot) {
        TestReadinessSnapshotReadmission(false, false);
    }

    Y_UNIT_TEST(LateEagerScanGrantFinishesBrokerTask) {
        TMyEnvScans env;
        bool finished = false;
        bool failed = false;
        TBlockEvents<TEvResourceBroker::TEvResourceAllocated> grants(env.Env, [](const auto& event) {
            const auto* resource = dynamic_cast<TResource*>(event->Get()->Cookie.Get());
            return resource && resource->Source == TResource::ESource::Scan;
        });
        TBlockEvents<NOps::TEvAdmissionTimeout> timeouts(env.Env);
        env.SendAsync(new NFake::TEvExecute([&](auto* executor, const auto&) {
            TScanOptions options;
            options.SetResourceBroker("build_index", 10, 1_MB);
            options.QueueTimeout = TDuration::Seconds(1);
            options.OnAdmissionFailure = [&](const TString& reason, bool retry) {
                UNIT_ASSERT(retry);
                UNIT_ASSERT_STRING_CONTAINS(reason, "Timed out waiting for scan admission");
                failed = true;
            };
            executor->QueueScan(TRowsModel::TableId, new TAdmissionReadyScan(finished), 12345, options);
        }));
        env->WaitFor("eager grant held", [&] { return !grants.empty(); });
        const ui64 taskId = grants.front()->Get()->TaskId;
        const auto client = grants.front()->Recipient;
        bool taskFinished = false;
        auto finishes = env->AddObserver<TEvResourceBroker::TEvFinishTask>([&](auto& event) {
            if (event->Sender == client && event->Get()->TaskId == taskId) {
                taskFinished = true;
            }
        });
        env->SimulateSleep(TDuration::Seconds(2));
        grants.Stop().Unblock();
        env->WaitFor("expired eager scan finishes its broker task", [&] { return failed && taskFinished; });
        UNIT_ASSERT(!finished);
    }

    Y_UNIT_TEST(EagerScanTimesOutWhileBrokerQueueIsFull) {
        TMyEnvScans env;
        auto configure = MakeHolder<TEvResourceBroker::TEvConfigure>();
        configure->Merge = true;
        auto* queue = configure->Record.AddQueues();
        queue->SetName("queue_build_index");
        queue->MutableLimit()->SetMemory(1_MB);
        env.SendEv(MakeResourceBrokerID(), configure.Release());
        UNIT_ASSERT(env->GrabEdgeEventRethrow<TEvResourceBroker::TEvConfigureResult>(env.Edge)->Get()->Record.GetSuccess());
        env.SendEv(MakeResourceBrokerID(), new TEvResourceBroker::TEvSubmitTask(
            1, "hold index memory", {{0, 1_MB}}, "build_index", 0, {}));
        UNIT_ASSERT_VALUES_EQUAL(env->GrabEdgeEventRethrow<TEvResourceBroker::TEvResourceAllocated>(env.Edge)->Get()->TaskId, 1);

        bool finished = false;
        ui32 timeouts = 0;
        ui32 failures = 0;
        env.SendAsync(new NFake::TEvExecute([&](auto* executor, const auto&) {
            TScanOptions options;
            options.SetSnapshotId(executor->MakeScanSnapshot(TRowsModel::TableId));
            options.SetResourceBroker("build_index", 10, 1_MB);
            options.QueueTimeout = TDuration::Seconds(1);
            options.OnAdmissionTimeout = [&] {
                ++timeouts;
                return false;
            };
            options.OnAdmissionFailure = [&](const TString& reason, bool retry) {
                UNIT_ASSERT(retry);
                UNIT_ASSERT_STRING_CONTAINS(reason, "Timed out waiting for scan admission");
                ++failures;
            };
            executor->QueueScan(TRowsModel::TableId, new TAdmissionReadyScan(finished), 12345, options);
        }));
        env->WaitFor("queued eager scan timed out", [&] { return failures == 1; });
        UNIT_ASSERT_VALUES_EQUAL(timeouts, 1);
        env.SendEv(MakeResourceBrokerID(), new TEvResourceBroker::TEvFinishTask(1));
        env.SendAsync(new NFake::TEvExecute([](auto* executor, const auto&) {
            executor->StartVacuum(123ull);
        }));
        env.WaitFor<NFake::TEvDataCleaned>();
        UNIT_ASSERT(!finished);
        UNIT_ASSERT_VALUES_EQUAL(failures, 1);
    }

    Y_UNIT_TEST_TWIN(ScanAdmissionTimeoutCallbackFailureFailsScan, GrantFirst) {
        TMyEnvScans env;
        bool failed = false;
        TBlockEvents<TEvResourceBroker::TEvResourceAllocated> grants(env.Env, [](const auto& event) {
            const auto* resource = dynamic_cast<TResource*>(event->Get()->Cookie.Get());
            return resource && resource->Source == TResource::ESource::Scan;
        });
        TBlockEvents<NOps::TEvAdmissionTimeout> timeouts(env.Env, [](const auto&) { return GrantFirst; });
        env.SendAsync(new NFake::TEvExecute([&](auto* executor, const auto&) {
            TScanOptions options;
            options.SetResourceBroker("build_index", 10, 1_MB);
            options.QueueTimeout = TDuration::Seconds(1);
            options.OnAdmissionTimeout = []() -> bool {
                ythrow yexception() << "Test broker timeout failure";
            };
            options.OnAdmissionFailure = [&](const TString& reason, bool) {
                UNIT_ASSERT_STRING_CONTAINS(reason, "Test broker timeout failure");
                failed = true;
            };
            options.Factory = [](TScanOptions&) -> TAutoPtr<NTable::IScan> {
                UNIT_FAIL("The expired scan reached the factory");
                return {};
            };
            executor->QueueScan(TRowsModel::TableId, {}, 12345, options);
        }));
        env->WaitFor("grant held while the broker deadline passes", [&] { return !grants.empty(); });
        env->SimulateSleep(TDuration::Seconds(2));
        if (GrantFirst) {
            UNIT_ASSERT(!failed);
            UNIT_ASSERT(!timeouts.empty());
            grants.Unblock(1);
        }
        env->WaitFor("expired admission failed", [&] { return failed; });
        grants.Stop().Unblock();
        timeouts.Stop().Unblock();
        env->SimulateSleep(TDuration::MilliSeconds(100));
    }

    Y_UNIT_TEST_TWIN(RepeatedReadinessCyclesYieldRetry, Readmit) {
        TMyEnvScans env;
        bool ready = false;
        bool failed = false;
        bool finished = false;
        ui32 suspended = 0;
        ui32 constructed = 0;
        std::unique_ptr<IEventHandle> resume;
        TBlockEvents<TEvResourceBroker::TEvResourceAllocated> grants(env.Env, [](const auto& event) {
            const auto* resource = dynamic_cast<TResource*>(event->Get()->Cookie.Get());
            return resource && resource->Source == TResource::ESource::Scan;
        });
        env.SendAsync(new NFake::TEvExecute([&](auto* executor, const auto&) {
            TScanOptions options;
            options.SetResourceBroker("build_index", 10, 1_MB);
            if (Readmit) {
                options.QueueTimeout = TDuration::Hours(1);
                options.OnAdmissionTimeout = [] { return true; };
            }
            options.OnAdmissionReady = [&](TScanOptions&, std::unique_ptr<IEventHandle> event) {
                if (ready) {
                    return true;
                }
                ++suspended;
                resume = std::move(event);
                return false;
            };
            options.OnAdmissionFailure = [&](const TString& reason, bool retry) {
                UNIT_ASSERT(retry);
                UNIT_ASSERT_VALUES_EQUAL(reason, "Scan readiness retry limit exceeded");
                failed = true;
            };
            options.Factory = [&](TScanOptions&) -> TAutoPtr<NTable::IScan> {
                ++constructed;
                return new TAdmissionReadyScan(finished);
            };
            executor->QueueScan(TRowsModel::TableId, {}, 12345, options);
        }));
        env->WaitFor("initial readiness grant", [&] { return !grants.empty(); });
        grants.Unblock(1);
        for (ui32 attempt = 0; attempt < 32 && !failed; ++attempt) {
            env->WaitFor("readiness wait or retry", [&] { return bool(resume) || failed; });
            if (failed) {
                break;
            }
            ready = Readmit;
            env->Send(resume.release());
            if (Readmit) {
                env->WaitFor("readmission queues without constructing a scan", [&] { return !grants.empty() || failed; });
                ready = false;
                grants.Unblock(1);
            }
        }
        env->WaitFor("bounded readiness retry", [&] { return failed; });
        UNIT_ASSERT_GT(suspended, 1);
        UNIT_ASSERT_LT(suspended, 32);
        UNIT_ASSERT_VALUES_EQUAL(constructed, 0);
        UNIT_ASSERT(!finished);
        if (resume) {
            env->Send(resume.release());
        }
        env->SimulateSleep(TDuration::MilliSeconds(100));
        UNIT_ASSERT_VALUES_EQUAL(constructed, 0);
    }

    Y_UNIT_TEST_TWIN(DeferredScanUsesSnapshotSelectedDuringAdmission, SelectInFactory) {
        TMyEnvScans env;
        env.SendSync(env.Rows.MakeRows(1));
        ui64 snapshotId = 0;
        env.SendAsync(new NFake::TEvExecute([&](auto* executor, const auto& ctx) {
            snapshotId = executor->MakeScanSnapshot(TRowsModel::TableId);
            ctx.Send(env.Edge, new TEvents::TEvWakeup);
        }));
        env.WaitForWakeUp();
        env.SendSync(env.Rows.MakeRows(1));

        env.SendAsync(new NFake::TEvExecute([&](auto* executor, const auto& ctx) {
            TScanOptions options;
            options.SetResourceBroker("build_index", 10, 1_MB);
            if (!SelectInFactory) {
                options.OnAdmissionReady = [&](TScanOptions& admitted, std::unique_ptr<IEventHandle>) {
                    admitted.SetSnapshotId(snapshotId);
                    return true;
                };
            }
            options.Factory = [&, tablet = ctx.SelfID](TScanOptions& admitted) -> TAutoPtr<NTable::IScan> {
                if (SelectInFactory) {
                    admitted.SetSnapshotId(snapshotId);
                }
                return new TDummyScan(tablet, false, NTable::EStatus::Done, 1);
            };
            executor->QueueScan(TRowsModel::TableId, {}, TTestFlatTablet::ScanCookie, options);
        }));
        env.WaitFor<TEvTestFlatTablet::TEvScanFinished>();
        env.SendAsync(new NFake::TEvExecute([](auto* executor, const auto&) {
            executor->StartVacuum(123ull);
        }));
        env.WaitFor<NFake::TEvDataCleaned>();
    }

    Y_UNIT_TEST(DeferredBrokerRejectionCompletesWithoutFailureCallback) {
        TMyEnvScans env;
        bool constructed = false;
        env.SendAsync(new NFake::TEvExecute([&](auto* executor, const auto&) {
            TScanOptions options;
            options.SetResourceBroker("build_index", 10, Max<ui64>());
            options.Factory = [&](TScanOptions&) -> TAutoPtr<NTable::IScan> {
                constructed = true;
                return {};
            };
            executor->QueueScan(TRowsModel::TableId, {}, TTestFlatTablet::ScanCookie, options);
        }));
        env.WaitFor<TEvTestFlatTablet::TEvScanFinished>();
        UNIT_ASSERT(!constructed);
    }

    Y_UNIT_TEST(UnmeteredEagerIndexScanRejectedAtZeroLimit) {
        TMyEnvScans env;
        auto configure = MakeHolder<TEvResourceBroker::TEvConfigure>();
        configure->Merge = true;
        auto* queue = configure->Record.AddQueues();
        queue->SetName("queue_build_index");
        queue->MutableLimit()->SetMemory(0);
        env.SendEv(MakeResourceBrokerID(), configure.Release());
        UNIT_ASSERT(env->GrabEdgeEventRethrow<TEvResourceBroker::TEvConfigureResult>(env.Edge)->Get()->Record.GetSuccess());

        bool finished = false;
        size_t failures = 0;
        env.SendAsync(new NFake::TEvExecute([&](auto* executor, const auto&) {
            TScanOptions options;
            options.SetResourceBroker("build_index", 10);
            options.OnAdmissionFailure = [&](const TString& reason, bool) {
                UNIT_ASSERT_STRING_CONTAINS(reason, "scan memory reservation exceeds the current broker limit");
                ++failures;
            };
            executor->QueueScan(TRowsModel::TableId, new TAdmissionReadyScan(finished), 12345, options);
        }));
        env->WaitFor("unmetered eager index scan rejected", [&] { return failures == 1; });
        UNIT_ASSERT(!finished);
    }

    Y_UNIT_TEST(AdmittedEagerStartupFailureNotifiesCaller) {
        TMyEnvScans env;
        bool destroyed = false;
        bool queued = false;
        size_t failures = 0;
        env.SendAsync(new NFake::TEvExecute([&](auto* executor, const auto&) {
            TScanOptions options;
            options.SetSnapshotId(executor->MakeScanSnapshot(TRowsModel::TableId));
            options.SetResourceBroker("build_index", 10, 1_MB);
            options.OnAdmissionFailure = [&](const TString& reason, bool retry) {
                UNIT_ASSERT(queued && retry);
                UNIT_ASSERT_STRING_CONTAINS(reason, "Cannot describe test scan");
                ++failures;
                TActivationContext::Send(new IEventHandle(env.Edge, {}, new TEvents::TEvWakeup));
            };
            queued = executor->QueueScan(TRowsModel::TableId, new TThrowingDescriptionScan(destroyed), 0, options) != 0;
        }));
        env.WaitForWakeUp();
        UNIT_ASSERT_VALUES_EQUAL(failures, 1);
        UNIT_ASSERT(destroyed);
        env.SendAsync(new NFake::TEvExecute([](auto* executor, const auto&) { executor->StartVacuum(123ull); }));
        env.WaitFor<NFake::TEvDataCleaned>();
    }

    Y_UNIT_TEST_TWIN(ScanStartFailureReleasesPreparedSnapshot, Deferred) {
        TMyEnvScans env;
        env.SendSync(env.Rows.MakeRows(1));
        bool failed = false;
        bool destroyed = false;
        env.SendAsync(new NFake::TEvExecute([&](auto* executor, const auto& ctx) {
            TScanOptions options;
            options.SetSnapshotId(executor->MakeScanSnapshot(TRowsModel::TableId));
            if (Deferred) {
                options.SetResourceBroker("build_index", 10, 1_MB);
                options.Factory = [&](TScanOptions&) -> TAutoPtr<NTable::IScan> {
                    return new TThrowingDescriptionScan(destroyed);
                };
                options.OnAdmissionFailure = [&](const TString& reason, bool retry) {
                    UNIT_ASSERT(retry);
                    UNIT_ASSERT_STRING_CONTAINS(reason, "Cannot describe test scan");
                    failed = true;
                    TActivationContext::Send(new IEventHandle(env.Edge, {}, new TEvents::TEvWakeup));
                };
                executor->QueueScan(TRowsModel::TableId, {}, 0, options);
            } else {
                options.DisableResourceBroker();
                try {
                    executor->QueueScan(TRowsModel::TableId, new TThrowingDescriptionScan(destroyed), 0, options);
                } catch (const std::exception& exc) {
                    UNIT_ASSERT_STRING_CONTAINS(exc.what(), "Cannot describe test scan");
                    failed = true;
                    ctx.Send(env.Edge, new TEvents::TEvWakeup);
                }
            }
        }));
        env.WaitForWakeUp();
        UNIT_ASSERT(failed);
        UNIT_ASSERT(destroyed);
        env.SendAsync(new NFake::TEvExecute([](auto* executor, const auto&) {
            executor->StartVacuum(123ull);
        }));
        env.WaitFor<NFake::TEvDataCleaned>();
    }

    Y_UNIT_TEST_TWIN(DeferredScanFailureReleasesPreparedSnapshot, ThrowFactory) {
        TMyEnvScans env;
        env.SendSync(env.Rows.MakeRows(1));
        bool failed = false;
        env.SendAsync(new NFake::TEvExecute([&](auto* executor, const auto&) {
            const ui64 snapshot = executor->MakeScanSnapshot(TRowsModel::TableId);
            TScanOptions options;
            options.SetSnapshotId(snapshot);
            options.SetResourceBroker("build_index", 10, 1_MB);
            options.Factory = [](TScanOptions&) -> TAutoPtr<NTable::IScan> {
                if (ThrowFactory) {
                    ythrow yexception() << "Cannot construct test scan";
                }
                return {};
            };
            options.OnAdmissionFailure = [&](const TString&, bool retry) {
                UNIT_ASSERT(retry);
                failed = true;
                TActivationContext::Send(new IEventHandle(env.Edge, {}, new TEvents::TEvWakeup));
            };
            executor->QueueScan(TRowsModel::TableId, {}, 0, options);
        }));
        env.WaitForWakeUp();
        UNIT_ASSERT(failed);
        // A missing ReleaseScanLocks leaves the prepared snapshot's GC barrier
        // behind even after its pointers die, and vacuum cannot complete.
        env.SendAsync(new NFake::TEvExecute([](auto* executor, const auto&) {
            executor->StartVacuum(123ull);
        }));
        env.WaitFor<NFake::TEvDataCleaned>();
    }

    Y_UNIT_TEST_TWIN(DeferredScanFailureReleasesLateSelectedSnapshot, ThrowFactory) {
        TMyEnvScans env;
        env.SendSync(env.Rows.MakeRows(1));
        bool failed = false;
        env.SendAsync(new NFake::TEvExecute([&](auto* executor, const auto&) {
            const ui64 snapshot = executor->MakeScanSnapshot(TRowsModel::TableId);
            TScanOptions options;
            options.SetResourceBroker("build_index", 10, 1_MB);
            options.OnAdmissionReady = [snapshot](TScanOptions& admitted, std::unique_ptr<IEventHandle>) {
                admitted.SetSnapshotId(snapshot);
                return true;
            };
            options.Factory = [](TScanOptions&) -> TAutoPtr<NTable::IScan> {
                if (ThrowFactory) {
                    ythrow yexception() << "Cannot construct test scan";
                }
                return {};
            };
            options.OnAdmissionFailure = [&](const TString&, bool retry) {
                UNIT_ASSERT(retry);
                failed = true;
                TActivationContext::Send(new IEventHandle(env.Edge, {}, new TEvents::TEvWakeup));
            };
            executor->QueueScan(TRowsModel::TableId, {}, 0, options);
        }));
        env.WaitForWakeUp();
        UNIT_ASSERT(failed);
        // A missing ReleaseScanLocks leaves the prepared snapshot's GC barrier
        // behind even after its pointers die, and vacuum cannot complete.
        env.SendAsync(new NFake::TEvExecute([](auto* executor, const auto&) {
            executor->StartVacuum(123ull);
        }));
        env.WaitFor<NFake::TEvDataCleaned>();
    }

    Y_UNIT_TEST(TestPostponedScanSnapshotMVCC) {
        TMyEnvScans env;

        env.SendSync(env.Rows.VersionTo(TRowVersion(1, 10)).MakeRows(111));
        env.SendSync(new TEvTestFlatTablet::TEvQueueScan(111, TRowVersion(1, 15), true));
        env.SendSync(env.Rows.VersionTo(TRowVersion(2, 20)).MakeRows(111));
        env.SendAsync(new TEvTestFlatTablet::TEvStartQueuedScan());
        env.GrabEdgeEvent<TEvTestFlatTablet::TEvScanFinished>();
    }

}

Y_UNIT_TEST_SUITE(TFlatTableExecutor_ResourceProfile) {

    struct TTaskSequence {
        struct TEvent {
            ui32 EventType;
            TString TaskType;
        };

        TTaskSequence()
        {}

        void Add(ui32 event, const TString &task = "")
        {
            Events.push_back({event, task});
        }

        bool operator()(IEventHandle &ev) {
            if (Current == Events.size())
                return false;

            auto &event = Events[Current];
            bool match = false;
            if (ev.GetTypeRewrite() == event.EventType) {
                if (ev.GetTypeRewrite() == NResourceBroker::TEvResourceBroker::EvSubmitTask) {
                    auto *e = ev.Get<NResourceBroker::TEvResourceBroker::TEvSubmitTask>();
                    if (e->Task.Type == event.TaskType) {
                        match = true;
                    }
                } else if (ev.GetTypeRewrite() == NResourceBroker::TEvResourceBroker::EvUpdateTask) {
                    auto *e = ev.Get<NResourceBroker::TEvResourceBroker::TEvUpdateTask>();
                    if (e->Type == event.TaskType) {
                        match = true;
                    }
                } else {
                    Y_ENSURE(!event.TaskType);
                    match = true;
                }
            }

            if (match) {
                ++Current;
            }

            return Current == Events.size();
        }

        TVector<TEvent> Events;
        size_t Current = 0;
    };

    struct TMemoryCheckEntry {
        struct TEntryEvents {
            TString MergeTask;
            TString UpdateTask;
            TString SubmitTask;
            ui32 FinishTasks;

            TEntryEvents(const TString &submitTask = "",
                         const TString &updateTask = "",
                         const TString &mergeTask = "",
                         ui32 finishTasks = 0)
                : MergeTask(mergeTask)
                , UpdateTask(updateTask)
                , SubmitTask(submitTask)
                , FinishTasks(finishTasks)
            {}
        };

        TVector<ui64> Keys;
        ui64 NewSize;
        bool Static;
        bool Hold;
        ui64 HoldSize;
        bool Use;
        bool Finish;
        bool OutOfMemory;
        TEntryEvents Events;

        TMemoryCheckEntry(std::initializer_list<ui64> keys, ui64 newSize, TEntryEvents events,
                          bool isStatic = false, bool outOfMemory = false)
            : Keys(keys)
            , NewSize(newSize)
            , Static(isStatic)
            , Hold(false)
            , HoldSize(0)
            , Use(false)
            , Finish(false)
            , OutOfMemory(outOfMemory)
            , Events(std::move(events))
        {}

        TMemoryCheckEntry(ui64 newSize, TEntryEvents events,
                          bool isStatic = false, bool outOfMemory = false)
            : NewSize(newSize)
            , Static(isStatic)
            , Hold(false)
            , HoldSize(0)
            , Use(false)
            , Finish(false)
            , OutOfMemory(outOfMemory)
            , Events(std::move(events))
        {}

        TMemoryCheckEntry(bool hold, ui64 newSize, TEntryEvents events,
                          bool isStatic = false, bool outOfMemory = false)
            : NewSize(newSize)
            , Static(isStatic)
            , Hold(hold)
            , HoldSize(0)
            , Use(false)
            , Finish(hold)
            , OutOfMemory(outOfMemory)
            , Events(std::move(events))
        {}

        TMemoryCheckEntry(bool hold, bool use, ui64 newSize, TEntryEvents events,
                          bool isStatic = false, bool outOfMemory = false)
            : NewSize(newSize)
            , Static(isStatic)
            , Hold(hold)
            , HoldSize(0)
            , Use(use)
            , Finish(hold)
            , OutOfMemory(outOfMemory)
            , Events(std::move(events))
        {}

        TMemoryCheckEntry(bool hold, bool use, bool finish, ui64 newSize, TEntryEvents events,
                          bool isStatic = false, bool outOfMemory = false)
            : NewSize(newSize)
            , Static(isStatic)
            , Hold(hold)
            , HoldSize(0)
            , Use(use)
            , Finish(finish)
            , OutOfMemory(outOfMemory)
            , Events(std::move(events))
        {}

        TMemoryCheckEntry(ui64 hold, ui64 newSize, TEntryEvents events,
                          bool isStatic = false, bool outOfMemory = false)
            : NewSize(newSize)
            , Static(isStatic)
            , Hold(true)
            , HoldSize(hold)
            , Use(false)
            , Finish(true)
            , OutOfMemory(outOfMemory)
            , Events(std::move(events))
        {}

        TMemoryCheckEntry(ui64 hold, bool use, ui64 newSize, TEntryEvents events,
                          bool isStatic = false, bool outOfMemory = false)
            : NewSize(newSize)
            , Static(isStatic)
            , Hold(true)
            , HoldSize(hold)
            , Use(use)
            , Finish(true)
            , OutOfMemory(outOfMemory)
            , Events(std::move(events))
        {}
    };

    struct TTxSetResourceProfile : public ITransaction {
        TString ProfileName;

        TTxSetResourceProfile(const TString &name) : ProfileName(name) {}

        bool Execute(TTransactionContext &txc, const TActorContext &) override {
            txc.DB.Alter().SetExecutorResourceProfile(ProfileName);
            return true;
        }

        void Complete(const TActorContext &ctx) override {
            ctx.Send(ctx.SelfID, new NFake::TEvReturn);
        }
    };

    struct TTxCheckResourceProfile : public ITransaction {
        TString ProfileName;

        TTxCheckResourceProfile(const TString &name) : ProfileName(name) {}

        bool Execute(TTransactionContext &txc, const TActorContext&) override {
            UNIT_ASSERT_VALUES_EQUAL(txc.DB.GetScheme().Executor.ResourceProfile, ProfileName);
            return true;
        }

        void Complete(const TActorContext &ctx) override {
            ctx.Send(ctx.SelfID, new NFake::TEvReturn);
        }
    };

    struct TTxRequestMemory : public ITransaction {
        struct TRequest {
            TVector<ui64> Keys;
            ui64 TxDataSize;
            bool StaticResult;
            bool OutOfMemoryResult;
            bool Hold;
            bool Use;
            ui64 HoldSize;
            bool Finish;
        };

        using TRequests = TVector<TRequest>;

        struct TCfg {
            bool Static = false;
            bool Dynamic = false;
        };

        const TCfg Cfg;
        TRequests Requests;
        size_t ReqNo = 0;
        TAutoPtr<TMemoryToken> Token;

        TTxRequestMemory(TRequests requests, size_t reqNo, TAutoPtr<TMemoryToken> token, TCfg cfg)
            : Cfg(cfg)
            , Requests(requests)
            , ReqNo(reqNo)
            , Token(token)
        {}

        bool Execute(TTransactionContext &txc, const TActorContext &/*ctx*/) override {
            if (ReqNo) {
                auto &prev = Requests[ReqNo - 1];

                if (!prev.Finish) {
                    UNIT_ASSERT(!prev.OutOfMemoryResult);
                    UNIT_ASSERT(Cfg.Dynamic || Cfg.Static || prev.TxDataSize <= txc.GetMemoryLimit());
                    if (prev.StaticResult)
                        UNIT_ASSERT_VALUES_EQUAL(txc.GetTaskId(), 0);
                    else
                        UNIT_ASSERT(txc.GetTaskId() > 0);
                }
            }

            if (ReqNo == Requests.size())
                return true;

            auto &req = Requests[ReqNo++];
            ui64 mem = txc.GetMemoryLimit();

            if (req.Use) {
                UNIT_ASSERT(Token);
                mem = Token->GCToken->Size;
                txc.UseMemoryToken(std::move(Token));
                Token = nullptr;
            }

            if (req.Hold) {
                if (req.HoldSize) {
                    Token = txc.HoldMemory(req.HoldSize);
                    if (!req.Use)
                        mem -= req.HoldSize;
                } else {
                    Token = txc.HoldMemory();
                    if (!req.Use)
                        mem = 0;
                }
            }

            if (req.Finish)
                return true;

            if (req.TxDataSize) {
                UNIT_ASSERT(req.TxDataSize >= mem);
                txc.RequestMemory(req.TxDataSize - mem);
            } else {
                txc.RequestMemory(1);
            }

            if (!req.Keys.empty()) {
                for (auto val : req.Keys) {
                    ui64 key1 = val;
                    TRawTypeValue key[] = {TRawTypeValue(&key1, sizeof(key1), NScheme::NTypeIds::Int64)};
                    NTable::TTag tags[] = {TRowsModel::ColumnKeyId};
                    NTable::TRowState row;
                    txc.DB.Select(TRowsModel::TableId, {key, 1}, {tags, 1}, row);
                }
            }

            return false;
        }

        void Complete(const TActorContext &ctx) override {
            if (ReqNo)
                UNIT_ASSERT(!Requests[ReqNo - 1].OutOfMemoryResult);
            if (ReqNo == Requests.size())
                ctx.Send(ctx.SelfID, new NFake::TEvReturn);
            else
                ctx.Send(ctx.SelfID, new NFake::TEvExecute{ new TTxRequestMemory(Requests, ReqNo, std::move(Token), Cfg) });
        }

        void Terminate(ETerminationReason reason, const TActorContext &ctx) override {
            UNIT_ASSERT_EQUAL(reason, ETerminationReason::MemoryLimitExceeded);
            UNIT_ASSERT(ReqNo);
            UNIT_ASSERT(Requests[ReqNo - 1].OutOfMemoryResult);

            ctx.Send(ctx.SelfID, new NFake::TEvReturn);
        }

        void ReleaseTxData(TTxMemoryProvider &provider, const TActorContext &/*ctx*/) override {
            if ((provider.GetTaskId() && Cfg.Dynamic)
                || (!provider.GetTaskId() && Cfg.Static))
                Token = provider.HoldMemory();
        }
    };

    struct TMyEnvProfiles : public TMyEnvBase {

        TMyEnvProfiles()
        {
            Env.SetLogPriority(NKikimrServices::RESOURCE_BROKER, NActors::NLog::PRI_DEBUG);
            Env.SetLogPriority(NKikimrServices::TABLET_EXECUTOR, NActors::NLog::PRI_DEBUG);
            SetupProfile("profile1");
            FireDummyTablet();
            SendSync(Rows.MakeScheme(MakeCompactionPolicy()));
            SendSync(new NFake::TEvExecute(new TTxSetResourceProfile("profile1")));

            Profile = Env.GetAppData().ResourceProfiles->GetProfile(NKikimrTabletBase::TTabletTypes::Unknown, "profile1");
        }

        ~TMyEnvProfiles()
        {
            SendSync(new TEvents::TEvPoison, false, true);
        }

        static TCompactionPolicy* MakeCompactionPolicy()
        {
            auto *policy = new TCompactionPolicy();
            policy->InMemSizeToSnapshot = 40 * 1024 *1024;
            policy->InMemStepsToSnapshot = 5;
            policy->InMemForceStepsToSnapshot = 5;
            policy->InMemForceSizeToSnapshot = 64 * 1024 * 1024;
            policy->InMemResourceBrokerTask = NLocalDb::LegacyQueueIdToTaskName(0);
            policy->ReadAheadHiThreshold = 100000;
            policy->ReadAheadLoThreshold = 50000;
            policy->Generations.push_back({100 * 1024 * 1024, 100, 100, 200 * 1024 * 1024, NLocalDb::LegacyQueueIdToTaskName(1), true});
            return policy;
        }

        void SetupProfile(const TString profileName)
        {
            auto &appData = Env.GetAppData();
            appData.ResourceProfiles = new TResourceProfiles;

            TResourceProfiles::TResourceProfile profile;
            profile.SetTabletType(NKikimrTabletBase::TTabletTypes::Unknown);
            profile.SetName(profileName);
            profile.SetStaticTabletTxMemoryLimit(100 << 20);
            profile.SetStaticTxMemoryLimit(15 << 10);
            profile.SetTxMemoryLimit(300 << 20);
            profile.SetInitialTxMemory(1 << 10);
            profile.SetSmallTxMemoryLimit(40 << 10);
            profile.SetMediumTxMemoryLimit(100 << 10);
            profile.SetSmallTxTaskType("small_transaction");
            profile.SetMediumTxTaskType("medium_transaction");
            profile.SetLargeTxTaskType("large_transaction");
            appData.ResourceProfiles->AddProfile(profile);
        }

        void CheckMemoryRequest(std::initializer_list<TMemoryCheckEntry> list,
                                    TTxRequestMemory::TCfg cfg = { },
                                    bool follower = false)
        {
            TAutoPtr<TTxRequestMemory> event = new TTxRequestMemory({ }, 0, nullptr, cfg);

            TTaskSequence sequence;

            for (auto &entry : list) {
                event->Requests.push_back({entry.Keys, entry.NewSize, entry.Static, entry.OutOfMemory,
                            entry.Hold, entry.Use, entry.HoldSize, entry.Finish});
                if (entry.Events.MergeTask) {
                    sequence.Add(NResourceBroker::TEvResourceBroker::EvUpdateTask, entry.Events.MergeTask);
                    sequence.Add(NResourceBroker::TEvResourceBroker::EvFinishTask);
                }
                if (entry.Events.UpdateTask) {
                    sequence.Add(NResourceBroker::TEvResourceBroker::EvUpdateTask, entry.Events.UpdateTask);
                    sequence.Add(NResourceBroker::TEvResourceBroker::EvResourceAllocated);
                }
                if (entry.Events.SubmitTask) {
                    sequence.Add(NResourceBroker::TEvResourceBroker::EvSubmitTask, entry.Events.SubmitTask);
                    sequence.Add(NResourceBroker::TEvResourceBroker::EvResourceAllocated);
                }
                for (ui32 i = 0; i < entry.Events.FinishTasks; ++i) {
                    sequence.Add(NResourceBroker::TEvResourceBroker::EvFinishTask);
                }
            }

            if (follower) {
                SendFollowerAsync(new NFake::TEvExecute{ event.Release() });
            } else {
                SendAsync(new NFake::TEvExecute{ event.Release() });
            }

            if (!sequence.Events.empty()) {
                TDispatchOptions options;
                options.FinalEvents.emplace_back(sequence);
                Env.DispatchEvents(options);
            }

            WaitForWakeUp();
        }

        void CheckMemoryRequestFollower(std::initializer_list<TMemoryCheckEntry> list,
                                     TTxRequestMemory::TCfg cfg = { })
        {
            return CheckMemoryRequest(list, std::move(cfg), /* follower */ true);
        }

        TResourceProfiles::TPtr Profile;
        TRowsModel Rows;
    };


    Y_UNIT_TEST(TestExecutorSetResourceProfile) {
        TMyEnvProfiles env;

        env.SendSync(new NFake::TEvExecute{ new TTxCheckResourceProfile("profile1") });
        env.SendSync(new TEvents::TEvPoison(), false, true);
        env.FireDummyTablet();
        env.SendSync(new NFake::TEvExecute{ new TTxCheckResourceProfile("profile1") }, true);
    }

    Y_UNIT_TEST(TestExecutorRequestTxData) {
        TMyEnvProfiles env;

        // Request static memory.
        env.CheckMemoryRequest(
                           {{10 << 10, {}, true}});
        // Request dynamic memory (small task).
        env.CheckMemoryRequest(
                           {{20 << 10, {"small_transaction"}}});
        // Request dynamic memory (medium task).
        env.CheckMemoryRequest(
                           {{50 << 10, {"medium_transaction"}}});
        // Request dynamic memory (large task).
        env.CheckMemoryRequest(
                           {{110 << 10, {"large_transaction"}}});
        // Request static memory, into small task, into medium task, into large task.
        env.CheckMemoryRequest(
                           {{10 << 10, {}, true},
                            {20 << 10, {"small_transaction"}},
                            {50 << 10, {"", "medium_transaction"}},
                            {110 << 10, {"", "large_transaction"}}});
    }

    Y_UNIT_TEST(TestExecutorStaticMemoryLimits) {
        TMyEnvProfiles env;

        const ui64 limit = env.Profile->GetStaticTabletTxMemoryLimit();

        // Check static tablet limit has priority over tx limits.
        env.Profile->SetStaticTxMemoryLimit(limit * 2);
        env.CheckMemoryRequest({{limit + 1, {"large_transaction"}}});

        // Check unlimited tablet memory.
        env.Profile->SetStaticTabletTxMemoryLimit(0);
        env.CheckMemoryRequest({{limit + 1, {}, true}});
        env.CheckMemoryRequest({{limit * 2 + 1, {"large_transaction"}}});

        // Check unlimited tx memory.
        env.Profile->SetStaticTxMemoryLimit(0);
        env.CheckMemoryRequest({{limit * 2 + 1, {}, true}});
    }

    Y_UNIT_TEST(TestExecutorReuseStaticMemory) {
        TMyEnvProfiles env;

        env.Profile->SetStaticTxMemoryLimit(100 << 20);
        // Check static tablet memory is freed and reused by transactions.
        for (int i = 0; i < 100; ++i) {
            if (i % 2) {
                env.CheckMemoryRequest(
                                   {{50 << 20, {}, true},
                                    {150 << 20, {"large_transaction"}}});
            } else {
                env.CheckMemoryRequest(
                                   {{50 << 20, {}, true}});
            }
        }
    }

    Y_UNIT_TEST(TestExecutorTxDataLimitExceeded) {
        TMyEnvProfiles().CheckMemoryRequest({{500 << 20, {}, false, true}});
    }

    Y_UNIT_TEST(TestExecutorRequestPages) {
        TMyEnvProfiles env;

        env.SendSync(env.Rows.MakeRows(100, 2 << 10));

        // Static memory for pages.
        env.CheckMemoryRequest(
                           {{{1}, 0, {}, true}});
        // Dynamic memory for pages.
        env.CheckMemoryRequest(
                           {{{1, 2, 3, 4, 5, 6, 7, 8, 9, 10, 11}, 0, {"small_transaction"}}});
        // Dynamic memory for pages.
        env.CheckMemoryRequest(
                           {{{1, 2, 3, 4, 5, 6, 7, 8, 9, 10, 11, 12, 13, 14, 15,
                              16, 17, 18, 19, 20, 21, 22, 23, 24, 25, 26, 27, 28, 29, 30},
                             0, {"medium_transaction"}}});
        // Dynamic memory for pages.
        env.CheckMemoryRequest(
                           {{{1, 2, 3, 4, 5, 6, 7, 8, 9, 10,
                              11, 12, 13, 14, 15, 16, 17, 18, 19, 20,
                              21, 22, 23, 24, 25, 26, 27, 28, 29, 30,
                              31, 32, 33, 34, 35, 36, 37, 38, 39, 40,
                              41, 42, 43, 44, 45, 46, 47, 48, 49, 50,
                              51, 52, 53, 54, 55, 56, 57, 58, 59, 60,
                              61, 62, 63, 64, 65, 66, 67, 68, 69, 70,
                              71, 72, 73, 74, 75, 76, 77, 78, 79, 80,
                              81, 82, 83, 84, 85, 86, 87, 88, 89, 90},
                             0, {"large_transaction"}}});
    }

    Y_UNIT_TEST(TestExecutorPageLimitExceeded) {
        TMyEnvProfiles env;

        env.Profile->SetTxMemoryLimit(50 << 10);
        env.SendSync(env.Rows.MakeRows(20, 10 << 10));

        // Pages are out of tx limit.
        env.CheckMemoryRequest(
                           {{{1, 2, 3, 4, 5, 6, 7, 8, 9, 10, 11}, 0, {}, false, true}});
    }

    Y_UNIT_TEST(TestExecutorRequestMemory) {
        TMyEnvProfiles env;

        env.SendSync(env.Rows.MakeRows(100, 2 << 10));

        // Static memory.
        env.CheckMemoryRequest(
                           {{{1}, 4 << 10, {}, true}});
        // Dynamic memory.
        env.CheckMemoryRequest(
                           {{{1, 2, 3, 4, 5}, 14 << 10, {"small_transaction"}}});
        // Dynamic memory.
        env.CheckMemoryRequest(
                           {{{1, 2, 3, 4, 5, 6, 7, 8, 9, 10}, 35 << 10, {"medium_transaction"}}});
        // Dynamic memory.
        env.CheckMemoryRequest(
                           {{{1, 2, 3, 4, 5, 6, 7, 8, 9, 10}, 95 << 10, {"large_transaction"}}});
    }

    Y_UNIT_TEST(TestExecutorRequestMemoryFollower) {
        TMyEnvProfiles env;

        env.SendSync(env.Rows.MakeRows(100, 2 << 10));

        env.FireDummyFollower(1);

        // Static memory.
        env.CheckMemoryRequestFollower(
                           {{{1}, 4 << 10, {}, true}});
        // Dynamic memory.
        env.CheckMemoryRequestFollower(
                           {{{1, 2, 3, 4, 5}, 14 << 10, {"small_transaction"}}});
        // Dynamic memory.
        env.CheckMemoryRequestFollower(
                           {{{1, 2, 3, 4, 5, 6, 7, 8, 9, 10}, 35 << 10, {"medium_transaction"}}});
        // Dynamic memory.
        env.CheckMemoryRequestFollower(
                           {{{1, 2, 3, 4, 5, 6, 7, 8, 9, 10}, 95 << 10, {"large_transaction"}}});
    }

    Y_UNIT_TEST(TestExecutorMemoryLimitExceeded) {
        TMyEnvProfiles env;

        env.Profile->SetTxMemoryLimit(50 << 10);
        env.SendSync(env.Rows.MakeRows(20, 2 << 10));

        // Memory is out of tx limit.
        env.CheckMemoryRequest({{{1, 2, 3, 4, 5}, 45 << 10, {}, false, true}});
    }

    Y_UNIT_TEST(TestExecutorPreserveTxData) {
        TMyEnvProfiles env;

        // Preserved static replaces static.
        env.CheckMemoryRequest(
                           {{10 << 10, {}, true},
                            {true, 0, {}, true},
                            {12 << 10, {}, true},
                            {false, true, 0, {}, true}});
        // Preserved static replaces dynamic.
        env.CheckMemoryRequest(
                           {{10 << 10, {}, true},
                            {true, 0, {}, true},
                            {20 << 10, {"small_transaction"}},
                            {false, true, 0, {}}});
        // Preserved dynamic replaces static.
        env.CheckMemoryRequest(
                           {{20 << 10, {"small_transaction"}},
                            {true, 0, {}},
                            {10 << 10, {}, true},
                            {false, true, 0, {}}});
        // Preserved dynamic replaces dynamic.
        env.CheckMemoryRequest(
                           {{20 << 10, {"small_transaction"}},
                            {true, 0, {}},
                            {20 << 10, {"small_transaction"}},
                            {false, true, 0, {}}});

        // Preserved static replaces static.
        env.CheckMemoryRequest(
                           {{10 << 10, {}, true},
                            {true, 0, {}, true},
                            {12 << 10, {}, true},
                            {false, true, 11 << 10, {}, true}});
        // Preserved static replaces dynamic.
        env.CheckMemoryRequest(
                           {{10 << 10, {}, true},
                            {true, 0, {}, true},
                            {20 << 10, {"small_transaction"}},
                            {false, true, 30 << 10, {}}});
        // Preserved dynamic replaces static.
        env.CheckMemoryRequest(
                           {{20 << 10, {"small_transaction"}},
                            {true, 0, {}},
                            {10 << 10, {}, true},
                            {false, true, 50 << 10, {"", "medium_transaction"}}});
        // Preserved dynamic replaces dynamic.
        env.CheckMemoryRequest(
                           {{20 << 10, {"small_transaction"}},
                            {true, 0, {}, true},
                            {20 << 10, {"small_transaction"}},
                            {false, true, 50 << 10, {"", "medium_transaction", "small_transaction"}}});

        // Preserved static replaces static.
        env.CheckMemoryRequest(
                           {{10 << 10, {}, true},
                            {true, 0, {}, true},
                            {12 << 10, {}, true},
                            {false, true, 500 << 20, {}, true, true}});
        // Preserved static replaces dynamic.
        env.CheckMemoryRequest(
                           {{10 << 10, {}, true},
                            {true, 0, {}, true},
                            {20 << 10, {"small_transaction"}},
                            {false, true, 500 << 20, {}, false, true}});
        // Preserved dynamic replaces static.
        env.CheckMemoryRequest(
                           {{20 << 10, {"small_transaction"}},
                            {true, 0, {}},
                            {10 << 10, {}, true},
                            {false, true, 500 << 20, {}, false, true}});
        // Preserved dynamic replaces dynamic.
        env.CheckMemoryRequest(
                           {{20 << 10, {"small_transaction"}},
                            {true, 0, {}, true},
                            {20 << 10, {"small_transaction"}},
                            {false, true, 500 << 20, {}, false, true}});
    }

    Y_UNIT_TEST(TestExecutorTxDataGC) {
        TMyEnvProfiles env;

        // Preserve dynamic and drop it.
        env.CheckMemoryRequest(
                           {{50 << 20, {"large_transaction"}},
                            {true, 0, {}}});
    }

    Y_UNIT_TEST(TestExecutorTxPartialDataHold) {
        TMyEnvProfiles env;

        // Hold part of static data.
        env.CheckMemoryRequest(
                           {{10 << 10, {}, true},
                            {(ui64)(5 << 10), 0, {}, true},
                            {false, true, 0, {}, true}});
        // Hold part of dynamic data.
        env.CheckMemoryRequest(
                           {{20 << 10, {"small_transaction"}},
                            {(ui64)(10 << 10), 0, {}},
                            {false, true, 0, {}}});
    }

    Y_UNIT_TEST(TestExecutorTxHoldAndUse) {
        TMyEnvProfiles env;

        // Hold part of static data.
        env.CheckMemoryRequest(
                           {{10 << 10, {}, true},
                            {(ui64)(5 << 10), 0, {}, true},
                            {true, true, 0, {}, true}});
        // Hold part of dynamic data. Merge two small tasks into one medium.
        env.CheckMemoryRequest(
                           {{20 << 10, {"small_transaction"}},
                            {(ui64)(15 << 10), 0, {}},
                            {30 << 10, {"small_transaction"}},
                            {true, true, 0, {"", "", ""}},
                            {30 << 10, {"small_transaction"}},
                            {false, true, 0, {"", "", "medium_transaction"}}});
    }

    Y_UNIT_TEST(TestExecutorTxHoldOnRelease) {
        TMyEnvProfiles env;

        // Hold dynamic data on task extend. Merge two small tasks into one medium.
        env.CheckMemoryRequest(
                           {{20 << 10, {"small_transaction"}},
                            // 20KB is captured on ReleaseTxData -> small task is requested.
                            {30 << 10, {"small_transaction"}},
                            {false, true, 0, {"", "", "medium_transaction", 1}}},
                            { false /* static */, true /* dynamic */ });
    }

    Y_UNIT_TEST(TestUpdateConfig) {
        TMyEnvProfiles env;

        // Request dynamic memory (large task).
        env.CheckMemoryRequest({{110 << 10, {"large_transaction"}}});

        // Gen new profile with no required profile. EvUpdateConfig should cause
        // default profile to be chosen then.
        env.SetupProfile("profile2");
        env.SendAsync(new TEvTablet::TEvUpdateConfig(env->GetAppData().ResourceProfiles));

        // Profile name in schema is unmodified.
        env.SendSync(new NFake::TEvExecute{ new TTxCheckResourceProfile("profile1") });

        // But default profile is actually used now.
        env.CheckMemoryRequest({{200 << 20, {}, true}});
    }
}

Y_UNIT_TEST_SUITE(TFlatTableExecutor_SliceOverlapScan) {

    Y_UNIT_TEST(TestSliceOverlapScan) {
        TMyEnvBase env;
        TRowsModel rows;

        env.FireDummyTablet(ui32(NFake::TDummy::EFlg::Comp));

        TIntrusivePtr<TCompactionPolicy> policy = new TCompactionPolicy;
        policy->InMemForceSizeToSnapshot = 4 * 1024 * 1024;
        policy->Generations.push_back({0, 2, 2, ui64(-1),
            NLocalDb::LegacyQueueIdToTaskName(1), false});
        {
            // Don't allow any extras during compaction
            auto &gen = policy->Generations.back();
            gen.ExtraCompactionMinSize = 0;
            gen.ExtraCompactionPercent = 0;
            gen.ExtraCompactionExpPercent = 0;
            gen.ExtraCompactionExpMaxSize = 0;
        }

        env.SendSync(rows.MakeScheme(std::move(policy)));
        // Insert ~32MB of data, this will generate ~4x8MB slices
        env.SendSync(rows.RowTo(1000000).MakeRows(32768, 1024, 32768));
        env.WaitFor<NFake::TEvCompacted>();
        // Insert 32MB more data, ~4x8MB slices will half-overlap
        env.SendSync(rows.RowTo(1000000 - 16384).MakeRows(32768, 1024, 32768));
        // Don't do anything, this new part will trigger final compaction
        env.WaitFor<NFake::TEvCompacted>();
        // If we didn't crash, then traced scan worked correctly
        env.WaitFor<NFake::TEvCompacted>();
        env.SendSync(new TEvents::TEvPoison, false, true);
    }

}

Y_UNIT_TEST_SUITE(TFlatTableExecutor_ColumnGroups) {

    struct TTxSelectRows : public ITransaction {

        TTxSelectRows(ui64 fromKey, ui64 toKey)
            : FromKey(fromKey)
            , ToKey(toKey)
        { }

        bool Execute(TTransactionContext &txc, const TActorContext &) override
        {
            const auto fromKey = NScheme::TInt64::TInstance(FromKey);
            const auto toKey = NScheme::TInt64::TInstance(ToKey);
            TVector<TRawTypeValue> fromKeys{ { fromKey } };
            TVector<TRawTypeValue> toKeys{ { toKey } };

            NTable::TKeyRange keyRange;
            keyRange.MinKey = fromKeys;
            keyRange.MaxKey = toKeys;

            TVector<NTable::TTag> tags{ { TRowsModel::ColumnKeyId, TRowsModel::ColumnValueId } };

            if (!txc.DB.Precharge(TRowsModel::TableId, keyRange.MinKey, keyRange.MaxKey, tags, 0, 0, 0).Ready) {
                return false;
            }

            auto it = txc.DB.IterateRange(TRowsModel::TableId, keyRange, tags);
            ui64 next = FromKey;
            ui64 last = Max<ui64>();
            for (;;) {
                auto ready = it->Next(NTable::ENext::Data);
                if (ready == NTable::EReady::Gone) {
                    break;
                }
                if (ready == NTable::EReady::Page) {
                    return false;
                }

                ui64 key = it->Row().Get(0).AsValue<ui64>();
                Y_ENSURE(key == next,
                    "Found key " << key << ", expected " << next);

                ++next;
                last = key;
            }

            Y_ENSURE(last == ToKey,
                "Last key " << last << ", expected " << ToKey);

            return true;
        }

        void Complete(const TActorContext &ctx) override
        {
            ctx.Send(ctx.SelfID, new NFake::TEvReturn);
        }

    private:
        const ui64 FromKey;
        const ui64 ToKey;
    };

    Y_UNIT_TEST(TestManyRows) {
        TMyEnvBase env;
        TRowsModel rows;

        //env->SetLogPriority(NKikimrServices::RESOURCE_BROKER, NActors::NLog::PRI_DEBUG);
        //env->SetLogPriority(NKikimrServices::TABLET_EXECUTOR, NActors::NLog::PRI_DEBUG);

        env.FireDummyTablet(ui32(NFake::TDummy::EFlg::Comp));

        TIntrusivePtr<TCompactionPolicy> policy = new TCompactionPolicy();
        policy->InMemSizeToSnapshot = 40 * 1024 *1024;
        policy->InMemStepsToSnapshot = 10;
        policy->InMemForceStepsToSnapshot = 10;
        policy->InMemForceSizeToSnapshot = 64 * 1024 * 1024;
        policy->InMemResourceBrokerTask = NLocalDb::LegacyQueueIdToTaskName(0);
        policy->ReadAheadHiThreshold = 100000;
        policy->ReadAheadLoThreshold = 50000;
        policy->Generations.push_back({100 * 1024 * 1024, 2, 2, 200 * 1024 * 1024, NLocalDb::LegacyQueueIdToTaskName(1), true});
        policy->Generations.push_back({400 * 1024 * 1024, 2, 2, 800 * 1024 * 1024, NLocalDb::LegacyQueueIdToTaskName(2), false});
        for (auto& gen : policy->Generations) {
            gen.ExtraCompactionPercent = 0;
            gen.ExtraCompactionMinSize = 0;
            gen.ExtraCompactionExpPercent = 0;
            gen.ExtraCompactionExpMaxSize = 0;
            gen.UpliftPartSize = 0;
        }

        env.SendSync(rows.MakeScheme(policy, /* groups */ true));

        // Insert 2000 rows, this should force multiple compaction rounds
        env.SendSync(rows.RowTo(1000000).MakeRows(2000, 1024));

        // Wait for some compactions to complete
        env.WaitFor<NFake::TEvCompacted>(4);

        // Query some range and test for correctness
        env.SendSync(new NFake::TEvExecute{ new TTxSelectRows(1000015, 1001015) });

        // If we didn't crash, then the test succeeded
        env.SendSync(new TEvents::TEvPoison, false, true);
    }

}

Y_UNIT_TEST_SUITE(TFlatTableExecutor_CachePressure) {

    struct TTxSmallCacheSize : public ITransaction {
        bool Execute(TTransactionContext &txc, const TActorContext &) override
        {
            txc.DB.Alter()
                .SetExecutorCacheSize(30 * 1024);

            return true;
        }

        void Complete(const TActorContext &ctx) override
        {
            ctx.Send(ctx.SelfID, new NFake::TEvReturn);
        }
    };

    struct TTxFullScan : public ITransaction {
        int& Attempts;

        TTxFullScan(int& attempts)
            : Attempts(attempts)
        { }

        bool Execute(TTransactionContext &txc, const TActorContext &) override
        {
            ++Attempts;

            if (!txc.DB.Precharge(TRowsModel::TableId, { }, { }, { }, 0, -1, -1).Ready)
                return false;

            auto iter = txc.DB.IterateRange(TRowsModel::TableId, { }, { });
            while (iter->Next(NTable::ENext::Data) == NTable::EReady::Data) {
                // iterate over all rows
            }

            return iter->Last() != NTable::EReady::Page;
        }

        void Complete(const TActorContext &ctx) override
        {
            ctx.Send(ctx.SelfID, new NFake::TEvReturn);
        }
    };

    Y_UNIT_TEST(TestNotEnoughLocalCache) {
        TMyEnvBase env;
        TRowsModel rows;

        //env->SetLogPriority(NKikimrServices::RESOURCE_BROKER, NActors::NLog::PRI_DEBUG);
        //env->SetLogPriority(NKikimrServices::TABLET_EXECUTOR, NActors::NLog::PRI_DEBUG);

        env.FireDummyTablet(ui32(NFake::TDummy::EFlg::Comp));

        TIntrusivePtr<TCompactionPolicy> policy = new TCompactionPolicy;
        policy->InMemForceSizeToSnapshot = 256 * 1024;

        env.SendSync(rows.MakeScheme(std::move(policy)));
        env.SendSync(new NFake::TEvExecute{ new TTxSmallCacheSize });

        // Insert ~512KB of data, this will be compacted and added to local
        // cache, however there would not be enough room and it would spill
        // to shared cache.
        env.SendSync(rows.RowTo(1000000).MakeRows(512, 1024, 512));
        env.WaitFor<NFake::TEvCompacted>();

        // Try a read transaction, it must complete without page faults
        int attempts = 0;
        env.SendSync(new NFake::TEvExecute{ new TTxFullScan(attempts) });
        UNIT_ASSERT_VALUES_EQUAL(attempts, 1);

        // If we didn't crash, then assume the test succeeded
        env.SendSync(new TEvents::TEvPoison, false, true);
    }

}

Y_UNIT_TEST_SUITE(TFlatTableExecutor_CompressedSelectRows) {

    struct TTxUpdateSchema : public ITransaction {
        bool Execute(TTransactionContext &txc, const TActorContext &) override
        {
            using namespace NTable::NPage;

            txc.DB.Alter()
                .SetFamilyCompression(TRowsModel::TableId, 0, ECodec::LZ4);

            return true;
        }

        void Complete(const TActorContext &ctx) override
        {
            ctx.Send(ctx.SelfID, new NFake::TEvReturn);
        }
    };

    struct TTxSelectRows : public ITransaction {
        bool Execute(TTransactionContext &txc, const TActorContext &) override
        {
            i64 keyId;
            TVector<NTable::TTag> tags;
            tags.push_back(TRowsModel::ColumnValueId);
            TVector<TRawTypeValue> key;
            key.emplace_back(&keyId, sizeof(keyId), NScheme::TInt64::TypeId);

            for (keyId = 1000000; keyId < 1000512; ++keyId) {
                NTable::TRowState row;
                auto ready = txc.DB.Select(TRowsModel::TableId, key, tags, row);
                Y_ENSURE(ready == NTable::EReady::Data);
                Y_ENSURE(row.GetRowState() == NTable::ERowOp::Upsert);
                TStringBuf selected = row.Get(0).AsBuf();
                Y_ENSURE(selected.size() == 1024);
                TString expected(1024, (char)keyId);
                Y_ENSURE(selected == expected);
            }

            return true;
        }

        void Complete(const TActorContext &ctx) override
        {
            ctx.Send(ctx.SelfID, new NFake::TEvReturn);
        }
    };

    Y_UNIT_TEST(TestCompressedSelectRows) {
        TMyEnvBase env;
        TRowsModel rows;

        //env->SetLogPriority(NKikimrServices::RESOURCE_BROKER, NActors::NLog::PRI_DEBUG);
        //env->SetLogPriority(NKikimrServices::TABLET_EXECUTOR, NActors::NLog::PRI_DEBUG);

        env.FireDummyTablet(ui32(NFake::TDummy::EFlg::Comp));

        TIntrusivePtr<TCompactionPolicy> policy = new TCompactionPolicy;
        policy->InMemForceSizeToSnapshot = 256 * 1024;

        env.SendSync(rows.MakeScheme(std::move(policy)));
        env.SendSync(new NFake::TEvExecute{ new TTxUpdateSchema });

        // Insert ~512KB of data, which will be immediately compacted
        env.SendSync(rows.RowTo(1000000).MakeRows(512, 1024, 512));
        env.WaitFor<NFake::TEvCompacted>();

        // Select all added rows one-by-one
        env.SendSync(new NFake::TEvExecute{ new TTxSelectRows });

        // If we didn't crash, the the test succeeded
        env.SendSync(new TEvents::TEvPoison, false, true);
    }

}

Y_UNIT_TEST_SUITE(TFlatTableExecutor_VersionedRows) {

    using NTable::EReady;

    enum class EVariant {
        Normal,
        SmallBlobs,
        LargeBlobs,
    };

    struct TTxUpdateSchema : public ITransaction {
        const EVariant Variant;

        TTxUpdateSchema(EVariant variant)
            : Variant(variant)
        { }

        bool Execute(TTransactionContext &txc, const TActorContext &) override
        {
            using namespace NTable::NPage;

            switch (Variant) {
                case EVariant::Normal:
                    break;
                case EVariant::SmallBlobs:
                    // Rows bigger than 128 bytes stored in small blobs
                    txc.DB.Alter()
                        .SetFamilyBlobs(TRowsModel::TableId, 0, 128, -1);
                    break;
                case EVariant::LargeBlobs:
                    // Rows bigger than 128 bytes stored in large blobs
                    txc.DB.Alter()
                        .SetFamilyBlobs(TRowsModel::TableId, 0, -1, 128);
                    break;
            }

            return true;
        }

        void Complete(const TActorContext &ctx) override
        {
            ctx.Send(ctx.SelfID, new NFake::TEvReturn);
        }
    };

    struct TTxGenerateRows : public ITransaction {
        bool Execute(TTransactionContext &txc, const TActorContext &) override
        {
            i64 base;

            // Insert 512KB of rows in 1/10
            base = 1000000;
            for (i64 key = base; key < base + 512; ++key) {
                const auto keyValue = NScheme::TInt64::TInstance(key);

                TString str(1024, (char)key);
                const auto valValue = NScheme::TString::TInstance(str);

                NTable::TUpdateOp ops{ TRowsModel::ColumnValueId, NTable::ECellOp::Set, valValue };

                txc.DB.Update(TRowsModel::TableId, NTable::ERowOp::Upsert, { keyValue }, { ops }, TRowVersion(1, 10));
            }

            // Erase all those rows in 2/20
            for (i64 key = base; key < base + 512; ++key) {
                const auto keyValue = NScheme::TInt64::TInstance(key);

                txc.DB.Update(TRowsModel::TableId, NTable::ERowOp::Erase, { keyValue }, { }, TRowVersion(2, 20));
            }

            // Insert 512KB more rows in 3/30
            base = 2000000;
            for (i64 key = base; key < base + 512; ++key) {
                const auto keyValue = NScheme::TInt64::TInstance(key);

                TString str(1024, (char)key);
                const auto valValue = NScheme::TString::TInstance(str);

                NTable::TUpdateOp ops{ TRowsModel::ColumnValueId, NTable::ECellOp::Set, valValue };

                txc.DB.Update(TRowsModel::TableId, NTable::ERowOp::Upsert, { keyValue }, { ops }, TRowVersion(3, 30));
            }

            // Resurrect rows in 4/40
            base = 1000000;
            for (i64 key = base; key < base + 512; ++key) {
                const auto keyValue = NScheme::TInt64::TInstance(key);

                TString str(1024, (char)key);
                const auto valValue = NScheme::TString::TInstance(str);

                NTable::TUpdateOp ops{ TRowsModel::ColumnValueId, NTable::ECellOp::Set, valValue };

                txc.DB.Update(TRowsModel::TableId, NTable::ERowOp::Upsert, { keyValue }, { ops }, TRowVersion(4, 40));
            }

            return true;
        }

        void Complete(const TActorContext &ctx) override
        {
            ctx.Send(ctx.SelfID, new NFake::TEvReturn);
        }
    };

    struct TTxGenerateMoreRows : public ITransaction {
        bool Execute(TTransactionContext &txc, const TActorContext &) override
        {
            i64 base;

            // Insert 512KB of rows in 5/50
            base = 3000000;
            for (i64 key = base; key < base + 512; ++key) {
                const auto keyValue = NScheme::TInt64::TInstance(key);

                TString str(1024, (char)key);
                const auto valValue = NScheme::TString::TInstance(str);

                NTable::TUpdateOp ops{ TRowsModel::ColumnValueId, NTable::ECellOp::Set, valValue };

                txc.DB.Update(TRowsModel::TableId, NTable::ERowOp::Upsert, { keyValue }, { ops }, TRowVersion(5, 50));
            }

            // Erase 1m+x rows in 6/60
            base = 1000000;
            for (i64 key = base; key < base + 512; ++key) {
                const auto keyValue = NScheme::TInt64::TInstance(key);

                txc.DB.Update(TRowsModel::TableId, NTable::ERowOp::Erase, { keyValue }, { }, TRowVersion(6, 60));
            }

            // Erase 2m+x rows in 6/60
            base = 2000000;
            for (i64 key = base; key < base + 512; ++key) {
                const auto keyValue = NScheme::TInt64::TInstance(key);

                txc.DB.Update(TRowsModel::TableId, NTable::ERowOp::Erase, { keyValue }, { }, TRowVersion(6, 60));
            }

            return true;
        }

        void Complete(const TActorContext &ctx) override
        {
            ctx.Send(ctx.SelfID, new NFake::TEvReturn);
        }
    };

    struct TTxVerifyRows : public ITransaction {
        const TRowVersion Snapshot;
        const TVector<std::pair<i64, i64>> KeysRanges;

        TTxVerifyRows(const TRowVersion& snapshot, const TVector<std::pair<i64, i64>>& keysRanges)
            : Snapshot(snapshot)
            , KeysRanges(keysRanges)
        { }

        bool Execute(TTransactionContext &txc, const TActorContext &) override
        {
            TVector<NTable::TTag> tags;
            tags.push_back(TRowsModel::ColumnKeyId);
            tags.push_back(TRowsModel::ColumnValueId);

            auto it = txc.DB.IterateRange(TRowsModel::TableId, { }, tags, Snapshot);

            auto rit = KeysRanges.begin();
            i64 expectedKey = rit != KeysRanges.end() ? rit->first : -1;
            for (;;) {
                auto ready = it->Next(NTable::ENext::Data);
                if (ready == EReady::Page) {
                    return false;
                }

                if (ready == EReady::Gone) {
                    break;
                }

                const auto& row = it->Row();

                i64 key = row.Get(0).AsValue<i64>();
                Y_ENSURE(key == expectedKey,
                    "Found key " << key << ", expected " << expectedKey << " at snapshot " << Snapshot);

                TStringBuf selected = row.Get(1).AsBuf();
                Y_ENSURE(selected.size() == 1024);
                TString expected(1024, (char)key);
                Y_ENSURE(selected == expected);

                Y_DEBUG_ABORT_UNLESS(rit != KeysRanges.end());
                if (++expectedKey == rit->second) {
                    expectedKey = ++rit != KeysRanges.end() ? rit->first : -1;
                }
            }

            Y_ENSURE(expectedKey == -1,
                "Expected key " << expectedKey << " not found at snapshot " << Snapshot);

            return true;
        }

        void Complete(const TActorContext &ctx) override
        {
            ctx.Send(ctx.SelfID, new NFake::TEvReturn);
        }
    };

    struct TTxRemoveRowVersions : public ITransaction {
        const TRowVersion Lower;
        const TRowVersion Upper;

        TTxRemoveRowVersions(const TRowVersion& lower, const TRowVersion& upper)
            : Lower(lower)
            , Upper(upper)
        { }

        bool Execute(TTransactionContext &txc, const TActorContext &) override
        {
            txc.DB.RemoveRowVersions(TRowsModel::TableId, Lower, Upper);

            return true;
        }

        void Complete(const TActorContext &ctx) override
        {
            ctx.Send(ctx.SelfID, new NFake::TEvReturn);
        }
    };

    struct TTxRemoveManyRowVersions : public ITransaction {
        explicit TTxRemoveManyRowVersions(size_t count)
            : Count(count)
        { }

        bool Execute(TTransactionContext &txc, const TActorContext &) override
        {
            static constexpr ui64 Base = ui64(1) << 63;

            for (size_t index = 0; index < Count; ++index) {
                const ui64 step = Base + 2 * index;
                txc.DB.RemoveRowVersions(
                    TRowsModel::TableId,
                    TRowVersion(step, Base),
                    TRowVersion(step + 1, Base));
            }

            return true;
        }

        void Complete(const TActorContext &ctx) override
        {
            ctx.Send(ctx.SelfID, new NFake::TEvReturn);
        }

    private:
        const size_t Count;
    };

    struct TTxVerifyRemovedRowVersions : public ITransaction {
        explicit TTxVerifyRemovedRowVersions(size_t expectedCount)
            : ExpectedCount(expectedCount)
        { }

        bool Execute(TTransactionContext &txc, const TActorContext &) override
        {
            UNIT_ASSERT_VALUES_EQUAL(
                txc.DB.GetRemovedRowVersions(TRowsModel::TableId).size(),
                ExpectedCount);
            return true;
        }

        void Complete(const TActorContext &ctx) override
        {
            ctx.Send(ctx.SelfID, new NFake::TEvReturn);
        }

    private:
        const size_t ExpectedCount;
    };

    void DoVersionedRows(EVariant variant)
    {
        TMyEnvBase env;
        TRowsModel rows;

        //env->SetLogPriority(NKikimrServices::RESOURCE_BROKER, NActors::NLog::PRI_DEBUG);
        //env->SetLogPriority(NKikimrServices::TABLET_EXECUTOR, NActors::NLog::PRI_DEBUG);

        env.FireDummyTablet(ui32(NFake::TDummy::EFlg::Comp));

        TIntrusivePtr<TCompactionPolicy> policy = new TCompactionPolicy;
        policy->InMemForceSizeToSnapshot = 256 * 1024;

        env.SendSync(rows.MakeScheme(std::move(policy)));
        env.SendSync(new NFake::TEvExecute{ new TTxUpdateSchema(variant) });

        // Insert some rows, which will be immediately compacted
        env.SendSync(new NFake::TEvExecute{ new TTxGenerateRows });
        env.WaitFor<NFake::TEvCompacted>();

        // Verify max versions first
        env.SendSync(new NFake::TEvExecute{ new TTxVerifyRows(
            TRowVersion::Max(), { { 1000000, 1000512 }, { 2000000, 2000512 } }) });
        env.SendSync(new NFake::TEvExecute{ new TTxVerifyRows(
            TRowVersion(4, 40), { { 1000000, 1000512 }, { 2000000, 2000512 } }) });

        // Verify versions where second batch of rows is inserted
        env.SendSync(new NFake::TEvExecute{ new TTxVerifyRows(
            TRowVersion(4, 39), { { 2000000, 2000512 } }) });
        env.SendSync(new NFake::TEvExecute{ new TTxVerifyRows(
            TRowVersion(3, 30), { { 2000000, 2000512 } }) });

        // Verify versions where everything is erased
        env.SendSync(new NFake::TEvExecute{ new TTxVerifyRows(
            TRowVersion(3, 29), { }) });
        env.SendSync(new NFake::TEvExecute{ new TTxVerifyRows(
            TRowVersion(2, 20), { }) });

        // Verify versions where first batch of rows is inserted
        env.SendSync(new NFake::TEvExecute{ new TTxVerifyRows(
            TRowVersion(2, 19), { { 1000000, 1000512 } }) });
        env.SendSync(new NFake::TEvExecute{ new TTxVerifyRows(
            TRowVersion(1, 10), { { 1000000, 1000512 } }) });

        // Verify versions where nothing existed yet
        env.SendSync(new NFake::TEvExecute{ new TTxVerifyRows(
            TRowVersion(1, 9), { }) });

        // Insert some more rows, which will be immediately compacted
        env.SendSync(new NFake::TEvExecute{ new TTxGenerateMoreRows });
        env.WaitFor<NFake::TEvCompacted>();

        // Force a full compaction of a table
        env.SendSync(new NFake::TEvCompact(TRowsModel::TableId));
        env.WaitFor<NFake::TEvCompacted>();

        // Verify max versions first
        env.SendSync(new NFake::TEvExecute{ new TTxVerifyRows(
            TRowVersion::Max(), { { 3000000, 3000512 } }) });
        env.SendSync(new NFake::TEvExecute{ new TTxVerifyRows(
            TRowVersion(6, 60), { { 3000000, 3000512 } }) });

        // Verify point where all rows exist
        env.SendSync(new NFake::TEvExecute{ new TTxVerifyRows(
            TRowVersion(6, 59), { { 1000000, 1000512 }, { 2000000, 2000512 }, { 3000000, 3000512 } }) });

        // Verify an older point again (recompacted)
        env.SendSync(new NFake::TEvExecute{ new TTxVerifyRows(
            TRowVersion(2, 19), { { 1000000, 1000512 } }) });
        env.SendSync(new NFake::TEvExecute{ new TTxVerifyRows(
            TRowVersion(1, 10), { { 1000000, 1000512 } }) });

        // Remove all row versions except the most recent one
        env.SendSync(new NFake::TEvExecute{ new TTxRemoveRowVersions(
            TRowVersion(0, 50), TRowVersion(6, 60)) });

        // Force a full compaction so old versions are actually deleted
        env.SendSync(new NFake::TEvCompact(TRowsModel::TableId));
        env.WaitFor<NFake::TEvCompacted>();

        // Verify max versions first
        env.SendSync(new NFake::TEvExecute{ new TTxVerifyRows(
            TRowVersion::Max(), { { 3000000, 3000512 } }) });
        env.SendSync(new NFake::TEvExecute{ new TTxVerifyRows(
            TRowVersion(6, 60), { { 3000000, 3000512 } }) });

        // Verify the lowest point in our deleted range
        env.SendSync(new NFake::TEvExecute{ new TTxVerifyRows(
            TRowVersion(0, 50), { { 3000000, 3000512 } }) });

        // Verify that below that we don't have any data
        env.SendSync(new NFake::TEvExecute{ new TTxVerifyRows(
            TRowVersion(0, 49), { }) });

        // If we didn't crash, the the test succeeded
        env.SendSync(new TEvents::TEvPoison, false, true);
    }

    Y_UNIT_TEST(TestVersionedRows) {
        DoVersionedRows(EVariant::Normal);
    }

    Y_UNIT_TEST(TestVersionedRowsSmallBlobs) {
        DoVersionedRows(EVariant::SmallBlobs);
    }

    Y_UNIT_TEST(TestVersionedRowsLargeBlobs) {
        DoVersionedRows(EVariant::LargeBlobs);
    }

    Y_UNIT_TEST(TestManyRemovedRowVersionRanges) {
        static constexpr size_t RangeCount = 175'000;

        TMyEnvBase env;
        TRowsModel rows;

        env.FireDummyTablet(ui32(NFake::TDummy::EFlg::Comp));
        env.SendSync(rows.MakeScheme(new TCompactionPolicy));

        // Each range has the maximum protobuf wire size, making the combined
        // payload larger than the 8 MiB single-blob limit.
        env.SendSync(new NFake::TEvExecute{ new TTxRemoveManyRowVersions(RangeCount) });
        env.SendSync(new NFake::TEvExecute{ new TTxVerifyRemovedRowVersions(RangeCount) });

        env.SendSync(new TEvents::TEvPoison, false, true);
    }

}

Y_UNIT_TEST_SUITE(TFlatTableExecutor_VersionedLargeBlobs) {

    using NTable::EReady;

    enum : ui32 {
        TableId = 101,
        KeyColumnId = 1,
        ValueColumnId = 2,
        CounterColumnId = 3,
        SharedBlobColumnId = 4,
        ExtraBlobColumnId = 5,
    };

    struct TTxInitSchema : public ITransaction {
        bool Execute(TTransactionContext &txc, const TActorContext &) override
        {
            using namespace NTable::NPage;

            TIntrusivePtr<TCompactionPolicy> policy = new TCompactionPolicy;
            policy->InMemForceSizeToSnapshot = 256 * 1024;

            // Values bigger than 128 bytes stored in large blobs
            txc.DB.Alter()
                .AddTable("test", TableId)
                .AddColumn(TableId, "key", KeyColumnId, NScheme::TInt64::TypeId, false, false)
                .AddColumn(TableId, "value", ValueColumnId, NScheme::TString::TypeId, false, false)
                .AddColumn(TableId, "counter", CounterColumnId, NScheme::TInt64::TypeId, false, false)
                .AddColumn(TableId, "sharedBlob", SharedBlobColumnId, NScheme::TString::TypeId, false, false)
                .AddColumn(TableId, "extraBlob", ExtraBlobColumnId, NScheme::TString::TypeId, false, false)
                .AddColumnToKey(TableId, KeyColumnId)
                .SetCompactionPolicy(TableId, *policy)
                .SetFamilyBlobs(TableId, 0, -1, 128);

            return true;
        }

        void Complete(const TActorContext &ctx) override
        {
            ctx.Send(ctx.SelfID, new NFake::TEvReturn);
        }
    };

    struct TTxAddRows : public ITransaction {

        TTxAddRows(ui64 key, ui64 counter, ui64 rows, ui32 bytes, TRowVersion writeVersion)
            : Key(key), Counter(counter), Rows(rows), Bytes(bytes), WriteVersion(writeVersion)
        {}

        bool Execute(TTransactionContext &txc, const TActorContext &) override
        {
            for (; Rows > 0; Key++, Rows--) {
                const auto key = NScheme::TInt64::TInstance(Key);

                TString str = Bytes ? TString(Bytes, (char)Key) : "value";
                const auto val = NScheme::TString::TInstance(str);
                const auto counter = NScheme::TInt64::TInstance(Counter);
                NTable::TUpdateOp ops[2] = {
                    { ValueColumnId, NTable::ECellOp::Set, val },
                    { CounterColumnId, NTable::ECellOp::Set, counter },
                };

                txc.DB.Update(TableId, NTable::ERowOp::Upsert, { key }, ops, WriteVersion);
            }

            return true;
        }

        void Complete(const TActorContext &ctx) override
        {
            ctx.Send(ctx.SelfID, new NFake::TEvReturn);
        }

    private:
        ui64 Key = 0;
        ui64 Counter = 0;
        ui64 Rows = 0;
        const ui32 Bytes;
        const TRowVersion WriteVersion;
    };

    struct TTxUpdateCounter : public ITransaction {

        TTxUpdateCounter(ui64 key, ui64 counter, ui64 rows, TRowVersion writeVersion)
            : Key(key), Counter(counter), Rows(rows), WriteVersion(writeVersion)
        {}

        bool Execute(TTransactionContext &txc, const TActorContext &) override
        {
            for (; Rows > 0; Key++, Rows--) {
                const auto key = NScheme::TInt64::TInstance(Key);
                const auto counter = NScheme::TInt64::TInstance(Counter);
                NTable::TUpdateOp ops[1] = {
                    { CounterColumnId, NTable::ECellOp::Set, counter },
                };

                txc.DB.Update(TableId, NTable::ERowOp::Upsert, { key }, ops, WriteVersion);
            }

            return true;
        }

        void Complete(const TActorContext &ctx) override
        {
            ctx.Send(ctx.SelfID, new NFake::TEvReturn);
        }

    private:
        ui64 Key = 0;
        ui64 Counter = 0;
        ui64 Rows = 0;
        const TRowVersion WriteVersion;
    };

    void PrepareCompactedBlobPart(TMyEnvBase& env, THolder<ITransaction> writeRows) {
        env.FireTablet(env.Edge, env.Tablet, [&env](const TActorId& tablet, TTabletStorageInfo* info) {
            return new TTestFlatTablet(env.Edge, tablet, info);
        });
        env.WaitForWakeUp();
        env.SendSync(new NFake::TEvExecute{new TTxInitSchema});
        env.SendSync(new NFake::TEvExecute{std::move(writeRows)});
        env.SendSync(new NFake::TEvCompact(TableId));
        env.WaitFor<NFake::TEvCompacted>();
    }

    void PrepareSharedBlobVersions(TMyEnvBase& env, ui32 versions, size_t blobSize, ui32 keys = 1) {
        struct TTxWriteBlobVersions : public ITransaction {
            TTxWriteBlobVersions(ui32 versions, size_t blobSize, ui32 keys)
                : Versions(versions)
                , BlobSize(blobSize)
                , Keys(keys)
            {}

            bool Execute(TTransactionContext& txc, const TActorContext&) override {
                for (ui32 keyId = 1; keyId <= Keys; ++keyId) {
                    const auto key = NScheme::TInt64::TInstance(keyId);
                    const TString shared(keyId * BlobSize, 's');
                    for (ui32 step = 1; step <= Versions; ++step) {
                        const TString value(BlobSize, char(step));
                        const NTable::TUpdateOp ops[] = {
                            {ValueColumnId, NTable::ECellOp::Set, NScheme::TString::ToRawTypeValue(value)},
                            {SharedBlobColumnId, NTable::ECellOp::Set, NScheme::TString::ToRawTypeValue(shared)},
                        };
                        // All later versions inherit the shared blob written by the first version.
                        const TArrayRef<const NTable::TUpdateOp> updates(ops, step == 1 ? 2 : 1);
                        txc.DB.Update(TableId, NTable::ERowOp::Upsert, {key}, updates, TRowVersion(step, 1));
                    }
                }
                return true;
            }

            void Complete(const TActorContext& ctx) override {
                ctx.Send(ctx.SelfID, new NFake::TEvReturn);
            }

            const ui32 Versions;
            const size_t BlobSize;
            const ui32 Keys;
        };

        PrepareCompactedBlobPart(env, MakeHolder<TTxWriteBlobVersions>(versions, blobSize, keys));
    }

    Y_UNIT_TEST(ScanSharedBlobAtOlderSnapshot) {
        constexpr size_t BlobSize = 64 * 1024;
        TMyEnvBase env;
        PrepareSharedBlobVersions(env, 2, BlobSize);

        auto scanAt = [&](ui32 step) {
            auto* scan = new TEvTestFlatTablet::TEvQueueScan(1, TRowVersion(step, 1));
            scan->CheckRow = [step](const NTable::TRowScheme& scheme, const NTable::TRowState& row) {
                UNIT_ASSERT_VALUES_EQUAL(row.Get(scheme.ColInfo(ValueColumnId)->Pos).AsBuf(), TString(BlobSize, char(step)));
                UNIT_ASSERT_VALUES_EQUAL(row.Get(scheme.ColInfo(SharedBlobColumnId)->Pos).AsBuf(), TString(BlobSize, 's'));
            };
            env.SendAsync(scan);
            env.WaitFor<TEvTestFlatTablet::TEvScanFinished>();
        };
        scanAt(2);
        // The historical value lives in a later blob frame than the shared column it precedes in scan order.
        scanAt(1);
    }

    Y_UNIT_TEST(ScanKeepsPrefetchedBlobAcrossKeysAtOlderSnapshot) {
        constexpr size_t BlobSize = 4 * 1024;
        TMyEnvBase env;
        PrepareSharedBlobVersions(env, 2, BlobSize, 2);

        ui32 rows = 0;
        TVector<ui32> rowsAtRequest;
        auto observeFetches = env->AddObserver<NSharedCache::TEvRequest>([&](const auto& ev) {
            const auto* msg = ev->Get();
            if (dynamic_cast<const NTable::NPage::TExtBlobs*>(msg->PageCollection.Get())) {
                for (const auto& page : msg->Pages) {
                    // Only the second key's shared blob has an 8 KiB payload.
                    if (page.Size == 2 * BlobSize + sizeof(NTable::NPage::TLabel)) {
                        rowsAtRequest.push_back(rows);
                    }
                }
            }
        });

        auto* scan = new TEvTestFlatTablet::TEvQueueScan(2, TRowVersion(1, 1));
        scan->ReadAhead = std::pair<ui64, ui64>{512 * 1024, 1024 * 1024};
        scan->CheckRow = [&](const NTable::TRowScheme& scheme, const NTable::TRowState& row) {
            ++rows;
            UNIT_ASSERT_VALUES_EQUAL(row.Get(scheme.ColInfo(ValueColumnId)->Pos).AsBuf(), TString(BlobSize, char(1)));
            UNIT_ASSERT_VALUES_EQUAL(row.Get(scheme.ColInfo(SharedBlobColumnId)->Pos).AsBuf(), TString(rows * BlobSize, 's'));
        };
        env.SendAsync(scan);
        env.WaitFor<TEvTestFlatTablet::TEvScanFinished>();

        // The second key reads its historical value before the shared blob from its earlier frame.
        // Its read-ahead request while scanning the first key should be the only one.
        UNIT_ASSERT_VALUES_EQUAL(rowsAtRequest, (TVector<ui32>{0}));
    }

    Y_UNIT_TEST(ScanKeepsPrefetchedBlobAcrossFramesInBothColumnOrders) {
        struct TWriteRows : ITransaction {
            TWriteRows(ui32 shared, ui32 newer)
                : Shared(shared), Newer(newer)
            {}

            static TString Blob(ui32 kib, char fill) {
                // Read-ahead counts the physical size, including the page label.
                return TString(kib * 1024 - sizeof(NTable::NPage::TLabel), fill);
            }

            bool Execute(TTransactionContext& txc, const TActorContext&) override {
                const auto first = NScheme::TInt64::TInstance(1);
                const auto second = NScheme::TInt64::TInstance(2);
                using NTable::ECellOp;
                using TStringType = NScheme::TString;
                txc.DB.Update(TableId, NTable::ERowOp::Upsert, {first}, {
                    {Shared, ECellOp::Set, TStringType::ToRawTypeValue(Blob(1, 'a'))},
                    {Newer, ECellOp::Set, TStringType::ToRawTypeValue(Blob(1, 'b'))},
                }, TRowVersion(1, 1));
                txc.DB.Update(TableId, NTable::ERowOp::Upsert, {second}, {
                    {ValueColumnId, ECellOp::Set, TStringType::ToRawTypeValue(Blob(3, 'h'))},
                    {Shared, ECellOp::Set, TStringType::ToRawTypeValue(Blob(2, 's'))},
                }, TRowVersion(1, 1));
                txc.DB.Update(TableId, NTable::ERowOp::Upsert, {second}, {
                    {ValueColumnId, ECellOp::Null, {}},
                    {Newer, ECellOp::Set, TStringType::ToRawTypeValue(Blob(6, 'n'))},
                }, TRowVersion(2, 1));
                return true;
            }

            void Complete(const TActorContext& ctx) override {
                ctx.Send(ctx.SelfID, new NFake::TEvReturn);
            }

            const ui32 Shared;
            const ui32 Newer;
        };

        for (auto [shared, newer] : {std::pair<ui32, ui32>{SharedBlobColumnId, ExtraBlobColumnId},
                                     std::pair<ui32, ui32>{ExtraBlobColumnId, SharedBlobColumnId}}) {
            TMyEnvBase env;
            PrepareCompactedBlobPart(env, MakeHolder<TWriteRows>(shared, newer));
            ui32 rows = 0;
            TVector<ui32> sharedRequests, newerRequests;
            auto observer = env->AddObserver<NSharedCache::TEvRequest>([&](const auto& ev) {
                const auto* msg = ev->Get();
                if (dynamic_cast<const NTable::NPage::TExtBlobs*>(msg->PageCollection.Get())) {
                    for (const auto& page : msg->Pages) {
                        if (page.Size == 2 * 1024) {
                            sharedRequests.push_back(rows);
                        } else if (page.Size == 6 * 1024) {
                            newerRequests.push_back(rows);
                        }
                    }
                }
            });

            auto* scan = new TEvTestFlatTablet::TEvQueueScan(2, TRowVersion(1, 1));
            scan->ReadAhead = std::pair<ui64, ui64>{4 * 1024, 8 * 1024};
            scan->CheckRow = [&](const NTable::TRowScheme& scheme, const NTable::TRowState& row) {
                auto cell = [&](ui32 tag) { return row.Get(scheme.ColInfo(tag)->Pos); };
                if (++rows == 1) {
                    UNIT_ASSERT(cell(ValueColumnId).IsNull());
                    UNIT_ASSERT_VALUES_EQUAL(cell(shared).AsBuf(), TWriteRows::Blob(1, 'a'));
                    UNIT_ASSERT_VALUES_EQUAL(cell(newer).AsBuf(), TWriteRows::Blob(1, 'b'));
                } else {
                    UNIT_ASSERT_VALUES_EQUAL(cell(ValueColumnId).AsBuf(), TWriteRows::Blob(3, 'h'));
                    UNIT_ASSERT_VALUES_EQUAL(cell(shared).AsBuf(), TWriteRows::Blob(2, 's'));
                    UNIT_ASSERT(cell(newer).IsNull());
                }
            };
            env.SendAsync(scan);
            env.WaitFor<TEvTestFlatTablet::TEvScanFinished>();

            // Both blobs were prefetched on the first key. Reading the historical
            // value must retain the shared blob from the destination key's earlier frame.
            UNIT_ASSERT_VALUES_EQUAL_C(sharedRequests, (TVector<ui32>{0}), "shared column " << shared);
            UNIT_ASSERT_VALUES_EQUAL(newerRequests, (TVector<ui32>{0}));
        }
    }

    Y_UNIT_TEST(VersionScanReadsSharedBlobAcrossFrames) {
        constexpr ui32 Versions = 32;
        constexpr size_t BlobSize = 4 * 1024;
        struct TRowImage {
            TRowVersion Version;
            TString Value;
            TString Shared;
        };
        struct TScanResult {
            TActorId Actor;
            TVector<TRowImage> Rows;
            NTable::EStatus Status = NTable::EStatus::Lost;
        };
        struct TBlobVersionScan final : NTable::IVersionScan {
            explicit TBlobVersionScan(TScanResult& result)
                : Result(result)
            {}

            TInitialState Prepare(IDriver*, TIntrusiveConstPtr<TScheme>) override {
                Result.Actor = TActivationContext::AsActorContext().SelfID;
                TConf conf;
                conf.NoErased = false;
                return {EScan::Feed, conf};
            }

            EScan Seek(TLead& lead, ui64 seq) override {
                lead.To({ValueColumnId, SharedBlobColumnId}, {}, NTable::ESeek::Lower);
                return seq == 0 ? EScan::Feed : EScan::Final;
            }

            EScan BeginKey(TArrayRef<const TCell> key) override {
                UNIT_ASSERT_VALUES_EQUAL(key.at(0).AsValue<i64>(), 1);
                return EScan::Feed;
            }

            EScan Feed(const TRow& row, TRowVersion& version) override {
                Result.Rows.push_back({version, TString(row.Get(0).AsBuf()), TString(row.Get(1).AsBuf())});
                return EScan::Feed;
            }

            EScan BeginDeltas() override { return EScan::Feed; }
            EScan Feed(const TRow&, ui64) override { Y_TABLET_ERROR("Unexpected uncommitted row"); }
            EScan Feed(NTable::ELockMode, ui64) override { Y_TABLET_ERROR("Unexpected lock"); }
            EScan EndDeltas() override { return EScan::Feed; }
            EScan EndKey() override { return EScan::Feed; }

            TAutoPtr<IDestructable> Finish(EStatus status) override {
                Result.Status = status;
                return this;
            }

            void Describe(IOutputStream& out) const override {
                out << "BlobVersionScan";
            }

            TScanResult& Result;
        };

        TScanResult result;
        TMyEnvBase env;
        PrepareSharedBlobVersions(env, Versions, BlobSize);
        THashMap<TLogoBlobID, ui32> fetches;
        auto observeFetches = env->AddObserver<NSharedCache::TEvRequest>([&](const auto& ev) {
            if (ev->Sender == result.Actor) {
                const auto* msg = ev->Get();
                if (const auto* blobs = dynamic_cast<const NTable::NPage::TExtBlobs*>(msg->PageCollection.Get())) {
                    for (const auto& page : msg->Pages) {
                        ++fetches[blobs->Glob(page.Offset.AsPageIndex()).Logo];
                    }
                }
            }
        });
        env.SendAsync(new NFake::TEvExecute{[&result](auto* executor, const auto&) {
            TScanOptions options;
            options.SetReadAhead(512 * 1024, 1024 * 1024);
            executor->QueueScan(TableId, new TBlobVersionScan(result), TTestFlatTablet::ScanCookie, options);
        }});
        env.WaitFor<TEvTestFlatTablet::TEvScanFinished>();

        UNIT_ASSERT_C(result.Status == NTable::EStatus::Done, "Scan stopped after " << result.Rows.size() << " committed versions");
        UNIT_ASSERT_VALUES_EQUAL(result.Rows.size(), Versions);
        for (ui32 step = Versions; step > 0; --step) {
            const auto& row = result.Rows[Versions - step];
            UNIT_ASSERT_VALUES_EQUAL(row.Version, TRowVersion(step, 1));
            UNIT_ASSERT_VALUES_EQUAL(row.Value, TString(BlobSize, char(step)));
            UNIT_ASSERT_VALUES_EQUAL(row.Shared, TString(BlobSize, 's'));
        }
        // One changing blob per version and one shared blob, all within the read-ahead budget.
        UNIT_ASSERT_VALUES_EQUAL(fetches.size(), Versions + 1);
        for (const auto& [blob, count] : fetches) {
            UNIT_ASSERT_VALUES_EQUAL_C(count, 1u, "Requests for " << blob);
        }
    }

    Y_UNIT_TEST(TestMultiVersionCompactionLargeBlobs) {
        TMyEnvBase env;

        //env->SetLogPriority(NKikimrServices::RESOURCE_BROKER, NActors::NLog::PRI_DEBUG);
        //env->SetLogPriority(NKikimrServices::TABLET_EXECUTOR, NActors::NLog::PRI_DEBUG);

        env.FireDummyTablet(ui32(NFake::TDummy::EFlg::Comp));

        env.SendSync(new NFake::TEvExecute{ new TTxInitSchema() });

        // Add some initial rows
        env.SendSync(new NFake::TEvExecute{ new TTxAddRows(1, 0, 5, 256, TRowVersion(1, 1)) });

        // Force a full compaction of a table
        env.SendSync(new NFake::TEvCompact(TRowsModel::TableId));
        env.WaitFor<NFake::TEvCompacted>();

        // Update a counter for some rows
        env.SendSync(new NFake::TEvExecute{ new TTxUpdateCounter(2, 1, 1, TRowVersion(2, 1)) });
        env.SendSync(new NFake::TEvExecute{ new TTxUpdateCounter(4, 1, 1, TRowVersion(3, 1)) });

        // Force a full compaction of a table
        env.SendSync(new NFake::TEvCompact(TRowsModel::TableId));
        env.WaitFor<NFake::TEvCompacted>();

        // Rewrite some initial rows
        env.SendSync(new NFake::TEvExecute{ new TTxAddRows(2, 2, 3, 256, TRowVersion(4, 1)) });

        // Force a full compaction of a table
        env.SendSync(new NFake::TEvCompact(TRowsModel::TableId));
        env.WaitFor<NFake::TEvCompacted>();

        // The bug is fixed if we didn't crash
    }

}

Y_UNIT_TEST_SUITE(TFlatTableExecutor_KeepEraseMarkers) {

    enum class ESchemaVariant {
        KeepEraseMarkers,
        DoNotKeepEraseMarkers,
    };

    struct TTxUpdateSchema : public ITransaction {
        const ESchemaVariant Variant;

        TTxUpdateSchema(ESchemaVariant variant)
            : Variant(variant)
        { }

        bool Execute(TTransactionContext& txc, const TActorContext&) override {
            using namespace NTable::NPage;

            const auto& scheme = txc.DB.GetScheme();

            TCompactionPolicy policy = *scheme.GetTableInfo(TRowsModel::TableId)->CompactionPolicy;

            switch (Variant) {
                case ESchemaVariant::KeepEraseMarkers:
                    policy.KeepEraseMarkers = true;
                    break;
                case ESchemaVariant::DoNotKeepEraseMarkers:
                    policy.KeepEraseMarkers = false;
                    break;
            }

            txc.DB.Alter().SetCompactionPolicy(TRowsModel::TableId, policy);

            return true;
        }

        void Complete(const TActorContext &ctx) override {
            ctx.Send(ctx.SelfID, new NFake::TEvReturn);
        }
    };

    struct TTxGenerateRows : public ITransaction {
        bool Execute(TTransactionContext& txc, const TActorContext&) override {
            {
                i64 key = 100;
                const auto keyValue = NScheme::TInt64::TInstance(key);

                TString str = "key100value";
                const auto valValue = NScheme::TString::TInstance(str);

                NTable::TUpdateOp ops{ TRowsModel::ColumnValueId, NTable::ECellOp::Set, valValue };

                txc.DB.Update(TRowsModel::TableId, NTable::ERowOp::Upsert, { keyValue }, { ops });
            }

            {
                i64 key = 200;
                const auto keyValue = NScheme::TInt64::TInstance(key);

                TString str = "key200value";
                const auto valValue = NScheme::TString::TInstance(str);

                NTable::TUpdateOp ops{ TRowsModel::ColumnValueId, NTable::ECellOp::Set, valValue };

                // Erase, then update
                txc.DB.Update(TRowsModel::TableId, NTable::ERowOp::Erase, { keyValue }, { });
                txc.DB.Update(TRowsModel::TableId, NTable::ERowOp::Upsert, { keyValue }, { ops });
            }

            {
                i64 key = 300;
                const auto keyValue = NScheme::TInt64::TInstance(key);

                TString str = "key300value";
                const auto valValue = NScheme::TString::TInstance(str);

                NTable::TUpdateOp ops{ TRowsModel::ColumnValueId, NTable::ECellOp::Set, valValue };

                // Update, then erase
                txc.DB.Update(TRowsModel::TableId, NTable::ERowOp::Upsert, { keyValue }, { ops });
                txc.DB.Update(TRowsModel::TableId, NTable::ERowOp::Erase, { keyValue }, { });
            }

            {
                i64 key = 400;
                const auto keyValue = NScheme::TInt64::TInstance(key);

                // Only erase
                txc.DB.Update(TRowsModel::TableId, NTable::ERowOp::Erase, { keyValue }, { });
            }

            return true;
        }

        void Complete(const TActorContext& ctx) override {
            ctx.Send(ctx.SelfID, new NFake::TEvReturn);
        }
    };

    struct TTxCheckRows : public ITransaction {
        TString& Data;

        TTxCheckRows(TString& data)
            : Data(data)
        { }

        bool Execute(TTransactionContext& txc, const TActorContext&) override {
            TStringBuilder builder;

            i64 keyId;
            TVector<NTable::TTag> tags;
            tags.push_back(TRowsModel::ColumnValueId);
            TVector<TRawTypeValue> key;
            key.emplace_back(&keyId, sizeof(keyId), NScheme::TInt64::TypeId);

            for (keyId = 100; keyId <= 400; keyId += 100) {
                NTable::TRowState row;
                auto ready = txc.DB.Select(TRowsModel::TableId, key, tags, row);
                if (ready == NTable::EReady::Page) {
                    return false;
                }

                TString value;
                DbgPrintValue(value, row.Get(0), NScheme::TTypeInfo(NScheme::TString::TypeId));

                builder << "Key " << keyId << " = " << row.GetRowState()
                    << " value = " << NTable::ECellOp(row.GetCellOp(0)) << " " << value << Endl;
            }

            Data = builder;
            return true;
        }

        void Complete(const TActorContext& ctx) override {
            ctx.Send(ctx.SelfID, new NFake::TEvReturn);
        }
    };

    Y_UNIT_TEST(TestKeepEraseMarkers) {
        TMyEnvBase env;
        TRowsModel rows;

        //env->SetLogPriority(NKikimrServices::RESOURCE_BROKER, NActors::NLog::PRI_DEBUG);
        //env->SetLogPriority(NKikimrServices::TABLET_EXECUTOR, NActors::NLog::PRI_DEBUG);

        env.FireDummyTablet(ui32(NFake::TDummy::EFlg::Comp));

        TIntrusivePtr<TCompactionPolicy> policy = new TCompactionPolicy;

        env.SendSync(rows.MakeScheme(std::move(policy)));
        env.SendSync(new NFake::TEvExecute{ new TTxUpdateSchema(ESchemaVariant::KeepEraseMarkers) });

        // Insert some test rows
        env.SendSync(new NFake::TEvExecute{ new TTxGenerateRows });

        // Test initially data is as expected
        {
            TString data;
            env.SendSync(new NFake::TEvExecute{ new TTxCheckRows(data) });
            UNIT_ASSERT_VALUES_EQUAL(data,
                "Key 100 = Upsert value = Set key100value\n"
                "Key 200 = Reset value = Set key200value\n"
                "Key 300 = Erase value = Empty NULL\n"
                "Key 400 = Erase value = Empty NULL\n");
        }

        // Force a full compaction of a table
        env.SendSync(new NFake::TEvCompact(TRowsModel::TableId));
        env.WaitFor<NFake::TEvCompacted>();

        // Test data is as expected after compaction
        {
            TString data;
            env.SendSync(new NFake::TEvExecute{ new TTxCheckRows(data) });
            UNIT_ASSERT_VALUES_EQUAL(data,
                "Key 100 = Upsert value = Set key100value\n"
                "Key 200 = Reset value = Set key200value\n"
                "Key 300 = Erase value = Empty NULL\n"
                "Key 400 = Erase value = Empty NULL\n");
        }

        // Update schema and recompact
        env.SendSync(new NFake::TEvExecute{ new TTxUpdateSchema(ESchemaVariant::DoNotKeepEraseMarkers) });
        env.SendSync(new NFake::TEvCompact(TRowsModel::TableId));
        env.WaitFor<NFake::TEvCompacted>();

        // Test data is as expected after compaction
        {
            TString data;
            env.SendSync(new NFake::TEvExecute{ new TTxCheckRows(data) });
            UNIT_ASSERT_VALUES_EQUAL(data,
                "Key 100 = Upsert value = Set key100value\n"
                "Key 200 = Reset value = Set key200value\n"
                "Key 300 = Absent value = Empty NULL\n"
                "Key 400 = Absent value = Empty NULL\n");
        }
    }

}

Y_UNIT_TEST_SUITE(TFlatTableExecutor_MoveTableData) {

    struct TTxInitSchema : public ITransaction {
        bool Execute(TTransactionContext& txc, const TActorContext&) override {
            TCompactionPolicy policy;

            policy.KeepEraseMarkers = true;
            CreateTable(txc, TRowsModel::TableId + 0, policy);

            policy.KeepEraseMarkers = false;
            CreateTable(txc, TRowsModel::TableId + 1, policy);

            return true;
        }

        void CreateTable(TTransactionContext& txc, ui32 tableId, const TCompactionPolicy& policy) {
            if (txc.DB.GetScheme().GetTableInfo(tableId))
                return;

            txc.DB.Alter()
                .AddTable("test" + ToString(ui32(tableId)), tableId)
                .AddColumn(tableId, "key", TRowsModel::ColumnKeyId, NScheme::TInt64::TypeId, false, false)
                .AddColumn(tableId, "value", TRowsModel::ColumnValueId, NScheme::TString::TypeId, false, false)
                .AddColumnToKey(tableId, TRowsModel::ColumnKeyId)
                .SetCompactionPolicy(tableId, policy);
        }

        void Complete(const TActorContext &ctx) override {
            ctx.Send(ctx.SelfID, new NFake::TEvReturn);
        }
    };

    struct TTxGenerateRows : public ITransaction {
        bool Execute(TTransactionContext& txc, const TActorContext&) override {
            // Main table, update and erase some keys
            for (i64 key = 1; key <= 10; key += 3) {
                const bool makeUpdate = (key % 2) == 1;
                const auto keyValue = NScheme::TInt64::TInstance(key);

                if (makeUpdate) {
                    TString str = TStringBuilder() << "key" << key << "update";
                    const auto valValue = NScheme::TString::TInstance(str);

                    NTable::TUpdateOp ops{ TRowsModel::ColumnValueId, NTable::ECellOp::Set, valValue };

                    txc.DB.Update(TRowsModel::TableId, NTable::ERowOp::Upsert, { keyValue }, { ops });
                } else {
                    txc.DB.Update(TRowsModel::TableId, NTable::ERowOp::Erase, { keyValue }, { });
                }
            }

            // Shadow table, generate some keys and values
            for (i64 key = 1; key <= 10; ++key) {
                const auto keyValue = NScheme::TInt64::TInstance(key);

                TString str = TStringBuilder() << "key" << key << "base";
                const auto valValue = NScheme::TString::TInstance(str);

                NTable::TUpdateOp ops{ TRowsModel::ColumnValueId, NTable::ECellOp::Set, valValue };

                txc.DB.Update(TRowsModel::TableId + 1, NTable::ERowOp::Upsert, { keyValue }, { ops });
            }

            return true;
        }

        void Complete(const TActorContext &ctx) override {
            ctx.Send(ctx.SelfID, new NFake::TEvReturn);
        }
    };

    class TSnapshotMoveContext : public NFake::TDummySnapshotContext {
    public:
        static TIntrusivePtr<TSnapshotMoveContext> Create(ui32 src, ui32 dst) {
            return new TSnapshotMoveContext(src, dst);
        }

        NFake::TEvExecute* Start() {
            return new NFake::TEvExecute{ new TTxPrepare(this) };
        }

    private:
        TSnapshotMoveContext(ui32 src, ui32 dst)
            : SourceTableId(src)
            , TargetTableId(dst)
        { }

        TConstArrayRef<ui32> TablesToSnapshot() const override {
            return { &SourceTableId, 1 };
        }

        NFake::TEvExecute* OnFinished() override {
            return new NFake::TEvExecute{ new TTxFinished(this) };
        }

    private:
        struct TTxPrepare : public ITransaction {
            TTxPrepare(TSnapshotMoveContext* self)
                : Self(self)
            { }

            bool Execute(TTransactionContext& txc, const TActorContext&) override
            {
                txc.Env.MakeSnapshot(Self);
                return true;
            }

            void Complete(const TActorContext&) override
            {
                // nothing
            }

        private:
            TSnapshotMoveContext* Self;
        };

        struct TTxFinished : public ITransaction {
            TTxFinished(TSnapshotMoveContext* self)
                : Self(self)
            { }

            bool Execute(TTransactionContext& txc, const TActorContext&) override
            {
                const auto& scheme = txc.DB.GetScheme();
                const ui32 src = Self->SourceTableId;
                const ui32 dst = Self->TargetTableId;

                // Alter destination and stop keeping erase markers
                {
                    TCompactionPolicy policy = *scheme.GetTableInfo(dst)->CompactionPolicy;
                    Y_ENSURE(policy.KeepEraseMarkers);
                    policy.KeepEraseMarkers = false;
                    txc.DB.Alter().SetCompactionPolicy(dst, policy);
                }

                // Move and drop the snapshot
                txc.Env.MoveSnapshot(*Self, src, dst);
                txc.Env.DropSnapshot(Self);

                return true;
            }

            void Complete(const TActorContext &ctx) override
            {
                ctx.Send(ctx.SelfID, new NFake::TEvReturn);
            }

        private:
            TSnapshotMoveContext* Self;
        };

    private:
        const ui32 SourceTableId;
        const ui32 TargetTableId;
    };

    struct TTxCheckRows : public ITransaction {
        TString& Data;

        TTxCheckRows(TString& data)
            : Data(data)
        { }

        bool Execute(TTransactionContext& txc, const TActorContext&) override {
            TStringBuilder builder;

            TVector<NTable::TTag> tags;
            tags.push_back(TRowsModel::ColumnKeyId);
            tags.push_back(TRowsModel::ColumnValueId);

            NTable::EReady ready;
            auto it = txc.DB.IterateRange(TRowsModel::TableId, { }, tags);

            while ((ready = it->Next(NTable::ENext::All)) != NTable::EReady::Gone) {
                if (ready == NTable::EReady::Page) {
                    return false;
                }

                const auto& row = it->Row();

                TString key;
                DbgPrintValue(key, row.Get(0), NScheme::TTypeInfo(NScheme::TUint64::TypeId));

                TString value;
                DbgPrintValue(value, row.Get(1), NScheme::TTypeInfo(NScheme::TString::TypeId));

                builder << "Key " << key << " = " << row.GetRowState()
                    << " value = " << NTable::ECellOp(row.GetCellOp(1)) << " " << value << Endl;
            }

            Data = builder;
            return true;
        }

        void Complete(const TActorContext& ctx) override {
            ctx.Send(ctx.SelfID, new NFake::TEvReturn);
        }
    };

    Y_UNIT_TEST(TestMoveSnapshot) {
        TMyEnvBase env;

        //env->SetLogPriority(NKikimrServices::TABLET_FLATBOOT, NActors::NLog::PRI_DEBUG);
        //env->SetLogPriority(NKikimrServices::TABLET_EXECUTOR, NActors::NLog::PRI_DEBUG);

        env.FireDummyTablet(ui32(NFake::TDummy::EFlg::Comp));

        TIntrusivePtr<TCompactionPolicy> policy = new TCompactionPolicy;

        env.SendSync(new NFake::TEvExecute{ new TTxInitSchema });
        env.SendSync(new NFake::TEvExecute{ new TTxGenerateRows });

        if (false) {
            // Force full compaction of the main table
            env.SendSync(new NFake::TEvCompact(TRowsModel::TableId + 0));
            env.WaitFor<NFake::TEvCompacted>();

            // Force full compaction of the shadow table
            env.SendSync(new NFake::TEvCompact(TRowsModel::TableId + 1));
            env.WaitFor<NFake::TEvCompacted>();
        }

        // Move data from shadow to main table
        auto move = TSnapshotMoveContext::Create(TRowsModel::TableId + 1, TRowsModel::TableId + 0);
        env.SendSync(move->Start());

        // Check resulting data
        {
            TString data;
            env.SendSync(new NFake::TEvExecute{ new TTxCheckRows(data) });
            UNIT_ASSERT_VALUES_EQUAL(data,
                "Key 1 = Upsert value = Set key1update\n"
                "Key 2 = Upsert value = Set key2base\n"
                "Key 3 = Upsert value = Set key3base\n"
                "Key 4 = Erase value = Empty NULL\n"
                "Key 5 = Upsert value = Set key5base\n"
                "Key 6 = Upsert value = Set key6base\n"
                "Key 7 = Upsert value = Set key7update\n"
                "Key 8 = Upsert value = Set key8base\n"
                "Key 9 = Upsert value = Set key9base\n"
                "Key 10 = Erase value = Empty NULL\n");
        }

        // Restart tablet so it can boot with moved data
        env.SendSync(new TEvents::TEvPoison, false, true);
        env.FireDummyTablet(ui32(NFake::TDummy::EFlg::Comp));

        // Check data after restart
        {
            TString data;
            env.SendSync(new NFake::TEvExecute{ new TTxCheckRows(data) }, /* retry = */ true);
            UNIT_ASSERT_VALUES_EQUAL(data,
                "Key 1 = Upsert value = Set key1update\n"
                "Key 2 = Upsert value = Set key2base\n"
                "Key 3 = Upsert value = Set key3base\n"
                "Key 4 = Erase value = Empty NULL\n"
                "Key 5 = Upsert value = Set key5base\n"
                "Key 6 = Upsert value = Set key6base\n"
                "Key 7 = Upsert value = Set key7update\n"
                "Key 8 = Upsert value = Set key8base\n"
                "Key 9 = Upsert value = Set key9base\n"
                "Key 10 = Erase value = Empty NULL\n");
        }

        // Force full compaction of the main table
        env.SendSync(new NFake::TEvCompact(TRowsModel::TableId));
        env.WaitFor<NFake::TEvCompacted>();

        // Check resulting data
        {
            TString data;
            env.SendSync(new NFake::TEvExecute{ new TTxCheckRows(data) });
            UNIT_ASSERT_VALUES_EQUAL(data,
                "Key 1 = Upsert value = Set key1update\n"
                "Key 2 = Upsert value = Set key2base\n"
                "Key 3 = Upsert value = Set key3base\n"
                "Key 5 = Upsert value = Set key5base\n"
                "Key 6 = Upsert value = Set key6base\n"
                "Key 7 = Upsert value = Set key7update\n"
                "Key 8 = Upsert value = Set key8base\n"
                "Key 9 = Upsert value = Set key9base\n");
        }

        // Restart tablet one more time
        env.SendSync(new TEvents::TEvPoison, false, true);
        env.FireDummyTablet(ui32(NFake::TDummy::EFlg::Comp));

        // Check resulting data after restart
        {
            TString data;
            env.SendSync(new NFake::TEvExecute{ new TTxCheckRows(data) }, /* retry = */ true);
            UNIT_ASSERT_VALUES_EQUAL(data,
                "Key 1 = Upsert value = Set key1update\n"
                "Key 2 = Upsert value = Set key2base\n"
                "Key 3 = Upsert value = Set key3base\n"
                "Key 5 = Upsert value = Set key5base\n"
                "Key 6 = Upsert value = Set key6base\n"
                "Key 7 = Upsert value = Set key7update\n"
                "Key 8 = Upsert value = Set key8base\n"
                "Key 9 = Upsert value = Set key9base\n");
        }
    }

    struct TTxDropTable : public ITransaction {
        const ui32 TableId;

        explicit TTxDropTable(ui32 tableId)
            : TableId(tableId)
        { }

        bool Execute(TTransactionContext& txc, const TActorContext&) override {
            txc.DB.Alter().DropTable(TableId);
            return true;
        }

        void Complete(const TActorContext& ctx) override {
            ctx.Send(ctx.SelfID, new NFake::TEvReturn);
        }
    };

    struct TTxCheckStep : public ITransaction {
        ui32& Step;

        explicit TTxCheckStep(ui32& step)
            : Step(step)
        { }

        bool Execute(TTransactionContext& txc, const TActorContext& ctx) override {
            Step = txc.Step;
            ctx.Send(ctx.SelfID, new NFake::TEvReturn);
            return true;
        }

        void Complete(const TActorContext&) override {
            // nothing
        }
    };

    Y_UNIT_TEST(TestMoveSnapshotFollower) {
        TMyEnvBase env;

        //env->SetLogPriority(NKikimrServices::TABLET_FLATBOOT, NActors::NLog::PRI_DEBUG);
        //env->SetLogPriority(NKikimrServices::TABLET_EXECUTOR, NActors::NLog::PRI_DEBUG);

        env.FireDummyTablet(ui32(NFake::TDummy::EFlg::Comp));
        env.FireDummyFollower(1);

        env.SendSync(new NFake::TEvExecute{ new TTxInitSchema });
        env.SendSync(new NFake::TEvExecute{ new TTxGenerateRows });

        // Move data from shadow to main table and drop shadow table
        auto move = TSnapshotMoveContext::Create(TRowsModel::TableId + 1, TRowsModel::TableId + 0);
        env.SendSync(move->Start());
        env.SendSync(new NFake::TEvExecute{ new TTxDropTable(TRowsModel::TableId + 1) });

        // Find the last completed leader step
        ui32 leaderStep;
        env.SendSync(new NFake::TEvExecute{ new TTxCheckStep(leaderStep) });
        --leaderStep;

        // Wait for that step to be synced to follower
        while (true) {
            ui32 followerStep;
            env.SendFollowerSync(new NFake::TEvExecute{ new TTxCheckStep(followerStep) });
            if (followerStep >= leaderStep) {
                break;
            }
        }

        // Check resulting data on a follower
        {
            TString data;
            env.SendFollowerSync(new NFake::TEvExecute{ new TTxCheckRows(data) });
            UNIT_ASSERT_VALUES_EQUAL(data,
                "Key 1 = Upsert value = Set key1update\n"
                "Key 2 = Upsert value = Set key2base\n"
                "Key 3 = Upsert value = Set key3base\n"
                "Key 4 = Erase value = Empty NULL\n"
                "Key 5 = Upsert value = Set key5base\n"
                "Key 6 = Upsert value = Set key6base\n"
                "Key 7 = Upsert value = Set key7update\n"
                "Key 8 = Upsert value = Set key8base\n"
                "Key 9 = Upsert value = Set key9base\n"
                "Key 10 = Erase value = Empty NULL\n");
        }

        // Force full compaction of the main table
        env.SendSync(new NFake::TEvCompact(TRowsModel::TableId));
        env.WaitFor<NFake::TEvCompacted>();

        // Find the last completed leader step
        env.SendSync(new NFake::TEvExecute{ new TTxCheckStep(leaderStep) });
        --leaderStep;

        // Wait for that step to be synced to follower
        while (true) {
            ui32 followerStep;
            env.SendFollowerSync(new NFake::TEvExecute{ new TTxCheckStep(followerStep) });
            if (followerStep >= leaderStep) {
                break;
            }
        }

        // Check resulting data on a follower
        {
            TString data;
            env.SendFollowerSync(new NFake::TEvExecute{ new TTxCheckRows(data) });
            UNIT_ASSERT_VALUES_EQUAL(data,
                "Key 1 = Upsert value = Set key1update\n"
                "Key 2 = Upsert value = Set key2base\n"
                "Key 3 = Upsert value = Set key3base\n"
                "Key 5 = Upsert value = Set key5base\n"
                "Key 6 = Upsert value = Set key6base\n"
                "Key 7 = Upsert value = Set key7update\n"
                "Key 8 = Upsert value = Set key8base\n"
                "Key 9 = Upsert value = Set key9base\n");
        }
    }

}

Y_UNIT_TEST_SUITE(TFlatTableExecutor_Follower) {

    struct TTxCheckStep : public ITransaction {
        ui32& Step;

        explicit TTxCheckStep(ui32& step)
            : Step(step)
        { }

        bool Execute(TTransactionContext& txc, const TActorContext& ctx) override {
            Step = txc.Step;
            ctx.Send(ctx.SelfID, new NFake::TEvReturn);
            return true;
        }

        void Complete(const TActorContext&) override {
            // nothing
        }
    };

    struct TTxWriteRow : public ITransaction {
        i64 Key;
        ui32& Step;

        explicit TTxWriteRow(i64 key, ui32& step)
            : Key(key)
            , Step(step)
        { }

        bool Execute(TTransactionContext& txc, const TActorContext& ctx) override {
            Step = txc.Step;

            const auto key = NScheme::TInt64::TInstance(Key);

            TString str = TStringBuilder() << "key" << Key << "value";
            const auto val = NScheme::TString::TInstance(str);
            NTable::TUpdateOp ops{ TRowsModel::ColumnValueId, NTable::ECellOp::Set, val };

            txc.DB.Update(TRowsModel::TableId, NTable::ERowOp::Upsert, { key }, { ops });
            ctx.Send(ctx.SelfID, new NFake::TEvReturn);
            return true;
        }

        void Complete(const TActorContext&) override {
            // nothing
        }
    };

    struct TTxCheckRows : public ITransaction {
        TString& Data;

        TTxCheckRows(TString& data)
            : Data(data)
        { }

        bool Execute(TTransactionContext& txc, const TActorContext&) override {
            TStringBuilder builder;

            TVector<NTable::TTag> tags;
            tags.push_back(TRowsModel::ColumnKeyId);
            tags.push_back(TRowsModel::ColumnValueId);

            NTable::EReady ready;
            auto it = txc.DB.IterateRange(TRowsModel::TableId, { }, tags);

            while ((ready = it->Next(NTable::ENext::All)) != NTable::EReady::Gone) {
                if (ready == NTable::EReady::Page) {
                    return false;
                }

                const auto& row = it->Row();

                TString key;
                DbgPrintValue(key, row.Get(0), NScheme::TTypeInfo(NScheme::TUint64::TypeId));

                TString value;
                DbgPrintValue(value, row.Get(1), NScheme::TTypeInfo(NScheme::TString::TypeId));

                builder << "Key " << key << " = " << row.GetRowState()
                    << " value = " << NTable::ECellOp(row.GetCellOp(1)) << " " << value << Endl;
            }

            Data = builder;
            return true;
        }

        void Complete(const TActorContext& ctx) override {
            ctx.Send(ctx.SelfID, new NFake::TEvReturn);
        }
    };

    Y_UNIT_TEST(FollowerSnapshotCheckpointSealsLogBatch) {
        struct TTxEnableBatching : ITransaction {
            bool Execute(TTransactionContext& txc, const TActorContext&) override {
                txc.DB.Alter().SetExecutorAllowLogBatching(true)
                    .SetExecutorLogFlushPeriod(TDuration::Seconds(30));
                return true;
            }
            void Complete(const TActorContext& ctx) override {
                ctx.Send(ctx.SelfID, new NFake::TEvReturn);
            }
        };

        TMyEnvBase env;
        TRowsModel rows;
        env.FireDummyTablet();
        env.SendSync(rows.MakeScheme(new TCompactionPolicy()));
        env.SendSync(new NFake::TEvExecute{new TTxEnableBatching()});
        ui32 step = 0, checkpoint = 0, nextCheckpoint = 0;
        env.SendSync(new NFake::TEvExecute{new TTxWriteRow(1, step)});
        env.SendSync(new NFake::TEvCall{[&](auto* executor, const auto& ctx) {
            checkpoint = executor->CreateFollowerSnapshotCheckpoint();
            ctx.Send(ctx.SelfID, new NFake::TEvReturn);
        }});
        UNIT_ASSERT_GE(checkpoint, step);
        env.SendSync(new NFake::TEvExecute{new TTxWriteRow(2, step)});
        env.SendSync(new NFake::TEvCall{[&](auto* executor, const auto& ctx) {
            nextCheckpoint = executor->CreateFollowerSnapshotCheckpoint();
            ctx.Send(ctx.SelfID, new NFake::TEvReturn);
        }});
        UNIT_ASSERT_GT(nextCheckpoint, checkpoint);
    }

    Y_UNIT_TEST(BasicFollowerRead) {
        TMyEnvBase env;
        TRowsModel rows;

        //env->SetLogPriority(NKikimrServices::RESOURCE_BROKER, NActors::NLog::PRI_DEBUG);
        //env->SetLogPriority(NKikimrServices::TABLET_EXECUTOR, NActors::NLog::PRI_DEBUG);

        env.FireDummyTablet(ui32(NFake::TDummy::EFlg::Comp));
        env.FireDummyFollower(1);

        TIntrusivePtr<TCompactionPolicy> policy = new TCompactionPolicy;

        env.SendSync(rows.MakeScheme(std::move(policy)));

        // Insert some test rows (without waiting for completion)
        ui32 lastLeaderStep = 0;
        for (i64 key = 1; key <= 5; ++key) {
            env.SendSync(new NFake::TEvExecute{ new TTxWriteRow(key, lastLeaderStep) });
        }

        // Wait for follower to sync with the last leader step
        while (true) {
            ui32 followerStep = 0;
            env.SendFollowerSync(new NFake::TEvExecute{ new TTxCheckStep(followerStep) });
            if (followerStep >= lastLeaderStep) {
                break;
            }
        }

        // Test read from follower
        {
            TString data;
            env.SendFollowerSync(new NFake::TEvExecute{ new TTxCheckRows(data) });
            UNIT_ASSERT_VALUES_EQUAL(data,
                "Key 1 = Upsert value = Set key1value\n"
                "Key 2 = Upsert value = Set key2value\n"
                "Key 3 = Upsert value = Set key3value\n"
                "Key 4 = Upsert value = Set key4value\n"
                "Key 5 = Upsert value = Set key5value\n");
        }
    }

    // The leader gets the follower list with its only follower. The follower is then lost for good, as the leader sees
    // it; as it is in the list, the leader must keep it, and must not tell the user tablet that it is detached.
    Y_UNIT_TEST(FollowerInRefreshedListIsKept) {
        TMyEnvBase env;
        TRowsModel rows;

        TActorId leaderSys;
        TActorId followerSys;
        auto attachObserver = env->AddObserver<TEvTablet::TEvFollowerAttach>([&](auto& ev) {
            leaderSys = ev->GetRecipientRewrite();
            followerSys = ev->Sender;
        });
        // only the list sent by the test reaches the leader
        auto refreshObserver = env->AddObserver<TEvTablet::TEvFollowerListRefresh>([&](auto& ev) {
            if (ev->Sender != env.Edge) {
                ev.Reset();
            }
        });

        env.FireDummyTablet(ui32(NFake::TDummy::EFlg::Comp));
        env.FireDummyFollower(1);
        TIntrusivePtr<TCompactionPolicy> policy = new TCompactionPolicy;
        env.SendSync(rows.MakeScheme(std::move(policy)));
        UNIT_ASSERT(leaderSys && followerSys);

        env->Send(new IEventHandle(leaderSys, env.Edge, new TEvTablet::TEvFollowerListRefresh({followerSys})));
        env->SimulateSleep(TDuration::MilliSeconds(100));

        // the next update for the follower is answered as if the follower is gone
        bool loseFollower = true;
        std::optional<ui64> updateCookie;
        auto updateObserver = env->AddObserver<TEvTablet::TEvFollowerUpdate>([&](auto& ev) {
            if (loseFollower && ev->Sender == leaderSys && ev->GetRecipientRewrite() == followerSys) {
                updateCookie = ev->Cookie;
                ev.Reset();
            }
        });
        ui32 numDetached = 0;
        auto detachedObserver = env->AddObserver<TEvTablet::TEvFollowerDetached>([&](auto&) {
            ++numDetached;
        });

        ui32 step = 0;
        env.SendSync(new NFake::TEvExecute{ new TTxWriteRow(1, step) });
        TDispatchOptions options;
        options.CustomFinalCondition = [&] { return updateCookie.has_value(); };
        env->DispatchEvents(options, TDuration::Seconds(10));
        UNIT_ASSERT_C(updateCookie, "the leader didn't send an update to the follower");
        loseFollower = false;

        env->Send(new IEventHandle(leaderSys, followerSys, new TEvents::TEvUndelivered(
            TEvTablet::TEvFollowerUpdate::EventType, TEvents::TEvUndelivered::ReasonActorUnknown), 0, *updateCookie));
        env->SimulateSleep(TDuration::MilliSeconds(100));
        UNIT_ASSERT_VALUES_EQUAL(numDetached, 0);
    }

    Y_UNIT_TEST(VacuumWaitsForFollowerGc) {
        TMyEnvBase env;
        TRowsModel rows;

        env.FireDummyTablet(ui32(NFake::TDummy::EFlg::Comp) | ui32(NFake::TDummy::EFlg::Vac));
        env.FireDummyFollower(1);
        env.SendSync(rows.MakeScheme(new TCompactionPolicy()));

        ui32 leaderStep = 0;
        env.SendSync(new NFake::TEvExecute{new TTxWriteRow(1, leaderStep)});
        env.SendSync(new NFake::TEvCompact(TRowsModel::TableId));
        env.WaitFor<NFake::TEvCompacted>();
        env.SendSync(new NFake::TEvExecute{new TTxWriteRow(2, leaderStep)});

        TActorId leaderActor;
        env.SendSync(new NFake::TEvCall{[&](auto*, const auto& ctx) {
            leaderActor = ctx.SelfID;
            ctx.Send(ctx.SelfID, new NFake::TEvReturn);
        }});
        ui32 appliedOnLeader = 0;
        auto applied = env->AddObserver<TEvTablet::TEvFollowerGcApplied>([&](auto& ev) {
            // This notification releases the leader's barrier, not a follower's.
            UNIT_ASSERT_VALUES_EQUAL(ev->Recipient, leaderActor);
            ++appliedOnLeader;
        });
        TBlockEvents<TEvTablet::TEvFGcAck> delayedFollowerGc(env.Env);
        env.SendSync(new NFake::TEvCall{[](auto* executor, const auto& ctx) {
            executor->StartVacuum(234ull);
            ctx.Send(ctx.SelfID, new NFake::TEvReturn);
        }});
        env->WaitFor("follower GC acknowledgement", [&] { return !delayedFollowerGc.empty(); });
        UNIT_ASSERT_C(!env.GrabEdgeEvent<NFake::TEvDataCleaned>(TDuration::Seconds(1)),
            "Vacuum must wait for the follower to release its old parts");

        delayedFollowerGc.Stop().Unblock();
        auto completed = env.GrabEdgeEvent<NFake::TEvDataCleaned>(TDuration::Seconds(10));
        UNIT_ASSERT_C(completed, "Vacuum must resume after follower GC acknowledgement");
        UNIT_ASSERT_VALUES_EQUAL(completed->Get()->VacuumGeneration, 234);
        UNIT_ASSERT(appliedOnLeader > 0);

        TString data;
        env.SendFollowerSync(new NFake::TEvExecute{new TTxCheckRows(data)});
        UNIT_ASSERT_VALUES_EQUAL(data,
            "Key 1 = Upsert value = Set key1value\n"
            "Key 2 = Upsert value = Set key2value\n");
    }

    struct TFollowerEarlyRebootObserver {
        using EEventAction = TTestActorRuntimeBase::EEventAction;

        enum class EState {
            WaitForAttach,
            WaitForSnapshot,
            BlockSnapshotCommit,
            Idle,
            WaitForSecondAttach,
        };

        TActorId Edge;
        bool Debug = false;
        TTestActorRuntimeBase::TEventObserver PrevObserverFunc;

        EState State = EState::WaitForAttach;
        TActorId FollowerTabletActor;
        TActorId LeaderTabletActor;
        ui32 SnapshotStep = 0;
        THolder<IEventHandle> SnapshotCommitResult;
        bool Detached = false;

        void Install(TTestActorRuntimeBase& runtime) {
            PrevObserverFunc = runtime.SetObserverFunc([this, &runtime](auto& ev) {
                return OnEvent(runtime, ev);
            });
        }

        void Uninstall(TTestActorRuntimeBase& runtime) {
            runtime.SetObserverFunc(PrevObserverFunc);
            PrevObserverFunc = { };
        }

        EEventAction OnEvent(
                TTestActorRuntimeBase& ctx,
                TAutoPtr<IEventHandle>& ev)
        {
            switch (ev->GetTypeRewrite()) {
                HFuncCtx(TEvTablet::TEvFollowerAttach, Handle, ctx);
                HFuncCtx(TEvTablet::TEvFollowerDetach, Handle, ctx);
                HFuncCtx(TEvTablet::TEvFollowerUpdate, Handle, ctx);
                HFuncCtx(TEvTablet::TEvCommit, Handle, ctx);
                HFuncCtx(TEvTabletBase::TEvWriteLogResult, Handle, ctx);
                default:
                    return PrevObserverFunc(ev);
            }

            return ev ? EEventAction::PROCESS : EEventAction::DROP;
        }

        void Handle(TEvTablet::TEvFollowerAttach::TPtr& ev, TTestActorRuntimeBase& ctx) {
            if (State == EState::WaitForAttach) {
                if (Debug) {
                    Cerr << "See first follower attach, waiting for snapshot" << Endl;
                }
                // On attach we kill the follower
                FollowerTabletActor = ev->Sender;
                LeaderTabletActor = ev->GetRecipientRewrite();
                // We will be blocking the next snapshot
                State = EState::WaitForSnapshot;
            } else if (State == EState::WaitForSecondAttach) {
                if (Debug) {
                    Cerr << "See second follower attach, unblocking result for first snapshot" << Endl;
                }
                State = EState::Idle;
                UnblockSnapshot(ctx);
            }
        }

        void Handle(TEvTablet::TEvFollowerDetach::TPtr&, TTestActorRuntimeBase& ctx) {
            if (Debug) {
                Cerr << "See follower detach, waking up" << Endl;
            }
            ctx.Send(new IEventHandle(Edge, Edge, new TEvents::TEvWakeup()), 0, true);
            Detached = true;
        }

        void Handle(TEvTablet::TEvFollowerUpdate::TPtr& ev, TTestActorRuntimeBase&) {
            ui32 step = ev->Get()->Record.GetStep();
            bool snapshot = ev->Get()->Record.GetIsSnapshot();
            if (Debug) {
                Cerr << "See follower update, step=" << step << " snapshot=" << snapshot << Endl;
            }
        }

        void Handle(TEvTablet::TEvCommit::TPtr& ev, TTestActorRuntimeBase& ctx) {
            auto* msg = ev->Get();
            if (Debug) {
                Cerr << "See commit for step=" << msg->Step << " IsSnapshot=" << msg->IsSnapshot << Endl;
            }
            if (State == EState::WaitForSnapshot && msg->IsSnapshot) {
                SnapshotStep = msg->Step;
                State = EState::BlockSnapshotCommit;
                // Send poison pill via actor system
                if (Debug) {
                    Cerr << "...killing the follower tablet" << Endl;
                }
                ctx.Send(new IEventHandle(FollowerTabletActor, LeaderTabletActor, new TEvents::TEvPoison()), 0, true);
            }
        }

        void Handle(TEvTabletBase::TEvWriteLogResult::TPtr& ev, TTestActorRuntimeBase&) {
            auto* msg = ev->Get();
            const auto& logid = msg->EntryId;
            if (Debug) {
                Cerr << "See commit result for step=" << logid.Step() << " cookie=" << logid.Cookie() << Endl;
            }
            if (State == EState::BlockSnapshotCommit && logid.Cookie() == 0 && logid.Step() == SnapshotStep) {
                if (Debug) {
                    Cerr << "...blocking commit result for first snapshot" << Endl;
                }
                SnapshotCommitResult.Reset(ev.Release());
                State = EState::Idle;
            }
        }

        void ReadyForSecondAttach() {
            Y_ENSURE(State == EState::Idle);
            Y_ENSURE(SnapshotCommitResult);
            State = EState::WaitForSecondAttach;
        }

        void UnblockSnapshot(TTestActorRuntimeBase& runtime) {
            Y_ENSURE(SnapshotCommitResult);
            runtime.Send(SnapshotCommitResult.Release(), 0, true);
        }
    };

    // Regression test for KIKIMR-7745
    Y_UNIT_TEST(FollowerEarlyRebootHoles) {
        TMyEnvBase env;
        TRowsModel rows;

        //env->SetLogPriority(NKikimrServices::RESOURCE_BROKER, NActors::NLog::PRI_DEBUG);
        //env->SetLogPriority(NKikimrServices::TABLET_EXECUTOR, NActors::NLog::PRI_DEBUG);

        env.FireDummyTablet(ui32(NFake::TDummy::EFlg::Comp));

        TIntrusivePtr<TCompactionPolicy> policy = new TCompactionPolicy;

        env.SendSync(rows.MakeScheme(std::move(policy)));

        TFollowerEarlyRebootObserver observer;
        observer.Edge = env.Edge;
        //observer.Debug = true;
        observer.Install(env.Env);

        // Start follower (it will die almost immediately)
        env.FireDummyFollower(1, false);
        env.WaitForGone();
        env.WaitForWakeUp();

        // Insert some test rows (without waiting for completion)
        ui32 lastLeaderStep = 0;
        for (i64 key = 1; key <= 5; ++key) {
            env.SendSync(new NFake::TEvExecute{ new TTxWriteRow(key, lastLeaderStep) });
        }

        // Start another follower
        observer.ReadyForSecondAttach();
        env.FireDummyFollower(1);

        // Add one more commit (follower step is only updated on rollup)
        env.SendSync(new NFake::TEvExecute{ new TTxWriteRow(6, lastLeaderStep) });

        // Wait for follower to sync with the last leader step
        while (true) {
            ui32 followerStep = 0;
            env.SendFollowerSync(new NFake::TEvExecute{ new TTxCheckStep(followerStep) });
            if (followerStep >= lastLeaderStep) {
                break;
            }
        }

        // Test read from follower
        {
            TString data;
            env.SendFollowerSync(new NFake::TEvExecute{ new TTxCheckRows(data) });
            UNIT_ASSERT_VALUES_EQUAL(data,
                "Key 1 = Upsert value = Set key1value\n"
                "Key 2 = Upsert value = Set key2value\n"
                "Key 3 = Upsert value = Set key3value\n"
                "Key 4 = Upsert value = Set key4value\n"
                "Key 5 = Upsert value = Set key5value\n"
                "Key 6 = Upsert value = Set key6value\n");
        }

        observer.Uninstall(env.Env);
    }

    struct TTxMakeSnapshot : public ITransaction {
        bool Execute(TTransactionContext& txc, const TActorContext&) override {
            TIntrusivePtr<TTableSnapshotContext> snapContext =
                new TTestTableSnapshotContext({TRowsModel::TableId});
            txc.Env.MakeSnapshot(snapContext);
            return true;
        }

        void Complete(const TActorContext& ctx) override {
            ctx.Send(ctx.SelfID, new NFake::TEvReturn);
        }
    };

    struct TTxBorrowSnapshot : public ITransactionWithExecutor {
        TTxBorrowSnapshot(TString& snapBody, TIntrusivePtr<TTableSnapshotContext> snapContext, ui64 targetTabletId)
            : SnapBody(snapBody)
            , SnapContext(std::move(snapContext))
            , TargetTabletId(targetTabletId)
        { }

        bool Execute(TTransactionContext& txc, const TActorContext&) override {
            SnapBody = Executor->BorrowSnapshot(TRowsModel::TableId, *SnapContext, { }, { }, TargetTabletId);
            txc.Env.DropSnapshot(SnapContext);
            return true;
        }

        void Complete(const TActorContext& ctx) override {
            ctx.Send(ctx.SelfID, new NFake::TEvReturn);
        }

    private:
        TString& SnapBody;
        TIntrusivePtr<TTableSnapshotContext> SnapContext;
        const ui64 TargetTabletId;
    };

    struct TTxLoanSnapshot : public ITransaction {
        TTxLoanSnapshot(TString snapBody)
            : SnapBody(snapBody)
        { }

        bool Execute(TTransactionContext& txc, const TActorContext& ctx) override {
            txc.Env.LoanTable(TRowsModel::TableId, SnapBody);
            ctx.Send(ctx.SelfID, new NFake::TEvReturn);
            return true;
        }

        void Complete(const TActorContext&) override {
        }

    private:
        TString SnapBody;
    };

    struct TEmptyScan : public NTable::IScan {
        TEmptyScan() = default;

        void Describe(IOutputStream& out) const override {
            out << "TEmptyScan{}";
        }

        TInitialState Prepare(NTable::IDriver*, TIntrusiveConstPtr<TScheme>) override {
            return {EScan::Final, {}};
        }

        EScan Seek(TLead&, ui64) override {
            Y_TABLET_ERROR("unreachable");
        }

        EScan Feed(TArrayRef<const TCell>, const TRow&) override {
            Y_TABLET_ERROR("unreachable");
        }

        TAutoPtr<IDestructable> Finish(EStatus) override {
            delete this;
            return nullptr;
        }
    };

    struct TTxQueueScan : public ITransactionWithExecutor {
        TTxQueueScan() = default;

        bool Execute(TTransactionContext&, const TActorContext& ctx) override {
            Executor->QueueScan(TRowsModel::TableId,
                new TEmptyScan(),
                /* cookie */ 12345,
                TScanOptions().DisableResourceBroker());
            ctx.Send(ctx.SelfID, new NFake::TEvReturn);
            return true;
        }

        void Complete(const TActorContext&) override {
            // nothing
        }
    };

    // Regression test for KIKIMR-18605
    Y_UNIT_TEST(FollowerAttachOnTxQueueScanSnapshot) {
        TMyEnvBase env;
        TRowsModel rows;

        env->SetLogPriority(NKikimrServices::TABLET_EXECUTOR, NActors::NLog::PRI_DEBUG);

        // Start the tablet
        env.FireTablet(env.Edge, env.Tablet, [&env](const TActorId &tablet, TTabletStorageInfo *info) {
            return new TTestFlatTablet(env.Edge, tablet, info);
        });
        env.WaitForWakeUp();

        Cerr << "... initializing schema" << Endl;
        env.SendSync(rows.MakeScheme(new TCompactionPolicy()));
        Cerr << "... inserting rows" << Endl;
        env.SendSync(rows.MakeRows(10, 0, 10));

        Cerr << "... starting follower" << Endl;
        TBlockEvents<TEvTablet::TEvNewFollowerAttached> blockedAttach(env.Env);
        env.FireFollower(env.Edge, env.Tablet, [&env](const TActorId &tablet, TTabletStorageInfo *info) {
            return new TTestFlatTablet(env.Edge, tablet, info);
        }, /* followerId */ 1);
        env->WaitFor("follower attach", [&]{ return blockedAttach.size() >= 1; });

        TBlockEvents<TEvBlobStorage::TEvPut> blockedSnapshot(env.Env,
            [tablet = env.Tablet](const auto& ev) {
                auto* msg = ev->Get();
                if (msg->Id.TabletID() == tablet && msg->Id.Cookie() == /* SnapLz4 */ 0x7000) {
                    return true;
                }
                return false;
            });

        Cerr << "... spamming QueueScan transactions" << Endl;
        for (ui32 i = 0; i < 400; ++i) {
            env.SendSync(new NFake::TEvExecute{ new TTxQueueScan });
            if (!blockedSnapshot.empty()) {
                break;
            }
        }
        UNIT_ASSERT_C(!blockedSnapshot.empty(), "expected tablet to make a log snapshot after 400 scans");

        Cerr << "... unblocking attach" << Endl;
        blockedAttach.Stop().Unblock();

        Cerr << "... unblocking snapshot, expecting follower to activate" << Endl;
        blockedSnapshot.Stop().Unblock();
        env.WaitForWakeUp();

        // Bug 1: snapshot created in TTxQueueScan had an incremented serial, conflicting with the next change
        Cerr << "... inserting rows" << Endl;
        env.SendSync(rows.MakeRows(10, 0, 10));
        env->SimulateSleep(TDuration::MilliSeconds(1));

        Cerr << "... rebooting leader" << Endl;
        env.SendSync(new TEvents::TEvPoison, false, true);
        env.FireTablet(env.Edge, env.Tablet, [&env](const TActorId &tablet, TTabletStorageInfo *info) {
            return new TTestFlatTablet(env.Edge, tablet, info);
        });
        env.WaitForWakeUp();
    }

    Y_UNIT_TEST(FollowerAttachAfterLoan) {
        TMyEnvBase env;
        TRowsModel rows;

        env->SetLogPriority(NKikimrServices::TABLET_EXECUTOR, NActors::NLog::PRI_DEBUG);

        // Start the source tablet
        env.FireTablet(env.Edge, env.Tablet, [&env](const TActorId &tablet, TTabletStorageInfo *info) {
            return new TTestFlatTablet(env.Edge, tablet, info);
        });
        env.WaitForWakeUp();

        Cerr << "... initializing schema" << Endl;
        env.SendSync(rows.MakeScheme(new TCompactionPolicy()));
        Cerr << "... inserting rows" << Endl;
        env.SendSync(rows.MakeRows(10, 0, 10));
        Cerr << "... making snapshot" << Endl;
        env.SendSync(new NFake::TEvExecute{ new TTxMakeSnapshot });
        Cerr << "... waiting for snapshot to complete" << Endl;
        auto evSnapshot = env.GrabEdgeEvent<TEvTestFlatTablet::TEvSnapshotComplete>();
        Cerr << "...borrowing snapshot" << Endl;
        TString snapBody;
        env.SendSync(new NFake::TEvExecute{ new TTxBorrowSnapshot(snapBody, evSnapshot->Get()->SnapContext, env.Tablet + 1) });

        // Stop the source tablet
        Cerr << "... stopping the source tablet" << Endl;
        env.SendSync(new TEvents::TEvPoison, false, true);
        env.WaitForGone();

        // Starting the destination tablet
        Cerr << "... starting the destination tablet" << Endl;
        ++env.Tablet;
        env.FireTablet(env.Edge, env.Tablet, [&env](const TActorId &tablet, TTabletStorageInfo *info) {
            return new TTestFlatTablet(env.Edge, tablet, info);
        });
        env.WaitForWakeUp();

        Cerr << "... initializing schema" << Endl;
        env.SendSync(rows.MakeScheme(new TCompactionPolicy()));

        // Loan snapshot while metadata loading is blocked
        Cerr << "... loaning snapshot" << Endl;
        TBlockEvents<TEvBlobStorage::TEvGet> blockedMetadata(env.Env,
            [tablet = env.Tablet - 1](const auto& ev) {
                auto* msg = ev->Get();
                for (ui32 i = 0; i < msg->QuerySize; ++i) {
                    const auto& id = msg->Queries[i].Id;
                    Cerr << "get blob " << id << Endl;
                    if (id.TabletID() == tablet && (id.Cookie() >> 12) == /* Pack */ 3) {
                        return true;
                    }
                }
                return false;
            });
        env.SendSync(new NFake::TEvExecute{ new TTxLoanSnapshot(snapBody) });
        env->WaitFor("blocked metadata", [&]{ return blockedMetadata.size() >= 1; });

        Cerr << "... starting follower" << Endl;
        TBlockEvents<TEvTablet::TEvNewFollowerAttached> blockedAttach(env.Env);
        env.FireFollower(env.Edge, env.Tablet, [&env](const TActorId &tablet, TTabletStorageInfo *info) {
            return new TTestFlatTablet(env.Edge, tablet, info);
        }, /* followerId */ 1);
        env->WaitFor("follower attach", [&]{ return blockedAttach.size() >= 1; });

        TBlockEvents<TEvBlobStorage::TEvPut> blockedSnapshot(env.Env,
            [tablet = env.Tablet](const auto& ev) {
                auto* msg = ev->Get();
                if (msg->Id.TabletID() == tablet && msg->Id.Cookie() == /* SnapLz4 */ 0x7000) {
                    return true;
                }
                return false;
            });
        blockedAttach.Stop().Unblock();

        // Bug 2: part switch completion was missing follower snapshot condition
        Cerr << "... unblocking metadata" << Endl;
        blockedMetadata.Stop().Unblock();

        env->SimulateSleep(TDuration::MilliSeconds(1));
        UNIT_ASSERT_C(!blockedSnapshot.empty(), "expected tablet to make a log snapshot after part switch");
    }

    Y_UNIT_TEST(FollowerPromoteToLeaderWhileLoadingPages) {
        TMyEnvBase env;
        TRowsModel rows;

        env->SetLogPriority(NKikimrServices::TABLET_EXECUTOR, NActors::NLog::PRI_DEBUG);

        // Start the source tablet
        env.FireTablet(env.Edge, env.Tablet, [&env](const TActorId &tablet, TTabletStorageInfo *info) {
            return new TTestFlatTablet(env.Edge, tablet, info);
        });
        env.WaitForWakeUp();

        Cerr << "... initializing schema" << Endl;
        env.SendSync(rows.MakeScheme(new TCompactionPolicy()));

        Cerr << "... inserting rows" << Endl;
        env.SendSync(rows.MakeRows(10, 0, 10));

        Cerr << "...compacting table" << Endl;
        env.SendSync(new NFake::TEvCompact(TRowsModel::TableId));
        env.WaitFor<NFake::TEvCompacted>();

        Cerr << "... starting follower" << Endl;
        TActorId followerSysActor;
        auto followerBootObserver = env->AddObserver<TEvTablet::TEvFBoot>([&](auto& ev) {
            followerSysActor = ev->Sender;
            Cerr << "... observed TEvTablet::TEvFBoot" << Endl;
        });
        TBlockEvents<NSharedCache::TEvRequest> blockedFollowerRequests(env.Env);
        env.FireFollower(env.Edge, env.Tablet, [&env](const TActorId &tablet, TTabletStorageInfo *info) {
            return new TTestFlatTablet(env.Edge, tablet, info);
        }, /* followerId */ 1);
        env->WaitFor("follower shared cache requests", [&]{ return blockedFollowerRequests.size() > 0; });

        Cerr << "... stopping leader" << Endl;
        env.SendSync(new TEvents::TEvPoison, false, true);
        env.WaitForGone();

        blockedFollowerRequests.Stop();
        TBlockEvents<NSharedCache::TEvRequest> blockedLeaderRequests(env.Env);

        TActorId leaderSysActor;
        auto leaderBootObserver = env->AddObserver<TEvTablet::TEvBoot>([&](auto& ev) {
            leaderSysActor = ev->Sender;
            Cerr << "... observed TEvTablet::TEvBoot" << Endl;
        });
        Cerr << "... promoting follower" << Endl;
        {
            NFake::TStarter starter;
            auto* info = starter.MakeTabletInfo(env.Tablet, env.StorageGroupCount);
            auto* promote = new TEvTablet::TEvPromoteToLeader(0, info);
            env->Send(new IEventHandle(followerSysActor, followerSysActor, promote), 0, /* viaActorSystem */ true);
        }
        env->WaitFor("promoted shared cache requests", [&]{ return blockedLeaderRequests.size() > 0; });

        Cerr << "... unblocking promoted requests" << Endl;
        blockedLeaderRequests.Stop().Unblock();
        env->SimulateSleep(TDuration::MilliSeconds(10));

        // Simulate reordering replies by reordering requests
        Cerr << "... unblocking earlier requests" << Endl;
        blockedFollowerRequests.Unblock();
        env->SimulateSleep(TDuration::MilliSeconds(10));
    }

}

Y_UNIT_TEST_SUITE(TFlatTableExecutor_RejectProbability) {

    struct TTxMultiSchema : public ITransaction {
        TIntrusiveConstPtr<TCompactionPolicy> Policy;

        explicit TTxMultiSchema(const TIntrusiveConstPtr<TCompactionPolicy>& policy)
            : Policy(policy)
        { }

        bool Execute(TTransactionContext& txc, const TActorContext&) override {
            for (ui32 tableId = 201; tableId <= 208; ++tableId) {
                txc.DB.Alter()
                    .AddTable("test" + ToString(ui32(tableId)), tableId)
                    .AddColumn(tableId, "key", TRowsModel::ColumnKeyId, NScheme::TInt64::TypeId, false, false)
                    .AddColumn(tableId, "value", TRowsModel::ColumnValueId, NScheme::TString::TypeId, false, false)
                    .AddColumnToKey(tableId, TRowsModel::ColumnKeyId)
                    .SetCompactionPolicy(tableId, *Policy);
            }

            return true;
        }

        void Complete(const TActorContext& ctx) override {
            ctx.Send(ctx.SelfID, new NFake::TEvReturn);
        }
    };

    struct TTxWrite8MB : public ITransaction {
        static constexpr ui64 PayloadSize = 8 * 1024 * 1024;

        i64 Key;
        ui32 TableId;
        ui64* AllocatedSize;

        explicit TTxWrite8MB(i64 key, ui32 tableId = TRowsModel::TableId, ui64* allocatedSize = nullptr)
            : Key(key)
            , TableId(tableId)
            , AllocatedSize(allocatedSize)
        {}

        bool Execute(TTransactionContext& txc, const TActorContext&) override {
            const auto key = NScheme::TInt64::TInstance(Key);

            TString str(PayloadSize, 'x');
            const auto val = NScheme::TString::TInstance(str);
            NTable::TUpdateOp ops{ TRowsModel::ColumnValueId, NTable::ECellOp::Set, val };

            txc.DB.Update(TableId, NTable::ERowOp::Upsert, { key }, { ops });
            if (AllocatedSize) {
                *AllocatedSize = txc.DB.GetTableMemAllocatedSize(TableId);
            }
            return true;
        }

        void Complete(const TActorContext&) override {
            // nothing
        }
    };

    Y_UNIT_TEST(MaxedOutRejectProbability) {
        TMyEnvBase env;
        TRowsModel rows;

        //env->SetLogPriority(NKikimrServices::RESOURCE_BROKER, NActors::NLog::PRI_DEBUG);
        //env->SetLogPriority(NKikimrServices::TABLET_EXECUTOR, NActors::NLog::PRI_DEBUG);

        env.FireDummyTablet(ui32(NFake::TDummy::EFlg::Comp));

        TIntrusivePtr<TCompactionPolicy> policy = new TCompactionPolicy;

        env.SendSync(rows.MakeScheme(std::move(policy)));

        float rejectProbability;
        env.SendSync(new NFake::TEvCall{ [&](auto* executor, const auto& ctx) {
            // Write 64MB
            for (i64 key = 1; key <= 8; ++key) {
                executor->Execute(new TTxWrite8MB(key), ctx);
            }
            rejectProbability = executor->GetRejectProbability();
            ctx.Send(ctx.SelfID, new NFake::TEvReturn);
        } });

        UNIT_ASSERT_C(rejectProbability >= 1.0f, "unexpected reject probability: " << rejectProbability);
    }

    Y_UNIT_TEST(SomeRejectProbability) {
        TMyEnvBase env;
        TRowsModel rows;

        //env->SetLogPriority(NKikimrServices::RESOURCE_BROKER, NActors::NLog::PRI_DEBUG);
        //env->SetLogPriority(NKikimrServices::TABLET_EXECUTOR, NActors::NLog::PRI_DEBUG);

        env.FireDummyTablet(ui32(NFake::TDummy::EFlg::Comp));

        TIntrusivePtr<TCompactionPolicy> policy = new TCompactionPolicy;
        const ui64 lowWatermark = policy->InMemForceSizeToSnapshot * 2.5f;
        const ui64 highWatermark = policy->InMemForceSizeToSnapshot * 4.0f;

        env.SendSync(rows.MakeScheme(std::move(policy)));

        ui64 allocatedSize = 0;
        float rejectProbability;
        env.SendSync(new NFake::TEvCall{ [&](auto* executor, const auto& ctx) {
            for (i64 key = 1; allocatedSize <= lowWatermark; ++key) {
                UNIT_ASSERT_C(ui64(key) <= lowWatermark / TTxWrite8MB::PayloadSize + 1,
                    "Allocated size did not reach the low watermark: " << allocatedSize);
                executor->Execute(new TTxWrite8MB(key, TRowsModel::TableId, &allocatedSize), ctx);
            }
            rejectProbability = executor->GetRejectProbability();
            ctx.Send(ctx.SelfID, new NFake::TEvReturn);
        } });

        UNIT_ASSERT_C(allocatedSize > lowWatermark && allocatedSize < highWatermark,
            "Allocated size " << allocatedSize << " must be between " << lowWatermark << " and " << highWatermark);
        UNIT_ASSERT_C(rejectProbability > 0.0f && rejectProbability < 1.0f,
                "unexpected reject probability: " << rejectProbability);
    }

    Y_UNIT_TEST(ZeroRejectProbability) {
        TMyEnvBase env;
        TRowsModel rows;

        //env->SetLogPriority(NKikimrServices::RESOURCE_BROKER, NActors::NLog::PRI_DEBUG);
        //env->SetLogPriority(NKikimrServices::TABLET_EXECUTOR, NActors::NLog::PRI_DEBUG);

        env.FireDummyTablet(ui32(NFake::TDummy::EFlg::Comp));

        TIntrusivePtr<TCompactionPolicy> policy = new TCompactionPolicy;
        const ui64 lowWatermark = policy->InMemForceSizeToSnapshot * 2.5f;
        const ui64 targetSize = lowWatermark / 2;

        env.SendSync(rows.MakeScheme(std::move(policy)));

        ui64 allocatedSize = 0;
        float rejectProbability;
        env.SendSync(new NFake::TEvCall{ [&](auto* executor, const auto& ctx) {
            for (i64 key = 1; allocatedSize < targetSize; ++key) {
                UNIT_ASSERT_C(ui64(key) <= targetSize / TTxWrite8MB::PayloadSize + 1,
                    "Allocated size did not reach the target: " << allocatedSize);
                executor->Execute(new TTxWrite8MB(key, TRowsModel::TableId, &allocatedSize), ctx);
            }
            rejectProbability = executor->GetRejectProbability();
            ctx.Send(ctx.SelfID, new NFake::TEvReturn);
        } });

        UNIT_ASSERT_C(allocatedSize >= targetSize && allocatedSize < lowWatermark,
            "Allocated size " << allocatedSize << " must remain below the low watermark " << lowWatermark);
        UNIT_ASSERT_C(rejectProbability <= 0.0f,
                "unexpected reject probability: " << rejectProbability);
    }

    Y_UNIT_TEST(ZeroRejectProbabilityMultipleTables) {
        TMyEnvBase env;

        //env->SetLogPriority(NKikimrServices::RESOURCE_BROKER, NActors::NLog::PRI_DEBUG);
        //env->SetLogPriority(NKikimrServices::TABLET_EXECUTOR, NActors::NLog::PRI_DEBUG);

        env.FireDummyTablet(ui32(NFake::TDummy::EFlg::Comp));

        TIntrusivePtr<TCompactionPolicy> policy = new TCompactionPolicy;

        env.SendSync(new NFake::TEvExecute{ new TTxMultiSchema(policy) });

        float rejectProbability;
        env.SendSync(new NFake::TEvCall{ [&](auto* executor, const auto& ctx) {
            // Write 64MB, but to multiple tables
            for (i64 key = 1; key <= 8; ++key) {
                executor->Execute(new TTxWrite8MB(key, ui32(200 + key)), ctx);
            }
            rejectProbability = executor->GetRejectProbability();
            ctx.Send(ctx.SelfID, new NFake::TEvReturn);
        } });

        UNIT_ASSERT_C(rejectProbability <= 0.0f,
                "unexpected reject probability: " << rejectProbability);
    }

}

Y_UNIT_TEST_SUITE(TFlatTableExecutor_Cold) {

    struct TTxDummy : public ITransaction {
        bool Execute(TTransactionContext&, const TActorContext&) override {
            return true;
        }

        void Complete(const TActorContext& ctx) override {
            ctx.Send(ctx.SelfID, new NFake::TEvReturn);
        }
    };

    struct TTxMakeSnapshot : public ITransaction {
        bool Execute(TTransactionContext& txc, const TActorContext&) override {
            TIntrusivePtr<TTableSnapshotContext> snapContext =
                new TTestTableSnapshotContext({TRowsModel::TableId});
            txc.Env.MakeSnapshot(snapContext);
            return true;
        }

        void Complete(const TActorContext& ctx) override {
            ctx.Send(ctx.SelfID, new NFake::TEvReturn);
        }
    };

    struct TTxBorrowSnapshot : public ITransactionWithExecutor {
        TTxBorrowSnapshot(TString& snapBody, TIntrusivePtr<TTableSnapshotContext> snapContext, ui64 targetTabletId)
            : SnapBody(snapBody)
            , SnapContext(std::move(snapContext))
            , TargetTabletId(targetTabletId)
        { }

        bool Execute(TTransactionContext& txc, const TActorContext&) override {
            SnapBody = Executor->BorrowSnapshot(TRowsModel::TableId, *SnapContext, { }, { }, TargetTabletId);
            txc.Env.DropSnapshot(SnapContext);
            return true;
        }

        void Complete(const TActorContext& ctx) override {
            ctx.Send(ctx.SelfID, new NFake::TEvReturn);
        }

    private:
        TString& SnapBody;
        TIntrusivePtr<TTableSnapshotContext> SnapContext;
        const ui64 TargetTabletId;
    };

    struct TTxInitColdSchema : public ITransaction {
        TTxInitColdSchema(TIntrusiveConstPtr<TCompactionPolicy> policy)
            : Policy(std::move(policy))
        { }

        bool Execute(TTransactionContext &txc, const TActorContext &) override
        {
            if (txc.DB.GetScheme().GetTableInfo(TRowsModel::TableId))
                return true;

            txc.DB.Alter()
                .AddTable("test" + ToString(ui32(TRowsModel::TableId)), TRowsModel::TableId)
                .AddColumn(TRowsModel::TableId, "key", TRowsModel::ColumnKeyId, NScheme::TInt64::TypeId, false, false)
                .AddColumn(TRowsModel::TableId, "value", TRowsModel::ColumnValueId, NScheme::TString::TypeId, false, false)
                .AddColumnToKey(TRowsModel::TableId, TRowsModel::ColumnKeyId)
                .SetCompactionPolicy(TRowsModel::TableId, *Policy)
                .SetColdBorrow(TRowsModel::TableId, true);

            return true;
        }

        void Complete(const TActorContext &ctx) override
        {
            ctx.Send(ctx.SelfID, new NFake::TEvReturn);
        }

        TIntrusiveConstPtr<TCompactionPolicy> Policy;
    };

    struct TTxLoanSnapshot : public ITransaction {
        TTxLoanSnapshot(TString snapBody)
            : SnapBody(snapBody)
        { }

        bool Execute(TTransactionContext& txc, const TActorContext&) override {
            txc.Env.LoanTable(TRowsModel::TableId, SnapBody);
            return true;
        }

        void Complete(const TActorContext& ctx) override {
            ctx.Send(ctx.SelfID, new NFake::TEvReturn);
        }

    private:
        TString SnapBody;
    };

    struct TTxCheckOnlyColdParts : public ITransaction {
        bool Execute(TTransactionContext& txc, const TActorContext&) override {
            auto parts = txc.DB.GetTableParts(TRowsModel::TableId);
            auto coldParts = txc.DB.GetTableColdParts(TRowsModel::TableId);
            Y_ENSURE(parts.empty());
            Y_ENSURE(!coldParts.empty());
            return true;
        }

        void Complete(const TActorContext& ctx) override {
            ctx.Send(ctx.SelfID, new NFake::TEvReturn);
        }
    };

    struct TTxCheckNoColdParts : public ITransaction {
        bool Execute(TTransactionContext& txc, const TActorContext&) override {
            auto coldParts = txc.DB.GetTableColdParts(TRowsModel::TableId);
            Y_ENSURE(coldParts.empty());
            return true;
        }

        void Complete(const TActorContext& ctx) override {
            ctx.Send(ctx.SelfID, new NFake::TEvReturn);
        }
    };

    Y_UNIT_TEST(ColdBorrowScan) {
        TMyEnvBase env;
        TRowsModel rows;

        env->SetLogPriority(NKikimrServices::TABLET_EXECUTOR, NActors::NLog::PRI_DEBUG);

        // Start the first tablet
        env.FireTablet(env.Edge, env.Tablet, [&env](const TActorId &tablet, TTabletStorageInfo *info) {
            return new TTestFlatTablet(env.Edge, tablet, info);
        });
        env.WaitForWakeUp();

        // Init schema
        {
            TIntrusivePtr<TCompactionPolicy> policy = new TCompactionPolicy();
            env.SendSync(rows.MakeScheme(std::move(policy)));
        }

        // Insert 100 rows
        Cerr << "...inserting rows" << Endl;
        env.SendSync(rows.MakeRows(100, 0, 100));

        // Force a full compaction of a table
        Cerr << "...compacting" << Endl;
        env.SendSync(new NFake::TEvCompact(TRowsModel::TableId));
        Cerr << "...waiting until compacted" << Endl;
        env.WaitFor<NFake::TEvCompacted>();

        Cerr << "...making snapshot" << Endl;
        env.SendSync(new NFake::TEvExecute{ new TTxMakeSnapshot });
        Cerr << "...waiting for snapshot to complete" << Endl;
        auto evSnapshot = env.GrabEdgeEvent<TEvTestFlatTablet::TEvSnapshotComplete>();
        Cerr << "...borrowing snapshot" << Endl;
        TString snapBody;
        env.SendSync(new NFake::TEvExecute{ new TTxBorrowSnapshot(snapBody, evSnapshot->Get()->SnapContext, env.Tablet + 1) });

        // Stop the source tablet
        Cerr << "...stopping the source tablet" << Endl;
        env.SendSync(new TEvents::TEvPoison, false, true);
        env.WaitForGone();

        // Start the destination tablet
        Cerr << "...starting the destination tablet" << Endl;
        ++env.Tablet;
        env.FireTablet(env.Edge, env.Tablet, [&env](const TActorId &tablet, TTabletStorageInfo *info) {
            return new TTestFlatTablet(env.Edge, tablet, info);
        });
        env.WaitForWakeUp();

        // Init destination schema with a cold table flag enabled
        {
            TIntrusivePtr<TCompactionPolicy> policy = new TCompactionPolicy();
            env.SendSync(new NFake::TEvExecute{ new TTxInitColdSchema(std::move(policy)) });
        }

        // Loan the source table
        Cerr << "...loaning snapshot" << Endl;
        env.SendSync(new NFake::TEvExecute{ new TTxLoanSnapshot(snapBody) });

        Cerr << "...checking table only has cold parts" << Endl;
        env.SendSync(new NFake::TEvExecute{ new TTxCheckOnlyColdParts });

        // We must see all 100 rows
        Cerr << "...starting scan" << Endl;
        env.SendAsync(new TEvTestFlatTablet::TEvQueueScan(rows.Rows()));
        env.WaitFor<TEvTestFlatTablet::TEvScanFinished>();

        for (ui32 attempt = 1; attempt <= 3; ++attempt) {
            // Restart tablet, so cold tables are loaded at boot time
            // Also start it "reassigned" to test there is no history cutting (owner would fail)
            struct TTestStarter : NFake::TStarter {
                NFake::TStorageInfo* MakeTabletInfo(ui64 tablet, ui32 channels) noexcept override {
                    auto *info = TStarter::MakeTabletInfo(tablet, channels);
                    info->Channels[1].History.emplace_back(3, 1);
                    return info;
                }
            };
            TTestStarter starter;
            Cerr << "...restarting tablet, iteration " << attempt << Endl;
            env.SendSync(new TEvents::TEvPoison, false, true);
            env.WaitForGone();
            env.FireTablet(env.Edge, env.Tablet, [&env](const TActorId &tablet, TTabletStorageInfo *info) {
                return new TTestFlatTablet(env.Edge, tablet, info);
            }, 0, &starter);
            env.WaitForWakeUp();

            Cerr << "...checking table only has cold parts" << Endl;
            env.SendSync(new NFake::TEvExecute{ new TTxCheckOnlyColdParts }, /* retry */ true);

            // We must see all 100 rows
            Cerr << "...starting scan" << Endl;
            env.SendAsync(new TEvTestFlatTablet::TEvQueueScan(rows.Rows()));
            env.WaitFor<TEvTestFlatTablet::TEvScanFinished>();
        }

        // Erase 50 rows
        Cerr << "...erasing rows" << Endl;
        env.SendSync(rows.RowTo(51).MakeErase(50, 50));

        // We must see 50 rows
        Cerr << "...starting scan" << Endl;
        env.SendAsync(new TEvTestFlatTablet::TEvQueueScan(50));
        env.WaitFor<TEvTestFlatTablet::TEvScanFinished>();

        // Force a full compaction of a table
        Cerr << "...compacting" << Endl;
        env.SendSync(new NFake::TEvCompact(TRowsModel::TableId));
        Cerr << "...waiting until compacted" << Endl;
        env.WaitFor<NFake::TEvCompacted>();

        Cerr << "...checking table has no cold parts" << Endl;
        env.SendSync(new NFake::TEvExecute{ new TTxCheckNoColdParts });

        // We must still see 50 rows
        Cerr << "...starting scan" << Endl;
        env.SendAsync(new TEvTestFlatTablet::TEvQueueScan(50));
        env.WaitFor<TEvTestFlatTablet::TEvScanFinished>();

        Cerr << "...restarting tablet after compaction" << Endl;
        env.SendSync(new TEvents::TEvPoison, false, true);
        env.WaitForGone();
        env.FireTablet(env.Edge, env.Tablet, [&env](const TActorId &tablet, TTabletStorageInfo *info) {
            return new TTestFlatTablet(env.Edge, tablet, info);
        });
        env.WaitForWakeUp();

        Cerr << "...checking table has no cold parts" << Endl;
        env.SendSync(new NFake::TEvExecute{ new TTxCheckNoColdParts }, /* retry */ true);

        // We must still see 50 rows
        Cerr << "...starting scan" << Endl;
        env.SendAsync(new TEvTestFlatTablet::TEvQueueScan(50));
        env.WaitFor<TEvTestFlatTablet::TEvScanFinished>();
    }
}

Y_UNIT_TEST_SUITE(TFlatTableExecutor_LongTx) {

    enum : ui32  {
        TableId = 101,
        KeyColumnId = 1,
        ValueColumnId = 2,
        Value2ColumnId = 3,
    };

    struct TTxInitSchema : public ITransaction {
        TTxInitSchema(TIntrusiveConstPtr<TCompactionPolicy> policy = nullptr)
            : Policy(std::move(policy))
        { }

        bool Execute(TTransactionContext& txc, const TActorContext&) override {
            if (txc.DB.GetScheme().GetTableInfo(TableId))
                return true;

            txc.DB.Alter()
                .AddTable("test" + ToString(ui32(TableId)), TableId)
                .AddColumn(TableId, "key", KeyColumnId, NScheme::TInt64::TypeId, false, false)
                .AddColumn(TableId, "value", ValueColumnId, NScheme::TString::TypeId, false, false)
                .AddColumn(TableId, "value2", Value2ColumnId, NScheme::TString::TypeId, false, false)
                .AddColumnToKey(TableId, KeyColumnId);

            if (Policy) {
                txc.DB.Alter().SetCompactionPolicy(TableId, *Policy);
            }

            return true;
        }

        void Complete(const TActorContext& ctx) override {
            ctx.Send(ctx.SelfID, new NFake::TEvReturn);
        }

        const TIntrusiveConstPtr<TCompactionPolicy> Policy;
    };

    struct TTxWaitCompleted : public ITransaction {
        TTxWaitCompleted() = default;

        bool Execute(TTransactionContext&, const TActorContext&) override {
            return true;
        }

        void Complete(const TActorContext& ctx) override {
            ctx.Send(ctx.SelfID, new NFake::TEvReturn);
        }
    };

    struct TTxCommitLongTx : public ITransaction {
        ui64 TxId;
        TRowVersion RowVersion;

        explicit TTxCommitLongTx(ui64 txId, TRowVersion rowVersion = TRowVersion::Min())
            : TxId(txId)
            , RowVersion(rowVersion)
        { }

        bool Execute(TTransactionContext& txc, const TActorContext& ctx) override {
            txc.DB.CommitTx(TableId, TxId, RowVersion);
            ctx.Send(ctx.SelfID, new NFake::TEvReturn);
            return true;
        }

        void Complete(const TActorContext&) override {
            // nothing
        }
    };

    struct TTxHasTxData : public ITransaction {
        const ui64 TxId;
        bool& Result;

        explicit TTxHasTxData(ui64 txId, bool& result)
            : TxId(txId)
            , Result(result)
        {}

        bool Execute(TTransactionContext& txc, const TActorContext& ctx) override {
            Result = txc.DB.HasTxData(TableId, TxId);
            ctx.Send(ctx.SelfID, new NFake::TEvReturn);
            return true;
        }

        void Complete(const TActorContext&) override {
            // nothing
        }
    };

    template<ui32 ColumnId>
    struct TTxWriteRow : public ITransaction {
        i64 Key;
        TString Value;
        ui64 TxId;

        explicit TTxWriteRow(i64 key, TString value, ui64 txId = 0)
            : Key(key)
            , Value(std::move(value))
            , TxId(txId)
        { }

        bool Execute(TTransactionContext& txc, const TActorContext& ctx) override {
            const auto key = NScheme::TInt64::TInstance(Key);

            const auto val = NScheme::TString::TInstance(Value);
            NTable::TUpdateOp ops{ ColumnId, NTable::ECellOp::Set, val };

            if (TxId == 0) {
                txc.DB.Update(TableId, NTable::ERowOp::Upsert, { key }, { ops });
            } else {
                txc.DB.UpdateTx(TableId, NTable::ERowOp::Upsert, { key }, { ops }, TxId);
            }
            ctx.Send(ctx.SelfID, new NFake::TEvReturn);
            return true;
        }

        void Complete(const TActorContext&) override {
            // nothing
        }
    };

    struct TTxCheckRows : public ITransaction {
        TString& Data;

        TTxCheckRows(TString& data)
            : Data(data)
        { }

        bool Execute(TTransactionContext& txc, const TActorContext&) override {
            TStringBuilder builder;

            TVector<NTable::TTag> tags;
            tags.push_back(KeyColumnId);
            tags.push_back(ValueColumnId);
            tags.push_back(Value2ColumnId);

            NTable::EReady ready;
            auto it = txc.DB.IterateRange(TableId, { }, tags);

            while ((ready = it->Next(NTable::ENext::All)) != NTable::EReady::Gone) {
                if (ready == NTable::EReady::Page) {
                    return false;
                }

                const auto& row = it->Row();

                TString key;
                DbgPrintValue(key, row.Get(0), NScheme::TTypeInfo(NScheme::TUint64::TypeId));

                TString value;
                DbgPrintValue(value, row.Get(1), NScheme::TTypeInfo(NScheme::TString::TypeId));

                TString value2;
                DbgPrintValue(value2, row.Get(2), NScheme::TTypeInfo(NScheme::TString::TypeId));

                builder << "Key " << key << " = " << row.GetRowState()
                    << " value = " << NTable::ECellOp(row.GetCellOp(1)) << " " << value
                    << " value2 = " << NTable::ECellOp(row.GetCellOp(2)) << " " << value2 << Endl;
            }

            Data = builder;
            return true;
        }

        void Complete(const TActorContext& ctx) override {
            ctx.Send(ctx.SelfID, new NFake::TEvReturn);
        }
    };

    struct TTxCheckRowsReadTx : public ITransaction {
        TString& Data;
        const ui64 TxId;

        TTxCheckRowsReadTx(TString& data, ui64 txId)
            : Data(data)
            , TxId(txId)
        { }

        bool Execute(TTransactionContext& txc, const TActorContext&) override {
            TStringBuilder builder;

            TVector<NTable::TTag> tags;
            tags.push_back(KeyColumnId);
            tags.push_back(ValueColumnId);
            tags.push_back(Value2ColumnId);

            NTable::EReady ready;
            auto it = txc.DB.IterateRange(TableId, { }, tags,
                TRowVersion::Max(),
                MakeIntrusive<NTable::TSingleTransactionMap>(TxId, TRowVersion::Min()));

            while ((ready = it->Next(NTable::ENext::All)) != NTable::EReady::Gone) {
                if (ready == NTable::EReady::Page) {
                    return false;
                }

                const auto& row = it->Row();

                TString key;
                DbgPrintValue(key, row.Get(0), NScheme::TTypeInfo(NScheme::TUint64::TypeId));

                TString value;
                DbgPrintValue(value, row.Get(1), NScheme::TTypeInfo(NScheme::TString::TypeId));

                TString value2;
                DbgPrintValue(value2, row.Get(2), NScheme::TTypeInfo(NScheme::TString::TypeId));

                builder << "Key " << key << " = " << row.GetRowState()
                    << " value = " << NTable::ECellOp(row.GetCellOp(1)) << " " << value
                    << " value2 = " << NTable::ECellOp(row.GetCellOp(2)) << " " << value2 << Endl;
            }

            Data = builder;
            return true;
        }

        void Complete(const TActorContext& ctx) override {
            ctx.Send(ctx.SelfID, new NFake::TEvReturn);
        }
    };

    struct TTxCheckRowsUncommitted : public ITransaction {
        TString& Data;

        TTxCheckRowsUncommitted(TString& data)
            : Data(data)
        { }

        bool Execute(TTransactionContext& txc, const TActorContext&) override {
            TStringBuilder builder;

            TVector<NTable::TTag> tags;
            tags.push_back(KeyColumnId);
            tags.push_back(ValueColumnId);
            tags.push_back(Value2ColumnId);

            NTable::EReady ready;
            auto it = txc.DB.IterateRange(TableId, { }, tags);

            while ((ready = it->Next(NTable::ENext::Uncommitted)) != NTable::EReady::Gone) {
                if (ready == NTable::EReady::Page) {
                    return false;
                }

                for (;;) {
                    const auto& row = it->Row();

                    TString key;
                    DbgPrintValue(key, row.Get(0), NScheme::TTypeInfo(NScheme::TUint64::TypeId));

                    TString value;
                    DbgPrintValue(value, row.Get(1), NScheme::TTypeInfo(NScheme::TString::TypeId));

                    TString value2;
                    DbgPrintValue(value2, row.Get(2), NScheme::TTypeInfo(NScheme::TString::TypeId));

                    builder << "Key " << key << " = " << row.GetRowState()
                        << " value = " << NTable::ECellOp(row.GetCellOp(1)) << " " << value
                        << " value2 = " << NTable::ECellOp(row.GetCellOp(2)) << " " << value2;
                    if (it->IsUncommitted()) {
                        builder << " txId " << it->GetUncommittedTxId();
                    }
                    builder << Endl;

                    if (!it->IsUncommitted()) {
                        break;
                    }

                    ready = it->SkipUncommitted();
                    if (ready == NTable::EReady::Page) {
                        return false;
                    }
                    if (ready == NTable::EReady::Gone) {
                        break;
                    }
                }
            }

            Data = builder;
            return true;
        }

        void Complete(const TActorContext& ctx) override {
            ctx.Send(ctx.SelfID, new NFake::TEvReturn);
        }
    };

    struct TTxMakeSnapshot : public ITransaction {
        bool Execute(TTransactionContext& txc, const TActorContext&) override {
            TIntrusivePtr<TTableSnapshotContext> snapContext =
                new TTestTableSnapshotContext({TableId});
            txc.Env.MakeSnapshot(snapContext);
            return true;
        }

        void Complete(const TActorContext& ctx) override {
            ctx.Send(ctx.SelfID, new NFake::TEvReturn);
        }
    };

    struct TTxBorrowSnapshot : public ITransactionWithExecutor {
        TTxBorrowSnapshot(TString& snapBody, TIntrusivePtr<TTableSnapshotContext> snapContext, ui64 targetTabletId)
            : SnapBody(snapBody)
            , SnapContext(std::move(snapContext))
            , TargetTabletId(targetTabletId)
        { }

        bool Execute(TTransactionContext& txc, const TActorContext&) override {
            SnapBody = Executor->BorrowSnapshot(TableId, *SnapContext, { }, { }, TargetTabletId);
            txc.Env.DropSnapshot(SnapContext);
            return true;
        }

        void Complete(const TActorContext& ctx) override {
            ctx.Send(ctx.SelfID, new NFake::TEvReturn);
        }

    private:
        TString& SnapBody;
        TIntrusivePtr<TTableSnapshotContext> SnapContext;
        const ui64 TargetTabletId;
    };

    struct TTxLoanSnapshot : public ITransaction {
        TTxLoanSnapshot(TString snapBody)
            : SnapBody(snapBody)
        { }

        bool Execute(TTransactionContext& txc, const TActorContext&) override {
            txc.Env.LoanTable(TableId, SnapBody);
            return true;
        }

        void Complete(const TActorContext& ctx) override {
            ctx.Send(ctx.SelfID, new NFake::TEvReturn);
        }

    private:
        TString SnapBody;
    };

    Y_UNIT_TEST(MemTableLongTx) {
        TMyEnvBase env;

        //env->SetLogPriority(NKikimrServices::RESOURCE_BROKER, NActors::NLog::PRI_DEBUG);
        //env->SetLogPriority(NKikimrServices::TABLET_EXECUTOR, NActors::NLog::PRI_DEBUG);

        env.FireDummyTablet(ui32(NFake::TDummy::EFlg::Comp));

        env.SendSync(new NFake::TEvExecute{ new TTxInitSchema });
        env.SendSync(new NFake::TEvExecute{ new TTxWriteRow<ValueColumnId>(1, "foo") });
        env.SendSync(new NFake::TEvExecute{ new TTxWriteRow<Value2ColumnId>(2, "bar") });
        env.SendSync(new NFake::TEvExecute{ new TTxWriteRow<ValueColumnId>(3, "abc", 123) });
        env.SendSync(new NFake::TEvExecute{ new TTxWriteRow<Value2ColumnId>(1, "def", 123) });
        env.SendSync(new NFake::TEvExecute{ new TTxWriteRow<Value2ColumnId>(2, "ghi", 123) });

        {
            TString data;
            env.SendSync(new NFake::TEvExecute{ new TTxCheckRows(data) });
            UNIT_ASSERT_VALUES_EQUAL(data,
                "Key 1 = Upsert value = Set foo value2 = Empty NULL\n"
                "Key 2 = Upsert value = Empty NULL value2 = Set bar\n");
        }

        env.SendSync(new NFake::TEvExecute{ new TTxCommitLongTx(123) });

        {
            TString data;
            env.SendSync(new NFake::TEvExecute{ new TTxCheckRows(data) });
            UNIT_ASSERT_VALUES_EQUAL(data,
                "Key 1 = Upsert value = Set foo value2 = Set def\n"
                "Key 2 = Upsert value = Empty NULL value2 = Set ghi\n"
                "Key 3 = Upsert value = Set abc value2 = Empty NULL\n");
        }
    }

    Y_UNIT_TEST(CompactUncommittedLongTx) {
        TMyEnvBase env;

        //env->SetLogPriority(NKikimrServices::RESOURCE_BROKER, NActors::NLog::PRI_DEBUG);
        env->SetLogPriority(NKikimrServices::TABLET_EXECUTOR, NActors::NLog::PRI_DEBUG);
        env->SetLogPriority(NKikimrServices::OPS_COMPACT, NActors::NLog::PRI_DEBUG);

        env.FireDummyTablet(ui32(NFake::TDummy::EFlg::Comp));

        env.SendSync(new NFake::TEvExecute{ new TTxInitSchema });
        env.SendSync(new NFake::TEvExecute{ new TTxWriteRow<ValueColumnId>(1, "foo") });
        env.SendSync(new NFake::TEvExecute{ new TTxWriteRow<Value2ColumnId>(2, "bar") });
        env.SendSync(new NFake::TEvExecute{ new TTxWriteRow<ValueColumnId>(3, "abc", 123) });
        env.SendSync(new NFake::TEvExecute{ new TTxWriteRow<Value2ColumnId>(1, "def", 123) });
        env.SendSync(new NFake::TEvExecute{ new TTxWriteRow<Value2ColumnId>(2, "ghi", 123) });

        // Force a full compaction of a table
        Cerr << "...compacting" << Endl;
        env.SendSync(new NFake::TEvCompact(TableId));
        Cerr << "...waiting until compacted" << Endl;
        env.WaitFor<NFake::TEvCompacted>();

        {
            TString data;
            env.SendSync(new NFake::TEvExecute{ new TTxCheckRows(data) });
            UNIT_ASSERT_VALUES_EQUAL(data,
                "Key 1 = Upsert value = Set foo value2 = Empty NULL\n"
                "Key 2 = Upsert value = Empty NULL value2 = Set bar\n");
        }

        env.SendSync(new NFake::TEvExecute{ new TTxCommitLongTx(123) });

        {
            TString data;
            env.SendSync(new NFake::TEvExecute{ new TTxCheckRows(data) });
            UNIT_ASSERT_VALUES_EQUAL(data,
                "Key 1 = Upsert value = Set foo value2 = Set def\n"
                "Key 2 = Upsert value = Empty NULL value2 = Set ghi\n"
                "Key 3 = Upsert value = Set abc value2 = Empty NULL\n");
        }

        // Force a full compaction of a table
        Cerr << "...compacting" << Endl;
        env.SendSync(new NFake::TEvCompact(TableId));
        Cerr << "...waiting until compacted" << Endl;
        env.WaitFor<NFake::TEvCompacted>();

        {
            TString data;
            env.SendSync(new NFake::TEvExecute{ new TTxCheckRows(data) });
            UNIT_ASSERT_VALUES_EQUAL(data,
                "Key 1 = Upsert value = Set foo value2 = Set def\n"
                "Key 2 = Upsert value = Empty NULL value2 = Set ghi\n"
                "Key 3 = Upsert value = Set abc value2 = Empty NULL\n");
        }
    }

    Y_UNIT_TEST(CompactCommittedLongTx) {
        TMyEnvBase env;

        //env->SetLogPriority(NKikimrServices::RESOURCE_BROKER, NActors::NLog::PRI_DEBUG);
        env->SetLogPriority(NKikimrServices::TABLET_EXECUTOR, NActors::NLog::PRI_DEBUG);
        env->SetLogPriority(NKikimrServices::OPS_COMPACT, NActors::NLog::PRI_DEBUG);

        env.FireDummyTablet(ui32(NFake::TDummy::EFlg::Comp));

        env.SendSync(new NFake::TEvExecute{ new TTxInitSchema });
        env.SendSync(new NFake::TEvExecute{ new TTxWriteRow<ValueColumnId>(1, "foo") });
        env.SendSync(new NFake::TEvExecute{ new TTxWriteRow<Value2ColumnId>(2, "bar") });
        env.SendSync(new NFake::TEvExecute{ new TTxWriteRow<ValueColumnId>(3, "abc", 123) });
        env.SendSync(new NFake::TEvExecute{ new TTxWriteRow<Value2ColumnId>(1, "def", 123) });
        env.SendSync(new NFake::TEvExecute{ new TTxWriteRow<Value2ColumnId>(2, "ghi", 123) });
        env.SendSync(new NFake::TEvExecute{ new TTxCommitLongTx(123) });

        {
            TString data;
            env.SendSync(new NFake::TEvExecute{ new TTxCheckRows(data) });
            UNIT_ASSERT_VALUES_EQUAL(data,
                "Key 1 = Upsert value = Set foo value2 = Set def\n"
                "Key 2 = Upsert value = Empty NULL value2 = Set ghi\n"
                "Key 3 = Upsert value = Set abc value2 = Empty NULL\n");
        }

        // Force a full compaction of a table
        Cerr << "...compacting" << Endl;
        env.SendSync(new NFake::TEvCompact(TableId));
        Cerr << "...waiting until compacted" << Endl;
        env.WaitFor<NFake::TEvCompacted>();

        {
            TString data;
            env.SendSync(new NFake::TEvExecute{ new TTxCheckRows(data) });
            UNIT_ASSERT_VALUES_EQUAL(data,
                "Key 1 = Upsert value = Set foo value2 = Set def\n"
                "Key 2 = Upsert value = Empty NULL value2 = Set ghi\n"
                "Key 3 = Upsert value = Set abc value2 = Empty NULL\n");
        }
    }

    Y_UNIT_TEST(CompactedLongTxRestart) {
        TMyEnvBase env;

        //env->SetLogPriority(NKikimrServices::RESOURCE_BROKER, NActors::NLog::PRI_DEBUG);
        env->SetLogPriority(NKikimrServices::TABLET_EXECUTOR, NActors::NLog::PRI_DEBUG);
        env->SetLogPriority(NKikimrServices::OPS_COMPACT, NActors::NLog::PRI_DEBUG);

        env.FireTablet(env.Edge, env.Tablet, [&env](const TActorId &tablet, TTabletStorageInfo *info) {
            return new TTestFlatTablet(env.Edge, tablet, info);
        });
        env.WaitForWakeUp();

        env.SendSync(new NFake::TEvExecute{ new TTxInitSchema });
        env.SendSync(new NFake::TEvExecute{ new TTxWriteRow<ValueColumnId>(1, "foo") });
        env.SendSync(new NFake::TEvExecute{ new TTxWriteRow<Value2ColumnId>(2, "bar") });
        env.SendSync(new NFake::TEvExecute{ new TTxWriteRow<ValueColumnId>(3, "abc", 123) });
        env.SendSync(new NFake::TEvExecute{ new TTxWriteRow<Value2ColumnId>(1, "def", 123) });
        env.SendSync(new NFake::TEvExecute{ new TTxWriteRow<Value2ColumnId>(2, "ghi", 123) });

        // Force a mem table compaction
        Cerr << "...compacting" << Endl;
        env.SendSync(new NFake::TEvCompact(TableId, true));
        Cerr << "...waiting until compacted" << Endl;
        env.WaitFor<NFake::TEvCompacted>();

        {
            TString data;
            env.SendSync(new NFake::TEvExecute{ new TTxCheckRows(data) });
            UNIT_ASSERT_VALUES_EQUAL(data,
                "Key 1 = Upsert value = Set foo value2 = Empty NULL\n"
                "Key 2 = Upsert value = Empty NULL value2 = Set bar\n");
        }

        env.SendSync(new NFake::TEvExecute{ new TTxCommitLongTx(123) });

        {
            TString data;
            env.SendSync(new NFake::TEvExecute{ new TTxCheckRows(data) });
            UNIT_ASSERT_VALUES_EQUAL(data,
                "Key 1 = Upsert value = Set foo value2 = Set def\n"
                "Key 2 = Upsert value = Empty NULL value2 = Set ghi\n"
                "Key 3 = Upsert value = Set abc value2 = Empty NULL\n");
        }

        // Force a mem table compaction
        Cerr << "...compacting" << Endl;
        env.SendSync(new NFake::TEvCompact(TableId, true));
        Cerr << "...waiting until compacted" << Endl;
        env.WaitFor<NFake::TEvCompacted>();

        {
            TString data;
            env.SendSync(new NFake::TEvExecute{ new TTxCheckRows(data) });
            UNIT_ASSERT_VALUES_EQUAL(data,
                "Key 1 = Upsert value = Set foo value2 = Set def\n"
                "Key 2 = Upsert value = Empty NULL value2 = Set ghi\n"
                "Key 3 = Upsert value = Set abc value2 = Empty NULL\n");
        }

        Cerr << "...restarting tablet after compaction" << Endl;
        env.SendSync(new TEvents::TEvPoison, false, true);
        env.WaitForGone();
        env.FireTablet(env.Edge, env.Tablet, [&env](const TActorId &tablet, TTabletStorageInfo *info) {
            return new TTestFlatTablet(env.Edge, tablet, info);
        });
        env.WaitForWakeUp();

        {
            TString data;
            env.SendSync(new NFake::TEvExecute{ new TTxCheckRows(data) }, /* retry */ true);
            UNIT_ASSERT_VALUES_EQUAL(data,
                "Key 1 = Upsert value = Set foo value2 = Set def\n"
                "Key 2 = Upsert value = Empty NULL value2 = Set ghi\n"
                "Key 3 = Upsert value = Set abc value2 = Empty NULL\n");
        }
    }

    Y_UNIT_TEST(CompactMultipleChanges) {
        TMyEnvBase env;

        //env->SetLogPriority(NKikimrServices::RESOURCE_BROKER, NActors::NLog::PRI_DEBUG);
        env->SetLogPriority(NKikimrServices::TABLET_EXECUTOR, NActors::NLog::PRI_DEBUG);
        env->SetLogPriority(NKikimrServices::OPS_COMPACT, NActors::NLog::PRI_DEBUG);

        env.FireTablet(env.Edge, env.Tablet, [&env](const TActorId &tablet, TTabletStorageInfo *info) {
            return new TTestFlatTablet(env.Edge, tablet, info);
        });
        env.WaitForWakeUp();

        env.SendSync(new NFake::TEvExecute{ new TTxInitSchema });
        env.SendSync(new NFake::TEvExecute{ new TTxWriteRow<ValueColumnId>(1, "foo") });
        env.SendSync(new NFake::TEvExecute{ new TTxWriteRow<Value2ColumnId>(2, "bar") });
        env.SendSync(new NFake::TEvExecute{ new TTxWriteRow<ValueColumnId>(3, "abc", 123) });
        env.SendSync(new NFake::TEvExecute{ new TTxWriteRow<Value2ColumnId>(1, "def", 123) });
        env.SendSync(new NFake::TEvExecute{ new TTxWriteRow<ValueColumnId>(2, "ghi", 123) });
        env.SendSync(new NFake::TEvExecute{ new TTxWriteRow<ValueColumnId>(1, "xyz", 234) });
        env.SendSync(new NFake::TEvExecute{ new TTxWriteRow<ValueColumnId>(1, "jkl", 123) });
        env.SendSync(new NFake::TEvExecute{ new TTxWriteRow<Value2ColumnId>(2, "mno", 123) });

        {
            TString data;
            env.SendSync(new NFake::TEvExecute{ new TTxCheckRowsUncommitted(data) });
            UNIT_ASSERT_VALUES_EQUAL(data,
                "Key 1 = Upsert value = Set jkl value2 = Empty NULL txId 123\n"
                "Key 1 = Upsert value = Set xyz value2 = Empty NULL txId 234\n"
                "Key 1 = Upsert value = Empty NULL value2 = Set def txId 123\n"
                "Key 1 = Upsert value = Set foo value2 = Empty NULL\n"
                "Key 2 = Upsert value = Empty NULL value2 = Set mno txId 123\n"
                "Key 2 = Upsert value = Set ghi value2 = Empty NULL txId 123\n"
                "Key 2 = Upsert value = Empty NULL value2 = Set bar\n"
                "Key 3 = Upsert value = Set abc value2 = Empty NULL txId 123\n");
        }

        // Force a mem table compaction
        Cerr << "...compacting" << Endl;
        env.SendSync(new NFake::TEvCompact(TableId, true));
        Cerr << "...waiting until compacted" << Endl;
        env.WaitFor<NFake::TEvCompacted>();

        {
            TString data;
            env.SendSync(new NFake::TEvExecute{ new TTxCheckRowsUncommitted(data) });
            UNIT_ASSERT_VALUES_EQUAL(data,
                "Key 1 = Upsert value = Set jkl value2 = Set def txId 123\n"
                "Key 1 = Upsert value = Set xyz value2 = Empty NULL txId 234\n"
                "Key 1 = Upsert value = Set foo value2 = Empty NULL\n"
                "Key 2 = Upsert value = Set ghi value2 = Set mno txId 123\n"
                "Key 2 = Upsert value = Empty NULL value2 = Set bar\n"
                "Key 3 = Upsert value = Set abc value2 = Empty NULL txId 123\n");
        }
    }

    Y_UNIT_TEST(LongTxBorrow) {
        TMyEnvBase env;

        //env->SetLogPriority(NKikimrServices::RESOURCE_BROKER, NActors::NLog::PRI_DEBUG);
        env->SetLogPriority(NKikimrServices::TABLET_EXECUTOR, NActors::NLog::PRI_DEBUG);
        env->SetLogPriority(NKikimrServices::OPS_COMPACT, NActors::NLog::PRI_DEBUG);

        env.FireTablet(env.Edge, env.Tablet, [&env](const TActorId &tablet, TTabletStorageInfo *info) {
            return new TTestFlatTablet(env.Edge, tablet, info);
        });
        env.WaitForWakeUp();

        env.SendSync(new NFake::TEvExecute{ new TTxInitSchema });
        env.SendSync(new NFake::TEvExecute{ new TTxWriteRow<ValueColumnId>(1, "foo") });
        env.SendSync(new NFake::TEvExecute{ new TTxWriteRow<Value2ColumnId>(2, "bar") });
        env.SendSync(new NFake::TEvExecute{ new TTxWriteRow<ValueColumnId>(3, "abc", 123) });
        env.SendSync(new NFake::TEvExecute{ new TTxWriteRow<Value2ColumnId>(1, "def", 123) });
        env.SendSync(new NFake::TEvExecute{ new TTxWriteRow<Value2ColumnId>(2, "ghi", 234) });

        // Force a mem table compaction
        Cerr << "...compacting" << Endl;
        env.SendSync(new NFake::TEvCompact(TableId, true));
        Cerr << "...waiting until compacted" << Endl;
        env.WaitFor<NFake::TEvCompacted>();

        {
            TString data;
            env.SendSync(new NFake::TEvExecute{ new TTxCheckRows(data) });
            UNIT_ASSERT_VALUES_EQUAL(data,
                "Key 1 = Upsert value = Set foo value2 = Empty NULL\n"
                "Key 2 = Upsert value = Empty NULL value2 = Set bar\n");
        }

        env.SendSync(new NFake::TEvExecute{ new TTxCommitLongTx(123) });

        {
            TString data;
            env.SendSync(new NFake::TEvExecute{ new TTxCheckRows(data) });
            UNIT_ASSERT_VALUES_EQUAL(data,
                "Key 1 = Upsert value = Set foo value2 = Set def\n"
                "Key 2 = Upsert value = Empty NULL value2 = Set bar\n"
                "Key 3 = Upsert value = Set abc value2 = Empty NULL\n");
        }

        Cerr << "...making snapshot with concurrent commit" << Endl;
        {
            TVector<THolder<NTabletFlatExecutor::ITransaction>> txs;
            txs.emplace_back(new TTxMakeSnapshot);
            txs.emplace_back(new TTxCommitLongTx(234));
            env.SendAsync(new NFake::TEvExecute{ std::move(txs) });
        }
        env.WaitForWakeUp(2);
        Cerr << "...waiting for snapshot to complete" << Endl;
        auto evSnapshot = env.GrabEdgeEvent<TEvTestFlatTablet::TEvSnapshotComplete>();
        Cerr << "...borrowing snapshot" << Endl;
        TString snapBody;
        env.SendSync(new NFake::TEvExecute{ new TTxBorrowSnapshot(snapBody, evSnapshot->Get()->SnapContext, env.Tablet + 1) });

        {
            TString data;
            env.SendSync(new NFake::TEvExecute{ new TTxCheckRows(data) });
            UNIT_ASSERT_VALUES_EQUAL(data,
                "Key 1 = Upsert value = Set foo value2 = Set def\n"
                "Key 2 = Upsert value = Empty NULL value2 = Set ghi\n"
                "Key 3 = Upsert value = Set abc value2 = Empty NULL\n");
        }

        // Stop the source tablet
        Cerr << "...stopping the source tablet" << Endl;
        env.SendSync(new TEvents::TEvPoison, false, true);
        env.WaitForGone();

        // Start the destination tablet
        Cerr << "...starting the destination tablet" << Endl;
        ++env.Tablet;
        env.FireTablet(env.Edge, env.Tablet, [&env](const TActorId &tablet, TTabletStorageInfo *info) {
            return new TTestFlatTablet(env.Edge, tablet, info);
        });
        env.WaitForWakeUp();

        Cerr << "...initializing destination schema" << Endl;
        env.SendSync(new NFake::TEvExecute{ new TTxInitSchema });

        // Loan the source table
        Cerr << "...loaning snapshot" << Endl;
        env.SendSync(new NFake::TEvExecute{ new TTxLoanSnapshot(snapBody) });

        {
            TString data;
            env.SendSync(new NFake::TEvExecute{ new TTxCheckRows(data) });
            UNIT_ASSERT_VALUES_EQUAL(data,
                "Key 1 = Upsert value = Set foo value2 = Set def\n"
                "Key 2 = Upsert value = Empty NULL value2 = Set bar\n"
                "Key 3 = Upsert value = Set abc value2 = Empty NULL\n");
        }

        env.SendSync(new NFake::TEvExecute{ new TTxCommitLongTx(234) });

        {
            TString data;
            env.SendSync(new NFake::TEvExecute{ new TTxCheckRows(data) });
            UNIT_ASSERT_VALUES_EQUAL(data,
                "Key 1 = Upsert value = Set foo value2 = Set def\n"
                "Key 2 = Upsert value = Empty NULL value2 = Set ghi\n"
                "Key 3 = Upsert value = Set abc value2 = Empty NULL\n");
        }

        Cerr << "...restarting destination tablet" << Endl;
        env.SendSync(new TEvents::TEvPoison, false, true);
        env.WaitForGone();
        env.FireTablet(env.Edge, env.Tablet, [&env](const TActorId &tablet, TTabletStorageInfo *info) {
            return new TTestFlatTablet(env.Edge, tablet, info);
        });
        env.WaitForWakeUp();

        {
            TString data;
            env.SendSync(new NFake::TEvExecute{ new TTxCheckRows(data) }, /* retry */ true);
            UNIT_ASSERT_VALUES_EQUAL(data,
                "Key 1 = Upsert value = Set foo value2 = Set def\n"
                "Key 2 = Upsert value = Empty NULL value2 = Set ghi\n"
                "Key 3 = Upsert value = Set abc value2 = Empty NULL\n");
        }

        Cerr << "...restarting source tablet" << Endl;
        env.SendSync(new TEvents::TEvPoison, false, true);
        env.WaitForGone();
        --env.Tablet;
        env.FireTablet(env.Edge, env.Tablet, [&env](const TActorId &tablet, TTabletStorageInfo *info) {
            return new TTestFlatTablet(env.Edge, tablet, info);
        });
        env.WaitForWakeUp();

        {
            TString data;
            env.SendSync(new NFake::TEvExecute{ new TTxCheckRows(data) }, /* retry */ true);
            UNIT_ASSERT_VALUES_EQUAL(data,
                "Key 1 = Upsert value = Set foo value2 = Set def\n"
                "Key 2 = Upsert value = Empty NULL value2 = Set ghi\n"
                "Key 3 = Upsert value = Set abc value2 = Empty NULL\n");
        }
    }

    Y_UNIT_TEST(MemTableLongTxRead) {
        TMyEnvBase env;

        //env->SetLogPriority(NKikimrServices::RESOURCE_BROKER, NActors::NLog::PRI_DEBUG);
        //env->SetLogPriority(NKikimrServices::TABLET_EXECUTOR, NActors::NLog::PRI_DEBUG);

        env.FireDummyTablet(ui32(NFake::TDummy::EFlg::Comp));

        env.SendSync(new NFake::TEvExecute{ new TTxInitSchema });
        env.SendSync(new NFake::TEvExecute{ new TTxWriteRow<ValueColumnId>(1, "foo") });
        env.SendSync(new NFake::TEvExecute{ new TTxWriteRow<Value2ColumnId>(2, "bar") });
        env.SendSync(new NFake::TEvExecute{ new TTxWriteRow<ValueColumnId>(3, "abc", 123) });
        env.SendSync(new NFake::TEvExecute{ new TTxWriteRow<Value2ColumnId>(1, "def", 123) });
        env.SendSync(new NFake::TEvExecute{ new TTxWriteRow<Value2ColumnId>(2, "ghi", 123) });

        // We should see our own uncommitted changes
        {
            TString data;
            env.SendSync(new NFake::TEvExecute{ new TTxCheckRowsReadTx(data, 123) });
            UNIT_ASSERT_VALUES_EQUAL(data,
                "Key 1 = Upsert value = Set foo value2 = Set def\n"
                "Key 2 = Upsert value = Empty NULL value2 = Set ghi\n"
                "Key 3 = Upsert value = Set abc value2 = Empty NULL\n");
        }

        // Others shouldn't see these changes yet
        {
            TString data;
            env.SendSync(new NFake::TEvExecute{ new TTxCheckRows(data) });
            UNIT_ASSERT_VALUES_EQUAL(data,
                "Key 1 = Upsert value = Set foo value2 = Empty NULL\n"
                "Key 2 = Upsert value = Empty NULL value2 = Set bar\n");
        }

        env.SendSync(new NFake::TEvExecute{ new TTxCommitLongTx(123) });

        // Once committed everyone will see these changes
        {
            TString data;
            env.SendSync(new NFake::TEvExecute{ new TTxCheckRows(data) });
            UNIT_ASSERT_VALUES_EQUAL(data,
                "Key 1 = Upsert value = Set foo value2 = Set def\n"
                "Key 2 = Upsert value = Empty NULL value2 = Set ghi\n"
                "Key 3 = Upsert value = Set abc value2 = Empty NULL\n");
        }
    }

    Y_UNIT_TEST(CompactedTxIdReuse) {
        TMyEnvBase env;

        env->SetLogPriority(NKikimrServices::RESOURCE_BROKER, NActors::NLog::PRI_DEBUG);
        env->SetLogPriority(NKikimrServices::TABLET_EXECUTOR, NActors::NLog::PRI_DEBUG);

        env.FireTablet(env.Edge, env.Tablet, [&env](const TActorId &tablet, TTabletStorageInfo *info) {
            return new TTestFlatTablet(env.Edge, tablet, info);
        });
        env.WaitForWakeUp();

        env.SendSync(new NFake::TEvExecute{ new TTxInitSchema });
        env.SendSync(new NFake::TEvExecute{ new TTxWriteRow<ValueColumnId>(1, "foo", 123) });
        env.SendSync(new NFake::TEvExecute{ new TTxCommitLongTx(123) });
        env.SendSync(new NFake::TEvExecute{ new TTxWaitCompleted() });

        bool hasTxData = false;
        env.SendSync(new NFake::TEvExecute{ new TTxHasTxData(123, hasTxData) });
        UNIT_ASSERT_C(hasTxData, "Expected HasTxData = true before compaction");

        // Compact until executor tells us txId no longer has any data
        for (int i = 0; i < 2 && hasTxData; ++i) {
            // Force a mem table compaction
            Cerr << "...compacting" << Endl;
            env.SendSync(new NFake::TEvCompact(TableId, true));
            Cerr << "...waiting until compacted" << Endl;
            env.WaitFor<NFake::TEvCompacted>();
            env.SendSync(new NFake::TEvExecute{ new TTxHasTxData(123, hasTxData) });
            Cerr << "...hasTxData = " << hasTxData << Endl;
        }
        UNIT_ASSERT_C(!hasTxData, "Expected HasTxData = false after multiple compactions");

        // Add an additional row
        env.SendSync(new NFake::TEvExecute{ new TTxWriteRow<ValueColumnId>(2, "bar", 123) });
        env.SendSync(new NFake::TEvExecute{ new TTxWaitCompleted() });

        // We must not see the uncommitted row
        {
            TString data;
            env.SendSync(new NFake::TEvExecute{ new TTxCheckRows(data) });
            UNIT_ASSERT_VALUES_EQUAL(data,
                "Key 1 = Upsert value = Set foo value2 = Empty NULL\n");
        }

        Cerr << "...restarting tablet" << Endl;
        env.SendSync(new TEvents::TEvPoison, false, true);
        env.WaitForGone();
        env.FireTablet(env.Edge, env.Tablet, [&env](const TActorId &tablet, TTabletStorageInfo *info) {
            return new TTestFlatTablet(env.Edge, tablet, info);
        });
        env.WaitForWakeUp();

        // We shouldn't see uncommitted row after a reboot as well
        {
            Cerr << "... checking rows" << Endl;
            TString data;
            env.SendSync(new NFake::TEvExecute{ new TTxCheckRows(data) }, /* retry */ true);
            UNIT_ASSERT_VALUES_EQUAL(data,
                "Key 1 = Upsert value = Set foo value2 = Empty NULL\n");
        }
    }

    Y_UNIT_TEST(MergeSkewedCommitted) {
        TMyEnvBase env;

        //env->SetLogPriority(NKikimrServices::RESOURCE_BROKER, NActors::NLog::PRI_DEBUG);
        env->SetLogPriority(NKikimrServices::TABLET_EXECUTOR, NActors::NLog::PRI_DEBUG);
        env->SetLogPriority(NKikimrServices::OPS_COMPACT, NActors::NLog::PRI_DEBUG);

        Cerr << "... starting the first tablet" << Endl;
        env.FireTablet(env.Edge, env.Tablet, [&env](const TActorId &tablet, TTabletStorageInfo *info) {
            return new TTestFlatTablet(env.Edge, tablet, info);
        });
        env.WaitForWakeUp();

        env.SendSync(new NFake::TEvExecute{ new TTxInitSchema });
        env.SendSync(new NFake::TEvExecute{ new TTxWriteRow<ValueColumnId>(1, "abc", 123) });
        env.SendSync(new NFake::TEvExecute{ new TTxWriteRow<Value2ColumnId>(1, "def", 123) });
        env.SendSync(new NFake::TEvExecute{ new TTxCommitLongTx(123) });

        {
            TString data;
            env.SendSync(new NFake::TEvExecute{ new TTxCheckRows(data) });
            UNIT_ASSERT_VALUES_EQUAL(data,
                "Key 1 = Upsert value = Set abc value2 = Set def\n");
        }

        Cerr << "... making a snapshot" << Endl;
        env.SendSync(new NFake::TEvExecute{ new TTxMakeSnapshot });
        Cerr << "... waiting for snapshot to complete" << Endl;
        auto evSnapshot1 = env.GrabEdgeEvent<TEvTestFlatTablet::TEvSnapshotComplete>();
        Cerr << "... borrowing snapshot" << Endl;
        TString snapBody1;
        env.SendSync(new NFake::TEvExecute{ new TTxBorrowSnapshot(snapBody1, evSnapshot1->Get()->SnapContext, env.Tablet + 2) });

        // Stop the first tablet
        Cerr << "... stopping the first tablet" << Endl;
        env.SendSync(new TEvents::TEvPoison, false, true);
        env.WaitForGone();

        // Start the second tablet
        ++env.Tablet;
        Cerr << "... starting the second tablet" << Endl;
        env.FireTablet(env.Edge, env.Tablet, [&env](const TActorId &tablet, TTabletStorageInfo *info) {
            return new TTestFlatTablet(env.Edge, tablet, info);
        });
        env.WaitForWakeUp();

        env.SendSync(new NFake::TEvExecute{ new TTxInitSchema });
        env.SendSync(new NFake::TEvExecute{ new TTxWriteRow<ValueColumnId>(11, "ghi", 123) });
        env.SendSync(new NFake::TEvExecute{ new TTxWriteRow<Value2ColumnId>(11, "jkl", 123) });

        // Force a mem table compaction
        Cerr << "... compacting" << Endl;
        env.SendSync(new NFake::TEvCompact(TableId, true));
        Cerr << "... waiting until compacted" << Endl;
        env.WaitFor<NFake::TEvCompacted>();

        env.SendSync(new NFake::TEvExecute{ new TTxCommitLongTx(123) });

        {
            TString data;
            env.SendSync(new NFake::TEvExecute{ new TTxCheckRows(data) });
            UNIT_ASSERT_VALUES_EQUAL(data,
                "Key 11 = Upsert value = Set ghi value2 = Set jkl\n");
        }

        Cerr << "... making a snapshot" << Endl;
        env.SendSync(new NFake::TEvExecute{ new TTxMakeSnapshot });
        Cerr << "... waiting for snapshot to complete" << Endl;
        auto evSnapshot2 = env.GrabEdgeEvent<TEvTestFlatTablet::TEvSnapshotComplete>();
        Cerr << "... borrowing snapshot" << Endl;
        TString snapBody2;
        env.SendSync(new NFake::TEvExecute{ new TTxBorrowSnapshot(snapBody2, evSnapshot2->Get()->SnapContext, env.Tablet + 1) });

        // Stop the second tablet
        Cerr << "... stopping the second tablet" << Endl;
        env.SendSync(new TEvents::TEvPoison, false, true);
        env.WaitForGone();

        // Start the destination tablet
        ++env.Tablet;
        Cerr << "... starting the destination tablet" << Endl;
        env.FireTablet(env.Edge, env.Tablet, [&env](const TActorId &tablet, TTabletStorageInfo *info) {
            return new TTestFlatTablet(env.Edge, tablet, info);
        });
        env.WaitForWakeUp();

        Cerr << "... initializing destination schema" << Endl;
        env.SendSync(new NFake::TEvExecute{ new TTxInitSchema });

        // Loan source tables
        Cerr << "... loaning snapshot 1" << Endl;
        env.SendSync(new NFake::TEvExecute{ new TTxLoanSnapshot(snapBody1) });
        Cerr << "... loaning snapshot 2" << Endl;
        env.SendSync(new NFake::TEvExecute{ new TTxLoanSnapshot(snapBody2) });

        {
            TString data;
            env.SendSync(new NFake::TEvExecute{ new TTxCheckRows(data) });
            UNIT_ASSERT_VALUES_EQUAL(data,
                "Key 1 = Upsert value = Set abc value2 = Set def\n"
                "Key 11 = Upsert value = Set ghi value2 = Set jkl\n");
        }

        env.SendSync(new NFake::TEvExecute{ new TTxWriteRow<ValueColumnId>(21, "uvw", 234) });
        env.SendSync(new NFake::TEvExecute{ new TTxWriteRow<Value2ColumnId>(21, "xyz", 234) });
        env.SendSync(new NFake::TEvExecute{ new TTxCommitLongTx(234) });

        {
            TString data;
            env.SendSync(new NFake::TEvExecute{ new TTxCheckRows(data) });
            UNIT_ASSERT_VALUES_EQUAL(data,
                "Key 1 = Upsert value = Set abc value2 = Set def\n"
                "Key 11 = Upsert value = Set ghi value2 = Set jkl\n"
                "Key 21 = Upsert value = Set uvw value2 = Set xyz\n");
        }

        // Force a mem table compaction
        Cerr << "... compacting" << Endl;
        env.SendSync(new NFake::TEvCompact(TableId, true));
        Cerr << "... waiting until compacted" << Endl;
        env.WaitFor<NFake::TEvCompacted>();

        {
            TString data;
            env.SendSync(new NFake::TEvExecute{ new TTxCheckRows(data) });
            UNIT_ASSERT_VALUES_EQUAL(data,
                "Key 1 = Upsert value = Set abc value2 = Set def\n"
                "Key 11 = Upsert value = Set ghi value2 = Set jkl\n"
                "Key 21 = Upsert value = Set uvw value2 = Set xyz\n");
        }

        Cerr << "... restarting destination tablet" << Endl;
        env.SendSync(new TEvents::TEvPoison, false, true);
        env.WaitForGone();
        env.FireTablet(env.Edge, env.Tablet, [&env](const TActorId &tablet, TTabletStorageInfo *info) {
            return new TTestFlatTablet(env.Edge, tablet, info);
        });
        env.WaitForWakeUp();

        {
            TString data;
            env.SendSync(new NFake::TEvExecute{ new TTxCheckRows(data) }, /* retry */ true);
            UNIT_ASSERT_VALUES_EQUAL(data,
                "Key 1 = Upsert value = Set abc value2 = Set def\n"
                "Key 11 = Upsert value = Set ghi value2 = Set jkl\n"
                "Key 21 = Upsert value = Set uvw value2 = Set xyz\n");
        }
    }

}

Y_UNIT_TEST_SUITE(TFlatTableExecutor_LongTxAndBlobs) {

    enum : ui32  {
        TableId = 101,
        KeyColumnId = 1,
        Value1ColumnId = 2,
        Value2ColumnId = 3,
        Value3ColumnId = 4,
    };

    struct TTxInitSchema : public ITransaction {
        TTxInitSchema(TIntrusiveConstPtr<TCompactionPolicy> policy = nullptr)
            : Policy(std::move(policy))
        { }

        bool Execute(TTransactionContext& txc, const TActorContext&) override {
            if (txc.DB.GetScheme().GetTableInfo(TableId))
                return true;

            txc.DB.Alter()
                .AddTable("test" + ToString(ui32(TableId)), TableId)
                .AddColumn(TableId, "key", KeyColumnId, NScheme::TInt64::TypeId, false, false)
                .AddColumn(TableId, "value1", Value1ColumnId, NScheme::TString::TypeId, false, false)
                .AddColumn(TableId, "value2", Value2ColumnId, NScheme::TString::TypeId, false, false)
                .AddColumn(TableId, "value3", Value3ColumnId, NScheme::TString::TypeId, false, false)
                .AddColumnToKey(TableId, KeyColumnId);

            if (Policy) {
                txc.DB.Alter().SetCompactionPolicy(TableId, *Policy);
            }

            txc.DB.Alter().SetRedo(/* external */ 32);
            txc.DB.Alter().SetFamilyBlobs(TableId, 0, /* outer */ 16, /* external */ 32);

            return true;
        }

        void Complete(const TActorContext& ctx) override {
            ctx.Send(ctx.SelfID, new NFake::TEvReturn);
        }

        const TIntrusiveConstPtr<TCompactionPolicy> Policy;
    };

    struct TTxDisableBlobs : public ITransaction {
        TTxDisableBlobs() = default;

        bool Execute(TTransactionContext& txc, const TActorContext&) override {
            txc.DB.Alter().SetFamilyBlobs(TableId, 0, -1, -1);
            return true;
        }

        void Complete(const TActorContext& ctx) override {
            ctx.Send(ctx.SelfID, new NFake::TEvReturn);
        }
    };

    struct TTxWriteManyDeltas : public ITransaction {
        explicit TTxWriteManyDeltas(size_t count, size_t valueSize, i64 key = 123, ui64 baseTxId = 1)
            : Key(key)
            , Count(count)
            , ValueSize(valueSize)
            , BaseTxId(baseTxId)
        { }

        bool Execute(TTransactionContext& txc, const TActorContext& ctx) override {
            const auto key = NScheme::TInt64::TInstance(Key);

            TString baseValue(ValueSize, 'x');
            for (size_t index = 0; index < Count; ++index) {
                ui64 txId = BaseTxId + index;
                ui32 columnId = Value1ColumnId + (txId - 1) % 3;

                TString valueContent = TStringBuilder() << baseValue << txId;
                const auto val = NScheme::TString::TInstance(valueContent);
                NTable::TUpdateOp ops{ columnId, NTable::ECellOp::Set, val };

                txc.DB.UpdateTx(TableId, NTable::ERowOp::Upsert, { key }, { ops }, txId);
            }

            ctx.Send(ctx.SelfID, new NFake::TEvReturn);
            return true;
        }

        void Complete(const TActorContext&) override {
            // nothing
        }

        const i64 Key;
        const size_t Count;
        const size_t ValueSize;
        const ui64 BaseTxId;
    };

    struct TTxCommitManyDeltas : public ITransaction {
        explicit TTxCommitManyDeltas(size_t count, ui64 baseTxId = 1, TRowVersion baseVersion = TRowVersion(1, 1))
            : Count(count)
            , BaseTxId(baseTxId)
            , BaseVersion(baseVersion)
        { }

        bool Execute(TTransactionContext& txc, const TActorContext& ctx) override {
            for (size_t index = 0; index < Count; ++index) {
                ui64 txId = BaseTxId + index;
                TRowVersion rowVersion(BaseVersion.Step, BaseVersion.TxId + index);
                txc.DB.CommitTx(TableId, txId, rowVersion);
            }

            ctx.Send(ctx.SelfID, new NFake::TEvReturn);
            return true;
        }

        void Complete(const TActorContext&) override {
            // nothing
        }

        const size_t Count;
        const ui64 BaseTxId;
        const TRowVersion BaseVersion;
    };

    void DoValueSize(size_t valueSize) {
        TMyEnvBase env;

        //env->SetLogPriority(NKikimrServices::RESOURCE_BROKER, NActors::NLog::PRI_DEBUG);
        env->SetLogPriority(NKikimrServices::TABLET_EXECUTOR, NActors::NLog::PRI_DEBUG);
        env->SetLogPriority(NKikimrServices::OPS_COMPACT, NActors::NLog::PRI_DEBUG);

        env.FireDummyTablet(ui32(NFake::TDummy::EFlg::Comp));

        TIntrusivePtr<TCompactionPolicy> policy = new TCompactionPolicy;
        policy->ReadAheadLoThreshold = 512;
        policy->ReadAheadHiThreshold = 1024;
        policy->MinDataPageSize = 1024;
        policy->MinBTreeIndexNodeSize = 128;

        env.SendSync(new NFake::TEvExecute{ new TTxInitSchema(policy) });
        env.SendSync(new NFake::TEvExecute{ new TTxWriteManyDeltas(1000, valueSize) });

        // Force a full compaction of a table
        Cerr << "...compacting" << Endl;
        env.SendSync(new NFake::TEvCompact(TableId));
        Cerr << "...waiting until compacted" << Endl;
        env.WaitFor<NFake::TEvCompacted>();

        env.SendSync(new NFake::TEvExecute{ new TTxDisableBlobs });
        env.SendSync(new NFake::TEvExecute{ new TTxCommitManyDeltas(1000) });

        // Force a full compaction of a table
        Cerr << "...compacting" << Endl;
        env.SendSync(new NFake::TEvCompact(TableId));
        Cerr << "...waiting until compacted" << Endl;
        env.WaitFor<NFake::TEvCompacted>();

        // TODO: check results
    }

    Y_UNIT_TEST(SmallValues) {
        DoValueSize(1);
    }

    Y_UNIT_TEST(OuterBlobValues) {
        DoValueSize(16);
    }

    Y_UNIT_TEST(ExternalBlobValues) {
        DoValueSize(32);
    }

}

Y_UNIT_TEST_SUITE(TFlatTableExecutor_SnapshotWithCommits) {

    struct TTxMakeSnapshotAndWrite : public ITransaction {
        bool Execute(TTransactionContext& txc, const TActorContext&) override {
            TIntrusivePtr<TTableSnapshotContext> snapContext =
                new TTestTableSnapshotContext({TRowsModel::TableId});
            txc.Env.MakeSnapshot(snapContext);

            for (i64 keyValue = 101; keyValue <= 104; ++keyValue) {
                const auto key = NScheme::TInt64::TInstance(keyValue);

                TString str = "value";
                const auto val = NScheme::TString::TInstance(str);
                NTable::TUpdateOp ops{ TRowsModel::ColumnValueId, NTable::ECellOp::Set, val };

                txc.DB.Update(TRowsModel::TableId, NTable::ERowOp::Upsert, { key }, { ops });
            }

            return true;
        }

        void Complete(const TActorContext& ctx) override {
            ctx.Send(ctx.SelfID, new NFake::TEvReturn);
        }
    };

    struct TTxBorrowSnapshot : public ITransactionWithExecutor {
        TTxBorrowSnapshot(TString& snapBody, TIntrusivePtr<TTableSnapshotContext> snapContext, ui64 targetTabletId)
            : SnapBody(snapBody)
            , SnapContext(std::move(snapContext))
            , TargetTabletId(targetTabletId)
        { }

        bool Execute(TTransactionContext& txc, const TActorContext&) override {
            SnapBody = Executor->BorrowSnapshot(TRowsModel::TableId, *SnapContext, { }, { }, TargetTabletId);
            txc.Env.DropSnapshot(SnapContext);
            return true;
        }

        void Complete(const TActorContext& ctx) override {
            ctx.Send(ctx.SelfID, new NFake::TEvReturn);
        }

    private:
        TString& SnapBody;
        TIntrusivePtr<TTableSnapshotContext> SnapContext;
        const ui64 TargetTabletId;
    };

    struct TTxCheckRows : public ITransaction {
        bool Execute(TTransactionContext &txc, const TActorContext &) override
        {
            i64 keyId;
            TVector<NTable::TTag> tags;
            tags.push_back(TRowsModel::ColumnValueId);
            TVector<TRawTypeValue> key;
            key.emplace_back(&keyId, sizeof(keyId), NScheme::TInt64::TypeId);

            for (keyId = 1; keyId <= 104; ++keyId) {
                NTable::TRowState row;
                auto ready = txc.DB.Select(TRowsModel::TableId, key, tags, row);
                if (ready == NTable::EReady::Page) {
                    return false;
                }
                Y_ENSURE(ready == NTable::EReady::Data, "Failed to find key " << keyId);
                Y_ENSURE(row.GetRowState() == NTable::ERowOp::Upsert);
                TStringBuf selected = row.Get(0).AsBuf();
                TString expected = "value";
                Y_ENSURE(selected == expected);
            }

            return true;
        }

        void Complete(const TActorContext &ctx) override
        {
            ctx.Send(ctx.SelfID, new NFake::TEvReturn);
        }
    };

    Y_UNIT_TEST(SnapshotWithCommits) {
        TMyEnvBase env;
        TRowsModel rows;

        env->SetLogPriority(NKikimrServices::TABLET_EXECUTOR, NActors::NLog::PRI_DEBUG);

        // Start the first tablet
        env.FireTablet(env.Edge, env.Tablet, [&env](const TActorId &tablet, TTabletStorageInfo *info) {
            return new TTestFlatTablet(env.Edge, tablet, info);
        });
        env.WaitForWakeUp();

        // Init schema
        {
            TIntrusivePtr<TCompactionPolicy> policy = new TCompactionPolicy();
            env.SendSync(rows.MakeScheme(std::move(policy)));
        }

        // Insert 100 rows
        Cerr << "...inserting rows" << Endl;
        env.SendSync(rows.MakeRows(100, 0, 100));

        Cerr << "...making snapshot and writing to table" << Endl;
        env.SendSync(new NFake::TEvExecute{ new TTxMakeSnapshotAndWrite });
        Cerr << "...waiting for snapshot to complete" << Endl;
        auto evSnapshot = env.GrabEdgeEvent<TEvTestFlatTablet::TEvSnapshotComplete>();
        Cerr << "...borrowing snapshot" << Endl;
        TString snapBody;
        env.SendSync(new NFake::TEvExecute{ new TTxBorrowSnapshot(snapBody, evSnapshot->Get()->SnapContext, env.Tablet + 1) });

        // Check all added rows one-by-one
        Cerr << "...checking rows" << Endl;
        env.SendSync(new NFake::TEvExecute{ new TTxCheckRows });

        for (int i = 0; i < 2; ++i) {
            Cerr << "...restarting tablet" << Endl;
            env.SendSync(new TEvents::TEvPoison, false, true);
            env.WaitForGone();
            env.FireTablet(env.Edge, env.Tablet, [&env](const TActorId &tablet, TTabletStorageInfo *info) {
                return new TTestFlatTablet(env.Edge, tablet, info);
            });
            env.WaitForWakeUp();

            // Check all added rows one-by-one
            Cerr << "...checking rows" << Endl;
            env.SendSync(new NFake::TEvExecute{ new TTxCheckRows }, /* retry */ true);
        }
    }

}

Y_UNIT_TEST_SUITE(TFlatTableExecutor_IndexLoading) {

    struct TTxCalculateReadSize : public ITransaction {
        ui32 Attempt = 0;
        TVector<ui64>& ReadSizes;
        ui64 MinKey, MaxKey;

        TTxCalculateReadSize(TVector<ui64>& readSizes, ui64 minKey, ui64 maxKey)
            : ReadSizes(readSizes)
            , MinKey(minKey)
            , MaxKey(maxKey)
        {
            ReadSizes.clear();
        }


        bool Execute(TTransactionContext &txc, const TActorContext &) override
        {
            UNIT_ASSERT_LE(++Attempt, 10);

            const auto minKey = NScheme::TInt64::TInstance(MinKey);
            const auto maxKey = NScheme::TInt64::TInstance(MaxKey);
            const TVector<NTable::TTag> tags{ { TRowsModel::ColumnKeyId, TRowsModel::ColumnValueId } };

            auto sizeEnv = txc.DB.CreateSizeEnv();
            txc.DB.CalculateReadSize(sizeEnv, TRowsModel::TableId, { minKey }, { maxKey }, tags, 0, 0, 0);
            ReadSizes.push_back(sizeEnv.GetSize());

            return txc.DB.Precharge(TRowsModel::TableId,  { minKey }, { maxKey }, tags, 0, 0, 0).Ready;
        }

        void Complete(const TActorContext &ctx) override
        {
            ctx.Send(ctx.SelfID, new NFake::TEvReturn);
        }
    };

    struct TTxPrechargeAndSeek : public ITransaction {
        ui32 Attempt = 0;
        bool Pinned = false;

        bool Execute(TTransactionContext &txc, const TActorContext &) override
        {
            UNIT_ASSERT_LE(++Attempt, 10);

            const auto key = NScheme::TInt64::TInstance(100);
            const TVector<NTable::TTag> tags{ { TRowsModel::ColumnKeyId, TRowsModel::ColumnValueId } };

            // no we should have 2 data pages without index, it's ~20*1024 bytes
            // (index size is ~ bytes)
            auto precharged = txc.DB.Precharge(TRowsModel::TableId, { key }, { key }, tags, 0, 0, 0).Ready;
            if (!precharged) {
                return false;
            }

            NTable::TRowState row;
            auto ready = txc.DB.Select(TRowsModel::TableId, { key }, tags, row);
            if (ready == NTable::EReady::Page) {
                return false;
            }

            if (!Pinned) {
                // needed for legal restart
                txc.RequestMemory(1);
                // Postpone will pin all touched data
                Pinned = true;
                return false;
            } else {
                return true;
            }
        }

        void Complete(const TActorContext &ctx) override
        {
            ctx.Send(ctx.SelfID, new NFake::TEvReturn);
        }
    };

    Y_UNIT_TEST(CalculateReadSize_FlatIndex) {
        TMyEnvBase env;
        TRowsModel rows;
        const ui32 rowsCount = 1024;

        auto &appData = env->GetAppData();
        appData.FeatureFlags.SetEnableLocalDBBtreeIndex(false);
        appData.FeatureFlags.SetEnableLocalDBFlatIndex(true);

        env.FireTablet(env.Edge, env.Tablet, [&env](const TActorId &tablet, TTabletStorageInfo *info) {
            return new TTestFlatTablet(env.Edge, tablet, info);
        });
        env.WaitForWakeUp();
        ZeroSharedCache(env);

        env.SendSync(rows.MakeScheme(new TCompactionPolicy(), false));

        env.SendSync(rows.MakeRows(rowsCount, 10*1024));

        env.SendSync(new NFake::TEvCompact(TRowsModel::TableId));
        env.WaitFor<NFake::TEvCompacted>();

        TVector<ui64> sizes;

        env.SendSync(new NFake::TEvExecute{ new TTxCalculateReadSize(sizes, 0, 1) });
        UNIT_ASSERT_VALUES_EQUAL(sizes, (TVector<ui64>{20566, 20566}));
        WakeupSharedCache(env);

        env.SendSync(new NFake::TEvExecute{ new TTxCalculateReadSize(sizes, 100, 200) });
        UNIT_ASSERT_VALUES_EQUAL(sizes, (TVector<ui64>{1048866, 1048866}));
        WakeupSharedCache(env);

        env.SendSync(new NFake::TEvExecute{ new TTxCalculateReadSize(sizes, 300, 700) });
        UNIT_ASSERT_VALUES_EQUAL(sizes, (TVector<ui64>{4133766, 4133766}));
        WakeupSharedCache(env);
    }

    Y_UNIT_TEST(CalculateReadSize_BTreeIndex) {
        TMyEnvBase env;
        TRowsModel rows;
        const ui32 rowsCount = 1024;

        auto &appData = env->GetAppData();
        appData.FeatureFlags.SetEnableLocalDBBtreeIndex(true);
        appData.FeatureFlags.SetEnableLocalDBFlatIndex(false);

        env.FireTablet(env.Edge, env.Tablet, [&env](const TActorId &tablet, TTabletStorageInfo *info) {
            return new TTestFlatTablet(env.Edge, tablet, info);
        });
        env.WaitForWakeUp();
        ZeroSharedCache(env);

        auto policy = MakeIntrusive<TCompactionPolicy>();
        policy->MinBTreeIndexNodeSize = 128;
        env.SendSync(rows.MakeScheme(std::move(policy)));

        env.SendSync(rows.MakeRows(rowsCount, 10*1024));

        env.SendSync(new NFake::TEvCompact(TRowsModel::TableId));
        env.WaitFor<NFake::TEvCompacted>();

        TVector<ui64> sizes;

        env.SendSync(new NFake::TEvExecute{ new TTxCalculateReadSize(sizes, 0, 1) });
        UNIT_ASSERT_VALUES_EQUAL(sizes, (TVector<ui64>{0, 0, 0, 0, 20566, 20566}));
        WakeupSharedCache(env);

        env.SendSync(new NFake::TEvExecute{ new TTxCalculateReadSize(sizes, 100, 200) });
        UNIT_ASSERT_VALUES_EQUAL(sizes, (TVector<ui64>{0, 0, 0, 0, 1048866, 1048866}));
        WakeupSharedCache(env);

        env.SendSync(new NFake::TEvExecute{ new TTxCalculateReadSize(sizes, 300, 700) });
        UNIT_ASSERT_VALUES_EQUAL(sizes, (TVector<ui64>{0, 0, 0, 0, 4133766, 4133766}));
        WakeupSharedCache(env);
    }

    Y_UNIT_TEST(PrechargeAndSeek_FlatIndex) {
        TMyEnvBase env;
        TRowsModel rows;

        auto &appData = env->GetAppData();
        appData.FeatureFlags.SetEnableLocalDBBtreeIndex(false);
        appData.FeatureFlags.SetEnableLocalDBFlatIndex(true);

        appData.ResourceProfiles = new TResourceProfiles;
        TResourceProfiles::TResourceProfile profile;
        profile.SetTabletType(NKikimrTabletBase::TTabletTypes::Unknown);
        profile.SetName("zero");
        profile.SetInitialTxMemory(0);

        // 2 data pages ~2*10*1024 bytes
        // flat index size is ~256*1024 bytes shouldn't be included
        profile.SetTxMemoryLimit(22*1024);

        appData.ResourceProfiles->AddProfile(profile);

        env->SetLogPriority(NKikimrServices::TABLET_EXECUTOR, NActors::NLog::PRI_DEBUG);

        env.FireDummyTablet(ui32(NFake::TDummy::EFlg::Comp));

        env.SendSync(rows.MakeScheme(new TCompactionPolicy()));

        env.SendSync(rows.MakeRows(10*1024, 10*1024));

        env.SendSync(new NFake::TEvCompact(TRowsModel::TableId));
        env.WaitFor<NFake::TEvCompacted>();

        env.SendSync(new NFake::TEvExecute(new NTestSuiteTFlatTableExecutor_ResourceProfile::TTxSetResourceProfile("zero")));
        env.SendSync(new NFake::TEvExecute{ new TTxPrechargeAndSeek() });

        // restart tablet
        env.SendSync(new TEvents::TEvPoison, false, true);
        env.FireDummyTablet(ui32(NFake::TDummy::EFlg::Comp));

        // should have the same behaviour
        env.SendSync(new NFake::TEvExecute{ new TTxPrechargeAndSeek() }, true);

        // If we didn't crash, then assume the test succeeded
        env.SendSync(new TEvents::TEvPoison, false, true);
    }

    Y_UNIT_TEST(PrechargeAndSeek_BTreeIndex) {
        TMyEnvBase env;
        TRowsModel rows;

        auto &appData = env->GetAppData();
        appData.FeatureFlags.SetEnableLocalDBBtreeIndex(true);
        appData.FeatureFlags.SetEnableLocalDBFlatIndex(false);

        appData.ResourceProfiles = new TResourceProfiles;
        TResourceProfiles::TResourceProfile profile;
        profile.SetTabletType(NKikimrTabletBase::TTabletTypes::Unknown);
        profile.SetName("zero");
        profile.SetInitialTxMemory(0);

        // 2 data pages ~2*10*1024 bytes
        // 3 b-tree index nodes ~3*7*1024 bytes
        profile.SetTxMemoryLimit((20 + 21)*1024);

        appData.ResourceProfiles->AddProfile(profile);

        env->SetLogPriority(NKikimrServices::TABLET_EXECUTOR, NActors::NLog::PRI_DEBUG);

        env.FireDummyTablet(ui32(NFake::TDummy::EFlg::Comp));

        auto policy = MakeIntrusive<TCompactionPolicy>();
        policy->MinBTreeIndexNodeSize = 128;
        env.SendSync(rows.MakeScheme(std::move(policy)));

        env.SendSync(rows.MakeRows(10*1024, 10*1024));

        env.SendSync(new NFake::TEvCompact(TRowsModel::TableId));
        env.WaitFor<NFake::TEvCompacted>();

        env.SendSync(new NFake::TEvExecute(new NTestSuiteTFlatTableExecutor_ResourceProfile::TTxSetResourceProfile("zero")));
        env.SendSync(new NFake::TEvExecute{ new TTxPrechargeAndSeek() });

        // restart tablet
        env.SendSync(new TEvents::TEvPoison, false, true);
        env.FireDummyTablet(ui32(NFake::TDummy::EFlg::Comp));

        // should have the same behaviour
        env.SendSync(new NFake::TEvExecute{ new TTxPrechargeAndSeek() }, true);

        // If we didn't crash, then assume the test succeeded
        env.SendSync(new TEvents::TEvPoison, false, true);
    }

    Y_UNIT_TEST(Scan_FlatIndex) {
        TMyEnvBase env;
        TRowsModel rows;
        const ui32 rowsCount = 1024;

        auto &appData = env->GetAppData();
        appData.FeatureFlags.SetEnableLocalDBBtreeIndex(false);
        appData.FeatureFlags.SetEnableLocalDBFlatIndex(true);

        env->SetLogPriority(NKikimrServices::TABLET_OPS_HOST, NActors::NLog::PRI_DEBUG);

        env.FireTablet(env.Edge, env.Tablet, [&env](const TActorId &tablet, TTabletStorageInfo *info) {
            return new TTestFlatTablet(env.Edge, tablet, info);
        });
        env.WaitForWakeUp();
        ZeroSharedCache(env);

        env.SendSync(rows.MakeScheme(new TCompactionPolicy(), false));

        env.SendSync(rows.MakeRows(rowsCount, 10*1024));

        env.SendSync(new NFake::TEvCompact(TRowsModel::TableId));
        env.WaitFor<NFake::TEvCompacted>();

        { // no read ahead
            auto queueScan = new TEvTestFlatTablet::TEvQueueScan(rowsCount);
            queueScan->ReadAhead = {1, 1};
            queueScan->ExpectedPageFaults = 1025;
            env.SendAsync(std::move(queueScan));
            env.WaitFor<TEvTestFlatTablet::TEvScanFinished>();
            WakeupSharedCache(env);
        }

        { // small read ahead
            auto queueScan = new TEvTestFlatTablet::TEvQueueScan(rowsCount);
            queueScan->ReadAhead = {5*10*1024, 10*10*1024};
            queueScan->ExpectedPageFaults = 171;
            env.SendAsync(std::move(queueScan));
            env.WaitFor<TEvTestFlatTablet::TEvScanFinished>();
            WakeupSharedCache(env);
        }

        { // infinite read ahead
            auto queueScan = new TEvTestFlatTablet::TEvQueueScan(rowsCount);
            queueScan->ReadAhead = {Max<ui64>(), Max<ui64>()};
            env.SendAsync(std::move(queueScan));
            queueScan->ExpectedPageFaults = 2;
            env.WaitFor<TEvTestFlatTablet::TEvScanFinished>();
            WakeupSharedCache(env);
        }

        for (ui64 leadKey = 1; ; leadKey += rowsCount / 10) {
            ui64 expectedRowsCount = rowsCount >= leadKey ? rowsCount - leadKey + 1 : 0;
            auto queueScan = new TEvTestFlatTablet::TEvQueueScan(expectedRowsCount);
            queueScan->ReadAhead = {5*10*1024, 10*10*1024};
            TVector<TCell> leadKey_ = {TCell::Make(leadKey)};
            queueScan->LeadKey = leadKey_;
            env.SendAsync(std::move(queueScan));
            env.WaitFor<TEvTestFlatTablet::TEvScanFinished>();
            WakeupSharedCache(env);
            if (!expectedRowsCount) {
                break;
            }
        }

        // If we didn't crash, then assume the test succeeded
        env.SendSync(new TEvents::TEvPoison, false, true);
    }

    Y_UNIT_TEST(Scan_BTreeIndex) {
        TMyEnvBase env;
        TRowsModel rows;
        const ui32 rowsCount = 1024;

        auto &appData = env->GetAppData();
        appData.FeatureFlags.SetEnableLocalDBBtreeIndex(true);
        appData.FeatureFlags.SetEnableLocalDBFlatIndex(false);

        env->SetLogPriority(NKikimrServices::TABLET_OPS_HOST, NActors::NLog::PRI_DEBUG);

        env.FireTablet(env.Edge, env.Tablet, [&env](const TActorId &tablet, TTabletStorageInfo *info) {
            return new TTestFlatTablet(env.Edge, tablet, info);
        });
        env.WaitForWakeUp();
        ZeroSharedCache(env);

        auto policy = MakeIntrusive<TCompactionPolicy>();
        policy->MinBTreeIndexNodeSize = 128;
        env.SendSync(rows.MakeScheme(std::move(policy)));

        env.SendSync(rows.MakeRows(rowsCount, 10*1024));

        env.SendSync(new NFake::TEvCompact(TRowsModel::TableId));
        env.WaitFor<NFake::TEvCompacted>();

        { // no read ahead
            auto queueScan = new TEvTestFlatTablet::TEvQueueScan(rowsCount);
            queueScan->ReadAhead = {1, 1};
            queueScan->ExpectedPageFaults = 1028;
            env.SendAsync(std::move(queueScan));
            env.WaitFor<TEvTestFlatTablet::TEvScanFinished>();
            WakeupSharedCache(env);
        }

        { // small read ahead
            auto queueScan = new TEvTestFlatTablet::TEvQueueScan(rowsCount);
            queueScan->ReadAhead = {5*10*1024, 10*10*1024};
            queueScan->ExpectedPageFaults = 189;
            env.SendAsync(std::move(queueScan));
            env.WaitFor<TEvTestFlatTablet::TEvScanFinished>();
            WakeupSharedCache(env);
        }

        { // infinite read ahead
            auto queueScan = new TEvTestFlatTablet::TEvQueueScan(rowsCount);
            queueScan->ReadAhead = {Max<ui64>(), Max<ui64>()};
            queueScan->ExpectedPageFaults = 5;
            env.SendAsync(std::move(queueScan));
            env.WaitFor<TEvTestFlatTablet::TEvScanFinished>();
            WakeupSharedCache(env);
        }

        for (ui64 leadKey = 1; ; leadKey += rowsCount / 10) {
            ui64 expectedRowsCount = rowsCount >= leadKey ? rowsCount - leadKey + 1 : 0;
            auto queueScan = new TEvTestFlatTablet::TEvQueueScan(expectedRowsCount);
            queueScan->ReadAhead = {5*10*1024, 10*10*1024};
            TVector<TCell> leadKey_ = {TCell::Make(leadKey)};
            queueScan->LeadKey = leadKey_;
            env.SendAsync(std::move(queueScan));
            env.WaitFor<TEvTestFlatTablet::TEvScanFinished>();
            WakeupSharedCache(env);
            if (!expectedRowsCount) {
                break;
            }
        }

        // If we didn't crash, then assume the test succeeded
        env.SendSync(new TEvents::TEvPoison, false, true);
    }

    Y_UNIT_TEST(Scan_History_FlatIndex) {
        TMyEnvBase env;
        TRowsModel rows;
        const ui32 rowsCount = 1024;

        auto &appData = env->GetAppData();
        appData.FeatureFlags.SetEnableLocalDBBtreeIndex(false);
        appData.FeatureFlags.SetEnableLocalDBFlatIndex(true);

        env->SetLogPriority(NKikimrServices::TABLET_OPS_HOST, NActors::NLog::PRI_DEBUG);

        env.FireTablet(env.Edge, env.Tablet, [&env](const TActorId &tablet, TTabletStorageInfo *info) {
            return new TTestFlatTablet(env.Edge, tablet, info);
        });
        env.WaitForWakeUp();
        ZeroSharedCache(env);

        env.SendSync(rows.MakeScheme(new TCompactionPolicy(), false));

        env.SendSync(rows.RowTo(1).VersionTo(TRowVersion(1, 10)).MakeRows(rowsCount, 10*1024));
        env.SendSync(rows.RowTo(1).VersionTo(TRowVersion(2, 20)).MakeRows(rowsCount, 10*1024));

        env.SendSync(new NFake::TEvCompact(TRowsModel::TableId));
        env.WaitFor<NFake::TEvCompacted>();

        { // no read ahead
            auto queueScan = new TEvTestFlatTablet::TEvQueueScan(rowsCount, TRowVersion(2, 0));
            queueScan->ReadAhead = {1, 1};
            env.SendAsync(std::move(queueScan));
            queueScan->ExpectedPageFaults = 2050;
            env.WaitFor<TEvTestFlatTablet::TEvScanFinished>();
            WakeupSharedCache(env);
        }

        { // small read ahead
            auto queueScan = new TEvTestFlatTablet::TEvQueueScan(rowsCount, TRowVersion(2, 0));
            queueScan->ReadAhead = {5*10*1024, 10*10*1024};
            queueScan->ExpectedPageFaults = 173;
            env.SendAsync(std::move(queueScan));
            env.WaitFor<TEvTestFlatTablet::TEvScanFinished>();
            WakeupSharedCache(env);
        }

        { // infinite read ahead
            auto queueScan = new TEvTestFlatTablet::TEvQueueScan(rowsCount, TRowVersion(2, 0));
            queueScan->ReadAhead = {Max<ui64>(), Max<ui64>()};
            queueScan->ExpectedPageFaults = 4;
            env.SendAsync(std::move(queueScan));
            env.WaitFor<TEvTestFlatTablet::TEvScanFinished>();
            WakeupSharedCache(env);
        }

        for (ui64 leadKey = 1; ; leadKey += rowsCount / 10) {
            ui64 expectedRowsCount = rowsCount >= leadKey ? rowsCount - leadKey + 1 : 0;
            auto queueScan = new TEvTestFlatTablet::TEvQueueScan(expectedRowsCount, TRowVersion(2, 0));
            queueScan->ReadAhead = {5*10*1024, 10*10*1024};
            TVector<TCell> leadKey_ = {TCell::Make(leadKey)};
            queueScan->LeadKey = leadKey_;
            env.SendAsync(std::move(queueScan));
            env.WaitFor<TEvTestFlatTablet::TEvScanFinished>();
            WakeupSharedCache(env);
            if (!expectedRowsCount) {
                break;
            }
        }

        // If we didn't crash, then assume the test succeeded
        env.SendSync(new TEvents::TEvPoison, false, true);
    }

    Y_UNIT_TEST(Scan_History_BTreeIndex) {
        TMyEnvBase env;
        TRowsModel rows;
        const ui32 rowsCount = 1024;

        auto &appData = env->GetAppData();
        appData.FeatureFlags.SetEnableLocalDBBtreeIndex(true);
        appData.FeatureFlags.SetEnableLocalDBFlatIndex(false);

        env->SetLogPriority(NKikimrServices::TABLET_OPS_HOST, NActors::NLog::PRI_DEBUG);

        env.FireTablet(env.Edge, env.Tablet, [&env](const TActorId &tablet, TTabletStorageInfo *info) {
            return new TTestFlatTablet(env.Edge, tablet, info);
        });
        env.WaitForWakeUp();
        ZeroSharedCache(env);

        auto policy = MakeIntrusive<TCompactionPolicy>();
        policy->MinBTreeIndexNodeSize = 128;
        env.SendSync(rows.MakeScheme(std::move(policy)));

        env.SendSync(rows.RowTo(1).VersionTo(TRowVersion(1, 10)).MakeRows(rowsCount, 10*1024));
        env.SendSync(rows.RowTo(1).VersionTo(TRowVersion(2, 20)).MakeRows(rowsCount, 10*1024));

        env.SendSync(new NFake::TEvCompact(TRowsModel::TableId));
        env.WaitFor<NFake::TEvCompacted>();

        { // no read ahead
            auto queueScan = new TEvTestFlatTablet::TEvQueueScan(rowsCount, TRowVersion(2, 0));
            queueScan->ReadAhead = {1, 1};
            queueScan->ExpectedPageFaults = 2056;
            env.SendAsync(std::move(queueScan));
            env.WaitFor<TEvTestFlatTablet::TEvScanFinished>();
            WakeupSharedCache(env);
        }

        { // small read ahead
            auto queueScan = new TEvTestFlatTablet::TEvQueueScan(rowsCount, TRowVersion(2, 0));
            queueScan->ReadAhead = {5*10*1024, 10*10*1024};
            queueScan->ExpectedPageFaults = 194;
            env.SendAsync(std::move(queueScan));
            env.WaitFor<TEvTestFlatTablet::TEvScanFinished>();
            WakeupSharedCache(env);
        }

        { // infinite read ahead
            auto queueScan = new TEvTestFlatTablet::TEvQueueScan(rowsCount, TRowVersion(2, 0));
            queueScan->ReadAhead = {Max<ui64>(), Max<ui64>()};
            queueScan->ExpectedPageFaults = 10;
            env.SendAsync(std::move(queueScan));
            env.WaitFor<TEvTestFlatTablet::TEvScanFinished>();
            WakeupSharedCache(env);
        }

        for (ui64 leadKey = 1; ; leadKey += rowsCount / 10) {
            ui64 expectedRowsCount = rowsCount >= leadKey ? rowsCount - leadKey + 1 : 0;
            auto queueScan = new TEvTestFlatTablet::TEvQueueScan(expectedRowsCount, TRowVersion(2, 0));
            queueScan->ReadAhead = {5*10*1024, 10*10*1024};
            TVector<TCell> leadKey_ = {TCell::Make(leadKey)};
            queueScan->LeadKey = leadKey_;
            env.SendAsync(std::move(queueScan));
            env.WaitFor<TEvTestFlatTablet::TEvScanFinished>();
            WakeupSharedCache(env);
            if (!expectedRowsCount) {
                break;
            }
        }

        // If we didn't crash, then assume the test succeeded
        env.SendSync(new TEvents::TEvPoison, false, true);
    }

    Y_UNIT_TEST(Scan_Groups_FlatIndex) {
        TMyEnvBase env;
        TRowsModel rows;
        const ui32 rowsCount = 1024;

        auto &appData = env->GetAppData();
        appData.FeatureFlags.SetEnableLocalDBBtreeIndex(false);
        appData.FeatureFlags.SetEnableLocalDBFlatIndex(true);

        env->SetLogPriority(NKikimrServices::TABLET_OPS_HOST, NActors::NLog::PRI_DEBUG);

        env.FireTablet(env.Edge, env.Tablet, [&env](const TActorId &tablet, TTabletStorageInfo *info) {
            return new TTestFlatTablet(env.Edge, tablet, info);
        });
        env.WaitForWakeUp();
        ZeroSharedCache(env);

        env.SendSync(rows.MakeScheme(new TCompactionPolicy(), true));

        env.SendSync(rows.MakeRows(rowsCount, 10*1024));

        env.SendSync(new NFake::TEvCompact(TRowsModel::TableId));
        env.WaitFor<NFake::TEvCompacted>();

        { // no read ahead
            auto queueScan = new TEvTestFlatTablet::TEvQueueScan(rowsCount);
            queueScan->ReadAhead = {1, 1};
            queueScan->ExpectedPageFaults = 1029;
            env.SendAsync(std::move(queueScan));
            env.WaitFor<TEvTestFlatTablet::TEvScanFinished>();
            WakeupSharedCache(env);
        }

        { // small read ahead
            auto queueScan = new TEvTestFlatTablet::TEvQueueScan(rowsCount);
            queueScan->ReadAhead = {5*10*1024, 10*10*1024};
            queueScan->ExpectedPageFaults = 173;
            env.SendAsync(std::move(queueScan));
            env.WaitFor<TEvTestFlatTablet::TEvScanFinished>();
            WakeupSharedCache(env);
        }

        { // infinite read ahead
            auto queueScan = new TEvTestFlatTablet::TEvQueueScan(rowsCount);
            queueScan->ReadAhead = {Max<ui64>(), Max<ui64>()};
            queueScan->ExpectedPageFaults = 4;
            env.SendAsync(std::move(queueScan));
            env.WaitFor<TEvTestFlatTablet::TEvScanFinished>();
            WakeupSharedCache(env);
        }

        for (ui64 leadKey = 1; ; leadKey += rowsCount / 10) {
            ui64 expectedRowsCount = rowsCount >= leadKey ? rowsCount - leadKey + 1 : 0;
            auto queueScan = new TEvTestFlatTablet::TEvQueueScan(expectedRowsCount);
            queueScan->ReadAhead = {5*10*1024, 10*10*1024};
            TVector<TCell> leadKey_ = {TCell::Make(leadKey)};
            queueScan->LeadKey = leadKey_;
            env.SendAsync(std::move(queueScan));
            env.WaitFor<TEvTestFlatTablet::TEvScanFinished>();
            WakeupSharedCache(env);
            if (!expectedRowsCount) {
                break;
            }
        }

        // If we didn't crash, then assume the test succeeded
        env.SendSync(new TEvents::TEvPoison, false, true);
    }

    Y_UNIT_TEST(Scan_Groups_BTreeIndex) {
        TMyEnvBase env;
        TRowsModel rows;
        const ui32 rowsCount = 1024;

        auto &appData = env->GetAppData();
        appData.FeatureFlags.SetEnableLocalDBBtreeIndex(true);
        appData.FeatureFlags.SetEnableLocalDBFlatIndex(false);

        env->SetLogPriority(NKikimrServices::TABLET_OPS_HOST, NActors::NLog::PRI_DEBUG);

        env.FireTablet(env.Edge, env.Tablet, [&env](const TActorId &tablet, TTabletStorageInfo *info) {
            return new TTestFlatTablet(env.Edge, tablet, info);
        });
        env.WaitForWakeUp();
        ZeroSharedCache(env);

        auto policy = MakeIntrusive<TCompactionPolicy>();
        policy->MinBTreeIndexNodeSize = 128;
        env.SendSync(rows.MakeScheme(std::move(policy), true));

        env.SendSync(rows.MakeRows(rowsCount, 10*1024));

        env.SendSync(new NFake::TEvCompact(TRowsModel::TableId));
        env.WaitFor<NFake::TEvCompacted>();

        { // no read ahead
            auto queueScan = new TEvTestFlatTablet::TEvQueueScan(rowsCount);
            queueScan->ReadAhead = {1, 1};
            queueScan->ExpectedPageFaults = 1032;
            env.SendAsync(std::move(queueScan));
            env.WaitFor<TEvTestFlatTablet::TEvScanFinished>();
            WakeupSharedCache(env);
        }

        { // small read ahead
            auto queueScan = new TEvTestFlatTablet::TEvQueueScan(rowsCount);
            queueScan->ReadAhead = {5*10*1024, 10*10*1024};
            queueScan->ExpectedPageFaults = 191;
            env.SendAsync(std::move(queueScan));
            env.WaitFor<TEvTestFlatTablet::TEvScanFinished>();
            WakeupSharedCache(env);
        }

        { // infinite read ahead
            auto queueScan = new TEvTestFlatTablet::TEvQueueScan(rowsCount);
            queueScan->ReadAhead = {Max<ui64>(), Max<ui64>()};
            queueScan->ExpectedPageFaults = 7;
            env.SendAsync(std::move(queueScan));
            env.WaitFor<TEvTestFlatTablet::TEvScanFinished>();
            WakeupSharedCache(env);
        }

        for (ui64 leadKey = 1; ; leadKey += rowsCount / 10) {
            ui64 expectedRowsCount = rowsCount >= leadKey ? rowsCount - leadKey + 1 : 0;
            auto queueScan = new TEvTestFlatTablet::TEvQueueScan(expectedRowsCount);
            queueScan->ReadAhead = {5*10*1024, 10*10*1024};
            TVector<TCell> leadKey_ = {TCell::Make(leadKey)};
            queueScan->LeadKey = leadKey_;
            env.SendAsync(std::move(queueScan));
            env.WaitFor<TEvTestFlatTablet::TEvScanFinished>();
            WakeupSharedCache(env);
            if (!expectedRowsCount) {
                break;
            }
        }

        // If we didn't crash, then assume the test succeeded
        env.SendSync(new TEvents::TEvPoison, false, true);
    }

    Y_UNIT_TEST(Scan_Groups_BTreeIndex_Empty) {
        TMyEnvBase env;
        TRowsModel rows;
        const ui32 rowsCount = 10;

        auto &appData = env->GetAppData();
        appData.FeatureFlags.SetEnableLocalDBBtreeIndex(true);
        appData.FeatureFlags.SetEnableLocalDBFlatIndex(false);

        env->SetLogPriority(NKikimrServices::TABLET_OPS_HOST, NActors::NLog::PRI_DEBUG);

        env.FireTablet(env.Edge, env.Tablet, [&env](const TActorId &tablet, TTabletStorageInfo *info) {
            return new TTestFlatTablet(env.Edge, tablet, info);
        });
        env.WaitForWakeUp();
        ZeroSharedCache(env);

        env.SendSync(rows.MakeScheme(new TCompactionPolicy(), true));

        env.SendSync(rows.MakeRows(rowsCount, 10));

        env.SendSync(new NFake::TEvCompact(TRowsModel::TableId));
        env.WaitFor<NFake::TEvCompacted>();

        { // no read ahead
            auto queueScan = new TEvTestFlatTablet::TEvQueueScan(rowsCount);
            queueScan->ReadAhead = {1, 1};
            queueScan->ExpectedPageFaults = 2;
            env.SendAsync(std::move(queueScan));
            env.WaitFor<TEvTestFlatTablet::TEvScanFinished>();
            WakeupSharedCache(env);
        }

        { // read ahead
            auto queueScan = new TEvTestFlatTablet::TEvQueueScan(rowsCount);
            queueScan->ReadAhead = {5*10*1024, 10*10*1024};
            queueScan->ExpectedPageFaults = 2;
            env.SendAsync(std::move(queueScan));
            env.WaitFor<TEvTestFlatTablet::TEvScanFinished>();
            WakeupSharedCache(env);
        }

        for (ui64 leadKey = 1; ; leadKey++) {
            ui64 expectedRowsCount = rowsCount >= leadKey ? rowsCount - leadKey + 1 : 0;
            auto queueScan = new TEvTestFlatTablet::TEvQueueScan(expectedRowsCount);
            queueScan->ReadAhead = {5*10*1024, 10*10*1024};
            TVector<TCell> leadKey_ = {TCell::Make(leadKey)};
            queueScan->LeadKey = leadKey_;
            queueScan->ExpectedPageFaults = expectedRowsCount ? 2 : 0;
            env.SendAsync(std::move(queueScan));
            env.WaitFor<TEvTestFlatTablet::TEvScanFinished>();
            WakeupSharedCache(env);
            if (!expectedRowsCount) {
                break;
            }
        }

        // If we didn't crash, then assume the test succeeded
        env.SendSync(new TEvents::TEvPoison, false, true);
    }

}

Y_UNIT_TEST_SUITE(TFlatTableExecutor_StickyPages) {
    using EReady = NTable::EReady;
    using ENext = NTable::ENext;

    struct TTxFullScan : public ITransaction {
        int& FailedAttempts;

        TTxFullScan(int& failedAttempts)
            : FailedAttempts(failedAttempts)
        {
            FailedAttempts = 0;
        }

        bool Execute(TTransactionContext &txc, const TActorContext &) override
        {
            TVector<NTable::TTag> tags{ { TRowsModel::ColumnKeyId, TRowsModel::ColumnValueId } };

            auto iter = txc.DB.IterateRange(TRowsModel::TableId, { }, tags, {2, 0});
            while (iter->Next(ENext::Data) == EReady::Data) {
                // iterate over all rows
            }

            if (iter->Last() != EReady::Page) {
                return true;
            }
            FailedAttempts++;
            return false;
        }

        void Complete(const TActorContext &ctx) override
        {
            ctx.Send(ctx.SelfID, new NFake::TEvReturn);
        }
    };

    struct TTxKeepFamilyInMemory : public ITransaction {
        ui32 Family;

        TTxKeepFamilyInMemory(ui32 family)
            : Family(family)
        { }

        bool Execute(TTransactionContext &txc, const TActorContext &) override
        {
            using namespace NTable::NPage;

            txc.DB.Alter().SetFamilyCache(TRowsModel::TableId, Family, ECache::Ever);

            return true;
        }

        void Complete(const TActorContext &ctx) override
        {
            ctx.Send(ctx.SelfID, new NFake::TEvReturn);
        }
    };

    struct TTxAddFamily : public ITransaction {
        bool Execute(TTransactionContext &txc, const TActorContext &) override
        {
            using namespace NTable::NPage;

            txc.DB.Alter()
                .AddFamily(TRowsModel::TableId, TRowsModel::AltFamilyId, 0)
                .AddColumnToFamily(TRowsModel::TableId, TRowsModel::ColumnValueId, TRowsModel::AltFamilyId);

            return true;
        }

        void Complete(const TActorContext &ctx) override
        {
            ctx.Send(ctx.SelfID, new NFake::TEvReturn);
        }
    };

    void DoFullScan(TMyEnvBase& env, int& failedAttempts, bool retry = false) {
        env.SendSync(new NFake::TEvExecute{ new TTxFullScan(failedAttempts) }, retry);

        WakeupSharedCache(env);
    }

    struct TTxMakeFamilyStickyInMemory : public ITransaction {
        using ECacheMode = NSharedCache::ECacheMode;

        ui32 Family;

        TTxMakeFamilyStickyInMemory(ui32 family)
            : Family(family)
        { }

        bool Execute(TTransactionContext &txc, const TActorContext &) override
        {
            using namespace NTable::NPage;

            txc.DB.Alter()
                .SetFamilyCache(TRowsModel::TableId, Family, ECache::Ever)
                .SetFamilyCacheMode(TRowsModel::TableId, Family, ECacheMode::TryKeepInMemory);

            return true;
        }

        void Complete(const TActorContext &ctx) override
        {
            ctx.Send(ctx.SelfID, new NFake::TEvReturn);
        }
    };

    void SetupEnvironment(TMyEnvBase &env, std::optional<bool> bTreeIndex = {}, bool bTreeIndexV2 = false) {
        env->SetLogPriority(NKikimrServices::TABLET_SAUSAGECACHE, NActors::NLog::PRI_TRACE);
        env->SetLogPriority(NKikimrServices::TABLET_EXECUTOR, NActors::NLog::PRI_TRACE);

        if (bTreeIndex.has_value()) {
            auto &appData = env->GetAppData();
            appData.FeatureFlags.SetEnableLocalDBBtreeIndex(bTreeIndex.value());
            appData.FeatureFlags.SetEnableLocalDBFlatIndex(!bTreeIndex.value());
            appData.FeatureFlags.SetEnableLocalDBBtreeIndexV2(bTreeIndexV2);
        }
    }

    Y_UNIT_TEST(TestNonSticky_FlatIndex) {
        TMyEnvBase env;
        TRowsModel rows;

        SetupEnvironment(env, false);

        env.FireDummyTablet(ui32(NFake::TDummy::EFlg::Comp));
        ZeroSharedCache(env);

        env.SendSync(rows.MakeScheme(new TCompactionPolicy()));

        // 10 history pages
        env.SendSync(rows.VersionTo(TRowVersion(1, 10)).RowTo(0).MakeRows(70, 950));

        // 10 data pages
        env.SendSync(rows.VersionTo(TRowVersion(2, 20)).RowTo(0).MakeRows(70, 950));

        env.SendSync(new NFake::TEvCompact(TRowsModel::TableId));
        env.WaitFor<NFake::TEvCompacted>();

        int failedAttempts = 0;
        DoFullScan(env, failedAttempts);
        UNIT_ASSERT_VALUES_EQUAL(failedAttempts, 20); // 20 data pages, 2 index pages are sticky

        // restart tablet
        env.SendSync(new TEvents::TEvPoison, false, true);
        env.FireDummyTablet(ui32(NFake::TDummy::EFlg::Comp));

        DoFullScan(env, failedAttempts, true);
        UNIT_ASSERT_VALUES_EQUAL(failedAttempts, 20); // 20 data pages, 2 index pages are sticky

        DoFullScan(env, failedAttempts, true);
        UNIT_ASSERT_VALUES_EQUAL(failedAttempts, 20); // 20 data pages, 2 index pages are sticky
    }

    Y_UNIT_TEST(TestNonSticky_BTreeIndex) {
        TMyEnvBase env;
        TRowsModel rows;

        SetupEnvironment(env, true);

        env.FireDummyTablet(ui32(NFake::TDummy::EFlg::Comp));
        ZeroSharedCache(env);

        env.SendSync(rows.MakeScheme(new TCompactionPolicy()));

        // 10 history pages
        env.SendSync(rows.VersionTo(TRowVersion(1, 10)).RowTo(0).MakeRows(70, 950));

        // 10 data pages
        env.SendSync(rows.VersionTo(TRowVersion(2, 20)).RowTo(0).MakeRows(70, 950));

        env.SendSync(new NFake::TEvCompact(TRowsModel::TableId));
        env.WaitFor<NFake::TEvCompacted>();

        int failedAttempts = 0;
        DoFullScan(env, failedAttempts);
        UNIT_ASSERT_VALUES_EQUAL(failedAttempts, 22); // 20 data pages, 2 index nodes

        // restart tablet
        env.SendSync(new TEvents::TEvPoison, false, true);
        env.FireDummyTablet(ui32(NFake::TDummy::EFlg::Comp));

        DoFullScan(env, failedAttempts, true);
        UNIT_ASSERT_VALUES_EQUAL(failedAttempts, 22); // 20 data pages, 2 index nodes

        DoFullScan(env, failedAttempts, true);
        UNIT_ASSERT_VALUES_EQUAL(failedAttempts, 22); // 20 data pages, 2 index nodes
    }

    Y_UNIT_TEST(TestSticky) {
        TMyEnvBase env;
        TRowsModel rows;

        SetupEnvironment(env);

        env.FireDummyTablet(ui32(NFake::TDummy::EFlg::Comp));
        ZeroSharedCache(env);

        env.SendSync(rows.MakeScheme(new TCompactionPolicy()));
        env.SendSync(new NFake::TEvExecute{ new TTxKeepFamilyInMemory(0) });

        // 10 history pages
        env.SendSync(rows.VersionTo(TRowVersion(1, 10)).RowTo(0).MakeRows(70, 950));

        // 10 data pages
        env.SendSync(rows.VersionTo(TRowVersion(2, 20)).RowTo(0).MakeRows(70, 950));

        env.SendSync(new NFake::TEvCompact(TRowsModel::TableId));
        env.WaitFor<NFake::TEvCompacted>();

        int failedAttempts = 0;
        DoFullScan(env, failedAttempts);
        UNIT_ASSERT_VALUES_EQUAL(failedAttempts, 0);

        // restart tablet
        env.SendSync(new TEvents::TEvPoison, false, true);
        env.FireDummyTablet(ui32(NFake::TDummy::EFlg::Comp));

        // should have the same behaviour
        DoFullScan(env, failedAttempts, true);
        UNIT_ASSERT_VALUES_EQUAL(failedAttempts, 0);
    }

   Y_UNIT_TEST(TestSticky_BTreeIndexV2History) {
       TMyEnvBase env;
       TRowsModel rows;

       SetupEnvironment(env, false, true);

        // A V2 tree is not enumerable from the part, so its pages come only from the cache-side walk.
        bool stickyDataPageRequested = false;
        auto stickyObserver = env->AddObserver<NSharedCache::TEvRequest>([&](const auto& ev) {
            if (ev->Cookie != ui64(NSharedCache::ERequestTypeCookie::StickyPages)) {
                return;
            }
            for (const auto& location : ev->Get()->Pages) {
                stickyDataPageRequested |= location.Type == NTable::NPage::EPage::DataPage;
            }
        });

        env.FireDummyTablet(ui32(NFake::TDummy::EFlg::Comp));
        ZeroSharedCache(env);

        env.SendSync(rows.MakeScheme(new TCompactionPolicy()));
        env.SendSync(new NFake::TEvExecute{ new TTxKeepFamilyInMemory(0) });

        // 10 historic pages followed by 10 current pages.
        env.SendSync(rows.VersionTo(TRowVersion(1, 10)).RowTo(0).MakeRows(70, 950));
        env.SendSync(rows.VersionTo(TRowVersion(2, 20)).RowTo(0).MakeRows(70, 950));

       env.SendSync(new NFake::TEvCompact(TRowsModel::TableId));
       env.WaitFor<NFake::TEvCompacted>();

        UNIT_ASSERT(stickyDataPageRequested);

       int failedAttempts = 0;
        DoFullScan(env, failedAttempts);
        UNIT_ASSERT_VALUES_EQUAL(failedAttempts, 0);

        env.SendSync(new TEvents::TEvPoison, false, true);
        env.FireDummyTablet(ui32(NFake::TDummy::EFlg::Comp));

        DoFullScan(env, failedAttempts, true);
        UNIT_ASSERT_VALUES_EQUAL(failedAttempts, 0);
    }

    Y_UNIT_TEST(TestSticky_BTreeIndexV2AfterCompaction) {
        TMyEnvBase env;
        TRowsModel rows;

        SetupEnvironment(env, false, true);

        // A V2 tree is not enumerable from the part, so its pages come only from the cache-side walk.
        bool stickyDataPageRequested = false;
        auto stickyObserver = env->AddObserver<NSharedCache::TEvRequest>([&](const auto& ev) {
            if (ev->Cookie != ui64(NSharedCache::ERequestTypeCookie::StickyPages)) {
                return;
            }
            for (const auto& location : ev->Get()->Pages) {
                stickyDataPageRequested |= location.Type == NTable::NPage::EPage::DataPage;
            }
        });

        env.FireDummyTablet(ui32(NFake::TDummy::EFlg::Comp));
        ZeroSharedCache(env);

        env.SendSync(rows.MakeScheme(new TCompactionPolicy()));

        // 10 historic pages followed by 10 current pages
        env.SendSync(rows.VersionTo(TRowVersion(1, 10)).RowTo(0).MakeRows(70, 950));
        env.SendSync(rows.VersionTo(TRowVersion(2, 20)).RowTo(0).MakeRows(70, 950));

        env.SendSync(new NFake::TEvCompact(TRowsModel::TableId));
        env.WaitFor<NFake::TEvCompacted>();

        // Keep the family in memory only now, when the part already exists
        env.SendSync(new NFake::TEvExecute{ new TTxKeepFamilyInMemory(0) });

        UNIT_ASSERT(stickyDataPageRequested);

        int failedAttempts = 0;
        DoFullScan(env, failedAttempts);
        UNIT_ASSERT_VALUES_EQUAL(failedAttempts, 0);
    }

    Y_UNIT_TEST(TestSticky_BTreeIndexV2WithoutInMemoryCapacity) {
        TMyEnvBase env;
        TRowsModel rows;
        SetupEnvironment(env, false, true);
        env.FireDummyTablet(ui32(NFake::TDummy::EFlg::Comp));

        // Drop the compacted pages so the sticky walk has to read each level from storage.
        SetSharedCacheSize(env, 0);
        auto policy = MakeIntrusive<TCompactionPolicy>();
        policy->MinBTreeIndexNodeSize = 128;
        policy->MinBTreeIndexNodeKeys = 2;
        env.SendSync(rows.MakeScheme(std::move(policy)));
        env.SendSync(rows.MakeRows(200, 950, 200));
        env.SendSync(new NFake::TEvCompact(TRowsModel::TableId));
        env.WaitFor<NFake::TEvCompacted>();
        WakeupSharedCache(env);

        auto config = MakeHolder<NConsole::TEvConsole::TEvConfigNotificationRequest>();
        config->Record.MutableConfig()->MutableSharedCacheConfig()->SetTryKeepInMemoryMaxRatio(0.0);
        TWaitForFirstEvent<NConsole::TEvConsole::TEvConfigNotificationRequest> configUpdate(*env);
        env->Send(MakeSharedPageCacheId(), TActorId{}, config.Release());
        configUpdate.Wait();
        SetSharedCacheSize(env, 8_MB);

        // A cold root must be handed to its owner before the walk can discover child locations.
        TWaitForFirstEvent<NSharedCache::TEvStickyCollectionPages> firstHandoff(*env, [](const auto& ev) {
            const auto& locations = ev->Get()->Locations;
            UNIT_ASSERT_VALUES_EQUAL(locations.size(), 1);
            UNIT_ASSERT(locations.front().Type == NTable::NPage::EPage::BTreeIndexV2);
            return true;
        });
        THashSet<NTable::NPage::TPageOffset> indexPages;
        bool hasDataPage = false;
        TWaitForFirstEvent<NSharedCache::TEvResult> stickyPages(*env, [&](const auto& ev) {
            if (ev->Cookie != ui64(NSharedCache::ERequestTypeCookie::StickyPages)) {
                return false;
            }
            UNIT_ASSERT_VALUES_EQUAL(ev->Get()->Status, NKikimrProto::OK);
            for (const auto& page : ev->Get()->Pages) {
                if (page.Page.GetType() == NTable::NPage::EPage::BTreeIndexV2) {
                    indexPages.insert(page.Offset);
                } else if (page.Page.GetType() == NTable::NPage::EPage::DataPage) {
                    hasDataPage = true;
                }
            }
            return indexPages.size() > 1 && hasDataPage;
        });

        env.SendSync(new NFake::TEvExecute{ new TTxMakeFamilyStickyInMemory(0) });
        firstHandoff.Wait(TDuration::Seconds(5));
        stickyPages.Wait(TDuration::Seconds(5));
        UNIT_ASSERT_VALUES_EQUAL(GetSharedPageCounters(env)->ActiveInMemoryBytes->Val(), 0);
    }

    Y_UNIT_TEST(TestSticky_BTreeIndexV2WarmCache) {
        TMyEnvBase env;
        TRowsModel rows;

        SetupEnvironment(env, false, true);

        // The tree is handed over even when it is already resident.
        bool stickyIndexPageRequested = false;
        bool stickyDataPageRequested = false;
        auto stickyObserver = env->AddObserver<NSharedCache::TEvRequest>([&](const auto& ev) {
            if (ev->Cookie != ui64(NSharedCache::ERequestTypeCookie::StickyPages)) {
                return;
            }
            for (const auto& location : ev->Get()->Pages) {
                stickyIndexPageRequested |= location.Type == NTable::NPage::EPage::BTreeIndexV2;
                stickyDataPageRequested |= location.Type == NTable::NPage::EPage::DataPage;
            }
        });

        env.FireDummyTablet(ui32(NFake::TDummy::EFlg::Comp));
        // The cache stays warm, so the walk finds the part it enumerates already in it.
        SetSharedCacheSize(env, 8_MB);

        env.SendSync(rows.MakeScheme(new TCompactionPolicy()));

        // 10 historic pages followed by 10 current pages
        env.SendSync(rows.VersionTo(TRowVersion(1, 10)).RowTo(0).MakeRows(70, 950));
        env.SendSync(rows.VersionTo(TRowVersion(2, 20)).RowTo(0).MakeRows(70, 950));

        env.SendSync(new NFake::TEvCompact(TRowsModel::TableId));
        env.WaitFor<NFake::TEvCompacted>();

        // Keep the family in memory only now, when the part is already resident
        env.SendSync(new NFake::TEvExecute{ new TTxKeepFamilyInMemory(0) });

        UNIT_ASSERT(stickyIndexPageRequested);
        UNIT_ASSERT(stickyDataPageRequested);

        int failedAttempts = 0;
        DoFullScan(env, failedAttempts);
        UNIT_ASSERT_VALUES_EQUAL(failedAttempts, 0);
    }

    Y_UNIT_TEST(TestNonStickyGroup_FlatIndex) {
        TMyEnvBase env;
        TRowsModel rows;

        SetupEnvironment(env, false);

        env.FireDummyTablet(ui32(NFake::TDummy::EFlg::Comp));
        ZeroSharedCache(env);

        env.SendSync(rows.MakeScheme(new TCompactionPolicy(), true));

        // 1 historic[0] + 10 historic[1] pages
        env.SendSync(rows.VersionTo(TRowVersion(1, 10)).RowTo(0).MakeRows(70, 950));

        // 1 groups[0] + 10 groups[1] pages
        env.SendSync(rows.VersionTo(TRowVersion(2, 20)).RowTo(0).MakeRows(70, 950));

        env.SendSync(new NFake::TEvCompact(TRowsModel::TableId));
        env.WaitFor<NFake::TEvCompacted>();

        int failedAttempts = 0;
        DoFullScan(env, failedAttempts);
        UNIT_ASSERT_VALUES_EQUAL(failedAttempts, 12); // 1 groups[0], 1 historic[0], 10 historic[1] pages

        // restart tablet
        env.SendSync(new TEvents::TEvPoison, false, true);
        env.FireDummyTablet(ui32(NFake::TDummy::EFlg::Comp));

        DoFullScan(env, failedAttempts, true);
        UNIT_ASSERT_VALUES_EQUAL(failedAttempts, 12); // 1 groups[0], 1 historic[0], 10 historic[1] pages

        DoFullScan(env, failedAttempts, true);
        UNIT_ASSERT_VALUES_EQUAL(failedAttempts, 12); // 1 groups[0], 1 historic[0], 10 historic[1] pages
    }

    Y_UNIT_TEST(TestNonStickyGroup_BTreeIndex) {
        TMyEnvBase env;
        TRowsModel rows;

        SetupEnvironment(env, true);

        env.FireDummyTablet(ui32(NFake::TDummy::EFlg::Comp));
        ZeroSharedCache(env);

        env.SendSync(rows.MakeScheme(new TCompactionPolicy(), true));

        // 1 historic[0] + 10 historic[1] pages
        env.SendSync(rows.VersionTo(TRowVersion(1, 10)).RowTo(0).MakeRows(70, 950));

        // 1 groups[0] + 10 groups[1] pages
        env.SendSync(rows.VersionTo(TRowVersion(2, 20)).RowTo(0).MakeRows(70, 950));

        env.SendSync(new NFake::TEvCompact(TRowsModel::TableId));
        env.WaitFor<NFake::TEvCompacted>();

        int failedAttempts = 0;
        DoFullScan(env, failedAttempts);
        UNIT_ASSERT_VALUES_EQUAL(failedAttempts, 13); // index root nodes, 1 groups[0], 1 historic[0], 10 historic[1] pages

        // restart tablet
        env.SendSync(new TEvents::TEvPoison, false, true);
        env.FireDummyTablet(ui32(NFake::TDummy::EFlg::Comp));

        DoFullScan(env, failedAttempts, true);
        UNIT_ASSERT_VALUES_EQUAL(failedAttempts, 13); // index root nodes, 1 groups[0], 1 historic[0], 10 historic[1] pages

        DoFullScan(env, failedAttempts, true);
        UNIT_ASSERT_VALUES_EQUAL(failedAttempts, 13); // index root nodes, 1 groups[0], 1 historic[0], 10 historic[1] pages
    }

    Y_UNIT_TEST(TestStickyMain) {
        TMyEnvBase env;
        TRowsModel rows;

        SetupEnvironment(env);

        env.FireDummyTablet(ui32(NFake::TDummy::EFlg::Comp));
        ZeroSharedCache(env);

        env.SendSync(rows.MakeScheme(new TCompactionPolicy(), true));
        env.SendSync(new NFake::TEvExecute{ new TTxKeepFamilyInMemory(0) });

        // 1 historic[0] + 10 historic[1] pages
        env.SendSync(rows.VersionTo(TRowVersion(1, 10)).RowTo(0).MakeRows(70, 950));

        // 1 groups[0] + 10 groups[1] pages
        env.SendSync(rows.VersionTo(TRowVersion(2, 20)).RowTo(0).MakeRows(70, 950));

        env.SendSync(new NFake::TEvCompact(TRowsModel::TableId));
        env.WaitFor<NFake::TEvCompacted>();

        int failedAttempts = 0;
        DoFullScan(env, failedAttempts);
        UNIT_ASSERT_VALUES_EQUAL(failedAttempts, 10); // 10 historic[1] pages

        // restart tablet
        env.SendSync(new TEvents::TEvPoison, false, true);
        env.FireDummyTablet(ui32(NFake::TDummy::EFlg::Comp));

        // should have the same behaviour
        DoFullScan(env, failedAttempts, true);
        UNIT_ASSERT_VALUES_EQUAL(failedAttempts, 10);
    }

    Y_UNIT_TEST(TestStickyMain_BTreeIndexV2) {
        TMyEnvBase env;
        TRowsModel rows;

        SetupEnvironment(env, false, true);

        env.FireDummyTablet(ui32(NFake::TDummy::EFlg::Comp));
        ZeroSharedCache(env);

        env.SendSync(rows.MakeScheme(new TCompactionPolicy(), true));
        env.SendSync(new NFake::TEvExecute{ new TTxKeepFamilyInMemory(0) });

        env.SendSync(rows.VersionTo(TRowVersion(1, 10)).RowTo(0).MakeRows(70, 950));
        env.SendSync(rows.VersionTo(TRowVersion(2, 20)).RowTo(0).MakeRows(70, 950));

        env.SendSync(new NFake::TEvCompact(TRowsModel::TableId));
        env.WaitFor<NFake::TEvCompacted>();

        int failedAttempts = 0;
        DoFullScan(env, failedAttempts);
        UNIT_ASSERT_VALUES_EQUAL(failedAttempts, 10); // only the non-sticky alternate data pages

        env.SendSync(new TEvents::TEvPoison, false, true);
        env.FireDummyTablet(ui32(NFake::TDummy::EFlg::Comp));

        DoFullScan(env, failedAttempts, true);
        UNIT_ASSERT_VALUES_EQUAL(failedAttempts, 10);
    }

    Y_UNIT_TEST(TestStickyAlt_FlatIndex) {
        TMyEnvBase env;
        TRowsModel rows;

        SetupEnvironment(env, false);

        env.FireDummyTablet(ui32(NFake::TDummy::EFlg::Comp));
        ZeroSharedCache(env);

        env.SendSync(rows.MakeScheme(new TCompactionPolicy(), true));

        env.SendSync(new NFake::TEvExecute{ new TTxKeepFamilyInMemory(TRowsModel::AltFamilyId) });

        // 1 historic[0] + 10 historic[1] pages
        env.SendSync(rows.VersionTo(TRowVersion(1, 10)).RowTo(0).MakeRows(70, 950));

        // 1 groups[0] + 10 groups[1] pages
        env.SendSync(rows.VersionTo(TRowVersion(2, 20)).RowTo(0).MakeRows(70, 950));

        env.SendSync(new NFake::TEvCompact(TRowsModel::TableId));
        env.WaitFor<NFake::TEvCompacted>();

        int failedAttempts = 0;
        DoFullScan(env, failedAttempts);
        UNIT_ASSERT_VALUES_EQUAL(failedAttempts, 2); // 1 groups[0], 1 historic[0], 3 index pages are sticky

        // restart tablet
        env.SendSync(new TEvents::TEvPoison, false, true);
        env.FireDummyTablet(ui32(NFake::TDummy::EFlg::Comp));

        DoFullScan(env, failedAttempts, true);
        UNIT_ASSERT_VALUES_EQUAL(failedAttempts, 2); // 1 groups[0], 1 historic[0], 3 index pages are sticky

        DoFullScan(env, failedAttempts, true);
        UNIT_ASSERT_VALUES_EQUAL(failedAttempts, 2); // 1 groups[0], 1 historic[0], 3 index pages are sticky
    }

    Y_UNIT_TEST(TestStickyAlt_BTreeIndex) {
        TMyEnvBase env;
        TRowsModel rows;

        SetupEnvironment(env, true);

        env.FireDummyTablet(ui32(NFake::TDummy::EFlg::Comp));
        ZeroSharedCache(env);

        env.SendSync(rows.MakeScheme(new TCompactionPolicy(), true));

        env.SendSync(new NFake::TEvExecute{ new TTxKeepFamilyInMemory(TRowsModel::AltFamilyId) });

        // 1 historic[0] + 10 historic[1] pages
        env.SendSync(rows.VersionTo(TRowVersion(1, 10)).RowTo(0).MakeRows(70, 950));

        // 1 groups[0] + 10 groups[1] pages
        env.SendSync(rows.VersionTo(TRowVersion(2, 20)).RowTo(0).MakeRows(70, 950));

        env.SendSync(new NFake::TEvCompact(TRowsModel::TableId));
        env.WaitFor<NFake::TEvCompacted>();

        int failedAttempts = 0;
        DoFullScan(env, failedAttempts);
        UNIT_ASSERT_VALUES_EQUAL(failedAttempts, 3); // index root nodes, 1 groups[0], 1 historic[0]

        // restart tablet
        env.SendSync(new TEvents::TEvPoison, false, true);
        env.FireDummyTablet(ui32(NFake::TDummy::EFlg::Comp));

        DoFullScan(env, failedAttempts, true);
        UNIT_ASSERT_VALUES_EQUAL(failedAttempts, 3); // index root nodes, 1 groups[0], 1 historic[0]

        DoFullScan(env, failedAttempts, true);
        UNIT_ASSERT_VALUES_EQUAL(failedAttempts, 3); // index root nodes, 1 groups[0], 1 historic[0]
    }

    Y_UNIT_TEST(TestStickyAlt_BTreeIndexV2) {
        TMyEnvBase env;
        TRowsModel rows;

        SetupEnvironment(env, false, true);

        // The sticky family is not the main one: the cache-side walk enumerates its pages, and its tree,
        // which lives in the main collection, is handed over as well.
        bool stickyIndexPageRequested = false;
        bool stickyDataPageRequested = false;
        auto stickyObserver = env->AddObserver<NSharedCache::TEvRequest>([&](const auto& ev) {
            if (ev->Cookie != ui64(NSharedCache::ERequestTypeCookie::StickyPages)) {
                return;
            }
            for (const auto& location : ev->Get()->Pages) {
                stickyIndexPageRequested |= location.Type == NTable::NPage::EPage::BTreeIndexV2;
                stickyDataPageRequested |= location.Type == NTable::NPage::EPage::DataPage;
            }
        });

        env.FireDummyTablet(ui32(NFake::TDummy::EFlg::Comp));
        ZeroSharedCache(env);

        env.SendSync(rows.MakeScheme(new TCompactionPolicy(), true));

        env.SendSync(new NFake::TEvExecute{ new TTxKeepFamilyInMemory(TRowsModel::AltFamilyId) });

        // 1 historic[0] + 10 historic[1] pages
        env.SendSync(rows.VersionTo(TRowVersion(1, 10)).RowTo(0).MakeRows(70, 950));

        // 1 groups[0] + 10 groups[1] pages
        env.SendSync(rows.VersionTo(TRowVersion(2, 20)).RowTo(0).MakeRows(70, 950));

        env.SendSync(new NFake::TEvCompact(TRowsModel::TableId));
        env.WaitFor<NFake::TEvCompacted>();

        UNIT_ASSERT(stickyIndexPageRequested);
        UNIT_ASSERT(stickyDataPageRequested);

        int failedAttempts = 0;
        DoFullScan(env, failedAttempts);
        UNIT_ASSERT_VALUES_EQUAL(failedAttempts, 2); // 1 groups[0], 1 historic[0]

        // restart tablet
        env.SendSync(new TEvents::TEvPoison, false, true);
        env.FireDummyTablet(ui32(NFake::TDummy::EFlg::Comp));

        DoFullScan(env, failedAttempts, true);
        UNIT_ASSERT_VALUES_EQUAL(failedAttempts, 2); // 1 groups[0], 1 historic[0]

        DoFullScan(env, failedAttempts, true);
        UNIT_ASSERT_VALUES_EQUAL(failedAttempts, 2); // 1 groups[0], 1 historic[0]
    }

    Y_UNIT_TEST(TestStickyAlt_BTreeIndexV2WarmCache) {
        TMyEnvBase env;
        TRowsModel rows;

        SetupEnvironment(env, false, true);

        // The same as TestStickyAlt_BTreeIndexV2, but the tree is already resident when the walk runs.
        bool stickyIndexPageRequested = false;
        bool stickyDataPageRequested = false;
        auto stickyObserver = env->AddObserver<NSharedCache::TEvRequest>([&](const auto& ev) {
            if (ev->Cookie != ui64(NSharedCache::ERequestTypeCookie::StickyPages)) {
                return;
            }
            for (const auto& location : ev->Get()->Pages) {
                stickyIndexPageRequested |= location.Type == NTable::NPage::EPage::BTreeIndexV2;
                stickyDataPageRequested |= location.Type == NTable::NPage::EPage::DataPage;
            }
        });

        env.FireDummyTablet(ui32(NFake::TDummy::EFlg::Comp));
        SetSharedCacheSize(env, 8_MB);

        env.SendSync(rows.MakeScheme(new TCompactionPolicy(), true));

        env.SendSync(new NFake::TEvExecute{ new TTxKeepFamilyInMemory(TRowsModel::AltFamilyId) });

        // 1 historic[0] + 10 historic[1] pages
        env.SendSync(rows.VersionTo(TRowVersion(1, 10)).RowTo(0).MakeRows(70, 950));

        // 1 groups[0] + 10 groups[1] pages
        env.SendSync(rows.VersionTo(TRowVersion(2, 20)).RowTo(0).MakeRows(70, 950));

        env.SendSync(new NFake::TEvCompact(TRowsModel::TableId));
        env.WaitFor<NFake::TEvCompacted>();

        UNIT_ASSERT(stickyIndexPageRequested);
        UNIT_ASSERT(stickyDataPageRequested);

        int failedAttempts = 0;
        DoFullScan(env, failedAttempts);
        UNIT_ASSERT_VALUES_EQUAL(failedAttempts, 0); // the warm cache still holds the non-sticky pages
    }

    Y_UNIT_TEST(TestStickyAlt_BTreeIndexV2Reattach) {
        TMyEnvBase env;
        TRowsModel rows;

        SetupEnvironment(env, false, true);

        // One alter enables both modes, which seeds the same walk from two places at once.
        bool indexPagesRequested = false;
        bool repeatedIndexPage = false;
        THashSet<NTable::NPage::TPageOffset> requestedIndexPages;
        auto stickyObserver = env->AddObserver<NSharedCache::TEvRequest>([&](const auto& ev) {
            if (ev->Cookie != ui64(NSharedCache::ERequestTypeCookie::StickyPages)) {
                return;
            }
            for (const auto& location : ev->Get()->Pages) {
                if (location.Type != NTable::NPage::EPage::BTreeIndexV2) {
                    continue;
                }
                indexPagesRequested = true;
                repeatedIndexPage |= !requestedIndexPages.insert(location.Offset).second;
            }
        });

        env.FireDummyTablet(ui32(NFake::TDummy::EFlg::Comp));
        SetSharedCacheSize(env, 8_MB);

        env.SendSync(rows.MakeScheme(new TCompactionPolicy(), true));

        // 1 historic[0] + 10 historic[1] pages
        env.SendSync(rows.VersionTo(TRowVersion(1, 10)).RowTo(0).MakeRows(70, 950));

        // 1 groups[0] + 10 groups[1] pages
        env.SendSync(rows.VersionTo(TRowVersion(2, 20)).RowTo(0).MakeRows(70, 950));

        env.SendSync(new NFake::TEvCompact(TRowsModel::TableId));
        env.WaitFor<NFake::TEvCompacted>();

        env.SendSync(new NFake::TEvExecute{ new TTxMakeFamilyStickyInMemory(TRowsModel::AltFamilyId) });

        int failedAttempts = 0;
        DoFullScan(env, failedAttempts, true);

        UNIT_ASSERT(indexPagesRequested);
        UNIT_ASSERT(!repeatedIndexPage);
    }

    Y_UNIT_TEST(TestStickyAlt_BTreeIndexV2FollowerPromotion) {
        TMyEnvBase env;
        TRowsModel rows;
        SetupEnvironment(env, false, true);

        TActorId leaderExecutor;
        auto leaderAttach = env->AddObserver<NSharedCache::TEvAttach>([&](const auto& ev) {
            leaderExecutor = ev->Sender;
        });
        env.FireTablet(env.Edge, env.Tablet, [&env](const TActorId& tablet, TTabletStorageInfo* info) {
            return new TTestFlatTablet(env.Edge, tablet, info);
        });
        env.WaitForWakeUp();
        env.SendSync(rows.MakeScheme(new TCompactionPolicy(), true));
        env.SendSync(new NFake::TEvExecute{ new TTxKeepFamilyInMemory(TRowsModel::AltFamilyId) });
        env.SendSync(rows.VersionTo(TRowVersion(1, 10)).RowTo(0).MakeRows(70, 950));
        env.SendSync(rows.VersionTo(TRowVersion(2, 20)).RowTo(0).MakeRows(70, 950));
        env.SendSync(new NFake::TEvCompact(TRowsModel::TableId));
        env.WaitFor<NFake::TEvCompacted>();
        UNIT_ASSERT(leaderExecutor);
        leaderAttach.Remove();

        TActorId followerSysActor;
        TActorId followerExecutor;
        auto followerBoot = env->AddObserver<TEvTablet::TEvFBoot>([&](const auto& ev) {
            followerSysActor = ev->Sender;
        });
        THashMap<TLogoBlobID, TVector<NSharedCache::TEvAttach::TBtreeSeed>> originalSeeds;
        bool promoted = false;
        bool identicalSeedsReattached = false;
        auto followerAttach = env->AddObserver<NSharedCache::TEvAttach>([&](const auto& ev) {
            if (ev->Sender == leaderExecutor || ev->Get()->BtreeSeeds.empty()) {
                return;
            }
            followerExecutor = ev->Sender;
            const auto collectionId = ev->Get()->PageCollection->Label();
            if (!promoted) {
                originalSeeds[collectionId] = ev->Get()->BtreeSeeds;
            } else {
                UNIT_ASSERT(originalSeeds.at(collectionId) == ev->Get()->BtreeSeeds);
                identicalSeedsReattached = true;
            }
        });
        TBlockEvents<NSharedCache::TEvStickyCollectionPages> blockedSticky(env.Env, [&](const auto& ev) {
            return ev->GetRecipientRewrite() != leaderExecutor;
        });
        env.FireFollower(env.Edge, env.Tablet, [&env](const TActorId& tablet, TTabletStorageInfo* info) {
            return new TTestFlatTablet(env.Edge, tablet, info);
        }, 1);
        env.WaitForWakeUp();
        env->WaitFor("follower sticky notifications", [&] {
            return !blockedSticky.empty();
        }, TDuration::Seconds(5));
        env->SimulateSleep(TDuration::MilliSeconds(1));
        UNIT_ASSERT(followerExecutor);

        THashMap<TLogoBlobID, THashSet<NTable::NPage::TPageOffset>> missingPages;
        bool hasIndexPages = false;
        bool hasDataPages = false;
        for (const auto& ev : blockedSticky) {
            for (const auto& location : ev->Get()->Locations) {
                missingPages[ev->Get()->CollectionId].insert(location.Offset);
                hasIndexPages |= location.Type == NTable::NPage::EPage::BTreeIndexV2;
                hasDataPages |= location.Type == NTable::NPage::EPage::DataPage;
            }
        }
        UNIT_ASSERT(hasIndexPages && hasDataPages);

        env.SendSync(new TEvents::TEvPoison, false, true);
        env.WaitForGone();
        TBlockEvents<TEvBlobStorage::TEvGetResult> blockedBootReads(env.Env, [&](const auto& ev) {
            return ev->GetRecipientRewrite() == followerExecutor;
        });
        promoted = true;
        NFake::TStarter starter;
        auto* promote = new TEvTablet::TEvPromoteToLeader(0, starter.MakeTabletInfo(env.Tablet, env.StorageGroupCount));
        env->Send(new IEventHandle(followerSysActor, followerSysActor, promote), 0, true);
        env->WaitFor("promotion boot reads", [&] {
            return !blockedBootReads.empty();
        }, TDuration::Seconds(5));

        ui32 stickyRequests = 0;
        auto stickyRequest = env->AddObserver<NSharedCache::TEvRequest>([&](const auto& ev) {
            if (ev->Sender == followerExecutor && ev->Cookie == ui64(NSharedCache::ERequestTypeCookie::StickyPages)) {
                ++stickyRequests;
            }
        });
        // Deliver the old notifications while boot is paused: StateBoot discards them.
        blockedSticky.Stop().Unblock();
        env->SimulateSleep(TDuration::MilliSeconds(1));
        UNIT_ASSERT_VALUES_EQUAL(stickyRequests, 0);
        UNIT_ASSERT(!identicalSeedsReattached);

        auto stickyResult = env->AddObserver<NSharedCache::TEvResult>([&](const auto& ev) {
            if (ev->GetRecipientRewrite() != followerExecutor ||
                ev->Cookie != ui64(NSharedCache::ERequestTypeCookie::StickyPages)) {
                return;
            }
            UNIT_ASSERT_VALUES_EQUAL(ev->Get()->Status, NKikimrProto::OK);
            auto it = missingPages.find(ev->Get()->PageCollection->Label());
            if (it != missingPages.end()) {
                for (const auto& page : ev->Get()->Pages) {
                    it->second.erase(page.Offset);
                }
                if (it->second.empty()) {
                    missingPages.erase(it);
                }
            }
        });
        blockedBootReads.Stop().Unblock();
        env.WaitForWakeUp();
        env->WaitFor("replayed sticky index and data pages", [&] {
            return missingPages.empty();
        }, TDuration::Seconds(5));
        UNIT_ASSERT(identicalSeedsReattached);

        // With shared cache capacity removed, only the two non-sticky main data pages may fault.
        SetSharedCacheSize(env, 0);
        WakeupSharedCache(env);
        int failedAttempts = 0;
        DoFullScan(env, failedAttempts, true);
        UNIT_ASSERT_VALUES_EQUAL(failedAttempts, 2);
    }

    Y_UNIT_TEST(TestSticky_BTreeIndexV2OnePagePart) {
        TMyEnvBase env;
        TRowsModel rows;

        SetupEnvironment(env, false, true);

        env.FireDummyTablet(ui32(NFake::TDummy::EFlg::Comp));
        ZeroSharedCache(env);

        env.SendSync(rows.MakeScheme(new TCompactionPolicy()));

        // A single row: the group has one data page and no index level, so the tree's root is that page
        // and the walk has to hand over that data page.
        env.SendSync(rows.VersionTo(TRowVersion(1, 1)).RowTo(0).MakeRows(1, 950));

        env.SendSync(new NFake::TEvCompact(TRowsModel::TableId));
        env.WaitFor<NFake::TEvCompacted>();

        env.SendSync(new NFake::TEvExecute{ new TTxKeepFamilyInMemory(0) });

        int failedAttempts = 0;
        DoFullScan(env, failedAttempts);
        UNIT_ASSERT_VALUES_EQUAL(failedAttempts, 0);

        // restart tablet
        env.SendSync(new TEvents::TEvPoison, false, true);
        env.FireDummyTablet(ui32(NFake::TDummy::EFlg::Comp));

        DoFullScan(env, failedAttempts, true);
        UNIT_ASSERT_VALUES_EQUAL(failedAttempts, 0);
    }

    Y_UNIT_TEST(TestStickyAll) {
        TMyEnvBase env;
        TRowsModel rows;

        SetupEnvironment(env);

        env.FireDummyTablet(ui32(NFake::TDummy::EFlg::Comp));
        ZeroSharedCache(env);

        env.SendSync(rows.MakeScheme(new TCompactionPolicy(), true));
        env.SendSync(new NFake::TEvExecute{ new TTxKeepFamilyInMemory(0) });
        env.SendSync(new NFake::TEvExecute{ new TTxKeepFamilyInMemory(TRowsModel::AltFamilyId) });

        // 1 historic[0] + 10 historic[1] pages
        env.SendSync(rows.VersionTo(TRowVersion(1, 10)).RowTo(0).MakeRows(70, 950));

        // 1 groups[0] + 10 groups[1] pages
        env.SendSync(rows.VersionTo(TRowVersion(2, 20)).RowTo(0).MakeRows(70, 950));

        env.SendSync(new NFake::TEvCompact(TRowsModel::TableId));
        env.WaitFor<NFake::TEvCompacted>();

        int failedAttempts = 0;
        DoFullScan(env, failedAttempts);
        UNIT_ASSERT_VALUES_EQUAL(failedAttempts, 0);

        // restart tablet
        env.SendSync(new TEvents::TEvPoison, false, true);
        env.FireDummyTablet(ui32(NFake::TDummy::EFlg::Comp));

        // should have the same behaviour
        DoFullScan(env, failedAttempts, true);
        UNIT_ASSERT_VALUES_EQUAL(failedAttempts, 0);
    }

    Y_UNIT_TEST(TestAlterAddFamilySticky) {
        TMyEnvBase env;
        TRowsModel rows;

        SetupEnvironment(env);

        env.FireDummyTablet(ui32(NFake::TDummy::EFlg::Comp));
        ZeroSharedCache(env);

        env.SendSync(rows.MakeScheme(new TCompactionPolicy()));

        // 10 historic[0] pages
        env.SendSync(rows.VersionTo(TRowVersion(1, 10)).RowTo(0).MakeRows(70, 950));

        // 10 groups[0] pages
        env.SendSync(rows.VersionTo(TRowVersion(2, 20)).RowTo(0).MakeRows(70, 950));

        env.SendSync(new NFake::TEvCompact(TRowsModel::TableId));
        env.WaitFor<NFake::TEvCompacted>();

        // add family, old parts won't have it
        env.SendSync(new NFake::TEvExecute{ new TTxAddFamily() });
        env.SendSync(new NFake::TEvExecute{ new TTxKeepFamilyInMemory(0) });
        env.SendSync(new NFake::TEvExecute{ new TTxKeepFamilyInMemory(TRowsModel::AltFamilyId) });

        int failedAttempts = 0;
        DoFullScan(env, failedAttempts);
        UNIT_ASSERT_VALUES_EQUAL(failedAttempts, 0); // parts become sticky soon after it's enabled

        // restart tablet
        env.SendSync(new TEvents::TEvPoison, false, true);
        env.FireDummyTablet(ui32(NFake::TDummy::EFlg::Comp));

        DoFullScan(env, failedAttempts, true);
        UNIT_ASSERT_VALUES_EQUAL(failedAttempts, 0); // all old columns were made sticky, load them on start
    }

    Y_UNIT_TEST(TestAlterAddFamilyPartiallySticky) {
        TMyEnvBase env;
        TRowsModel rows;

        SetupEnvironment(env);

        env.FireDummyTablet(ui32(NFake::TDummy::EFlg::Comp));
        ZeroSharedCache(env);

        env.SendSync(rows.MakeScheme(new TCompactionPolicy()));

        // 10 historic[0] pages
        env.SendSync(rows.VersionTo(TRowVersion(1, 10)).RowTo(0).MakeRows(70, 950));

        // 10 groups[0] pages
        env.SendSync(rows.VersionTo(TRowVersion(2, 20)).RowTo(0).MakeRows(70, 950));

        env.SendSync(new NFake::TEvCompact(TRowsModel::TableId));
        env.WaitFor<NFake::TEvCompacted>();

        // add family, old parts won't have it
        env.SendSync(new NFake::TEvExecute{ new TTxAddFamily() });
        env.SendSync(new NFake::TEvExecute{ new TTxKeepFamilyInMemory(0) });

        int failedAttempts = 0;
        DoFullScan(env, failedAttempts);
        UNIT_ASSERT_VALUES_EQUAL(failedAttempts, 0); // parts become sticky soon after it's enabled

        // restart tablet
        env.SendSync(new TEvents::TEvPoison, false, true);
        env.FireDummyTablet(ui32(NFake::TDummy::EFlg::Comp));

        DoFullScan(env, failedAttempts, true);
        UNIT_ASSERT_VALUES_EQUAL(failedAttempts, 0); // if at least one family of a group is for memory load it
    }

    struct TTxKeepFamilyOnDisk : public ITransaction {
        ui32 Family;

        TTxKeepFamilyOnDisk(ui32 family)
            : Family(family)
        { }

        bool Execute(TTransactionContext &txc, const TActorContext &) override
        {
            using namespace NTable::NPage;

            txc.DB.Alter().SetFamilyCache(TRowsModel::TableId, Family, ECache::None);

            return true;
        }

        void Complete(const TActorContext &ctx) override
        {
            ctx.Send(ctx.SelfID, new NFake::TEvReturn);
        }
    };

    struct TTxCachingFamily : public ITransaction {
        using ECacheMode = NSharedCache::ECacheMode;

        ui32 Family;
        ECacheMode CacheMode;

        TTxCachingFamily(ui32 family, ECacheMode cacheMode)
            : Family(family)
            , CacheMode(cacheMode)
        { }

        bool Execute(TTransactionContext &txc, const TActorContext &) override
        {
            txc.DB.Alter().SetFamilyCacheMode(TRowsModel::TableId, Family, CacheMode);

            return true;
        }

        void Complete(const TActorContext &ctx) override
        {
            ctx.Send(ctx.SelfID, new NFake::TEvReturn);
        }
    };

    Y_UNIT_TEST(TestAlterRemoveFamilySticky) {
        TMyEnvBase env;
        TRowsModel rows;

        SetupEnvironment(env, false, true);

        // A part that stops being sticky is walked again, but its tree must not stay pinned with it.
        bool stickyIndexPageRequested = false;
        auto stickyObserver = env->AddObserver<NSharedCache::TEvRequest>([&](const auto& ev) {
            if (ev->Cookie != ui64(NSharedCache::ERequestTypeCookie::StickyPages)) {
                return;
            }
            for (const auto& location : ev->Get()->Pages) {
                stickyIndexPageRequested |= location.Type == NTable::NPage::EPage::BTreeIndexV2;
            }
        });

        bool unstickySeeds = false;
        auto attachObserver = env->AddObserver<NSharedCache::TEvAttach>([&](const auto& ev) {
            for (const auto& seed : ev->Get()->BtreeSeeds) {
                unstickySeeds |= !seed.Sticky;
            }
        });

        env.FireDummyTablet(ui32(NFake::TDummy::EFlg::Comp));
        SetSharedCacheSize(env, 8_MB);

        env.SendSync(rows.MakeScheme(new TCompactionPolicy()));

        // 10 historic pages followed by 10 current pages
        env.SendSync(rows.VersionTo(TRowVersion(1, 10)).RowTo(0).MakeRows(70, 950));
        env.SendSync(rows.VersionTo(TRowVersion(2, 20)).RowTo(0).MakeRows(70, 950));

        env.SendSync(new NFake::TEvCompact(TRowsModel::TableId));
        env.WaitFor<NFake::TEvCompacted>();

        // Sticky and in memory at once: the walk pins the tree and preloads the pages it walks.
        env.SendSync(new NFake::TEvExecute{ new TTxKeepFamilyInMemory(0) });
        env.SendSync(new NFake::TEvExecute{ new TTxCachingFamily(0, ECacheMode::TryKeepInMemory) });
        UNIT_ASSERT(stickyIndexPageRequested);

        // The family stops being sticky, the in-memory mode stays, so the next attach re-seeds the walk.
        env.SendSync(new NFake::TEvExecute{ new TTxKeepFamilyOnDisk(0) });
        stickyIndexPageRequested = false;
        unstickySeeds = false;

        env.SendSync(new TEvents::TEvPoison, false, true);
        env.FireDummyTablet(ui32(NFake::TDummy::EFlg::Comp));

        int failedAttempts = 0;
        DoFullScan(env, failedAttempts, true);

        UNIT_ASSERT(unstickySeeds);
        UNIT_ASSERT(!stickyIndexPageRequested);
    }
}

Y_UNIT_TEST_SUITE(TFlatTableExecutor_TryKeepInMemory) {
    using EReady = NTable::EReady;
    using ENext = NTable::ENext;

    struct TTxFullScan : public ITransaction {
        int& FailedAttempts;

        TTxFullScan(int& failedAttempts)
            : FailedAttempts(failedAttempts)
        {
            FailedAttempts = 0;
        }

        bool Execute(TTransactionContext &txc, const TActorContext &) override
        {
            TVector<NTable::TTag> tags{ { TRowsModel::ColumnKeyId, TRowsModel::ColumnValueId } };

            auto iter = txc.DB.IterateRange(TRowsModel::TableId, { }, tags, {2, 0});
            while (iter->Next(ENext::Data) == EReady::Data) {
                // iterate over all rows
            }

            if (iter->Last() != EReady::Page) {
                return true;
            }
            FailedAttempts++;
            return false;
        }

        void Complete(const TActorContext &ctx) override
        {
            ctx.Send(ctx.SelfID, new NFake::TEvReturn);
        }
    };

    struct TTxCachingFamily : public ITransaction {
        using ECacheMode = NSharedCache::ECacheMode;

        ui32 Family;
        ECacheMode CacheMode;

        TTxCachingFamily(ui32 family, ECacheMode cacheMode)
            : Family(family)
            , CacheMode(cacheMode)
        {}

        bool Execute(TTransactionContext &txc, const TActorContext &) override {
            txc.DB.Alter().SetFamilyCacheMode(TRowsModel::TableId, Family, CacheMode);

            return true;
        }

        void Complete(const TActorContext &ctx) override
        {
            ctx.Send(ctx.SelfID, new NFake::TEvReturn);
        }
    };

    struct TTxAddFamily : public ITransaction {
        bool Execute(TTransactionContext &txc, const TActorContext &) override
        {
            using namespace NTable::NPage;

            txc.DB.Alter()
                .AddFamily(TRowsModel::TableId, TRowsModel::AltFamilyId, 0)
                .AddColumnToFamily(TRowsModel::TableId, TRowsModel::ColumnValueId, TRowsModel::AltFamilyId);

            return true;
        }

        void Complete(const TActorContext &ctx) override
        {
            ctx.Send(ctx.SelfID, new NFake::TEvReturn);
        }
    };

    void RestartAndClearCache(TMyEnvBase& env, ui64 memoryLimit = Max<ui64>()) {
        env.SendSync(new TEvents::TEvPoison, false, true);
        SetSharedCacheSize(env, 0_MB);
        SetSharedCacheSize(env, memoryLimit);
        env.FireDummyTablet(ui32(NFake::TDummy::EFlg::Comp));
    }

    void DoFullScan(TMyEnvBase& env, int& failedAttempts, bool retry = false) {
        env.SendSync(new NFake::TEvExecute{ new TTxFullScan(failedAttempts) }, retry);

        WakeupSharedCache(env);
    }

    void SetupEnvironment(TMyEnvBase &env, std::optional<bool> bTreeIndex = {}, bool bTreeIndexV2 = false) {
        env->SetLogPriority(NKikimrServices::TABLET_SAUSAGECACHE, NActors::NLog::PRI_TRACE);
        env->SetLogPriority(NKikimrServices::TABLET_EXECUTOR, NActors::NLog::PRI_TRACE);

        if (bTreeIndex.has_value()) {
            auto &appData = env->GetAppData();
            appData.FeatureFlags.SetEnableLocalDBBtreeIndex(bTreeIndex.value());
            appData.FeatureFlags.SetEnableLocalDBFlatIndex(!bTreeIndex.value());
            appData.FeatureFlags.SetEnableLocalDBBtreeIndexV2(bTreeIndexV2);
        }
    }

    Y_UNIT_TEST(TestOnceSharedCache) {
        TMyEnvBase env;
        TRowsModel rows;

        SetupEnvironment(env);
        env.FireDummyTablet(ui32(NFake::TDummy::EFlg::Comp));
        SetSharedCacheSize(env, 8_MB);
        auto cacheCounters = GetSharedPageCounters(env);

        env.SendSync(rows.MakeScheme(new TCompactionPolicy()));
        env.SendSync(new NFake::TEvExecute{ new TTxCachingFamily(0, ECacheMode::Regular) });

        // 10 history pages
        env.SendSync(rows.VersionTo(TRowVersion(1, 10)).RowTo(0).MakeRows(70, 950));

        // 10 data pages
        env.SendSync(rows.VersionTo(TRowVersion(2, 20)).RowTo(0).MakeRows(70, 950));

        env.SendSync(new NFake::TEvCompact(TRowsModel::TableId));
        env.WaitFor<NFake::TEvCompacted>();

        int failedAttempts = 0;
        DoFullScan(env, failedAttempts);
        UNIT_ASSERT_VALUES_EQUAL(failedAttempts, 0); // should be cached
        UNIT_ASSERT_VALUES_EQUAL(cacheCounters->CacheMissPages->Val(), 0);
        UNIT_ASSERT_VALUES_EQUAL(cacheCounters->CacheMissInMemoryPages->Val(), 0);

        // restart tablet
        RestartAndClearCache(env, 8_MB);
        UNIT_ASSERT_VALUES_EQUAL(cacheCounters->CacheMissPages->Val(), 4); // cache misses before preloading

        // should not be preloaded in private cache
        DoFullScan(env, failedAttempts, true);
        UNIT_ASSERT_VALUES_EQUAL(failedAttempts, 20);
        UNIT_ASSERT_VALUES_EQUAL(cacheCounters->CacheMissPages->Val(), 24);
        UNIT_ASSERT_VALUES_EQUAL(cacheCounters->CacheMissInMemoryPages->Val(), 0);
    }

    Y_UNIT_TEST(TestTryKeepInMemory) {
        TMyEnvBase env;
        TRowsModel rows;

        SetupEnvironment(env);
        env.FireDummyTablet(ui32(NFake::TDummy::EFlg::Comp));
        SetSharedCacheSize(env, 8_MB);
        auto cacheCounters = GetSharedPageCounters(env);

        env.SendSync(rows.MakeScheme(new TCompactionPolicy()));
        env.SendSync(new NFake::TEvExecute{ new TTxCachingFamily(0, ECacheMode::TryKeepInMemory) });

        // 10 history pages
        env.SendSync(rows.VersionTo(TRowVersion(1, 10)).RowTo(0).MakeRows(70, 950));

        // 10 data pages
        env.SendSync(rows.VersionTo(TRowVersion(2, 20)).RowTo(0).MakeRows(70, 950));

        env.SendSync(new NFake::TEvCompact(TRowsModel::TableId));
        env.WaitFor<NFake::TEvCompacted>();

        int failedAttempts = 0;
        DoFullScan(env, failedAttempts);
        UNIT_ASSERT_VALUES_EQUAL(failedAttempts, 0);
        UNIT_ASSERT_VALUES_EQUAL(cacheCounters->CacheMissPages->Val(), 0);
        UNIT_ASSERT_VALUES_EQUAL(cacheCounters->CacheMissInMemoryPages->Val(), 0);

        // restart tablet
        RestartAndClearCache(env, 8_MB);
        UNIT_ASSERT_VALUES_EQUAL(cacheCounters->CacheMissPages->Val(), 4); // cache misses before preloading

        // should be preloaded
        DoFullScan(env, failedAttempts, true);
        UNIT_ASSERT_VALUES_EQUAL(failedAttempts, 0);
        UNIT_ASSERT_VALUES_EQUAL(cacheCounters->CacheMissPages->Val(), 4); // should be no more cache misses
        UNIT_ASSERT_VALUES_EQUAL(cacheCounters->CacheMissInMemoryPages->Val(), 0);
    }

    Y_UNIT_TEST(TestTryKeepInMemory_BTreeIndexV2History) {
        TMyEnvBase env;
        TRowsModel rows;

        SetupEnvironment(env, false, true);

        env.FireDummyTablet(ui32(NFake::TDummy::EFlg::Comp));
        // a zeroed shared cache would evict the best-effort (non-sticky) pages before the scan
        SetSharedCacheSize(env, 8_MB);
        auto cacheCounters = GetSharedPageCounters(env);

        env.SendSync(rows.MakeScheme(new TCompactionPolicy()));
        env.SendSync(new NFake::TEvExecute{ new TTxCachingFamily(0, ECacheMode::TryKeepInMemory) });

        // 10 historic pages followed by 10 current pages.
        env.SendSync(rows.VersionTo(TRowVersion(1, 10)).RowTo(0).MakeRows(70, 950));
        env.SendSync(rows.VersionTo(TRowVersion(2, 20)).RowTo(0).MakeRows(70, 950));

        env.SendSync(new NFake::TEvCompact(TRowsModel::TableId));
        env.WaitFor<NFake::TEvCompacted>();

        int failedAttempts = 0;
        DoFullScan(env, failedAttempts);
        UNIT_ASSERT_VALUES_EQUAL(failedAttempts, 0);
        // the part was just written, so nothing had to be read from storage
        UNIT_ASSERT_VALUES_EQUAL(cacheCounters->CacheMissPages->Val(), 0);

        // restart tablet
        RestartAndClearCache(env, 8_MB);
        const ui64 bootMisses = cacheCounters->CacheMissPages->Val();
        const ui64 bootMissesInMemory = cacheCounters->CacheMissInMemoryPages->Val();
        UNIT_ASSERT(bootMisses > 0); // the cache was dropped, so the preload has to read the part back

        DoFullScan(env, failedAttempts, true);
        UNIT_ASSERT_VALUES_EQUAL(failedAttempts, 0);
        // the preloaded pages must cover the whole scan: no reads and no in-memory re-reads on top
        UNIT_ASSERT_VALUES_EQUAL(cacheCounters->CacheMissPages->Val(), bootMisses);
        UNIT_ASSERT_VALUES_EQUAL(cacheCounters->CacheMissInMemoryPages->Val(), bootMissesInMemory);
    }

    Y_UNIT_TEST(TestTryKeepInMemoryMain) {
        TMyEnvBase env;
        TRowsModel rows;

        SetupEnvironment(env);
        env.FireDummyTablet(ui32(NFake::TDummy::EFlg::Comp));
        SetSharedCacheSize(env, 8_MB);
        auto cacheCounters = GetSharedPageCounters(env);

        env.SendSync(rows.MakeScheme(new TCompactionPolicy(), true));
        env.SendSync(new NFake::TEvExecute{ new TTxCachingFamily(0, ECacheMode::TryKeepInMemory) });

        // 1 historic[0] + 10 historic[1] pages
        env.SendSync(rows.VersionTo(TRowVersion(1, 10)).RowTo(0).MakeRows(70, 950));

        // 1 groups[0] + 10 groups[1] pages
        env.SendSync(rows.VersionTo(TRowVersion(2, 20)).RowTo(0).MakeRows(70, 950));

        env.SendSync(new NFake::TEvCompact(TRowsModel::TableId));
        env.WaitFor<NFake::TEvCompacted>();

        int failedAttempts = 0;
        DoFullScan(env, failedAttempts);
        UNIT_ASSERT_VALUES_EQUAL(failedAttempts, 0); // in shared cache
        UNIT_ASSERT_VALUES_EQUAL(cacheCounters->CacheMissPages->Val(), 0);
        UNIT_ASSERT_VALUES_EQUAL(cacheCounters->CacheMissInMemoryPages->Val(), 0);

        // restart tablet
        RestartAndClearCache(env, 8_MB);
        UNIT_ASSERT_VALUES_EQUAL(cacheCounters->CacheMissPages->Val(), 4); // cache misses before preloading

        DoFullScan(env, failedAttempts, true);
        UNIT_ASSERT_VALUES_EQUAL(failedAttempts, 10); // 10 historic[1] pages
        UNIT_ASSERT_VALUES_EQUAL(cacheCounters->CacheMissPages->Val(), 14); // 10 historic[1] pages, 4 cache misses before preloading
        UNIT_ASSERT_VALUES_EQUAL(cacheCounters->CacheMissInMemoryPages->Val(), 0);
    }

    Y_UNIT_TEST(TestTryKeepInMemoryAlt_FlatIndex) {
        TMyEnvBase env;
        TRowsModel rows;

        SetupEnvironment(env, false);
        env.FireDummyTablet(ui32(NFake::TDummy::EFlg::Comp));
        SetSharedCacheSize(env, 8_MB);
        auto cacheCounters = GetSharedPageCounters(env);

        env.SendSync(rows.MakeScheme(new TCompactionPolicy(), true));

        env.SendSync(new NFake::TEvExecute{ new TTxCachingFamily(TRowsModel::AltFamilyId, ECacheMode::TryKeepInMemory) });

        // 1 historic[0] + 10 historic[1] pages
        env.SendSync(rows.VersionTo(TRowVersion(1, 10)).RowTo(0).MakeRows(70, 950));

        // 1 groups[0] + 10 groups[1] pages
        env.SendSync(rows.VersionTo(TRowVersion(2, 20)).RowTo(0).MakeRows(70, 950));

        env.SendSync(new NFake::TEvCompact(TRowsModel::TableId));
        env.WaitFor<NFake::TEvCompacted>();

        int failedAttempts = 0;
        DoFullScan(env, failedAttempts);
        UNIT_ASSERT_VALUES_EQUAL(failedAttempts, 0); // in shared cache
        UNIT_ASSERT_VALUES_EQUAL(cacheCounters->CacheMissPages->Val(), 0);
        UNIT_ASSERT_VALUES_EQUAL(cacheCounters->CacheMissInMemoryPages->Val(), 0);

        // restart tablet
        RestartAndClearCache(env, 8_MB);
        UNIT_ASSERT_VALUES_EQUAL(cacheCounters->CacheMissPages->Val(), 6); // cache misses before preloading

        DoFullScan(env, failedAttempts, true);
        UNIT_ASSERT_VALUES_EQUAL(failedAttempts, 2); // 1 groups[0], 1 historic[0], 3 index pages are sticky
        UNIT_ASSERT_VALUES_EQUAL(cacheCounters->CacheMissPages->Val(), 8); // 1 groups[0], 1 historic[0], 6 cache misses before preloading, 3 index pages are sticky
        UNIT_ASSERT_VALUES_EQUAL(cacheCounters->CacheMissInMemoryPages->Val(), 0);
    }

    Y_UNIT_TEST(TestTryKeepInMemoryAlt_BTreeIndex) {
        TMyEnvBase env;
        TRowsModel rows;

        SetupEnvironment(env, true);
        env.FireDummyTablet(ui32(NFake::TDummy::EFlg::Comp));
        SetSharedCacheSize(env, 8_MB);
        auto cacheCounters = GetSharedPageCounters(env);

        env.SendSync(rows.MakeScheme(new TCompactionPolicy(), true));

        env.SendSync(new NFake::TEvExecute{ new TTxCachingFamily(TRowsModel::AltFamilyId, ECacheMode::TryKeepInMemory) });

        // 1 historic[0] + 10 historic[1] pages
        env.SendSync(rows.VersionTo(TRowVersion(1, 10)).RowTo(0).MakeRows(70, 950));

        // 1 groups[0] + 10 groups[1] pages
        env.SendSync(rows.VersionTo(TRowVersion(2, 20)).RowTo(0).MakeRows(70, 950));

        env.SendSync(new NFake::TEvCompact(TRowsModel::TableId));
        env.WaitFor<NFake::TEvCompacted>();

        int failedAttempts = 0;
        DoFullScan(env, failedAttempts);
        UNIT_ASSERT_VALUES_EQUAL(failedAttempts, 0); // in shared cache
        UNIT_ASSERT_VALUES_EQUAL(cacheCounters->CacheMissPages->Val(), 0);
        UNIT_ASSERT_VALUES_EQUAL(cacheCounters->CacheMissInMemoryPages->Val(), 0);

        // restart tablet
        RestartAndClearCache(env, 8_MB);
        UNIT_ASSERT_VALUES_EQUAL(cacheCounters->CacheMissPages->Val(), 4); // cache misses before preloading

        DoFullScan(env, failedAttempts, true);
        UNIT_ASSERT_VALUES_EQUAL(failedAttempts, 2); // index root nodes, 1 groups[0], 1 historic[0]
        UNIT_ASSERT_VALUES_EQUAL(cacheCounters->CacheMissPages->Val(), 6); // 1 groups[0], 1 historic[0], 4 cache misses before preloading, should be index root nodes?
        UNIT_ASSERT_VALUES_EQUAL(cacheCounters->CacheMissInMemoryPages->Val(), 0);
    }

    Y_UNIT_TEST(TestTryKeepInMemoryAll) {
        TMyEnvBase env;
        TRowsModel rows;

        SetupEnvironment(env);
        env.FireDummyTablet(ui32(NFake::TDummy::EFlg::Comp));
        SetSharedCacheSize(env, 8_MB);
        auto cacheCounters = GetSharedPageCounters(env);

        env.SendSync(rows.MakeScheme(new TCompactionPolicy(), true));
        env.SendSync(new NFake::TEvExecute{ new TTxCachingFamily(0, ECacheMode::TryKeepInMemory) });
        env.SendSync(new NFake::TEvExecute{ new TTxCachingFamily(TRowsModel::AltFamilyId, ECacheMode::TryKeepInMemory) });

        // 1 historic[0] + 10 historic[1] pages
        env.SendSync(rows.VersionTo(TRowVersion(1, 10)).RowTo(0).MakeRows(70, 950));

        // 1 groups[0] + 10 groups[1] pages
        env.SendSync(rows.VersionTo(TRowVersion(2, 20)).RowTo(0).MakeRows(70, 950));

        env.SendSync(new NFake::TEvCompact(TRowsModel::TableId));
        env.WaitFor<NFake::TEvCompacted>();

        int failedAttempts = 0;
        DoFullScan(env, failedAttempts);
        UNIT_ASSERT_VALUES_EQUAL(failedAttempts, 0); // in shared cache
        UNIT_ASSERT_VALUES_EQUAL(cacheCounters->CacheMissPages->Val(), 0);
        UNIT_ASSERT_VALUES_EQUAL(cacheCounters->CacheMissInMemoryPages->Val(), 0);

        // restart tablet
        RestartAndClearCache(env, 8_MB);
        UNIT_ASSERT_VALUES_EQUAL(cacheCounters->CacheMissPages->Val(), 4); // cache misses before preloading

        // should have the same behaviour
        DoFullScan(env, failedAttempts, true);
        UNIT_ASSERT_VALUES_EQUAL(failedAttempts, 0);
        UNIT_ASSERT_VALUES_EQUAL(cacheCounters->CacheMissPages->Val(), 4); // should be no more cache misses
        UNIT_ASSERT_VALUES_EQUAL(cacheCounters->CacheMissInMemoryPages->Val(), 0);
    }

    Y_UNIT_TEST(TestAlterAddFamilyTryKeepInMemory) {
        TMyEnvBase env;
        TRowsModel rows;

        SetupEnvironment(env);
        env.FireDummyTablet(ui32(NFake::TDummy::EFlg::Comp));
        SetSharedCacheSize(env, 8_MB);
        auto cacheCounters = GetSharedPageCounters(env);

        env.SendSync(rows.MakeScheme(new TCompactionPolicy()));

        // 10 historic[0] pages
        env.SendSync(rows.VersionTo(TRowVersion(1, 10)).RowTo(0).MakeRows(70, 950));

        // 10 groups[0] pages
        env.SendSync(rows.VersionTo(TRowVersion(2, 20)).RowTo(0).MakeRows(70, 950));

        env.SendSync(new NFake::TEvCompact(TRowsModel::TableId));
        env.WaitFor<NFake::TEvCompacted>();

        // add family, old parts won't have it
        env.SendSync(new NFake::TEvExecute{ new TTxAddFamily() });
        env.SendSync(new NFake::TEvExecute{ new TTxCachingFamily(0, ECacheMode::TryKeepInMemory) });
        env.SendSync(new NFake::TEvExecute{ new TTxCachingFamily(TRowsModel::AltFamilyId, ECacheMode::TryKeepInMemory) });

        int failedAttempts = 0;
        DoFullScan(env, failedAttempts);
        UNIT_ASSERT_VALUES_EQUAL(failedAttempts, 0); // in shared cache
        UNIT_ASSERT_VALUES_EQUAL(cacheCounters->CacheMissPages->Val(), 0);
        UNIT_ASSERT_VALUES_EQUAL(cacheCounters->CacheMissInMemoryPages->Val(), 0);

        // restart tablet
        RestartAndClearCache(env, 8_MB);
        UNIT_ASSERT_VALUES_EQUAL(cacheCounters->CacheMissPages->Val(), 4); // cache misses before preloading

        DoFullScan(env, failedAttempts, true);
        UNIT_ASSERT_VALUES_EQUAL(failedAttempts, 0);
        // 4 cache misses before preloading, all old and new colums in try-keep-in-memory family sould be preloaded
        UNIT_ASSERT_VALUES_EQUAL(cacheCounters->CacheMissPages->Val(), 4);
        UNIT_ASSERT_VALUES_EQUAL(cacheCounters->CacheMissInMemoryPages->Val(), 0);
    }

    Y_UNIT_TEST(TestAlterAddFamilyPartiallyTryKeepInMemory) {
        TMyEnvBase env;
        TRowsModel rows;

        SetupEnvironment(env);
        env.FireDummyTablet(ui32(NFake::TDummy::EFlg::Comp));
        SetSharedCacheSize(env, 8_MB);
        auto cacheCounters = GetSharedPageCounters(env);

        env.SendSync(rows.MakeScheme(new TCompactionPolicy()));

        // 10 historic[0] pages
        env.SendSync(rows.VersionTo(TRowVersion(1, 10)).RowTo(0).MakeRows(70, 950));

        // 10 groups[0] pages
        env.SendSync(rows.VersionTo(TRowVersion(2, 20)).RowTo(0).MakeRows(70, 950));

        env.SendSync(new NFake::TEvCompact(TRowsModel::TableId));
        env.WaitFor<NFake::TEvCompacted>();

        // add family, old parts won't have it
        env.SendSync(new NFake::TEvExecute{ new TTxAddFamily() });
        env.SendSync(new NFake::TEvExecute{ new TTxCachingFamily(0, ECacheMode::TryKeepInMemory) });

        int failedAttempts = 0;
        DoFullScan(env, failedAttempts);
        UNIT_ASSERT_VALUES_EQUAL(failedAttempts, 0); // in shared cache
        UNIT_ASSERT_VALUES_EQUAL(cacheCounters->CacheMissPages->Val(), 0);
        UNIT_ASSERT_VALUES_EQUAL(cacheCounters->CacheMissInMemoryPages->Val(), 0);

        // restart tablet
        RestartAndClearCache(env, 8_MB);
        UNIT_ASSERT_VALUES_EQUAL(cacheCounters->CacheMissPages->Val(), 4); // cache misses before preloading

        DoFullScan(env, failedAttempts, true);
        UNIT_ASSERT_VALUES_EQUAL(failedAttempts, 0);
        // 4 cache misses before preloading, if at least one family of a group is for memory load it
        UNIT_ASSERT_VALUES_EQUAL(cacheCounters->CacheMissPages->Val(), 4);
        UNIT_ASSERT_VALUES_EQUAL(cacheCounters->CacheMissInMemoryPages->Val(), 0);
    }

    Y_UNIT_TEST(TestAlterFamilyDisableTryKeepInMemoryAll) {
        TMyEnvBase env;
        TRowsModel rows;

        SetupEnvironment(env);
        env.FireDummyTablet(ui32(NFake::TDummy::EFlg::Comp));
        SetSharedCacheSize(env, 8_MB);
        auto cacheCounters = GetSharedPageCounters(env);

        env.SendSync(rows.MakeScheme(new TCompactionPolicy(), true));
        env.SendSync(new NFake::TEvExecute{ new TTxCachingFamily(0, ECacheMode::TryKeepInMemory) });
        env.SendSync(new NFake::TEvExecute{ new TTxCachingFamily(TRowsModel::AltFamilyId, ECacheMode::TryKeepInMemory) });

        // 1 historic[0] + 10 historic[1] pages
        env.SendSync(rows.VersionTo(TRowVersion(1, 10)).RowTo(0).MakeRows(70, 950));

        // 1 groups[0] + 10 groups[1] pages
        env.SendSync(rows.VersionTo(TRowVersion(2, 20)).RowTo(0).MakeRows(70, 950));

        env.SendSync(new NFake::TEvCompact(TRowsModel::TableId));
        env.WaitFor<NFake::TEvCompacted>();

        // Disable TryKeepInMemory mode
        env.SendSync(new NFake::TEvExecute{ new TTxCachingFamily(0, ECacheMode::Regular) });
        env.SendSync(new NFake::TEvExecute{ new TTxCachingFamily(TRowsModel::AltFamilyId, ECacheMode::Regular) });

        int failedAttempts = 0;
        DoFullScan(env, failedAttempts);
        UNIT_ASSERT_VALUES_EQUAL(failedAttempts, 0); // in shared cache
        UNIT_ASSERT_VALUES_EQUAL(cacheCounters->CacheMissPages->Val(), 0);
        UNIT_ASSERT_VALUES_EQUAL(cacheCounters->CacheMissInMemoryPages->Val(), 0);

        // restart tablet
        RestartAndClearCache(env, 8_MB);
        UNIT_ASSERT_VALUES_EQUAL(cacheCounters->CacheMissPages->Val(), 4); // cache misses before preloading

        // should not be preloaded
        DoFullScan(env, failedAttempts, true);
        UNIT_ASSERT_VALUES_EQUAL(failedAttempts, 12);
        UNIT_ASSERT_VALUES_EQUAL(cacheCounters->CacheMissPages->Val(), 16); // 1 groups[0], 1 historic[0], 10 historic[1] pages, 4 cache misses before preloading
        UNIT_ASSERT_VALUES_EQUAL(cacheCounters->CacheMissInMemoryPages->Val(), 0);
    }

    Y_UNIT_TEST(TestAlterFamilyDisableTryKeepInMemoryPartially) {
        TMyEnvBase env;
        TRowsModel rows;

        SetupEnvironment(env);
        env.FireDummyTablet(ui32(NFake::TDummy::EFlg::Comp));
        SetSharedCacheSize(env, 8_MB);
        auto cacheCounters = GetSharedPageCounters(env);

        env.SendSync(rows.MakeScheme(new TCompactionPolicy(), true));
        env.SendSync(new NFake::TEvExecute{ new TTxCachingFamily(0, ECacheMode::TryKeepInMemory) });
        env.SendSync(new NFake::TEvExecute{ new TTxCachingFamily(TRowsModel::AltFamilyId, ECacheMode::TryKeepInMemory) });

        // 1 historic[0] + 10 historic[1] pages
        env.SendSync(rows.VersionTo(TRowVersion(1, 10)).RowTo(0).MakeRows(70, 950));

        // 1 groups[0] + 10 groups[1] pages
        env.SendSync(rows.VersionTo(TRowVersion(2, 20)).RowTo(0).MakeRows(70, 950));

        env.SendSync(new NFake::TEvCompact(TRowsModel::TableId));
        env.WaitFor<NFake::TEvCompacted>();

        // Disable TryKeepInMemory mode only in default family
        env.SendSync(new NFake::TEvExecute{ new TTxCachingFamily(0, ECacheMode::Regular) });

        int failedAttempts = 0;
        DoFullScan(env, failedAttempts);
        UNIT_ASSERT_VALUES_EQUAL(failedAttempts, 0); // in shared cache
        UNIT_ASSERT_VALUES_EQUAL(cacheCounters->CacheMissPages->Val(), 0);
        UNIT_ASSERT_VALUES_EQUAL(cacheCounters->CacheMissInMemoryPages->Val(), 0);

        // restart tablet
        RestartAndClearCache(env, 8_MB);
        UNIT_ASSERT_VALUES_EQUAL(cacheCounters->CacheMissPages->Val(), 4); // cache misses before preloading

        // should not be preloaded
        DoFullScan(env, failedAttempts, true);
        UNIT_ASSERT_VALUES_EQUAL(failedAttempts, 2); // 1 groups[0], 1 historic[0]
        UNIT_ASSERT_VALUES_EQUAL(cacheCounters->CacheMissPages->Val(), 6); // 1 groups[0], 1 historic[0], 4 cache misses before preloading
        UNIT_ASSERT_VALUES_EQUAL(cacheCounters->CacheMissInMemoryPages->Val(), 0);
    }

    Y_UNIT_TEST(FollowerPromoteToLeaderWithTryKeepInMemoryEnabled) {
        TMyEnvBase env;
        TRowsModel rows;

        env->SetLogPriority(NKikimrServices::TABLET_EXECUTOR, NActors::NLog::PRI_DEBUG);

        // Start the source tablet
        // Assume that first EvAttach is leader's attach
        TActorId leaderExecutorActor;
        TWaitForFirstEvent<NSharedCache::TEvAttach> leaderAttach(*env, [&](const auto& ev) {
            leaderExecutorActor = ev->Sender;
            Cerr << "... observed TEvAttach from " << leaderExecutorActor << " (leader)" << Endl;
            return true;
        });
        env.FireTablet(env.Edge, env.Tablet, [&env](const TActorId &tablet, TTabletStorageInfo *info) {
            return new TTestFlatTablet(env.Edge, tablet, info);
        });
        env.WaitForWakeUp();

        Cerr << "... initializing schema" << Endl;
        env.SendSync(rows.MakeScheme(new TCompactionPolicy()));
        env.SendSync(new NFake::TEvExecute{ new TTxCachingFamily(0, ECacheMode::TryKeepInMemory) });

        Cerr << "... inserting rows" << Endl;
        env.SendSync(rows.MakeRows(10, 0, 10));

        Cerr << "...compacting table" << Endl;
        env.SendSync(new NFake::TEvCompact(TRowsModel::TableId));
        env.WaitFor<NFake::TEvCompacted>();
        leaderAttach.Wait(TDuration::Seconds(5));
        leaderAttach.Stop();

        Cerr << "... starting follower" << Endl;
        TActorId followerSysActor;
        auto followerBootObserver = env->AddObserver<TEvTablet::TEvFBoot>([&](auto& ev) {
            followerSysActor = ev->Sender;
            Cerr << "... observed TEvTablet::TEvFBoot, followerSysActor: " << followerSysActor << Endl;
        });
        TActorId followerExecutorActor;
        TWaitForFirstEvent<NSharedCache::TEvAttach> followerFirstAttach(*env, [&](const auto& ev) {
            if (ev->Sender != leaderExecutorActor) {
                followerExecutorActor = ev->Sender;
                Cerr << "... observed TEvAttach from " << followerExecutorActor << " (follower)" << Endl;
                return true;
            } else {
                Cerr << "... observed TEvAttach from " << ev->Sender << Endl;
            }
            return false;
        });
        env.FireFollower(env.Edge, env.Tablet, [&env](const TActorId &tablet, TTabletStorageInfo *info) {
            return new TTestFlatTablet(env.Edge, tablet, info);
        }, /* followerId */ 1);

        Cerr << "... wait first follower EvAttach" << Endl;
        followerFirstAttach.Wait(TDuration::Seconds(5));

        TWaitForFirstEvent<NSharedCache::TEvAttach> followerSecondAttach(*env, [&](const auto& ev) {
            bool fromFollower = ev->Sender == followerExecutorActor;
            Cerr << "... observed TEvAttach from " << ev->Sender << (fromFollower ? " (follower)" : "") << Endl;
            return fromFollower;
        });

        Cerr << "... stopping leader" << Endl;
        env.SendSync(new TEvents::TEvPoison, false, true);
        env.WaitForGone();

        Cerr << "... promoting follower" << Endl;
        {
            NFake::TStarter starter;
            auto* info = starter.MakeTabletInfo(env.Tablet, env.StorageGroupCount);
            auto* promote = new TEvTablet::TEvPromoteToLeader(0, info);
            env->Send(new IEventHandle(followerSysActor, followerSysActor, promote), 0, /* viaActorSystem */ true);
        }

        Cerr << "... wait secont follower EvAttach" << Endl;
        followerSecondAttach.Wait(TDuration::Seconds(5));
    }
}

Y_UNIT_TEST_SUITE(TFlatTableExecutor_BTreeIndex) {
    using EReady = NTable::EReady;
    using ENext = NTable::ENext;

    struct TTxFullScan : public ITransaction {
        int& ReadRows;
        int& FailedAttempts;

        TTxFullScan(int& readRows, int& failedAttempts)
            : ReadRows(readRows)
            , FailedAttempts(failedAttempts)
        {
            ReadRows = 0;
            FailedAttempts = 0;
        }

        bool Execute(TTransactionContext &txc, const TActorContext &) override
        {
            TVector<NTable::TTag> tags{ { TRowsModel::ColumnKeyId, TRowsModel::ColumnValueId } };

            auto iter = txc.DB.IterateRange(TRowsModel::TableId, { }, tags, {2, 0});

            ReadRows = 0;
            while (iter->Next(ENext::Data) == EReady::Data) {
                ReadRows++;
            }

            if (iter->Last() != EReady::Page) {
                return true;
            }

            FailedAttempts++;
            return false;
        }

        void Complete(const TActorContext &ctx) override
        {
            ctx.Send(ctx.SelfID, new NFake::TEvReturn);
        }
    };

    struct TTxSetCacheMode : public ITransaction {
        explicit TTxSetCacheMode(NSharedCache::ECacheMode cacheMode)
            : CacheMode(cacheMode)
        {
        }

        bool Execute(TTransactionContext& txc, const TActorContext&) override {
            txc.DB.Alter().SetFamilyCacheMode(TRowsModel::TableId, 0, CacheMode);
            return true;
        }

        void Complete(const TActorContext& ctx) override {
            ctx.Send(ctx.SelfID, new NFake::TEvReturn);
        }

        const NSharedCache::ECacheMode CacheMode;
    };

    Y_UNIT_TEST(EnableLocalDBBtreeIndex_Default) { // uses b-tree index
        TMyEnvBase env;
        TRowsModel rows;

        auto &appData = env->GetAppData();
        UNIT_ASSERT_VALUES_EQUAL(appData.FeatureFlags.HasEnableLocalDBBtreeIndex(), false);
        UNIT_ASSERT_VALUES_EQUAL(appData.FeatureFlags.HasEnableLocalDBFlatIndex(), false);
        auto counters = GetSharedPageCounters(env);
        int readRows = 0, failedAttempts = 0;

        env.FireDummyTablet(ui32(NFake::TDummy::EFlg::Comp));

        auto policy = MakeIntrusive<TCompactionPolicy>();
        policy->MinBTreeIndexNodeSize = 128;
        env.SendSync(rows.MakeScheme(std::move(policy)));

        env.SendSync(rows.VersionTo(TRowVersion(1, 10)).RowTo(0).MakeRows(1000, 950));
        env.SendSync(rows.VersionTo(TRowVersion(2, 20)).RowTo(0).MakeRows(1000, 950));

        env.SendSync(new NFake::TEvCompact(TRowsModel::TableId));
        env.WaitFor<NFake::TEvCompacted>();

        // all pages are always kept in shared cache (except flat index)
        UNIT_ASSERT_GE(counters->ActivePages->Val(), 334);

        env.SendSync(new NFake::TEvExecute{ new TTxFullScan(readRows, failedAttempts) });
        UNIT_ASSERT_VALUES_EQUAL(readRows, 1000);
        UNIT_ASSERT_VALUES_EQUAL(failedAttempts, 0);

        // restart tablet
        env.SendSync(new TEvents::TEvPoison, false, true);
        env.FireDummyTablet(ui32(NFake::TDummy::EFlg::Comp));

        // after restart we have no pages in private cache
        env.SendSync(new NFake::TEvExecute{ new TTxFullScan(readRows, failedAttempts) }, true);
        UNIT_ASSERT_VALUES_EQUAL(readRows, 1000);
        UNIT_ASSERT_VALUES_EQUAL(failedAttempts, 330);
    }

    Y_UNIT_TEST(EnableLocalDBBtreeIndex_True) { // uses b-tree index
        TMyEnvBase env;
        TRowsModel rows;

        auto &appData = env->GetAppData();
        appData.FeatureFlags.SetEnableLocalDBBtreeIndex(true);
        auto counters = GetSharedPageCounters(env);
        int readRows = 0, failedAttempts = 0;

        env.FireDummyTablet(ui32(NFake::TDummy::EFlg::Comp));

        auto policy = MakeIntrusive<TCompactionPolicy>();
        policy->MinBTreeIndexNodeSize = 128;
        env.SendSync(rows.MakeScheme(std::move(policy)));

        env.SendSync(rows.VersionTo(TRowVersion(1, 10)).RowTo(0).MakeRows(1000, 950));
        env.SendSync(rows.VersionTo(TRowVersion(2, 20)).RowTo(0).MakeRows(1000, 950));

        env.SendSync(new NFake::TEvCompact(TRowsModel::TableId));
        env.WaitFor<NFake::TEvCompacted>();

        // all pages are always kept in shared cache (except flat index)
        UNIT_ASSERT_GE(counters->ActivePages->Val(), 334);

        env.SendSync(new NFake::TEvExecute{ new TTxFullScan(readRows, failedAttempts) });
        UNIT_ASSERT_VALUES_EQUAL(readRows, 1000);
        UNIT_ASSERT_VALUES_EQUAL(failedAttempts, 0);

        // restart tablet
        env.SendSync(new TEvents::TEvPoison, false, true);
        env.FireDummyTablet(ui32(NFake::TDummy::EFlg::Comp));

        // after restart we have no pages in private cache
        env.SendSync(new NFake::TEvExecute{ new TTxFullScan(readRows, failedAttempts) }, true);
        UNIT_ASSERT_VALUES_EQUAL(readRows, 1000);
        UNIT_ASSERT_VALUES_EQUAL(failedAttempts, 330);
    }

    Y_UNIT_TEST(EnableLocalDBBtreeIndex_False) { // uses flat index
        TMyEnvBase env;
        TRowsModel rows;

        auto &appData = env->GetAppData();

        appData.FeatureFlags.SetEnableLocalDBBtreeIndex(false);
        auto counters = GetSharedPageCounters(env);
        int readRows = 0, failedAttempts = 0;

        env.FireDummyTablet(ui32(NFake::TDummy::EFlg::Comp));

        auto policy = MakeIntrusive<TCompactionPolicy>();
        policy->MinBTreeIndexNodeSize = 128;
        env.SendSync(rows.MakeScheme(std::move(policy)));

        env.SendSync(rows.VersionTo(TRowVersion(1, 10)).RowTo(0).MakeRows(1000, 950));
        env.SendSync(rows.VersionTo(TRowVersion(2, 20)).RowTo(0).MakeRows(1000, 950));

        env.SendSync(new NFake::TEvCompact(TRowsModel::TableId));
        env.WaitFor<NFake::TEvCompacted>();

        // all pages are always kept in shared cache
        UNIT_ASSERT_GE(counters->ActivePages->Val(), 290);

        env.SendSync(new NFake::TEvExecute{ new TTxFullScan(readRows, failedAttempts) });
        UNIT_ASSERT_VALUES_EQUAL(readRows, 1000);
        UNIT_ASSERT_VALUES_EQUAL(failedAttempts, 0);

        // restart tablet
        env.SendSync(new TEvents::TEvPoison, false, true);
        env.FireDummyTablet(ui32(NFake::TDummy::EFlg::Comp));

        // after restart we have no pages in private cache except flat index
        env.SendSync(new NFake::TEvExecute{ new TTxFullScan(readRows, failedAttempts) }, true);
        UNIT_ASSERT_VALUES_EQUAL(readRows, 1000);
        UNIT_ASSERT_VALUES_EQUAL(failedAttempts, 286);
    }

    Y_UNIT_TEST(EnableLocalDBBtreeIndex_True_EnableLocalDBFlatIndex_False) { // uses b-tree index
        TMyEnvBase env;
        TRowsModel rows;

        auto &appData = env->GetAppData();
        appData.FeatureFlags.SetEnableLocalDBBtreeIndex(true);
        appData.FeatureFlags.SetEnableLocalDBFlatIndex(false);
        auto counters = GetSharedPageCounters(env);
        int readRows = 0, failedAttempts = 0;

        env.FireDummyTablet(ui32(NFake::TDummy::EFlg::Comp));

        auto policy = MakeIntrusive<TCompactionPolicy>();
        policy->MinBTreeIndexNodeSize = 128;
        env.SendSync(rows.MakeScheme(std::move(policy)));

        env.SendSync(rows.VersionTo(TRowVersion(1, 10)).RowTo(0).MakeRows(1000, 950));
        env.SendSync(rows.VersionTo(TRowVersion(2, 20)).RowTo(0).MakeRows(1000, 950));

        env.SendSync(new NFake::TEvCompact(TRowsModel::TableId));
        env.WaitFor<NFake::TEvCompacted>();

        // all pages are always kept in shared cache
        UNIT_ASSERT_GE(counters->ActivePages->Val(), 334);

        env.SendSync(new NFake::TEvExecute{ new TTxFullScan(readRows, failedAttempts) });
        UNIT_ASSERT_VALUES_EQUAL(readRows, 1000);
        UNIT_ASSERT_VALUES_EQUAL(failedAttempts, 0);

        // restart tablet
        env.SendSync(new TEvents::TEvPoison, false, true);
        env.FireDummyTablet(ui32(NFake::TDummy::EFlg::Comp));

        // after restart we have no pages in private cache
        env.SendSync(new NFake::TEvExecute{ new TTxFullScan(readRows, failedAttempts) }, true);
        UNIT_ASSERT_VALUES_EQUAL(readRows, 1000);
        UNIT_ASSERT_VALUES_EQUAL(failedAttempts, 330);
    }

    Y_UNIT_TEST(EnableLocalDBBtreeIndex_False_EnableLocalDBFlatIndex_False) { // uses flat index
        TMyEnvBase env;
        TRowsModel rows;

        auto &appData = env->GetAppData();
        appData.FeatureFlags.SetEnableLocalDBBtreeIndex(false);
        appData.FeatureFlags.SetEnableLocalDBFlatIndex(false);
        auto counters = GetSharedPageCounters(env);
        int readRows = 0, failedAttempts = 0;

        env.FireDummyTablet(ui32(NFake::TDummy::EFlg::Comp));

        auto policy = MakeIntrusive<TCompactionPolicy>();
        policy->MinBTreeIndexNodeSize = 128;
        env.SendSync(rows.MakeScheme(std::move(policy)));

        env.SendSync(rows.VersionTo(TRowVersion(1, 10)).RowTo(0).MakeRows(1000, 950));
        env.SendSync(rows.VersionTo(TRowVersion(2, 20)).RowTo(0).MakeRows(1000, 950));

        env.SendSync(new NFake::TEvCompact(TRowsModel::TableId));
        env.WaitFor<NFake::TEvCompacted>();

        // all pages are always kept in shared cache
        UNIT_ASSERT_GE(counters->ActivePages->Val(), 290);

        env.SendSync(new NFake::TEvExecute{ new TTxFullScan(readRows, failedAttempts) });
        UNIT_ASSERT_VALUES_EQUAL(readRows, 1000);
        UNIT_ASSERT_VALUES_EQUAL(failedAttempts, 0);

        // restart tablet
        env.SendSync(new TEvents::TEvPoison, false, true);
        env.FireDummyTablet(ui32(NFake::TDummy::EFlg::Comp));

        // after restart we have no pages in private cache except flat index
        env.SendSync(new NFake::TEvExecute{ new TTxFullScan(readRows, failedAttempts) }, true);
        UNIT_ASSERT_VALUES_EQUAL(readRows, 1000);
        UNIT_ASSERT_VALUES_EQUAL(failedAttempts, 286);
    }

    Y_UNIT_TEST(EnableLocalDBBtreeIndex_True_TurnOff) { // uses b-tree index at first
        TMyEnvBase env;
        TRowsModel rows;

        auto &appData = env->GetAppData();
        appData.FeatureFlags.SetEnableLocalDBBtreeIndex(true);
        appData.FeatureFlags.SetEnableLocalDBFlatIndex(true);
        auto counters = GetSharedPageCounters(env);
        int readRows = 0, failedAttempts = 0;

        env.FireDummyTablet(ui32(NFake::TDummy::EFlg::Comp));

        auto policy = MakeIntrusive<TCompactionPolicy>();
        policy->MinBTreeIndexNodeSize = 128;
        env.SendSync(rows.MakeScheme(std::move(policy)));

        env.SendSync(rows.VersionTo(TRowVersion(1, 10)).RowTo(0).MakeRows(1000, 950));
        env.SendSync(rows.VersionTo(TRowVersion(2, 20)).RowTo(0).MakeRows(1000, 950));

        env.SendSync(new NFake::TEvCompact(TRowsModel::TableId));
        env.WaitFor<NFake::TEvCompacted>();

        // all pages are always kept in shared cache (except flat index)
        UNIT_ASSERT_GE(counters->ActivePages->Val(), 334);

        env.SendSync(new NFake::TEvExecute{ new TTxFullScan(readRows, failedAttempts) });
        UNIT_ASSERT_VALUES_EQUAL(readRows, 1000);
        UNIT_ASSERT_VALUES_EQUAL(failedAttempts, 0);

        // restart tablet, turn off setting
        env.SendSync(new TEvents::TEvPoison, false, true);
        appData.FeatureFlags.SetEnableLocalDBBtreeIndex(false);
        env.FireDummyTablet(ui32(NFake::TDummy::EFlg::Comp));

        // after restart we have no pages in private cache except flat index
        // but use only flat index
        env.SendSync(new NFake::TEvExecute{ new TTxFullScan(readRows, failedAttempts) }, true);
        UNIT_ASSERT_VALUES_EQUAL(readRows, 1000);
        UNIT_ASSERT_VALUES_EQUAL(failedAttempts, 286);
    }

    Y_UNIT_TEST(BTreeIndexV2_TurnOff) { // the V2 part keeps a V1 shadow
        TMyEnvBase env;
        TRowsModel rows;

        auto &appData = env->GetAppData();
        appData.FeatureFlags.SetEnableLocalDBBtreeIndex(true);
        appData.FeatureFlags.SetEnableLocalDBBtreeIndexV2(true);
        auto counters = GetSharedPageCounters(env);
        int readRows = 0, failedAttempts = 0;

        // The part is written with both roots, so with V2 off the reader must fall back to the V1 shadow
        // and must not touch the V2 tree at all.
        bool v1IndexRequested = false;
        bool v2IndexRequested = false;
        bool watchRequests = false;
        auto observer = env->AddObserver<NSharedCache::TEvRequest>([&](const auto& ev) {
            if (!watchRequests) {
                return;
            }
            for (const auto& location : ev->Get()->Pages) {
                v1IndexRequested |= location.Type == NTable::NPage::EPage::BTreeIndex;
                v2IndexRequested |= location.Type == NTable::NPage::EPage::BTreeIndexV2;
            }
        });

        env.FireDummyTablet(ui32(NFake::TDummy::EFlg::Comp));

        auto policy = MakeIntrusive<TCompactionPolicy>();
        policy->MinBTreeIndexNodeSize = 128;
        env.SendSync(rows.MakeScheme(std::move(policy)));
        env.SendSync(new NFake::TEvExecute{ new TTxSetCacheMode(NSharedCache::ECacheMode::TryKeepInMemory) });

        env.SendSync(rows.VersionTo(TRowVersion(1, 10)).RowTo(0).MakeRows(1000, 950));
        env.SendSync(rows.VersionTo(TRowVersion(2, 20)).RowTo(0).MakeRows(1000, 950));

        env.SendSync(new NFake::TEvCompact(TRowsModel::TableId));
        env.WaitFor<NFake::TEvCompacted>();

        env.SendSync(new TEvents::TEvPoison, false, true);
        SetSharedCacheSize(env, 0_MB);
        SetSharedCacheSize(env, 8_MB);
        appData.FeatureFlags.SetEnableLocalDBBtreeIndexV2(false);
        watchRequests = true;
        env.FireDummyTablet(ui32(NFake::TDummy::EFlg::Comp));

        for (ui32 i = 0; i < 400 && counters->LoadInFlyPages->Val() != 0; ++i) {
            WakeupSharedCache(env);
        }

        const ui64 missesBeforeRead = counters->CacheMissInMemoryPages->Val();
        env.SendSync(new NFake::TEvExecute{ new TTxFullScan(readRows, failedAttempts) }, true);
        UNIT_ASSERT_VALUES_EQUAL(readRows, 1000);
        UNIT_ASSERT(v1IndexRequested);
        UNIT_ASSERT(!v2IndexRequested);
        UNIT_ASSERT_VALUES_EQUAL(counters->CacheMissInMemoryPages->Val(), missesBeforeRead);
    }

    Y_UNIT_TEST(EnableLocalDBBtreeIndex_True_Generations) { // uses b-tree index
        TMyEnvBase env;
        TRowsModel rows;

        auto &appData = env->GetAppData();
        appData.FeatureFlags.SetEnableLocalDBBtreeIndex(true);
        auto counters = GetSharedPageCounters(env);
        int readRows = 0, failedAttempts = 0;

        env.FireDummyTablet(ui32(NFake::TDummy::EFlg::Comp));

        auto policy = MakeIntrusive<TCompactionPolicy>();
        policy->MinBTreeIndexNodeSize = 128;
        policy->Generations.push_back({100 * 1024, 2, 2, 200 * 1024, NLocalDb::LegacyQueueIdToTaskName(1), false});
        for (auto& gen : policy->Generations) {
            gen.ExtraCompactionPercent = 0;
            gen.ExtraCompactionMinSize = 0;
            gen.ExtraCompactionExpPercent = 0;
            gen.ExtraCompactionExpMaxSize = 0;
            gen.UpliftPartSize = 0;
        }
        env.SendSync(rows.MakeScheme(std::move(policy)));

        env.SendSync(rows.VersionTo(TRowVersion(1, 10)).RowTo(0).MakeRows(1000, 950));
        env.SendSync(rows.VersionTo(TRowVersion(2, 20)).RowTo(0).MakeRows(1000, 950));

        env.SendSync(new NFake::TEvCompact(TRowsModel::TableId));
        env.WaitFor<NFake::TEvCompacted>();

        // gen 0 data pages are always kept in shared cache
        // b-tree index pages are always kept in shared cache
        UNIT_ASSERT_GE(counters->ActivePages->Val(), 48);

        env.SendSync(new NFake::TEvExecute{ new TTxFullScan(readRows, failedAttempts) });
        UNIT_ASSERT_VALUES_EQUAL(readRows, 1000);
        UNIT_ASSERT_VALUES_EQUAL(failedAttempts, 286);

        // restart tablet
        env.SendSync(new TEvents::TEvPoison, false, true);
        env.FireDummyTablet(ui32(NFake::TDummy::EFlg::Comp));

        // after restart we have no pages in private cache
        env.SendSync(new NFake::TEvExecute{ new TTxFullScan(readRows, failedAttempts) }, true);
        UNIT_ASSERT_VALUES_EQUAL(readRows, 1000);
        UNIT_ASSERT_VALUES_EQUAL(failedAttempts, 330);
    }

}

Y_UNIT_TEST_SUITE(TFlatTableExecutor_Reboot) {
    Y_UNIT_TEST(TestSchemeGcAfterReassign) {
        TMyEnvBase env;
        TRowsModel data;

        env->SetLogPriority(NKikimrServices::TABLET_FLATBOOT, NActors::NLog::PRI_DEBUG);
        env->SetLogPriority(NKikimrServices::RESOURCE_BROKER, NActors::NLog::PRI_DEBUG);

        env.FireTablet(env.Edge, env.Tablet, [&env](const TActorId &tablet, TTabletStorageInfo *info) {
            return new TTestFlatTablet(env.Edge, tablet, info);
        });

        env.WaitForWakeUp();

        TIntrusivePtr<TCompactionPolicy> policy = new TCompactionPolicy();

        env.SendSync(data.MakeScheme(std::move(policy)));
        env.SendSync(data.MakeRows(250));
        bool wasGc = false;
        bool timeToStop = false;

        env.Env.SetObserverFunc([&](TAutoPtr<IEventHandle>& ev) {
            if (ev->GetTypeRewrite() == TEvBlobStorage::EvCollectGarbage) {
                auto* event = ev->Get<TEvBlobStorage::TEvCollectGarbage>();
                if (event->Channel == 1) {
                    wasGc = true;
                }
            }
            return TTestActorRuntime::EEventAction::PROCESS;
        });

        env.SendSync(new TEvents::TEvPoison, false, true);
        IActor *tabletActor = nullptr; // save tablet to get its actor id and avoid using tablet resolver which has outdated info
        while (true) {
            struct TReassignedStarter : NFake::TStarter {
                NFake::TStorageInfo* MakeTabletInfo(ui64 tablet, ui32 channelsCount) override {
                    auto *info = TStarter::MakeTabletInfo(tablet, channelsCount);
                    info->Channels[1].History.emplace_back(3, 3);
                    return info;
                }
            };
            TReassignedStarter starter;
            env.FireTablet(env.Edge, env.Tablet, [&env, &tabletActor](const TActorId &tablet, TTabletStorageInfo *info) mutable {
                return tabletActor = new TTestFlatTablet(env.Edge, tablet, info);
            }, 0, &starter);
            env.WaitForWakeUp();
            env.SendEv(tabletActor->SelfId(), new TEvTestFlatTablet::TEvQueueScan(data.Rows(), true));
            env.WaitForWakeUp();
            env.SendEv(tabletActor->SelfId(), new TEvTestFlatTablet::TEvStartQueuedScan());
            TAutoPtr<IEventHandle> handle;
            env->GrabEdgeEventRethrow<TEvTestFlatTablet::TEvScanFinished>(handle);
            env.SendEv(tabletActor->SelfId(), new TEvents::TEvPoison);
            env.WaitForGone();
            // do 1 more iter after gc happened
            if (timeToStop) {
                break;
            }
            timeToStop = wasGc;
        }
    }
}

Y_UNIT_TEST_SUITE(TFlatTableExecutor_CutTabletHistory) {
    struct TTxChangeRoom : public ITransaction {
        bool Execute(TTransactionContext &txc, const TActorContext &) override
        {
            ui32 room = NTable::TScheme::DefaultRoom + 1;
            ui32 family = NTable::TColumn::LeaderFamily + 3;
            txc.DB.Alter()
                .SetRoom(TRowsModel::TableId, room, 2, {2}, 2)
                .AddFamily(TRowsModel::TableId, family, room)
                .AddColumnToFamily(TRowsModel::TableId, TRowsModel::ColumnValueId, family)
                .SetFamilyBlobs(TRowsModel::TableId, family, 128, -1);

            return true;
        }

        void Complete(const TActorContext &ctx) override
        {
            ctx.Send(ctx.SelfID, new NFake::TEvReturn);
        }
    };

    Y_UNIT_TEST(TestCutTabletHistory) {
        struct TTestStarter : NFake::TStarter {
            NFake::TStorageInfo* MakeTabletInfo(ui64 tablet, ui32 channels) noexcept override {
                auto *info = TStarter::MakeTabletInfo(tablet, channels);
                info->Channels[1].History.emplace_back(1, 0);
                info->Channels[1].History.emplace_back(2, 1);
                return info;
            }
        };

        TMyEnvBase env;
        auto &appData = env->GetAppData();
        appData.FeatureFlags.SetEnableCutHistory(true);
        TRowsModel data;
        unsigned wasCutHistory = 0;
        auto observer = env.Env.AddObserver([&](TAutoPtr<IEventHandle>& ev) {
            if (ev->GetTypeRewrite() == TEvTablet::EvCutTabletHistory) {
                auto* event = ev->Get<TEvTablet::TEvCutTabletHistory>();
                UNIT_ASSERT_VALUES_EQUAL(event->Record.GetChannel(), 1);
                UNIT_ASSERT_LE(event->Record.GetFromGeneration(), 1);
                UNIT_ASSERT_LE(event->Record.GetGroupID(), 1);
                ++wasCutHistory;
                ev.Reset();
            }
        });

        env.FireTablet(env.Edge, env.Tablet, [&env](const TActorId &tablet, TTabletStorageInfo *info) {
            return new TTestFlatTablet(env.Edge, tablet, info);
        });

        env.WaitForWakeUp();

        TIntrusivePtr<TCompactionPolicy> policy = new TCompactionPolicy();

        env.SendSync(data.MakeScheme(std::move(policy)));
        env.SendSync(data.MakeRows(3000));

        env.SendSync(new TEvents::TEvPoison, false, true);

        TTestStarter starter;
        env.FireTablet(env.Edge, env.Tablet, [&env](const TActorId &tablet, TTabletStorageInfo *info) {
            return new TTestFlatTablet(env.Edge, tablet, info);
        }, 0, &starter);

        env->WaitFor("cutting history", [&] { return wasCutHistory >= 2; });

    }

    Y_UNIT_TEST(TestDoNotCutHistoryEnabledAfterBoot) {
        struct TTestStarter : NFake::TStarter {
            NFake::TStorageInfo* MakeTabletInfo(ui64 tablet, ui32 channels) noexcept override {
                auto *info = TStarter::MakeTabletInfo(tablet, channels);
                info->Channels[1].History.emplace_back(1, 0);
                info->Channels[1].History.emplace_back(2, 1);
                return info;
            }
        };

        TMyEnvBase env;
        auto &appData = env->GetAppData();
        appData.FeatureFlags.SetEnableCutHistory(false);
        TRowsModel data;
        unsigned wasCutHistory = 0;
        auto observer = env.Env.AddObserver([&](TAutoPtr<IEventHandle>& ev) {
            if (ev->GetTypeRewrite() == TEvTablet::EvCutTabletHistory) {
                ++wasCutHistory;
                ev.Reset();
            }
        });

        env.FireTablet(env.Edge, env.Tablet, [&env](const TActorId &tablet, TTabletStorageInfo *info) {
            return new TTestFlatTablet(env.Edge, tablet, info);
        });

        env.WaitForWakeUp();

        TIntrusivePtr<TCompactionPolicy> policy = new TCompactionPolicy();

        env.SendSync(data.MakeScheme(std::move(policy)));
        env.SendSync(data.MakeRows(3000));

        env.SendSync(new TEvents::TEvPoison, false, true);

        // Booting with the flag off means nothing feeds the history cutter with the blobs of
        // already existing parts, so this tablet generation must never cut anything.
        TTestStarter starter;
        env.FireTablet(env.Edge, env.Tablet, [&env](const TActorId &tablet, TTabletStorageInfo *info) {
            return new TTestFlatTablet(env.Edge, tablet, info);
        }, 0, &starter);

        env.WaitForWakeUp();

        appData.FeatureFlags.SetEnableCutHistory(true);

        // Every row is a separate commit, so this forces plenty of log snapshots, i.e. plenty
        // of chances for the GC logic to confirm and cut.
        env.SendSync(data.MakeRows(3000));
        env->SimulateSleep(TDuration::Seconds(1));

        UNIT_ASSERT_VALUES_EQUAL(wasCutHistory, 0u);

        // The flag is latched at boot, so it only takes effect on the next one.
        env.SendSync(new TEvents::TEvPoison, false, true);
        env.FireTablet(env.Edge, env.Tablet, [&env](const TActorId &tablet, TTabletStorageInfo *info) {
            return new TTestFlatTablet(env.Edge, tablet, info);
        }, 0, &starter);

        env->WaitFor("cutting history", [&] { return wasCutHistory >= 2; });
    }

    Y_UNIT_TEST(TestCutTabletHistorySystemChannel) {
        struct TTestStarter : NFake::TStarter {
            NFake::TStorageInfo* MakeTabletInfo(ui64 tablet, ui32 channels) noexcept override {
                auto *info = TStarter::MakeTabletInfo(tablet, channels);
                info->Channels[0].History.emplace_back(1, 1);
                info->Channels[0].History.emplace_back(2, 0);
                return info;
            }
        };

        TMyEnvBase env;
        auto &appData = env->GetAppData();
        appData.FeatureFlags.SetEnableCutHistory(true);
        TRowsModel data;
        unsigned wasCutHistory = 0;
        auto observer = env.Env.AddObserver([&](TAutoPtr<IEventHandle>& ev) {
            if (ev->GetTypeRewrite() == TEvTablet::EvCutTabletHistory) {
                auto* event = ev->Get<TEvTablet::TEvCutTabletHistory>();
                UNIT_ASSERT_VALUES_EQUAL(event->Record.GetChannel(), 0);
                UNIT_ASSERT_LE(event->Record.GetFromGeneration(), 1);
                UNIT_ASSERT_LE(event->Record.GetGroupID(), 1);
                ++wasCutHistory;
                ev.Reset();
            }
        });

        env.FireTablet(env.Edge, env.Tablet, [&env](const TActorId &tablet, TTabletStorageInfo *info) {
            return new TTestFlatTablet(env.Edge, tablet, info);
        });

        env.WaitForWakeUp();

        TIntrusivePtr<TCompactionPolicy> policy = new TCompactionPolicy();

        env.SendSync(data.MakeScheme(std::move(policy)));
        env.SendSync(data.MakeRows(3000));

        env.SendSync(new TEvents::TEvPoison, false, true);

        TTestStarter starter;
        env.FireTablet(env.Edge, env.Tablet, [&env](const TActorId &tablet, TTabletStorageInfo *info) {
            return new TTestFlatTablet(env.Edge, tablet, info);
        }, 0, &starter);

        env->WaitFor("cutting history", [&] { return wasCutHistory >= 2; });

    }

    Y_UNIT_TEST(TestDoNotCutBeforeGc) {
        struct TTestStarter : NFake::TStarter {
            NFake::TStorageInfo* MakeTabletInfo(ui64 tablet, ui32 channels) noexcept override {
                auto *info = TStarter::MakeTabletInfo(tablet, channels);
                info->Channels[1].History.emplace_back(1, 0);
                info->Channels[1].History.emplace_back(2, 1);
                info->Channels[2].History.emplace_back(1, 0);
                info->Channels[2].History.emplace_back(2, 2);
                return info;
            }
        };

        TMyEnvBase env;
        auto &appData = env->GetAppData();
        appData.FeatureFlags.SetEnableCutHistory(true);
        TRowsModel data;
        unsigned wasCutHistory = 0;
        bool wasHardBarrier = false;
        auto observer = env.Env.AddObserver([&](TAutoPtr<IEventHandle>& ev) {
            switch (ev->GetTypeRewrite()) {
                case TEvTablet::EvCutTabletHistory: {
                    auto* event = ev->Get<TEvTablet::TEvCutTabletHistory>();
                    UNIT_ASSERT_VALUES_EQUAL(event->Record.GetChannel(), 2);
                    UNIT_ASSERT_LE(event->Record.GetFromGeneration(), 1);
                    ++wasCutHistory;
                    ev.Reset();
                    break;
                }
                case TEvBlobStorage::EvCollectGarbage: {
                    auto* event = ev->Get<TEvBlobStorage::TEvCollectGarbage>();
                    if (event->Channel == 2) {
                        if (event->Hard) {
                            wasHardBarrier = true;
                            UNIT_ASSERT_LE(event->CollectGeneration, 1);
                        }
                    } else {
                        ev.Reset();
                    }
                    break;
                }
            }
        });

        env.FireTablet(env.Edge, env.Tablet, [&env](const TActorId &tablet, TTabletStorageInfo *info) {
            return new TTestFlatTablet(env.Edge, tablet, info);
        });

        env.WaitForWakeUp();

        TIntrusivePtr<TCompactionPolicy> policy = new TCompactionPolicy();

        env.SendSync(data.MakeScheme(std::move(policy)));
        env.SendSync(new NFake::TEvExecute{ new TTxChangeRoom() });
        env.SendSync(data.MakeRows(1000));

        env.SendSync(new TEvents::TEvPoison, false, true);

        TTestStarter starter;
        env.FireTablet(env.Edge, env.Tablet, [&env](const TActorId &tablet, TTabletStorageInfo *info) {
            return new TTestFlatTablet(env.Edge, tablet, info);
        }, 0, &starter);

        env->WaitFor("cutting history", [&] { return wasCutHistory >= 2; });
        UNIT_ASSERT(wasHardBarrier);
    }

    Y_UNIT_TEST(TestSeeOuterBlobs) {
        struct TTestStarter : NFake::TStarter {
            NFake::TStorageInfo* MakeTabletInfo(ui64 tablet, ui32 channels) noexcept override {
                auto *info = TStarter::MakeTabletInfo(tablet, channels);
                info->Channels[1].History.emplace_back(3, 1);
                info->Channels[2].History.emplace_back(1, 0);
                info->Channels[2].History.emplace_back(2, 2);
                return info;
            }
        };

        TMyEnvBase env;
        TRowsModel data;
        unsigned wasCutHistory = 0;
        auto &appData = env->GetAppData();
        appData.FeatureFlags.SetEnableCutHistory(true);
        auto observer = env.Env.AddObserver([&](TAutoPtr<IEventHandle>& ev) {
            switch (ev->GetTypeRewrite()) {
                case TEvTablet::EvCutTabletHistory: {
                    auto* event = ev->Get<TEvTablet::TEvCutTabletHistory>();
                    UNIT_ASSERT_VALUES_EQUAL(event->Record.GetChannel(), 2);
                    UNIT_ASSERT_LE(event->Record.GetFromGeneration(), 1);
                    ++wasCutHistory;
                    ev.Reset();
                    break;
                }
            }
        });

        env.FireTablet(env.Edge, env.Tablet, [&env](const TActorId &tablet, TTabletStorageInfo *info) {
            return new TTestFlatTablet(env.Edge, tablet, info);
        });

        env.WaitForWakeUp();

        TIntrusivePtr<TCompactionPolicy> policy = new TCompactionPolicy();

        env.SendSync(data.MakeScheme(std::move(policy)));
        env.SendSync(new NFake::TEvExecute{ new TTxChangeRoom() });
        env.SendSync(data.MakeRows(1000, 255));
        env.SendSync(data.MakeRows(255));

        env.SendSync(new TEvents::TEvPoison, false, true);

        TTestStarter starter;
        env.FireTablet(env.Edge, env.Tablet, [&env](const TActorId &tablet, TTabletStorageInfo *info) {
            return new TTestFlatTablet(env.Edge, tablet, info);
        }, 0, &starter);

        env->WaitFor("cutting history", [&] { return wasCutHistory >= 2; });
    }

    Y_UNIT_TEST(TestCutSameGroupTwice) {
        struct TTestStarter : NFake::TStarter {
            NFake::TStorageInfo* MakeTabletInfo(ui64 tablet, ui32 channels) noexcept override {
                auto *info = TStarter::MakeTabletInfo(tablet, channels);
                //info->Channels[0].History.emplace_back(1, 0);
                //info->Channels[1].History.emplace_back(0, 1);
                info->Channels[1].History.emplace_back(1, 1);
                info->Channels[1].History.emplace_back(2, 1);
                return info;
            }
        };

        TMyEnvBase env;
        auto &appData = env->GetAppData();
        appData.FeatureFlags.SetEnableCutHistory(true);
        TRowsModel data;
        unsigned wasCutHistory = 0;
        std::set<ui32> barriers;
        auto observer = env.Env.AddObserver([&](TAutoPtr<IEventHandle>& ev) {
            switch (ev->GetTypeRewrite()) {
                case TEvTablet::EvCutTabletHistory: {
                    auto* event = ev->Get<TEvTablet::TEvCutTabletHistory>();
                    UNIT_ASSERT_VALUES_EQUAL(event->Record.GetChannel(), 1);
                    UNIT_ASSERT_LE(event->Record.GetFromGeneration(), 2);
                    ++wasCutHistory;
                    ev.Reset();
                    break;
                }
                case TEvBlobStorage::EvCollectGarbage: {
                    auto* event = ev->Get<TEvBlobStorage::TEvCollectGarbage>();
                    if (event->Hard) {
                        barriers.insert(event->CollectGeneration);
                    }
                }
            }
        });

        env.FireTablet(env.Edge, env.Tablet, [&env](const TActorId &tablet, TTabletStorageInfo *info) {
            return new TTestFlatTablet(env.Edge, tablet, info);
        });

        env.WaitForWakeUp();

        TIntrusivePtr<TCompactionPolicy> policy = new TCompactionPolicy();

        env.SendSync(data.MakeScheme(std::move(policy)));
        env.SendSync(new NFake::TEvExecute{ new TTxChangeRoom() });
        env.SendSync(data.MakeRows(1000, 255));
        env.SendSync(data.MakeRows(255));

        env.SendSync(new TEvents::TEvPoison, false, true);

        TTestStarter starter;
        env.FireTablet(env.Edge, env.Tablet, [&env](const TActorId &tablet, TTabletStorageInfo *info) {
            return new TTestFlatTablet(env.Edge, tablet, info);
        }, 0, &starter);

        env->WaitFor("cutting history", [&] { return wasCutHistory >= 2; });
        // Both cut entries live in the same group, so their barriers (generations 0 and 1)
        // collapse into the higher one instead of racing each other on retries.
        UNIT_ASSERT_EQUAL(barriers, (std::set<ui32>{1}));
        env.SendSync(new TEvents::TEvPoison, false, true);
    }

    void CheckRestartAfterMoveDataCutsReassignedHistory(bool delayDataGc = false, bool delaySnapshotConfirmation = false) {
        struct TReassignedStarter : NFake::TStarter {
            bool RemoveOldHistory = false;
            NFake::TStorageInfo* MakeTabletInfo(ui64 tablet, ui32 channels) noexcept override {
                auto *info = TStarter::MakeTabletInfo(tablet, channels);
                // The first boot is generation 2, so the reassign takes effect on the next one.
                info->Channels[2].History.emplace_back(3, 3);
                if (RemoveOldHistory) {
                    info->Channels[2].History.erase(info->Channels[2].History.begin());
                }
                return info;
            }
        };

        struct TTxCheckPreservedRows : ITransaction {
            explicit TTxCheckPreservedRows(ui32 expectedRows) : ExpectedRows(expectedRows) {}

            bool Execute(TTransactionContext& txc, const TActorContext&) override {
                UNIT_ASSERT(txc.DB.GetScheme().GetTableInfo(TRowsModel::TableId));
                const TVector<NTable::TTag> tags{TRowsModel::ColumnKeyId, TRowsModel::ColumnValueId};
                auto iter = txc.DB.IterateRange(TRowsModel::TableId, {}, tags);
                ui32 rows = 0;
                for (;;) {
                    const auto ready = iter->Next(NTable::ENext::Data);
                    if (ready == NTable::EReady::Page) {
                        return false;
                    }
                    if (ready == NTable::EReady::Gone) {
                        break;
                    }
                    UNIT_ASSERT_VALUES_EQUAL(iter->Row().Get(0).AsValue<i64>(), ++rows);
                    UNIT_ASSERT_VALUES_EQUAL(iter->Row().Get(1).AsBuf(), TStringBuf("value"));
                }
                UNIT_ASSERT_VALUES_EQUAL(rows, ExpectedRows);
                return true;
            }

            void Complete(const TActorContext& ctx) override {
                ctx.Send(ctx.SelfID, new NFake::TEvReturn);
            }

            const ui32 ExpectedRows;
        };

        TMyEnvBase env;
        env->GetAppData().FeatureFlags.SetEnableCutHistory(true);
        TRowsModel data;
        std::set<ui32> cutChannels;
        std::set<TLogoBlobID> dataDeletions;
        bool moving = false;
        ui32 moveSnapshots = 0;
        ui32 secondSnapshotStep = 0;
        auto observer = env.Env.AddObserver([&](TAutoPtr<IEventHandle>& ev) {
            if (moving && ev->GetTypeRewrite() == TEvTablet::EvCommit) {
                const auto* commit = ev->Get<TEvTablet::TEvCommit>();
                for (const auto& blob : commit->GcLeft) {
                    if (blob.Channel() == 2 && blob.Generation() < commit->Generation) {
                        dataDeletions.insert(blob);
                    }
                }
                if (commit->IsSnapshot) {
                    ++moveSnapshots;
                    if (moveSnapshots == 2) {
                        secondSnapshotStep = commit->Step;
                    }
                    Cerr << "MoveData snapshot " << moveSnapshots << " at " << commit->Step << Endl;
                }
            }
            if (ev->GetTypeRewrite() == TEvTablet::EvCutTabletHistory) {
                const auto& record = ev->Get<TEvTablet::TEvCutTabletHistory>()->Record;
                UNIT_ASSERT_VALUES_EQUAL(record.GetFromGeneration(), 0);
                cutChannels.insert(record.GetChannel());
                ev.Reset();
            }
        });
        auto fire = [&](NFake::TStarter* starter) {
            env.FireTablet(env.Edge, env.Tablet, [&env](const TActorId &tablet, TTabletStorageInfo *info) {
                return new TTestFlatTablet(env.Edge, tablet, info);
            }, 0, starter);
            env.WaitForWakeUp();
        };

        fire(nullptr);
        env.SendSync(data.MakeScheme(new TCompactionPolicy()));
        // Keep schema on channel 1 and reassign only the data family on channel 2.
        env.SendSync(new NFake::TEvExecute{new TTxChangeRoom()});
        env.SendSync(data.MakeRows(1000));
        env.SendSync(new NFake::TEvCompact(TRowsModel::TableId));
        env.WaitFor<NFake::TEvCompacted>();
        env.SendSync(new TEvents::TEvPoison, false, true);
        // The tablet and its NFake::TOwner each acknowledge shutdown.
        env.WaitForGone();

        // Hive reassigns the channels and asks for MoveData as soon as the tablet is back.
        TReassignedStarter starter;
        fire(&starter);
        TBlockEvents<TEvBlobStorage::TEvCollectGarbage> delayedGc(env.Env, [&](const auto& ev) {
            const auto* gc = ev->Get();
            if (delayDataGc && gc->DoNotKeep) {
                for (const auto& blob : *gc->DoNotKeep) {
                    if (dataDeletions.contains(blob)) {
                        return true;
                    }
                }
            }
            return false;
        });
        TBlockEvents<TEvTablet::TEvSnapshotConfirmed> delayedConfirmations(env.Env, [&](const auto&) {
            return moving && delaySnapshotConfirmation;
        });
        moving = true;
        env.SendAsync(new TEvTablet::TEvMoveData());
        if (delayDataGc) {
            env->WaitFor("GC of reassigned data blobs", [&] { return !delayedGc.empty(); });
            // Let independent log commits finish while this storage group is slow.
            UNIT_ASSERT_C(!env.GrabEdgeEvent<TEvTablet::TEvMoveDataResponse>(TDuration::Seconds(1)),
                "MoveData must wait for data GC");
            Cerr << "Releasing data GC after " << moveSnapshots << " snapshots" << Endl;
            delayedGc.Stop().Unblock();
        }
        if (delaySnapshotConfirmation) {
            env->WaitFor("confirmation of the second vacuum snapshot", [&] {
                for (const auto& confirmation : delayedConfirmations) {
                    if (secondSnapshotStep && confirmation->Get()->Step == secondSnapshotStep) {
                        return true;
                    }
                }
                return false;
            });
            UNIT_ASSERT_C(!env.GrabEdgeEvent<TEvTablet::TEvMoveDataResponse>(TDuration::Seconds(1)),
                "MoveData must wait until the GC boundary advances");
            Cerr << "Releasing snapshot confirmation after " << moveSnapshots << " snapshots" << Endl;
            delayedConfirmations.Stop().Unblock();
        }
        TAutoPtr<IEventHandle> handle;
        const auto* response = env->GrabEdgeEventRethrow<TEvTablet::TEvMoveDataResponse>(handle);
        UNIT_ASSERT(response->Record.GetStatus() == NKikimrTabletBase::TEvMoveDataResponse::Success);
        UNIT_ASSERT_VALUES_EQUAL(moveSnapshots, 3);
        moving = false;
        env.SendSync(new TEvents::TEvPoison, false, true);
        // The tablet and its NFake::TOwner each acknowledge shutdown.
        env.WaitForGone();

        cutChannels.clear();
        fire(&starter);
        env->SimulateSleep(TDuration::Minutes(1));
        TStringBuilder cut;
        for (ui32 channel : cutChannels) {
            cut << channel << " ";
        }
        UNIT_ASSERT_C(cutChannels == (std::set<ui32>{2}), "channels cut: " << cut);
        env.SendSync(new NFake::TEvExecute{new TTxCheckPreservedRows(1000)});
        env.SendSync(new TEvents::TEvPoison, false, true);
        env.WaitForGone();

        // Apply the requested removal in the next tablet boot's storage info.
        starter.RemoveOldHistory = true;
        fire(&starter);
        env.SendSync(new NFake::TEvExecute{new TTxCheckPreservedRows(1000)});
        env.SendSync(new TEvents::TEvPoison, false, true);
        // The tablet and its NFake::TOwner each acknowledge shutdown.
        env.WaitForGone();
    }

    Y_UNIT_TEST(RestartAfterMoveDataCutsReassignedHistory) {
        CheckRestartAfterMoveDataCutsReassignedHistory();
    }

    Y_UNIT_TEST(DelayedDataGcRestartAfterMoveDataCutsReassignedHistory) {
        CheckRestartAfterMoveDataCutsReassignedHistory(true);
    }

    Y_UNIT_TEST(DelayedSnapshotConfirmationRestartAfterMoveDataCutsReassignedHistory) {
        CheckRestartAfterMoveDataCutsReassignedHistory(false, true);
    }

}

Y_UNIT_TEST_SUITE(TFlatTableExecutor_Gc) {
    Y_UNIT_TEST(TestFailedGcAfterReboot) {
        TMyEnvBase env;
        TRowsModel rows;

        //env->SetLogPriority(NKikimrServices::RESOURCE_BROKER, NActors::NLog::PRI_DEBUG);
        //env->SetLogPriority(NKikimrServices::TABLET_EXECUTOR, NActors::NLog::PRI_DEBUG);

        env.FireTablet(env.Edge, env.Tablet, [&env](const TActorId &tablet, TTabletStorageInfo *info) {
            return new TTestFlatTablet(env.Edge, tablet, info);
        });
        env.WaitForWakeUp();

        TIntrusivePtr<TCompactionPolicy> policy = new TCompactionPolicy;

        env.SendSync(rows.MakeScheme(std::move(policy)));
        env.SendSync(rows.MakeRows(1));

        std::vector<std::pair<ui32, ui32>> gcBarriers;
        auto gcRequestObserver = env->AddObserver<TEvBlobStorage::TEvCollectGarbage>([&](auto & ev) {
            auto* msg = ev->Get();
            if (msg->Channel == 1) {
                Cerr << "... observed " << msg->ToString() << Endl;
                gcBarriers.emplace_back(msg->CollectGeneration, msg->CollectStep);
            }
        });

        std::deque<TEvBlobStorage::TEvCollectGarbageResult::TPtr> gcResults;
        auto gcResultObserver = env->AddObserver<TEvBlobStorage::TEvCollectGarbageResult>([&](auto& ev) {
            auto* msg = ev->Get();
            if (msg->Channel == 1 && msg->PerGenerationCounter == 1) {
                Cerr << "... intercepted " << msg->ToString() << Endl;
                gcResults.push_back(std::move(ev));
            }
        });

        Cerr << "... restarting tablet" << Endl;
        env.SendSync(new TEvents::TEvPoison, false, true);
        env.WaitForGone();
        env.FireTablet(env.Edge, env.Tablet, [&env](const TActorId &tablet, TTabletStorageInfo *info) {
            return new TTestFlatTablet(env.Edge, tablet, info);
        });
        env.WaitForWakeUp();

        env->SimulateSleep(TDuration::MilliSeconds(10));
        UNIT_ASSERT_VALUES_EQUAL(gcBarriers.size(), 1u);
        UNIT_ASSERT_VALUES_EQUAL(gcResults.size(), 1u);
        UNIT_ASSERT_VALUES_EQUAL(gcBarriers[0].second, 0u);

        // Replace gc result with an error
        Cerr << "... faking a gc error" << Endl;
        {
            gcResultObserver.Remove();
            gcResults.front()->Get()->Status = NKikimrProto::ERROR;
            env->Send(gcResults.front().Release(), 0, true);
            gcResults.pop_front();
        }

        // This write will incidentally cause a new gc attempt
        env.SendSync(rows.MakeRows(1), /* retry */ true);

        env->SimulateSleep(TDuration::MilliSeconds(10));
        UNIT_ASSERT_C(gcBarriers.size() >= 2, gcBarriers.size());
        UNIT_ASSERT_C(gcBarriers[0] <= gcBarriers[1], "unexpected barrier decrease");
    }
}

Y_UNIT_TEST_SUITE(TFlatTableExecutor_LowPriorityTxs) {
    struct TTxState {
        int Executed = 0;
        int Completed = 0;
        int Destroyed = 0;
    };

    struct TSimpleTx : public ITransaction {
        TTxState& State;

        TSimpleTx(TTxState& state)
            : State(state)
        {}

        bool Execute(TTransactionContext&, const TActorContext&) override {
            ++State.Executed;
            return true;
        }

        void Complete(const TActorContext&) override {
            ++State.Completed;
        }

        ~TSimpleTx() {
            ++State.Destroyed;
        }
    };

    struct TAllocatingTx : public ITransaction {
        TTxState& State;

        TAllocatingTx(TTxState& state)
            : State(state)
        {}

        bool Execute(TTransactionContext& txc, const TActorContext&) override {
            ++State.Executed;
            // Keep requesting 2GB more...
            txc.RequestMemory(2ULL * 1024 * 1024 * 1024);
            return false;
        }

        void Complete(const TActorContext&) override {
            ++State.Completed;
        }

        ~TAllocatingTx() {
            ++State.Destroyed;
        }
    };

    struct TCallbackTx : public TSimpleTx {
        using TCallback = std::function<bool(TTransactionContext&, const TActorContext&)>;

        TCallbackTx(TTxState& state, TCallback callback)
            : TSimpleTx(state)
            , Callback(std::move(callback))
        {}

        bool Execute(TTransactionContext& txc, const TActorContext& ctx) override {
            ++State.Executed;
            return Callback(txc, ctx);
        }

        TCallback Callback;
    };

    Y_UNIT_TEST(TestHelpNormalQueue) {
        TMyEnvBase env;
        env.FireDummyTablet();

        TTxState first, second, third;
        env.SendSync(new NFake::TEvExecute{[&](auto* x, const auto& ctx) {
            x->Enqueue(new TCallbackTx(first, [&](auto&, const auto&) {
                UNIT_ASSERT(!x->TryExecuteReadyTransaction()); // No nested execution.
                return true;
            }));
            x->Enqueue(new TSimpleTx(second));
            UNIT_ASSERT(x->TryExecuteReadyTransaction());
            UNIT_ASSERT_VALUES_EQUAL(first.Executed, 1);
            UNIT_ASSERT_VALUES_EQUAL(second.Executed, 0);
            UNIT_ASSERT(x->TryExecuteReadyTransaction());
            UNIT_ASSERT_VALUES_EQUAL(second.Executed, 1);
            UNIT_ASSERT(!x->TryExecuteReadyTransaction());

            // Both posted activations remain; one can serve a new transaction
            // and the other must safely handle an empty queue.
            x->Enqueue(new TSimpleTx(third));
            ctx.Send(ctx.SelfID, new NFake::TEvExecute{[&](auto* x, const auto& ctx) {
                UNIT_ASSERT_VALUES_EQUAL(third.Executed, 1);
                UNIT_ASSERT(!x->TryExecuteReadyTransaction());
                ctx.Send(ctx.SelfID, new NFake::TEvReturn);
            }});
        }});
    }

    Y_UNIT_TEST(TestHelpLowPriorityQueue) {
        TMyEnvBase env;
        env.FireDummyTablet();

        TTxState normal, first, second, third, fourth;
        env.SendSync(new NFake::TEvExecute{[&](auto* x, const auto& ctx) {
            x->EnqueueLowPriority(new TSimpleTx(first));
            x->EnqueueLowPriority(new TSimpleTx(second));
            x->Enqueue(new TSimpleTx(normal));
            UNIT_ASSERT(x->TryExecuteReadyTransaction());
            UNIT_ASSERT_VALUES_EQUAL(normal.Executed, 1);
            UNIT_ASSERT_VALUES_EQUAL(first.Executed, 0);
            UNIT_ASSERT(x->TryExecuteReadyTransaction());
            UNIT_ASSERT_VALUES_EQUAL(first.Executed, 1);
            UNIT_ASSERT_VALUES_EQUAL(second.Executed, 0);
            UNIT_ASSERT(x->TryExecuteReadyTransaction());
            UNIT_ASSERT_VALUES_EQUAL(second.Executed, 1);
            UNIT_ASSERT(!x->TryExecuteReadyTransaction());

            // The posted normal and low-priority activations must safely
            // consume an empty queue without executing any transaction twice.
            ctx.Send(ctx.SelfID, new NFake::TEvExecute{[&](auto* x, const auto& ctx) {
                UNIT_ASSERT(!x->TryExecuteReadyTransaction());
                // After the stale events have been consumed, new low-priority
                // work must still activate, one transaction per mailbox turn.
                x->EnqueueLowPriority(new TSimpleTx(third));
                x->EnqueueLowPriority(new TSimpleTx(fourth));
                ctx.Send(ctx.SelfID, new NFake::TEvExecute{[&](auto*, const auto& ctx) {
                    UNIT_ASSERT_VALUES_EQUAL(third.Executed, 1);
                    UNIT_ASSERT_VALUES_EQUAL(fourth.Executed, 0);
                    ctx.Send(ctx.SelfID, new NFake::TEvExecute{[&](auto*, const auto& ctx) {
                        UNIT_ASSERT_VALUES_EQUAL(fourth.Executed, 1);
                        ctx.Send(ctx.SelfID, new NFake::TEvReturn);
                    }});
                }});
            }});
        }});
        for (const auto* state : {&normal, &first, &second, &third, &fourth}) {
            UNIT_ASSERT_VALUES_EQUAL(state->Executed, 1);
            UNIT_ASSERT_VALUES_EQUAL(state->Completed, 1);
            UNIT_ASSERT_VALUES_EQUAL(state->Destroyed, 1);
        }
    }

    Y_UNIT_TEST(TestEnqueueCancel) {
        TMyEnvBase env;

        env.FireDummyTablet();

        TTxState tx1, tx2, tx3;
        ui64 id1 = 0;
        ui64 id2 = 0;
        ui64 id3 = 0;
        env.SendSync(new NFake::TEvExecute{[&](auto*, const auto& ctx) {
            ctx.Send(ctx.SelfID, new NFake::TEvExecute{[&](auto* x, const auto& ctx) {
                id1 = x->EnqueueLowPriority(new TSimpleTx(tx1));
                Y_ENSURE(tx1.Executed == 0);
                id2 = x->Enqueue(new TSimpleTx(tx2));
                Y_ENSURE(tx2.Executed == 0);
                id3 = x->Enqueue(new TSimpleTx(tx3));
                Y_ENSURE(tx3.Executed == 0);
                // Validate this new mailbox event is handled after tx3 is executed and destroyed, i.e. it's high priority
                ctx.Send(ctx.SelfID, new NFake::TEvExecute{[&](auto*, const auto&) {
                    Y_ENSURE(tx3.Executed == 1);
                    Y_ENSURE(tx3.Destroyed == 1);
                }});
            }});
            ctx.Send(ctx.SelfID, new NFake::TEvExecute{[&](auto* x, const auto&) {
                Y_ENSURE(id1 != 0);
                Y_ENSURE(tx1.Executed == 0);
                Y_ENSURE(tx1.Destroyed == 0);
                bool ok = x->CancelTransaction(id1);
                Y_ENSURE(ok);
                Y_ENSURE(tx1.Destroyed == 1);
            }});
            ctx.Send(ctx.SelfID, new NFake::TEvExecute{[&](auto* x, const auto&) {
                Y_ENSURE(id2 != 0);
                Y_ENSURE(tx2.Executed == 0);
                Y_ENSURE(tx2.Destroyed == 0);
                bool ok = x->CancelTransaction(id2);
                Y_ENSURE(ok);
                Y_ENSURE(tx2.Destroyed == 1);
            }});
            ctx.Send(ctx.SelfID, new NFake::TEvExecute{[&](auto*, const auto& ctx) {
                ctx.Send(ctx.SelfID, new NFake::TEvExecute{[&](auto*, const auto& ctx) {
                    ctx.Send(ctx.SelfID, new NFake::TEvReturn);
                }});
            }});
        }});
    }

    Y_UNIT_TEST(TestLowPriority) {
        TMyEnvBase env;

        env.FireDummyTablet();

        TTxState tx1, tx2;
        ui64 id1 = 0;
        ui64 id2 = 0;
        env.SendSync(new NFake::TEvExecute{[&](auto*, const auto& ctx) {
            ctx.Send(ctx.SelfID, new NFake::TEvExecute{[&](auto* x, const auto& ctx) {
                id1 = x->EnqueueLowPriority(new TSimpleTx(tx1));
                Y_ENSURE(tx1.Executed == 0);
                id2 = x->EnqueueLowPriority(new TSimpleTx(tx2));
                Y_ENSURE(tx2.Executed == 0);
                ctx.Send(ctx.SelfID, new NFake::TEvExecute{[&](auto*, const auto& ctx) {
                    Y_ENSURE(tx1.Executed == 1);
                    Y_ENSURE(tx1.Completed == 1);
                    Y_ENSURE(tx1.Destroyed == 1);
                    Y_ENSURE(tx2.Executed == 0);
                    Y_ENSURE(tx2.Destroyed == 0);
                    ctx.Send(ctx.SelfID, new NFake::TEvExecute{[&](auto*, const auto& ctx) {
                        Y_ENSURE(tx2.Executed == 1);
                        Y_ENSURE(tx2.Completed == 1);
                        Y_ENSURE(tx2.Destroyed == 1);
                        ctx.Send(ctx.SelfID, new NFake::TEvReturn);
                    }});
                }});
            }});
        }});
    }

    Y_UNIT_TEST(TestLowPriorityCancel) {
        TMyEnvBase env;

        env.FireDummyTablet();

        TTxState tx1, tx2;
        ui64 id1 = 0;
        ui64 id2 = 0;
        env.SendSync(new NFake::TEvExecute{[&](auto*, const auto& ctx) {
            ctx.Send(ctx.SelfID, new NFake::TEvExecute{[&](auto* x, const auto& ctx) {
                id1 = x->EnqueueLowPriority(new TSimpleTx(tx1));
                Y_ENSURE(tx1.Executed == 0);
                id2 = x->EnqueueLowPriority(new TSimpleTx(tx2));
                Y_ENSURE(tx2.Executed == 0);
                // The next new mailbox event is supposed to execute after tx1 is executed, but before tx2
                ctx.Send(ctx.SelfID, new NFake::TEvExecute{[&](auto* x, const auto& ctx) {
                    Y_ENSURE(tx1.Executed == 1);
                    Y_ENSURE(tx1.Destroyed == 1);
                    bool ok1 = x->CancelTransaction(id1);
                    Y_ENSURE(!ok1); // cannot cancel executed transaction
                    Y_ENSURE(tx2.Executed == 0);
                    Y_ENSURE(tx2.Destroyed == 0);
                    bool ok2 = x->CancelTransaction(id2);
                    Y_ENSURE(ok2);
                    Y_ENSURE(tx2.Executed == 0);
                    Y_ENSURE(tx2.Destroyed == 1);
                    ctx.Send(ctx.SelfID, new NFake::TEvExecute{[&](auto*, const auto& ctx) {
                        ctx.Send(ctx.SelfID, new NFake::TEvReturn);
                    }});
                }});
            }});
            ctx.Send(ctx.SelfID, new NFake::TEvExecute{[&](auto*, const auto&) {
                Y_ENSURE(id1 != 0);
                Y_ENSURE(tx1.Executed == 0);
                Y_ENSURE(tx1.Destroyed == 0);
            }});
            ctx.Send(ctx.SelfID, new NFake::TEvExecute{[&](auto*, const auto&) {
                Y_ENSURE(id2 != 0);
                Y_ENSURE(tx2.Executed == 0);
                Y_ENSURE(tx2.Destroyed == 0);
            }});
        }});
    }

    Y_UNIT_TEST(TestLowPriorityAllocatingCancel) {
        TMyEnvBase env;

        env.FireDummyTablet();

        TTxState tx1, tx2;
        ui64 id1 = 0;
        ui64 id2 = 0;
        env.SendSync(new NFake::TEvExecute{[&](auto*, const auto& ctx) {
            ctx.Send(ctx.SelfID, new NFake::TEvExecute{[&](auto* x, const auto& ctx) {
                id1 = x->EnqueueLowPriority(new TAllocatingTx(tx1));
                id2 = x->EnqueueLowPriority(new TSimpleTx(tx2));
                ctx.Send(ctx.SelfID, new NFake::TEvExecute{[&](auto* x, const auto& ctx) {
                    Y_ENSURE(tx1.Executed == 1);
                    Y_ENSURE(tx1.Destroyed == 0);
                    bool ok = x->CancelTransaction(id1);
                    Y_ENSURE(ok);
                    // Transaction is requesting more memory and cannot be destroyed
                    Y_ENSURE(tx1.Destroyed == 0);
                    ctx.Send(ctx.SelfID, new NFake::TEvExecute{[&](auto*, const auto&) {
                        Y_ENSURE(tx2.Executed == 1);
                        Y_ENSURE(tx2.Completed == 1);
                        Y_ENSURE(tx2.Destroyed == 1);
                    }});
                    ctx.Schedule(TDuration::MilliSeconds(1), new NFake::TEvExecute{[&](auto*, const auto& ctx) {
                        // We should observe tx1 destroyed eventually, not executing again
                        Y_ENSURE(tx1.Executed == 1);
                        Y_ENSURE(tx1.Completed == 0);
                        Y_ENSURE(tx1.Destroyed == 1);
                        ctx.Send(ctx.SelfID, new NFake::TEvReturn);
                    }});
                }});
            }});
        }});
    }
}

Y_UNIT_TEST_SUITE(TFlatTableExecutor_Exceptions) {
    struct TTxExecuteThrowException : public ITransaction {
        bool Execute(TTransactionContext&, const TActorContext&) override {
            throw std::runtime_error("test");
        }

        void Complete(const TActorContext&) override {
            // not reached
        }
    };

    Y_UNIT_TEST(TestTabletExecuteExceptionDirect) {
        TMyEnvBase env;
        env->GetAppData().FeatureFlags.SetEnableTabletRestartOnUnhandledExceptions(true);

        env.FireDummyTablet();

        env.SendAsync(new NFake::TEvExecute([&](auto* x, const auto& ctx) {
            x->Execute(new TTxExecuteThrowException, ctx);
        }));
        env.WaitForGone();
    }

    Y_UNIT_TEST(TestTabletExecuteExceptionEnqueue) {
        TMyEnvBase env;
        env->GetAppData().FeatureFlags.SetEnableTabletRestartOnUnhandledExceptions(true);

        env.FireDummyTablet();

        env.SendAsync(new NFake::TEvExecute([&](auto* x, const auto&) {
            x->Enqueue(new TTxExecuteThrowException);
        }));
        env.WaitForGone();
    }
}

Y_UNIT_TEST_SUITE(TFlatTableExecutor_Truncate) {

    struct TTxTruncateAndWrite : public ITransaction {
        i64 Count;

        TTxTruncateAndWrite(i64 count) : Count(count) {}

        bool Execute(TTransactionContext& txc, const TActorContext&) override {
            txc.DB.Truncate(TRowsModel::TableId);

            for (i64 keyValue = 101; keyValue < 101 + Count; ++keyValue) {
                const auto key = NScheme::TInt64::TInstance(keyValue);

                TString str = "value";
                const auto val = NScheme::TString::TInstance(str);
                NTable::TUpdateOp ops{ TRowsModel::ColumnValueId, NTable::ECellOp::Set, val };

                txc.DB.Update(TRowsModel::TableId, NTable::ERowOp::Upsert, { key }, { ops });
            }

            // Verify we can see our own changes, but not the pre-truncation state
            for (i64 keyId = 1; keyId < 200; ++keyId) {
                TVector<NTable::TTag> tags;
                tags.push_back(TRowsModel::ColumnValueId);
                TVector<TRawTypeValue> key;
                key.emplace_back(&keyId, sizeof(keyId), NScheme::TInt64::TypeId);

                NTable::TRowState row;
                auto ready = txc.DB.Select(TRowsModel::TableId, key, tags, row);
                if (ready == NTable::EReady::Page) {
                    return false;
                }
                bool expect = keyId >= 101 && keyId < (101 + Count);
                if (!expect) {
                    Y_ENSURE(ready == NTable::EReady::Gone, "Found unexpected key " << keyId);
                    continue;
                }
                Y_ENSURE(ready == NTable::EReady::Data, "Failed to find key " << keyId);
                Y_ENSURE(row.GetRowState() == NTable::ERowOp::Upsert);
                TStringBuf selected = row.Get(0).AsBuf();
                TString expected = "value";
                Y_ENSURE(selected == expected);
            }

            return true;
        }

        void Complete(const TActorContext& ctx) override {
            ctx.Send(ctx.SelfID, new NFake::TEvReturn);
        }
    };

    struct TTxCheckRows : public ITransaction {
        bool ExpectOld;
        i64 ExpectNew;

        TTxCheckRows(bool expectOld, i64 expectNew)
            : ExpectOld(expectOld)
            , ExpectNew(expectNew)
        {}

        bool Execute(TTransactionContext &txc, const TActorContext &) override {
            for (i64 keyId = 1; keyId < 200; ++keyId) {
                TVector<NTable::TTag> tags;
                tags.push_back(TRowsModel::ColumnValueId);
                TVector<TRawTypeValue> key;
                key.emplace_back(&keyId, sizeof(keyId), NScheme::TInt64::TypeId);
                NTable::TRowState row;
                auto ready = txc.DB.Select(TRowsModel::TableId, key, tags, row);
                if (ready == NTable::EReady::Page) {
                    return false;
                }
                bool expect = keyId <= 100 ? ExpectOld : (keyId < (101 + ExpectNew));
                if (!expect) {
                    Y_ENSURE(ready == NTable::EReady::Gone, "Found unexpected key " << keyId);
                    continue;
                }
                Y_ENSURE(ready == NTable::EReady::Data, "Failed to find key " << keyId);
                Y_ENSURE(row.GetRowState() == NTable::ERowOp::Upsert);
                TStringBuf selected = row.Get(0).AsBuf();
                TString expected = "value";
                Y_ENSURE(selected == expected);
            }

            return true;
        }

        void Complete(const TActorContext &ctx) override {
            ctx.Send(ctx.SelfID, new NFake::TEvReturn);
        }
    };

    Y_UNIT_TEST(Truncate) {
        TMyEnvBase env;
        TRowsModel rows;

        env->SetLogPriority(NKikimrServices::TABLET_EXECUTOR, NActors::NLog::PRI_DEBUG);

        // Start the first tablet
        env.FireTablet(env.Edge, env.Tablet, [&env](const TActorId &tablet, TTabletStorageInfo *info) {
            return new TTestFlatTablet(env.Edge, tablet, info);
        });
        env.WaitForWakeUp();

        // Init schema
        {
            TIntrusivePtr<TCompactionPolicy> policy = new TCompactionPolicy();
            env.SendSync(rows.MakeScheme(std::move(policy)));
        }

        // Insert 100 rows
        Cerr << "...inserting rows" << Endl;
        env.SendSync(rows.MakeRows(100, 0, 100));

        Cerr << "...checking rows (expecting old)" << Endl;
        env.SendSync(new NFake::TEvExecute{ new TTxCheckRows(true, 0) });

        Cerr << "...truncating table" << Endl;
        env.SendSync(new NFake::TEvExecute{ new TTxTruncateAndWrite(0) });

        Cerr << "...checking rows (expecting nothing)" << Endl;
        env.SendSync(new NFake::TEvExecute{ new TTxCheckRows(false, 0) });

        for (int i = 0; i < 2; ++i) {
            Cerr << "...restarting tablet" << Endl;
            env.SendSync(new TEvents::TEvPoison, false, true);
            env.WaitForGone();
            env.FireTablet(env.Edge, env.Tablet, [&env](const TActorId &tablet, TTabletStorageInfo *info) {
                return new TTestFlatTablet(env.Edge, tablet, info);
            });
            env.WaitForWakeUp();

            Cerr << "...checking rows (expecting nothing)" << Endl;
            env.SendSync(new NFake::TEvExecute{ new TTxCheckRows(false, 0) }, /* retry */ true);
        }
    }

    Y_UNIT_TEST(TruncateAndWrite) {
        TMyEnvBase env;
        TRowsModel rows;

        env->SetLogPriority(NKikimrServices::TABLET_EXECUTOR, NActors::NLog::PRI_DEBUG);

        // Start the first tablet
        env.FireTablet(env.Edge, env.Tablet, [&env](const TActorId &tablet, TTabletStorageInfo *info) {
            return new TTestFlatTablet(env.Edge, tablet, info);
        });
        env.WaitForWakeUp();

        // Init schema
        {
            TIntrusivePtr<TCompactionPolicy> policy = new TCompactionPolicy();
            env.SendSync(rows.MakeScheme(std::move(policy)));
        }

        // Insert 100 rows
        Cerr << "...inserting rows" << Endl;
        env.SendSync(rows.MakeRows(100, 0, 100));

        Cerr << "...checking rows (expecting old)" << Endl;
        env.SendSync(new NFake::TEvExecute{ new TTxCheckRows(true, 0) });

        Cerr << "...truncating and writing to table" << Endl;
        env.SendSync(new NFake::TEvExecute{ new TTxTruncateAndWrite(4) });

        // Check all added rows one-by-one
        Cerr << "...checking rows (expecting new)" << Endl;
        env.SendSync(new NFake::TEvExecute{ new TTxCheckRows(false, 4) });

        for (int i = 0; i < 2; ++i) {
            Cerr << "...restarting tablet" << Endl;
            env.SendSync(new TEvents::TEvPoison, false, true);
            env.WaitForGone();
            env.FireTablet(env.Edge, env.Tablet, [&env](const TActorId &tablet, TTabletStorageInfo *info) {
                return new TTestFlatTablet(env.Edge, tablet, info);
            });
            env.WaitForWakeUp();

            Cerr << "...checking rows (expecting new)" << Endl;
            env.SendSync(new NFake::TEvExecute{ new TTxCheckRows(false, 4) }, /* retry */ true);
        }
    }

    Y_UNIT_TEST(TruncateWhileCompacting) {
        TMyEnvBase env;
        TRowsModel rows;

        env->SetLogPriority(NKikimrServices::TABLET_EXECUTOR, NActors::NLog::PRI_DEBUG);

        // Start the first tablet
        env.FireTablet(env.Edge, env.Tablet, [&env](const TActorId &tablet, TTabletStorageInfo *info) {
            return new TTestFlatTablet(env.Edge, tablet, info);
        });
        env.WaitForWakeUp();

        // Init schema
        {
            TIntrusivePtr<TCompactionPolicy> policy = new TCompactionPolicy();
            env.SendSync(rows.MakeScheme(std::move(policy)));
        }

        // Insert 100 rows
        Cerr << "...inserting rows" << Endl;
        env.SendSync(rows.MakeRows(100, 0, 100));

        TBlockEvents<NOps::TEvResult> blockedCompaction(env.Env);

        // Force a full compaction for a table
        env.SendSync(new NFake::TEvCompact(TRowsModel::TableId));

        env->WaitFor("blocked compaction", [&]{ return blockedCompaction.size() > 0; });

        Cerr << "...checking rows (expecting old)" << Endl;
        env.SendSync(new NFake::TEvExecute{ new TTxCheckRows(true, 0) });

        Cerr << "...truncating table" << Endl;
        env.SendSync(new NFake::TEvExecute{ new TTxTruncateAndWrite(0) });

        blockedCompaction.Stop().Unblock();

        // Compaction must finish (albeit empty)
        env.WaitFor<NFake::TEvCompacted>();

        Cerr << "...checking rows (expecting nothing)" << Endl;
        env.SendSync(new NFake::TEvExecute{ new TTxCheckRows(false, 0) });

        for (int i = 0; i < 2; ++i) {
            Cerr << "...restarting tablet" << Endl;
            env.SendSync(new TEvents::TEvPoison, false, true);
            env.WaitForGone();
            env.FireTablet(env.Edge, env.Tablet, [&env](const TActorId &tablet, TTabletStorageInfo *info) {
                return new TTestFlatTablet(env.Edge, tablet, info);
            });
            env.WaitForWakeUp();

            Cerr << "...checking rows (expecting nothing)" << Endl;
            env.SendSync(new NFake::TEvExecute{ new TTxCheckRows(false, 0) }, /* retry */ true);
        }
    }

    Y_UNIT_TEST(TruncateAndWriteWhileCompacting) {
        TMyEnvBase env;
        TRowsModel rows;

        env->SetLogPriority(NKikimrServices::TABLET_EXECUTOR, NActors::NLog::PRI_DEBUG);

        // Start the first tablet
        env.FireTablet(env.Edge, env.Tablet, [&env](const TActorId &tablet, TTabletStorageInfo *info) {
            return new TTestFlatTablet(env.Edge, tablet, info);
        });
        env.WaitForWakeUp();

        // Init schema
        {
            TIntrusivePtr<TCompactionPolicy> policy = new TCompactionPolicy();
            env.SendSync(rows.MakeScheme(std::move(policy)));
        }

        // Insert 100 rows
        Cerr << "...inserting rows" << Endl;
        env.SendSync(rows.MakeRows(100, 0, 100));

        TBlockEvents<NOps::TEvResult> blockedCompaction(env.Env);

        // Force a full compaction for a table
        env.SendSync(new NFake::TEvCompact(TRowsModel::TableId));

        env->WaitFor("blocked compaction", [&]{ return blockedCompaction.size() > 0; });

        Cerr << "...checking rows (expecting old)" << Endl;
        env.SendSync(new NFake::TEvExecute{ new TTxCheckRows(true, 0) });

        Cerr << "...truncating and writing to table" << Endl;
        env.SendSync(new NFake::TEvExecute{ new TTxTruncateAndWrite(4) });

        blockedCompaction.Stop().Unblock();

        // Compaction must finish
        env.WaitFor<NFake::TEvCompacted>();

        Cerr << "...checking rows (expecting new)" << Endl;
        env.SendSync(new NFake::TEvExecute{ new TTxCheckRows(false, 4) });

        for (int i = 0; i < 2; ++i) {
            Cerr << "...restarting tablet" << Endl;
            env.SendSync(new TEvents::TEvPoison, false, true);
            env.WaitForGone();
            env.FireTablet(env.Edge, env.Tablet, [&env](const TActorId &tablet, TTabletStorageInfo *info) {
                return new TTestFlatTablet(env.Edge, tablet, info);
            });
            env.WaitForWakeUp();

            Cerr << "...checking rows (expecting new)" << Endl;
            env.SendSync(new NFake::TEvExecute{ new TTxCheckRows(false, 4) }, /* retry */ true);
        }
    }

    Y_UNIT_TEST(CompactThenTruncate) {
        TMyEnvBase env;
        TRowsModel rows;

        env->SetLogPriority(NKikimrServices::TABLET_EXECUTOR, NActors::NLog::PRI_DEBUG);

        // Start the first tablet
        env.FireTablet(env.Edge, env.Tablet, [&env](const TActorId &tablet, TTabletStorageInfo *info) {
            return new TTestFlatTablet(env.Edge, tablet, info);
        });
        env.WaitForWakeUp();

        // Init schema
        {
            TIntrusivePtr<TCompactionPolicy> policy = new TCompactionPolicy();
            env.SendSync(rows.MakeScheme(std::move(policy)));
        }

        // Insert 100 rows
        Cerr << "...inserting rows" << Endl;
        env.SendSync(rows.MakeRows(100, 0, 100));

        // Force a full compaction for a table
        Cerr << "...compacting table" << Endl;
        env.SendSync(new NFake::TEvCompact(TRowsModel::TableId));
        env.WaitFor<NFake::TEvCompacted>();

        Cerr << "...checking rows (expecting old)" << Endl;
        env.SendSync(new NFake::TEvExecute{ new TTxCheckRows(true, 0) });

        Cerr << "...truncating table" << Endl;
        env.SendSync(new NFake::TEvExecute{ new TTxTruncateAndWrite(0) });

        Cerr << "...checking rows (expecting nothing)" << Endl;
        env.SendSync(new NFake::TEvExecute{ new TTxCheckRows(false, 0) });

        for (int i = 0; i < 2; ++i) {
            Cerr << "...restarting tablet" << Endl;
            env.SendSync(new TEvents::TEvPoison, false, true);
            env.WaitForGone();
            env.FireTablet(env.Edge, env.Tablet, [&env](const TActorId &tablet, TTabletStorageInfo *info) {
                return new TTestFlatTablet(env.Edge, tablet, info);
            });
            env.WaitForWakeUp();

            Cerr << "...checking rows (expecting nothing)" << Endl;
            env.SendSync(new NFake::TEvExecute{ new TTxCheckRows(false, 0) }, /* retry */ true);
        }
    }

    Y_UNIT_TEST(CompactThenTruncateAndWrite) {
        TMyEnvBase env;
        TRowsModel rows;

        env->SetLogPriority(NKikimrServices::TABLET_EXECUTOR, NActors::NLog::PRI_DEBUG);

        // Start the first tablet
        env.FireTablet(env.Edge, env.Tablet, [&env](const TActorId &tablet, TTabletStorageInfo *info) {
            return new TTestFlatTablet(env.Edge, tablet, info);
        });
        env.WaitForWakeUp();

        // Init schema
        {
            TIntrusivePtr<TCompactionPolicy> policy = new TCompactionPolicy();
            env.SendSync(rows.MakeScheme(std::move(policy)));
        }

        // Insert 100 rows
        Cerr << "...inserting rows" << Endl;
        env.SendSync(rows.MakeRows(100, 0, 100));

        // Force a full compaction for a table
        Cerr << "...compacting table" << Endl;
        env.SendSync(new NFake::TEvCompact(TRowsModel::TableId));
        env.WaitFor<NFake::TEvCompacted>();

        Cerr << "...checking rows (expecting old)" << Endl;
        env.SendSync(new NFake::TEvExecute{ new TTxCheckRows(true, 0) });

        Cerr << "...truncating and writing to table" << Endl;
        env.SendSync(new NFake::TEvExecute{ new TTxTruncateAndWrite(4) });

        Cerr << "...checking rows (expecting new)" << Endl;
        env.SendSync(new NFake::TEvExecute{ new TTxCheckRows(false, 4) });

        for (int i = 0; i < 2; ++i) {
            Cerr << "...restarting tablet" << Endl;
            env.SendSync(new TEvents::TEvPoison, false, true);
            env.WaitForGone();
            env.FireTablet(env.Edge, env.Tablet, [&env](const TActorId &tablet, TTabletStorageInfo *info) {
                return new TTestFlatTablet(env.Edge, tablet, info);
            });
            env.WaitForWakeUp();

            Cerr << "...checking rows (expecting new)" << Endl;
            env.SendSync(new NFake::TEvExecute{ new TTxCheckRows(false, 4) }, /* retry */ true);
        }
    }

    struct TTruncateRedoObserver : public NTable::IRedoObserver {
        THashSet<i64> Keys;
        TVector<i64> Events;
        ui32 Truncates = 0;

        void OnRedoUpdate(ui32 table, NTable::ERowOp op, TArrayRef<const TRawTypeValue> key,
                TArrayRef<const NTable::TUpdateOp>, TArrayRef<const NPageCollection::TMemGlob>,
                TRowVersion, ui64, ui32) override
        {
            UNIT_ASSERT_VALUES_EQUAL(table, ui32(TRowsModel::TableId));
            UNIT_ASSERT_VALUES_EQUAL(key.size(), 1);
            const i64 value = TCell(key[0].AsRef()).AsValue<i64>();
            Events.push_back(value);
            if (op == NTable::ERowOp::Erase) {
                Keys.erase(value);
            } else {
                Keys.insert(value);
            }
        }

        void OnRedoCommit(ui32, ui64, TRowVersion) override {}
        void OnRedoRemove(ui32, ui64) override {}

        void OnTruncate(ui32 table) override {
            UNIT_ASSERT_VALUES_EQUAL(table, ui32(TRowsModel::TableId));
            Keys.clear();
            Events.push_back(-1);
            ++Truncates;
        }
    };

    class TObservedTablet : public TTestFlatTablet {
    public:
        TObservedTablet(const TActorId& sender, const TActorId& tablet, TTabletStorageInfo* info,
                TTruncateRedoObserver& observer)
            : TTestFlatTablet(sender, tablet, info)
            , Observer(observer)
        {}

        NTable::IRedoObserver* GetFollowerRedoObserver() override {
            return &Observer;
        }

    private:
        TTruncateRedoObserver& Observer;
    };

    void CheckTruncateRedoObserver(bool compact, i64 newRows) {
        TTruncateRedoObserver observer;
        TMyEnvBase env;
        TRowsModel rows;

        env.FireTablet(env.Edge, env.Tablet, [&env](const TActorId& tablet, TTabletStorageInfo* info) {
            return new TTestFlatTablet(env.Edge, tablet, info);
        });
        env.WaitForWakeUp();

        env.FireFollower(env.Edge, env.Tablet, [&env, &observer](const TActorId& tablet, TTabletStorageInfo* info) {
            return new TObservedTablet(env.Edge, tablet, info, observer);
        }, /* followerId */ 1);
        env.WaitForWakeUp();

        env.SendSync(rows.MakeScheme(new TCompactionPolicy()));
        env.SendSync(rows.MakeRows(100, 0, 100));
        env->SimulateSleep(TDuration::MilliSeconds(1));
        env.SendFollowerSync(new NFake::TEvExecute{ new TTxCheckRows(true, 0) });
        UNIT_ASSERT_VALUES_EQUAL(observer.Keys.size(), 100);

        if (compact) {
            env.SendSync(new NFake::TEvCompact(TRowsModel::TableId));
            env.WaitFor<NFake::TEvCompacted>();
            env->SimulateSleep(TDuration::MilliSeconds(1));
            env.SendFollowerSync(new NFake::TEvExecute{ new TTxCheckRows(true, 0) });
        }
        UNIT_ASSERT_VALUES_EQUAL(observer.Truncates, 0);

        observer.Events.clear();
        env.SendSync(new NFake::TEvExecute{ new TTxTruncateAndWrite(newRows) });
        env->SimulateSleep(TDuration::MilliSeconds(1));
        env.SendFollowerSync(new NFake::TEvExecute{ new TTxCheckRows(false, newRows) });

        UNIT_ASSERT_VALUES_EQUAL(observer.Truncates, 1);
        UNIT_ASSERT_VALUES_EQUAL(observer.Events.size(), 1 + newRows);
        UNIT_ASSERT_VALUES_EQUAL(observer.Events[0], -1);
        UNIT_ASSERT_VALUES_EQUAL(observer.Keys.size(), newRows);
        for (i64 i = 0; i < newRows; ++i) {
            UNIT_ASSERT_VALUES_EQUAL(observer.Events[i + 1], 101 + i);
            UNIT_ASSERT(observer.Keys.contains(101 + i));
        }

        // Ordinary writes must not clear the observer again.
        env.SendSync(rows.RowTo(101 + newRows).MakeRows(1));
        env->SimulateSleep(TDuration::MilliSeconds(1));
        env.SendFollowerSync(new NFake::TEvExecute{ new TTxCheckRows(false, newRows + 1) });
        UNIT_ASSERT_VALUES_EQUAL(observer.Truncates, 1);
        UNIT_ASSERT_VALUES_EQUAL(observer.Keys.size(), newRows + 1);

        // Repeated truncates must be reported, including an already empty table.
        for (ui32 expected = 2; expected <= 3; ++expected) {
            observer.Events.clear();
            env.SendSync(new NFake::TEvExecute{ new TTxTruncateAndWrite(0) });
            env->SimulateSleep(TDuration::MilliSeconds(1));
            env.SendFollowerSync(new NFake::TEvExecute{ new TTxCheckRows(false, 0) });
            UNIT_ASSERT_VALUES_EQUAL(observer.Truncates, expected);
            UNIT_ASSERT_VALUES_EQUAL(observer.Events.size(), 1);
            UNIT_ASSERT_VALUES_EQUAL(observer.Events[0], -1);
            UNIT_ASSERT(observer.Keys.empty());
        }
    }

    Y_UNIT_TEST(TruncateRedoObserver) {
        CheckTruncateRedoObserver(false, 0);
    }

    Y_UNIT_TEST(TruncateAndWriteRedoObserver) {
        CheckTruncateRedoObserver(false, 4);
    }

    Y_UNIT_TEST(TruncateCompactedRedoObserver) {
        CheckTruncateRedoObserver(true, 0);
    }

    Y_UNIT_TEST(TruncateCompactedAndWriteRedoObserver) {
        CheckTruncateRedoObserver(true, 4);
    }

    Y_UNIT_TEST(TruncateAtFollower) {
        TMyEnvBase env;
        TRowsModel rows;

        env->SetLogPriority(NKikimrServices::TABLET_EXECUTOR, NActors::NLog::PRI_DEBUG);

        // Start the first tablet
        env.FireTablet(env.Edge, env.Tablet, [&env](const TActorId &tablet, TTabletStorageInfo *info) {
            return new TTestFlatTablet(env.Edge, tablet, info);
        });
        env.WaitForWakeUp();

        // Start the follower
        env.FireFollower(env.Edge, env.Tablet, [&env](const TActorId &tablet, TTabletStorageInfo *info) {
            return new TTestFlatTablet(env.Edge, tablet, info);
        }, /* followerId */ 1);
        env.WaitForWakeUp();

        // Init schema
        {
            TIntrusivePtr<TCompactionPolicy> policy = new TCompactionPolicy();
            env.SendSync(rows.MakeScheme(std::move(policy)));
        }

        // Insert 100 rows
        Cerr << "...inserting rows" << Endl;
        env.SendSync(rows.MakeRows(100, 0, 100));
        env->SimulateSleep(TDuration::MilliSeconds(1));

        Cerr << "...checking rows (expecting old)" << Endl;
        env.SendFollowerSync(new NFake::TEvExecute{ new TTxCheckRows(true, 0) });

        Cerr << "...truncating table" << Endl;
        env.SendSync(new NFake::TEvExecute{ new TTxTruncateAndWrite(0) });
        env->SimulateSleep(TDuration::MilliSeconds(1));

        Cerr << "...checking rows (expecting nothing)" << Endl;
        env.SendFollowerSync(new NFake::TEvExecute{ new TTxCheckRows(false, 0) });
    }

    Y_UNIT_TEST(TruncateAndWriteAtFollower) {
        TMyEnvBase env;
        TRowsModel rows;

        env->SetLogPriority(NKikimrServices::TABLET_EXECUTOR, NActors::NLog::PRI_DEBUG);

        // Start the first tablet
        env.FireTablet(env.Edge, env.Tablet, [&env](const TActorId &tablet, TTabletStorageInfo *info) {
            return new TTestFlatTablet(env.Edge, tablet, info);
        });
        env.WaitForWakeUp();

        // Start the follower
        env.FireFollower(env.Edge, env.Tablet, [&env](const TActorId &tablet, TTabletStorageInfo *info) {
            return new TTestFlatTablet(env.Edge, tablet, info);
        }, /* followerId */ 1);
        env.WaitForWakeUp();

        // Init schema
        {
            TIntrusivePtr<TCompactionPolicy> policy = new TCompactionPolicy();
            env.SendSync(rows.MakeScheme(std::move(policy)));
        }

        // Insert 100 rows
        Cerr << "...inserting rows" << Endl;
        env.SendSync(rows.MakeRows(100, 0, 100));
        env->SimulateSleep(TDuration::MilliSeconds(1));

        Cerr << "...checking rows (expecting old)" << Endl;
        env.SendFollowerSync(new NFake::TEvExecute{ new TTxCheckRows(true, 0) });

        Cerr << "...truncating and writing to table" << Endl;
        env.SendSync(new NFake::TEvExecute{ new TTxTruncateAndWrite(4) });
        env->SimulateSleep(TDuration::MilliSeconds(1));

        Cerr << "...checking rows (expecting new)" << Endl;
        env.SendFollowerSync(new NFake::TEvExecute{ new TTxCheckRows(false, 4) });
    }

    Y_UNIT_TEST(TruncateAndWriteThenAttachFollower) {
        TMyEnvBase env;
        TRowsModel rows;

        env->SetLogPriority(NKikimrServices::TABLET_EXECUTOR, NActors::NLog::PRI_DEBUG);

        // Start the first tablet
        env.FireTablet(env.Edge, env.Tablet, [&env](const TActorId &tablet, TTabletStorageInfo *info) {
            return new TTestFlatTablet(env.Edge, tablet, info);
        });
        env.WaitForWakeUp();

        // Init schema
        {
            TIntrusivePtr<TCompactionPolicy> policy = new TCompactionPolicy();
            env.SendSync(rows.MakeScheme(std::move(policy)));
        }

        // Insert 100 rows
        Cerr << "...inserting rows" << Endl;
        env.SendSync(rows.MakeRows(100, 0, 100));

        Cerr << "...truncating and writing to table" << Endl;
        env.SendSync(new NFake::TEvExecute{ new TTxTruncateAndWrite(4) });

        // Start the follower
        env.FireFollower(env.Edge, env.Tablet, [&env](const TActorId &tablet, TTabletStorageInfo *info) {
            return new TTestFlatTablet(env.Edge, tablet, info);
        }, /* followerId */ 1);
        env.WaitForWakeUp();

        env->SimulateSleep(TDuration::MilliSeconds(1));

        Cerr << "...checking rows (expecting new)" << Endl;
        env.SendFollowerSync(new NFake::TEvExecute{ new TTxCheckRows(false, 4) });
    }

    template<bool WaitForCommit = false>
    struct TTxLambdaGeneric : public ITransaction {
        const std::function<bool (TTransactionContext&)> Lambda;

        template<class... TLambdas>
        TTxLambdaGeneric(TLambdas&&... lambdas)
            : Lambda([... lambdas = std::forward<TLambdas>(lambdas)](TTransactionContext& txc) {
                return (lambdas(txc) && ...);
            })
        {}

        bool Execute(TTransactionContext& txc, const TActorContext& ctx) override {
            bool commit = Lambda(txc);
            if (commit && !WaitForCommit) {
                ctx.Send(ctx.SelfID, new NFake::TEvReturn);
            }
            return commit;
        }

        void Complete(const TActorContext& ctx) override {
            if (WaitForCommit) {
                ctx.Send(ctx.SelfID, new NFake::TEvReturn);
            }
        }
    };

    using TTxLambda = TTxLambdaGeneric<false>;
    using TTxLambdaAndWaitForCommit = TTxLambdaGeneric<true>;

    static auto OpWrite(i64 key, TString value, ui64 txId = 0) {
        return [key, value, txId](TTransactionContext& txc) {
            const auto keyCell = NScheme::TInt64::TInstance(key);

            const auto valueCell = NScheme::TString::TInstance(value);
            NTable::TUpdateOp ops{ TRowsModel::ColumnValueId, NTable::ECellOp::Set, valueCell };

            if (txId == 0) {
                txc.DB.Update(TRowsModel::TableId, NTable::ERowOp::Upsert, { keyCell }, { ops });
            } else {
                txc.DB.UpdateTx(TRowsModel::TableId, NTable::ERowOp::Upsert, { keyCell }, { ops }, txId);
            }
            return true;
        };
    }

    static auto OpCommitTx(ui64 txId, const TRowVersion& version = TRowVersion::Min()) {
        return [txId, version](TTransactionContext& txc) {
            txc.DB.CommitTx(TRowsModel::TableId, txId, version);
            return true;
        };
    }

    static auto OpTruncate() {
        return [](TTransactionContext& txc) {
            txc.DB.Truncate(TRowsModel::TableId);
            return true;
        };
    }

    static auto OpReadRows(TString& data, ui64 txId = 0) {
        return [&data, txId](TTransactionContext& txc) {
            TStringBuilder builder;

            TVector<NTable::TTag> tags;
            tags.push_back(TRowsModel::ColumnKeyId);
            tags.push_back(TRowsModel::ColumnValueId);

            NTable::ITransactionMapPtr txMap;
            if (txId != 0) {
                txMap = MakeIntrusive<NTable::TSingleTransactionMap>(txId, TRowVersion::Min());
            }

            NTable::EReady ready;
            auto it = txc.DB.IterateRange(TRowsModel::TableId, { }, tags, TRowVersion::Max(), txMap);

            while ((ready = it->Next(NTable::ENext::All)) != NTable::EReady::Gone) {
                if (ready == NTable::EReady::Page) {
                    return false;
                }

                const auto& row = it->Row();

                TString key;
                DbgPrintValue(key, row.Get(0), NScheme::TTypeInfo(NScheme::TUint64::TypeId));

                TString value;
                DbgPrintValue(value, row.Get(1), NScheme::TTypeInfo(NScheme::TString::TypeId));

                builder << "Key " << key << " = " << row.GetRowState()
                    << " value = " << NTable::ECellOp(row.GetCellOp(1)) << " " << value << "\n";
            }

            data = builder;
            return true;
        };
    }

    Y_UNIT_TEST(PartiallyCommitThenTruncateAndWrite) {
        TMyEnvBase env;
        TRowsModel rows;

        env->SetLogPriority(NKikimrServices::TABLET_EXECUTOR, NActors::NLog::PRI_DEBUG);

        // Start the first tablet
        env.FireTablet(env.Edge, env.Tablet, [&env](const TActorId &tablet, TTabletStorageInfo *info) {
            return new TTestFlatTablet(env.Edge, tablet, info);
        });
        env.WaitForWakeUp();

        // Init schema
        {
            TIntrusivePtr<TCompactionPolicy> policy = new TCompactionPolicy();
            env.SendSync(rows.MakeScheme(std::move(policy)));
        }

        Cerr << "...inserting initial rows" << Endl;
        env.SendSync(new NFake::TEvExecute{ new TTxLambda(
            OpWrite(1, "value1", 101),
            OpWrite(2, "value2", 102),
            OpCommitTx(101))
        });

        Cerr << "...checking rows before compaction" << Endl;
        {
            TString data1, data2, data3;
            env.SendSync(new NFake::TEvExecute{ new TTxLambda(
                OpReadRows(data1),
                OpReadRows(data2, 102),
                [&](TTransactionContext& txc) {
                    data3 = TStringBuilder()
                        << "OpenTxCount: " << txc.DB.GetOpenTxCount(TRowsModel::TableId) << "\n"
                        << "TxsWithDataCount: " << txc.DB.GetTxsWithDataCount(TRowsModel::TableId) << "\n"
                        << "TxsWithStatusCount: " << txc.DB.GetTxsWithStatusCount(TRowsModel::TableId) << "\n"
                        << "CommittedTxCount: " << txc.DB.GetCommittedTxCount(TRowsModel::TableId) << "\n"
                        << "RemovedTxCount: " << txc.DB.GetRemovedTxCount(TRowsModel::TableId) << "\n";
                    return true;
                })
            });
            UNIT_ASSERT_VALUES_EQUAL(data1,
                "Key 1 = Upsert value = Set value1\n");
            UNIT_ASSERT_VALUES_EQUAL(data2,
                "Key 1 = Upsert value = Set value1\n"
                "Key 2 = Upsert value = Set value2\n");
            UNIT_ASSERT_VALUES_EQUAL(data3,
                "OpenTxCount: 1\n"
                "TxsWithDataCount: 2\n"
                "TxsWithStatusCount: 1\n"
                "CommittedTxCount: 1\n"
                "RemovedTxCount: 0\n");
        }

        Cerr << "...compacting table" << Endl;
        env.SendSync(new NFake::TEvCompact(TRowsModel::TableId));
        env.WaitFor<NFake::TEvCompacted>();

        Cerr << "...checking rows before truncate" << Endl;
        {
            TString data1, data2, data3;
            env.SendSync(new NFake::TEvExecute{ new TTxLambda(
                OpReadRows(data1),
                OpReadRows(data2, 102),
                [&](TTransactionContext& txc) {
                    data3 = TStringBuilder()
                        << "OpenTxCount: " << txc.DB.GetOpenTxCount(TRowsModel::TableId) << "\n"
                        << "TxsWithDataCount: " << txc.DB.GetTxsWithDataCount(TRowsModel::TableId) << "\n"
                        << "TxsWithStatusCount: " << txc.DB.GetTxsWithStatusCount(TRowsModel::TableId) << "\n"
                        << "CommittedTxCount: " << txc.DB.GetCommittedTxCount(TRowsModel::TableId) << "\n"
                        << "RemovedTxCount: " << txc.DB.GetRemovedTxCount(TRowsModel::TableId) << "\n";
                    return true;
                })
            });
            UNIT_ASSERT_VALUES_EQUAL(data1,
                "Key 1 = Upsert value = Set value1\n");
            UNIT_ASSERT_VALUES_EQUAL(data2,
                "Key 1 = Upsert value = Set value1\n"
                "Key 2 = Upsert value = Set value2\n");
            // Note: data for tx 101 was compacted as committed
            UNIT_ASSERT_VALUES_EQUAL(data3,
                "OpenTxCount: 1\n"
                "TxsWithDataCount: 1\n"
                "TxsWithStatusCount: 1\n"
                "CommittedTxCount: 1\n"
                "RemovedTxCount: 0\n");
        }

        Cerr << "...truncating and writing to table" << Endl;
        {
            TString data1, data2;
            env.SendSync(new NFake::TEvExecute{ new TTxLambda(
                OpTruncate(),
                OpWrite(11, "value11", 111),
                OpWrite(22, "value22", 122),
                OpCommitTx(111),
                OpReadRows(data1),
                OpReadRows(data2, 122))
            });
            UNIT_ASSERT_VALUES_EQUAL(data1,
                "Key 11 = Upsert value = Set value11\n");
            UNIT_ASSERT_VALUES_EQUAL(data2,
                "Key 11 = Upsert value = Set value11\n"
                "Key 22 = Upsert value = Set value22\n");
        }

        Cerr << "...checking rows (expecting new data and no metadata for old transactions)" << Endl;
        {
            TString data1, data2, data3;
            env.SendSync(new NFake::TEvExecute{ new TTxLambda(
                OpReadRows(data1),
                OpReadRows(data2, 122),
                [&](TTransactionContext& txc) {
                    data3 = TStringBuilder()
                        << "OpenTxCount: " << txc.DB.GetOpenTxCount(TRowsModel::TableId) << "\n"
                        << "TxsWithDataCount: " << txc.DB.GetTxsWithDataCount(TRowsModel::TableId) << "\n"
                        << "TxsWithStatusCount: " << txc.DB.GetTxsWithStatusCount(TRowsModel::TableId) << "\n"
                        << "CommittedTxCount: " << txc.DB.GetCommittedTxCount(TRowsModel::TableId) << "\n"
                        << "RemovedTxCount: " << txc.DB.GetRemovedTxCount(TRowsModel::TableId) << "\n"
                        << "Tx 101 " << (txc.DB.HasOpenTx(TRowsModel::TableId, 101) ? "is open" : "is not open") << "\n"
                        << "Tx 101 " << (txc.DB.HasTxData(TRowsModel::TableId, 101) ? "has data" : "has no data") << "\n"
                        << "Tx 102 " << (txc.DB.HasOpenTx(TRowsModel::TableId, 102) ? "is open" : "is not open") << "\n"
                        << "Tx 102 " << (txc.DB.HasTxData(TRowsModel::TableId, 102) ? "has data" : "has no data") << "\n"
                        << "Tx 111 " << (txc.DB.HasOpenTx(TRowsModel::TableId, 111) ? "is open" : "is not open") << "\n"
                        << "Tx 111 " << (txc.DB.HasTxData(TRowsModel::TableId, 111) ? "has data" : "has no data") << "\n"
                        << "Tx 122 " << (txc.DB.HasOpenTx(TRowsModel::TableId, 122) ? "is open" : "is not open") << "\n"
                        << "Tx 122 " << (txc.DB.HasTxData(TRowsModel::TableId, 122) ? "has data" : "has no data") << "\n";
                    return true;
                })
            });
            UNIT_ASSERT_VALUES_EQUAL(data1,
                "Key 11 = Upsert value = Set value11\n");
            UNIT_ASSERT_VALUES_EQUAL(data2,
                "Key 11 = Upsert value = Set value11\n"
                "Key 22 = Upsert value = Set value22\n");
            UNIT_ASSERT_VALUES_EQUAL(data3,
                "OpenTxCount: 1\n"
                "TxsWithDataCount: 2\n"
                "TxsWithStatusCount: 1\n"
                "CommittedTxCount: 1\n"
                "RemovedTxCount: 0\n"
                "Tx 101 is not open\n"
                "Tx 101 has no data\n"
                "Tx 102 is not open\n"
                "Tx 102 has no data\n"
                "Tx 111 is not open\n"
                "Tx 111 has data\n"
                "Tx 122 is open\n"
                "Tx 122 has data\n");
        }

        for (int i = 0; i < 2; ++i) {
            Cerr << "...restarting tablet" << Endl;
            env.SendSync(new TEvents::TEvPoison, false, true);
            env.WaitForGone();
            env.FireTablet(env.Edge, env.Tablet, [&env](const TActorId &tablet, TTabletStorageInfo *info) {
                return new TTestFlatTablet(env.Edge, tablet, info);
            });
            env.WaitForWakeUp();

            Cerr << "...checking rows (expecting new)" << Endl;
            {
                TString data1, data2;
                env.SendSync(new NFake::TEvExecute{ new TTxLambda(
                    OpReadRows(data1),
                    OpReadRows(data2, 122))
                }, /* retry */ true);
                UNIT_ASSERT_VALUES_EQUAL(data1,
                    "Key 11 = Upsert value = Set value11\n");
                UNIT_ASSERT_VALUES_EQUAL(data2,
                    "Key 11 = Upsert value = Set value11\n"
                    "Key 22 = Upsert value = Set value22\n");
            }
        }
    }

    Y_UNIT_TEST(TruncateGarbageCollection) {
        TMyEnvBase env;
        TRowsModel rows;

        env->SetLogPriority(NKikimrServices::TABLET_EXECUTOR, NActors::NLog::PRI_DEBUG);

        // Start the first tablet
        env.FireTablet(env.Edge, env.Tablet, [&env](const TActorId &tablet, TTabletStorageInfo *info) {
            return new TTestFlatTablet(env.Edge, tablet, info);
        });
        env.WaitForWakeUp();

        // Init schema
        {
            TIntrusivePtr<TCompactionPolicy> policy = new TCompactionPolicy();
            env.SendSync(rows.MakeScheme(std::move(policy)));
        }

        Cerr << "...inserting initial rows" << Endl;
        env.SendSync(new NFake::TEvExecute{ new TTxLambda(
            OpWrite(1, "value1"),
            OpWrite(2, "value2"))
        });

        Cerr << "...compacting table" << Endl;
        env.SendSync(new NFake::TEvCompact(TRowsModel::TableId));
        env.WaitFor<NFake::TEvCompacted>();

        Cerr << "...restarting tablet" << Endl;
        env.SendSync(new TEvents::TEvPoison, false, true);
        env.WaitForGone();
        env.FireTablet(env.Edge, env.Tablet, [&env](const TActorId &tablet, TTabletStorageInfo *info) {
            return new TTestFlatTablet(env.Edge, tablet, info);
        });
        env.WaitForWakeUp();

        // Sleep a little, tablet may collect some older compacted garbage
        env->SimulateSleep(TDuration::Seconds(1));

        size_t doNotKeep = 0;
        auto garbageCollectObserver = env->AddObserver<TEvBlobStorage::TEvCollectGarbage>([&](auto& ev) {
            auto* msg = ev->Get();
            Cerr << "gc " << msg->ToString() << Endl;
            if (msg->DoNotKeep) {
                doNotKeep += msg->DoNotKeep->size();
            }
        });
        auto putObserver = env->AddObserver<TEvBlobStorage::TEvPut>([&](auto& ev) {
            auto* msg = ev->Get();
            Cerr << "put " << msg->Id << Endl;
        });

        Cerr << "!!! truncate begin !!!" << Endl;
        env.SendSync(new NFake::TEvExecute{ new TTxLambda(
            OpTruncate())
        });
        Cerr << "!!! truncate end !!!" << Endl;

        // Sleep a little, tablet is expected to collect truncated garbage
        env->SimulateSleep(TDuration::Seconds(1));

        UNIT_ASSERT_C(doNotKeep > 0, "Tablet did not collect any blobs");

        // Verify tablet doesn't collect any important data and successfully restarts
        Cerr << "...restarting tablet" << Endl;
        env.SendSync(new TEvents::TEvPoison, false, true);
        env.WaitForGone();
        env.FireTablet(env.Edge, env.Tablet, [&env](const TActorId &tablet, TTabletStorageInfo *info) {
            return new TTestFlatTablet(env.Edge, tablet, info);
        });
        env.WaitForWakeUp();
    }

}

Y_UNIT_TEST_SUITE(TFlatTableExecutor_SensitiveColumns) {
    struct TTxSchema : public ITransaction {
        bool Execute(TTransactionContext &txc, const TActorContext&) override
        {
            const ui32 TableId = 200;
            txc.DB.Alter()
                .AddTable("test_sensitive", TableId)
                .AddColumn(TableId, "key", 1, NScheme::TInt64::TypeId, false, false)
                .AddColumn(TableId, "value", 2, NScheme::TString::TypeId, false, false)
                .AddColumn(TableId, "sensitive", 3, NScheme::TString::TypeId, false, true) // Sensitive column
                .AddColumnToKey(TableId, 1);
            return true;
        }

        void Complete(const TActorContext &ctx) override
        {
            ctx.Send(ctx.SelfID, new NFake::TEvReturn);
        }
    };

    struct TTxAddData : public ITransaction {
        bool Execute(TTransactionContext &txc, const TActorContext&) override
        {
            const ui32 TableId = 200;
            const auto key = NScheme::TInt64::TInstance(1);
            const auto value = NScheme::TString::TInstance("normal_value");
            const auto sensitive = NScheme::TString::TInstance("secret_data");
            NTable::TUpdateOp valueOp{ 2, NTable::ECellOp::Set, value };
            NTable::TUpdateOp sensitiveOp{ 3, NTable::ECellOp::Set, sensitive };
            txc.DB.Update(TableId, NTable::ERowOp::Upsert, { key }, { valueOp, sensitiveOp });
            return true;
        }

        void Complete(const TActorContext &ctx) override
        {
            ctx.Send(ctx.SelfID, new NFake::TEvReturn);
        }
    };

    struct TTxCheckSensitive : public ITransaction {
        bool Execute(TTransactionContext &txc, const TActorContext&) override
        {
            const ui32 TableId = 200;
            const auto& scheme = txc.DB.GetScheme();
            const auto* tableInfo = scheme.GetTableInfo(TableId);
            UNIT_ASSERT(tableInfo);

            // Check that sensitive column is marked
            bool hasSensitiveColumn = false;
            for (const auto& pr : tableInfo->Columns) {
                if (pr.second.IsSensitive) {
                    hasSensitiveColumn = true;
                    UNIT_ASSERT_VALUES_EQUAL(pr.first, 3u); // sensitive column ID
                }
            }
            UNIT_ASSERT(hasSensitiveColumn);

            // Verify column IDs
            UNIT_ASSERT(tableInfo->Columns.find(1) != tableInfo->Columns.end()); // key
            UNIT_ASSERT(tableInfo->Columns.find(2) != tableInfo->Columns.end()); // value
            UNIT_ASSERT(tableInfo->Columns.find(3) != tableInfo->Columns.end()); // sensitive

            // Verify sensitive column flag
            const auto& keyCol = tableInfo->Columns.find(1)->second;
            const auto& valueCol = tableInfo->Columns.find(2)->second;
            const auto& sensitiveCol = tableInfo->Columns.find(3)->second;

            UNIT_ASSERT(!keyCol.IsSensitive);
            UNIT_ASSERT(!valueCol.IsSensitive);
            UNIT_ASSERT(sensitiveCol.IsSensitive);

            return true;
        }

        void Complete(const TActorContext &ctx) override
        {
            ctx.Send(ctx.SelfID, new NFake::TEvReturn);
        }
    };

    Y_UNIT_TEST(TestSensitiveColumnHidden) {
        TMyEnvBase env;

        env.FireTablet(env.Edge, env.Tablet, [&env](const TActorId& tablet, TTabletStorageInfo* info) {
            return new TTestFlatTablet(env.Edge, tablet, info);
        });

        env.WaitForWakeUp();

        // Create schema with sensitive column
        env.SendSync(new NFake::TEvExecute{ new TTxSchema });

        // Add data
        env.SendSync(new NFake::TEvExecute{ new TTxAddData });

        // Check that sensitive column is properly marked in schema
        env.SendSync(new NFake::TEvExecute{ new TTxCheckSensitive });

        env.SendSync(new TEvents::TEvPoison, false, true);
    }
}

Y_UNIT_TEST_SUITE(TFlatTableExecutor_CorruptedBlobs) {

    static constexpr ui32 TableId = 200;
    static constexpr ui32 KeyColumnId = 1;
    static constexpr ui32 ValueColumnId = 2;

    struct TTxSchema : public ITransaction {
        bool Execute(TTransactionContext& txc, const TActorContext&) override {
            txc.DB.Alter()
                .AddTable("test_data", TableId)
                .AddColumn(TableId, "key", KeyColumnId, NScheme::TInt64::TypeId, false, false)
                .AddColumn(TableId, "value", ValueColumnId, NScheme::TString::TypeId, false, false)
                .AddColumnToKey(TableId, 1);
            return true;
        }

        void Complete(const TActorContext &ctx) override {
            ctx.Send(ctx.SelfID, new NFake::TEvReturn);
        }
    };

    struct TTxWriteRow : public ITransaction {
        i64 Key;
        TString Value;

        TTxWriteRow(i64 key, TString value) : Key(key), Value(std::move(value)) {}

        bool Execute(TTransactionContext& txc, const TActorContext&) override {
            const auto keyCell = NScheme::TInt64::TInstance(Key);

            const auto valueCell = NScheme::TString::TInstance(Value);
            NTable::TUpdateOp ops{ ValueColumnId, NTable::ECellOp::Set, valueCell };

            txc.DB.Update(TableId, NTable::ERowOp::Upsert, { keyCell }, { ops });
            return true;
        }

        void Complete(const TActorContext &ctx) override {
            ctx.Send(ctx.SelfID, new NFake::TEvReturn);
        }
    };

    Y_UNIT_TEST(TestCorruptedSchemaBlob) {
        TMyEnvBase env;
        env->GetAppData().FeatureFlags.SetEnableTabletRestartOnUnhandledExceptions(true);

        env.FireTablet(env.Edge, env.Tablet, [&env](const TActorId& tablet, TTabletStorageInfo* info) {
            return new TTestFlatTablet(env.Edge, tablet, info);
        });

        env.WaitForWakeUp();

        // Initialize table schema
        env.SendSync(new NFake::TEvExecute{ new TTxSchema });

        THashSet<TLogoBlobID> corruptedBlobs;
        auto getResultObserver = env->AddObserver<TEvBlobStorage::TEvGetResult>([&](auto& ev) {
            if (env->FindActorName(ev->GetRecipientRewrite()) != "FLAT_EXECUTOR") {
                return;
            }
            auto* msg = ev->Get();
            for (ui32 i = 0; i < msg->ResponseSz; ++i) {
                auto& res = msg->Responses[i];
                // Corrupt RedoLz4 blobs
                if (res.Id.Cookie() == 0x2000 && corruptedBlobs.insert(res.Id).second) {
                    Cerr << "... corrupting blob " << res.Id << Endl;
                    TString data;
                    data.resize(res.Buffer.size());
                    for (size_t i = 0; i < data.size(); ++i) {
                        data[i] = char((i + 1) & 0xff);
                    }
                    res.Buffer = TRope(std::move(data));
                }
            }
        });

        Cerr << "... rebooting tablet" << Endl;
        env.SendSync(new TEvents::TEvPoison, false, true);
        env.WaitForGone();

        env.FireTablet(env.Edge, env.Tablet, [&env](const TActorId& tablet, TTabletStorageInfo* info) {
            return new TTestFlatTablet(env.Edge, tablet, info);
        });
        env->SimulateSleep(TDuration::Seconds(1));

        UNIT_ASSERT_C(corruptedBlobs.size() > 0, "did not corrupt any blobs");

        env.WaitForGone();
    }

    Y_UNIT_TEST(TestCorruptedRedoCommit) {
        TMyEnvBase env;
        env->GetAppData().FeatureFlags.SetEnableTabletRestartOnUnhandledExceptions(true);

        env.FireTablet(env.Edge, env.Tablet, [&env](const TActorId& tablet, TTabletStorageInfo* info) {
            return new TTestFlatTablet(env.Edge, tablet, info);
        });

        env.WaitForWakeUp();

        // Initialize table schema
        env.SendSync(new NFake::TEvExecute{ new TTxSchema });

        // Write a large string value, which will become a large redo commit
        env.SendSync(new NFake::TEvExecute{ new TTxWriteRow(1, TString(size_t(65536), 'x')) });

        THashSet<TLogoBlobID> corruptedBlobs;
        auto getResultObserver = env->AddObserver<TEvBlobStorage::TEvGetResult>([&](auto& ev) {
            if (env->FindActorName(ev->GetRecipientRewrite()) != "FLAT_EXECUTOR") {
                return;
            }
            auto* msg = ev->Get();
            for (ui32 i = 0; i < msg->ResponseSz; ++i) {
                auto& res = msg->Responses[i];
                // Corrupt RedoLz4 blobs
                if (res.Id.Cookie() == 0x6000 && corruptedBlobs.insert(res.Id).second) {
                    Cerr << "... corrupting blob " << res.Id << Endl;
                    TString data;
                    data.resize(res.Buffer.size());
                    for (size_t i = 0; i < data.size(); ++i) {
                        data[i] = char((i + 1) & 0xff);
                    }
                    res.Buffer = TRope(std::move(data));
                }
            }
        });

        Cerr << "... rebooting tablet" << Endl;
        env.SendSync(new TEvents::TEvPoison, false, true);
        env.WaitForGone();

        env.FireTablet(env.Edge, env.Tablet, [&env](const TActorId& tablet, TTabletStorageInfo* info) {
            return new TTestFlatTablet(env.Edge, tablet, info);
        });
        env->SimulateSleep(TDuration::Seconds(1));

        UNIT_ASSERT_C(corruptedBlobs.size() > 0, "did not corrupt any blobs");

        env.WaitForGone();
    }

}

Y_UNIT_TEST_SUITE(TFlatTableExecutor_MoveData) {
    Y_UNIT_TEST(TestMoveData) {
        TMyEnvBase env;
        TRowsModel rows;

        env->SetLogPriority(NKikimrServices::TABLET_EXECUTOR, NActors::NLog::PRI_DEBUG);

        // Start the first tablet
        env.FireTablet(env.Edge, env.Tablet, [&env](const TActorId &tablet, TTabletStorageInfo *info) {
            return new TTestFlatTablet(env.Edge, tablet, info);
        });
        env.WaitForWakeUp();

        // Init schema
        {
            TIntrusivePtr<TCompactionPolicy> policy = new TCompactionPolicy();
            env.SendSync(rows.MakeScheme(std::move(policy)));
        }

        env.SendAsync(rows.MakeRows(200));
        env->AdvanceCurrentTime(TDuration::Seconds(30));

        bool wasCompact = false;
        auto observer = env->AddObserver<NFake::TEvCompacted>([&](auto&&) { wasCompact = true; });

        env.SendSync(new TEvTablet::TEvMoveData());
        TAutoPtr<IEventHandle> handle;
        env->GrabEdgeEventRethrow<TEvTablet::TEvMoveDataResponse>(handle);
        UNIT_ASSERT(wasCompact);
    }
}

Y_UNIT_TEST_SUITE(TFlatTableExecutor_Tiering) {

    static constexpr ui32 TableId = 101;
    static constexpr ui32 KeyColumnId = 1;
    static constexpr ui32 TimeColumnId = 2;
    static constexpr ui32 ColdTierId = 1;

    NTable::TTieringPolicy MakeTieringPolicy() {
        NTable::TTieringPolicy policy;
        policy.ColumnTag = TimeColumnId;
        policy.Rules.push_back(NTable::TTierRule{
            .TierId = ColdTierId,
            .Ranges = { NTable::TTierRange{ .To = NTable::TTierRelativeBound{ TDuration::Days(1) }, .ToInclusive = true } },
        });
        return policy;
    }

    struct TTxInitTieredSchema : public ITransaction {
        bool Execute(TTransactionContext &txc, const TActorContext &) override
        {
            if (txc.DB.GetScheme().GetTableInfo(TableId)) {
                return true;
            }

            txc.DB.Alter()
                .AddTable("tiered", TableId)
                .AddColumn(TableId, "key", KeyColumnId, NScheme::TUint64::TypeId, false, false)
                .AddColumn(TableId, "created_at", TimeColumnId, NScheme::NTypeIds::Timestamp, false, false)
                .AddColumnToKey(TableId, KeyColumnId)
                .AddFamily(TableId, ColdTierId, NTable::TScheme::DefaultRoom)
                .SetFamilyCompression(TableId, ColdTierId, NTable::NPage::ECodec::LZ4)
                .SetFamilyIndexPlacement(TableId, ColdTierId, false, false)
                .SetTieringPolicy(TableId, MakeTieringPolicy());
            return true;
        }

        void Complete(const TActorContext &ctx) override
        {
            ctx.Send(ctx.SelfID, new NFake::TEvReturn);
        }
    };

    struct TTxCheckTieredSchema : public ITransaction {
        bool Execute(TTransactionContext &txc, const TActorContext &) override
        {
            const auto* table = txc.DB.GetScheme().GetTableInfo(TableId);
            UNIT_ASSERT(table);
            const auto* tier = table->Families.FindPtr(ColdTierId);
            UNIT_ASSERT(tier);
            UNIT_ASSERT(tier->Room == NTable::TScheme::DefaultRoom);
            UNIT_ASSERT(tier->Codec == NTable::NPage::ECodec::LZ4);
            UNIT_ASSERT(!tier->KeyIndexInDescriptor);
            UNIT_ASSERT(!tier->GroupIndexesInDescriptor);
            UNIT_ASSERT(table->TieringPolicy);
            UNIT_ASSERT(*table->TieringPolicy == MakeTieringPolicy());
            return true;
        }

        void Complete(const TActorContext &ctx) override
        {
            ctx.Send(ctx.SelfID, new NFake::TEvReturn);
        }
    };

    Y_UNIT_TEST(TiersAndPolicySurviveRestart) {
        TMyEnvBase env;

        auto boot = [&env]() {
            env.FireTablet(env.Edge, env.Tablet, [&env](const TActorId &tablet, TTabletStorageInfo *info) {
                return new TTestFlatTablet(env.Edge, tablet, info);
            });
            env.WaitForWakeUp();
        };

        boot();
        env.SendSync(new NFake::TEvExecute{ new TTxInitTieredSchema });
        env.SendSync(new NFake::TEvExecute{ new TTxCheckTieredSchema });

        env.SendSync(new TEvents::TEvPoison, false, true);
        boot();
        env.SendSync(new NFake::TEvExecute{ new TTxCheckTieredSchema });

        env.SendSync(new TEvents::TEvPoison, false, true);
    }
}

}
}
