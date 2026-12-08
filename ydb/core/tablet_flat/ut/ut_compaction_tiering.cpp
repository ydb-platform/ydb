#include "flat_comp_ut_common.h"

#include <ydb/core/tablet_flat/flat_comp_gen.h>
#include <ydb/core/tablet_flat/flat_compaction_prepare.h>
#include <ydb/core/tablet_flat/test/libs/rows/layout.h>
#include <ydb/core/tablet_flat/test/libs/table/test_writer.h>

#include <library/cpp/testing/unittest/registar.h>
#include <util/generic/map.h>
#include <util/string/builder.h>

#include <algorithm>

namespace NKikimr::NTable {
namespace {

    constexpr ui32 TableId = 1;
    constexpr ui32 ColdTier = 42;
    constexpr ui32 ArchiveTier = 7;

    struct TFixture {
        NTest::TLayoutCook Layout;
        TScheme Scheme;
        TScheme::TTableInfo& Table;
        NLocalDb::TCompactionPolicyPtr Policy;
        TVector<TPartView> Parts;
        TVector<TIntrusiveConstPtr<TColdPart>> ColdParts;
        TCompactionState State;
        ui32 Serial = 1;
        const TInstant Now = TInstant::Seconds(1000);

        TFixture()
            : Table(Scheme.Tables.emplace(TableId, TScheme::TTableInfo("tiering", TableId)).first->second)
            , Policy(NLocalDb::CreateDefaultUserTablePolicy())
        {
            Layout.Col(0, 0, NScheme::NTypeIds::Uint32)
                .Col(0, 1, NScheme::NTypeIds::Uint64)
                .Key({0});
            const auto base = Policy->Generations.front();
            Policy->Generations.assign(5, base);
            for (auto& generation : Policy->Generations) {
                generation.SizeToCompact = ui64(1) << 60;
                generation.CountToCompact = 1000;
                generation.ForceSizeToCompact = ui64(1) << 61;
                generation.ForceCountToCompact = 1000;
                generation.UpliftPartSize = 0;
            }
            Policy->Generations[2].TierId = ColdTier;
            Policy->Generations[3].TierId = ColdTier;
            Policy->Generations[4].TierId = ArchiveTier;
            Table.CompactionPolicy = Policy;
            Table.Families[ColdTier].Room = ColdTier;
            Table.Rooms[ColdTier].Main = 2;
            Table.Rooms[ColdTier].Outer = 2;
            Table.Rooms[ColdTier].Blobs = {2};
            Table.Families[ArchiveTier].Room = ArchiveTier;
            Table.Rooms[ArchiveTier].Main = 3;
            Table.Rooms[ArchiveTier].Outer = 3;
            Table.Rooms[ArchiveTier].Blobs = {3};
            Table.TieringPolicy = TTieringPolicy{
                .ColumnTag = 1,
                .Unit = NKikimrSchemeOp::TTTLSettings::UNIT_SECONDS,
                .Rules = {
                    {.TierId = ArchiveTier, .Ranges = {{
                        .To = TTierRelativeBound{TDuration::Seconds(200)}, .ToInclusive = true}}},
                    {.TierId = ColdTier, .Ranges = {{
                        .To = TTierRelativeBound{TDuration::Seconds(100)}, .ToInclusive = true}}},
                },
            };
        }

        TPartView MakePart(i64 epoch, ui32 key = 1) {
            NPage::TConf conf;
            conf.Final = false;
            return NTest::TPartCook(Layout, conf,
                TLogoBlobID(123, 1, Serial++, 1, 0, 0), TEpoch::FromIndex(epoch))
                .AddN(key, ui64(100)).Finish().ToPartView();
        }

        TPartView AddPart(i64 epoch, ui32 level, ui32 key = 1) {
            auto part = MakePart(epoch, key);
            State.PartLevels[part->Label] = level;
            Parts.push_back(part);
            return part;
        }

        TIntrusiveConstPtr<TColdPart> AddColdPart(i64 epoch, ui32 level, ui64 tabletId = 123) {
            const TIntrusiveConstPtr<TColdPart> part = new TColdPart(
                TLogoBlobID(tabletId, 1, Serial++, 1, 0, 0), TEpoch::FromIndex(epoch));
            State.PartLevels[part->Label] = level;
            ColdParts.push_back(part);
            return part;
        }

        ui32 Tier(ui32 level) const {
            return Policy->GetTierForLevel(level);
        }

        THolder<TCompactionParams> Params(ui32 sourceTier = 0) const {
            auto params = MakeHolder<TCompactionParams>();
            params->Table = TableId;
            params->TierId = sourceTier;
            params->Tiering = MakeHolder<TTieringCompaction>();
            params->Tiering->PartLevels = State.PartLevels;
            return params;
        }

        void Prepare(TCompactionParams& params, TSubset& subset, bool enabled = false) const {
            PrepareTieringCompaction(params, Table, subset,
                Parts, ColdParts, enabled, Now);
        }
    };

    bool Contains(TConstArrayRef<TPartView> parts, const TLogoBlobID& label) {
        return std::any_of(parts.begin(), parts.end(), [&](const auto& part) {
            return part->Label == label;
        });
    }

    bool Contains(TConstArrayRef<TIntrusiveConstPtr<TColdPart>> parts, const TLogoBlobID& label) {
        return std::any_of(parts.begin(), parts.end(), [&](const auto& part) {
            return part->Label == label;
        });
    }

    class TControlledBroker final : public IResourceBroker {
    public:
        TTaskId SubmitTask(TString name, TResourceParams, TResourceConsumer consumer) override {
            const TTaskId id = NextId++;
            Pending.emplace(id, TTask{std::move(name), std::move(consumer)});
            return id;
        }

        void UpdateTask(TTaskId, TResourceParams) override { }

        void FinishTask(TTaskId id, EResourceStatus) override {
            Running.erase(id);
        }

        bool CancelTask(TTaskId id) override {
            const bool cancelled = Pending.erase(id) != 0;
            CancelledPendingTasks += cancelled;
            return cancelled;
        }

        size_t CancelledPendingTasks = 0;
        bool HasPending() const { return !Pending.empty(); }
        bool HasRunning() const { return !Running.empty(); }

        bool RunPending() {
            return !Pending.empty() && Grant(Pending.begin());
        }

        bool RunPending(ui32 generation) {
            const TString prefix = TStringBuilder() << "gen" << generation << "-table-";
            const auto it = std::find_if(Pending.begin(), Pending.end(), [&](const auto& entry) {
                return entry.second.Name.StartsWith(prefix);
            });
            return it != Pending.end() && Grant(it);
        }

    private:
        struct TTask {
            TString Name;
            TResourceConsumer Consumer;
        };

        bool Grant(TMap<TTaskId, TTask>::iterator it) {
            const TTaskId id = it->first;
            auto consumer = std::move(it->second.Consumer);
            Pending.erase(it);
            Running.insert(id);
            consumer(id);
            return true;
        }

        TTaskId NextId = 1;
        TMap<TTaskId, TTask> Pending;
        THashSet<TTaskId> Running;
    };

    // This backend exercises strategy metadata and lifecycle only. Output rows
    // are supplied by each test; real scan/router behavior has separate tests.
    class TMetadataBackend final : public ICompactionBackend {
    public:
        explicit TMetadataBackend(TFixture& fixture)
            : F(fixture)
        { }

        ui64 OwnerTabletId() const override { return 123; }
        const TScheme& DatabaseScheme() override { return F.Scheme; }
        TIntrusiveConstPtr<TRowScheme> RowScheme(ui32 table) const override {
            UNIT_ASSERT_VALUES_EQUAL(table, TableId);
            return F.Layout.RowScheme();
        }
        const TScheme::TTableInfo* TableScheme(ui32 table) override {
            UNIT_ASSERT_VALUES_EQUAL(table, TableId);
            return &F.Table;
        }
        ui64 TableMemSize(ui32, TEpoch) override { return 0; }
        TPartView TablePart(ui32 table, const TLogoBlobID& label) override {
            UNIT_ASSERT_VALUES_EQUAL(table, TableId);
            for (const auto& part : F.Parts) {
                if (part->Label == label) {
                    return part;
                }
            }
            UNIT_FAIL("Unknown fixture part");
            return {};
        }
        TVector<TPartView> TableParts(ui32 table) override {
            UNIT_ASSERT_VALUES_EQUAL(table, TableId);
            return F.Parts;
        }
        TVector<TIntrusiveConstPtr<TColdPart>> TableColdParts(ui32 table) override {
            UNIT_ASSERT_VALUES_EQUAL(table, TableId);
            return F.ColdParts;
        }
        const TRowVersionRanges& TableRemovedRowVersions(ui32) override { return Removed; }
        bool IsDataTieringEnabled() const override { return Enabled; }
        void RequestMemCompactionRetry(ui32 table) override {
            UNIT_ASSERT_VALUES_EQUAL(table, TableId);
            ++MemoryRetryRequests;
        }

        ui64 BeginCompaction(THolder<TCompactionParams> params) override {
            auto subset = MakeHolder<TSubset>(TEpoch::Zero(), F.Layout.RowScheme());
            subset->Flatten = params->Parts;
            subset->ColdParts = params->ColdParts;
            const ui32 generation = static_cast<const NCompGen::TGenCompactionParams&>(*params).Generation;
            if (generation == 0 && MemoryEpoch) {
                const auto memory = MakeIntrusive<TMemTable>(F.Layout.RowScheme(), *MemoryEpoch, ui64(0));
                subset->Frozen.emplace_back(memory, memory->Immediate());
            }
            UNIT_ASSERT(params->Tiering);
            PrepareTieringCompaction(*params, F.Table, *subset,
                F.Parts, F.ColdParts, Enabled, F.Now);
            UNIT_ASSERT(Strategy);
            if (!Strategy->TryReserveCompaction(*params)) {
                Rejected.push_back(generation);
                return 0;
            }
            if (params->Mode == TCompactionParams::EMode::Regular) {
                params->Tiering->OutputTiers[100] = params->TierId;
            } else {
                for (ui32 index = 0; index < params->Tiering->TierOrder.size(); ++index) {
                    params->Tiering->OutputTiers[100 + index] = params->Tiering->TierOrder[index];
                }
            }
            const ui64 id = NextId++;
            Started.emplace(id, std::move(params));
            return id;
        }

        bool CancelCompaction(ui64 id) override {
            auto it = Started.find(id);
            if (it == Started.end()) {
                return false;
            }
            Cancelled.emplace(id, std::move(it->second));
            Started.erase(it);
            return true;
        }

        void RequestChanges(ui32 table) override {
            UNIT_ASSERT_VALUES_EQUAL(table, TableId);
        }

        TCompactionChanges Complete(NCompGen::TGenCompactionStrategy& strategy,
                TControlledBroker& broker, ui64 id, TVector<ui32> outputTiers) {
            auto it = Started.find(id);
            UNIT_ASSERT(it != Started.end());
            auto params = std::move(it->second);
            Started.erase(it);
            const TEpoch epoch = params->Context->OutputEpoch;
            auto result = MakeHolder<TCompactionResult>(epoch, outputTiers.size());
            ui32 key = 100;
            for (ui32 tier : outputTiers) {
                auto output = F.MakePart(epoch.ToProto(), key++);
                const auto mapping = std::find_if(params->Tiering->OutputTiers.begin(),
                    params->Tiering->OutputTiers.end(), [tier](const auto& entry) {
                        return entry.second == tier;
                    });
                UNIT_ASSERT(mapping != params->Tiering->OutputTiers.end());
                result->PartOutputIds[output->Label] = mapping->first;
                result->Parts.push_back(output);
            }

            // Production replaces the subset before notifying the strategy.
            THashSet<TLogoBlobID> removed;
            for (const auto& part : params->Context->Inputs) {
                removed.insert(part.Label());
            }
            F.Parts.erase(std::remove_if(F.Parts.begin(), F.Parts.end(),
                [&](const auto& part) { return removed.contains(part->Label); }), F.Parts.end());
            F.ColdParts.erase(std::remove_if(F.ColdParts.begin(), F.ColdParts.end(),
                [&](const auto& part) { return removed.contains(part->Label); }), F.ColdParts.end());
            F.Parts.insert(F.Parts.end(), result->Parts.begin(), result->Parts.end());
            if (params->TaskId) {
                broker.FinishTask(params->TaskId, EResourceStatus::Finished);
            }
            auto changes = strategy.CompactionFinished(id, std::move(params), std::move(result));
            F.State = strategy.SnapshotState();
            return changes;
        }

        ui64 OnlyStarted() const {
            UNIT_ASSERT_VALUES_EQUAL(Started.size(), 1);
            return Started.begin()->first;
        }

        ui64 StartedGeneration(ui32 generation) const {
            const auto it = std::find_if(Started.begin(), Started.end(), [&](const auto& entry) {
                return static_cast<const NCompGen::TGenCompactionParams&>(*entry.second).Generation == generation;
            });
            UNIT_ASSERT(it != Started.end());
            return it->first;
        }

        TFixture& F;
        bool Enabled = false;
        NCompGen::TGenCompactionStrategy* Strategy = nullptr;
        std::optional<TEpoch> MemoryEpoch;
        TVector<ui32> Rejected;
        ui32 MemoryRetryRequests = 0;
        THashMap<ui64, THolder<TCompactionParams>> Started;
        THashMap<ui64, THolder<TCompactionParams>> Cancelled;

    private:
        ui64 NextId = 1;
        TRowVersionRanges Removed;
    };

    struct TStrategyFixture : TFixture {
        TMetadataBackend Backend{*this};
        TControlledBroker Broker;
        NTest::TSimpleLogger Logger;
        NTest::TSimpleTime Time;
        THolder<NCompGen::TGenCompactionStrategy> Strategy;

        ~TStrategyFixture() {
            if (Strategy) {
                Strategy->Stop();
            }
        }

        void Start() {
            Time.Move(Now);
            Strategy = MakeHolder<NCompGen::TGenCompactionStrategy>(TableId,
                &Backend, &Broker, &Time, &Logger, "tiering-test");
            Backend.Strategy = Strategy.Get();
            Strategy->Start(State);
        }

        ui64 RunPending() {
            for (ui32 step = 0; Backend.Started.empty() && Broker.HasPending() && step < 20; ++step) {
                UNIT_ASSERT(Broker.RunPending());
            }
            return Backend.OnlyStarted();
        }

        TCompactionChanges Complete(ui64 id, TVector<ui32> tiers) {
            return Backend.Complete(*Strategy, Broker, id, std::move(tiers));
        }

        void Cancel(ui64 id) {
            UNIT_ASSERT(Backend.CancelCompaction(id));
            const auto& cancelled = *Backend.Cancelled.at(id);
            if (cancelled.TaskId) {
                Broker.FinishTask(cancelled.TaskId, EResourceStatus::Cancelled);
            }
            Strategy->CompactionCancelled(id, cancelled);
        }
    };

}

Y_UNIT_TEST_SUITE(TTieringCompactionPreparation) {

    Y_UNIT_TEST(ClosesAColdIntervalAcrossHotSourcesWithTheFlagOff) {
        TFixture f;
        auto coldOld = f.AddPart(10, 4);
        auto hot = f.AddPart(20, 2);
        auto coldNew = f.AddPart(30, 3, 2);
        auto outside = f.AddPart(40, 1, 3);
        auto params = f.Params(ColdTier);
        TSubset subset(TEpoch::Zero(), f.Layout.RowScheme());
        subset.Flatten = {coldOld, coldNew};
        f.Prepare(*params, subset);

        UNIT_ASSERT(params->Mode == TCompactionParams::EMode::TierAware);
        UNIT_ASSERT(!params->Tiering->ApplyTieringPolicy);
        UNIT_ASSERT_VALUES_EQUAL(subset.Flatten.size(), 3);
        UNIT_ASSERT(Contains(subset.Flatten, hot->Label));
        UNIT_ASSERT(!Contains(subset.Flatten, outside->Label));
        UNIT_ASSERT_VALUES_EQUAL(params->Context->Epochs->Max, TEpoch::FromIndex(30));
        params->Context->ValidateSubset(subset);
    }

    Y_UNIT_TEST(IncludesEqualEpochPeersAcrossTiers) {
        TFixture f;
        auto coldOld = f.AddPart(10, 4);
        auto lowerPeer = f.AddPart(10, 2, 2);
        auto coldNew = f.AddPart(30, 3, 3);
        auto upperPeer = f.AddPart(30, 1, 4);
        auto params = f.Params(ColdTier);
        TSubset subset(TEpoch::Zero(), f.Layout.RowScheme());
        subset.Flatten = {coldOld, coldNew};
        f.Prepare(*params, subset);

        UNIT_ASSERT_VALUES_EQUAL(subset.Flatten.size(), 4);
        UNIT_ASSERT(Contains(subset.Flatten, lowerPeer->Label));
        UNIT_ASSERT(Contains(subset.Flatten, upperPeer->Label));
        UNIT_ASSERT(params->Context->Remaining.empty());
    }

    Y_UNIT_TEST(ClosesTheIntervalOverUnloadedPartsAndEqualEpochPeers) {
        TFixture f;
        auto coldOld = f.AddPart(10, 4);
        auto lowerPeer = f.AddColdPart(10, 4);
        auto hot = f.AddColdPart(20, 2);
        auto coldNew = f.AddPart(30, 3, 2);
        auto outside = f.AddColdPart(40, 1);
        auto params = f.Params(ColdTier);
        TSubset subset(TEpoch::Zero(), f.Layout.RowScheme());
        subset.Flatten = {coldOld, coldNew};
        f.Prepare(*params, subset);

        UNIT_ASSERT(params->Mode == TCompactionParams::EMode::TierAware);
        UNIT_ASSERT(!params->Tiering->ApplyTieringPolicy);
        UNIT_ASSERT_VALUES_EQUAL(subset.Flatten.size(), 2);
        UNIT_ASSERT_VALUES_EQUAL(subset.ColdParts.size(), 2);
        UNIT_ASSERT(Contains(subset.ColdParts, lowerPeer->Label));
        UNIT_ASSERT(Contains(subset.ColdParts, hot->Label));
        UNIT_ASSERT(!Contains(subset.ColdParts, outside->Label));
        UNIT_ASSERT_VALUES_EQUAL(params->Context->Remaining.size(), 1);
        UNIT_ASSERT_VALUES_EQUAL(params->Context->Remaining.front().Level, 1);
        params->Context->ValidateSubset(subset);
    }

    Y_UNIT_TEST(SingleColdTierKeepsRegularPlacementWithoutCooling) {
        TFixture f;
        auto cold = f.AddPart(10, 3);
        auto params = f.Params(ColdTier);
        TSubset subset(TEpoch::Zero(), f.Layout.RowScheme());
        subset.Flatten = {cold};
        f.Prepare(*params, subset);

        UNIT_ASSERT(params->Mode == TCompactionParams::EMode::Regular);
        UNIT_ASSERT_VALUES_EQUAL(params->TierId, ColdTier);
        UNIT_ASSERT(!params->Tiering->ApplyTieringPolicy);
    }

    Y_UNIT_TEST(EnabledPolicyStartsAnExplicitSingleTierTac) {
        TFixture f;
        auto hot = f.AddPart(10, 1);
        auto params = f.Params();
        params->Mode = TCompactionParams::EMode::TierAware;
        TSubset subset(TEpoch::Zero(), f.Layout.RowScheme());
        subset.Flatten = {hot};
        f.Prepare(*params, subset, true);

        UNIT_ASSERT(params->Mode == TCompactionParams::EMode::TierAware);
        UNIT_ASSERT(params->Tiering->ApplyTieringPolicy);
        UNIT_ASSERT_VALUES_EQUAL(params->Tiering->Now, f.Now);
        UNIT_ASSERT(params->Tiering->TierOrder == f.Policy->GetTierIds());
    }

    Y_UNIT_TEST(RegularCompactionDoesNotEnableCoolingWithTheFlagAndPolicy) {
        TFixture f;
        auto hot = f.AddPart(10, 1);
        auto params = f.Params();
        TSubset subset(TEpoch::Zero(), f.Layout.RowScheme());
        subset.Flatten = {hot};
        f.Prepare(*params, subset, true);

        UNIT_ASSERT(params->Mode == TCompactionParams::EMode::Regular);
        UNIT_ASSERT(!params->Tiering->ApplyTieringPolicy);
    }

    Y_UNIT_TEST(MixedInputsUpgradeRegularToMaintenanceTacWithoutEnablingCooling) {
        TFixture f;
        auto coldOld = f.AddPart(10, 4);
        f.AddPart(20, 2, 2);
        auto coldNew = f.AddPart(30, 3, 3);
        auto params = f.Params(ColdTier);
        TSubset subset(TEpoch::Zero(), f.Layout.RowScheme());
        subset.Flatten = {coldOld, coldNew};
        f.Prepare(*params, subset, true);

        UNIT_ASSERT(params->Mode == TCompactionParams::EMode::TierAware);
        UNIT_ASSERT_VALUES_EQUAL(params->Context->Inputs.size(), 3);
        UNIT_ASSERT(!params->Tiering->ApplyTieringPolicy);
    }

    Y_UNIT_TEST(AFlagWithoutAPolicyDoesNotEnableCooling) {
        TFixture f;
        f.Table.TieringPolicy.reset();
        auto hot = f.AddPart(10, 1);
        auto params = f.Params();
        TSubset subset(TEpoch::Zero(), f.Layout.RowScheme());
        subset.Flatten = {hot};
        f.Prepare(*params, subset, true);

        UNIT_ASSERT(params->Mode == TCompactionParams::EMode::Regular);
        UNIT_ASSERT(!params->Tiering->ApplyTieringPolicy);
    }

    Y_UNIT_TEST(ActualFrozenAndStatusEpochsExtendThePreparedInputs) {
        TFixture f;
        auto cold = f.AddPart(10, 3);
        auto hot = f.AddPart(20, 2, 2);
        auto archive = f.AddPart(30, 5, 3);
        auto memory = MakeIntrusive<TMemTable>(f.Layout.RowScheme(), TEpoch::FromIndex(40), ui64(0));
        TSubset subset(TEpoch::Zero(), f.Layout.RowScheme());
        subset.Flatten = {cold};
        subset.Frozen.emplace_back(memory, memory->Immediate());
        subset.TxStatus.emplace_back(new TTxStatusPart(TLogoBlobID(123, 1, 99, 1, 0, 0),
            TEpoch::FromIndex(45), nullptr));
        auto params = f.Params();
        f.Prepare(*params, subset);

        UNIT_ASSERT_VALUES_EQUAL(subset.Flatten.size(), 3);
        UNIT_ASSERT(Contains(subset.Flatten, hot->Label));
        UNIT_ASSERT(Contains(subset.Flatten, archive->Label));
        UNIT_ASSERT_VALUES_EQUAL(params->Context->Epochs->Max, TEpoch::FromIndex(45));
        UNIT_ASSERT(params->Context->RequiresTierAware());
        params->Context->ValidateSubset(subset);
    }

    Y_UNIT_TEST(StatusOnlyFlushKeepsDiskPartsWithTheSameEpochOutOfItsInputs) {
        TFixture f;
        f.AddPart(20, 3);
        f.AddColdPart(20, 1);
        // No default generation can accept a row part between these two epochs.
        f.AddPart(10, 2);
        f.AddPart(30, 255);
        const auto epoch = TEpoch::FromIndex(20);
        const TIntrusiveConstPtr<TTxStatusPart> status =
            new TTxStatusPart(TLogoBlobID(123, 1, 99, 1, 0, 0), epoch, nullptr);
        TSubset subset(TEpoch::FromIndex(50), f.Layout.RowScheme());
        subset.TxStatus.push_back(status);
        auto params = f.Params();
        params->Edge.Head = subset.Head;
        f.Prepare(*params, subset);

        UNIT_ASSERT(!params->Context->Epochs);
        UNIT_ASSERT(params->Context->Inputs.empty());
        UNIT_ASSERT_VALUES_EQUAL(params->Context->Remaining.size(), f.Parts.size() + f.ColdParts.size());
        UNIT_ASSERT_VALUES_EQUAL(params->Context->OutputEpoch, epoch);
        UNIT_ASSERT(params->Parts.empty() && params->ColdParts.empty());
        UNIT_ASSERT(subset.Flatten.empty() && subset.ColdParts.empty());
        UNIT_ASSERT_VALUES_EQUAL(subset.TxStatus.size(), 1u);
        UNIT_ASSERT(subset.TxStatus.front() == status);
        UNIT_ASSERT_VALUES_EQUAL(subset.Epoch(), epoch);
        params->Context->ValidateSubset(subset);
    }

    Y_UNIT_TEST(RegularCompactionOfAnUnloadedPartUsesTheDefaultTier) {
        TFixture f;
        auto cold = f.AddColdPart(10, 3);
        auto params = f.Params(ColdTier);
        TSubset subset(TEpoch::Zero(), f.Layout.RowScheme());
        subset.ColdParts = {cold};
        f.Prepare(*params, subset);
        UNIT_ASSERT(params->Mode == TCompactionParams::EMode::Regular);
        UNIT_ASSERT_VALUES_EQUAL(params->TierId, 0);
        UNIT_ASSERT_VALUES_EQUAL(params->Context->InputTiers.size(), 1);
        UNIT_ASSERT_VALUES_EQUAL(params->Context->InputTiers.front(), 0);
    }

    Y_UNIT_TEST(PreferredFinalPlacementChecksUnloadedUpperGenerations) {
        TFixture f;
        f.AddPart(40, 1);
        f.AddColdPart(20, 2);
        f.AddPart(9, 255, 2);
        const auto remaining = DescribeCompactionParts(f.Parts, f.ColdParts, f.State, *f.Policy);
        const auto level = FindTierCompactionLevel(*f.Policy, remaining, 0,
            TEpoch::FromIndex(30), 255);

        UNIT_ASSERT(level);
        UNIT_ASSERT_VALUES_EQUAL(*level, 1);
    }

    Y_UNIT_TEST(ImpossibleWarmPlacementExpandsToTheFullInventoryBeforeScanning) {
        TFixture f;
        auto upper = f.AddPart(40, 1);
        auto overlap = f.AddPart(5, 2, 2);
        auto final = f.AddPart(9, 255, 3);
        auto cold = f.AddPart(7, 3, 4);
        auto archive = f.AddColdPart(50, 5);
        auto params = f.Params(ColdTier);
        params->Mode = TCompactionParams::EMode::TierAware;
        TSubset subset(TEpoch::Zero(), f.Layout.RowScheme());
        subset.Flatten = {cold};
        const auto initial = TCompactionContext::Build(
            DescribeCompactionParts(f.Parts, f.ColdParts, f.State, *f.Policy), subset);
        UNIT_ASSERT(!FindTierCompactionLevel(*f.Policy, initial->Remaining, 0,
            TEpoch::FromIndex(7)));
        f.Prepare(*params, subset, true);

        UNIT_ASSERT_VALUES_EQUAL(subset.Flatten.size(), 4);
        UNIT_ASSERT(Contains(subset.Flatten, upper->Label));
        UNIT_ASSERT(Contains(subset.Flatten, overlap->Label));
        UNIT_ASSERT(Contains(subset.Flatten, final->Label));
        UNIT_ASSERT_VALUES_EQUAL(subset.ColdParts.size(), 1);
        UNIT_ASSERT(Contains(subset.ColdParts, archive->Label));
        UNIT_ASSERT(params->Context->Remaining.empty());
        UNIT_ASSERT_VALUES_EQUAL(params->Context->Epochs->Max, TEpoch::FromIndex(50));
        params->Context->ValidateSubset(subset);
    }

    Y_UNIT_TEST(PolicyTargetsRequireFamiliesAndGenerationBindings) {
        TFixture f;
        auto hot = f.AddPart(10, 1);
        auto params = f.Params();
        params->Mode = TCompactionParams::EMode::TierAware;
        TSubset subset(TEpoch::Zero(), f.Layout.RowScheme());
        subset.Flatten = {hot};
        f.Table.Families.erase(ArchiveTier);
        UNIT_ASSERT_EXCEPTION(f.Prepare(*params, subset, true), yexception);
        f.Table.Families[ArchiveTier].Room = ArchiveTier;
        f.Policy->Generations.back().TierId = ColdTier;
        UNIT_ASSERT_EXCEPTION(f.Prepare(*params, subset, true), yexception);
    }

}

Y_UNIT_TEST_SUITE(TTieringCompactionStrategy) {

    Y_UNIT_TEST(RestoresOverlappingEpochsInDifferentTiers) {
        TStrategyFixture f;
        auto hot = f.AddPart(20, 1);
        auto cold = f.AddPart(30, 3, 2);
        auto archive = f.AddPart(40, 5, 3);
        f.Start();

        const auto state = f.Strategy->SnapshotState();
        UNIT_ASSERT_VALUES_EQUAL(state.PartLevels.at(hot->Label), 1);
        UNIT_ASSERT_VALUES_EQUAL(state.PartLevels.at(cold->Label), 3);
        UNIT_ASSERT_VALUES_EQUAL(state.PartLevels.at(archive->Label), 5);
        UNIT_ASSERT(f.Backend.Started.empty());
    }

    Y_UNIT_TEST(OrdinaryCompactionDoesNotTakeTheNextTierOrPlaceResultsThere) {
        TStrategyFixture f;
        auto hotOld = f.AddPart(10, 2);
        auto hotNew = f.AddPart(20, 2, 2);
        auto cold = f.AddPart(30, 3, 3);
        f.Policy->Generations[1].ForceCountToCompact = 2;
        f.Start();
        const auto id = f.RunPending();
        const auto& params = *f.Backend.Started.at(id);

        UNIT_ASSERT(params.Mode == TCompactionParams::EMode::Regular);
        UNIT_ASSERT_VALUES_EQUAL(params.TierId, 0);
        UNIT_ASSERT_VALUES_EQUAL(params.Context->Inputs.size(), 2);
        UNIT_ASSERT(Contains(params.Parts, hotOld->Label));
        UNIT_ASSERT(Contains(params.Parts, hotNew->Label));
        UNIT_ASSERT(!Contains(params.Parts, cold->Label));
        const auto changes = f.Complete(id, {0});
        UNIT_ASSERT_VALUES_EQUAL(changes.NewPartLevels.size(), 1);
        for (const auto& [label, level] : changes.NewPartLevels) {
            UNIT_ASSERT_VALUES_EQUAL(level, f.Policy->GetFinalLevel(0));
            UNIT_ASSERT_VALUES_EQUAL(f.State.PartLevels.at(label), level);
        }
    }

    Y_UNIT_TEST(EachColdTierProgressesThroughItsGenerationsIntoItsOwnFinal) {
        for (ui32 firstLevel : {3, 5}) {
            TStrategyFixture f;
            f.Policy->Generations.push_back(f.Policy->Generations.back());
            const ui32 tier = f.Tier(firstLevel);
            const ui32 lastLevel = firstLevel + 1;
            const ui32 foreignLevel = firstLevel == 3 ? 5 : 3;
            const auto first = f.AddPart(10, firstLevel);
            const auto second = f.AddPart(20, firstLevel, 2);
            const auto foreign = f.AddPart(30, foreignLevel, 3);
            f.Policy->Generations[firstLevel - 1].ForceCountToCompact = 2;
            f.Policy->Generations[lastLevel - 1].ForceCountToCompact = 1;
            f.Start();

            UNIT_ASSERT(f.Broker.RunPending(firstLevel));
            const ui64 firstId = f.Backend.StartedGeneration(firstLevel);
            const auto& firstParams = *f.Backend.Started.at(firstId);
            UNIT_ASSERT(firstParams.Mode == TCompactionParams::EMode::Regular);
            UNIT_ASSERT_VALUES_EQUAL(firstParams.TierId, tier);
            UNIT_ASSERT_VALUES_EQUAL(firstParams.Context->Inputs.size(), 2);
            UNIT_ASSERT(Contains(firstParams.Parts, first->Label));
            UNIT_ASSERT(Contains(firstParams.Parts, second->Label));
            UNIT_ASSERT(!Contains(firstParams.Parts, foreign->Label));
            const auto intermediate = f.Complete(firstId, {tier});
            UNIT_ASSERT_VALUES_EQUAL(intermediate.NewPartLevels.size(), 1);
            const auto label = intermediate.NewPartLevels.begin()->first;
            UNIT_ASSERT_VALUES_EQUAL(intermediate.NewPartLevels.at(label), lastLevel);
            UNIT_ASSERT_VALUES_EQUAL(f.State.PartLevels.at(foreign->Label), foreignLevel);

            UNIT_ASSERT(f.Broker.RunPending(lastLevel));
            const ui64 lastId = f.Backend.StartedGeneration(lastLevel);
            const auto& lastParams = *f.Backend.Started.at(lastId);
            UNIT_ASSERT(lastParams.Mode == TCompactionParams::EMode::Regular);
            UNIT_ASSERT_VALUES_EQUAL(lastParams.TierId, tier);
            UNIT_ASSERT_VALUES_EQUAL(lastParams.Context->Inputs.size(), 1);
            UNIT_ASSERT(Contains(lastParams.Parts, label));
            UNIT_ASSERT(!Contains(lastParams.Parts, foreign->Label));
            const auto final = f.Complete(lastId, {tier});
            UNIT_ASSERT_VALUES_EQUAL(final.NewPartLevels.size(), 1);
            UNIT_ASSERT_VALUES_EQUAL(final.NewPartLevels.begin()->second, f.Policy->GetFinalLevel(tier));
            UNIT_ASSERT_VALUES_EQUAL(f.State.PartLevels.at(foreign->Label), foreignLevel);
            UNIT_ASSERT(f.Backend.Started.empty());
            UNIT_ASSERT(!f.Broker.HasPending());
        }
    }

    Y_UNIT_TEST(ColdTerminalBacklogsStopOverloadingAfterFinalizationAndRestart) {
        TStrategyFixture f;
        f.Policy->Generations.push_back(f.Policy->Generations.back());
        const auto hot = f.AddPart(90, 2);
        const auto upperCold = f.AddPart(30, 3, 2);
        const auto upperArchive = f.AddPart(80, 5, 3);
        const auto coldFinal = f.AddPart(5, f.Policy->GetFinalLevel(ColdTier), 4);
        const auto archiveFinal = f.AddPart(55, f.Policy->GetFinalLevel(ArchiveTier), 5);
        for (ui32 level : {4, 6}) {
            ui64 backing = 0;
            for (ui32 index = 0; index != 4; ++index) {
                const auto part = f.AddPart((level == 4 ? 10 : 60) + index, level, 10 + index);
                backing += part->BackingSize();
            }
            auto& generation = f.Policy->Generations[level - 1];
            generation.ForceSizeToCompact = backing / 4;
            UNIT_ASSERT(generation.ForceSizeToCompact > 0);
            UNIT_ASSERT(backing > 3 * generation.ForceSizeToCompact);
        }
        f.Start();
        UNIT_ASSERT_VALUES_EQUAL(f.Strategy->GetOverloadFactor(), 1.0f);

        for (ui32 level : {4, 6}) {
            UNIT_ASSERT(f.Broker.RunPending(level));
            const ui64 id = f.Backend.StartedGeneration(level);
            const auto& params = *f.Backend.Started.at(id);
            const ui32 tier = f.Tier(level);
            const ui32 ownFinal = f.Policy->GetFinalLevel(tier);
            UNIT_ASSERT(params.Mode == TCompactionParams::EMode::Regular);
            UNIT_ASSERT_VALUES_EQUAL(params.TierId, tier);
            UNIT_ASSERT_VALUES_EQUAL(params.Context->Inputs.size(), 5);
            UNIT_ASSERT(Contains(params.Parts, level == 4 ? coldFinal->Label : archiveFinal->Label));
            for (const auto& part : params.Context->Inputs) {
                UNIT_ASSERT_VALUES_EQUAL(part.TierId, tier);
                UNIT_ASSERT(part.Level == level || part.Level == ownFinal);
            }
            const auto changes = f.Complete(id, {tier});
            UNIT_ASSERT_VALUES_EQUAL(changes.NewPartLevels.size(), 1);
            UNIT_ASSERT_VALUES_EQUAL(changes.NewPartLevels.begin()->second, ownFinal);
            UNIT_ASSERT_VALUES_EQUAL(f.Strategy->GetOverloadFactor(), level == 4 ? 1.0f : 0.0f);
        }

        UNIT_ASSERT_VALUES_EQUAL(f.State.PartLevels.at(hot->Label), 2);
        UNIT_ASSERT_VALUES_EQUAL(f.State.PartLevels.at(upperCold->Label), 3);
        UNIT_ASSERT_VALUES_EQUAL(f.State.PartLevels.at(upperArchive->Label), 5);
        UNIT_ASSERT(!f.State.PartLevels.contains(coldFinal->Label));
        UNIT_ASSERT(!f.State.PartLevels.contains(archiveFinal->Label));
        UNIT_ASSERT(f.Strategy->GetBackingSize() > 0);
        UNIT_ASSERT(!f.Broker.HasPending());
        const auto before = f.State.PartLevels;
        f.Strategy->Stop();
        f.Strategy->Start(f.State);
        UNIT_ASSERT(f.Strategy->SnapshotState().PartLevels == before);
        UNIT_ASSERT_VALUES_EQUAL(f.Strategy->GetOverloadFactor(), 0.0f);
        UNIT_ASSERT(!f.Broker.HasPending());
        UNIT_ASSERT(f.Backend.Started.empty());
    }

    Y_UNIT_TEST(ColdCompactionExpandsToMaintenanceTacWhenTheFlagIsOff) {
        TStrategyFixture f;
        auto old = f.AddPart(10, 3);
        auto hot = f.AddPart(20, 2, 2);
        auto newer = f.AddPart(30, 3, 3);
        f.Policy->Generations[2].ForceCountToCompact = 2;
        f.Start();
        const auto id = f.RunPending();
        const auto& params = *f.Backend.Started.at(id);

        UNIT_ASSERT(params.Mode == TCompactionParams::EMode::TierAware);
        UNIT_ASSERT(!params.Tiering->ApplyTieringPolicy);
        UNIT_ASSERT_VALUES_EQUAL(params.Context->Inputs.size(), 3);
        UNIT_ASSERT(Contains(params.Parts, old->Label));
        UNIT_ASSERT(Contains(params.Parts, hot->Label));
        UNIT_ASSERT(Contains(params.Parts, newer->Label));
    }

    Y_UNIT_TEST(TierStatsIncludeGenerationsAndFinalParts) {
        TStrategyFixture f;
        // All four parts contain the same primary key.
        const auto hot = f.AddPart(40, 1);
        const auto hotFinal = f.AddPart(5, f.Policy->GetFinalLevel(0));
        const auto cold = f.AddPart(30, 3);
        const auto coldFinal = f.AddPart(10, f.Policy->GetFinalLevel(ColdTier));
        f.Backend.Enabled = true;
        f.Policy->Generations[0].ForceCountToCompact = 1;
        f.Start();

        auto check = [&](ui64 hotBytes, ui64 hotRows, ui64 coldBytes, ui64 coldRows) {
            const auto stats = f.Strategy->GetTierStats();
            UNIT_ASSERT_VALUES_EQUAL(stats.size(), 3);
            UNIT_ASSERT_VALUES_EQUAL(stats.at(0).DataSize, hotBytes);
            UNIT_ASSERT_VALUES_EQUAL(stats.at(0).RowCount, hotRows);
            UNIT_ASSERT_VALUES_EQUAL(stats.at(ColdTier).DataSize, coldBytes);
            UNIT_ASSERT_VALUES_EQUAL(stats.at(ColdTier).RowCount, coldRows);
            UNIT_ASSERT_VALUES_EQUAL(stats.at(ArchiveTier).DataSize, 0);
            UNIT_ASSERT_VALUES_EQUAL(stats.at(ArchiveTier).RowCount, 0);
            UNIT_ASSERT_VALUES_EQUAL(f.Strategy->GetBackingSize(), hotBytes + coldBytes);
        };
        const ui64 coldBytes = cold->BackingSize() + coldFinal->BackingSize();
        check(hot->BackingSize() + hotFinal->BackingSize(), 2, coldBytes, 2);

        UNIT_ASSERT(f.Broker.RunPending(1));
        f.Complete(f.Backend.StartedGeneration(1), {ColdTier});
        const ui64 newColdBytes = coldBytes + f.Parts.back()->BackingSize();
        check(hotFinal->BackingSize(), 1, newColdBytes, 3);
        f.Strategy->Stop();
        f.Strategy->Start(f.State);
        check(hotFinal->BackingSize(), 1, newColdBytes, 3);
    }

    Y_UNIT_TEST(EachOutputKeepsItsOwnGenerationAfterRestart) {
        TStrategyFixture f;
        f.Backend.Enabled = true;
        f.AddPart(90, 1);
        f.AddPart(100, 1, 2);
        f.Policy->Generations[0].ForceCountToCompact = 2;
        f.Start();
        const auto id = f.RunPending();
        UNIT_ASSERT(f.Backend.Started.at(id)->Mode == TCompactionParams::EMode::TierAware);
        const auto changes = f.Complete(id, {0, ColdTier, ArchiveTier, ColdTier, 0});

        const TVector<ui32> expectedLevels{2, 3, 5, 3, 2};
        UNIT_ASSERT_VALUES_EQUAL(changes.NewPartLevels.size(), expectedLevels.size());
        UNIT_ASSERT_VALUES_EQUAL(f.Parts.size(), expectedLevels.size());
        for (size_t index = 0; index < expectedLevels.size(); ++index) {
            const auto& label = f.Parts[index]->Label;
            const ui32 level = changes.NewPartLevels.at(label);
            UNIT_ASSERT_VALUES_EQUAL(level, expectedLevels[index]);
            UNIT_ASSERT_VALUES_EQUAL(f.State.PartLevels.at(label), level);
        }
        const auto before = f.State.PartLevels;
        f.Strategy->Stop();
        f.Strategy->Start(f.State);
        UNIT_ASSERT(f.Strategy->SnapshotState().PartLevels == before);
    }

    Y_UNIT_TEST(CoolingAndWarmingKeepNewerOutputsAboveAnOlderColdGeneration) {
        for (ui32 sourceLevel : {1, 5}) {
            TStrategyFixture f;
            f.Backend.Enabled = true;
            const auto upper = f.AddPart(40, 3);
            const auto lower = f.AddPart(20, 4, 2);
            const auto source = f.AddPart(30, sourceLevel, 3);
            f.Policy->Generations[sourceLevel - 1].ForceCountToCompact = 1;
            f.Start();
            UNIT_ASSERT(f.Broker.RunPending(sourceLevel));
            const ui64 id = f.Backend.StartedGeneration(sourceLevel);
            const auto& params = *f.Backend.Started.at(id);
            UNIT_ASSERT(params.Mode == TCompactionParams::EMode::TierAware);
            UNIT_ASSERT(params.Tiering->ApplyTieringPolicy);
            UNIT_ASSERT_VALUES_EQUAL(params.Context->Inputs.size(), 1);
            UNIT_ASSERT(Contains(params.Parts, source->Label));
            const auto changes = f.Complete(id, {ColdTier});

            UNIT_ASSERT_VALUES_EQUAL(changes.NewPartLevels.size(), 1);
            UNIT_ASSERT_VALUES_EQUAL(changes.NewPartLevels.begin()->second, 3);
            UNIT_ASSERT_VALUES_EQUAL(f.State.PartLevels.at(upper->Label), 3);
            UNIT_ASSERT_VALUES_EQUAL(f.State.PartLevels.at(lower->Label), 4);
            const auto before = f.State.PartLevels;
            f.Strategy->Stop();
            f.Strategy->Start(f.State);
            UNIT_ASSERT(f.Strategy->SnapshotState().PartLevels == before);
        }
    }

    Y_UNIT_TEST(OldWarmOutputIsPlacedBelowNewHotEpochs) {
        TStrategyFixture f;
        f.Backend.Enabled = true;
        auto hotNew = f.AddPart(40, 1);
        auto hotOld = f.AddPart(20, 2, 2);
        f.AddPart(10, 3, 3);
        f.AddPart(9, 3, 4);
        f.Policy->Generations[2].ForceCountToCompact = 2;
        f.Start();
        const auto id = f.RunPending();
        UNIT_ASSERT_VALUES_EQUAL(f.Backend.Started.at(id)->Context->Epochs->Max,
            TEpoch::FromIndex(10));
        const auto changes = f.Complete(id, {0});

        UNIT_ASSERT_VALUES_EQUAL(changes.NewPartLevels.size(), 1);
        const ui32 level = changes.NewPartLevels.begin()->second;
        UNIT_ASSERT_VALUES_EQUAL(level, 2);
        UNIT_ASSERT_VALUES_EQUAL(f.State.PartLevels.at(hotNew->Label), 1);
        UNIT_ASSERT_VALUES_EQUAL(f.State.PartLevels.at(hotOld->Label), 2);
        f.Strategy->Stop();
        f.Strategy->Start(f.State);
    }

    Y_UNIT_TEST(WarmOutputNewerThanFinalPartsStaysInTheLastHotGeneration) {
        TStrategyFixture f;
        f.Backend.Enabled = true;
        f.AddPart(40, 1);
        f.AddPart(20, 2, 2);
        auto final = f.AddPart(9, 255, 3);
        f.AddPart(10, 3, 4);
        f.Policy->Generations[2].ForceCountToCompact = 1;
        f.Start();
        const auto id = f.RunPending();
        UNIT_ASSERT_VALUES_EQUAL(f.Backend.Started.at(id)->Context->Inputs.size(), 1);
        const auto changes = f.Complete(id, {0});

        UNIT_ASSERT_VALUES_EQUAL(changes.NewPartLevels.size(), 1);
        UNIT_ASSERT_VALUES_EQUAL(changes.NewPartLevels.begin()->second, 2);
        UNIT_ASSERT_VALUES_EQUAL(f.State.PartLevels.at(final->Label), 255);
        f.Strategy->Stop();
        f.Strategy->Start(f.State);
    }

    Y_UNIT_TEST(WarmOutputOlderThanFinalPartsIsPlacedInFinalParts) {
        TStrategyFixture f;
        f.Backend.Enabled = true;
        f.AddPart(40, 1);
        f.AddPart(20, 2, 2);
        auto final = f.AddPart(9, 255, 3);
        f.AddPart(0, 3, 4);
        f.Policy->Generations[2].ForceCountToCompact = 1;
        f.Start();
        const auto id = f.RunPending();
        UNIT_ASSERT_VALUES_EQUAL(f.Backend.Started.at(id)->Context->Inputs.size(), 1);
        const auto changes = f.Complete(id, {0});

        UNIT_ASSERT_VALUES_EQUAL(changes.NewPartLevels.size(), 1);
        UNIT_ASSERT_VALUES_EQUAL(changes.NewPartLevels.begin()->second, 255);
        UNIT_ASSERT_VALUES_EQUAL(f.State.PartLevels.at(final->Label), 255);
        f.Strategy->Stop();
        f.Strategy->Start(f.State);
    }

    Y_UNIT_TEST(UnloadedPartsRestoreAndRewriteIntoDefaultDespiteSavedColdGenerations) {
        for (ui32 savedLevel : {3, 4, 5, 254, 253}) {
            TStrategyFixture f;
            const auto hot = f.AddPart(20, 1);
            const auto loadedCold = f.AddPart(30, 3, 2);
            const auto unloaded = f.AddColdPart(10, savedLevel, /* tabletId */ 124);
            f.Start();

            // Loaded parts retain their tier. Only the unloaded source's stale
            // non-default placement is normalized, before it can start work.
            f.State = f.Strategy->SnapshotState();
            UNIT_ASSERT_VALUES_EQUAL(f.State.PartLevels.at(unloaded->Label), 255);
            UNIT_ASSERT_VALUES_EQUAL(f.State.PartLevels.at(hot->Label), 1);
            UNIT_ASSERT_VALUES_EQUAL(f.State.PartLevels.at(loadedCold->Label), 3);
            const auto restored = f.State.PartLevels;
            f.Strategy->Stop();
            f.Strategy->Start(f.State);
            UNIT_ASSERT(f.Strategy->SnapshotState().PartLevels == restored);

            UNIT_ASSERT(f.Strategy->ScheduleBorrowedCompaction());
            const auto id = f.RunPending();
            const auto& params = *f.Backend.Started.at(id);
            UNIT_ASSERT(params.Mode == TCompactionParams::EMode::Regular);
            UNIT_ASSERT_VALUES_EQUAL(params.TierId, 0);
            UNIT_ASSERT(!params.Tiering->ApplyTieringPolicy);
            UNIT_ASSERT_VALUES_EQUAL(
                static_cast<const NCompGen::TGenCompactionParams&>(params).Generation, 255);
            UNIT_ASSERT_VALUES_EQUAL(params.Context->Inputs.size(), 1);
            UNIT_ASSERT_VALUES_EQUAL(params.Context->Inputs.front().Level, 255);
            UNIT_ASSERT_VALUES_EQUAL(params.Context->Inputs.front().TierId, 0);
            UNIT_ASSERT_VALUES_EQUAL(params.ColdParts.size(), 1);
            UNIT_ASSERT(Contains(params.ColdParts, unloaded->Label));
            UNIT_ASSERT(params.Parts.empty());
            const auto changes = f.Complete(id, {0});

            UNIT_ASSERT_VALUES_EQUAL(changes.NewPartLevels.size(), 1);
            UNIT_ASSERT_VALUES_EQUAL(changes.NewPartLevels.begin()->second, 255);
            UNIT_ASSERT(!f.State.PartLevels.contains(unloaded->Label));
            UNIT_ASSERT(f.ColdParts.empty());
            UNIT_ASSERT_VALUES_EQUAL(f.State.PartLevels.at(hot->Label), 1);
            UNIT_ASSERT_VALUES_EQUAL(f.State.PartLevels.at(loadedCold->Label), 3);
            const auto before = f.State.PartLevels;
            f.Strategy->Stop();
            f.Strategy->Start(f.State);
            UNIT_ASSERT(f.Strategy->SnapshotState().PartLevels == before);
        }
    }

    Y_UNIT_TEST(UnloadedPartsKeepTheirDefaultGenerationThroughRestartAndRewrite) {
        for (ui32 level : {1, 2}) {
            TStrategyFixture f;
            f.AddPart(20, 1);
            const auto unloaded = f.AddColdPart(10, level);
            f.Policy->Generations[level - 1].ForceCountToCompact = 1;
            f.Start();
            f.State = f.Strategy->SnapshotState();
            UNIT_ASSERT_VALUES_EQUAL(f.State.PartLevels.at(unloaded->Label), level);
            const auto restored = f.State.PartLevels;
            f.Strategy->Stop();
            f.Strategy->Start(f.State);
            UNIT_ASSERT(f.Strategy->SnapshotState().PartLevels == restored);

            const auto id = f.RunPending();
            const auto& params = *f.Backend.Started.at(id);
            UNIT_ASSERT(params.Mode == TCompactionParams::EMode::Regular);
            UNIT_ASSERT_VALUES_EQUAL(params.TierId, 0);
            UNIT_ASSERT_VALUES_EQUAL(
                static_cast<const NCompGen::TGenCompactionParams&>(params).Generation, level);
            UNIT_ASSERT(Contains(params.ColdParts, unloaded->Label));
            const auto changes = f.Complete(id, {0});
            UNIT_ASSERT_VALUES_EQUAL(changes.NewPartLevels.size(), 1);
            UNIT_ASSERT_VALUES_EQUAL(changes.NewPartLevels.begin()->second, level == 1 ? 2 : 255);
            UNIT_ASSERT(!f.State.PartLevels.contains(unloaded->Label));
            UNIT_ASSERT(f.ColdParts.empty());
            const auto before = f.State.PartLevels;
            f.Strategy->Stop();
            f.Strategy->Start(f.State);
            UNIT_ASSERT(f.Strategy->SnapshotState().PartLevels == before);
        }
    }

    Y_UNIT_TEST(UnloadedDefaultGenerationCannotBeRetaggedAsAColdTier) {
        TStrategyFixture f;
        const auto unloaded = f.AddColdPart(10, 2);
        f.Start();
        UNIT_ASSERT_VALUES_EQUAL(f.Strategy->SnapshotState().PartLevels.at(unloaded->Label), 2);

        // ReflectSchema must compare distinct before/after policies; mutating
        // the existing policy would also change the strategy's old settings.
        NKikimrCompaction::TCompactionPolicy serialized;
        f.Policy->Serialize(serialized);
        NLocalDb::TCompactionPolicyPtr updated = new NLocalDb::TCompactionPolicy(serialized);
        updated->Generations[1].TierId = ColdTier;
        f.Table.CompactionPolicy = updated;
        UNIT_ASSERT_EXCEPTION(f.Strategy->ReflectSchema(), yexception);
        f.Table.CompactionPolicy = f.Policy;
        UNIT_ASSERT_VALUES_EQUAL(f.Strategy->SnapshotState().PartLevels.at(unloaded->Label), 2);
    }

    Y_UNIT_TEST(LoadedAndUnloadedPartsCountDistinctEpochsTowardsTheThreshold) {
        for (bool sameEpoch : {true, false}) {
            TStrategyFixture f;
            const auto loaded = f.AddPart(20, 1);
            const auto unloaded = f.AddColdPart(sameEpoch ? 20 : 10, 1);
            f.Policy->Generations[0].ForceCountToCompact = 2;
            f.Start();
            if (sameEpoch) {
                UNIT_ASSERT(!f.Broker.HasPending());
                continue;
            }
            const auto id = f.RunPending();
            const auto& params = *f.Backend.Started.at(id);
            UNIT_ASSERT(Contains(params.Parts, loaded->Label));
            UNIT_ASSERT(Contains(params.ColdParts, unloaded->Label));
            f.Complete(id, {0});
        }
    }

    Y_UNIT_TEST(UnloadedFinalPartCompactsIntoTheDefaultTierDespiteColdLastGenerations) {
        TStrategyFixture f;
        auto hot = f.AddPart(20, 2);
        auto loaded = f.AddPart(10, 255, 2);
        auto unloaded = f.AddColdPart(9, 255);
        f.Policy->Generations[1].ForceCountToCompact = 1;
        f.Start();
        const auto id = f.RunPending();
        const auto& params = *f.Backend.Started.at(id);
        UNIT_ASSERT(params.Mode == TCompactionParams::EMode::Regular);
        UNIT_ASSERT_VALUES_EQUAL(params.TierId, 0);
        UNIT_ASSERT_VALUES_EQUAL(params.Context->Inputs.size(), 3);
        UNIT_ASSERT(Contains(params.Parts, hot->Label));
        UNIT_ASSERT(Contains(params.Parts, loaded->Label));
        UNIT_ASSERT(Contains(params.ColdParts, unloaded->Label));
        const auto changes = f.Complete(id, {0});

        UNIT_ASSERT_VALUES_EQUAL(changes.NewPartLevels.size(), 1);
        UNIT_ASSERT_VALUES_EQUAL(changes.NewPartLevels.begin()->second, 255);
        UNIT_ASSERT(!f.State.PartLevels.contains(loaded->Label));
        UNIT_ASSERT(!f.State.PartLevels.contains(unloaded->Label));
        UNIT_ASSERT(f.ColdParts.empty());
        UNIT_ASSERT(!f.State.PartLevels.contains(hot->Label));
        const auto before = f.State.PartLevels;
        f.Strategy->Stop();
        f.Strategy->Start(f.State);
        UNIT_ASSERT(f.Strategy->SnapshotState().PartLevels == before);
    }

    Y_UNIT_TEST(UpliftRaisesOutputsWithinTheirTierAndStopsAtTheTierBoundary) {
        for (ui32 source : {1, 3}) {
            TStrategyFixture f;
            for (auto& generation : f.Policy->Generations) {
                generation.UpliftPartSize = Max<ui64>();
            }
            f.AddPart(10, source);
            f.AddPart(20, source, 2);
            const ui32 foreignLevel = source == 1 ? 3 : 5;
            auto foreign = f.AddPart(30, foreignLevel, 3);
            f.Policy->Generations[source - 1].ForceCountToCompact = 2;
            f.Start();
            const auto id = f.RunPending();
            const auto& params = *f.Backend.Started.at(id);
            UNIT_ASSERT(params.Mode == TCompactionParams::EMode::Regular);
            UNIT_ASSERT_VALUES_EQUAL(params.Context->Inputs.size(), 2);
            UNIT_ASSERT(!Contains(params.Parts, foreign->Label));
            const auto changes = f.Complete(id, {f.Tier(source)});

            UNIT_ASSERT_VALUES_EQUAL(changes.NewPartLevels.size(), 1);
            UNIT_ASSERT_VALUES_EQUAL(changes.NewPartLevels.begin()->second, source);
            UNIT_ASSERT_VALUES_EQUAL(f.State.PartLevels.at(foreign->Label), foreignLevel);
        }
    }

    Y_UNIT_TEST(UpliftUsesRemainingEpochsAfterClosingInputsAcrossGenerations) {
        TStrategyFixture f;
        const auto retained = f.AddPart(30, 3, 100);
        const auto upperPeer = f.AddPart(20, 3, 101);
        const auto lowerPeer = f.AddPart(20, 4, 102);
        const auto oldest = f.AddPart(10, 4, 103);
        f.Policy->Generations[2].UpliftPartSize = Max<ui64>();
        f.Policy->Generations[2].ForceCountToCompact = 3;
        f.Policy->Generations[3].UpliftPartSize = Max<ui64>();
        f.Policy->Generations[3].ForceCountToCompact = 2;
        f.Start();
        UNIT_ASSERT(f.Broker.RunPending(4));
        const ui64 id = f.Backend.OnlyStarted();
        const auto& params = *f.Backend.Started.at(id);
        UNIT_ASSERT_VALUES_EQUAL(params.Context->Inputs.size(), 3);
        UNIT_ASSERT(Contains(params.Parts, upperPeer->Label));
        UNIT_ASSERT(Contains(params.Parts, lowerPeer->Label));
        UNIT_ASSERT(Contains(params.Parts, oldest->Label));
        UNIT_ASSERT(!Contains(params.Parts, retained->Label));

        // Closing [10, 20] removes one of gen3's two epochs. Its remaining
        // epoch plus the result fit below the limit of three, allowing uplift.
        const auto changes = f.Complete(id, {ColdTier});
        UNIT_ASSERT_VALUES_EQUAL(changes.NewPartLevels.size(), 1);
        UNIT_ASSERT_VALUES_EQUAL(changes.NewPartLevels.begin()->second, 3);
        UNIT_ASSERT_VALUES_EQUAL(f.State.PartLevels.at(retained->Label), 3);
        UNIT_ASSERT_VALUES_EQUAL(f.State.PartLevels.size(), 2);
        UNIT_ASSERT(!f.Broker.HasPending());
        UNIT_ASSERT_VALUES_EQUAL(f.Strategy->GetOverloadFactor(), 0.0f);
        ui64 backing = 0;
        for (const auto& part : f.Parts) {
            backing += part->BackingSize();
        }
        UNIT_ASSERT_VALUES_EQUAL(f.Strategy->GetBackingSize(), backing);

        const auto placement = f.State.PartLevels;
        f.Strategy->Stop();
        f.Strategy->Start(f.State);
        UNIT_ASSERT(f.Strategy->SnapshotState().PartLevels == placement);
        UNIT_ASSERT_VALUES_EQUAL(f.Strategy->GetBackingSize(), backing);
        UNIT_ASSERT_VALUES_EQUAL(f.Strategy->GetOverloadFactor(), 0.0f);
        UNIT_ASSERT(!f.Broker.HasPending());
    }

    Y_UNIT_TEST(MemoryWithoutDefaultGenerationsRewritesDefaultFinals) {
        for (bool enabled : {false, true}) {
            TStrategyFixture f;
            f.Policy->Generations.erase(f.Policy->Generations.begin(), f.Policy->Generations.begin() + 2);
            f.Backend.Enabled = enabled;
            f.Backend.MemoryEpoch = TEpoch::FromIndex(30);
            const ui32 finalLevel = f.Policy->GetFinalLevel(0);
            const auto loaded = f.AddPart(10, finalLevel);
            const auto unloaded = f.AddColdPart(20, finalLevel);
            const auto retained = f.AddPart(5, 1, 2);
            f.Start();

            const ui64 first = f.Strategy->BeginMemCompaction(0, {0, TEpoch::Max()}, 0);
            UNIT_ASSERT(first != 0);
            const auto& params = *f.Backend.Started.at(first);
            UNIT_ASSERT_VALUES_EQUAL(params.Context->Inputs.size(), 2);
            UNIT_ASSERT(Contains(params.Parts, loaded->Label));
            UNIT_ASSERT(Contains(params.ColdParts, unloaded->Label));
            UNIT_ASSERT(!Contains(params.Parts, retained->Label));
            UNIT_ASSERT_VALUES_EQUAL(params.Tiering->ApplyTieringPolicy, enabled);
            const auto changes = f.Complete(first, {0});
            UNIT_ASSERT_VALUES_EQUAL(changes.NewPartLevels.size(), 1);
            UNIT_ASSERT_VALUES_EQUAL(changes.NewPartLevels.begin()->second, finalLevel);
            const auto previous = changes.NewPartLevels.begin()->first;
            UNIT_ASSERT(!f.State.PartLevels.contains(loaded->Label));
            UNIT_ASSERT(!f.State.PartLevels.contains(unloaded->Label));

            f.Backend.MemoryEpoch = TEpoch::FromIndex(40);
            const ui64 second = f.Strategy->BeginMemCompaction(0, {0, TEpoch::Max()}, 0);
            UNIT_ASSERT(second != 0);
            UNIT_ASSERT_VALUES_EQUAL(f.Backend.Started.at(second)->Context->Inputs.size(), 1);
            UNIT_ASSERT(Contains(f.Backend.Started.at(second)->Parts, previous));
            f.Complete(second, {0});
            UNIT_ASSERT(!f.State.PartLevels.contains(previous));
            UNIT_ASSERT(f.State.PartLevels.contains(retained->Label));
            UNIT_ASSERT_VALUES_EQUAL(f.State.PartLevels.size(), 2);
            UNIT_ASSERT(!f.Broker.HasPending());
        }
    }

    Y_UNIT_TEST(MemoryWithDefaultGenerationsKeepsDefaultFinals) {
        TStrategyFixture f;
        f.Backend.MemoryEpoch = TEpoch::FromIndex(30);
        const auto retained = f.AddPart(10, f.Policy->GetFinalLevel(0));
        f.Start();

        const ui64 id = f.Strategy->BeginMemCompaction(0, {0, TEpoch::Max()}, 0);
        UNIT_ASSERT(id != 0);
        UNIT_ASSERT(f.Backend.Started.at(id)->Context->Inputs.empty());
        f.Complete(id, {0});
        UNIT_ASSERT(f.State.PartLevels.contains(retained->Label));
    }

    Y_UNIT_TEST(MemoryWithoutDefaultGenerationsWaitsForReservedEpochs) {
        for (bool reservedFinal : {false, true}) {
            for (bool unloaded : {false, true}) {
                TStrategyFixture f;
                f.Policy->Generations.erase(f.Policy->Generations.begin(), f.Policy->Generations.begin() + 2);
                f.Backend.Enabled = true;
                f.Backend.MemoryEpoch = TEpoch::FromIndex(40);
                const i64 finalEpoch = reservedFinal ? 20 : 10;
                const ui32 finalLevel = f.Policy->GetFinalLevel(0);
                const auto label = unloaded ? f.AddColdPart(finalEpoch, finalLevel)->Label
                    : f.AddPart(finalEpoch, finalLevel)->Label;
                f.AddPart(reservedFinal ? 10 : 20, 1, 2);
                f.AddPart(30, 1, 3);
                f.Policy->Generations[0].ForceCountToCompact = 2;
                f.Start();
                UNIT_ASSERT(f.Broker.RunPending(1));
                const ui64 disk = f.Backend.OnlyStarted();
                const auto& inputs = f.Backend.Started.at(disk)->Context->Inputs;
                UNIT_ASSERT_VALUES_EQUAL(std::any_of(inputs.begin(), inputs.end(), [&](const auto& part) {
                    return part.Label() == label;
                }), reservedFinal);

                UNIT_ASSERT_VALUES_EQUAL(f.Strategy->BeginMemCompaction(0, {0, TEpoch::Max()}, 0), 0);
                UNIT_ASSERT_VALUES_EQUAL(f.Backend.Rejected.size(), 1);
                UNIT_ASSERT_VALUES_EQUAL(f.Backend.Rejected.front(), 0);
                UNIT_ASSERT_VALUES_EQUAL(f.Backend.OnlyStarted(), disk);

                f.Complete(disk, reservedFinal ? TVector<ui32>{0, ColdTier} : TVector<ui32>{ColdTier});
                UNIT_ASSERT(f.Backend.MemoryRetryRequests > 0);
                const ui64 memory = f.Strategy->BeginMemCompaction(0, {0, TEpoch::Max()}, 0);
                UNIT_ASSERT(memory != 0);
                UNIT_ASSERT_VALUES_EQUAL(f.Backend.Started.at(memory)->Context->Inputs.size(), 2);
                f.Complete(memory, {0, ColdTier});
                UNIT_ASSERT(f.Backend.Started.empty());
            }
        }
    }

    Y_UNIT_TEST(MemoryCompactionRunsBesideADisjointDiskCompaction) {
        TStrategyFixture f;
        f.Backend.Enabled = true;
        auto first = f.AddPart(10, 3);
        auto second = f.AddPart(20, 3, 2);
        f.Policy->Generations[2].ForceCountToCompact = 2;
        f.Backend.MemoryEpoch = TEpoch::FromIndex(30);
        f.Start();
        const auto diskId = f.RunPending();
        const ui64 memoryId = f.Strategy->BeginMemCompaction(0, {0, TEpoch::Max()}, 0);

        UNIT_ASSERT(memoryId != 0);
        UNIT_ASSERT(memoryId != diskId);
        UNIT_ASSERT(f.Backend.Cancelled.empty());
        UNIT_ASSERT_VALUES_EQUAL(f.Backend.Started.size(), 2);
        UNIT_ASSERT(f.Backend.Started.at(diskId)->Mode == TCompactionParams::EMode::TierAware);
        UNIT_ASSERT(f.Backend.Started.at(memoryId)->Mode == TCompactionParams::EMode::TierAware);
        UNIT_ASSERT(f.Backend.Started.at(memoryId)->Context->Inputs.empty());
        UNIT_ASSERT(!f.Backend.Started.at(memoryId)->Tiering->ApplyTieringPolicy);
        UNIT_ASSERT_VALUES_EQUAL(f.Backend.Started.at(memoryId)->Context->Epochs->Max,
            TEpoch::FromIndex(30));
        f.Complete(memoryId, {});
        UNIT_ASSERT_VALUES_EQUAL(f.Backend.OnlyStarted(), diskId);
        UNIT_ASSERT(f.State.PartLevels.contains(first->Label));
        UNIT_ASSERT(f.State.PartLevels.contains(second->Label));
        f.Complete(diskId, {ColdTier});
    }

    Y_UNIT_TEST(DisjointGenerationsCanCompactConcurrently) {
        for (bool enabled : {false, true}) {
            TStrategyFixture f;
            f.Backend.Enabled = enabled;
            f.AddPart(40, 1, 100);
            f.AddPart(41, 1, 101);
            f.AddPart(10, 3, 100);
            f.AddPart(11, 3, 101);
            f.Policy->Generations[0].ForceCountToCompact = 2;
            f.Policy->Generations[2].ForceCountToCompact = 2;
            f.Start();

            UNIT_ASSERT(f.Broker.RunPending(1));
            const ui64 hotId = f.Backend.StartedGeneration(1);
            UNIT_ASSERT(f.Broker.RunPending(3));
            const ui64 coldId = f.Backend.StartedGeneration(3);
            UNIT_ASSERT_VALUES_EQUAL(f.Backend.Started.size(), 2);
            UNIT_ASSERT(f.Backend.Cancelled.empty());
            UNIT_ASSERT_VALUES_EQUAL(f.Backend.Started.at(hotId)->Context->Inputs.size(), 2);
            UNIT_ASSERT_VALUES_EQUAL(f.Backend.Started.at(coldId)->Context->Inputs.size(), 2);
            const auto mode = enabled ? TCompactionParams::EMode::TierAware : TCompactionParams::EMode::Regular;
            UNIT_ASSERT(f.Backend.Started.at(hotId)->Mode == mode);
            UNIT_ASSERT(f.Backend.Started.at(coldId)->Mode == mode);

            f.Complete(coldId, {ColdTier});
            UNIT_ASSERT_VALUES_EQUAL(f.Backend.OnlyStarted(), hotId);
            f.Complete(hotId, {0});
            UNIT_ASSERT(f.Backend.Started.empty());
        }
    }

    Y_UNIT_TEST(AParallelDiskTacTreatsMemoryOutputsAsUnknownRemainingKeys) {
        for (bool tierAwareMemory : {false, true}) {
            TStrategyFixture f;
            f.Backend.Enabled = tierAwareMemory;
            f.Backend.MemoryEpoch = TEpoch::FromIndex(40);
            f.AddPart(10, 3, 100);
            f.AddPart(20, 3, 101);
            f.Policy->Generations[2].ForceCountToCompact = 2;
            f.Start();
            const ui64 memoryId = f.Strategy->BeginMemCompaction(0, {0, TEpoch::Max()}, 0);
            UNIT_ASSERT(memoryId != 0);
            const auto memoryMode = tierAwareMemory
                ? TCompactionParams::EMode::TierAware : TCompactionParams::EMode::Regular;
            UNIT_ASSERT(f.Backend.Started.at(memoryId)->Mode == memoryMode);
            UNIT_ASSERT(f.Backend.Started.at(memoryId)->Tiering->HasMemoryInputs);

            f.Backend.Enabled = true;
            UNIT_ASSERT(f.Broker.RunPending(3));
            const ui64 diskId = f.Backend.StartedGeneration(3);
            const auto& disk = *f.Backend.Started.at(diskId);
            UNIT_ASSERT(disk.Mode == TCompactionParams::EMode::TierAware);
            UNIT_ASSERT(disk.Tiering->HasUnknownRemaining);
            UNIT_ASSERT_VALUES_EQUAL(f.Backend.Started.size(), 2);

            f.Complete(diskId, {ColdTier});
            f.Complete(memoryId, {});
        }
    }

    Y_UNIT_TEST(FullCompactionFlushesMemoryWhileItsDiskInputsAreBusy) {
        TStrategyFixture f;
        f.Backend.Enabled = true;
        f.Backend.MemoryEpoch = TEpoch::FromIndex(30);
        f.AddPart(10, 3, 100);
        f.AddPart(20, 3, 101);
        f.Policy->Generations[2].ForceCountToCompact = 2;
        f.Start();
        const ui64 diskId = f.RunPending();
        constexpr ui64 forcedId = 777;

        const ui64 memoryId = f.Strategy->BeginMemCompaction(0,
            {0, TEpoch::Max()}, forcedId);
        UNIT_ASSERT(memoryId != 0);
        const auto& flush = *f.Backend.Started.at(memoryId);
        UNIT_ASSERT(flush.Mode == TCompactionParams::EMode::Regular);
        UNIT_ASSERT(flush.Tiering->HasMemoryInputs);
        UNIT_ASSERT(!flush.Tiering->ApplyTieringPolicy);
        UNIT_ASSERT(flush.Context->Inputs.empty());
        const auto flushed = f.Complete(memoryId, {0});
        UNIT_ASSERT_VALUES_EQUAL(flushed.NewPartLevels.size(), 1);

        // Grant any pending disk task while the running TAC still owns the inputs.
        f.Broker.RunPending();
        UNIT_ASSERT_VALUES_EQUAL(f.Backend.OnlyStarted(), diskId);
        UNIT_ASSERT_VALUES_EQUAL(f.Backend.MemoryRetryRequests, 0);
        UNIT_ASSERT_VALUES_EQUAL(f.Strategy->GetLastFinishedForcedCompactionId(), 0);
        const auto compacted = f.Complete(diskId, {ColdTier});
        UNIT_ASSERT_VALUES_EQUAL(compacted.NewPartLevels.size(), 1);

        const auto fullId = f.RunPending();
        const auto& full = *f.Backend.Started.at(fullId);
        UNIT_ASSERT(full.Mode == TCompactionParams::EMode::TierAware);
        UNIT_ASSERT(!full.Tiering->HasMemoryInputs);
        UNIT_ASSERT_VALUES_EQUAL(full.Parts.size(), 2);
        UNIT_ASSERT(Contains(full.Parts, flushed.NewPartLevels.begin()->first));
        UNIT_ASSERT(Contains(full.Parts, compacted.NewPartLevels.begin()->first));
        f.Complete(fullId, {0, ColdTier});
        UNIT_ASSERT_VALUES_EQUAL(f.Strategy->GetLastFinishedForcedCompactionId(), forcedId);
    }

    Y_UNIT_TEST(EpochClosureUpgradedMaintenanceTacRunsBesideTheActiveTac) {
        TStrategyFixture f;
        f.Backend.Enabled = true;
        auto& next = f.Policy->Generations[1];
        next.ExtraCompactionPercent = 0;
        next.ExtraCompactionExpPercent = 0;
        next.ExtraCompactionMinSize = 0;
        f.AddPart(40, 1, 100);
        f.AddPart(41, 1, 101);
        f.AddPart(20, 2, 102);
        f.AddPart(10, 3, 103);
        f.AddPart(30, 3, 104);
        f.Policy->Generations[0].ForceCountToCompact = 2;
        f.Policy->Generations[2].ForceCountToCompact = 2;
        f.Start();
        UNIT_ASSERT(f.Broker.RunPending(1));
        const ui64 hotId = f.Backend.OnlyStarted();
        UNIT_ASSERT_VALUES_EQUAL(f.Backend.Started.at(hotId)->Context->Inputs.size(), 2);

        // With the flag off this request starts as Regular. Epoch closure
        // adds gen2 and upgrades it to a maintenance TAC before reservation.
        f.Backend.Enabled = false;
        UNIT_ASSERT(f.Broker.RunPending(3));
        const ui64 coldId = f.Backend.StartedGeneration(3);
        const auto& cold = *f.Backend.Started.at(coldId);
        UNIT_ASSERT(cold.Mode == TCompactionParams::EMode::TierAware);
        UNIT_ASSERT(!cold.Tiering->ApplyTieringPolicy);
        UNIT_ASSERT_VALUES_EQUAL(cold.Context->Inputs.size(), 3);
        UNIT_ASSERT_VALUES_EQUAL(f.Backend.Started.size(), 2);
        UNIT_ASSERT(f.Backend.Rejected.empty());

        f.Backend.Enabled = true;
        f.Complete(hotId, {});
        f.Complete(coldId, {0, ColdTier});
    }

    Y_UNIT_TEST(AMaintenanceTacRunsBesideDisjointRegularAndTierAwareCompactions) {
        TStrategyFixture f;
        f.AddPart(80, 1, 100);
        f.AddPart(81, 1, 101);
        f.AddPart(20, 2, 102);
        f.AddPart(10, 3, 103);
        f.AddPart(30, 3, 104);
        f.AddPart(60, 5, 105);
        f.AddPart(61, 5, 106);
        for (ui32 generation : {1, 3, 5}) {
            f.Policy->Generations[generation - 1].ForceCountToCompact = 2;
        }
        f.Start();
        UNIT_ASSERT(f.Broker.RunPending(3));
        const ui64 coldId = f.Backend.OnlyStarted();
        UNIT_ASSERT(f.Backend.Started.at(coldId)->Mode == TCompactionParams::EMode::TierAware);
        UNIT_ASSERT(!f.Backend.Started.at(coldId)->Tiering->ApplyTieringPolicy);

        UNIT_ASSERT(f.Broker.RunPending(5));
        const ui64 archiveId = f.Backend.StartedGeneration(5);
        UNIT_ASSERT(f.Backend.Started.at(archiveId)->Mode == TCompactionParams::EMode::Regular);
        f.Backend.Enabled = true;
        UNIT_ASSERT(f.Broker.RunPending(1));
        const ui64 hotId = f.Backend.StartedGeneration(1);
        UNIT_ASSERT(f.Backend.Started.at(hotId)->Mode == TCompactionParams::EMode::TierAware);
        UNIT_ASSERT_VALUES_EQUAL(f.Backend.Started.size(), 3);
        UNIT_ASSERT(f.Backend.Rejected.empty());

        f.Complete(archiveId, {});
        f.Complete(coldId, {});
        f.Complete(hotId, {0});
    }

    Y_UNIT_TEST(DisjointGenerationsAndTierFinalsCanRunConcurrentTacs) {
        for (bool withFinalParts : {false, true}) {
            TStrategyFixture f;
            f.Backend.Enabled = true;
            const ui32 firstLevel = 4;
            const ui32 secondLevel = withFinalParts ? 5 : 3;
            const auto first = f.AddPart(10, withFinalParts ? f.Policy->GetFinalLevel(ColdTier) : firstLevel, 100);
            f.AddPart(11, firstLevel, 101);
            const auto second = f.AddPart(40, withFinalParts ? f.Policy->GetFinalLevel(ArchiveTier) : secondLevel, 102);
            f.AddPart(41, secondLevel, 103);
            const ui32 threshold = withFinalParts ? 1 : 2;
            f.Policy->Generations[firstLevel - 1].ForceCountToCompact = threshold;
            f.Policy->Generations[secondLevel - 1].ForceCountToCompact = threshold;
            f.Start();
            UNIT_ASSERT(f.Broker.RunPending(firstLevel));
            const ui64 firstId = f.Backend.OnlyStarted();
            UNIT_ASSERT(f.Broker.RunPending(secondLevel));
            const ui64 secondId = f.Backend.StartedGeneration(secondLevel);
            UNIT_ASSERT_VALUES_EQUAL(f.Backend.Started.size(), 2);
            UNIT_ASSERT(f.Backend.Rejected.empty());
            UNIT_ASSERT(f.Backend.Started.at(firstId)->Mode == TCompactionParams::EMode::TierAware);
            UNIT_ASSERT(f.Backend.Started.at(secondId)->Mode == TCompactionParams::EMode::TierAware);
            UNIT_ASSERT(Contains(f.Backend.Started.at(firstId)->Parts, first->Label));
            UNIT_ASSERT(Contains(f.Backend.Started.at(secondId)->Parts, second->Label));

            f.Complete(firstId, {});
            f.Complete(secondId, {f.Tier(secondLevel)});
        }
    }

    Y_UNIT_TEST(ConcurrentTacReservationsSurviveAlterAndAreReleasedOnStop) {
        for (bool reflectSchema : {false, true}) {
            TStrategyFixture f;
            f.Backend.Enabled = true;
            f.AddPart(40, 1, 100);
            f.AddPart(41, 1, 101);
            f.AddPart(10, 3, 102);
            f.AddPart(11, 3, 103);
            f.Policy->Generations[0].ForceCountToCompact = 2;
            f.Policy->Generations[2].ForceCountToCompact = 2;
            f.Start();
            UNIT_ASSERT(f.Broker.RunPending(1));
            const ui64 originalId = f.Backend.OnlyStarted();
            UNIT_ASSERT(f.Broker.RunPending(3));
            const ui64 originalColdId = f.Backend.StartedGeneration(3);
            UNIT_ASSERT_VALUES_EQUAL(f.Backend.Started.size(), 2);

            if (reflectSchema) {
                auto policy = MakeIntrusive<NLocalDb::TCompactionPolicy>(*f.Policy);
                policy->Generations.back().ForceCountToCompact += 1;
                f.Table.CompactionPolicy = policy;
                f.Strategy->ReflectSchema();
                UNIT_ASSERT(f.Backend.Cancelled.empty());
                UNIT_ASSERT_VALUES_EQUAL(f.Backend.StartedGeneration(1), originalId);
                UNIT_ASSERT_VALUES_EQUAL(f.Backend.StartedGeneration(3), originalColdId);
                f.Complete(originalColdId, {ColdTier});
                f.Complete(originalId, {0});
                continue;
            }
            const auto state = f.Strategy->SnapshotState();
            f.Strategy->Stop();
            f.Strategy->Start(state);
            UNIT_ASSERT(f.Backend.Cancelled.contains(originalId));
            UNIT_ASSERT(f.Backend.Cancelled.contains(originalColdId));
            UNIT_ASSERT(f.Backend.Started.empty());
            UNIT_ASSERT(f.Broker.RunPending(1));
            const ui64 hotId = f.Backend.OnlyStarted();
            UNIT_ASSERT(f.Broker.RunPending(3));
            const ui64 coldId = f.Backend.StartedGeneration(3);
            f.Strategy->CompactionCancelled(originalId, *f.Backend.Cancelled.at(originalId));
            f.Strategy->CompactionCancelled(originalColdId, *f.Backend.Cancelled.at(originalColdId));
            UNIT_ASSERT_VALUES_EQUAL(f.Backend.Started.size(), 2);
            UNIT_ASSERT_VALUES_EQUAL(f.Backend.StartedGeneration(1), hotId);
            UNIT_ASSERT_VALUES_EQUAL(f.Backend.StartedGeneration(3), coldId);
            f.Complete(coldId, {ColdTier});
            f.Complete(hotId, {0});
        }
    }

    Y_UNIT_TEST(BorrowedFinalPartsWithTheSameEpochCountTowardsPostSplitCompaction) {
        TStrategyFixture f;
        constexpr ui32 lastHotGeneration = 2;
        f.AddPart(20, 1);
        const auto first = f.AddColdPart(10, 255, /* tabletId */ 124);
        const auto second = f.AddColdPart(10, 255, /* tabletId */ 124);
        f.Start();
        UNIT_ASSERT(f.Broker.RunPending(lastHotGeneration));
        const auto id = f.Backend.OnlyStarted();
        const auto& params = *f.Backend.Started.at(id);
        UNIT_ASSERT(Contains(params.ColdParts, first->Label));
        UNIT_ASSERT(Contains(params.ColdParts, second->Label));
        const auto changes = f.Complete(id, {0, 0});
        UNIT_ASSERT_VALUES_EQUAL(changes.NewPartLevels.size(), 2);
        for (const auto& [label, level] : changes.NewPartLevels) {
            UNIT_ASSERT_VALUES_EQUAL(label.TabletID(), f.Backend.OwnerTabletId());
            UNIT_ASSERT_VALUES_EQUAL(level, 255u);
        }
        UNIT_ASSERT(!f.Broker.HasPending());
    }

    Y_UNIT_TEST(MergedBatchSchedulesFinalCompactionOnce) {
        TStrategyFixture f;
        const ui32 finalLevel = f.Policy->GetFinalLevel(0);
        const ui32 lastHotGeneration = 2;
        const auto recent = f.AddPart(40, lastHotGeneration);
        TVector<TPartView> merged{f.AddPart(20, finalLevel)};
        f.Start();
        UNIT_ASSERT(!f.Broker.HasPending());

        // The batch also carries the existing label, as when extra slices of a bundle arrive.
        merged.push_back(f.AddPart(10, finalLevel));
        merged.push_back(f.AddPart(30, finalLevel));
        const auto unloaded = f.AddColdPart(15, finalLevel);
        f.Strategy->PartsMerged(merged, f.ColdParts, finalLevel);

        // Multiple final parts plus recent writes qualify for post-split compaction.
        UNIT_ASSERT_VALUES_EQUAL(f.Broker.CancelledPendingTasks, 0u);
        const auto state = f.Strategy->SnapshotState();
        UNIT_ASSERT_VALUES_EQUAL(state.PartLevels.size(), f.Parts.size() + 1);
        UNIT_ASSERT_VALUES_EQUAL(state.PartLevels.at(recent->Label), lastHotGeneration);
        ui64 backingSize = recent->BackingSize();
        for (const auto& part : merged) {
            backingSize += part->BackingSize();
            UNIT_ASSERT_VALUES_EQUAL(state.PartLevels.at(part->Label), finalLevel);
        }
        UNIT_ASSERT_VALUES_EQUAL(state.PartLevels.at(unloaded->Label), finalLevel);
        UNIT_ASSERT_VALUES_EQUAL(f.Strategy->GetBackingSize(), backingSize);
        UNIT_ASSERT_VALUES_EQUAL(f.Strategy->GetBackingSize(f.Backend.OwnerTabletId()), backingSize);

        UNIT_ASSERT(f.Broker.RunPending(lastHotGeneration));
        const ui64 id = f.Backend.OnlyStarted();
        const auto& params = *f.Backend.Started.at(id);
        UNIT_ASSERT_VALUES_EQUAL(params.Parts.size(), f.Parts.size());
        for (const auto& part : f.Parts) {
            UNIT_ASSERT(Contains(params.Parts, part->Label));
        }
        UNIT_ASSERT_VALUES_EQUAL(params.ColdParts.size(), 1u);
        UNIT_ASSERT_VALUES_EQUAL(params.ColdParts.front()->Label, unloaded->Label);
        f.Complete(id, {});
    }

    Y_UNIT_TEST(MergingAPartCancelsConcurrentTacsAndRetriesIncludeItInTheUnderlay) {
        for (bool unloaded : {false, true}) {
            TStrategyFixture f;
            f.Backend.Enabled = true;
            f.AddPart(40, 1, 100);
            f.AddPart(41, 1, 101);
            f.AddPart(10, 3, 102);
            f.AddPart(11, 3, 103);
            f.Policy->Generations[0].ForceCountToCompact = 2;
            f.Policy->Generations[2].ForceCountToCompact = 2;
            f.Start();
            UNIT_ASSERT(f.Broker.RunPending(1));
            const ui64 originalHotId = f.Backend.OnlyStarted();
            UNIT_ASSERT(f.Broker.RunPending(3));
            const ui64 originalColdId = f.Backend.StartedGeneration(3);
            UNIT_ASSERT_VALUES_EQUAL(f.Backend.Started.size(), 2);

            // Retry both scans so their underlay includes the newly merged part.
            const auto mergedLabel = [&] {
                if (unloaded) {
                    const auto merged = f.AddColdPart(5, 255);
                    f.Strategy->PartsMerged({}, {merged}, 255);
                    return merged->Label;
                }
                const auto merged = f.AddPart(5, 255, 999);
                f.Strategy->PartsMerged({merged}, {}, 255);
                return merged->Label;
            }();
            UNIT_ASSERT(f.Backend.Cancelled.contains(originalHotId));
            UNIT_ASSERT(f.Backend.Cancelled.contains(originalColdId));
            UNIT_ASSERT(f.Backend.Started.empty());

            UNIT_ASSERT(f.Broker.RunPending(1));
            const ui64 hotId = f.Backend.OnlyStarted();
            UNIT_ASSERT(f.Broker.RunPending(3));
            const ui64 coldId = f.Backend.StartedGeneration(3);
            UNIT_ASSERT(hotId != originalHotId);
            UNIT_ASSERT(coldId != originalColdId);
            for (ui64 id : {hotId, coldId}) {
                const auto& params = *f.Backend.Started.at(id);
                UNIT_ASSERT(params.Mode == TCompactionParams::EMode::TierAware);
                const auto& remaining = params.Context->Remaining;
                UNIT_ASSERT(std::any_of(remaining.begin(), remaining.end(), [&](const auto& part) {
                    return part.Label() == mergedLabel;
                }));
            }

            f.Complete(coldId, {ColdTier});
            UNIT_ASSERT_VALUES_EQUAL(f.Backend.OnlyStarted(), hotId);
            f.Complete(hotId, {0});
            UNIT_ASSERT(f.Backend.Started.empty());
            UNIT_ASSERT_VALUES_EQUAL(f.State.PartLevels.at(mergedLabel), 255);
        }
    }

    Y_UNIT_TEST(ALateCancellationDoesNotReleaseTheReplacementOrAnotherGeneration) {
        for (bool enabled : {false, true}) {
            TStrategyFixture f;
            f.Backend.Enabled = enabled;
            f.AddPart(40, 1, 100);
            f.AddPart(41, 1, 101);
            f.AddPart(10, 3, 100);
            f.AddPart(11, 3, 101);
            f.Policy->Generations[0].ForceCountToCompact = 2;
            f.Policy->Generations[2].ForceCountToCompact = 2;
            f.Start();
            UNIT_ASSERT(f.Broker.RunPending(1));
            const ui64 originalId = f.Backend.StartedGeneration(1);
            UNIT_ASSERT(f.Broker.RunPending(3));
            const ui64 coldId = f.Backend.StartedGeneration(3);
            f.Cancel(originalId);

            UNIT_ASSERT_VALUES_EQUAL(f.Backend.OnlyStarted(), coldId);
            UNIT_ASSERT(f.Broker.RunPending(1));
            const ui64 retryId = f.Backend.StartedGeneration(1);
            UNIT_ASSERT(retryId != originalId);
            f.Strategy->CompactionCancelled(originalId, *f.Backend.Cancelled.at(originalId));
            UNIT_ASSERT_VALUES_EQUAL(f.Backend.Started.size(), 2);
            UNIT_ASSERT_VALUES_EQUAL(f.Backend.StartedGeneration(1), retryId);
            UNIT_ASSERT_VALUES_EQUAL(f.Backend.StartedGeneration(3), coldId);
            f.Complete(coldId, {ColdTier});
            f.Complete(retryId, {0});
        }
    }

    Y_UNIT_TEST(ALateFinalCancellationKeepsOtherTierFinalReservations) {
        for (bool enabled : {false, true}) {
            TStrategyFixture f;
            f.Backend.Enabled = enabled;
            const ui32 coldLevel = f.Policy->GetFinalLevel(ColdTier);
            const ui32 archiveLevel = f.Policy->GetFinalLevel(ArchiveTier);
            f.AddPart(40, coldLevel, 100);
            const ui32 coldGeneration = 4;
            f.AddPart(41, coldGeneration, 101);
            f.AddPart(10, archiveLevel, 100);
            const ui32 archiveGeneration = 5;
            f.AddPart(11, archiveGeneration, 101);
            f.Policy->Generations[coldGeneration - 1].ForceCountToCompact = 1;
            f.Policy->Generations[archiveGeneration - 1].ForceCountToCompact = 1;
            f.Start();
            UNIT_ASSERT(f.Broker.RunPending(coldGeneration));
            const ui64 originalId = f.Backend.StartedGeneration(coldGeneration);
            UNIT_ASSERT(f.Broker.RunPending(archiveGeneration));
            const ui64 archiveId = f.Backend.StartedGeneration(archiveGeneration);
            f.Cancel(originalId);

            UNIT_ASSERT_VALUES_EQUAL(f.Backend.OnlyStarted(), archiveId);
            UNIT_ASSERT(f.Broker.RunPending(coldGeneration));
            const ui64 retryId = f.Backend.StartedGeneration(coldGeneration);
            UNIT_ASSERT(retryId != originalId);
            f.Strategy->CompactionCancelled(originalId, *f.Backend.Cancelled.at(originalId));
            UNIT_ASSERT_VALUES_EQUAL(f.Backend.Started.size(), 2);
            UNIT_ASSERT_VALUES_EQUAL(f.Backend.StartedGeneration(coldGeneration), retryId);
            UNIT_ASSERT_VALUES_EQUAL(f.Backend.StartedGeneration(archiveGeneration), archiveId);
            const auto archive = f.Complete(archiveId, {ArchiveTier});
            UNIT_ASSERT_VALUES_EQUAL(archive.NewPartLevels.size(), 1);
            UNIT_ASSERT_VALUES_EQUAL(archive.NewPartLevels.begin()->second, archiveLevel);
            const auto cold = f.Complete(retryId, {ColdTier});
            UNIT_ASSERT_VALUES_EQUAL(cold.NewPartLevels.size(), 1);
            UNIT_ASSERT_VALUES_EQUAL(cold.NewPartLevels.begin()->second, coldLevel);
            UNIT_ASSERT(f.Backend.Started.empty());
            UNIT_ASSERT(!f.Broker.HasPending());
        }
    }

    Y_UNIT_TEST(BusyExtraInputsCancelOnlyTheRequestingGenerationUntilOccupancyChanges) {
        TStrategyFixture f;
        f.AddPart(40, 1);
        f.AddPart(41, 1, 2);
        f.AddPart(10, 3, 3);
        f.AddPart(50, 3, 4);
        f.Policy->Generations[0].ForceCountToCompact = 2;
        f.Policy->Generations[2].ForceCountToCompact = 2;
        f.Start();

        UNIT_ASSERT(f.Broker.RunPending(1));
        const ui64 hotId = f.Backend.StartedGeneration(1);
        UNIT_ASSERT(f.Broker.RunPending(3));
        UNIT_ASSERT_VALUES_EQUAL(f.Backend.OnlyStarted(), hotId);
        UNIT_ASSERT_VALUES_EQUAL(f.Backend.Rejected.size(), 1);
        UNIT_ASSERT_VALUES_EQUAL(f.Backend.Rejected.back(), 3);
        UNIT_ASSERT(!f.Broker.RunPending(3));
        f.Strategy->UpdateCompactions();
        UNIT_ASSERT(!f.Broker.RunPending(3));
        UNIT_ASSERT(f.Backend.Cancelled.empty());

        f.Complete(hotId, {});
        UNIT_ASSERT(f.Broker.RunPending(3));
        const ui64 coldId = f.Backend.StartedGeneration(3);
        UNIT_ASSERT_VALUES_EQUAL(f.Backend.Started.at(coldId)->Context->Inputs.size(), 2);
        UNIT_ASSERT(f.Backend.Started.at(coldId)->Mode == TCompactionParams::EMode::Regular);
        f.Complete(coldId, {ColdTier});
    }

    Y_UNIT_TEST(ReservedEpochsDoNotTriggerRepeatedCompactionOfAFreeColdSingleton) {
        TStrategyFixture f;
        f.AddPart(20, 1);
        f.AddPart(30, 1, 2);
        const auto free = f.AddPart(10, 4, 3);
        const auto reserved = f.AddPart(25, 4, 4);
        f.AddPart(60, 5, 5);
        f.AddPart(61, 5, 6);
        f.Policy->Generations[0].ForceCountToCompact = 2;
        f.Policy->Generations[3].ForceCountToCompact = 2;
        f.Policy->Generations[4].ForceCountToCompact = 2;
        f.Start();
        UNIT_ASSERT(f.Broker.RunPending(1));
        const ui64 hotId = f.Backend.StartedGeneration(1);
        UNIT_ASSERT(Contains(f.Backend.Started.at(hotId)->Parts, reserved->Label));

        // This task was queued before gen1 reserved one of its two epochs.
        // Only epoch10 remains free, below the compaction thresholds.
        UNIT_ASSERT(f.Broker.RunPending(4));
        UNIT_ASSERT_VALUES_EQUAL(f.Backend.OnlyStarted(), hotId);
        UNIT_ASSERT(f.Backend.Rejected.empty());
        UNIT_ASSERT(f.Broker.RunPending(5));
        const ui64 archiveId = f.Backend.StartedGeneration(5);
        f.Complete(archiveId, {});

        // Rechecking generations after unrelated work must not enqueue that
        // same singleton again while the other epoch is still reserved.
        UNIT_ASSERT(!f.Broker.RunPending(4));
        UNIT_ASSERT_VALUES_EQUAL(f.Backend.OnlyStarted(), hotId);
        UNIT_ASSERT(f.State.PartLevels.contains(free->Label));
        f.Complete(hotId, {});
        UNIT_ASSERT(f.State.PartLevels.contains(free->Label));
        UNIT_ASSERT(!f.Broker.RunPending(4));
    }

    Y_UNIT_TEST(ReservedEpochCanPutAPendingCompactionBelowItsBackgroundThreshold) {
        TStrategyFixture f;
        f.Backend.Enabled = true;
        f.AddPart(20, 1);
        f.AddPart(30, 1);
        const auto first = f.AddPart(10, 4);
        const auto second = f.AddPart(15, 4);
        const auto shared = f.AddPart(25, 4);
        f.Policy->Generations[0].ForceCountToCompact = 2;
        auto& coldPolicy = f.Policy->Generations[3];
        coldPolicy.ForceCountToCompact = 3;
        coldPolicy.BackgroundCompactionPolicy.Threshold = 80;
        f.Start();

        UNIT_ASSERT(f.Broker.RunPending(1));
        const ui64 hotId = f.Backend.OnlyStarted();
        UNIT_ASSERT(Contains(f.Backend.Started.at(hotId)->Parts, shared->Label));
        // Gen4 reached its threshold when queued, but only two of three epochs are free now.
        UNIT_ASSERT(f.Broker.RunPending(4));
        UNIT_ASSERT_VALUES_EQUAL(f.Backend.OnlyStarted(), hotId);
        UNIT_ASSERT(f.Backend.Rejected.empty());
        UNIT_ASSERT(!f.Broker.RunPending(4));

        f.Cancel(hotId);
        UNIT_ASSERT(f.Broker.RunPending(4));
        const ui64 coldId = f.Backend.OnlyStarted();
        const auto& parts = f.Backend.Started.at(coldId)->Parts;
        UNIT_ASSERT(Contains(parts, first->Label));
        UNIT_ASSERT(Contains(parts, second->Label));
        UNIT_ASSERT(Contains(parts, shared->Label));
        f.Complete(coldId, {ColdTier});
    }

    Y_UNIT_TEST(AFullFlushWithAnOverlappingMemoryEpochRetriesBeforeTheDiskPhase) {
        TStrategyFixture f;
        f.AddPart(20, 1);
        f.AddPart(30, 1, 2);
        f.Policy->Generations[0].ForceCountToCompact = 2;
        f.Backend.MemoryEpoch = TEpoch::FromIndex(25);
        f.Start();
        const ui64 diskId = f.RunPending();
        constexpr ui64 forcedId = 777;
        UNIT_ASSERT_VALUES_EQUAL(f.Strategy->BeginMemCompaction(0,
            {0, TEpoch::Max()}, forcedId), 0);
        UNIT_ASSERT_VALUES_EQUAL(f.Backend.OnlyStarted(), diskId);
        UNIT_ASSERT(f.Backend.Cancelled.empty());
        UNIT_ASSERT_VALUES_EQUAL(f.Strategy->GetLastFinishedForcedCompactionId(), 0);
        UNIT_ASSERT_VALUES_EQUAL(f.Backend.MemoryRetryRequests, 0);
        f.Strategy->UpdateCompactions();
        UNIT_ASSERT_VALUES_EQUAL(f.Backend.MemoryRetryRequests, 0);

        f.Complete(diskId, {});
        UNIT_ASSERT_VALUES_EQUAL(f.Strategy->GetLastFinishedForcedCompactionId(), 0);
        UNIT_ASSERT(f.Backend.MemoryRetryRequests > 0);
        const ui64 memoryId = f.Strategy->BeginMemCompaction(0,
            {0, TEpoch::Max()}, forcedId);
        UNIT_ASSERT(memoryId != 0);
        UNIT_ASSERT(f.Backend.Started.at(memoryId)->Mode == TCompactionParams::EMode::Regular);
        const ui32 retryRequests = f.Backend.MemoryRetryRequests;
        f.Complete(memoryId, {0});
        UNIT_ASSERT_VALUES_EQUAL(f.Strategy->GetLastFinishedForcedCompactionId(), 0);
        f.Complete(f.RunPending(), {0});
        UNIT_ASSERT_VALUES_EQUAL(f.Strategy->GetLastFinishedForcedCompactionId(), forcedId);
        UNIT_ASSERT_VALUES_EQUAL(f.Backend.MemoryRetryRequests, retryRequests);
        f.Strategy->UpdateCompactions();
        UNIT_ASSERT_VALUES_EQUAL(f.Backend.MemoryRetryRequests, retryRequests);
    }

    Y_UNIT_TEST(FullCompactionFinishesAfterFlushWhenThereAreNoDiskParts) {
        TStrategyFixture f;
        f.Start();
        constexpr ui64 forcedId = 777;
        const ui64 flush = f.Strategy->BeginMemCompaction(0, {0, TEpoch::Max()}, forcedId);
        f.Complete(flush, {});
        UNIT_ASSERT_VALUES_EQUAL(f.Strategy->GetLastFinishedForcedCompactionId(), forcedId);
        UNIT_ASSERT(!f.Broker.HasPending());
    }

    Y_UNIT_TEST(FullCompactionWithEmptyMemoryCompactsAllDiskTiers) {
        for (bool enabled : {false, true}) {
            TStrategyFixture f;
            f.Backend.Enabled = enabled;
            f.AddPart(30, 1);
            f.AddPart(20, 3, 2);
            f.AddPart(10, 5, 3);
            f.Start();
            UNIT_ASSERT(!f.Broker.HasPending());
            constexpr ui64 forcedId = 777;
            const ui64 flush = f.Strategy->BeginMemCompaction(0, {0, TEpoch::Max()}, forcedId);
            UNIT_ASSERT(f.Backend.Started.at(flush)->Context->Inputs.empty());
            f.Complete(flush, {});
            UNIT_ASSERT_VALUES_EQUAL(f.Strategy->GetLastFinishedForcedCompactionId(), 0);
            const ui64 id = f.RunPending();
            const auto& params = *f.Backend.Started.at(id);
            UNIT_ASSERT(params.Mode == TCompactionParams::EMode::TierAware);
            UNIT_ASSERT_VALUES_EQUAL(params.Tiering->ApplyTieringPolicy, enabled);
            UNIT_ASSERT(params.Edge.Head == TEpoch::Zero());
            UNIT_ASSERT_VALUES_EQUAL(params.Context->Inputs.size(), 3);
            f.Complete(id, {0, ColdTier, ArchiveTier});

            UNIT_ASSERT_VALUES_EQUAL(f.Strategy->GetLastFinishedForcedCompactionId(), forcedId);
            UNIT_ASSERT(f.Strategy->AllowForcedCompaction());
            UNIT_ASSERT(f.Backend.Started.empty());
        }
    }

    Y_UNIT_TEST(FullCompactionAcknowledgesOnlyTheFlushIncludedInItsDiskPhase) {
        for (bool finishNewFlushFirst : {false, true}) {
            TStrategyFixture f;
            f.Backend.Enabled = true;
            f.Backend.MemoryEpoch = TEpoch::FromIndex(10);
            f.Start();

            constexpr ui64 firstId = 777;
            const ui64 firstFlush = f.Strategy->BeginMemCompaction(0, {0, TEpoch::Max()}, firstId);
            f.Complete(firstFlush, {0});
            const ui64 firstDisk = f.RunPending();
            UNIT_ASSERT_VALUES_EQUAL(f.Backend.Started.at(firstDisk)->Parts.size(), 1);

            constexpr ui64 secondId = firstId + 1;
            f.Backend.MemoryEpoch = TEpoch::FromIndex(20);
            const ui64 secondFlush = f.Strategy->BeginMemCompaction(0, {0, TEpoch::Max()}, secondId);
            UNIT_ASSERT(secondFlush != 0);
            UNIT_ASSERT(f.Backend.Started.at(secondFlush)->Context->Inputs.empty());

            if (finishNewFlushFirst) {
                f.Complete(secondFlush, {0});
                UNIT_ASSERT_VALUES_EQUAL(f.Strategy->GetLastFinishedForcedCompactionId(), 0);
            }
            f.Complete(firstDisk, {ColdTier});
            UNIT_ASSERT_VALUES_EQUAL(f.Strategy->GetLastFinishedForcedCompactionId(), firstId);
            if (!finishNewFlushFirst) {
                f.Complete(secondFlush, {0});
            }

            const ui64 secondDisk = f.RunPending();
            const auto& inputs = f.Backend.Started.at(secondDisk)->Parts;
            UNIT_ASSERT_VALUES_EQUAL(inputs.size(), 2);
            for (const auto& part : f.Parts) {
                UNIT_ASSERT(Contains(inputs, part->Label));
            }
            f.Complete(secondDisk, {0, ColdTier});
            UNIT_ASSERT_VALUES_EQUAL(f.Strategy->GetLastFinishedForcedCompactionId(), secondId);
        }
    }

    Y_UNIT_TEST(IdleTicksDoNotCompactPartsBelowThreshold) {
        for (bool enabled : {false, true}) {
            TStrategyFixture f;
            f.Backend.Enabled = enabled;
            f.AddPart(30, 3);
            f.AddColdPart(40, 1);
            f.AddColdPart(10, f.Policy->GetFinalLevel(0));
            f.AddPart(20, f.Policy->GetFinalLevel(ArchiveTier));
            f.AddPart(25, f.Policy->GetFinalLevel(ArchiveTier));
            f.Start();
            UNIT_ASSERT(!f.Broker.HasPending());

            for (ui32 minute = 1; minute <= 5; ++minute) {
                f.Time.Move(f.Now + TDuration::Minutes(minute));
                f.Strategy->UpdateCompactions();
                UNIT_ASSERT(!f.Broker.HasPending());
                UNIT_ASSERT(f.Backend.Started.empty());
            }
        }
    }

    Y_UNIT_TEST(ReachingTheGenerationThresholdSchedulesCoolingWithoutATick) {
        TStrategyFixture f;
        f.Backend.Enabled = true;
        const auto part = f.AddPart(10, 3);
        f.Start();
        UNIT_ASSERT(!f.Broker.HasPending());

        auto policy = MakeIntrusive<NLocalDb::TCompactionPolicy>(*f.Policy);
        policy->Generations[2].ForceCountToCompact = 1;
        f.Table.CompactionPolicy = policy;
        f.Strategy->ReflectSchema();
        UNIT_ASSERT(f.Broker.RunPending(3));
        const auto id = f.Backend.OnlyStarted();
        const auto& params = *f.Backend.Started.at(id);
        UNIT_ASSERT(params.Mode == TCompactionParams::EMode::TierAware);
        UNIT_ASSERT(params.Tiering->ApplyTieringPolicy);
        UNIT_ASSERT(Contains(params.Parts, part->Label));
        f.Complete(id, {ArchiveTier});
        UNIT_ASSERT(!f.Broker.HasPending());
    }

    Y_UNIT_TEST(CancellationResubmitsNecessaryCompaction) {
        TStrategyFixture f;
        f.AddPart(10, 3);
        f.AddPart(20, 3, 2);
        f.Policy->Generations[2].ForceCountToCompact = 2;
        f.Start();
        const auto id = f.RunPending();
        UNIT_ASSERT(f.Backend.CancelCompaction(id));
        const auto& cancelled = *f.Backend.Cancelled.at(id);
        f.Broker.FinishTask(cancelled.TaskId, EResourceStatus::Cancelled);
        f.Strategy->CompactionCancelled(id, cancelled);

        UNIT_ASSERT(f.Backend.Started.empty());
        const auto retryId = f.RunPending();
        UNIT_ASSERT(retryId != id);
        UNIT_ASSERT_VALUES_EQUAL(f.Backend.Started.at(retryId)->Context->Inputs.size(), 2);
    }

}

}
