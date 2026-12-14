#include "vdisk_histograms.h"
#include "vdisk_mongroups.h"

#include <ydb/core/base/appdata.h>
#include <ydb/core/base/feature_flags.h>
#include <ydb/core/protos/feature_flags.pb.h>
#include <ydb/library/actors/core/actorsystem.h>
#include <ydb/library/actors/core/executor_thread.h>
#include <ydb/library/actors/core/mailbox.h>
#include <ydb/library/testlib/helpers.h>

#include <library/cpp/monlib/dynamic_counters/encode.h>
#include <library/cpp/testing/unittest/registar.h>

#include <util/stream/str.h>
#include <util/string/split.h>

namespace NKikimr::NMonGroup {
namespace {

    // Exercise the same feature-flag lookup as production actor constructors.
    struct TMonitoringContext {
        TAppData Data{0, 0, 0, 0, {}, nullptr, nullptr, nullptr, nullptr};
        THolder<NActors::TActorSystem> System;
        NActors::TMailbox Mailbox;
        THolder<NActors::TExecutorThread> Thread;
        THolder<NActors::TActorContext> Context;
        NActors::TActivationContext* Previous = NActors::TlsActivationContext;

        explicit TMonitoringContext(bool extended) {
            Data.FeatureFlags.SetExtendedVDiskCounters(extended);
            THolder<NActors::TActorSystemSetup> setup(new NActors::TActorSystemSetup);
            System.Reset(new NActors::TActorSystem(setup, &Data));
            Thread.Reset(new NActors::TExecutorThread(0, System.Get(), nullptr, "monitoring-test"));
            Context.Reset(new NActors::TActorContext(Mailbox, *Thread, GetCycleCountFast(), TActorId()));
            NActors::TlsActivationContext = Context.Get();
        }

        ~TMonitoringContext() {
            NActors::TlsActivationContext = Previous;
        }
    };

    TCounterGroups MakeCounterGroups() {
        return {MakeIntrusive<NMonitoring::TDynamicCounters>(), MakeIntrusive<NMonitoring::TDynamicCounters>()};
    }

    NMonitoring::TCountableBase::EVisibility ExtendedVisibility(bool extended) {
        using EVisibility = NMonitoring::TCountableBase::EVisibility;
        return extended ? EVisibility::Public : EVisibility::Private;
    }

    TString Export(const TIntrusivePtr<NMonitoring::TDynamicCounters>& counters) {
        TStringStream out;
        auto encoder = NMonitoring::CreateEncoder(&out, NMonitoring::EFormat::PROMETHEUS);
        counters->Accept({}, {}, *encoder);
        return out.Str();
    }

    size_t CountSeries(const TIntrusivePtr<NMonitoring::TDynamicCounters>& counters) {
        size_t count = 0;
        const TString exported = Export(counters);
        for (TStringBuf line : StringSplitter(exported).Split('\n').SkipEmpty()) {
            count += !line.StartsWith('#');
        }
        return count;
    }

} // namespace

    Y_UNIT_TEST_SUITE(TVDiskMonitoring) {
        Y_UNIT_TEST(ExtendedCountersRemainEnabledByDefault) {
            NKikimrConfig::TFeatureFlags flags;
            UNIT_ASSERT(flags.GetExtendedVDiskCounters());
        }

        Y_UNIT_TEST_TWIN(SortedLevelAggregatesResetAfterCompaction, Extended) {
            TMonitoringContext context(Extended);
            const auto counters = MakeCounterGroups();
            TLsmAllLevelsStat stat(counters);
            std::array<TLsmLevelStats, TLsmAllLevelsStat::MaxCounterLevels> levels;
            levels[0] = {1, 2, 3, 4, 5, 6};
            levels[1] = {10, 20, 30, 40, 50, 60};
            levels[23] = {100, 200, 300, 400, 500, 600};
            stat.Update(levels, {110, 220, 330, 440, 550, 660});

            UNIT_ASSERT_VALUES_EQUAL(stat.Levels[0]->SstNum(), 1);
            UNIT_ASSERT_VALUES_EQUAL(stat.SortedLevels.SstNum(), 110);
            UNIT_ASSERT_VALUES_EQUAL(stat.SortedLevels.NumItems(), 220);
            UNIT_ASSERT_VALUES_EQUAL(stat.SortedLevels.NumItemsInplaced(), 330);
            UNIT_ASSERT_VALUES_EQUAL(stat.SortedLevels.NumItemsHuge(), 440);
            UNIT_ASSERT_VALUES_EQUAL(stat.SortedLevels.DataInplaced(), 550);
            UNIT_ASSERT_VALUES_EQUAL(stat.SortedLevels.DataHuge(), 660);
            UNIT_ASSERT(!stat.SortedLevels.GetGroup()->FindCounter("NumItems"));
            UNIT_ASSERT_VALUES_EQUAL(stat.SortedLevels.GetGroup()->FindCounter("SortedNumItems")->Val(), 220);
            auto regularLevels = counters.Regular->FindSubgroup("subsystem", "levels");
            auto extendedLevels = counters.Extended->FindSubgroup("subsystem", "levels");
            UNIT_ASSERT(regularLevels->FindSubgroup("level", "0"));
            UNIT_ASSERT(!regularLevels->FindSubgroup("level", "1"));
            UNIT_ASSERT(!extendedLevels->FindSubgroup("level", "0"));
            UNIT_ASSERT(!extendedLevels->FindSubgroup("level", "sorted"));
            auto level = extendedLevels->FindSubgroup("level", "23");
            UNIT_ASSERT_VALUES_EQUAL(level->FindCounter("NumItems")->Val(), 200);
            UNIT_ASSERT(level->FindCounter("NumItems")->Visibility() == ExtendedVisibility(Extended));
            UNIT_ASSERT_VALUES_EQUAL(CountSeries(counters.Regular), 6 + 6);
            UNIT_ASSERT_VALUES_EQUAL(CountSeries(counters.Extended), Extended ? 23 * 6 : 0);

            levels[1] = {};
            levels[23] = {};
            stat.Update(levels, {});
            UNIT_ASSERT_VALUES_EQUAL(stat.SortedLevels.SstNum(), 0);
            UNIT_ASSERT_VALUES_EQUAL(stat.SortedLevels.DataHuge(), 0);
            UNIT_ASSERT_VALUES_EQUAL(stat.Levels[23]->NumItems(), 0);
            UNIT_ASSERT_VALUES_EQUAL(stat.Levels[0]->DataInplaced(), 5);
        }

        Y_UNIT_TEST_TWIN(StatusTotalsMatchHandleClassBreakdown, Extended) {
            TMonitoringContext context(Extended);
            const auto counters = MakeCounterGroups();
            TResponseStatusGroup mon(counters);
            for (auto status : {NKikimrProto::ERROR, NKikimrProto::RACE, NKikimrProto::BLOCKED,
                    NKikimrProto::OUT_OF_SPACE, NKikimrProto::DEADLINE, NKikimrProto::NOTREADY,
                    NKikimrProto::VDISK_ERROR_STATE, NKikimrProto::OK}) {
                mon.Count(status, NKikimrBlobStorage::FastRead);
                mon.Count(status, NKikimrBlobStorage::TabletLog);
                mon.Count(status);
                auto& group = mon.GetStatusGroup(status);
                UNIT_ASSERT_VALUES_EQUAL(group.TotalResponses(), 3);
                UNIT_ASSERT_VALUES_EQUAL(group.GetFast(), 1);
                UNIT_ASSERT_VALUES_EQUAL(group.PutTabletLog(), 1);
                UNIT_ASSERT_VALUES_EQUAL(group.Undefined(), 1);
                // Looking up a detailed counter must not count another response.
                UNIT_ASSERT_VALUES_EQUAL(mon.GetCounter(status).Val(), 1);
                UNIT_ASSERT_VALUES_EQUAL(group.TotalResponses(), 3);
            }
            auto regularError = counters.Regular->FindSubgroup("subsystem", "statuses")->FindSubgroup("status", "ERROR");
            auto extendedError = counters.Extended->FindSubgroup("subsystem", "statuses")->FindSubgroup("status", "ERROR");
            UNIT_ASSERT_VALUES_EQUAL(regularError->FindCounter("TotalResponses")->Val(), 1 + 1 + 1);
            UNIT_ASSERT(!regularError->FindCounter("GetFast"));
            UNIT_ASSERT(!extendedError->FindCounter("TotalResponses"));
            UNIT_ASSERT_VALUES_EQUAL(extendedError->FindCounter("GetFast")->Val(), 1);
            UNIT_ASSERT(extendedError->FindCounter("GetFast")->Visibility() == ExtendedVisibility(Extended));
            UNIT_ASSERT_VALUES_EQUAL(CountSeries(counters.Regular), 8);
            UNIT_ASSERT_VALUES_EQUAL(CountSeries(counters.Extended), Extended ? 8 * 8 : 0);
        }

        Y_UNIT_TEST_TWIN(DeepScrubbingRegistersOnlyUsedErasureOnFirstCheck, Extended) {
            TMonitoringContext context(Extended);
            for (auto erasure : {TErasureType::ErasureNone, TErasureType::Erasure4Plus2Block,
                    TErasureType::ErasureMirror3of4, TErasureType::ErasureMirror3dc}) {
                const auto counters = MakeCounterGroups();
                TDeepScrubbingSubgroups mon(counters, erasure);
                for (const auto& root : {counters.Regular, counters.Extended}) {
                    UNIT_ASSERT(!root->FindSubgroup("subsystem", "deepScrubbing"));
                    UNIT_ASSERT_VALUES_EQUAL(CountSeries(root), 0);
                }
                auto& small = mon.GetCounters(false);
                small.BlobsChecked() += 2;
                ++small.CheckIntegritySuccesses();
                ++small.CheckIntegrityErrors();
                auto& huge = mon.GetCounters(true);
                ++huge.BlobsChecked();
                ++huge.CheckIntegritySuccesses();
                UNIT_ASSERT(&mon.GetCounters(false) == &small);
                UNIT_ASSERT_VALUES_EQUAL(small.BlobsChecked(),
                    small.CheckIntegritySuccesses() + small.CheckIntegrityErrors());
                UNIT_ASSERT_VALUES_EQUAL(CountSeries(counters.Regular), 6 + 6);
                UNIT_ASSERT_VALUES_EQUAL(CountSeries(counters.Extended), Extended ? 1 + 1 : 0);

                for (const auto& root : {counters.Regular, counters.Extended}) {
                    auto group = root->FindSubgroup("subsystem", "deepScrubbing");
                    for (const auto* blobSize : {"huge", "small"}) {
                        auto sizes = group->FindSubgroup("blobSize", blobSize);
                        size_t erasures = 0;
                        sizes->EnumerateSubgroups([&](const TString& label, const TString& value) {
                            UNIT_ASSERT_VALUES_EQUAL(label, "erasure");
                            UNIT_ASSERT_VALUES_EQUAL(value, TErasureType::ErasureSpeciesName(erasure));
                            ++erasures;
                        });
                        UNIT_ASSERT_VALUES_EQUAL(erasures, 1);
                        auto byErasure = sizes->FindSubgroup("erasure", TErasureType::ErasureSpeciesName(erasure));
                        if (root == counters.Regular) {
                            UNIT_ASSERT(byErasure->FindCounter("BlobsChecked"));
                            UNIT_ASSERT(!byErasure->FindCounter("CheckIntegritySuccesses"));
                        } else {
                            UNIT_ASSERT(!byErasure->FindCounter("BlobsChecked"));
                            auto successes = byErasure->FindCounter("CheckIntegritySuccesses");
                            UNIT_ASSERT_VALUES_EQUAL(successes->Val(), 1);
                            UNIT_ASSERT(successes->Visibility() == ExtendedVisibility(Extended));
                        }
                    }
                }
            }
        }

        Y_UNIT_TEST_TWIN(HugeBlobThresholdHasBoundedRegularExport, Extended) {
            TMonitoringContext context(Extended);
            const auto counters = MakeCounterGroups();
            TVDiskIFaceGroup mon(counters);
            for (ui32 size : {65'536, 131'072, 65'536}) {
                mon.MinHugeBlobInBytes(size);
                UNIT_ASSERT_VALUES_EQUAL(counters.Regular->FindCounter("MinHugeBlobInBytes")->Val(), size);
            }
            UNIT_ASSERT(!counters.Regular->FindCounter("MinHugeBlobInBytes")->ForDerivative());
            UNIT_ASSERT(!counters.Regular->FindSubgroup("MinHugeBlobInBytes", "131072"));
            UNIT_ASSERT(!counters.Regular->FindCounter("PutMsgs"));
            UNIT_ASSERT(!counters.Extended->FindCounter("MinHugeBlobInBytes"));
            UNIT_ASSERT(counters.Extended->FindCounter("PutMsgs")->Visibility() == ExtendedVisibility(Extended));
            UNIT_ASSERT_VALUES_EQUAL(CountSeries(counters.Regular), 1);
            UNIT_ASSERT_VALUES_EQUAL(CountSeries(counters.Extended), Extended ? 18 + 2 + 2 : 0);
            auto old = counters.Extended->FindSubgroup("MinHugeBlobInBytes", "131072");
            auto current = counters.Extended->FindSubgroup("MinHugeBlobInBytes", "65536");
            UNIT_ASSERT_VALUES_EQUAL(old->FindCounter("count")->Val(), 0);
            UNIT_ASSERT_VALUES_EQUAL(current->FindCounter("count")->Val(), 1);
            UNIT_ASSERT(current->FindCounter("count")->Visibility() == ExtendedVisibility(Extended));
        }

        Y_UNIT_TEST_TWIN(LegacyNumericStateDoesNotAffectRegularStateIndicators, Extended) {
            TMonitoringContext context(Extended);
            const auto counters = MakeCounterGroups();
            // SkeletonFront and Skeleton keep separate groups on the same counters.
            TVDiskStateGroup front(counters);
            TVDiskStateGroup skeleton(counters);
            front.VDiskState(NKikimrWhiteboard::OK);
            skeleton.VDiskState(NKikimrWhiteboard::PDiskError);
            UNIT_ASSERT(front.VDiskState() == NKikimrWhiteboard::PDiskError);
<<<<<<< HEAD
            UNIT_ASSERT_VALUES_EQUAL(counters->FindCounter("VDiskState_OK")->Val(), 0);
            UNIT_ASSERT_VALUES_EQUAL(counters->FindCounter("VDiskState_PDiskError")->Val(), 1);
            UNIT_ASSERT(!counters->FindCounter("VDiskState_Initial"));
            UNIT_ASSERT_VALUES_EQUAL(CountSeries(counters), extended ? 6 : 4);
=======
            UNIT_ASSERT_VALUES_EQUAL(counters.Regular->FindCounter("VDiskState_OK")->Val(), 0);
            UNIT_ASSERT_VALUES_EQUAL(counters.Regular->FindCounter("VDiskState_PDiskError")->Val(), 1);
            UNIT_ASSERT(!counters.Regular->FindCounter("VDiskState_Initial"));
            UNIT_ASSERT(!counters.Regular->FindCounter("VDiskState"));
            UNIT_ASSERT(!counters.Regular->FindCounter("VDiskLocalRecoveryState"));
            UNIT_ASSERT(!counters.Extended->FindCounter("VDiskState_PDiskError"));
            auto state = counters.Extended->FindCounter("VDiskState");
            UNIT_ASSERT_VALUES_EQUAL(state->Val(), static_cast<i64>(NKikimrWhiteboard::PDiskError));
            UNIT_ASSERT(state->Visibility() == ExtendedVisibility(Extended));
            const TString exported = Export(counters.Regular);
            UNIT_ASSERT_STRING_CONTAINS(exported, "FreshLogoBlobIndexSkipList");
            UNIT_ASSERT_STRING_CONTAINS(exported, "FreshLogoBlobIndexBTree");
            UNIT_ASSERT_VALUES_EQUAL(CountSeries(counters.Regular), 2 + 2 + 2);
            UNIT_ASSERT_VALUES_EQUAL(CountSeries(counters.Extended), Extended ? 2 : 0);
>>>>>>> b7cc08453c4 (Move extended VDisk counters to a dedicated monitoring service (#62306))
        }

        Y_UNIT_TEST_TWIN(LatencyHistogramCountReplacesRegularCompletedCounter, Extended) {
            TMonitoringContext context(Extended);
            const auto counters = MakeCounterGroups();
            NVDiskMon::THistograms mon(counters, NPDisk::DEVICE_TYPE_ROT);
            auto histogram = mon.GetHistogram(NKikimrBlobStorage::FastRead);
            histogram->Collect(TDuration::MilliSeconds(1), 123);
            histogram->Collect(TDuration::Seconds(120), 456);
            auto latency = counters.Regular->FindSubgroup("handleclass", "GetFast")
                ->FindSubgroup("subsystem", "latency_histo");
            auto snapshot = latency->FindHistogram("LatencyMs")->Snapshot();
            ui64 count = 0;
            for (ui32 i = 0; i < snapshot->Count(); ++i) {
                count += snapshot->Value(i);
            }
            UNIT_ASSERT_VALUES_EQUAL(count, 2);
            auto extendedLatency = counters.Extended->FindSubgroup("handleclass", "GetFast")
                ->FindSubgroup("subsystem", "latency_histo");
            // Background handle classes merged into the extended root, so their latency body and
            // completion counters sit in the same subgroup there.
            auto asyncLatency = counters.Extended->FindSubgroup("handleclass", "GetAsync")
                ->FindSubgroup("subsystem", "latency_histo");
            UNIT_ASSERT(asyncLatency->FindHistogram("LatencyMs"));
            UNIT_ASSERT(!counters.Regular->FindSubgroup("handleclass", "GetAsync"));
            UNIT_ASSERT(!latency->FindCounter("LatencyCompletedCount"));
            UNIT_ASSERT(!latency->FindCounter("LatencyUsCompletedSum"));
            auto completed = extendedLatency->FindCounter("LatencyCompletedCount");
            UNIT_ASSERT_VALUES_EQUAL(completed->Val(), count);
            UNIT_ASSERT(completed->Visibility() == ExtendedVisibility(Extended));
            auto asyncCompleted = asyncLatency->FindCounter("LatencyCompletedCount");
            UNIT_ASSERT(asyncCompleted);
            UNIT_ASSERT(asyncCompleted->Visibility() == ExtendedVisibility(Extended));
            UNIT_ASSERT_VALUES_EQUAL(CountSeries(counters.Regular), 3 * 16);
            UNIT_ASSERT_VALUES_EQUAL(CountSeries(counters.Extended), 4 * 12 + (Extended ? 7 * 2 : 0));
        }

<<<<<<< HEAD
    Y_UNIT_TEST(EssentialHealthAndCostCountersRemainInRegularExport) {
        TMonitoringContext context(false);
        auto counters = MakeIntrusive<NMonitoring::TDynamicCounters>();
        TDskOutOfSpaceGroup space(counters, "subsystem", "outofspace");
        TReplGroup repl(counters, "subsystem", "repl");
        TSyncerGroup syncer(counters, "subsystem", "syncer");
        TSkeletonOverloadGroup overload(counters, "subsystem", "emergency");
        TCostTrackerGroup cost(counters, "subsystem", "advancedCost");
        const TString exported = Export(counters);
        for (const auto* name : {"HugeCanBeFreedChunks", "ReplUnreplicatedVDisks", "ReplMadeNoProgress",
                "ReplTotalBlobsWithProblems", "SyncerUnsyncedDisks", "FreshSatisfactionRankPercent",
                "LevelSatisfactionRankPercent", "ThrottlingIsActive", "ThrottlingCurrentSpeedLimit",
                "DiskTimeAvailableCtr", "DiskTimeFairShareNs", "UserDiskCost", "CompactionDiskCost",
                "ScrubDiskCost", "DefragDiskCost", "InternalDiskCost"}) {
            UNIT_ASSERT_C(exported.Contains(TString(name) + "{"), name);
        }
        UNIT_ASSERT_VALUES_EQUAL(CountSeries(counters), 36);
    }
=======
        Y_UNIT_TEST(OutOfSpaceResponsesCountTheirSpaceColor) {
            using TColor = NKikimrBlobStorage::TPDiskSpaceColor;
            const std::pair<TColor::E, TString> cases[] = {
                {TColor::GREEN, ""},
                {TColor::CYAN, ""},
                {TColor::LIGHT_YELLOW, "ResponsesWithDiskSpaceLightYellowMove"},
                {TColor::YELLOW, "ResponsesWithDiskSpaceYellowStop"},
                {TColor::LIGHT_ORANGE, "ResponsesWithDiskSpaceLightOrange"},
                {TColor::PRE_ORANGE, "ResponsesWithDiskSpacePreOrange"},
                {TColor::ORANGE, "ResponsesWithDiskSpaceOrange"},
                {TColor::RED, "ResponsesWithDiskSpaceRed"},
                {TColor::BLACK, "ResponsesWithDiskSpaceRed"},
            };
            for (const auto& [color, expected] : cases) {
                auto counters = MakeIntrusive<NMonitoring::TDynamicCounters>();
                auto mon = std::make_shared<TOutOfSpaceGroup>(counters);
                UpdateMonOOSStatus(SpaceColorToStatusFlag(color), mon);
                for (const auto& [_, name] : cases) {
                    if (!name.empty()) {
                        UNIT_ASSERT_VALUES_EQUAL_C(counters->FindCounter(name)->Val(), i64(name == expected),
                            TColor::E_Name(color) << " " << name);
                    }
                }
            }
        }

        Y_UNIT_TEST_TWIN(EssentialHealthAndCostCountersRemainInRegularExport, Extended) {
            TMonitoringContext context(Extended);
            const auto counters = MakeCounterGroups();
            TDskOutOfSpaceGroup space(counters, "subsystem", "outofspace");
            TReplGroup repl(counters, "subsystem", "repl");
            TSyncerGroup syncer(counters, "subsystem", "syncer");
            TSkeletonOverloadGroup overload(counters, "subsystem", "emergency");
            TCostTrackerGroup cost(counters.Regular, "subsystem", "advancedCost");
            TDefragGroup defrag(counters, "subsystem", "defrag");
            const TString exported = Export(counters.Regular);
            for (const auto* name : {"HugeCanBeFreedChunks", "ReplUnreplicatedVDisks", "ReplMadeNoProgress",
                    "ReplTotalBlobsWithProblems", "SyncerUnsyncedDisks", "FreshSatisfactionRankPercent",
                    "LevelSatisfactionRankPercent", "ThrottlingIsActive", "ThrottlingCurrentSpeedLimit",
                    "DiskTimeAvailableCtr", "DiskTimeFairShareNs", "UserDiskCost", "CompactionDiskCost",
                    "ScrubDiskCost", "DefragDiskCost", "InternalDiskCost", "BurstDetector_greenMs",
                    "BurstDetector_redMs"}) {
                UNIT_ASSERT_C(exported.Contains(TString(name) + "{"), name);
            }
            UNIT_ASSERT(!counters.Extended->FindSubgroup("subsystem", "advancedCost"));
            UNIT_ASSERT(!counters.Regular->FindSubgroup("subsystem", "defrag"));
            auto defragCounters = counters.Extended->FindSubgroup("subsystem", "defrag");
            UNIT_ASSERT(defragCounters->FindCounter("DefragBytesRewritten")->Visibility() == ExtendedVisibility(Extended));
            UNIT_ASSERT_VALUES_EQUAL(CountSeries(counters.Regular), 38);
            UNIT_ASSERT_VALUES_EQUAL(CountSeries(counters.Extended), Extended ? 1 + 16 + 8 + 8 + 3 : 0);
        }
>>>>>>> b7cc08453c4 (Move extended VDisk counters to a dedicated monitoring service (#62306))

        Y_UNIT_TEST(CapacityAlertRegistersEnteredColorsOnly) {
            TMonitoringContext context(false);
            const auto counters = MakeCounterGroups();
            // A donor and its acceptor on one PDisk may share these counters.
            TDskOutOfSpaceGroup donor(counters);
            TDskOutOfSpaceGroup acceptor(counters);
            UNIT_ASSERT(!counters.Regular->FindCounter("CapacityAlertGreen"));
            donor.CapacityAlert(NKikimrBlobStorage::TPDiskSpaceColor::GREEN);
            acceptor.CapacityAlert(NKikimrBlobStorage::TPDiskSpaceColor::YELLOW);
            UNIT_ASSERT_VALUES_EQUAL(counters.Regular->FindCounter("CapacityAlertGreen")->Val(), 0);
            UNIT_ASSERT_VALUES_EQUAL(counters.Regular->FindCounter("CapacityAlertYellow")->Val(), 1);
            UNIT_ASSERT(!counters.Regular->FindCounter("CapacityAlertCyan"));
        }

        Y_UNIT_TEST_TWIN(ThrottlingDetailsRegisterOnFirstWrite, Extended) {
            TMonitoringContext context(Extended);
            const auto counters = MakeCounterGroups();
            TSkeletonOverloadGroup mon(counters);
            UNIT_ASSERT(counters.Regular->FindCounter("ThrottlingIsActive"));
            UNIT_ASSERT(counters.Regular->FindCounter("ThrottlingCurrentSpeedLimit"));
            UNIT_ASSERT(!counters.Extended->FindCounter("ThrottlingDryRun"));
            UNIT_ASSERT_VALUES_EQUAL(CountSeries(counters.Extended), Extended ? 8 : 0);
            mon.ThrottlingDryRun() = 1;
            UNIT_ASSERT(!counters.Regular->FindCounter("ThrottlingDryRun"));
            auto dryRun = counters.Extended->FindCounter("ThrottlingDryRun");
            UNIT_ASSERT_VALUES_EQUAL(dryRun->Val(), 1);
            UNIT_ASSERT(dryRun->Visibility() == ExtendedVisibility(Extended));
            UNIT_ASSERT_VALUES_EQUAL(CountSeries(counters.Regular), 4);
            UNIT_ASSERT_VALUES_EQUAL(CountSeries(counters.Extended), Extended ? 8 + 1 : 0);
        }
    }

} // namespace NKikimr::NMonGroup
