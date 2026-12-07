#include <ydb/core/kqp/compute_actor/kqp_compute_events.h>
#include <ydb/core/testlib/basics/appdata.h>
#include <ydb/core/testlib/basics/runtime.h>
#include <ydb/core/tx/columnshard/columnshard_private_events.h>
#include <ydb/core/tx/columnshard/engines/reader/actor/actor.h>

#include <ydb/library/actors/core/event_pb.h>

#include <library/cpp/testing/unittest/registar.h>

namespace NKikimr::NOlap::NReader {

Y_UNIT_TEST_SUITE(TColumnShardScanActorTests) {
    Y_UNIT_TEST(ScanDataStatsSurviveSerialization) {
        using TScanData = NKqp::TEvKqpCompute::TEvScanData;
        const auto roundTrip = [](const TScanData& event) {
            NActors::TAllocChunkSerializer serializer;
            UNIT_ASSERT(event.SerializeToArcadiaStream(&serializer));
            auto buffer = serializer.Release(event.CreateSerializationInfo(false));
            return std::unique_ptr<TScanData>(TScanData::Load(buffer.Get()));
        };

        TScanData withoutStats(7, 3);
        const auto restoredWithoutStats = roundTrip(withoutStats);
        UNIT_ASSERT(!restoredWithoutStats->CsScanStats.has_value());

        TScanData withStats(7, 3);
        withStats.Finished = true;
        auto& stats = withStats.CsScanStats.emplace();
        auto* metastep = stats.AddMetasteps();
        metastep->SetKind(NColumnShard::FETCH_COLUMNS);
        auto* step = metastep->AddSteps();
        step->SetName("FETCHING_COLUMNS");
        step->SetCalls(2);
        step->MutableReadBytes()->SetSum(123);
        step->MutableFetchColumns()->AddColumns()->SetId(5);

        const auto restored = roundTrip(withStats);
        UNIT_ASSERT(restored->Finished);
        UNIT_ASSERT(restored->CsScanStats.has_value());
        UNIT_ASSERT_VALUES_EQUAL(restored->CsScanStats->SerializeAsString(), stats.SerializeAsString());
    }

    class TIdleIterator: public TScanIteratorBase {
        TConclusionStatus Start() override {
            return TConclusionStatus::Success();
        }

        bool Finished() const override {
            return false;
        }

        TConclusion<std::unique_ptr<TPartialReadResult>> GetBatch() override {
            return std::unique_ptr<TPartialReadResult>();
        }
    };

    class TIdleReadMetadata: public TReadMetadataBase {
    public:
        TIdleReadMetadata()
            : TReadMetadataBase(nullptr, ERequestSorting::ASC, TProgramContainer(), nullptr, TSnapshot(1, 1), nullptr, /*tabletId*/ 1)
        {
        }

        std::unique_ptr<TScanIteratorBase> StartScan(const std::shared_ptr<TReadContext>& /*readContext*/) const override {
            return std::make_unique<TIdleIterator>();
        }

        std::vector<TNameTypeInfo> GetKeyYqlSchema() const override {
            return {};
        }
    };

    Y_UNIT_TEST(PoisonReportsFinishedToTablet) {
        TTestBasicRuntime runtime;
        runtime.Initialize(TAppPrepare().Unwrap());
        const TActorId tablet = runtime.AllocateEdgeActor();
        const TActorId compute = runtime.AllocateEdgeActor();
        const ui64 requestCookie = 7;

        const TActorId scan = runtime.Register(new TColumnShardScan(tablet, compute, /*scanDiagnosticsActorId*/ TActorId(),
            /*storagesManager*/ nullptr, /*dataAccessorsManager*/ nullptr, /*columnDataManager*/ nullptr, TComputeShardingPolicy(), /*scanId*/ 1,
            /*txId*/ 1, /*scanGen*/ 1, requestCookie, /*tabletId*/ 1, TDuration::Zero(), std::make_shared<TIdleReadMetadata>(),
            NKikimrDataEvents::FORMAT_ARROW, NColumnShard::TScanCounters(), NConveyorComposite::TCPULimitsConfig(),
            std::make_shared<NLWTrace::TOrbit>()));
        runtime.GrabEdgeEvent<NKqp::TEvKqpCompute::TEvScanInitActor>(compute);

        runtime.Send(new IEventHandle(scan, TActorId(), new NActors::TEvents::TEvPoison()));

        const auto finished = runtime.GrabEdgeEvent<NColumnShard::TEvPrivate::TEvReadFinished>(tablet);
        UNIT_ASSERT_VALUES_EQUAL(finished->Get()->RequestCookie, requestCookie);
    }

    class TFailingFinalIterator: public TIdleIterator {
    public:
        bool Finished() const override {
            return true;
        }

        const TReadStats& GetStats() const override {
            ythrow NConclusion::TVerifyFailedException() << "injected final stats failure";
        }
    };

    class TFailingFinalReadMetadata: public TIdleReadMetadata {
    public:
        std::unique_ptr<TScanIteratorBase> StartScan(const std::shared_ptr<TReadContext>&) const override {
            return std::make_unique<TFailingFinalIterator>();
        }
    };

    Y_UNIT_TEST(FinalStatsFailureReportsErrorAndFinishes) {
        TTestBasicRuntime runtime;
        runtime.Initialize(TAppPrepare().Unwrap());
        const TActorId tablet = runtime.AllocateEdgeActor();
        const TActorId compute = runtime.AllocateEdgeActor();
        const ui64 requestCookie = 7;

        const TActorId scan = runtime.Register(new TColumnShardScan(tablet, compute, /*scanDiagnosticsActorId*/ TActorId(),
            /*storagesManager*/ nullptr, /*dataAccessorsManager*/ nullptr, /*columnDataManager*/ nullptr, TComputeShardingPolicy(), /*scanId*/ 1,
            /*txId*/ 1, /*scanGen*/ 1, requestCookie, /*tabletId*/ 1, TDuration::Zero(), std::make_shared<TFailingFinalReadMetadata>(),
            NKikimrDataEvents::FORMAT_ARROW, NColumnShard::TScanCounters(), NConveyorComposite::TCPULimitsConfig(),
            std::make_shared<NLWTrace::TOrbit>()));
        runtime.GrabEdgeEvent<NKqp::TEvKqpCompute::TEvScanInitActor>(compute);
        runtime.Send(new IEventHandle(scan, compute, new NKqp::TEvKqpCompute::TEvScanDataAck(1024, /*generation*/ 1, /*maxChunksCount*/ 1)));

        const auto timeout = TDuration::Seconds(5);
        const auto error = runtime.GrabEdgeEvent<NKqp::TEvKqpCompute::TEvScanError>(compute, timeout);
        UNIT_ASSERT(error);
        UNIT_ASSERT_VALUES_EQUAL(error->Get()->Record.GetStatus(), Ydb::StatusIds::GENERIC_ERROR);
        UNIT_ASSERT_STRING_CONTAINS(error->Get()->Record.DebugString(), "injected final stats failure");
        const auto finished = runtime.GrabEdgeEvent<NColumnShard::TEvPrivate::TEvReadFinished>(tablet, timeout);
        UNIT_ASSERT(finished);
        UNIT_ASSERT_VALUES_EQUAL(finished->Get()->RequestCookie, requestCookie);
        UNIT_ASSERT(!runtime.FindActor(scan));
    }
}

}   // namespace NKikimr::NOlap::NReader
