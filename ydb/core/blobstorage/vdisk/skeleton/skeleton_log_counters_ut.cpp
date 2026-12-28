#include <ydb/core/blobstorage/pdisk/blobstorage_pdisk.h>
#include <ydb/core/blobstorage/vdisk/common/vdisk_counter_groups.h>
#include <ydb/core/blobstorage/vdisk/common/vdisk_recoverylogwriter.h>
#include <ydb/core/testlib/basics/appdata.h>
#include <ydb/core/testlib/basics/runtime.h>
#include <ydb/library/testlib/helpers.h>

#include <library/cpp/monlib/dynamic_counters/encode.h>
#include <library/cpp/testing/unittest/registar.h>

#include <util/stream/str.h>
#include <util/string/split.h>

namespace NKikimr {
namespace {

    class TLogWriterLauncher : public TActorBootstrapped<TLogWriterLauncher> {
        const TActorId Edge;
        const NMonGroup::TCounterGroups Counters;
        TActorId& Writer;

    public:
        TLogWriterLauncher(TActorId edge, NMonGroup::TCounterGroups counters, TActorId& writer)
            : Edge(edge)
            , Counters(std::move(counters))
            , Writer(writer)
        {}

        void Bootstrap(const TActorContext& ctx) {
            Writer = ctx.Register(CreateRecoveryLogWriter(Edge, Edge, NPDisk::TOwner(1), 1, 0, Counters));
            ctx.Send(Edge, NActors::NewEvent<TEvents::TEvWakeup>());
            PassAway();
        }
    };

    size_t CountSamples(const NMonitoring::TDynamicCounterPtr& counters) {
        TStringStream output;
        auto encoder = NMonitoring::CreateEncoder(&output, NMonitoring::EFormat::PROMETHEUS);
        counters->Accept({}, {}, *encoder);
        size_t samples = 0;
        for (TStringBuf line : StringSplitter(output.Str()).Split('\n').SkipEmpty()) {
            samples += !line.StartsWith('#');
        }
        return samples;
    }

} // namespace

    Y_UNIT_TEST_SUITE(TVDiskRecoveryLogCounters) {
        Y_UNIT_TEST_TWIN(AggregatesIncludeSingleAndBatchedRecords, Extended) {
            TTestBasicRuntime runtime;
            TAppPrepare app;
            app.FeatureFlags.SetExtendedVDiskCounters(Extended);
            runtime.Initialize(app.Unwrap());
            const NMonGroup::TCounterGroups counters{
                MakeIntrusive<NMonitoring::TDynamicCounters>(),
                MakeIntrusive<NMonitoring::TDynamicCounters>(),
            };
            const TActorId edge = runtime.AllocateEdgeActor();
            TActorId writer;
            runtime.Register(new TLogWriterLauncher(edge, counters, writer));
            runtime.GrabEdgeEventRethrow<TEvents::TEvWakeup>(edge);

            auto makeLog = [](TLogSignature::E signature, ui64 lsn) {
                return NActors::MakeEventUnique<NPDisk::TEvLog>(NPDisk::TOwner(1), 1, TLogSignature(signature),
                    TRcBuf::Copy(TString("record")), TLsnSeg(lsn, lsn), nullptr);
            };
            auto single = makeLog(TLogSignature::SignatureBlock, 1);
            ui64 expectedBytes = single->ApproximateSize();
            runtime.Send(IEventHandle::Create(writer, edge, single.release()));
            runtime.GrabEdgeEventRethrow<NPDisk::TEvLog>(edge);

            auto batch = NActors::MakeEventUnique<NPDisk::TEvMultiLog>();
            for (ui64 lsn : {2, 3}) {
                auto log = makeLog(TLogSignature::SignatureGC, lsn);
                expectedBytes += log->ApproximateSize();
                batch->AddLog(std::move(log));
            }
            runtime.Send(IEventHandle::Create(writer, edge, batch.release()));
            runtime.GrabEdgeEventRethrow<NPDisk::TEvMultiLog>(edge);

            auto regularLogrecs = counters.Regular->FindSubgroup("subsystem", "logrecs");
            UNIT_ASSERT_VALUES_EQUAL(regularLogrecs->FindCounter("LogRecords")->Val(), 1 + 2);
            UNIT_ASSERT(!regularLogrecs->FindCounter("LogBlockMsgs"));
            auto logrecs = counters.Extended->FindSubgroup("subsystem", "logrecs");
            UNIT_ASSERT(!logrecs->FindCounter("LogRecords"));
            UNIT_ASSERT_VALUES_EQUAL(logrecs->FindCounter("LogBlockMsgs")->Val(), 1);
            UNIT_ASSERT_VALUES_EQUAL(logrecs->FindCounter("LogGCMsgs")->Val(), 2);
            const ui64 detailedBytes = logrecs->FindCounter("LogBlockBytes")->Val()
                + logrecs->FindCounter("LogGCBytes")->Val();
            UNIT_ASSERT_VALUES_EQUAL(detailedBytes, expectedBytes);
            UNIT_ASSERT(!logrecs->FindCounter("LogLogoBlobMsgs"));
            auto bytes = counters.Regular->FindSubgroup("subsystem", "lsmhull")->FindCounter("LsmLogBytesWritten");
            UNIT_ASSERT_VALUES_EQUAL(bytes->Val(), expectedBytes);
            UNIT_ASSERT(bytes->ForDerivative());

            UNIT_ASSERT_VALUES_EQUAL(CountSamples(counters.Regular), 2);
            UNIT_ASSERT_VALUES_EQUAL(CountSamples(counters.Extended), Extended ? 2 + 2 : 0);
        }
    }

} // namespace NKikimr
