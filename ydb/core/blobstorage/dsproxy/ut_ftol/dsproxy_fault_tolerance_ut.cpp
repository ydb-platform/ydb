#include "dsproxy_fault_tolerance_ut_runtime.h"
#include "dsproxy_fault_tolerance_ut_get.h"
#include "dsproxy_fault_tolerance_ut_get_hardened.h"
#include "dsproxy_fault_tolerance_ut_discover.h"
#include "dsproxy_fault_tolerance_ut_range.h"
#include "dsproxy_fault_tolerance_ut_put.h"

using namespace NActors;
using namespace NKikimr;

template<typename T>
void RunTest(TBlobStorageGroupType groupType, bool minimum = false, ui32 testPartCount = 1, ui32 testPartIdx = 0) {
    ui32 numVDisks;
    ui32 numFailDomains;
    ui32 numFailRealms;

    switch (groupType.GetErasure()) {
        case TBlobStorageGroupType::ErasureMirror3dc:
            numVDisks = 1;
            numFailDomains = minimum ? 3 : 4;
            numFailRealms = 3;
            break;

        default:
            numVDisks = 1;
            numFailDomains = groupType.BlobSubgroupSize() + (minimum ? 0 : 1);
            numFailRealms = 1;
            break;
    }

    TFaultToleranceTestRuntime runtime;
    runtime.Setup(groupType, numFailDomains, numVDisks, numFailRealms);

    TAutoEvent finishEvent;
    std::exception_ptr eptr;
    auto test = MakeHolder<T>(&finishEvent, &eptr, NUnitTest::NPrivate::GetCurrentTest(), runtime,
            testPartCount, testPartIdx);
    runtime.ActorSystem->Register(new TActorCoro(std::move(test)), TMailboxType::Simple, 0, {});
    finishEvent.WaitI();
    runtime.Finish();
    if (eptr) {
        std::rethrow_exception(eptr);
    }
}

namespace {

class TMockRangeBoundsTest : public TFaultToleranceTestBase<TMockRangeBoundsTest> {
public:
    using TFaultToleranceTestBase::TFaultToleranceTestBase;

    void RunTestAction() {
        // Vary the size to get ordered IDs with the same placement hash.
        const auto blob = [](ui32 size) { return TLogoBlobID(1, 1, 1, 0, size, 0); };
        TBlobStorageGroupInfo::TOrderNums subgroup;
        Info->GetTopology().PickSubgroup(blob(1).Hash(), subgroup);
        const ui32 handoff = subgroup[Info->Type.TotalPartCount()];
        for (ui32 size : {1u, 4u, 7u}) {
            UNIT_ASSERT_VALUES_EQUAL(blob(size).Hash(), blob(1).Hash());
            for (ui32 part : {1u, 2u}) {
                const TLogoBlobID id(blob(size), part);
                UNIT_ASSERT_VALUES_EQUAL(PutToVDisk(handoff, id, TString(Info->Type.PartSize(id), 'x')), NKikimrProto::OK);
            }
        }
        const auto check = [&](ui32 from, ui32 to, const TVector<ui32>& expected) {
            auto query = TEvBlobStorage::TEvVGet::CreateRangeIndexQuery(Info->GetVDiskId(handoff), TInstant::Max(),
                NKikimrBlobStorage::FastRead, TEvBlobStorage::TEvVGet::EFlags::None, Nothing(), blob(from), blob(to), 2);
            Send(Info->GetActorId(handoff), query.release());
            const auto ev = WaitForSpecificEvent<TEvBlobStorage::TEvVGetResult>(&TMockRangeBoundsTest::ProcessUnexpectedEvent);
            const auto& record = ev->Get()->Record;
            UNIT_ASSERT_VALUES_EQUAL(record.GetStatus(), NKikimrProto::OK);
            UNIT_ASSERT_VALUES_EQUAL(record.ResultSize(), expected.size());
            for (ui32 i = 0; i < expected.size(); ++i) {
                UNIT_ASSERT_VALUES_EQUAL(LogoBlobIDFromLogoBlobID(record.GetResult(i).GetBlobID()), blob(expected[i]));
            }
        };
        check(2, 3, {});
        check(3, 2, {});
        check(4, 4, {4});
        check(1, 4, {1, 4});
        check(4, 1, {4, 1});
        check(1, 7, {1, 4});
        check(7, 1, {7, 4});
    }
};

} // anonymous namespace

Y_UNIT_TEST_SUITE(TBsProxyFaultToleranceTest) {
    Y_UNIT_TEST(MockRangeBounds) {
        RunTest<TMockRangeBoundsTest>(TBlobStorageGroupType::Erasure4Plus2Block, true);
    }


#define FAULT_TOLERANCE_TEST(ERASURE, T) \
    Y_UNIT_TEST(Check##T##ERASURE) { \
        RunTest<T>(TBlobStorageGroupType::ERASURE); \
    }

#define ERASURE_TEST(ERASURE) \
    FAULT_TOLERANCE_TEST(ERASURE, TGetWithRecoverFaultToleranceTest) \
    FAULT_TOLERANCE_TEST(ERASURE, TRangeFaultToleranceTest) \
    FAULT_TOLERANCE_TEST(ERASURE, TDiscoverFaultToleranceTest) \
    FAULT_TOLERANCE_TEST(ERASURE, TPutFaultToleranceTest)

    ERASURE_TEST(Erasure4Plus2Block)
    ERASURE_TEST(Erasure8Plus2Block)
    ERASURE_TEST(ErasureMirror3dc)
    ERASURE_TEST(ErasureMirror3of4)

    Y_UNIT_TEST(CheckGetHardenedErasureMirror3dcCount6Idx0) { RunTest<TGetHardenedFaultToleranceTest>(TBlobStorageGroupType::ErasureMirror3dc, true, 6, 0); }
    Y_UNIT_TEST(CheckGetHardenedErasureMirror3dcCount6Idx1) { RunTest<TGetHardenedFaultToleranceTest>(TBlobStorageGroupType::ErasureMirror3dc, true, 6, 1); }
    Y_UNIT_TEST(CheckGetHardenedErasureMirror3dcCount6Idx2) { RunTest<TGetHardenedFaultToleranceTest>(TBlobStorageGroupType::ErasureMirror3dc, true, 6, 2); }
    Y_UNIT_TEST(CheckGetHardenedErasureMirror3dcCount6Idx3) { RunTest<TGetHardenedFaultToleranceTest>(TBlobStorageGroupType::ErasureMirror3dc, true, 6, 3); }
    Y_UNIT_TEST(CheckGetHardenedErasureMirror3dcCount6Idx4) { RunTest<TGetHardenedFaultToleranceTest>(TBlobStorageGroupType::ErasureMirror3dc, true, 6, 4); }
    Y_UNIT_TEST(CheckGetHardenedErasureMirror3dcCount6Idx5) { RunTest<TGetHardenedFaultToleranceTest>(TBlobStorageGroupType::ErasureMirror3dc, true, 6, 5); }

    Y_UNIT_TEST(CheckGetHardenedErasureBlock42Count6Idx0) { RunTest<TGetHardenedFaultToleranceTest>(TBlobStorageGroupType::Erasure4Plus2Block, true, 6, 0); }
    Y_UNIT_TEST(CheckGetHardenedErasureBlock42Count6Idx1) { RunTest<TGetHardenedFaultToleranceTest>(TBlobStorageGroupType::Erasure4Plus2Block, true, 6, 1); }
    Y_UNIT_TEST(CheckGetHardenedErasureBlock42Count6Idx2) { RunTest<TGetHardenedFaultToleranceTest>(TBlobStorageGroupType::Erasure4Plus2Block, true, 6, 2); }
    Y_UNIT_TEST(CheckGetHardenedErasureBlock42Count6Idx3) { RunTest<TGetHardenedFaultToleranceTest>(TBlobStorageGroupType::Erasure4Plus2Block, true, 6, 3); }
    Y_UNIT_TEST(CheckGetHardenedErasureBlock42Count6Idx4) { RunTest<TGetHardenedFaultToleranceTest>(TBlobStorageGroupType::Erasure4Plus2Block, true, 6, 4); }
    Y_UNIT_TEST(CheckGetHardenedErasureBlock42Count6Idx5) { RunTest<TGetHardenedFaultToleranceTest>(TBlobStorageGroupType::Erasure4Plus2Block, true, 6, 5); }

}
