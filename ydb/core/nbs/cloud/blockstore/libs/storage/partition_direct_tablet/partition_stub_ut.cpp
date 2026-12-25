#include "partition_direct.h"

#include <ydb/core/base/tabletid.h>
#include <ydb/core/blobstorage/base/blobstorage_events.h>
#include <ydb/core/blobstorage/ut_blobstorage/lib/env.h>
#include <ydb/core/testlib/tablet_helpers.h>

#include <library/cpp/testing/unittest/registar.h>

namespace NYdb::NBS::NBlockStore::NStorage::NPartitionDirect {

using namespace NKikimr;

namespace {

const ui64 PartitionTabletId = MakeTabletID(1, 0, 1);

void WaitForStubBoot(TEnvironmentSetup& env)
{
    env.Runtime->CreateTestBootstrapper(
        TTestActorSystem::CreateTestTabletInfo(
            PartitionTabletId,
            TTabletTypes::Unknown,
            env.Settings.Erasure.GetErasure(),
            env.GroupId,
            3),
        &CreatePartitionTablet,
        env.Settings.ControllerNodeId);

    bool working = true;
    env.Runtime->Sim(
        [&] { return working; },
        [&](IEventHandle& event)
        { working = event.GetTypeRewrite() != TEvTablet::EvBoot; });
}

}   // namespace

Y_UNIT_TEST_SUITE(TPartitionStubTest)
{
    Y_UNIT_TEST(ShouldBootBecomeActiveAndSurviveRestart)
    {
        TEnvironmentSetup env{{
            .NodeCount = 8,
            .Erasure = TBlobStorageGroupType::Erasure4Plus2Block,
        }};
        env.CreateBoxAndPool();
        env.Sim(TDuration::Seconds(30));

        ui32 allocateRequests = 0;
        env.Runtime->FilterFunction =
            [&](ui32, std::unique_ptr<IEventHandle>& ev)
        {
            if (ev->GetTypeRewrite() ==
                TEvBlobStorage::TEvControllerAllocateDDiskBlockGroup::EventType)
            {
                ++allocateRequests;
            }
            return true;
        };

        WaitForStubBoot(env);
        env.Sim(TDuration::Seconds(1));
        UNIT_ASSERT_VALUES_EQUAL(0u, allocateRequests);

        env.RestartNode(env.Settings.ControllerNodeId);
        env.Sim(TDuration::Seconds(1));
        WaitForStubBoot(env);
        env.Sim(TDuration::Seconds(1));
        UNIT_ASSERT_VALUES_EQUAL(0u, allocateRequests);
        env.Runtime->FilterFunction = {};
    }
}

}   // namespace NYdb::NBS::NBlockStore::NStorage::NPartitionDirect
