#include "vdisk_mongroups.h"

#include <library/cpp/testing/unittest/registar.h>

namespace NKikimr::NMonGroup {

    Y_UNIT_TEST_SUITE(TVDiskMonitoring) {
        Y_UNIT_TEST(ReplicationTokenCountersAreRegistered) {
            auto counters = MakeIntrusive<NMonitoring::TDynamicCounters>();
            TReplGroup repl(counters, "subsystem", "repl");
            auto group = counters->FindSubgroup("subsystem", "repl");

            UNIT_ASSERT(group);
            UNIT_ASSERT(group->FindCounter("ReplIsHoldingToken"));
            UNIT_ASSERT(group->FindCounter("ReplIsWaitingForToken"));
            UNIT_ASSERT(group->FindCounter("ReplTokenPriority"));
            UNIT_ASSERT(group->FindCounter("ReplTokenPreemptions"));
            UNIT_ASSERT(group->FindCounter("ReplTokenGrants"));
        }
    }

} // namespace NKikimr::NMonGroup
