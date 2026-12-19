#include <ydb/core/security/iam_delegation/iam_actor_base.h>

#include <library/cpp/testing/unittest/registar.h>

namespace NKikimr::NIamDelegation {

Y_UNIT_TEST_SUITE(IamGrpcDeadline) {
    Y_UNIT_TEST(PauseBetweenClockReadsPreservesAbsoluteDeadline) {
        const auto before = TMonotonic::Seconds(100);
        const auto after = TMonotonic::Seconds(106);
        const auto deadline = TMonotonic::Seconds(111);
        for (const auto processNow : {before, after}) {
            UNIT_ASSERT_VALUES_EQUAL(GetIamGrpcDeadline(deadline, before, processNow, after), deadline);
        }
    }

    Y_UNIT_TEST(DifferentClockOriginsPreserveRemainingBudget) {
        const auto actorNow = TMonotonic::Seconds(106);
        const auto processNow = TMonotonic::Seconds(1);
        const auto remaining = TDuration::Seconds(5);
        UNIT_ASSERT_VALUES_EQUAL(GetIamGrpcDeadline(actorNow + remaining, actorNow, processNow, actorNow),
            processNow + remaining);
    }
}

}
