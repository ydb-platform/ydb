#include <ydb/core/kqp/common/kqp_tx_manager.h>

#include <library/cpp/testing/unittest/registar.h>

namespace NKikimr::NKqp {

Y_UNIT_TEST_SUITE(TxManagerReattach) {
    Y_UNIT_TEST(NewDeadlineAfterSuccessfulAttach) {
        auto manager = CreateKqpTransactionManager();
        manager->AddShard(1, false, "/Root/Table");

        const auto now = TInstant::Now();
        UNIT_ASSERT(!manager->ShouldReattach(1, now, true));
        UNIT_ASSERT(manager->ShouldReattach(1, now, false));
        const auto& info = manager->GetReattachState(1).ReattachInfo;
        const auto deadline = info.Deadline;
        manager->Reattached(1);
        UNIT_ASSERT(!manager->ShouldReattach(1, now, true));
        UNIT_ASSERT(manager->ShouldReattach(1, deadline, false));
        UNIT_ASSERT(!manager->ShouldReattach(1, info.Deadline, false));
    }

    Y_UNIT_TEST(ReattachAfterShardSplit) {
        auto manager = CreateKqpTransactionManager();
        manager->AddShard(1, false, "/Root/Table");
        manager->AddAction(1, IKqpTransactionManager::WRITE);
        UNIT_ASSERT(manager->MoveShardTo(1, {2, 3}));
        const auto now = TInstant::Now();
        UNIT_ASSERT(manager->ShouldReattach(2, now, false));
        UNIT_ASSERT(manager->ShouldReattach(3, now, false));
    }

    Y_UNIT_TEST(SkipNonDataShards) {
        auto manager = CreateKqpTransactionManager();
        manager->AddShard(1, true, "/Root/ColumnTable");
        manager->AddTopic(2, "/Root/Topic");
        UNIT_ASSERT(!manager->ShouldReattach(1, TInstant::Now(), false));
        UNIT_ASSERT(!manager->ShouldReattach(2, TInstant::Now(), false));
    }
}

} // namespace NKikimr::NKqp
