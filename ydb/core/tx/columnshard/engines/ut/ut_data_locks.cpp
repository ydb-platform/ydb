#include <ydb/core/tx/columnshard/data_locks/locks/list.h>
#include <ydb/core/tx/columnshard/data_locks/manager/manager.h>
#include <ydb/core/tx/columnshard/test_helper/portion_test_helper.h>

#include <library/cpp/testing/unittest/registar.h>

namespace NKikimr::NOlap::NDataLocks {

Y_UNIT_TEST_SUITE(TPortionDataLocks) {
    void CheckConflict(ELockCategory held, ELockCategory requested) {
        TManager manager;
        const auto portion = NTest::MakeTestWrittenPortion(TInternalPathId::FromRawValue(1), 1, 1, TSnapshot(1, 1));
        auto guard = manager.RegisterLock<TListPortionsLock>("held", std::vector{ portion }, held);
        UNIT_ASSERT(manager.IsLocked(*portion, requested));
        guard->Release(manager);
        UNIT_ASSERT(!manager.IsLocked(*portion, requested));
    }

    Y_UNIT_TEST(CompactionBlocksCleanup) {
        CheckConflict(ELockCategory::Compaction, ELockCategory::Cleanup);
    }

    Y_UNIT_TEST(ActualizationBlocksCleanup) {
        CheckConflict(ELockCategory::Actualization, ELockCategory::Cleanup);
    }

    Y_UNIT_TEST(CleanupBlocksCompaction) {
        CheckConflict(ELockCategory::Cleanup, ELockCategory::Compaction);
    }

    Y_UNIT_TEST(CleanupBlocksActualization) {
        CheckConflict(ELockCategory::Cleanup, ELockCategory::Actualization);
    }
}

}   // namespace NKikimr::NOlap::NDataLocks
