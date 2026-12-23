#include <ydb/core/base/subdomain.h>
#include <ydb/core/blobstorage/base/blobstorage_database_space_events.h>

#include <library/cpp/testing/gtest/gtest.h>

namespace NKikimr {
namespace {

TEST(DatabaseSpaceReporting, ControllerMarksOnlyExhaustedStorageWithSeparateReporting) {
    using TState = TEvBlobStorage::TEvControllerDatabaseSpaceState;
    const TPathId scope(1, 2);
    EXPECT_FALSE(TState(scope, true).Record.HasSeparateStorageSpaceErrors());
    EXPECT_FALSE(TState(scope, false, true).Record.HasSeparateStorageSpaceErrors());
    EXPECT_TRUE(TState(scope, true, true).Record.GetSeparateStorageSpaceErrors());
}

TEST(DatabaseSpaceReporting, DomainErrors) {
    NKikimrSubDomains::TDomainState state;
    EXPECT_EQ(GetDatabaseSpaceErrors(state), std::make_pair(false, false));
    state.SetDiskQuotaExceeded(true);
    EXPECT_EQ(GetDatabaseSpaceErrors(state), std::make_pair(true, false));

    state.SetStorageSpaceExhausted(true);
    EXPECT_EQ(GetDatabaseSpaceErrors(state), std::make_pair(true, false));
    state.ClearDiskQuotaExceeded();
    EXPECT_EQ(GetDatabaseSpaceErrors(state), std::make_pair(true, false));

    state.SetSeparateStorageSpaceErrors(true);
    EXPECT_EQ(GetDatabaseSpaceErrors(state), std::make_pair(false, true));
    state.SetDiskQuotaExceeded(true);
    EXPECT_EQ(GetDatabaseSpaceErrors(state), std::make_pair(true, true));
}

} // namespace
} // namespace NKikimr
