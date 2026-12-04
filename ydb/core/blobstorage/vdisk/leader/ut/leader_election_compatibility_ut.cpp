#include <ydb/core/blobstorage/vdisk/common/vdisk_events.h>
#include <ydb/core/blobstorage/vdisk/leader/vdisk_leader_events.h>
#include <ydb/core/protos/feature_flags.pb.h>

#include <library/cpp/testing/unittest/registar.h>

namespace NKikimr {

Y_UNIT_TEST_SUITE(VDiskLeaderElectionCompatibility) {

Y_UNIT_TEST(FeatureFlagDefaults) {
    NKikimrConfig::TFeatureFlags flags;
    UNIT_ASSERT(!flags.GetEnableVDiskLeaderElection());

    const auto *field = NKikimrConfig::TFeatureFlags::descriptor()->FindFieldByName(
        "EnableVDiskLeaderElection");
    UNIT_ASSERT(field);
    UNIT_ASSERT(field->options().GetExtension(NKikimrConfig::RequireRestart));
}

Y_UNIT_TEST(ReadinessCapabilityDefaultsToUnsupported) {
    TEvBlobStorage::TEvVCheckReadinessResult empty;
    UNIT_ASSERT(!empty.Record.HasLeaderElectionProtocolVersion());
    UNIT_ASSERT_VALUES_EQUAL(empty.Record.GetLeaderElectionProtocolVersion(), 0);

    TEvBlobStorage::TEvVCheckReadinessResult existing(NKikimrProto::OK, false);
    UNIT_ASSERT(!existing.Record.HasLeaderElectionProtocolVersion());
    UNIT_ASSERT_VALUES_EQUAL(existing.Record.GetLeaderElectionProtocolVersion(), 0);
}

Y_UNIT_TEST(ReadinessCapabilityRoundTrip) {
    TEvBlobStorage::TEvVCheckReadinessResult result(NKikimrProto::OK, true,
        VDiskLeaderElectionProtocolVersion);

    NKikimrBlobStorage::TEvVCheckReadinessResult parsed;
    UNIT_ASSERT(parsed.ParseFromString(result.Record.SerializeAsString()));
    UNIT_ASSERT_VALUES_EQUAL(parsed.GetLeaderElectionProtocolVersion(), VDiskLeaderElectionProtocolVersion);
}

} // Y_UNIT_TEST_SUITE(VDiskLeaderElectionCompatibility)

} // namespace NKikimr
