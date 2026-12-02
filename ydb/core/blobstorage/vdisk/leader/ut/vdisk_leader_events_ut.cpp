#include <ydb/core/blobstorage/vdisk/leader/vdisk_leader_events.h>

#include <ydb/core/blobstorage/base/blobstorage_vdiskid.h>
#include <ydb/core/protos/blobstorage.pb.h>
#include <ydb/core/protos/blobstorage_base.pb.h>
#include <ydb/core/protos/blobstorage_disk.pb.h>

#include <google/protobuf/any.pb.h>

#include <library/cpp/testing/unittest/registar.h>

namespace NKikimr {

namespace {

NKikimrBlobStorage::TVDiskID MakeVDiskId(ui32 groupId, ui32 generation, ui32 domain) {
    NKikimrBlobStorage::TVDiskID id;
    id.SetGroupID(groupId);
    id.SetGroupGeneration(generation);
    id.SetRing(0);
    id.SetDomain(domain);
    id.SetVDisk(0);
    return id;
}

} // namespace

Y_UNIT_TEST_SUITE(VDiskLeaderEvents) {

Y_UNIT_TEST(HeartbeatRoundTrip) {
    TEvBlobStorage::TEvVDiskLeaderElectionHeartbeat event;
    auto& record = event.Record;
    record.SetProtocolVersion(VDiskLeaderElectionProtocolVersion);
    record.MutableSourceVDiskID()->CopyFrom(MakeVDiskId(42, 7, 0));
    record.MutableTargetVDiskID()->CopyFrom(MakeVDiskId(42, 7, 1));
    record.SetRunGuid(100);
    record.SetCookie(200);
    record.SetTerm(3);
    record.SetLeaderRunGuid(100);
    record.SetHeartbeatSeq(4);
    auto *snapshot = record.MutableQuorumSnapshot();
    snapshot->SetQuorumEpoch(5);
    snapshot->AddConnectedVDisks()->CopyFrom(MakeVDiskId(42, 7, 0));
    snapshot->AddConnectedVDisks()->CopyFrom(MakeVDiskId(42, 7, 1));
    snapshot->SetHasQuorum(true);

    NKikimrBlobStorage::TEvVDiskLeaderElectionHeartbeat parsed;
    UNIT_ASSERT(parsed.ParseFromString(record.SerializeAsString()));
    UNIT_ASSERT_VALUES_EQUAL(parsed.SerializeAsString(), record.SerializeAsString());
}

Y_UNIT_TEST(OperatingStateAny) {
    TVDiskID vdiskId(TGroupId::FromValue(42), 7, 0, 0, 0);

    NKikimrBlobStorage::TVDiskOperatingState operatingState;
    operatingState.SetStatus(NKikimrBlobStorage::EVDiskStatus::READY);

    TEvBlobStorage::TEvVDiskLeaderElectionStateReport report;
    report.Record.SetProtocolVersion(VDiskLeaderElectionProtocolVersion);
    report.Record.SetTerm(3);
    report.Record.SetLeaderRunGuid(100);
    report.Record.SetStateSeq(6);
    report.Record.MutableState()->PackFrom(operatingState);

    TEvVDiskLeaderVDiskStateChanged changed(vdiskId, 200, 8, report.Record.GetStateSeq(),
        report.Record.GetState());
    UNIT_ASSERT(changed.State.Is<NKikimrBlobStorage::TVDiskOperatingState>());
    NKikimrBlobStorage::TVDiskOperatingState unpacked;
    UNIT_ASSERT(changed.State.UnpackTo(&unpacked));
    UNIT_ASSERT_VALUES_EQUAL(unpacked.GetStatus(), NKikimrBlobStorage::EVDiskStatus::READY);
    UNIT_ASSERT_VALUES_EQUAL(changed.VDiskId.GroupGeneration, 7u);
    UNIT_ASSERT_VALUES_EQUAL(changed.RunGuid, 200);
    UNIT_ASSERT_VALUES_EQUAL(changed.ConnectionEpoch, 8);
    UNIT_ASSERT_VALUES_EQUAL(changed.StateSeq, 6);
}

Y_UNIT_TEST(UnknownStateRemainsOpaque) {
    google::protobuf::Any state;
    state.set_type_url("type.googleapis.com/example.FutureVDiskState");
    state.set_value("future-state");

    TEvBlobStorage::TEvVDiskLeaderElectionHelloResult result;
    result.Record.MutableState()->CopyFrom(state);

    NKikimrBlobStorage::TEvVDiskLeaderElectionHelloResult parsed;
    UNIT_ASSERT(parsed.ParseFromString(result.Record.SerializeAsString()));
    UNIT_ASSERT_VALUES_EQUAL(parsed.GetState().type_url(), state.type_url());
    UNIT_ASSERT_VALUES_EQUAL(parsed.GetState().value(), state.value());
    UNIT_ASSERT(!parsed.GetState().Is<NKikimrBlobStorage::TVDiskOperatingState>());
}

} // Y_UNIT_TEST_SUITE(VDiskLeaderEvents)

} // namespace NKikimr
