#include "events_internal.h"
#include "events_schemeshard.h"
#include "helpers.h"
#include "opaque_path_description.h"
#include "populator.h"
#include "subscriber.h"
#include "mon_events.h"
#include "two_part_description.h"
#include "ut_helpers.h"

#include <ydb/core/base/statestorage_impl.h>
#include <ydb/core/blobstorage/nodewarden/distconf_selfheal.h>
#include <ydb/core/config/validation/validators.h>
#include <ydb/core/scheme/scheme_pathid.h>
#include <ydb/core/testlib/actors/block_events.h>
#include <ydb/core/testlib/actors/wait_events.h>
#include <ydb/core/tx/schemeshard/ut_helpers/helpers.h>

#include <library/cpp/testing/unittest/registar.h>
#include <ydb/library/services/services.pb.h>

#include <util/generic/map.h>

#include <algorithm>

namespace NKikimr {
namespace NSchemeBoard {

using namespace NSchemeShardUT_Private;

Y_UNIT_TEST_SUITE(TSchemeBoardPartitionDeltaTest) {
    TString MakePartitionData(bool split, bool includeBoundaries) {
        NKikimrScheme::TEvDescribeSchemeResult partitions;
        auto* path = partitions.MutablePathDescription();
        for (ui32 i = 1; i <= 1024; ++i) {
            const bool changed = split && i == 500;
            if (includeBoundaries) {
                auto* boundary = path->MutableTable()->AddSplitBoundary();
                boundary->SetSerializedKeyPrefix(TString(changed ? 160 : 120, static_cast<char>(i)));
                if (changed) {
                    path->MutableTable()->AddSplitBoundary()->SetSerializedKeyPrefix(TString(150, 'k'));
                }
            }
            path->AddTablePartitions()->SetDatashardId(changed ? 9999 : i);
            if (changed) {
                path->AddTablePartitions()->SetDatashardId(10000);
            }
        }
        return partitions.SerializeAsString();
    }

    TString MakeDescription(bool split, bool includeBoundaries) {
        NKikimrScheme::TEvDescribeSchemeResult metadata;
        metadata.SetPath("/Root/Table");
        metadata.MutablePathDescription()->MutableSelf()->SetPathVersion(split ? 31 : 30);
        return SerializeDescribeSchemeResult(MakePartitionData(split, includeBoundaries), metadata);
    }

    Y_UNIT_TEST(SplitAndMergePreserveBothWireSectionsAndMetadata) {
        for (bool includeBoundaries : {false, true}) {
            const auto before = MakeDescription(false, includeBoundaries);
            const auto after = MakeDescription(true, includeBoundaries);
            for (bool split : {false, true}) {
                const auto& from = split ? before : after;
                const auto& to = split ? after : before;
                NKikimrSchemeBoard::TPathDescriptionDelta delta;
                UNIT_ASSERT(TryBuildPathDescriptionDelta(from, to, delta));
                UNIT_ASSERT(delta.ByteSizeLong() < to.size() / 10);
                NKikimrSchemeBoard::TPathDescriptionDelta received;
                UNIT_ASSERT(received.ParseFromString(delta.SerializeAsString()));
                TString output;
                UNIT_ASSERT(TryApplyPathDescriptionDelta(from, received, output));
                UNIT_ASSERT_VALUES_EQUAL(output, to);
            }
        }
    }

    Y_UNIT_TEST(RejectsDivergentBaseAndInvalidCopyRange) {
        const auto before = MakeDescription(false, true);
        const auto after = MakeDescription(true, true);
        NKikimrSchemeBoard::TPathDescriptionDelta delta;
        UNIT_ASSERT(TryBuildPathDescriptionDelta(before, after, delta));
        auto wrongBase = before;
        auto* copy = delta.MutableParts(1);
        UNIT_ASSERT(copy->HasBaseOffset());
        wrongBase[copy->GetBaseOffset()] = wrongBase[copy->GetBaseOffset()] ^ 1;
        TString output = "unchanged";
        UNIT_ASSERT(!TryApplyPathDescriptionDelta(wrongBase, delta, output));
        UNIT_ASSERT_VALUES_EQUAL(output, "unchanged");
        copy->SetBaseOffset(before.size());
        UNIT_ASSERT(!TryApplyPathDescriptionDelta(before, delta, output));
        UNIT_ASSERT_VALUES_EQUAL(output, "unchanged");
    }

    enum class EReplicaDeltaScenario {
        Reconnect,
        WrongBase,
        LateHandshake,
    };

    void CheckRemoteReplicaDelta(EReplicaDeltaScenario scenario) {
        const bool rejectDelta = scenario != EReplicaDeltaScenario::Reconnect;
        TTestBasicRuntime runtime(2);
        const THashMap<ui32, TVector<ui32>> replicaNodes{{0, {1}}};
        SetupMinimalRuntime(runtime, CreateCustomStateStorageSetupper({{}}, replicaNodes));

        constexpr ui64 owner = TTestTxConfig::SchemeShard;
        const TPathId pathId(owner, 1);
        const auto edge = runtime.AllocateEdgeActor();
        const auto info = GetStateStorageInfo(runtime);
        const auto replicaService = info->RingGroups.front().Rings.front().Replicas.front();
        const auto replica = runtime.GetLocalServiceId(replicaService, 1);
        UNIT_ASSERT(replica);

        const auto previousSender = runtime.AllocateEdgeActor();
        TActorId child;
        size_t handshakes = 0;
        auto handshakeObserver = runtime.AddObserver<NInternalEvents::TEvHandshakeResponse>([&](auto& ev) {
            if (ev->Sender == replica && ev->Recipient != previousSender) {
                child = ev->Recipient;
                if (++handshakes > 1 && !rejectDelta) {
                    // A replica with LZ4 support but no delta support.
                    ev->Get()->Record.ClearSupportsPathDescriptionDelta();
                }
            }
        });

        size_t deltas = 0;
        size_t rejected = 0;
        bool sawFullReplay = false;
        auto ackObserver = runtime.AddObserver<NSchemeshardEvents::TEvUpdateAck>([&](auto& ev) {
            if (ev->Sender == replica && ev->Recipient == child
                && ev->Get()->Record.GetRejectedPathDescriptionDelta())
            {
                UNIT_ASSERT(rejectDelta);
                UNIT_ASSERT_VALUES_EQUAL(deltas, 1);
                UNIT_ASSERT(!sawFullReplay);
                ++rejected;
            }
        });

        auto updateObserver = runtime.AddObserver<NInternalEvents::TEvUpdate>([&](auto& ev) {
            if (!child || ev->Sender != child || !ev->Cookie || ev->Get()->GetPathId() != pathId) {
                return;
            }
            auto& record = *ev->Get()->MutableRecord();
            const auto version = record.GetPathDirEntryPathVersion();
            if (handshakes == 1 && version == 2) {
                UNIT_ASSERT(record.HasPathDescriptionDelta());
                UNIT_ASSERT(!record.HasDescribeSchemeResultLz4());
                UNIT_ASSERT_VALUES_EQUAL(record.DescribeSchemeResultSerializedSize(), 0);
                auto& delta = *record.MutablePathDescriptionDelta();
                UNIT_ASSERT_VALUES_EQUAL(delta.GetBaseVersion(), 1);
                ++deltas;
                if (scenario == EReplicaDeltaScenario::WrongBase) {
                    delta.SetBaseVersion(0);
                }
            } else {
                UNIT_ASSERT(!record.HasPathDescriptionDelta());
                UNIT_ASSERT(record.HasDescribeSchemeResultLz4());
                if (rejectDelta && version == 2) {
                    UNIT_ASSERT_VALUES_EQUAL(rejected, 1);
                    sawFullReplay = true;
                }
            }
        });

        const auto populator = runtime.Register(CreateSchemeBoardPopulator(owner, 1, {}, 0));
        runtime.WaitFor("remote replica handshake", [&] { return handshakes == 1; }, TDuration::Seconds(10));
        runtime.EnableScheduleForActor(child, true);

        auto publishAndRead = [&](ui64 version, bool split) {
            auto msg = MakeHolder<NSchemeShard::TEvSchemeShard::TEvDescribeSchemeResultBuilder>();
            msg->Record = GenerateDescribe("/Root/Table", pathId, version, TDomainId(owner, 1));
            msg->Record.SetStatus(NKikimrScheme::StatusSuccess);
            msg->PreSerializedData = MakePartitionData(split, true);
            const TString serialized = SerializeDescribeSchemeResult(msg->PreSerializedData, msg->Record);

            runtime.Send(new IEventHandle(populator, edge, msg.Release(), 0, version));
            auto ack = runtime.GrabEdgeEvent<NSchemeshardEvents::TEvUpdateAck>(edge, TDuration::Seconds(10));
            UNIT_ASSERT_VALUES_EQUAL(ack->Cookie, version);
            UNIT_ASSERT_VALUES_EQUAL(ack->Get()->Record.GetVersion(), version);
            if (rejectDelta && version == 2) {
                UNIT_ASSERT(sawFullReplay);
            }

            const auto subscriber = runtime.AllocateEdgeActor();
            runtime.Send(new IEventHandle(replica, subscriber, new NInternalEvents::TEvSubscribe(pathId, owner)), 0, true);
            auto notify = runtime.GrabEdgeEvent<NInternalEvents::TEvNotify>(subscriber, TDuration::Seconds(10));
            const auto& record = notify->Get()->GetRecord();
            UNIT_ASSERT_VALUES_EQUAL(record.GetVersion(), version);
            UNIT_ASSERT_VALUES_EQUAL(record.GetDescribeSchemeResultSerialized(), serialized);
        };

        if (scenario == EReplicaDeltaScenario::LateHandshake) {
            // The previous actor's handshake arrives after its replacement's.
            runtime.Send(new IEventHandle(replica, previousSender,
                new NInternalEvents::TEvHandshakeRequest(owner, 1)), 0, true);
            const auto response = runtime.GrabEdgeEvent<NInternalEvents::TEvHandshakeResponse>(
                previousSender, TDuration::Seconds(10));
            UNIT_ASSERT(response);
        }
        publishAndRead(1, false);
        publishAndRead(2, true);
        UNIT_ASSERT_VALUES_EQUAL(deltas, 1);
        if (rejectDelta) {
            UNIT_ASSERT_VALUES_EQUAL(rejected, 1);
            UNIT_ASSERT_VALUES_EQUAL(handshakes, 2);
        } else {
            runtime.Send(new IEventHandle(child, replica, new TEvInterconnect::TEvNodeDisconnected(replica.NodeId())));
            runtime.WaitFor("handshake without delta capability", [&] { return handshakes == 2; }, TDuration::Seconds(10));
            publishAndRead(3, false);
            publishAndRead(4, true);
            UNIT_ASSERT_VALUES_EQUAL(deltas, 1);
        }
    }

    Y_UNIT_TEST(RemoteReplicaAppliesDeltaAndRenegotiatesOnReconnect) {
        CheckRemoteReplicaDelta(EReplicaDeltaScenario::Reconnect);
    }

    Y_UNIT_TEST(RemoteReplicaRequestsFullReplayForWrongDeltaBase) {
        CheckRemoteReplicaDelta(EReplicaDeltaScenario::WrongBase);
    }

    Y_UNIT_TEST(RemoteReplicaRequestsFullReplayAfterLateHandshake) {
        CheckRemoteReplicaDelta(EReplicaDeltaScenario::LateHandshake);
    }

    void CheckRemoteSubscriberDelta(bool rejectDelta) {
        TTestBasicRuntime runtime(2);
        const THashMap<ui32, TVector<ui32>> replicaNodes{{0, {1}}};
        SetupMinimalRuntime(runtime, CreateCustomStateStorageSetupper({{}}, replicaNodes));

        constexpr ui64 owner = TTestTxConfig::SchemeShard;
        const TPathId pathId(owner, 1);
        const auto publisher = runtime.AllocateEdgeActor();
        const auto ownerActor = runtime.AllocateEdgeActor();
        const auto info = GetStateStorageInfo(runtime);
        const auto service = info->RingGroups.front().Rings.front().Replicas.front();
        const auto replica = runtime.GetLocalServiceId(service, 1);
        UNIT_ASSERT(replica);

        TActorId child;
        auto subscribeObserver = runtime.AddObserver<NInternalEvents::TEvSubscribe>([&](auto& ev) {
            if (ev->Get()->Record.GetCapabilities().GetSupportsPathDescriptionDelta()) {
                child = ev->Sender;
            }
        });
        const auto subscriber = runtime.Register(CreateSchemeBoardSubscriber(ownerActor, pathId, owner));
        runtime.EnableScheduleForActor(subscriber, true);
        runtime.WaitFor("remote subscriber capability", [&] { return bool(child); }, TDuration::Seconds(10));

        UNIT_ASSERT_VALUES_UNEQUAL(child.NodeId(), replica.NodeId());

        size_t deltaSize = 0;
        size_t rejections = 0;
        bool sawFullReplay = false;
        ui64 retainedVersion = 0;
        bool reconnecting = false;
        bool sawReconnectSnapshot = false;
        bool sawDeltaAfterReconnect = false;
        auto ackObserver = runtime.AddObserver<NInternalEvents::TEvNotifyAck>([&](auto& ev) {
            if (ev->Sender != child || ev->Recipient != replica) {
                return;
            }

            const auto& record = ev->Get()->Record;
            if (record.HasRetainedPathId()) {
                UNIT_ASSERT(ev->Cookie);
                UNIT_ASSERT_VALUES_EQUAL(TPathId::FromProto(record.GetRetainedPathId()), pathId);
                retainedVersion = record.GetVersion();
            }
            if (record.GetRejectedPathDescriptionDelta()) {
                UNIT_ASSERT(rejectDelta);
                UNIT_ASSERT(deltaSize);
                UNIT_ASSERT(!sawFullReplay);
                ++rejections;
            }
        });
        auto notifyObserver = runtime.AddObserver<NInternalEvents::TEvNotify>([&](auto& ev) {
            if (ev->Sender != replica || ev->Recipient != child) {
                return;
            }

            auto& record = *ev->Get()->MutableRecord();
            if (reconnecting) {
                UNIT_ASSERT(ev->Cookie);
                if (record.GetVersion() == 2) {
                    UNIT_ASSERT(!record.HasPathDescriptionDelta());
                    UNIT_ASSERT(record.HasDescribeSchemeResultSerialized());
                    sawReconnectSnapshot = true;
                } else {
                    UNIT_ASSERT_VALUES_EQUAL(record.GetVersion(), 3);
                    UNIT_ASSERT(sawReconnectSnapshot);
                    UNIT_ASSERT(record.HasPathDescriptionDelta());
                    UNIT_ASSERT_VALUES_EQUAL(record.GetPathDescriptionDelta().GetBaseVersion(), 2);
                    sawDeltaAfterReconnect = true;
                }
                return;
            }
            if (record.GetVersion() != 2) {
                return;
            }
            if (!deltaSize) {
                UNIT_ASSERT(ev->Cookie);
                UNIT_ASSERT(record.HasPathDescriptionDelta());
                UNIT_ASSERT(!record.HasDescribeSchemeResultSerialized());
                UNIT_ASSERT_VALUES_EQUAL(record.GetPathDescriptionDelta().GetBaseVersion(), 1);
                deltaSize = record.GetPathDescriptionDelta().ByteSizeLong();
                if (rejectDelta) {
                    record.MutablePathDescriptionDelta()->SetBaseVersion(0);
                }
            } else {
                UNIT_ASSERT(rejectDelta);
                UNIT_ASSERT_VALUES_EQUAL(rejections, 1);
                UNIT_ASSERT(!record.HasPathDescriptionDelta());
                UNIT_ASSERT(record.HasDescribeSchemeResultSerialized());
                sawFullReplay = true;
            }
        });

        bool committed = false;
        auto commitObserver = runtime.AddObserver<NInternalEvents::TEvCommitResponse>([&](auto& ev) {
            if (ev->Sender == replica) {
                committed = true;
            }
        });
        const auto populator = runtime.Register(CreateSchemeBoardPopulator(owner, 1, {}, 0));
        runtime.WaitFor("remote replica initial commit", [&] { return committed; }, TDuration::Seconds(10));

        auto publishAndRead = [&](ui64 version, bool split) {
            auto msg = MakeHolder<NSchemeShard::TEvSchemeShard::TEvDescribeSchemeResultBuilder>();
            msg->Record = GenerateDescribe("/Root/Table", pathId, version, TDomainId(owner, 1));
            msg->Record.SetStatus(NKikimrScheme::StatusSuccess);
            msg->PreSerializedData = MakePartitionData(split, true);
            const TString serialized = SerializeDescribeSchemeResult(msg->PreSerializedData, msg->Record);

            runtime.Send(new IEventHandle(populator, publisher, msg.Release(), 0, version));
            const auto ack = runtime.GrabEdgeEvent<NSchemeshardEvents::TEvUpdateAck>(publisher, TDuration::Seconds(10));
            UNIT_ASSERT_VALUES_EQUAL(ack->Get()->Record.GetVersion(), version);

            const auto notify = runtime.GrabEdgeEvent<TSchemeBoardEvents::TEvNotifyUpdate>(ownerActor, TDuration::Seconds(10));
            UNIT_ASSERT_VALUES_EQUAL(notify->Get()->PathId, pathId);
            UNIT_ASSERT_VALUES_EQUAL(notify->Get()->DescribeSchemeResult.SerializeAsString(),
                DeserializeDescribeSchemeResult(serialized).SerializeAsString());
            return serialized;
        };

        publishAndRead(1, false);
        runtime.WaitFor("remote subscriber retained version 1", [&] { return retainedVersion == 1; }, TDuration::Seconds(10));
        const auto legacy = runtime.AllocateEdgeActor();
        runtime.Send(new IEventHandle(replica, legacy, new NInternalEvents::TEvSubscribe(pathId, owner)), 0, true);
        const auto initial = runtime.GrabEdgeEvent<NInternalEvents::TEvNotify>(legacy, TDuration::Seconds(10));
        UNIT_ASSERT_VALUES_EQUAL(initial->Get()->GetRecord().GetVersion(), 1);

        const TString full = publishAndRead(2, true);
        const size_t fullSize = full.size();
        const auto raw = runtime.GrabEdgeEvent<NInternalEvents::TEvNotify>(legacy, TDuration::Seconds(10));
        UNIT_ASSERT_VALUES_EQUAL(raw->Get()->GetRecord().GetVersion(), 2);
        UNIT_ASSERT(!raw->Get()->GetRecord().HasPathDescriptionDelta());
        UNIT_ASSERT_VALUES_EQUAL(raw->Get()->GetRecord().GetDescribeSchemeResultSerialized().size(), fullSize);
        UNIT_ASSERT(deltaSize < fullSize / 10);
        UNIT_ASSERT_VALUES_EQUAL(sawFullReplay, rejectDelta);

        const TOpaquePathDescription description{
            .PathId = pathId,
            .Path = "/Root/Table",
            .PathVersion = 2,
            .SubdomainPathId = TPathId(owner, 1),
        };
        NInternalEvents::TEvUpdateBuilder compressed(owner, 1, description);
        compressed.SetDescribeSchemeResultSerialized(full);
        UNIT_ASSERT(compressed.TryCompressPathDescription());
        const size_t compressedSize = compressed.Record.GetDescribeSchemeResultLz4().size();
        UNIT_ASSERT_LT(deltaSize, compressedSize);

        if (!rejectDelta) {
            const auto previousChild = child;
            retainedVersion = 0;
            reconnecting = true;
            runtime.Send(new IEventHandle(previousChild, replica,
                new TEvInterconnect::TEvNodeDisconnected(replica.NodeId())));
            runtime.WaitFor("new remote subscriber retained full version 2", [&] {
                return child != previousChild && retainedVersion == 2;
            }, TDuration::Seconds(10));
            UNIT_ASSERT(sawReconnectSnapshot);
            publishAndRead(3, false);
            UNIT_ASSERT(sawDeltaAfterReconnect);
        }
    }

    Y_UNIT_TEST(RemoteSubscriberRestoresDeltaAlongsideLegacySubscriber) {
        CheckRemoteSubscriberDelta(false);
    }

    Y_UNIT_TEST(RemoteSubscriberGetsFullReplayAfterRejectingDelta) {
        CheckRemoteSubscriberDelta(true);
    }

    Y_UNIT_TEST(RemoteDeltaSubscriberGetsFullNotificationsAfterCoalescingAndRelink) {
        TTestBasicRuntime runtime(2);
        const THashMap<ui32, TVector<ui32>> replicaNodes{{0, {1}}};
        SetupMinimalRuntime(runtime, CreateCustomStateStorageSetupper({{}}, replicaNodes));

        constexpr ui64 owner = TTestTxConfig::SchemeShard;
        const TString path = "/Root/Table";
        const auto publisher = runtime.AllocateEdgeActor();
        const auto subscriber = runtime.AllocateEdgeActor();
        const auto info = GetStateStorageInfo(runtime);
        const auto service = info->RingGroups.front().Rings.front().Replicas.front();
        const auto replica = runtime.GetLocalServiceId(service, 1);
        UNIT_ASSERT(replica);
        UNIT_ASSERT_VALUES_UNEQUAL(replica.NodeId(), subscriber.NodeId());

        auto receive = [&] {
            auto notify = runtime.GrabEdgeEvent<NInternalEvents::TEvNotify>(subscriber, TDuration::Seconds(10));
            UNIT_ASSERT(notify->Cookie);
            return notify;
        };
        auto ack = [&](const NInternalEvents::TEvNotify::TPtr& notify) {
            const auto& record = notify->Get()->GetRecord();
            auto response = MakeHolder<NInternalEvents::TEvNotifyAck>(record.GetVersion());
            if (!record.GetIsDeletion()) {
                TPathId(record.GetPathOwnerId(), record.GetLocalPathId()).ToProto(*response->Record.MutableRetainedPathId());
            }
            runtime.Send(new IEventHandle(replica, subscriber, response.Release(), 0, notify->Cookie), 0, true);
        };
        auto publish = [&](ui64 localPathId, ui64 version, bool split) {
            const TPathId pathId(owner, localPathId);
            auto describe = GenerateDescribe(path, pathId, version, TDomainId(owner, 1));
            describe.SetStatus(NKikimrScheme::StatusSuccess);
            const auto serialized = SerializeDescribeSchemeResult(MakePartitionData(split, true), describe);
            const auto description = MakeOpaquePathDescription("", describe);
            auto update = MakeHolder<NInternalEvents::TEvUpdateBuilder>(owner, 1, description);
            update->SetDescribeSchemeResultSerialized(serialized);
            update->Record.SetNeedAck(true);
            runtime.Send(new IEventHandle(replica, publisher, update.Release(), 0, version), 0, true);
            auto response = runtime.GrabEdgeEvent<NSchemeshardEvents::TEvUpdateAck>(publisher, TDuration::Seconds(10));
            UNIT_ASSERT_VALUES_EQUAL(response->Cookie, version);
            return serialized;
        };

        auto subscribe = MakeHolder<NInternalEvents::TEvSubscribe>(path, owner);
        auto& capabilities = *subscribe->Record.MutableCapabilities();
        capabilities.SetAckNotifications(true);
        capabilities.SetSupportsPathDescriptionDelta(true);
        runtime.Send(new IEventHandle(replica, subscriber, subscribe.Release()), 0, true);
        auto weak = receive();
        UNIT_ASSERT(weak->Get()->GetRecord().GetIsDeletion());
        UNIT_ASSERT(!weak->Get()->GetRecord().GetStrong());

        runtime.Send(new IEventHandle(replica, publisher, new NInternalEvents::TEvHandshakeRequest(owner, 1)), 0, true);
        runtime.GrabEdgeEvent<NInternalEvents::TEvHandshakeResponse>(publisher, TDuration::Seconds(10));
        runtime.Send(new IEventHandle(replica, publisher, new NInternalEvents::TEvCommitRequest(owner, 1)), 0, true);
        runtime.GrabEdgeEvent<NInternalEvents::TEvCommitResponse>(publisher, TDuration::Seconds(10));

        ack(weak);
        auto strong = receive();
        UNIT_ASSERT(strong->Get()->GetRecord().GetIsDeletion());
        UNIT_ASSERT(strong->Get()->GetRecord().GetStrong());
        UNIT_ASSERT_VALUES_EQUAL(strong->Get()->GetRecord().GetVersion(), weak->Get()->GetRecord().GetVersion());
        UNIT_ASSERT_VALUES_UNEQUAL(strong->Cookie, weak->Cookie);
        ack(strong);

        publish(1, 1, false);
        auto initial = receive();
        UNIT_ASSERT_VALUES_EQUAL(initial->Get()->GetRecord().GetVersion(), 1);
        UNIT_ASSERT(initial->Get()->GetRecord().HasDescribeSchemeResultSerialized());

        // Only the latest version can be sent once the outstanding notification is acknowledged.
        publish(1, 2, true);
        const auto latestBytes = publish(1, 3, false);
        ack(initial);
        auto latest = receive();
        const auto& latestRecord = latest->Get()->GetRecord();
        UNIT_ASSERT_VALUES_EQUAL(latestRecord.GetVersion(), 3);
        UNIT_ASSERT(!latestRecord.HasPathDescriptionDelta());
        UNIT_ASSERT_VALUES_EQUAL(latestRecord.GetDescribeSchemeResultSerialized(), latestBytes);

        // Relinking a subscription by name discards the old path's pending ACK and retained base.
        const auto replacementBytes = publish(2, 3, true);
        auto replacement = receive();
        const auto& replacementRecord = replacement->Get()->GetRecord();
        UNIT_ASSERT_VALUES_EQUAL(replacementRecord.GetLocalPathId(), 2);
        UNIT_ASSERT_VALUES_EQUAL(replacementRecord.GetVersion(), 3);
        UNIT_ASSERT(!replacementRecord.HasPathDescriptionDelta());
        UNIT_ASSERT_VALUES_EQUAL(replacementRecord.GetDescribeSchemeResultSerialized(), replacementBytes);
        UNIT_ASSERT_VALUES_UNEQUAL(replacement->Cookie, latest->Cookie);
        ack(replacement);

        publish(2, 4, false);
        auto delta = receive();
        const auto& deltaRecord = delta->Get()->GetRecord();
        UNIT_ASSERT_VALUES_EQUAL(deltaRecord.GetLocalPathId(), 2);
        UNIT_ASSERT_VALUES_EQUAL(deltaRecord.GetVersion(), 4);
        UNIT_ASSERT(deltaRecord.HasPathDescriptionDelta());
        UNIT_ASSERT_VALUES_EQUAL(deltaRecord.GetPathDescriptionDelta().GetBaseVersion(), 3);
    }

    Y_UNIT_TEST(SkipsUnframedAndSmallDescriptions) {
        NKikimrSchemeBoard::TPathDescriptionDelta delta;
        UNIT_ASSERT(!TryBuildPathDescriptionDelta("small", "tiny", delta));
        const TString unframed(4096, 'x');
        UNIT_ASSERT(!TryBuildPathDescriptionDelta(unframed, unframed, delta));
    }
}

Y_UNIT_TEST_SUITE(TSchemeBoardUpdateCompressionTest) {
    Y_UNIT_TEST(CompressedPayloadSurvivesWireRoundTrip) {
        const TPathId pathId(1, 2);
        const TOpaquePathDescription description{
            .PathId = pathId,
            .Path = "/Root/Table",
            .PathVersion = 3,
            .SubdomainPathId = TPathId(1, 1),
        };
        NInternalEvents::TEvUpdateBuilder update(1, 1, description);
        NKikimrScheme::TEvDescribeSchemeResult result;
        result.SetPath(TString(16384, 'a'));
        const TString raw = result.SerializeAsString();
        update.SetDescribeSchemeResultSerialized(raw);
        update.Record.SetNeedAck(true);
        const size_t rawSize = update.Record.ByteSizeLong();

        UNIT_ASSERT(update.TryCompressPathDescription());
        UNIT_ASSERT_VALUES_EQUAL(update.Record.DescribeSchemeResultSerializedSize(), 0);
        UNIT_ASSERT(update.Record.HasDescribeSchemeResultLz4());
        UNIT_ASSERT(update.Record.ByteSizeLong() < rawSize);

        NInternalEvents::TEvUpdateBuilder received;
        UNIT_ASSERT(received.Record.ParseFromString(update.Record.SerializeAsString()));
        UNIT_ASSERT(received.Record.GetNeedAck());
        UNIT_ASSERT_VALUES_EQUAL(received.GetPathId(), pathId);
        UNIT_ASSERT(received.TryDecompressPathDescription());
        const auto decoded = received.ExtractPathDescription();
        UNIT_ASSERT_VALUES_EQUAL(decoded.DescribeSchemeResultSerialized, raw);
        UNIT_ASSERT_VALUES_EQUAL(decoded.PathVersion, description.PathVersion);
    }

    void CheckRemoteReplicaCompressionFallback(bool rejectCompressedUpdate) {
        TTestBasicRuntime runtime(2);
        const THashMap<ui32, TVector<ui32>> replicaNodes{{0, {1}}};
        SetupMinimalRuntime(runtime, CreateCustomStateStorageSetupper({{}}, replicaNodes));

        constexpr ui64 owner = TTestTxConfig::SchemeShard;
        const TPathId pathId(owner, 1);
        const auto edge = runtime.AllocateEdgeActor();
        const auto info = GetStateStorageInfo(runtime);
        const auto replicaService = info->RingGroups.front().Rings.front().Replicas.front();
        const auto replica = runtime.GetLocalServiceId(replicaService, 1);
        UNIT_ASSERT(replica);
        UNIT_ASSERT_VALUES_EQUAL(replica.NodeId(), runtime.GetNodeId(1));

        TActorId child;
        size_t handshakeCount = 0;
        auto handshakes = runtime.AddObserver<NInternalEvents::TEvHandshakeResponse>([&](auto& ev) {
            if (ev->Sender == replica) {
                child = ev->Recipient;
                ++handshakeCount;
                if (handshakeCount == 2 && !rejectCompressedUpdate) {
                    // A replica from before compression does not send this field.
                    ev->Get()->Record.ClearSupportsLz4Update();
                }
            }
        });
        bool sawCompressed = false;
        bool sawUncompressed = false;
        bool sawRejectedUpdate = false;
        auto acknowledgements = runtime.AddObserver<NSchemeshardEvents::TEvUpdateAck>([&](auto& ev) {
            if (!child || ev->Sender != replica || ev->Recipient != child) {
                return;
            }

            const auto& ack = ev->Get()->Record;
            if (ack.GetRejectedLz4()) {
                UNIT_ASSERT(rejectCompressedUpdate);
                UNIT_ASSERT(sawCompressed);
                UNIT_ASSERT(!sawUncompressed);
                sawRejectedUpdate = true;
            } else if (rejectCompressedUpdate && ev->Get()->GetPathId() == pathId) {
                UNIT_ASSERT(sawRejectedUpdate);
                UNIT_ASSERT(sawUncompressed);
            }
        });
        auto updates = runtime.AddObserver<NInternalEvents::TEvUpdate>([&](auto& ev) {
            if (!child || ev->Sender != child || ev->Get()->GetPathId() != pathId) {
                return;
            }
            const auto& record = ev->Get()->GetRecord();
            if (handshakeCount == 1) {
                UNIT_ASSERT(record.HasDescribeSchemeResultLz4());
                UNIT_ASSERT_VALUES_EQUAL(record.DescribeSchemeResultSerializedSize(), 0);
                sawCompressed = true;
                if (rejectCompressedUpdate) {
                    // The block's length header declares an empty description.
                    ev->Get()->MutableRecord()->SetDescribeSchemeResultLz4(TString(sizeof(ui64), '\0'));
                }
            } else if (handshakeCount == 2) {
                UNIT_ASSERT(!record.HasDescribeSchemeResultLz4());
                UNIT_ASSERT_VALUES_EQUAL(record.DescribeSchemeResultSerializedSize(), 1);
                sawUncompressed = true;
            }
        });

        const auto populator = runtime.Register(CreateSchemeBoardPopulator(owner, 1, {}, 0));
        runtime.WaitFor("initial replica handshake", [&] { return handshakeCount == 1; }, TDuration::Seconds(10));
        const TString path = "/Root/TestPath";
        auto publishAndRead = [&](ui64 version, char value) {
            auto msg = MakeHolder<NSchemeShard::TEvSchemeShard::TEvDescribeSchemeResultBuilder>();
            msg->Record = GenerateDescribe(path, pathId, version);
            msg->Record.SetStatus(NKikimrScheme::StatusSuccess);
            auto* attribute = msg->Record.MutablePathDescription()->AddUserAttributes();
            attribute->SetKey("compression-test");
            attribute->SetValue(TString(16384, value));
            const TString serialized = msg->Record.SerializeAsString();

            runtime.Send(new IEventHandle(populator, edge, msg.Release(), 0, version));
            auto ack = runtime.GrabEdgeEvent<NSchemeshardEvents::TEvUpdateAck>(edge, TDuration::Seconds(10));
            UNIT_ASSERT_VALUES_EQUAL(ack->Cookie, version);

            const auto subscriber = runtime.AllocateEdgeActor();
            runtime.Send(new IEventHandle(replica, subscriber, new NInternalEvents::TEvSubscribe(pathId, owner)), 0, true);
            auto notify = runtime.GrabEdgeEvent<NInternalEvents::TEvNotify>(subscriber, TDuration::Seconds(10));
            const auto& record = notify->Get()->GetRecord();
            UNIT_ASSERT(!record.GetIsDeletion());
            UNIT_ASSERT_VALUES_EQUAL(record.GetVersion(), version);
            UNIT_ASSERT_VALUES_EQUAL(record.GetDescribeSchemeResultSerialized(), serialized);
        };

        runtime.EnableScheduleForActor(child, true);
        publishAndRead(1, 'a');
        UNIT_ASSERT(sawCompressed);

        if (rejectCompressedUpdate) {
            UNIT_ASSERT(sawRejectedUpdate);
            UNIT_ASSERT_VALUES_EQUAL(handshakeCount, 2);
        } else {
            runtime.Send(new IEventHandle(child, replica, new TEvInterconnect::TEvNodeDisconnected(replica.NodeId())));
            runtime.WaitFor("replica handshake without compression", [&] { return handshakeCount == 2; }, TDuration::Seconds(10));
            publishAndRead(2, 'b');
        }
        UNIT_ASSERT(sawUncompressed);
    }

    Y_UNIT_TEST(RemoteReplicaRenegotiatesCompressionOnReconnect) {
        CheckRemoteReplicaCompressionFallback(false);
    }

    Y_UNIT_TEST(RemoteReplicaReplaysRejectedUpdateWithoutCompression) {
        CheckRemoteReplicaCompressionFallback(true);
    }

    Y_UNIT_TEST(PreservesSmallAndFragmentedPayloads) {
        NInternalEvents::TEvUpdateBuilder update(1, 1);
        UNIT_ASSERT(!update.TryCompressPathDescription());
        update.SetDescribeSchemeResultSerialized(TString("small"));
        UNIT_ASSERT(!update.TryCompressPathDescription());
        UNIT_ASSERT_VALUES_EQUAL(update.Record.GetDescribeSchemeResultSerialized(0), "small");

        update.SetDescribeSchemeResultSerialized(TString(16384, 'a'));
        UNIT_ASSERT(!update.TryCompressPathDescription());
        UNIT_ASSERT_VALUES_EQUAL(update.Record.DescribeSchemeResultSerializedSize(), 2);
        UNIT_ASSERT(!update.Record.HasDescribeSchemeResultLz4());
    }
}

class TPopulatorTest: public TTestWithSchemeshard {
public:
    void SetUp() override {
        TTestWithSchemeshard::SetUp();
        Context->SetLogPriority(NKikimrServices::SCHEME_BOARD_POPULATOR, NLog::PRI_DEBUG);
    }

    UNIT_TEST_SUITE(TPopulatorTest);
    UNIT_TEST(Boot);
    UNIT_TEST(MakeDir);
    UNIT_TEST(RemoveDir);
    UNIT_TEST_SUITE_END();

    void Boot() {
        const TActorId edge = Context->AllocateEdgeActor();

        NKikimr::TPathId rootPathId(TTestTxConfig::SchemeShard, RootPathId);

        Context->CreateSubscriber(edge, rootPathId);
        auto ev = Context->GrabEdgeEvent<TSchemeBoardEvents::TEvNotifyUpdate>(edge);

        UNIT_ASSERT(ev->Get());
        UNIT_ASSERT_VALUES_EQUAL("/Root", ev->Get()->Path);
        UNIT_ASSERT_VALUES_EQUAL(rootPathId, ev->Get()->PathId);
    }

    void MakeDir() {
        const TActorId edge = Context->AllocateEdgeActor();

        TestMkDir(*Context, 100, "/Root", "DirA");
        auto describe = DescribePath(*Context, "/Root/DirA");

        NKikimr::TPathId pathId(TTestTxConfig::SchemeShard, describe.GetPathId());

        Context->CreateSubscriber(edge, pathId);
        auto ev = Context->GrabEdgeEvent<TSchemeBoardEvents::TEvNotifyUpdate>(edge);

        UNIT_ASSERT(ev->Get());
        UNIT_ASSERT_VALUES_EQUAL(describe.GetPath(), ev->Get()->Path);
        UNIT_ASSERT_VALUES_EQUAL(pathId, ev->Get()->PathId);
    }

    void RemoveDir() {
        const TActorId edge = Context->AllocateEdgeActor();

        TestMkDir(*Context, 100, "/Root", "DirB");
        auto describe = DescribePath(*Context, "/Root/DirB");

        NKikimr::TPathId pathId(TTestTxConfig::SchemeShard, describe.GetPathId());

        Context->CreateSubscriber<TSchemeBoardEvents::TEvNotifyUpdate>(edge, pathId);
        TestRmDir(*Context, 101, "/Root", "DirB");
        auto ev = Context->GrabEdgeEvent<TSchemeBoardEvents::TEvNotifyDelete>(edge);

        UNIT_ASSERT(ev->Get());
        UNIT_ASSERT_VALUES_EQUAL(describe.GetPath(), ev->Get()->Path);
        UNIT_ASSERT_VALUES_EQUAL(pathId, ev->Get()->PathId);
    }

}; // TPopulatorTest

class TPopulatorTestWithResets: public TTestWithSchemeshard {
public:
    void SetUp() override {
        TTestWithSchemeshard::SetUp();
        Context->SetLogPriority(NKikimrServices::SCHEME_BOARD_POPULATOR, NLog::PRI_DEBUG);
    }

    TTestContext::TEventObserver ObserverFunc() override {
        return [this](TAutoPtr<IEventHandle>& ev) {
            switch (ev->GetTypeRewrite()) {
            case TSchemeBoardEvents::EvHandshakeRequest:
                ReplicaPopulators.emplace(ev->Sender, false);
                Context->EnableScheduleForActor(ev->Sender, true);
                break;

            case TSchemeBoardEvents::EvUpdateAck:
                auto it = ReplicaPopulators.find(ev->Recipient);
                if (DropFirstAcks && it != ReplicaPopulators.end() && !it->second) {
                    it->second = true;
                    Context->Send(ev->Recipient, ev->Sender, NActors::NewEvent<TEvInterconnect::TEvNodeDisconnected>(ev->Sender.NodeId()));

                    return TTestContext::EEventAction::DROP;
                }
                break;
            }

            return TTestContext::EEventAction::PROCESS;
        };
    }

    UNIT_TEST_SUITE(TPopulatorTestWithResets);
    UNIT_TEST(UpdateAck);
    UNIT_TEST_SUITE_END();

    void UpdateAck() {
        DropFirstAcks = true;
        TestMkDir(*Context, 100, "/Root", "DirC");
        TestWaitNotification(*Context, {100}, CreateNotificationSubscriber(*Context, TTestTxConfig::SchemeShard));
    }

private:
    TMap<TActorId, bool> ReplicaPopulators;
    bool DropFirstAcks = false;

}; // TPopulatorTestWithResets

UNIT_TEST_SUITE_REGISTRATION(TPopulatorTest);
UNIT_TEST_SUITE_REGISTRATION(TPopulatorTestWithResets);

Y_UNIT_TEST_SUITE(TPopulatorQuorumTest) {

    constexpr int ReplicasInRingGroup = 3;
    using TUpdateAck = NSchemeshardEvents::TEvUpdateAck;

    NKikimrScheme::TEvDescribeSchemeResult CreateSamplePathDescription(ui64 owner, const TPathId& pathId, const TString& path) {
        NKikimrScheme::TEvDescribeSchemeResult desc;

        desc.SetStatus(NKikimrScheme::StatusSuccess);
        desc.SetPathOwnerId(owner);
        desc.SetPathId(pathId.LocalPathId);
        desc.SetPath(path);

        return desc;
    }

    TVector<TUpdateAck::TPtr> GetAcksRequiredForQuorum(
        std::deque<TUpdateAck::TPtr>& blockedAcks,
        THashMap<TActorId, TActorId>& populatorToReplicaMap,
        const TVector<TStateStorageInfo::TRingGroup>& ringGroups
    ) {
        TVector<TUpdateAck::TPtr> requiredAcks;
        TVector<ui32> ringGroupAcks(ringGroups.size(), 0);

        THashMap<TActorId, size_t> replicaToRingGroupMap;
        for (size_t i = 0; i < ringGroups.size(); ++i) {
            const auto& ringGroup = ringGroups[i];
            for (const auto& ring : ringGroup.Rings) {
                for (const auto& replica : ring.Replicas) {
                    replicaToRingGroupMap[replica] = i;
                }
            }
        }

        for (const auto& event : blockedAcks) {
            const auto& replica = populatorToReplicaMap.at(event->Sender);
            const size_t ringGroup = replicaToRingGroupMap.at(replica);
            if (ShouldIgnoreInQuorum(ringGroups[ringGroup]) || IsMajorityReached(ringGroups[ringGroup], ringGroupAcks[ringGroup])) {
                // not required for quorum
                continue;
            }
            ringGroupAcks[ringGroup]++;
            requiredAcks.emplace_back(event);
        }

        return requiredAcks;
    }

    enum class EReconfiguration {
        None,
        Reorder,
        DuplicateAck,
    };

    void TestPopulatorQuorum(TVector<TStateStorageInfo::TRingGroup>&& ringGroupsConfiguration,
            EReconfiguration reconfiguration = EReconfiguration::None) {
        TTestBasicRuntime runtime;
        SetupMinimalRuntime(runtime, CreateCustomStateStorageSetupper(ringGroupsConfiguration, ReplicasInRingGroup));

        runtime.SetLogPriority(NKikimrServices::SCHEME_BOARD_POPULATOR, NLog::PRI_DEBUG);

        const TActorId edge = runtime.AllocateEdgeActor();
        constexpr ui64 owner = TTestTxConfig::SchemeShard;

        auto stateStorageInfo = GetStateStorageInfo(runtime);
        TVector<TActorId> replicas;
        for (const auto& ringGroup : stateStorageInfo->RingGroups) {
            if (ShouldIgnore(ringGroup)) {
                continue;
            }
            for (const auto& ring : ringGroup.Rings) {
                for (const auto& replica : ring.Replicas) {
                    replicas.emplace_back(replica);
                }
            }
        }
        Cerr << "replicas: " << JoinSeq(", ", replicas) << '\n';

        THashMap<TActorId, TActorId> replicaActorToServiceMap;
        for (const auto& replica : replicas) {
            replicaActorToServiceMap[runtime.GetLocalServiceId(replica)] = replica;
        }
        {
            Cerr << "replicaActorToServiceMap:\n";
            for (const auto& [actor, service] : replicaActorToServiceMap) {
                Cerr << "\tactor: " << actor << ", service: " << service << '\n';

            }
        }
        THashMap<TActorId, TActorId> populatorToReplicaMap;
        using THandshake = NInternalEvents::TEvHandshakeResponse;
        auto handshakeObserver = runtime.AddObserver<THandshake>([&](THandshake::TPtr& ev) {
            auto* replicaService = replicaActorToServiceMap.FindPtr(ev->Sender);
            if (replicaService && FindPtr(replicas, *replicaService)) {
                populatorToReplicaMap[ev->Recipient] = *replicaService;
            }
        });
        TWaitForFirstEvent<TEvStateStorage::TEvListSchemeBoardResult> initializationWaiter(runtime);
        constexpr ui64 generation = 1;
        const TActorId populator = runtime.Register(
            CreateSchemeBoardPopulator(owner, generation, {}, 0)
        );
        initializationWaiter.Wait(TDuration::Seconds(10));
        initializationWaiter.Stop();

        const TPathId pathId(owner, 100);
        const TString path = "/Root/TestPath";
        auto describeResult = MakeHolder<NSchemeShard::TEvSchemeShard::TEvDescribeSchemeResultBuilder>();
        describeResult->Record = CreateSamplePathDescription(owner, pathId, path);
        constexpr ui64 cookie = 12345;

        TBlockEvents<TUpdateAck> ackBlocker(runtime, [&](const TUpdateAck::TPtr& ev) {
            return ev->Recipient == populator && ev->Cookie == cookie;
        });
        runtime.Send(new IEventHandle(populator, edge, describeResult.Release(), 0, cookie));

        runtime.WaitFor("updates from replica populators", [&]() {
            return ackBlocker.size() == replicas.size();
        }, TDuration::Seconds(10));
        UNIT_ASSERT_VALUES_EQUAL(populatorToReplicaMap.size(), replicas.size());
        {
            Cerr << "populatorToReplicaMap:\n";
            for (const auto& [populator, replica] : populatorToReplicaMap) {
                Cerr << "\tpopulator: " << populator << ", replica: " << replica << '\n';

            }
        }

        // Keep blocking ACKs from configuration-triggered retries as well.
        auto requiredAcks = GetAcksRequiredForQuorum(ackBlocker, populatorToReplicaMap, stateStorageInfo->RingGroups);
        UNIT_ASSERT(!requiredAcks.empty());
        if (reconfiguration == EReconfiguration::DuplicateAck) {
            const auto& first = requiredAcks.front();
            for (size_t i = 0; i < ReplicasInRingGroup; ++i) {
                auto ack = MakeHolder<TUpdateAck>(owner, generation, pathId, first->Get()->Record.GetVersion());
                runtime.Send(new IEventHandle(populator, first->Sender, ack.Release(), 0, cookie));
            }
            UNIT_ASSERT_VALUES_EQUAL(CountEvents<TUpdateAck>(runtime, false, edge), 0);
        }
        // resend all required acks except the last one
        for (int i = 0; i + 1 < ssize(requiredAcks); ++i) {
            runtime.Send(requiredAcks[i].Release());
        }
        UNIT_ASSERT_VALUES_EQUAL(CountEvents<TUpdateAck>(runtime, false, edge), 0);
        if (reconfiguration == EReconfiguration::Reorder) {
            auto updated = MakeIntrusive<TStateStorageInfo>();
            updated->RingGroups = stateStorageInfo->RingGroups;
            Reverse(updated->RingGroups.begin(), updated->RingGroups.end());
            runtime.Send(IEventHandle::Create(populator, edge, NActors::NewEvent<TEvStateStorage::TEvListSchemeBoardResult>(updated)));
            UNIT_ASSERT_VALUES_EQUAL(CountEvents<TUpdateAck>(runtime, false, edge), 0);
        }
        ackBlocker.Stop();
        runtime.Send(requiredAcks.back().Release());

        auto mainAck = runtime.GrabEdgeEvent<TUpdateAck>(edge, TDuration::Seconds(10));
        UNIT_ASSERT_VALUES_EQUAL_C(mainAck->Sender, populator, mainAck->ToString());
        UNIT_ASSERT_VALUES_EQUAL_C(mainAck->Get()->GetPathId(), pathId, mainAck->ToString());
    }

    void TestPublicationAckDoesNotAdvanceFullSync(ui64 cookie) {
        TTestBasicRuntime runtime;
        SetupMinimalRuntime(runtime, CreateCustomStateStorageSetupper({{}}, ReplicasInRingGroup));
        const auto edge = runtime.AllocateEdgeActor();
        constexpr ui64 owner = TTestTxConfig::SchemeShard;
        const auto info = GetStateStorageInfo(runtime);
        const auto replica = runtime.GetLocalServiceId(info->RingGroups.front().Rings.front().Replicas.front());
        const TPathId batchEnd(owner, 100);
        TActorId child;
        auto handshakes = runtime.AddObserver<NInternalEvents::TEvHandshakeResponse>([&](auto& ev) {
            if (ev->Sender == replica) {
                child = ev->Recipient;
            }
        });
        // Delay this child's description request while a publication from
        // another sender reaches the parent first. Hold its later messages
        // too, preserving the child-to-parent FIFO order.
        TBlockEvents<NInternalEvents::TEvRequestDescribe> descriptionsPending(runtime, [&](const auto& ev) {
            return ev->Sender == child && ev->Get()->PathId.OwnerId == owner && ev->Get()->PathId.LocalPathId >= batchEnd.LocalPathId;
        });
        TBlockEvents<TUpdateAck> childAcks(runtime, [&](const TUpdateAck::TPtr& ev) {
            return ev->Sender == child;
        });
        size_t nextBatchRequests = 0;
        auto requests = runtime.AddObserver<NInternalEvents::TEvRequestDescribe>([&](auto& ev) {
            if (ev->Sender == child && ev->Get()->PathId == batchEnd.NextId()) {
                ++nextBatchRequests;
            }
        });
        std::vector<std::pair<TPathId, TTwoPartDescription>> descriptions;
        for (ui64 id = 1; id <= 101; ++id) {
            const TPathId pathId(owner, id);
            auto desc = GenerateDescribe(TStringBuilder() << "/Root/Path" << id, pathId, 1);
            desc.SetStatus(NKikimrScheme::StatusSuccess);
            descriptions.emplace_back(pathId, TTwoPartDescription("", std::move(desc)));
        }
        const auto populator = runtime.Register(CreateSchemeBoardPopulator(owner, 1, std::move(descriptions), 102));
        runtime.WaitFor("description of the last path in the batch", [&] { return descriptionsPending.size() == 1; }, TDuration::Seconds(10));
        UNIT_ASSERT_VALUES_EQUAL(nextBatchRequests, 0);
        UNIT_ASSERT_VALUES_EQUAL(descriptionsPending.front()->Get()->PathId, batchEnd);
        const auto monEdge = runtime.AllocateEdgeActor();
        runtime.Send(new IEventHandle(child, monEdge, new TSchemeBoardMonEvents::TEvInfoRequest(100)));
        auto state = runtime.GrabEdgeEvent<TSchemeBoardMonEvents::TEvInfoResponse>(monEdge);
        const auto& cursor = state->Get()->Record.GetReplicaPopulatorResponse().GetCurPathId();
        UNIT_ASSERT_VALUES_EQUAL(cursor.GetOwnerId(), owner);
        UNIT_ASSERT_VALUES_EQUAL(cursor.GetLocalPathId(), batchEnd.LocalPathId);
        bool publicationAckSeen = false;
        auto publicationAcks = runtime.AddObserver<TUpdateAck>([&](TUpdateAck::TPtr& ev) {
            if (ev->Recipient == child && ev->Get()->GetPathId() == batchEnd && ev->Get()->Record.GetVersion() == 2) {
                publicationAckSeen = true;
            }
        });
        auto desc = MakeHolder<NSchemeShard::TEvSchemeShard::TEvDescribeSchemeResultBuilder>();
        desc->Record = GenerateDescribe("/Root/Path100", batchEnd, 2);
        desc->Record.SetStatus(NKikimrScheme::StatusSuccess);
        runtime.Send(new IEventHandle(populator, edge, desc.Release(), 0, cookie));
        auto ack = runtime.GrabEdgeEvent<TUpdateAck>(edge);
        UNIT_ASSERT_VALUES_EQUAL(ack->Cookie, cookie);
        runtime.WaitFor("live publication ACK at the synchronizing child", [&] { return publicationAckSeen; }, TDuration::Seconds(10));
        runtime.SimulateSleep(TDuration::Seconds(1));
        UNIT_ASSERT_VALUES_EQUAL_C(descriptionsPending.size(), 1,
            "a live update ACK must not request another description before the pending one returns");
        UNIT_ASSERT_VALUES_EQUAL_C(nextBatchRequests, 0,
            "a live update ACK must not advance full sync while that path is still being described");
        descriptionsPending.Stop().Unblock();
        childAcks.Stop().Unblock();
        runtime.WaitFor("next full-sync batch", [&] { return nextBatchRequests == 1; }, TDuration::Seconds(10));
        runtime.SimulateSleep(TDuration::Seconds(1));
        UNIT_ASSERT_VALUES_EQUAL(nextBatchRequests, 1);
    }

    Y_UNIT_TEST(ZeroCookiePublicationAckDoesNotAdvanceFullSync) {
        TestPublicationAckDoesNotAdvanceFullSync(0);
    }

    Y_UNIT_TEST(NonzeroCookiePublicationAckDoesNotAdvanceFullSync) {
        TestPublicationAckDoesNotAdvanceFullSync(12345);
    }

    void AssertPendingPublications(TTestBasicRuntime& runtime, TActorId child, TActorId edge, const TPathId& pathId,
            const TSet<std::pair<ui64, ui64>>& expected, size_t expectedPaths = Max<size_t>()) {
        runtime.Send(new IEventHandle(child, edge, new TSchemeBoardMonEvents::TEvInfoRequest(100)));
        auto response = runtime.GrabEdgeEvent<TSchemeBoardMonEvents::TEvInfoResponse>(edge);
        const auto& state = response->Get()->Record.GetReplicaPopulatorResponse();
        TSet<std::pair<ui64, ui64>> publications;
        size_t paths = 0;
        size_t cookies = 0;
        for (const auto* updates : {&state.GetUpdates(), &state.GetUpdatesRequested(), &state.GetUpdatesInFlight()}) {
            for (const auto& update : *updates) {
                ++paths;
                UNIT_ASSERT_VALUES_EQUAL(TPathId(update.GetPathId().GetOwnerId(), update.GetPathId().GetLocalPathId()), pathId);
                for (const auto& version : update.GetVersions()) {
                    for (ui64 cookie : version.GetTxIds()) {
                        ++cookies;
                        publications.emplace(version.GetVersion(), cookie);
                    }
                }
            }
        }
        UNIT_ASSERT_VALUES_EQUAL_C(cookies, expected.size(), state.ShortDebugString());
        UNIT_ASSERT_C(publications == expected, state.ShortDebugString());
        if (expectedPaths != Max<size_t>()) {
            UNIT_ASSERT_VALUES_EQUAL_C(paths, expectedPaths, state.ShortDebugString());
        }
    }

    void TestCompletedPublicationsDoNotAccumulate(bool offline) {
        TTestBasicRuntime runtime;
        SetupMinimalRuntime(runtime, CreateCustomStateStorageSetupper({{}}, ReplicasInRingGroup));
        const auto edge = runtime.AllocateEdgeActor();
        const auto monEdge = runtime.AllocateEdgeActor();
        constexpr ui64 owner = TTestTxConfig::SchemeShard;
        const TPathId pathId(owner, 100);
        const auto info = GetStateStorageInfo(runtime);
        const auto replica = runtime.GetLocalServiceId(info->RingGroups.front().Rings.front().Replicas.front());
        TActorId child;
        size_t committed = 0;
        auto commits = runtime.AddObserver<NInternalEvents::TEvCommitResponse>([&](auto&) { ++committed; });
        bool holdHandshake = offline;
        TBlockEvents<NInternalEvents::TEvHandshakeResponse> reconnect(runtime, [&](const auto& ev) {
            if (ev->Sender != replica) {
                return false;
            }
            child = ev->Recipient;
            return holdHandshake;
        });
        TBlockEvents<TUpdateAck> replicaAcks(runtime, [&](const auto& ev) {
            return ev->Sender == replica && ev->Recipient == child && ev->Get()->GetPathId() == pathId;
        });
        THashMap<ui64, ui64> completed;
        auto completions = runtime.AddObserver<TUpdateAck>([&](auto& ev) {
            if (ev->Recipient == edge) {
                UNIT_ASSERT_C(completed.emplace(ev->Cookie, ev->Get()->Record.GetVersion()).second,
                    "a publication must complete only once");
                ev.Reset();
            }
        });
        const auto populator = runtime.Register(CreateSchemeBoardPopulator(owner, 1, {}, 0));
        runtime.WaitFor("healthy replica children initialized", [&] {
            return committed == (offline ? 2 : 3) && (!offline || reconnect.size() == 1);
        }, TDuration::Seconds(10));
        UNIT_ASSERT(child);
        auto publish = [&](ui64 version, ui64 cookie, bool deletion = false) {
            auto desc = MakeHolder<NSchemeShard::TEvSchemeShard::TEvDescribeSchemeResultBuilder>();
            desc->Record = GenerateDescribe("/Root/TestPath", pathId, version);
            desc->Record.SetStatus(deletion ? NKikimrScheme::StatusPathDoesNotExist : NKikimrScheme::StatusSuccess);
            runtime.Send(new IEventHandle(populator, edge, desc.Release(), 0, cookie));
        };
        constexpr ui64 publicationsPerBatch = 256;
        TBlockEvents<TUpdateAck> quorumAcks(runtime, [&](const auto& ev) {
            return ev->Recipient == populator && ev->Cookie < publicationsPerBatch;
        });
        TSet<std::pair<ui64, ui64>> pending;
        for (ui64 cookie = 0; cookie < publicationsPerBatch; ++cookie) {
            publish(cookie + 1, cookie);
            pending.emplace(cookie + 1, cookie);
            runtime.WaitFor("blocked publication quorum", [&] { return quorumAcks.size() == 2 * (cookie + 1); }, TDuration::Seconds(10));
        }
        UNIT_ASSERT(completed.empty());
        AssertPendingPublications(runtime, child, monEdge, pathId, pending, 1);
        std::reverse(quorumAcks.begin(), quorumAcks.end());
        quorumAcks.Unblock(2);
        runtime.WaitFor("newest publication completed first", [&] { return completed.size() == 1; }, TDuration::Seconds(10));
        UNIT_ASSERT(completed.contains(publicationsPerBatch - 1));
        pending.erase({publicationsPerBatch, publicationsPerBatch - 1});
        runtime.SimulateSleep(TDuration::Seconds(1));
        AssertPendingPublications(runtime, child, monEdge, pathId, pending, 1);
        quorumAcks.Stop().Unblock();
        runtime.WaitFor("all publication quorums", [&] { return completed.size() == publicationsPerBatch; }, TDuration::Seconds(10));
        runtime.SimulateSleep(TDuration::Seconds(1));
        AssertPendingPublications(runtime, child, monEdge, pathId, {}, 1);
        if (!offline) {
            UNIT_ASSERT_VALUES_EQUAL(replicaAcks.front()->Get()->Record.GetVersion(), 1);
            replicaAcks.Unblock(1);
            runtime.SimulateSleep(TDuration::Seconds(1));
            AssertPendingPublications(runtime, child, monEdge, pathId, {}, 1);
        }

        constexpr ui64 unfinishedCookie = Max<ui64>();
        constexpr ui64 unfinishedVersion = publicationsPerBatch + 1;
        TBlockEvents<TUpdateAck> unfinishedAcks(runtime, [&](const auto& ev) {
            return ev->Recipient == populator && ev->Cookie == unfinishedCookie;
        });
        publish(unfinishedVersion, unfinishedCookie);
        runtime.WaitFor("unfinished publication ACKs", [&] { return unfinishedAcks.size() == 2; }, TDuration::Seconds(10));
        constexpr ui64 totalPublications = publicationsPerBatch + 4;
        for (ui64 cookie = publicationsPerBatch; cookie < totalPublications; ++cookie) {
            publish(cookie + 2, cookie, !offline && cookie + 1 == totalPublications);
            runtime.WaitFor("publication quorum", [&] { return completed.size() == cookie + 1; }, TDuration::Seconds(10));
        }
        runtime.SimulateSleep(TDuration::Seconds(1));
        AssertPendingPublications(runtime, child, monEdge, pathId, {{unfinishedVersion, unfinishedCookie}}, 1);
        unfinishedAcks.Stop();
        runtime.Send(unfinishedAcks.front().Release(), 0, true);
        if (!offline) {
            holdHandshake = true;
            runtime.EnableScheduleForActor(child, true);
            runtime.Send(IEventHandle::Create(child, replica, NActors::NewEvent<TEvInterconnect::TEvNodeDisconnected>(replica.NodeId())));
            runtime.WaitFor("reconnect handshake", [&] { return reconnect.size() == 1; }, TDuration::Seconds(10));
        }
        replicaAcks.clear();
        reconnect.Stop().Unblock();
        runtime.WaitFor("catch-up ACKs", [&] { return !replicaAcks.empty(); }, TDuration::Seconds(10));
        runtime.SimulateSleep(TDuration::Seconds(1));
        UNIT_ASSERT(!completed.contains(unfinishedCookie));
        AssertPendingPublications(runtime, child, monEdge, pathId, {{unfinishedVersion, unfinishedCookie}}, 1);
        replicaAcks.Stop().Unblock();
        runtime.WaitFor("unfinished publication completed by the recovered child", [&] {
            return completed.contains(unfinishedCookie);
        }, TDuration::Seconds(10));
        UNIT_ASSERT_VALUES_EQUAL(completed.at(unfinishedCookie), unfinishedVersion);
        runtime.SimulateSleep(TDuration::Seconds(1));
        AssertPendingPublications(runtime, child, monEdge, pathId, {}, 0);
        const auto subscriber = runtime.AllocateEdgeActor();
        runtime.Send(new IEventHandle(replica, subscriber, new NInternalEvents::TEvSubscribe(pathId, owner)));
        auto notify = runtime.GrabEdgeEvent<NInternalEvents::TEvNotify>(subscriber);
        UNIT_ASSERT_VALUES_EQUAL(notify->Get()->GetRecord().GetIsDeletion(), !offline);
        if (offline) {
            UNIT_ASSERT_VALUES_EQUAL(notify->Get()->GetRecord().GetVersion(), totalPublications + 1);
        }
    }

    Y_UNIT_TEST(CompletedPublicationsDoNotAccumulateDuringHandshake) {
        TestCompletedPublicationsDoNotAccumulate(true);
    }

    Y_UNIT_TEST(CompletedPublicationsDoNotAccumulateWithoutReplicaAcks) {
        TestCompletedPublicationsDoNotAccumulate(false);
    }

    Y_UNIT_TEST(ReplayedPublicationCleansPreviousRecipientsAndVersions) {
        TTestBasicRuntime runtime;
        TStateStorageInfo::TRingGroup group{};
        group.NToSelect = 3;
        constexpr size_t replicaCount = 7;
        SetupMinimalRuntime(runtime, CreateCustomStateStorageSetupper({group}, replicaCount));
        const auto edge = runtime.AllocateEdgeActor();
        const auto monEdge = runtime.AllocateEdgeActor();
        constexpr ui64 owner = TTestTxConfig::SchemeShard;
        const TPathId pathId(owner, 100);
        const auto original = GetStateStorageInfo(runtime);
        auto current = MakeIntrusive<TStateStorageInfo>();
        current->RingGroups = original->RingGroups;
        auto& rings = current->RingGroups.front().Rings;
        std::rotate(rings.begin(), rings.begin() + 1, rings.end());
        auto select = [&](const TStateStorageInfo& config, ui64 key) {
            TStateStorageInfo::TSelection selection;
            config.SelectReplicas(key, &selection, 0);
            return THashSet<TActorId>(selection.begin(), selection.end());
        };
        const auto oldSelection = select(*original, GetSchemeBoardSelectionKey(pathId));
        const auto newSelection = select(*current, GetSchemeBoardSelectionKey(pathId));
        UNIT_ASSERT(oldSelection != newSelection);
        TString path;
        for (size_t i = 0; i != 1000; ++i) {
            path = TStringBuilder() << "/Root/TestPath" << i;
            if (select(*original, GetSchemeBoardSelectionKey(path)) == oldSelection) {
                break;
            }
        }
        UNIT_ASSERT(select(*original, GetSchemeBoardSelectionKey(path)) == oldSelection);
        UNIT_ASSERT(select(*current, GetSchemeBoardSelectionKey(path)) == newSelection);
        THashMap<TActorId, TActorId> actorToService;
        for (const auto& ring : original->RingGroups.front().Rings) {
            for (const auto& replica : ring.Replicas) {
                actorToService[runtime.GetLocalServiceId(replica)] = replica;
            }
        }
        THashMap<TActorId, TActorId> childToService;
        auto handshakes = runtime.AddObserver<NInternalEvents::TEvHandshakeResponse>([&](auto& ev) {
            childToService[ev->Recipient] = actorToService.at(ev->Sender);
        });
        size_t committed = 0;
        auto commits = runtime.AddObserver<NInternalEvents::TEvCommitResponse>([&](auto&) { ++committed; });
        const auto populator = runtime.Register(CreateSchemeBoardPopulator(owner, 1, {}, 0));
        runtime.WaitFor("all replica children initialized", [&] { return committed == replicaCount; }, TDuration::Seconds(10));
        TBlockEvents<TUpdateAck> replicaAcks(runtime, [&](const auto& ev) {
            return actorToService.contains(ev->Sender) && ev->Get()->GetPathId() == pathId;
        });
        TSet<std::pair<ui64, ui64>> completed;
        auto completions = runtime.AddObserver<TUpdateAck>([&](auto& ev) {
            if (ev->Recipient == edge) {
                UNIT_ASSERT_C(completed.emplace(ev->Cookie, ev->Get()->Record.GetVersion()).second,
                    "each version of a publication must complete only once");
                ev.Reset();
            }
        });
        auto publish = [&](ui64 version, ui64 cookie) {
            auto desc = MakeHolder<NSchemeShard::TEvSchemeShard::TEvDescribeSchemeResultBuilder>();
            desc->Record = GenerateDescribe(path, pathId, version);
            desc->Record.SetStatus(NKikimrScheme::StatusSuccess);
            runtime.Send(new IEventHandle(populator, edge, desc.Release(), 0, cookie));
        };
        constexpr ui64 cookie = 12345;
        publish(1, cookie);
        runtime.WaitFor("first version ACKs", [&] { return replicaAcks.size() == 3; }, TDuration::Seconds(10));
        publish(2, cookie);
        runtime.WaitFor("second version ACKs", [&] { return replicaAcks.size() == 6; }, TDuration::Seconds(10));
        replicaAcks.Unblock(2);
        runtime.WaitFor("first version quorum", [&] { return completed.size() == 1; }, TDuration::Seconds(10));
        UNIT_ASSERT(completed.contains({cookie, 1}));
        runtime.SimulateSleep(TDuration::Seconds(1));
        for (const auto& [child, replica] : childToService) {
            if (oldSelection.contains(replica)) {
                AssertPendingPublications(runtime, child, monEdge, pathId, {{2, cookie}}, 1);
            }
        }
        publish(3, cookie + 1);
        runtime.WaitFor("latest description ACKs", [&] { return replicaAcks.size() == 7; }, TDuration::Seconds(10));
        size_t replayed = 0;
        auto updates = runtime.AddObserver<NInternalEvents::TEvUpdate>([&](auto& ev) {
            if (ev->Sender == populator) {
                ++replayed;
                UNIT_ASSERT_VALUES_EQUAL(NSchemeBoard::GetPathVersion(ev->Get()->GetRecord()), 3);
            }
        });
        runtime.Send(IEventHandle::Create(populator, edge, NActors::NewEvent<TEvStateStorage::TEvListSchemeBoardResult>(current)));
        runtime.WaitFor("both pending cookies replayed to the new selection", [&] {
            return replayed == 2 * newSelection.size();
        }, TDuration::Seconds(10));
        runtime.SimulateSleep(TDuration::Seconds(1));
        replicaAcks.Stop();
        size_t released = 0;
        for (auto& ack : replicaAcks) {
            if (ack->Get()->Record.GetVersion() == 3 && newSelection.contains(actorToService.at(ack->Sender)) && released < 2) {
                runtime.Send(ack.Release(), 0, true);
                ++released;
            }
        }
        UNIT_ASSERT_VALUES_EQUAL(released, 2);
        runtime.WaitFor("remaining publication versions completed", [&] { return completed.size() == 3; }, TDuration::Seconds(10));
        UNIT_ASSERT(completed.contains({cookie, 2}));
        UNIT_ASSERT(completed.contains({cookie + 1, 3}));
        runtime.SimulateSleep(TDuration::Seconds(1));
        for (const auto& [child, _] : childToService) {
            AssertPendingPublications(runtime, child, monEdge, pathId, {});
        }
    }

    Y_UNIT_TEST(PublicationCookiesSurviveReconnectMerge) {
        TTestBasicRuntime runtime;
        SetupMinimalRuntime(runtime, CreateCustomStateStorageSetupper({{}}, 1));
        const auto edge = runtime.AllocateEdgeActor();
        constexpr ui64 owner = TTestTxConfig::SchemeShard;
        constexpr ui64 generation = 1;
        const TPathId pathId(owner, 100);
        const auto info = GetStateStorageInfo(runtime);
        const auto replica = runtime.GetLocalServiceId(info->RingGroups.front().Rings.front().Replicas.front());

        TActorId child;
        auto handshakes = runtime.AddObserver<NInternalEvents::TEvHandshakeResponse>([&](auto& ev) {
            if (ev->Sender == replica) {
                child = ev->Recipient;
            }
        });
        size_t committed = 0;
        auto commits = runtime.AddObserver<NInternalEvents::TEvCommitResponse>([&](auto& ev) {
            if (ev->Sender == replica) {
                ++committed;
            }
        });
        const auto populator = runtime.Register(CreateSchemeBoardPopulator(owner, generation, {}, 0));
        runtime.WaitFor("replica child initialization", [&] { return child && committed == 1; }, TDuration::Seconds(10));
        runtime.EnableScheduleForActor(child, true);

        bool blockFirstAck = true;
        TBlockEvents<TUpdateAck> oldAck(runtime, [&](const TUpdateAck::TPtr& ev) {
            if (blockFirstAck && ev->Sender == replica && ev->Recipient == child && ev->Get()->GetPathId() == pathId) {
                blockFirstAck = false;
                return true;
            }
            return false;
        });
        auto publish = [&](ui64 version, ui64 cookie) {
            auto desc = MakeHolder<NSchemeShard::TEvSchemeShard::TEvDescribeSchemeResultBuilder>();
            desc->Record = GenerateDescribe("/Root/TestPath", pathId, version);
            desc->Record.SetStatus(NKikimrScheme::StatusSuccess);
            runtime.Send(new IEventHandle(populator, edge, desc.Release(), 0, cookie));
        };

        constexpr ui64 firstCookie = 12345;
        constexpr ui64 secondCookie = 12346;
        publish(1, firstCookie);
        runtime.WaitFor("first publication reaches replica", [&] { return oldAck.size() == 1; }, TDuration::Seconds(10));

        TBlockEvents<NInternalEvents::TEvHandshakeResponse> reconnect(runtime, [&](const auto& ev) {
            return ev->Sender == replica && ev->Recipient == child;
        });
        runtime.Send(IEventHandle::Create(child, replica, NActors::NewEvent<TEvInterconnect::TEvNodeDisconnected>(replica.NodeId())));
        runtime.WaitFor("reconnect handshake", [&] { return reconnect.size() == 1; }, TDuration::Seconds(10));

        bool secondQueued = false;
        auto updates = runtime.AddObserver<NInternalEvents::TEvUpdate>([&](auto& ev) {
            if (ev->Recipient == child && ev->Get()->GetPathId() == pathId) {
                const auto& record = static_cast<NInternalEvents::TEvUpdateBuilder*>(ev->Get())->Record;
                secondQueued = GetPathVersion(record) == 2;
            }
        });
        publish(2, secondCookie);
        runtime.WaitFor("second publication queued during reconnect", [&] { return secondQueued; }, TDuration::Seconds(10));

        reconnect.Stop().Unblock();
        TSet<ui64> cookies;
        for (size_t i = 0; i != 2; ++i) {
            auto ack = runtime.GrabEdgeEvent<TUpdateAck>(edge, TDuration::Seconds(10));
            UNIT_ASSERT_VALUES_EQUAL(ack->Get()->GetPathId(), pathId);
            cookies.insert(ack->Cookie);
        }
        UNIT_ASSERT_VALUES_EQUAL(cookies.size(), 2);
        UNIT_ASSERT(cookies.contains(firstCookie));
        UNIT_ASSERT(cookies.contains(secondCookie));

        oldAck.Stop().Unblock();
        UNIT_ASSERT_VALUES_EQUAL_C(CountEvents<TUpdateAck>(runtime, false, edge), 0,
            "the stale pre-reconnect ACK must not complete either publication twice");
    }

    void TestPublicationSurvivesReplicaReplacement(bool deletion, bool deleteAfterPublication = false) {
        TTestBasicRuntime runtime;
        SetupMinimalRuntime(runtime, CreateCustomStateStorageSetupper({{}, {}}, ReplicasInRingGroup));
        const auto edge = runtime.AllocateEdgeActor();
        const auto monEdge = runtime.AllocateEdgeActor();
        const auto info = GetStateStorageInfo(runtime);
        auto original = MakeIntrusive<TStateStorageInfo>();
        original->RingGroups.push_back(info->RingGroups[0]);
        auto replacement = MakeIntrusive<TStateStorageInfo>();
        replacement->RingGroups.push_back(info->RingGroups[1]);
        THashSet<TActorId> newReplicaActors;
        for (const auto& ring : replacement->RingGroups.front().Rings) {
            for (const auto& replica : ring.Replicas) {
                newReplicaActors.insert(runtime.GetLocalServiceId(replica));
            }
        }
        TActorId populator;
        auto configObserver = runtime.AddObserver<TEvStateStorage::TEvListSchemeBoardResult>([&](auto& ev) {
            if (ev->Recipient == populator) {
                ev->Get()->Info = original;
            }
        });
        constexpr ui64 owner = TTestTxConfig::SchemeShard;
        const TPathId pathId(owner, 100);
        TWaitForFirstEvent<TEvStateStorage::TEvListSchemeBoardResult> initialized(runtime);
        populator = runtime.Register(CreateSchemeBoardPopulator(owner, 1, {}, 0));
        initialized.Wait(TDuration::Seconds(10));
        initialized.Stop();
        auto publish = [&](ui64 cookie, bool remove) {
            auto desc = MakeHolder<NSchemeShard::TEvSchemeShard::TEvDescribeSchemeResultBuilder>();
            desc->Record = GenerateDescribe("/Root/TestPath", pathId, remove ? 2 : 1);
            desc->Record.SetStatus(remove ? NKikimrScheme::StatusPathDoesNotExist : NKikimrScheme::StatusSuccess);
            runtime.Send(new IEventHandle(populator, edge, desc.Release(), 0, cookie));
        };
        if (deletion) {
            publish(10, false);
            auto ack = runtime.GrabEdgeEvent<TUpdateAck>(edge);
            UNIT_ASSERT_VALUES_EQUAL(ack->Cookie, 10);
        }
        constexpr ui64 cookie = 12345;
        TBlockEvents<TUpdateAck> oldAcks(runtime, [&](const TUpdateAck::TPtr& ev) {
            return ev->Recipient == populator && (ev->Cookie == cookie || ev->Cookie == cookie + 1);
        });
        publish(cookie, deletion);
        runtime.WaitFor("original publication ACKs", [&] { return oldAcks.size() == 3; }, TDuration::Seconds(10));
        if (deleteAfterPublication) {
            publish(cookie + 1, true);
            runtime.WaitFor("deletion ACKs", [&] { return oldAcks.size() == 6; }, TDuration::Seconds(10));
        }
        configObserver.Remove();
        TBlockEvents<NInternalEvents::TEvHandshakeResponse> newHandshakes(runtime, [&](const auto& ev) {
            return newReplicaActors.contains(ev->Sender);
        });
        runtime.Send(IEventHandle::Create(populator, edge, NActors::NewEvent<TEvStateStorage::TEvListSchemeBoardResult>(replacement)));
        runtime.WaitFor("replacement replica handshakes", [&] { return newHandshakes.size() == 3; }, TDuration::Seconds(10));
        oldAcks.Stop().Unblock();
        UNIT_ASSERT_VALUES_EQUAL_C(CountEvents<TUpdateAck>(runtime, false, edge), 0,
            "ACKs from removed replica incarnations must not complete the publication");
        size_t committed = 0;
        auto commits = runtime.AddObserver<NInternalEvents::TEvCommitResponse>([&](auto& ev) {
            if (newReplicaActors.contains(ev->Sender)) {
                ++committed;
            }
        });
        newHandshakes.Stop().Unblock();
        runtime.WaitFor("replacement replicas fully synchronized", [&] { return committed == 3; }, TDuration::Seconds(10));
        UNIT_ASSERT_VALUES_EQUAL_C(CountEvents<TUpdateAck>(runtime, false, edge), deleteAfterPublication ? 2 : 1,
            "publication must finish on the new replica configuration without a client retry");
        runtime.Send(new IEventHandle(populator, monEdge, new TSchemeBoardMonEvents::TEvInfoRequest(100)));
        auto response = runtime.GrabEdgeEvent<TSchemeBoardMonEvents::TEvInfoResponse>(monEdge);
        UNIT_ASSERT_VALUES_EQUAL(response->Get()->Record.GetPopulatorResponse().UpdateAcksSize(), 0);
    }

    Y_UNIT_TEST(PublicationSurvivesReplicaReplacement) {
        TestPublicationSurvivesReplicaReplacement(false);
    }

    Y_UNIT_TEST(DeletionSurvivesReplicaReplacement) {
        TestPublicationSurvivesReplicaReplacement(true);
    }

    Y_UNIT_TEST(UpdateThenDeletionSurvivesReplicaReplacement) {
        TestPublicationSurvivesReplicaReplacement(false, true);
    }

    void TestReplayUsesCurrentDescriptionPath(bool replaceReplicas) {
        TTestBasicRuntime runtime;
        TStateStorageInfo::TRingGroup group{};
        group.NToSelect = 3;
        constexpr size_t replicaCount = 7;
        SetupMinimalRuntime(runtime, CreateCustomStateStorageSetupper({group, group}, replicaCount));
        const auto edge = runtime.AllocateEdgeActor();
        const auto monEdge = runtime.AllocateEdgeActor();
        const auto info = GetStateStorageInfo(runtime);
        auto original = MakeIntrusive<TStateStorageInfo>();
        original->RingGroups.push_back(info->RingGroups[0]);
        auto replacement = MakeIntrusive<TStateStorageInfo>();
        replacement->RingGroups.push_back(info->RingGroups[1]);
        const auto current = replaceReplicas ? replacement : original;
        constexpr ui64 owner = TTestTxConfig::SchemeShard;
        const TPathId pathId(owner, 100);
        THashMap<TActorId, TActorId> actorToService;
        for (const auto& ringGroup : info->RingGroups) {
            for (const auto& ring : ringGroup.Rings) {
                for (const auto& replica : ring.Replicas) {
                    actorToService[runtime.GetLocalServiceId(replica)] = replica;
                }
            }
        }
        THashMap<TActorId, TActorId> childToService;
        auto handshakes = runtime.AddObserver<NInternalEvents::TEvHandshakeResponse>([&](auto& ev) {
            childToService[ev->Recipient] = actorToService.at(ev->Sender);
        });
        size_t committed = 0;
        auto commits = runtime.AddObserver<NInternalEvents::TEvCommitResponse>([&](auto&) { ++committed; });
        TActorId populator;
        auto configObserver = runtime.AddObserver<TEvStateStorage::TEvListSchemeBoardResult>([&](auto& ev) {
            if (ev->Recipient == populator) {
                ev->Get()->Info = original;
            }
        });
        populator = runtime.Register(CreateSchemeBoardPopulator(owner, 1, {}, 0));
        runtime.WaitFor("all original replica children initialized", [&] { return committed == replicaCount; }, TDuration::Seconds(10));
        UNIT_ASSERT_VALUES_EQUAL(childToService.size(), replicaCount);
        configObserver.Remove();
        auto select = [&](const TStateStorageInfo& config, ui64 key) {
            TStateStorageInfo::TSelection selection;
            config.SelectReplicas(key, &selection, 0);
            return THashSet<TActorId>(selection.begin(), selection.end());
        };
        auto overlap = [](const auto& lhs, const auto& rhs) {
            size_t count = 0;
            for (const auto& replica : lhs) {
                count += rhs.contains(replica);
            }
            return count;
        };
        const auto idSelection = select(*current, GetSchemeBoardSelectionKey(pathId));
        TString newPath;
        THashSet<TActorId> newSelection;
        for (size_t i = 0; i != 1000; ++i) {
            newPath = TStringBuilder() << "/Root/NewPath" << i;
            newSelection = select(*current, GetSchemeBoardSelectionKey(newPath));
            if (newSelection == idSelection) {
                break;
            }
        }
        UNIT_ASSERT_C(newSelection == idSelection, "the new path and PathId must select the same replicas");
        TString oldPath;
        THashSet<TActorId> oldPathSelection;
        for (size_t i = 0; i != 1000; ++i) {
            oldPath = TStringBuilder() << "/Root/OldPath" << i;
            oldPathSelection = select(*current, GetSchemeBoardSelectionKey(oldPath));
            if (overlap(oldPathSelection, newSelection) < 2) {
                break;
            }
        }
        UNIT_ASSERT_C(overlap(oldPathSelection, newSelection) < 2,
            "all current destinations must be insufficient for the old path quorum");
        const auto originalIdSelection = select(*original, GetSchemeBoardSelectionKey(pathId));
        const auto originalOldPathSelection = select(*original, GetSchemeBoardSelectionKey(oldPath));
        UNIT_ASSERT(overlap(originalOldPathSelection, originalIdSelection) < 2);
        auto oldSelection = originalOldPathSelection;
        oldSelection.insert(originalIdSelection.begin(), originalIdSelection.end());
        const auto originalNewSelection = select(*original, GetSchemeBoardSelectionKey(newPath));
        UNIT_ASSERT(originalNewSelection == originalIdSelection);
        auto publish = [&](const TString& path, ui64 version, ui64 cookie) {
            auto desc = MakeHolder<NSchemeShard::TEvSchemeShard::TEvDescribeSchemeResultBuilder>();
            desc->Record = GenerateDescribe(path, pathId, version);
            desc->Record.SetStatus(NKikimrScheme::StatusSuccess);
            runtime.Send(new IEventHandle(populator, edge, desc.Release(), 0, cookie));
        };
        constexpr ui64 oldCookie = 12345;
        THashMap<ui64, ui64> completed;
        auto completions = runtime.AddObserver<TUpdateAck>([&](auto& ev) {
            if (ev->Recipient == edge) {
                UNIT_ASSERT_C(completed.emplace(ev->Cookie, ev->Get()->Record.GetVersion()).second,
                    "a publication must complete only once");
                ev.Reset();
            }
        });
        TBlockEvents<TUpdateAck> oldAcks(runtime, [&](const auto& ev) {
            return ev->Recipient == populator && ev->Cookie == oldCookie;
        });
        publish(oldPath, 1, oldCookie);
        runtime.WaitFor("original publication ACKs", [&] { return oldAcks.size() == oldSelection.size(); }, TDuration::Seconds(10));
        oldAcks.Stop();
        TVector<TUpdateAck::TPtr> oldIdAcks;
        for (const auto& ev : oldAcks) {
            if (originalIdSelection.contains(childToService.at(ev->Sender))) {
                oldIdAcks.emplace_back(ev);
            }
        }
        UNIT_ASSERT_VALUES_EQUAL(oldIdAcks.size(), 3);
        // This is a quorum for the new route, but not for the old path.
        // Keep one more old-version ACK in flight across replay.
        runtime.Send(oldIdAcks[0].Release(), 0, /* viaActorSystem */ true);
        runtime.Send(oldIdAcks[1].Release(), 0, /* viaActorSystem */ true);
        runtime.SimulateSleep(TDuration::Seconds(1));
        UNIT_ASSERT(completed.empty());
        TBlockEvents<NInternalEvents::TEvUpdate> updates(runtime, [&](const auto& ev) {
            return ev->Sender == populator;
        });
        publish(newPath, 2, oldCookie + 1);
        runtime.WaitFor("new publication", [&] { return updates.size() == originalNewSelection.size(); }, TDuration::Seconds(10));
        runtime.Send(IEventHandle::Create(populator, edge, NActors::NewEvent<TEvStateStorage::TEvListSchemeBoardResult>(current)));
        const auto expectedCommits = replaceReplicas ? 2 * replicaCount : replicaCount;
        runtime.WaitFor("replay to the current replica children", [&] {
            return committed == expectedCommits && updates.size() == originalNewSelection.size() + 2 * newSelection.size();
        }, TDuration::Seconds(10));
        const auto delayedAckSender = oldIdAcks[2]->Sender;
        THashMap<ui64, THashSet<TActorId>> replayedTo;
        size_t freshAckIndex = updates.size();
        for (size_t i = 0; i < updates.size(); ++i) {
            const auto& ev = updates[i];
            UNIT_ASSERT_VALUES_EQUAL(ev->Get()->GetPath(), newPath);
            UNIT_ASSERT_VALUES_EQUAL(ev->Get()->GetPathId(), pathId);
            UNIT_ASSERT_VALUES_EQUAL(NSchemeBoard::GetPathVersion(ev->Get()->GetRecord()), 2);
            if (i < originalNewSelection.size()) {
                UNIT_ASSERT_VALUES_EQUAL(ev->Cookie, oldCookie + 1);
                UNIT_ASSERT(originalNewSelection.contains(childToService.at(ev->Recipient)));
            } else {
                UNIT_ASSERT(ev->Cookie == oldCookie || ev->Cookie == oldCookie + 1);
                replayedTo[ev->Cookie].insert(childToService.at(ev->Recipient));
                if (ev->Cookie == oldCookie && ev->Recipient != delayedAckSender && freshAckIndex == updates.size()) {
                    freshAckIndex = i;
                }
            }
        }
        UNIT_ASSERT_C(replayedTo.at(oldCookie) == newSelection && replayedTo.at(oldCookie + 1) == newSelection,
            "replay of the latest description must use that description's current path for routing");
        runtime.Send(oldIdAcks[2].Release(), 0, /* viaActorSystem */ true);
        runtime.SimulateSleep(TDuration::Seconds(1));
        UNIT_ASSERT_C(!completed.contains(oldCookie),
            "a delayed ACK of the old path must not complete the new route's quorum");
        // Changing the path for the same PathId exercises the parent routing contract.
        // Real replicas retain an immutable path/PathId association, so keep these
        // updates blocked and acknowledge them as their actual child recipients.
        auto acknowledge = [&](const auto& ev) {
            const auto& record = ev->Get()->GetRecord();
            auto ack = new TUpdateAck(record.GetOwner(), record.GetGeneration(), ev->Get()->GetPathId(),
                NSchemeBoard::GetPathVersion(record));
            runtime.Send(new IEventHandle(ev->Sender, ev->Recipient, ack, 0, ev->Cookie),
                0, /* viaActorSystem */ true);
        };
        UNIT_ASSERT(freshAckIndex != updates.size());
        acknowledge(updates[freshAckIndex]);
        runtime.SimulateSleep(TDuration::Seconds(1));
        UNIT_ASSERT_C(!completed.contains(oldCookie),
            "ACKs accumulated for the old path must not substitute for fresh replay ACKs");
        for (const auto& ev : updates) {
            if (newSelection.contains(childToService.at(ev->Recipient))) {
                acknowledge(ev);
            }
        }
        runtime.WaitFor("both publications completed", [&] { return completed.size() == 2; }, TDuration::Seconds(10));
        runtime.SimulateSleep(TDuration::Seconds(1));
        UNIT_ASSERT_VALUES_EQUAL(completed.size(), 2);
        UNIT_ASSERT_VALUES_EQUAL(completed.at(oldCookie), 1);
        UNIT_ASSERT_VALUES_EQUAL(completed.at(oldCookie + 1), 2);
        runtime.Send(new IEventHandle(populator, monEdge, new TSchemeBoardMonEvents::TEvInfoRequest(100)));
        auto response = runtime.GrabEdgeEvent<TSchemeBoardMonEvents::TEvInfoResponse>(monEdge);
        UNIT_ASSERT_VALUES_EQUAL(response->Get()->Record.GetPopulatorResponse().UpdateAcksSize(), 0);
    }

    Y_UNIT_TEST(ReplayUsesCurrentDescriptionPath) {
        TestReplayUsesCurrentDescriptionPath(false);
    }

    Y_UNIT_TEST(ReplaySurvivesPathAndReplicaReplacement) {
        TestReplayUsesCurrentDescriptionPath(true);
    }

    Y_UNIT_TEST(PathAndPathIdSelectionsRequireSeparateQuorums) {
        TTestBasicRuntime runtime;
        TStateStorageInfo::TRingGroup group{};
        group.NToSelect = 3;
        constexpr size_t replicaCount = 7;
        SetupMinimalRuntime(runtime, CreateCustomStateStorageSetupper({group}, replicaCount));

        const auto edge = runtime.AllocateEdgeActor();
        const auto info = GetStateStorageInfo(runtime);
        constexpr ui64 owner = TTestTxConfig::SchemeShard;
        const TPathId pathId(owner, 100);

        THashMap<TActorId, TActorId> actorToService;
        for (const auto& ring : info->RingGroups.front().Rings) {
            for (const auto& replica : ring.Replicas) {
                actorToService[runtime.GetLocalServiceId(replica)] = replica;
            }
        }
        THashMap<TActorId, TActorId> childToService;
        auto handshakes = runtime.AddObserver<NInternalEvents::TEvHandshakeResponse>([&](auto& ev) {
            childToService[ev->Recipient] = actorToService.at(ev->Sender);
        });
        size_t committed = 0;
        auto commits = runtime.AddObserver<NInternalEvents::TEvCommitResponse>([&](auto&) { ++committed; });
        const auto populator = runtime.Register(CreateSchemeBoardPopulator(owner, 1, {}, 0));
        runtime.WaitFor("all replica children initialized", [&] { return committed == replicaCount; }, TDuration::Seconds(10));
        UNIT_ASSERT_VALUES_EQUAL(childToService.size(), replicaCount);

        auto select = [&](ui64 key) {
            TStateStorageInfo::TSelection selection;
            info->SelectReplicas(key, &selection, 0);
            return THashSet<TActorId>(selection.begin(), selection.end());
        };
        const auto idSelection = select(GetSchemeBoardSelectionKey(pathId));
        TString path;
        THashSet<TActorId> pathSelection;
        size_t pathOnly = 0;
        for (size_t i = 0; i != 1000; ++i) {
            path = TStringBuilder() << "/Root/TestPath" << i;
            pathSelection = select(GetSchemeBoardSelectionKey(path));
            pathOnly = 0;
            for (const auto& replica : pathSelection) {
                pathOnly += !idSelection.contains(replica);
            }
            if (pathOnly >= 2) {
                break;
            }
        }
        UNIT_ASSERT_C(pathOnly >= 2, "test path must select a sufficiently different replica set");

        constexpr ui64 cookie = 12345;
        TBlockEvents<TUpdateAck> ackBlocker(runtime, [&](const TUpdateAck::TPtr& ev) {
            return ev->Recipient == populator && ev->Cookie == cookie;
        });
        auto desc = MakeHolder<NSchemeShard::TEvSchemeShard::TEvDescribeSchemeResultBuilder>();
        desc->Record = CreateSamplePathDescription(owner, pathId, path);
        runtime.Send(new IEventHandle(populator, edge, desc.Release(), 0, cookie));
        const size_t expectedAcks = idSelection.size() + pathOnly;
        runtime.WaitFor("ACKs from both selections", [&] { return ackBlocker.size() == expectedAcks; }, TDuration::Seconds(10));

        TVector<TUpdateAck::TPtr> pathOnlyAcks;
        TVector<TUpdateAck::TPtr> idAcks;
        for (const auto& ack : ackBlocker) {
            const auto& replica = childToService.at(ack->Sender);
            if (pathSelection.contains(replica) && !idSelection.contains(replica)) {
                pathOnlyAcks.emplace_back(ack);
            }
            if (idSelection.contains(replica)) {
                idAcks.emplace_back(ack);
            }
        }
        UNIT_ASSERT(pathOnlyAcks.size() >= 2);
        UNIT_ASSERT(idAcks.size() >= 2);
        runtime.Send(pathOnlyAcks[0].Release());
        runtime.Send(pathOnlyAcks[1].Release());
        UNIT_ASSERT_VALUES_EQUAL_C(CountEvents<TUpdateAck>(runtime, false, edge), 0,
            "a majority of the path selection must not substitute for the PathId selection quorum");

        runtime.Send(idAcks[0].Release());
        runtime.Send(idAcks[1].Release());
        auto mainAck = runtime.GrabEdgeEvent<TUpdateAck>(edge, TDuration::Seconds(10));
        UNIT_ASSERT_VALUES_EQUAL(mainAck->Get()->GetPathId(), pathId);
    }

    // The owner has paths 1 and 3, path 2 is deleted. The full sync of every replica must tell it to delete path 2,
    // the interval [2; 2] holding the one path.
    Y_UNIT_TEST(FullSyncDeletesOneIdGap) {
        TTestBasicRuntime runtime;
        SetupMinimalRuntime(runtime);
        const auto info = GetStateStorageInfo(runtime);
        size_t replicaCount = 0;
        for (const auto& ring : info->RingGroups.front().Rings) {
            replicaCount += ring.Replicas.size();
        }
        constexpr ui64 owner = TTestTxConfig::SchemeShard;

        size_t coveringGap = 0; // full sync updates deleting path 2
        auto updates = runtime.AddObserver<NInternalEvents::TEvUpdate>([&](auto& ev) {
            const auto& record = ev->Get()->GetRecord();
            if (record.HasDeletedLocalPathIds()) {
                const auto& deleted = record.GetDeletedLocalPathIds();
                coveringGap += deleted.GetBegin() <= 2 && 2 <= deleted.GetEnd();
            }
        });
        size_t committed = 0;
        auto commits = runtime.AddObserver<NInternalEvents::TEvCommitResponse>([&](auto&) { ++committed; });

        std::vector<std::pair<TPathId, TTwoPartDescription>> descriptions;
        for (ui64 id : {1, 3}) {
            const TPathId pathId(owner, id);
            auto desc = GenerateDescribe(TStringBuilder() << "/Root/Path" << id, pathId, 1);
            desc.SetStatus(NKikimrScheme::StatusSuccess);
            descriptions.emplace_back(pathId, TTwoPartDescription("", std::move(desc)));
        }
        runtime.Register(CreateSchemeBoardPopulator(owner, 1, std::move(descriptions), 4));
        runtime.WaitFor("full sync of every replica", [&] { return committed == replicaCount; }, TDuration::Seconds(10));
        UNIT_ASSERT_VALUES_EQUAL_C(coveringGap, replicaCount, "the full sync didn't delete path 2 on every replica");
    }

    void TestColdDeletionWithPathWaitsForReplicaQuorum(bool subscribeBeforeDeletion) {
        TTestBasicRuntime runtime;
        TStateStorageInfo::TRingGroup group{};
        group.NToSelect = ReplicasInRingGroup;
        SetupMinimalRuntime(runtime, CreateCustomStateStorageSetupper({group}, ReplicasInRingGroup));
        const auto edge = runtime.AllocateEdgeActor();
        constexpr ui64 owner = TTestTxConfig::SchemeShard;
        const TPathId pathId(owner, 100);
        const auto info = GetStateStorageInfo(runtime);
        THashSet<TActorId> replicaActors;
        for (const auto& ring : info->RingGroups.front().Rings) {
            for (const auto& replica : ring.Replicas) {
                replicaActors.insert(runtime.GetLocalServiceId(replica));
            }
        }
        UNIT_ASSERT_VALUES_EQUAL(replicaActors.size(), ReplicasInRingGroup);
        size_t committed = 0;
        auto commits = runtime.AddObserver<NInternalEvents::TEvCommitResponse>([&](auto& ev) {
            if (replicaActors.contains(ev->Sender)) {
                ++committed;
            }
        });
        const TActorId populator = runtime.Register(CreateSchemeBoardPopulator(owner, 1, {}, 0));
        runtime.WaitFor("all replicas initialized", [&] {
            return committed == ReplicasInRingGroup;
        }, TDuration::Seconds(10));
        commits.Remove();

        if (subscribeBeforeDeletion) {
            const auto subscriber = runtime.AllocateEdgeActor();
            for (const auto& replica : replicaActors) {
                runtime.Send(new IEventHandle(replica, subscriber, new NInternalEvents::TEvSubscribe(pathId, owner)));
                auto notify = runtime.GrabEdgeEvent<NInternalEvents::TEvNotify>(subscriber, TDuration::Seconds(10));
                UNIT_ASSERT_VALUES_EQUAL(notify->Sender, replica);
                const auto& record = notify->Get()->GetRecord();
                UNIT_ASSERT_VALUES_EQUAL(TPathId(record.GetPathOwnerId(), record.GetLocalPathId()), pathId);
                UNIT_ASSERT(record.GetIsDeletion());
                UNIT_ASSERT_VALUES_EQUAL(record.GetVersion(), 0);
            }
        }

        constexpr ui64 cookie = 12345;
        TBlockEvents<NInternalEvents::TEvUpdate> updates(runtime, [&](const auto& ev) {
            return ev->Sender == populator && ev->Cookie == cookie;
        });
        TBlockEvents<TUpdateAck> replicaAcks(runtime, [&](const auto& ev) {
            return replicaActors.contains(ev->Sender) && ev->Get()->GetPathId() == pathId;
        });
        TBlockEvents<TUpdateAck> mainAcks(runtime, [&](const auto& ev) {
            return ev->Recipient == edge && ev->Cookie == cookie;
        });

        auto deletion = MakeHolder<NSchemeShard::TEvSchemeShard::TEvDescribeSchemeResultBuilder>();
        deletion->Record = GenerateDescribe("/Root/TestPath", pathId, 2);
        deletion->Record.SetStatus(NKikimrScheme::StatusPathDoesNotExist);
        runtime.Send(new IEventHandle(populator, edge, deletion.Release(), 0, cookie));
        runtime.WaitFor("cold deletion routed to replicas", [&] {
            return updates.size() == ReplicasInRingGroup || !mainAcks.empty();
        }, TDuration::Seconds(10));

        UNIT_ASSERT_C(mainAcks.empty(),
            "a deletion replay with a routing path must not be acknowledged before replica quorum");
        UNIT_ASSERT_VALUES_EQUAL(updates.size(), ReplicasInRingGroup);
        mainAcks.Stop();
        updates.Stop().Unblock();
        runtime.WaitFor("cold deletion replica ACKs", [&] {
            return replicaAcks.size() == ReplicasInRingGroup;
        }, TDuration::Seconds(10));
        for (const auto& ack : replicaAcks) {
            UNIT_ASSERT_VALUES_EQUAL(ack->Get()->GetPathId(), pathId);
            UNIT_ASSERT_VALUES_EQUAL_C(ack->Get()->Record.GetVersion(), Max<ui64>(), ack->ToString());
        }
        UNIT_ASSERT_VALUES_EQUAL(CountEvents<TUpdateAck>(runtime, false, edge), 0);

        replicaAcks.Unblock(1);
        UNIT_ASSERT_VALUES_EQUAL_C(CountEvents<TUpdateAck>(runtime, false, edge), 0,
            "one replica ACK must not complete a deletion requiring two of three replicas");
        replicaAcks.Unblock(1);
        auto mainAck = runtime.GrabEdgeEvent<TUpdateAck>(edge, TDuration::Seconds(10));
        UNIT_ASSERT_VALUES_EQUAL(mainAck->Sender, populator);
        UNIT_ASSERT_VALUES_EQUAL(mainAck->Cookie, cookie);
        UNIT_ASSERT_VALUES_EQUAL(mainAck->Get()->GetPathId(), pathId);
        UNIT_ASSERT_VALUES_EQUAL(mainAck->Get()->Record.GetVersion(), Max<ui64>());
    }

    Y_UNIT_TEST(ColdDeletionWithPathWaitsForReplicaQuorum) {
        TestColdDeletionWithPathWaitsForReplicaQuorum(false);
    }

    Y_UNIT_TEST(ColdDeletionWithPathAfterSubscriptionWaitsForReplicaQuorum) {
        TestColdDeletionWithPathWaitsForReplicaQuorum(true);
    }

    Y_UNIT_TEST(PublishAndLookupAcrossRingIndexMigrationAndRollback) {
        TTestBasicRuntime runtime(2, false);
        SetupMinimalRuntime(runtime);
        const auto writer = runtime.AllocateEdgeActor();
        const auto reader = runtime.AllocateEdgeActor(1);
        const auto warden = runtime.AllocateEdgeActor();
        runtime.RegisterService(MakeBlobStorageNodeWardenID(runtime.GetNodeId(0)), warden);
        const auto timeout = TDuration::Seconds(10);

        const auto makeLayout = [&](bool ringIndex, ui32 offset) {
            NKikimrConfig::TStateStorageConfig layout;
            auto* group = layout.AddRingGroups();
            group->SetNToSelect(3);
            group->SetRingGroupActorIdOffset(offset);
            group->SetUseRingIndexForNodeSelection(ringIndex);
            for (ui32 i = 0; i < 3; ++i) {
                auto* ring = group->AddRing();
                ring->AddNode(runtime.GetNodeId(0));
                ring->AddNode(runtime.GetNodeId(1));
            }
            return layout;
        };
        auto current = makeLayout(false, 0);
        const auto legacy = BuildSchemeBoardInfo(current);
        const auto indexed = BuildSchemeBoardInfo(makeLayout(true, 4));
        TString path;
        for (ui32 i = 0; i < 100; ++i) {
            TString candidate = TStringBuilder() << "/Root/RingMigration" << i;
            TStateStorageInfo::TSelection oldRoute, newRoute;
            legacy->SelectReplicas(GetSchemeBoardSelectionKey(candidate), &oldRoute, 0);
            indexed->SelectReplicas(GetSchemeBoardSelectionKey(candidate), &newRoute, 0);
            // Require a change of physical node in a majority of the rings.
            ui32 changedNodes = 0;
            for (ui32 ring : xrange(oldRoute.Sz)) {
                changedNodes += oldRoute.SelectedReplicas[ring].NodeId() != newRoute.SelectedReplicas[ring].NodeId();
            }
            if (changedNodes >= 2) {
                path = candidate;
                break;
            }
        }
        UNIT_ASSERT(!path.empty());

        THashSet<TActorId> active;
        auto apply = [&](const NKikimrConfig::TStateStorageConfig& layout) {
            auto info = BuildSchemeBoardInfo(layout);
            THashSet<TActorId> next;
            ui32 index = 0;
            for (const auto& replica : info->SelectAllReplicas()) {
                const ui32 node = replica.NodeId() - runtime.GetNodeId(0);
                if (active.contains(replica)) {
                    runtime.Send(replica, node ? reader : writer,
                        new TEvStateStorage::TEvUpdateGroupConfig(nullptr, nullptr, info), node);
                } else {
                    const auto actor = runtime.Register(CreateSchemeBoardReplica(info, index), node);
                    runtime.RegisterService(replica, actor, node);
                }
                next.insert(replica);
                ++index;
            }
            for (ui32 node : xrange(runtime.GetNodeCount())) {
                runtime.Send(MakeStateStorageProxyID(), node ? reader : writer,
                    new TEvStateStorage::TEvUpdateGroupConfig(nullptr, nullptr, info), node);
            }
            for (const auto& replica : active) {
                if (!next.contains(replica)) {
                    const ui32 node = replica.NodeId() - runtime.GetNodeId(0);
                    const auto retired = runtime.GetActorSystem(node)->RegisterLocalService(replica, {});
                    UNIT_ASSERT(retired);
                    runtime.Send(retired, node ? reader : writer, new TEvents::TEvPoison, node);
                }
            }
            active = std::move(next);
        };
        apply(current);
        constexpr ui64 owner = TTestTxConfig::SchemeShard;
        const TPathId pathId(owner, 100);
        const auto populator = runtime.Register(CreateSchemeBoardPopulator(owner, 1, {}, 0));
        ui64 version = 0;
        auto publish = [&] {
            auto desc = MakeHolder<NSchemeShard::TEvSchemeShard::TEvDescribeSchemeResultBuilder>();
            desc->Record = GenerateDescribe(path, pathId, ++version);
            desc->Record.SetStatus(NKikimrScheme::StatusSuccess);
            runtime.Send(new IEventHandle(populator, writer, desc.Release(), 0, version), 0, true);
            auto ack = runtime.GrabEdgeEvent<TUpdateAck>(writer, timeout);
            UNIT_ASSERT(ack);
            UNIT_ASSERT_VALUES_EQUAL(ack->Cookie, version);
            UNIT_ASSERT_VALUES_EQUAL(ack->Get()->Record.GetVersion(), version);
        };
        auto lookup = [&] {
            const auto subscriber = runtime.Register(CreateSchemeBoardSubscriber(reader, path, owner), 1);
            auto update = runtime.GrabEdgeEvent<TSchemeBoardEvents::TEvNotifyUpdate>(reader, timeout);
            UNIT_ASSERT(update);
            UNIT_ASSERT_VALUES_EQUAL(update->Sender, subscriber);
            UNIT_ASSERT_VALUES_EQUAL(update->Get()->PathId, pathId);
            UNIT_ASSERT_VALUES_EQUAL(update->Get()->DescribeSchemeResult.GetPathDescription().GetSelf().GetPathVersion(), version);
            runtime.Send(subscriber, reader, new TEvents::TEvPoison, 1);
        };
        publish();
        lookup();

        auto migrate = [&](const NKikimrConfig::TStateStorageConfig& destination) {
            NKikimrBlobStorage::TStateStorageConfig from, to;
            *from.MutableSchemeBoardConfig() = current;
            *to.MutableSchemeBoardConfig() = destination;
            const auto heal = runtime.Register(new NStorage::TStateStorageSelfhealActor(warden, 1, TDuration::Seconds(1),
                std::move(from), std::move(to)));
            runtime.EnableScheduleForActor(heal, true);
            for (ui32 phase = 0; phase < 4; ++phase) {
                auto step = runtime.GrabEdgeEvent<NStorage::TEvNodeConfigInvokeOnRoot>(warden, timeout);
                UNIT_ASSERT(step);
                const auto& next = step->Get()->Record.GetReconfigStateStorage().GetSchemeBoardConfig();
                UNIT_ASSERT_VALUES_EQUAL(NConfig::ValidateStateStorageConfig("SchemeBoard", current, next), "");
                current = next;
                apply(current);
                lookup(); // The last acknowledged publication must already be readable in this phase.
                publish();
                lookup();
                auto reply = MakeHolder<NStorage::TEvNodeConfigInvokeOnRootResult>();
                reply->Record.SetStatus(NKikimrBlobStorage::TEvNodeConfigInvokeOnRootResult::OK);
                runtime.Send(new IEventHandle(heal, warden, reply.Release(), 0, step->Cookie));
            }
            auto completed = runtime.GrabEdgeEvent<NStorage::TEvNodeConfigInvokeOnRootResult>(warden, timeout);
            UNIT_ASSERT(completed);
            const auto& result = completed->Get()->Record;
            UNIT_ASSERT_C(result.GetStatus() == result.OK, result.DebugString());
            UNIT_ASSERT_VALUES_EQUAL(current.RingGroupsSize(), 1);
            UNIT_ASSERT_VALUES_EQUAL(current.GetRingGroups(0).GetUseRingIndexForNodeSelection(),
                destination.GetRingGroups(0).GetUseRingIndexForNodeSelection());
        };
        migrate(makeLayout(true, 4));
        migrate(makeLayout(false, 8));
    }

    Y_UNIT_TEST(OneRingGroup) {
        TestPopulatorQuorum({ {} });
    }

    Y_UNIT_TEST(TwoRingGroups) {
        TestPopulatorQuorum({ {.State = PRIMARY}, {.State = SYNCHRONIZED} });
    }

    Y_UNIT_TEST(ReorderRingGroupsDuringPublication) {
        TestPopulatorQuorum({ {.State = PRIMARY}, {.State = SYNCHRONIZED} }, EReconfiguration::Reorder);
    }

    Y_UNIT_TEST(DuplicateReplicaAckDoesNotReachQuorum) {
        TestPopulatorQuorum({ {} }, EReconfiguration::DuplicateAck);
    }

    Y_UNIT_TEST(OneDisconnectedRingGroup) {
        TestPopulatorQuorum({ {.State = PRIMARY}, {.State = DISCONNECTED} });
    }

    Y_UNIT_TEST(OneWriteOnlyRingGroup) {
        TestPopulatorQuorum({ {.State = PRIMARY}, {.State = PRIMARY, .WriteOnly = true} });
    }
}

} // NSchemeBoard
} // NKikimr
