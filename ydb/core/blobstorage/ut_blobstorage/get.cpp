#include <ydb/core/blobstorage/groupinfo/blobstorage_groupinfo_partlayout.h>
#include <ydb/core/blobstorage/ut_blobstorage/lib/env.h>
#include <ydb/core/blobstorage/ut_blobstorage/lib/common.h>

#include <ydb/library/actors/interconnect/rdma/mem_pool.h>

Y_UNIT_TEST_SUITE(Get) {

    void SendGet(
        const TTestInfo &test,
        const TLogoBlobID &blobId,
        const TString &data,
        NKikimrProto::EReplyStatus status,
        std::optional<TEvBlobStorage::TEvGet::TReaderTabletData> readerTabletData = {},
        std::optional<TEvBlobStorage::TEvGet::TForceBlockTabletData> forceBlockTabletData = {},
        bool mustRestoreFirst = false,
        bool isIndexOnly = false,
        bool checkResultData = true)
    {
        TArrayHolder<TEvBlobStorage::TEvGet::TQuery> getQueries{new TEvBlobStorage::TEvGet::TQuery[1]};
        getQueries[0].Id = blobId;
        auto ev = NActors::MakeEventUnique<TEvBlobStorage::TEvGet>(getQueries, 1, TInstant::Max(),
                NKikimrBlobStorage::AsyncRead, mustRestoreFirst, isIndexOnly, forceBlockTabletData);
        ev->ReaderTabletData = readerTabletData;
        test.Runtime->WrapInActorContext(test.Edge, [&] {
            SendToBSProxy(test.Edge, test.Info->GroupID, ev.release());
        });
        std::unique_ptr<IEventHandle> handle = test.Runtime->WaitForEdgeActorEvent({test.Edge});
        UNIT_ASSERT_EQUAL(handle->Type, TEvBlobStorage::EvGetResult);
        TEvBlobStorage::TEvGetResult *getResult = handle->Get<TEvBlobStorage::TEvGetResult>();
        UNIT_ASSERT(getResult);
        UNIT_ASSERT_VALUES_EQUAL(getResult->ResponseSz, 1);
        UNIT_ASSERT_VALUES_EQUAL(getResult->Responses[0].Status, status);
        if (checkResultData && status == NKikimrProto::EReplyStatus::OK) {
            UNIT_ASSERT_VALUES_EQUAL(getResult->Responses[0].Buffer.ConvertToString(), data);
        }
    }

    void SendPut(const TTestInfo &test, const TLogoBlobID &blobId, const TString &data,
            NKikimrProto::EReplyStatus status)
    {
        std::unique_ptr<IEventBase> ev = NActors::MakeEventUnique<TEvBlobStorage::TEvPut>(blobId, data, TInstant::Max());

        test.Runtime->WrapInActorContext(test.Edge, [&] {
            SendToBSProxy(test.Edge, test.Info->GroupID, ev.release());
        });
        std::unique_ptr<IEventHandle> handle = test.Runtime->WaitForEdgeActorEvent({test.Edge});

        UNIT_ASSERT_EQUAL(handle->Type, TEvBlobStorage::EvPutResult);
        TEvBlobStorage::TEvPutResult *putResult = handle->Get<TEvBlobStorage::TEvPutResult>();
        UNIT_ASSERT_EQUAL(putResult->Status, status);
    }

    void TestUnrecoverableGet(TBlobStorageGroupType type) {
        for (bool mustRestoreFirst : {false, true}) {
            TEnvironmentSetup env({
                .NodeCount = type.BlobSubgroupSize(),
                .VDiskReplPausedAtStart = true,
                .Erasure = type,
            });
            const TTestInfo test = InitTest(env);
            const TString data(4097, 'x');
            const TLogoBlobID id(1, 1, 1, 0, data.size(), 0);
            SendPut(test, id, data, NKikimrProto::OK);
            SendGet(test, id, data, NKikimrProto::OK);

            TBlobStorageGroupInfo::TVDiskIds subgroup;
            test.Info->PickSubgroup(id.Hash(), &subgroup, nullptr);
            THashSet<TVDiskID> unavailable;
            // Leave K-1 readable data parts: the last data part and both parity parts are unavailable.
            for (ui32 disk = type.DataParts() - 1; disk < type.TotalPartCount(); ++disk) {
                unavailable.insert(subgroup[disk]);
            }
            env.Runtime->FilterFunction = [&, unavailable](ui32, std::unique_ptr<IEventHandle>& ev) {
                if (ev->GetTypeRewrite() == TEvBlobStorage::EvVGet) {
                    const TVDiskID disk = VDiskIDFromVDiskID(ev->Get<TEvBlobStorage::TEvVGet>()->Record.GetVDiskID());
                    if (unavailable.contains(disk)) {
                        auto result = std::make_unique<TEvBlobStorage::TEvVGetResult>();
                        result->MakeError(NKikimrProto::ERROR, "part is unavailable",
                            ev->Get<TEvBlobStorage::TEvVGet>()->Record);
                        env.Runtime->Send(IEventHandle::Create(ev->Sender, ev->Recipient, result.release(), 0, ev->Cookie),
                            ev->Sender.NodeId());
                        return false;
                    }
                }
                return true;
            };

            const TInstant deadline = env.Now() + TDuration::Seconds(10);
            env.Runtime->WrapInActorContext(test.Edge, [&] {
                SendToBSProxy(test.Edge, test.Info->GroupID, NActors::NewEvent<TEvBlobStorage::TEvGet>(
                    id, 0, 0, deadline, NKikimrBlobStorage::FastRead, mustRestoreFirst));
            });
            auto result = env.WaitForEdgeActorEvent<TEvBlobStorage::TEvGetResult>(
                test.Edge, false, deadline + TDuration::Seconds(10));
            UNIT_ASSERT(result);
            UNIT_ASSERT_VALUES_EQUAL_C(result->Get()->ResponseSz, 1, result->Get()->ToString());
            const auto& response = result->Get()->Responses[0];
            UNIT_ASSERT_VALUES_EQUAL(response.Id, id);
            UNIT_ASSERT_VALUES_EQUAL_C(response.Status, NKikimrProto::ERROR, result->Get()->ToString());
            UNIT_ASSERT(response.Buffer.empty());
            UNIT_ASSERT(env.Now() < deadline);
            env.Runtime->FilterFunction = {};
        }
    }

    Y_UNIT_TEST(UnrecoverableGetBlock42) {
        TestUnrecoverableGet(TBlobStorageGroupType::Erasure4Plus2Block);
    }

    Y_UNIT_TEST(UnrecoverableGetBlock82) {
        TestUnrecoverableGet(TBlobStorageGroupType::Erasure8Plus2Block);
    }

    // The restoring Get reads a part from a VDisk (requestType is EvVGet), or writes it there (EvVPut), and then this VDisk
    // is wiped. The other requests of this type reach their VDisks only after that. The Get may receive the reply of the wiped
    // VDisk only after that too (lateReply).
    void TestRestoreWithSlowVDisks(TBlobStorageGroupType type, ui32 requestType, ui32 numPartsWritten, bool wipe,
            bool lateReply) {
        TEnvironmentSetup env({
            .NodeCount = type.BlobSubgroupSize(),
            .VDiskReplPausedAtStart = true, // the wiped VDisk must not obtain the part through the replication
            .Erasure = type,
            .MaxNumOfSlowDisks = 1, // extra copies written by the acceleration may make up for the lost part
        });
        const TTestInfo test = InitTest(env);
        const auto& info = test.Info;

        const TString data(4096, 'x');
        const TLogoBlobID id(1, 1, 1, 0, data.size(), 0);
        TDataPartSet parts;
        type.SplitData((TErasureType::ECrcMode)id.CrcMode(), data, parts);
        for (ui32 idx = 0; idx < numPartsWritten; ++idx) {
            env.PutBlob(info->GetVDiskInSubgroup(idx, id.Hash()), TLogoBlobID(id, idx + 1),
                parts.Parts[idx].OwnedString.ConvertToString());
        }

        bool hold = true;
        TVDiskID confirmed = TVDiskID::InvalidId;
        std::vector<std::pair<ui32, std::unique_ptr<IEventHandle>>> held;
        auto isGetRequest = [&](const TActorId& actorId) {
            const IActor *actor = env.Runtime->GetActor(actorId);
            return actor && TypeName(*actor).Contains("TBlobStorageGroupGetRequest");
        };
        env.Runtime->FilterFunction = [&](ui32 nodeId, std::unique_ptr<IEventHandle>& ev) {
            if (hold && lateReply && confirmed != TVDiskID::InvalidId && isGetRequest(ev->GetRecipientRewrite()) &&
                    ev->GetTypeRewrite() == (requestType == TEvBlobStorage::EvVPut ? TEvBlobStorage::EvVPutResult
                        : TEvBlobStorage::EvVGetResult)) {
                held.emplace(held.begin(), nodeId, std::move(ev)); // the only VDisk to reply is the confirmed one
                return false;
            }
            if (!hold || ev->GetTypeRewrite() != requestType) {
                return true;
            }
            if (!isGetRequest(ev->Sender)) {
                return true;
            }
            const TVDiskID vdiskId = VDiskIDFromVDiskID(requestType == TEvBlobStorage::EvVPut
                ? ev->Get<TEvBlobStorage::TEvVPut>()->Record.GetVDiskID()
                : ev->Get<TEvBlobStorage::TEvVGet>()->Record.GetVDiskID());
            const bool hasPart = requestType == TEvBlobStorage::EvVPut
                || info->GetIdxInSubgroup(vdiskId, id.Hash()) < numPartsWritten;
            if (confirmed == TVDiskID::InvalidId && hasPart) {
                confirmed = vdiskId;
                return true;
            }
            held.emplace_back(nodeId, std::move(ev));
            return false;
        };

        env.Runtime->WrapInActorContext(test.Edge, [&] {
            SendToBSProxy(test.Edge, info->GroupID, NActors::NewEvent<TEvBlobStorage::TEvGet>(id, 0, 0, TInstant::Max(),
                NKikimrBlobStorage::FastRead, true /*mustRestoreFirst*/));
        });
        env.Sim(TDuration::Seconds(1));
        UNIT_ASSERT(confirmed != TVDiskID::InvalidId);
        UNIT_ASSERT(!held.empty());

        if (wipe) {
            const auto [nodeId, pdiskId, vslotId] = DecomposeVDiskServiceId(info->GetActorId(confirmed));
            env.Wipe(nodeId, pdiskId, vslotId, confirmed);
        }
        env.Sim(TDuration::Seconds(30));
        // the wipe doesn't change the group generation, so the request is not going to be restarted
        UNIT_ASSERT_VALUES_EQUAL(env.GetGroupInfo(info->GroupID.GetRawId())->GroupGeneration, info->GroupGeneration);

        // the parts are checked as soon as the Get replies, so the requests it hasn't waited for are not executed
        hold = false;
        TAutoPtr<TEventHandle<TEvBlobStorage::TEvGetResult>> result;
        for (auto it = held.begin(); it != held.end() && !result; ++it) {
            env.Runtime->Send(it->second.release(), it->first);
            result = env.WaitForEdgeActorEvent<TEvBlobStorage::TEvGetResult>(test.Edge, false,
                env.Now() + TDuration::Seconds(1));
        }
        UNIT_ASSERT(result);
        UNIT_ASSERT_VALUES_EQUAL_C(result->Get()->Status, NKikimrProto::OK, result->Get()->ToString());
        UNIT_ASSERT_VALUES_EQUAL(result->Get()->ResponseSz, 1);
        const auto& response = result->Get()->Responses[0];
        UNIT_ASSERT_VALUES_EQUAL_C(response.Status, NKikimrProto::OK, result->Get()->ToString());
        UNIT_ASSERT_VALUES_EQUAL(response.Buffer.ConvertToString(), data);

        TSubgroupPartLayout layout;
        for (ui32 idx = 0; idx < type.BlobSubgroupSize(); ++idx) {
            const TVDiskID vdiskId = info->GetVDiskInSubgroup(idx, id.Hash());
            env.WithQueueId(vdiskId, NKikimrBlobStorage::EVDiskQueueId::GetFastRead, [&](TActorId queue) {
                using TVGet = TEvBlobStorage::TEvVGet;
                const auto index = env.SyncQueryFactory<TEvBlobStorage::TEvVGetResult>(queue, [&] {
                    return TVGet::CreateExtremeIndexQuery(vdiskId, TInstant::Max(), NKikimrBlobStorage::FastRead,
                        TVGet::EFlags::ShowInternals, {}, {id});
                });
                UNIT_ASSERT_VALUES_EQUAL(index->Record.GetStatus(), NKikimrProto::OK);
                UNIT_ASSERT_VALUES_EQUAL(index->Record.ResultSize(), 1);
                for (const ui32 partId : index->Record.GetResult(0).GetParts()) {
                    layout.AddItem(idx, partId - 1, type);
                }
            });
        }
        UNIT_ASSERT_C(info->CheckQuorumForLayout(id.Hash(), layout), "restored blob is not fully written: "
            << layout.ToString(type) << " wiped VDisk# " << confirmed);
    }

    void TestRestoreWithSlowVDisks(TBlobStorageGroupType type, ui32 requestType, ui32 numPartsWritten) {
        for (bool wipe : {false, true}) {
            for (bool lateReply : {false, true}) {
                TestRestoreWithSlowVDisks(type, requestType, numPartsWritten, wipe, lateReply);
            }
        }
    }

    Y_UNIT_TEST(RestoreWithVDiskWipedAfterReadBlock42) {
        TestRestoreWithSlowVDisks(TBlobStorageGroupType::Erasure4Plus2Block, TEvBlobStorage::EvVGet, 5);
    }

    Y_UNIT_TEST(RestoreWithVDiskWipedAfterReadMirror3dc) {
        TestRestoreWithSlowVDisks(TBlobStorageGroupType::ErasureMirror3dc, TEvBlobStorage::EvVGet, 2);
    }

    Y_UNIT_TEST(RestoreWithVDiskWipedAfterWriteBlock42) {
        TestRestoreWithSlowVDisks(TBlobStorageGroupType::Erasure4Plus2Block, TEvBlobStorage::EvVPut, 4);
    }

    Y_UNIT_TEST(RestoreWithVDiskWipedAfterWriteMirror3dc) {
        TestRestoreWithSlowVDisks(TBlobStorageGroupType::ErasureMirror3dc, TEvBlobStorage::EvVPut, 1);
    }

    Y_UNIT_TEST(RestoreWithVDiskWipedAfterWriteMirror3of4) {
        TestRestoreWithSlowVDisks(TBlobStorageGroupType::ErasureMirror3of4, TEvBlobStorage::EvVPut, 1);
    }

    // Three VDisks lose their data one after another, each one before the previous ones have been replicated. The blob can
    // still be restored, as a handoff VDisk keeps an extra copy of the part of the last of them.
    Y_UNIT_TEST(ReadWithThreeVDisksNotReplicatedBlock42) {
        const TBlobStorageGroupType type = TBlobStorageGroupType::Erasure4Plus2Block;
        TEnvironmentSetup env({
            .NodeCount = type.BlobSubgroupSize(),
            .VDiskReplPausedAtStart = true,
            .Erasure = type,
        });
        const TTestInfo test = InitTest(env);
        const auto& info = test.Info;

        const TString data(4096, 'x');
        const TLogoBlobID id(1, 1, 1, 0, data.size(), 0);
        SendPut(test, id, data, NKikimrProto::OK);

        TDataPartSet parts;
        type.SplitData((TErasureType::ECrcMode)id.CrcMode(), data, parts);
        env.PutBlob(info->GetVDiskInSubgroup(type.TotalPartCount(), id.Hash()), TLogoBlobID(id, 3),
            parts.Parts[2].OwnedString.ConvertToString());
        env.WaitForSync(info, id);

        const ui32 numWiped = 3;
        for (ui32 idx = 0; idx < numWiped; ++idx) {
            const TVDiskID vdiskId = info->GetVDiskInSubgroup(idx, id.Hash());
            const auto [nodeId, pdiskId, vslotId] = DecomposeVDiskServiceId(info->GetActorId(vdiskId));
            env.Wipe(nodeId, pdiskId, vslotId, vdiskId);
            env.Sim(TDuration::Seconds(30));
            env.WaitForSync(info, id);
        }
        for (ui32 idx = 0; idx < numWiped; ++idx) {
            const TVDiskID vdiskId = info->GetVDiskInSubgroup(idx, id.Hash());
            env.CheckBlob(info->GetActorId(vdiskId), vdiskId, TLogoBlobID(id, idx + 1),
                parts.Parts[idx].OwnedString.ConvertToString(), NKikimrProto::NOT_YET);
        }

        SendGet(test, id, data, NKikimrProto::OK);
        SendGet(test, id, data, NKikimrProto::OK, {}, {}, true /*mustRestoreFirst*/);
    }

    // The restoring Get reads the parts from three VDisks and has to ask them for their status later, as the other VDisks are
    // slow. The connections to numFailed of these three VDisks break one by one before they answer, but no data is lost.
    void TestRestoreWithFailedStatus(ui32 numFailed, NKikimrProto::EReplyStatus expectedStatus) {
        const TBlobStorageGroupType type = TBlobStorageGroupType::Erasure4Plus2Block;
        TEnvironmentSetup env({
            .NodeCount = type.BlobSubgroupSize(),
            .VDiskReplPausedAtStart = true,
            .Erasure = type,
        });
        const TTestInfo test = InitTest(env);
        const auto& info = test.Info;
        const ui32 proxyNodeId = test.Edge.NodeId();

        const ui32 numConfirmed = 3; // not enough to restore the blob
        const TString data(4096, 'x');
        TLogoBlobID id;
        auto getNodeId = [&](ui32 idx) {
            return info->GetActorId(info->GetVDiskInSubgroup(idx, id.Hash())).NodeId();
        };
        ui32 step = 0;
        do { // there is no connection to break for the VDisk residing on the same node
            id = TLogoBlobID(1, 1, ++step, 0, data.size(), 0);
        } while (getNodeId(0) == proxyNodeId || getNodeId(1) == proxyNodeId || getNodeId(2) == proxyNodeId);

        TDataPartSet parts;
        type.SplitData((TErasureType::ECrcMode)id.CrcMode(), data, parts);
        for (ui32 idx = 0; idx < type.TotalPartCount(); ++idx) {
            env.PutBlob(info->GetVDiskInSubgroup(idx, id.Hash()), TLogoBlobID(id, idx + 1),
                parts.Parts[idx].OwnedString.ConvertToString());
        }

        bool hold = true;
        std::map<ui32, std::pair<ui32, std::unique_ptr<IEventHandle>>> held;
        std::set<ui32> statusRequested;
        env.Runtime->FilterFunction = [&](ui32 nodeId, std::unique_ptr<IEventHandle>& ev) {
            if (hold && ev->GetTypeRewrite() == TEvBlobStorage::EvVGet) {
                const IActor *sender = env.Runtime->GetActor(ev->Sender);
                if (sender && TypeName(*sender).Contains("TBlobStorageGroupGetRequest")) {
                    const ui32 idx = info->GetIdxInSubgroup(VDiskIDFromVDiskID(
                        ev->Get<TEvBlobStorage::TEvVGet>()->Record.GetVDiskID()), id.Hash());
                    if (idx >= numConfirmed) {
                        held.emplace(idx, std::make_pair(nodeId, std::move(ev)));
                        return false;
                    }
                }
            } else if (ev->GetTypeRewrite() == TEvBlobStorage::EvVStatus && ev->Sender.NodeId() == proxyNodeId &&
                    nodeId != proxyNodeId) { // the request has reached the node of the VDisk
                const ui32 idx = info->GetIdxInSubgroup(VDiskIDFromVDiskID(
                    ev->Get<TEvBlobStorage::TEvVStatus>()->Record.GetVDiskID()), id.Hash());
                if (idx < numFailed) {
                    statusRequested.insert(idx);
                    return false;
                }
            }
            return true;
        };

        env.Runtime->WrapInActorContext(test.Edge, [&] {
            SendToBSProxy(test.Edge, info->GroupID, NActors::NewEvent<TEvBlobStorage::TEvGet>(id, 0, 0, TInstant::Max(),
                NKikimrBlobStorage::FastRead, true /*mustRestoreFirst*/));
        });
        env.Sim(TDuration::Seconds(10)); // the parts read have to be confirmed soon
        UNIT_ASSERT_VALUES_EQUAL(held.size(), type.BlobSubgroupSize() - numConfirmed);
        hold = false;

        TAutoPtr<TEventHandle<TEvBlobStorage::TEvGetResult>> result;
        auto waitForResult = [&] {
            result = env.WaitForEdgeActorEvent<TEvBlobStorage::TEvGetResult>(test.Edge, false,
                env.Now() + TDuration::Seconds(1));
        };
        auto release = [&](ui32 idx) {
            auto& [nodeId, ev] = held.at(idx);
            env.Runtime->Send(ev.release(), nodeId);
            waitForResult();
        };

        // the handoff VDisk has no parts, so its reply only makes the Get check the VDisks which have answered before
        const ui32 handoffIdx = type.BlobSubgroupSize() - 1;
        release(handoffIdx);
        UNIT_ASSERT_VALUES_EQUAL(statusRequested.size(), numFailed);

        for (ui32 idx = 0; idx < numFailed; ++idx) {
            UNIT_ASSERT_C(!result, "unexpected reply " << result->Get()->ToString());
            const ui32 nodeId = getNodeId(idx);
            env.Runtime->WrapInActorContext(test.Edge, [&] {
                TActivationContext::Send(IEventHandle::Create(TEvInterconnect::EvDisconnect, 0,
                    TActivationContext::InterconnectProxy(nodeId), {}, nullptr, 0));
            });
            waitForResult();
            env.Runtime->ReconnectNodes(proxyNodeId, nodeId);
            env.Sim(TDuration::Seconds(1));
        }
        for (ui32 idx = numConfirmed; idx < handoffIdx && !result; ++idx) {
            release(idx);
        }

        UNIT_ASSERT(result);
        UNIT_ASSERT_VALUES_EQUAL_C(result->Get()->Status, expectedStatus, result->Get()->ToString());
        UNIT_ASSERT_VALUES_EQUAL(result->Get()->ResponseSz, 1);
        const auto& response = result->Get()->Responses[0];
        UNIT_ASSERT_VALUES_EQUAL_C(response.Status, expectedStatus, result->Get()->ToString());
        if (expectedStatus == NKikimrProto::OK) {
            UNIT_ASSERT_VALUES_EQUAL(response.Buffer.ConvertToString(), data);
        }

        SendGet(test, id, data, NKikimrProto::OK, {}, {}, true /*mustRestoreFirst*/);
    }

    Y_UNIT_TEST(RestoreWithTwoFailedStatusesBlock42) {
        TestRestoreWithFailedStatus(2, NKikimrProto::OK);
    }

    Y_UNIT_TEST(RestoreWithThreeFailedStatusesBlock42) {
        TestRestoreWithFailedStatus(3, NKikimrProto::ERROR);
    }

    Y_UNIT_TEST(RestoreFullBlobWhileRealmIsLeavingMirror3dc) {
        TEnvironmentSetup env({
            .NodeCount = 9,
            .VDiskReplPausedAtStart = true,
            .Erasure = TBlobStorageGroupType::ErasureMirror3dc,
        });
        TTestInfo test = InitTest(env);
        const ui32 groupId = test.Info->GroupID.GetRawId();

        const TString data(4096, 'x');
        const TLogoBlobID id(1, 1, 1, 0, data.size(), 0);
        TSubgroupPartLayout layout;
        for (ui32 idx = 0; idx < 3; ++idx) {
            env.PutBlob(test.Info->GetVDiskInSubgroup(idx, id.Hash()), TLogoBlobID(id, idx + 1), data);
            layout.AddItem(idx, idx, test.Info->Type);
        }

        env.Runtime->FilterFunction = [](ui32, std::unique_ptr<IEventHandle>& ev) {
            return ev->GetTypeRewrite() != TEvBlobStorage::EvRunMirror3dcRepair; // keep the realm in LEAVING
        };
        NKikimrBlobStorage::TConfigRequest request;
        auto *group = request.AddCommand()->MutableDefineGroupState()->AddGroups();
        group->SetGroupId(groupId);
        group->SetGroupState(NKikimrBlobStorage::TGroupState::DC_FAILURE);
        for (ui32 realm = 0; realm < 3; ++realm) {
            group->AddFailRealmStates(realm ? NKikimrBlobStorage::TDataCenterState::INCLUDED
                : NKikimrBlobStorage::TDataCenterState::LEAVING);
        }
        const auto response = env.Invoke(request);
        UNIT_ASSERT_C(response.GetSuccess(), response.GetErrorDescription());
        env.Sim(TDuration::Seconds(30));

        // the copy in the leaving realm still counts for the existing blob, but not for the new one
        test.Info = env.GetGroupInfo(groupId);
        UNIT_ASSERT(test.Info->GetMirror3dcState().State == NKikimrBlobStorage::TGroupState::DC_FAILURE);
        UNIT_ASSERT(test.Info->CheckQuorumForLayout(id.Hash(), layout, TBlobStorageGroupInfo::EQuorum::Read));
        UNIT_ASSERT(!test.Info->CheckQuorumForLayout(id.Hash(), layout, TBlobStorageGroupInfo::EQuorum::ReadWrite));

        SendGet(test, id, data, NKikimrProto::OK, {}, {}, true /*mustRestoreFirst*/);
    }

    Y_UNIT_TEST(TestBlockedEvGetRequest) {
        TEnvironmentSetup env(true);
        TTestInfo test = InitTest(env);

        ui64 tabletId = 1;
        ui32 tabletGeneration = 1;

        constexpr ui32 size = 100;
        TString data(size, 'a');
        TLogoBlobID originalBlobId(tabletId, tabletGeneration, 0, 0, size, 0);
        const TLogoBlobID secondBlobId(tabletId, tabletGeneration, 1, 0, size, 0);

        SendPut(test, originalBlobId, data, NKikimrProto::OK);
        SendPut(test, secondBlobId, data, NKikimrProto::OK);
        // check that TEvGet returns OK with reader params
        SendGet(test, originalBlobId, data, NKikimrProto::OK, TEvBlobStorage::TEvGet::TReaderTabletData(tabletId, tabletGeneration));

        // block tablet generation
        ui32 blockedTabletGeneration = tabletGeneration + 1;
        auto ev = NActors::MakeEventUnique<TEvBlobStorage::TEvBlock>(tabletId, blockedTabletGeneration, TInstant::Max());

        test.Runtime->WrapInActorContext(test.Edge, [&] {
            SendToBSProxy(test.Edge, test.Info->GroupID, ev.release());
        });

        auto handle = test.Runtime->WaitForEdgeActorEvent({test.Edge});
        UNIT_ASSERT_EQUAL(handle->Type, TEvBlobStorage::EvBlockResult);
        auto blockResult = handle->Get<TEvBlobStorage::TEvBlockResult>();
        UNIT_ASSERT(blockResult);
        UNIT_ASSERT_VALUES_EQUAL(blockResult->Status, NKikimrProto::OK);

        // check that TEvGet still returns OK for blocked generation without reader params
        SendGet(test, originalBlobId, data, NKikimrProto::OK);
        // check that now TEvGet returns BLOCKED for blocked generation with reader params
        SendGet(test, originalBlobId, data, NKikimrProto::BLOCKED, TEvBlobStorage::TEvGet::TReaderTabletData(tabletId, tabletGeneration));

        // Exceed the single Get query limit with two distinct blobs to force a MultiGet.
        constexpr ui32 queryCount = 10'001;
        TArrayHolder<TEvBlobStorage::TEvGet::TQuery> queries(new TEvBlobStorage::TEvGet::TQuery[queryCount]);
        for (ui32 i = 0; i < queryCount; ++i) {
            queries[i].Set(i % 2 ? secondBlobId : originalBlobId);
        }
        auto get = NActors::MakeEventUnique<TEvBlobStorage::TEvGet>(queries, queryCount, TInstant::Max(), NKikimrBlobStorage::AsyncRead);
        get->ReaderTabletData = {tabletId, tabletGeneration};
        test.Runtime->WrapInActorContext(test.Edge, [&] {
            SendToBSProxy(test.Edge, test.Info->GroupID, get.release());
        });
        auto result = env.WaitForEdgeActorEvent<TEvBlobStorage::TEvGetResult>(test.Edge);
        UNIT_ASSERT_VALUES_EQUAL(result->Get()->Status, NKikimrProto::BLOCKED);
        UNIT_ASSERT_VALUES_EQUAL(result->Get()->ResponseSz, queryCount);
        for (ui32 i = 0; i < queryCount; ++i) {
            UNIT_ASSERT_VALUES_EQUAL(result->Get()->Responses[i].Status, NKikimrProto::BLOCKED);
        }
    }

    Y_UNIT_TEST(TestBlockedEvGetRequestThroughMultiGet) {
        TEnvironmentSetup env(true);
        TTestInfo test = InitTest(env);

        const ui64 tabletId = 1;
        const ui32 tabletGeneration = 1;
        const TString data(100, 'a');
        SendPut(test, TLogoBlobID(tabletId, tabletGeneration, 0, 0, data.size(), 0), data, NKikimrProto::OK);

        std::unique_ptr<TEvBlobStorage::TEvBlock> block =
            std::make_unique<TEvBlobStorage::TEvBlock>(tabletId, tabletGeneration + 1, TInstant::Max());
        test.Runtime->WrapInActorContext(test.Edge, [&] {
            SendToBSProxy(test.Edge, test.Info->GroupID, block.release());
        });
        std::unique_ptr<IEventHandle> blockResult = test.Runtime->WaitForEdgeActorEvent({test.Edge});
        UNIT_ASSERT_EQUAL(blockResult->Type, TEvBlobStorage::EvBlockResult);
        UNIT_ASSERT_VALUES_EQUAL(blockResult->Get<TEvBlobStorage::TEvBlockResult>()->Status, NKikimrProto::OK);

        // A get with more than 10000 queries goes to the multiget actor, which splits it; the reader's block must
        // still apply to every part.
        const ui32 querySize = 10001;
        TArrayHolder<TEvBlobStorage::TEvGet::TQuery> queries{new TEvBlobStorage::TEvGet::TQuery[querySize]};
        for (ui32 i = 0; i < querySize; ++i) {
            queries[i].Id = TLogoBlobID(tabletId, tabletGeneration, i, 0, data.size(), 0);
        }
        std::unique_ptr<TEvBlobStorage::TEvGet> ev = std::make_unique<TEvBlobStorage::TEvGet>(queries, querySize, TInstant::Max(),
            NKikimrBlobStorage::AsyncRead);
        ev->ReaderTabletData = TEvBlobStorage::TEvGet::TReaderTabletData(tabletId, tabletGeneration);
        test.Runtime->WrapInActorContext(test.Edge, [&] {
            SendToBSProxy(test.Edge, test.Info->GroupID, ev.release());
        });
        std::unique_ptr<IEventHandle> handle = test.Runtime->WaitForEdgeActorEvent({test.Edge});
        UNIT_ASSERT_EQUAL(handle->Type, TEvBlobStorage::EvGetResult);
        TEvBlobStorage::TEvGetResult *getResult = handle->Get<TEvBlobStorage::TEvGetResult>();
        UNIT_ASSERT_VALUES_EQUAL(getResult->ResponseSz, querySize);
        UNIT_ASSERT_VALUES_EQUAL(getResult->Status, NKikimrProto::BLOCKED);
    }

    Y_UNIT_TEST(TestBlockedIndexRestoreGetRequest) {
        TEnvironmentSetup env(true);
        TTestInfo test = InitTest(env);

        const ui64 tabletId = 1;
        const ui32 tabletGeneration = 1;
        const TString data(100, 'a');
        const TLogoBlobID blobId(tabletId, tabletGeneration, 0, 0, data.size(), 0);
        SendPut(test, blobId, data, NKikimrProto::OK);

        std::unique_ptr<TEvBlobStorage::TEvBlock> block =
            std::make_unique<TEvBlobStorage::TEvBlock>(tabletId, tabletGeneration + 1, TInstant::Max());
        test.Runtime->WrapInActorContext(test.Edge, [&] {
            SendToBSProxy(test.Edge, test.Info->GroupID, block.release());
        });
        std::unique_ptr<IEventHandle> blockResult = test.Runtime->WaitForEdgeActorEvent({test.Edge});
        UNIT_ASSERT_EQUAL(blockResult->Type, TEvBlobStorage::EvBlockResult);
        UNIT_ASSERT_VALUES_EQUAL(blockResult->Get<TEvBlobStorage::TEvBlockResult>()->Status, NKikimrProto::OK);

        // an index-only get with restore goes to the index restore get actor
        SendGet(test, blobId, data, NKikimrProto::BLOCKED,
            TEvBlobStorage::TEvGet::TReaderTabletData(tabletId, tabletGeneration), std::nullopt, true, true, false);
    }

    Y_UNIT_TEST(TestForceBlockTabletDataWithIndexRestoreGetRequest) {
        TEnvironmentSetup env(true);
        TTestInfo test = InitTest(env);

        ui64 tabletId = 1;
        ui32 tabletGeneration = 1;

        constexpr ui32 size = 100;
        TString data(size, 'a');
        TLogoBlobID originalBlobId(tabletId, tabletGeneration, 0, 0, size, 0);

        // check that TEvGet returns OK without reader params
        SendPut(test, originalBlobId, data, NKikimrProto::OK);
        // check that TEvGet returns OK with reader params
        SendGet(test, originalBlobId, data, NKikimrProto::OK, TEvBlobStorage::TEvGet::TReaderTabletData(tabletId, tabletGeneration));

        // block tablet generation
        ui32 blockedTabletGeneration = tabletGeneration + 1;
        SendGet(test, originalBlobId, data, NKikimrProto::OK, std::nullopt, TEvBlobStorage::TEvGet::TForceBlockTabletData(tabletId, blockedTabletGeneration), false, true, false);

        // check that TEvGet still returns OK for blocked generation without reader params
        SendGet(test, originalBlobId, data, NKikimrProto::OK);
        // check that now TEvGet returns BLOCKED for blocked generation with reader params
        SendGet(test, originalBlobId, data, NKikimrProto::BLOCKED, TEvBlobStorage::TEvGet::TReaderTabletData(tabletId, tabletGeneration));
    }

    Y_UNIT_TEST(TestRdmaRegiseredMemory) {
#if defined(_msan_enabled_)
            return;
#endif
        TEnvironmentSetup env(true);
        TTestInfo test = InitTest(env);

        auto groups = env.GetGroups();
        auto groupInfo = env.GetGroupInfo(groups.front());

        ui64 tabletId = 1;
        ui32 tabletGeneration = 1;

        constexpr ui32 size = 1000;
        TString data(size, 'a');
        TLogoBlobID originalBlobId(tabletId, tabletGeneration, 0, 0, size, 0);

        SendPut(test, originalBlobId, data, NKikimrProto::OK);
        env.CompactVDisk(groupInfo->GetActorId(0));

        auto memPool = NInterconnect::NRdma::CreateDummyMemPool();
        env.Runtime->FilterFunction = [&](ui32, std::unique_ptr<IEventHandle>& ev) {
            if (ev->GetTypeRewrite() == TEvBlobStorage::EvChunkReadResult) {
                Cerr << "TEvChunkReadResult: " << ev->ToString() << Endl;
                auto* res = ev->CastAsLocal<NPDisk::TEvChunkReadResult>();
                auto buf = res->Data.ToString();
                auto newBuf = memPool->AllocRcBuf(buf.size(), NInterconnect::NRdma::IMemPool::EMPTY);
                UNIT_ASSERT(newBuf);
                std::memcpy(newBuf->UnsafeGetDataMut(), buf.GetData(), buf.GetSize());
                res->Data = TBufferWithGaps(0, std::move(*newBuf));
                res->Data.Commit();
            } else if (ev->GetTypeRewrite() == TEvBlobStorage::EvVGetResult) {
                Cerr << "TEvVGetResult: " << ev->ToString() << Endl;
                auto* res = ev->CastAsLocal<TEvBlobStorage::TEvVGetResult>();
                auto payload = res->GetPayload();
                UNIT_ASSERT_VALUES_EQUAL(payload.size(), 1);
                for (auto& rope : payload) {
                    for (auto it = rope.Begin(); it != rope.End(); ++it) {
                        const TRcBuf& chunk = it.GetChunk();
                        auto memReg = NInterconnect::NRdma::TryExtractFromRcBuf(chunk);
                        UNIT_ASSERT_C(!memReg.Empty(), "unable to extract mem region from chunk");
                        UNIT_ASSERT_VALUES_EQUAL_C(memReg.GetSize(), size, "invalid size for memReg");
                    }
                }
            }
            return true;
        };

        SendGet(test, originalBlobId, data, NKikimrProto::OK, TEvBlobStorage::TEvGet::TReaderTabletData(tabletId, tabletGeneration));
    }
}
