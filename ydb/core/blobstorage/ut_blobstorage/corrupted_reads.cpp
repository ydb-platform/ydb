#include <ydb/core/blobstorage/ut_blobstorage/lib/env.h>
#include <ydb/core/blobstorage/vdisk/scrub/blob_recovery.h>
#include <ydb/core/util/lz4_data_generator.h>

Y_UNIT_TEST_SUITE(CorruptedReads) {
    Y_UNIT_TEST(SuppressCorruptedBlobRestoration) {
        TEnvironmentSetup env(TEnvironmentSetup::TSettings{
            .NodeCount = 8,
            .VDiskReplPausedAtStart = true,
            .Erasure = TBlobStorageGroupType::Erasure4Plus2Block,
        });
        env.CreateBoxAndPool(1, 1, 0, NKikimrBlobStorage::EPDiskType::NVME);
        env.Sim(TDuration::Minutes(1));
        const auto groups = env.GetGroups();
        UNIT_ASSERT_VALUES_EQUAL(groups.size(), 1);
        const auto info = env.GetGroupInfo(groups.front());
        const TString data(1024 * 1024, 'x');
        const TLogoBlobID fullId(1, 1, 1, 0, data.size(), 0);
        const TLogoBlobID partId(fullId, 1);
        const auto writer = env.Runtime->AllocateEdgeActor(1);
        env.Runtime->WrapInActorContext(writer, [&] {
            SendToBSProxy(writer, info->GroupID, NActors::NewEvent<TEvBlobStorage::TEvPut>(fullId, data, TInstant::Max(),
                NKikimrBlobStorage::TabletLog, TEvBlobStorage::TEvPut::TacticMaxThroughput, /*issueKeepFlag=*/ true));
        });
        UNIT_ASSERT_VALUES_EQUAL(env.WaitForEdgeActorEvent<TEvBlobStorage::TEvPutResult>(writer)->Get()->Status,
            NKikimrProto::OK);
        TDataPartSet parts;
        info->Type.SplitData(TErasureType::CrcModeNone, data, parts);
        const auto vdiskId = info->GetVDiskInSubgroup(0, fullId.Hash());
        const auto actorId = info->GetActorId(TVDiskIdShort(vdiskId));

        TIntrusivePtr<TPDiskMockState> state;
        for (const auto& [pdiskId, ptr] : env.PDiskMockStates) {
            if (std::get<0>(pdiskId) == actorId.NodeId()) {
                UNIT_ASSERT(!state);
                state = ptr;
            }
        }
        UNIT_ASSERT(state);
        const auto layout = env.SyncQuery<TEvBlobStorage::TEvCaptureVDiskLayoutResult,
            TEvBlobStorage::TEvCaptureVDiskLayout>(actorId);
        ui32 corruptedParts = 0;
        for (const auto& item : layout->Layout) {
            if (item.BlobId == fullId) {
                UNIT_ASSERT(item.RecordType == TEvBlobStorage::TEvCaptureVDiskLayoutResult::ERecordType::HugeBlob);
                const auto& location = item.Location;
                state->SetCorruptedArea(location.ChunkIdx, location.Offset, location.Offset + location.Size, true);
                ++corruptedParts;
            }
        }
        UNIT_ASSERT_VALUES_EQUAL(corruptedParts, 1);

        auto read = [&](bool suppressRestoration, NKikimrProto::EReplyStatus status, bool expectDoNotKeep) {
            const auto edge = env.Runtime->AllocateEdgeActor(actorId.NodeId(), __FILE__, __LINE__);
            auto get = TEvBlobStorage::TEvVGet::CreateExtremeDataQuery(vdiskId, TInstant::Max(),
                NKikimrBlobStorage::FastRead, TEvBlobStorage::TEvVGet::EFlags::None, {}, {partId});
            get->IsInternal = true;
            get->SuppressCorruptedBlobRestoration = suppressRestoration;
            // Bypass the queue, which clones TEvVGet without its local flags.
            TAutoPtr<IEventHandle> ev = IEventHandle::Create(actorId, edge, get.release());
            ev->Rewrite(TEvBlobStorage::EvForwardToSkeleton, actorId);
            env.Runtime->Send(ev, edge.NodeId());
            const auto result = env.WaitForEdgeActorEvent<TEvBlobStorage::TEvVGetResult>(edge);
            const auto& record = result->Get()->Record;
            UNIT_ASSERT_VALUES_EQUAL(record.GetStatus(), NKikimrProto::OK);
            UNIT_ASSERT_VALUES_EQUAL(record.ResultSize(), 1);
            const auto& item = record.GetResult(0);
            UNIT_ASSERT_VALUES_EQUAL(item.GetStatus(), status);
            UNIT_ASSERT_VALUES_EQUAL(item.GetKeep(), !expectDoNotKeep);
            UNIT_ASSERT_VALUES_EQUAL(item.GetDoNotKeep(), expectDoNotKeep);
            if (status == NKikimrProto::OK) {
                UNIT_ASSERT_VALUES_EQUAL(result->Get()->GetBlobData(item).ConvertToString(),
                    parts.Parts[0].OwnedString.ConvertToString());
            }
        };
        read(true, NKikimrProto::CORRUPTED, false);

        // The first recovery attempt sees a released Keep on peers that cannot supply bytes.
        // The retry sees the old Keep on the peers that supply the payload.
        ui32 recoveryAttempts = 0;
        env.Runtime->FilterFunction = [&](ui32, std::unique_ptr<IEventHandle>& ev) {
            if (!recoveryAttempts && ev->GetTypeRewrite() == TEvBlobStorage::EvVGetResult) {
                const auto* recipient = env.Runtime->GetActor(ev->GetRecipientRewrite());
                if (recipient && recipient->GetActivityType() == NKikimrServices::TActivity::BS_BLOB_RECOVERY_ACTOR) {
                    for (auto& item : *ev->Get<TEvBlobStorage::TEvVGetResult>()->Record.MutableResult()) {
                        if (LogoBlobIDFromLogoBlobID(item.GetBlobID()).FullID() == fullId) {
                            item.SetStatus(NKikimrProto::NODATA);
                            item.ClearPayload();
                            item.ClearKeep();
                            item.SetDoNotKeep(true);
                        }
                    }
                }
            } else if (ev->GetTypeRewrite() == TEvBlobStorage::EvRecoverBlobResult) {
                for (const auto& item : ev->Get<TEvRecoverBlobResult>()->Items) {
                    if (item.BlobId == fullId) {
                        UNIT_ASSERT_VALUES_EQUAL(item.Status, recoveryAttempts ? NKikimrProto::OK : NKikimrProto::NODATA);
                        UNIT_ASSERT_VALUES_EQUAL(item.DoNotKeep, recoveryAttempts == 0);
                        ++recoveryAttempts;
                    }
                }
            }
            return true;
        };
        read(false, NKikimrProto::OK, true);
        env.Runtime->FilterFunction = {};
        UNIT_ASSERT_VALUES_EQUAL(recoveryAttempts, 2);
        read(true, NKikimrProto::OK, false);
    }

    Y_UNIT_TEST(Basic) {
        TEnvironmentSetup env(TEnvironmentSetup::TSettings{
            .NodeCount = 8,
            .Erasure = TBlobStorageGroupType::Erasure4Plus2Block,
        });

        env.CreateBoxAndPool(1, 1, 0, NKikimrBlobStorage::EPDiskType::NVME);
        env.Sim(TDuration::Minutes(1));
        auto groups = env.GetGroups();
        UNIT_ASSERT_VALUES_EQUAL(groups.size(), 1);
        const TIntrusivePtr<TBlobStorageGroupInfo> info = env.GetGroupInfo(groups.front());
        env.Sim(TDuration::Minutes(5));

        const TActorId writer = env.Runtime->AllocateEdgeActor(1, __FILE__, __LINE__);

        ui32 index = 1;

        for (ui32 majorIter = 0; majorIter < 3; ++majorIter) {
            for (ui32 i = 0; i < 5000; ++i) {
                const size_t size = index % 2 ? 100 + RandomNumber(200u) : 4 * 65536 + RandomNumber(32768u);
                TString data = FastGenDataForLZ4(size, index);
                const TLogoBlobID id(1, 1, index, 0, data.size(), 0);
                ++index;

                env.Runtime->WrapInActorContext(writer, [&] {
                    SendToBSProxy(writer, info->GroupID, NActors::NewEvent<TEvBlobStorage::TEvPut>(id, TRope(data), TInstant::Max()));
                });
                const auto& res = env.WaitForEdgeActorEvent<TEvBlobStorage::TEvPutResult>(writer, false);
                UNIT_ASSERT_VALUES_EQUAL(res->Get()->Status, NKikimrProto::OK);
            }

            env.Sim(TDuration::Seconds(10));

            const ui32 orderNum = 0;
            const TVDiskID& vdiskId = info->GetVDiskId(orderNum);
            const TActorId& actorId = info->GetActorId(orderNum);
            UNIT_ASSERT_VALUES_EQUAL(actorId.NodeId(), writer.NodeId());

            TAutoPtr<IEventHandle> ev = IEventHandle::Create(actorId, writer, TEvCompactVDisk::Create(EHullDbType::LogoBlobs));
            ev->Rewrite(TEvBlobStorage::EvForwardToSkeleton, actorId);
            env.Runtime->Send(ev, writer.NodeId());
            env.WaitForEdgeActorEvent<TEvCompactVDiskResult>(writer, false);

            env.Sim(TDuration::Seconds(10));

            TIntrusivePtr<TPDiskMockState> state;
            for (auto& [pdiskId, ptr] : env.PDiskMockStates) {
                const auto& [nodeId, _] = pdiskId;
                if (nodeId == writer.NodeId()) {
                    UNIT_ASSERT(!state);
                    state = ptr;
                }
            }

            std::vector<TLogoBlobID> blobs;
            auto res = env.SyncQuery<TEvBlobStorage::TEvCaptureVDiskLayoutResult, TEvBlobStorage::TEvCaptureVDiskLayout>(actorId);
            for (const auto& item : res->Layout) {
                using T = TEvBlobStorage::TEvCaptureVDiskLayoutResult;
                if (item.Database != T::EDatabase::LogoBlobs) {
                    continue;
                }
                if (!item.BlobId) {
                    continue;
                }
                blobs.push_back(item.BlobId);
                const auto& location = item.Location;
                switch (RandomNumber(3u)) {
                    case 0:
                        break;

                    case 1:
                        state->SetCorruptedArea(location.ChunkIdx, location.Offset, location.Offset + location.Size, true);
                        break;

                    case 2:
                        state->SetCorruptedArea(location.ChunkIdx, location.Offset, location.Offset + location.Size / 2, true);
                        break;
                }
                // Cerr << item.BlobId << ' ' << item.Location.ToString() << Endl;
            }

            auto queueActorId = env.CreateQueueActor(vdiskId, NKikimrBlobStorage::GetFastRead, 0, actorId.NodeId());
            auto allocator = GetDefaultRcBufAllocator();

            for (ui32 iter = 0; iter < 1000; ++iter) {
                ui32 numBlobs = 1 + RandomNumber(100u);
                THashMap<TLogoBlobID, TIntervalMap<ui32>> availableOffsets;
                auto query = TEvBlobStorage::TEvVGet::CreateExtremeDataQuery(vdiskId, TInstant::Max(), NKikimrBlobStorage::FastRead);
                ui32 replySize = 0;
                for (ui32 k = 0; k < numBlobs; ++k) {
                    const size_t blobIndex = RandomNumber(blobs.size());
                    const TLogoBlobID& id = blobs[blobIndex];
                    // Cerr << id << Endl;
                    const size_t partSize = info->Type.MaxPartSize(id);
                    UNIT_ASSERT(partSize != 0);

                    const auto [it, inserted] = availableOffsets.try_emplace(id);
                    if (inserted) {
                        it->second.Assign(0, partSize);
                    }
                    auto& map = it->second;
                    if (map.IsEmpty()) {
                        --k;
                        continue;
                    }

                    auto jt = map.EndForBegin.begin();
                    std::advance(jt, RandomNumber(map.EndForBegin.size()));
                    const auto& [begin, end] = *jt;
                    const ui32 shift = begin + RandomNumber(end - begin);
                    const ui32 size = 1 + RandomNumber(end - shift);
                    // Cerr << partSize << '/' << begin << '/' << end << '/' << shift << '/' << size << Endl;
                    UNIT_ASSERT(shift < partSize);
                    UNIT_ASSERT(size <= partSize - shift);
                    map.Subtract(shift, shift + size);
                    query->AddExtremeQuery(id, shift, size);

                    replySize += size;
                    if (replySize >= 50'000'000) {
                        break;
                    }
                }

                env.Runtime->Send(IEventHandle::Create(queueActorId, writer, query.release()), queueActorId.NodeId());
                auto res = env.WaitForEdgeActorEvent<TEvBlobStorage::TEvVGetResult>(writer, false);
                const auto& ev = res->Get();
                auto& record = ev->Record;
                UNIT_ASSERT_VALUES_EQUAL(record.GetStatus(), NKikimrProto::OK);
                UNIT_ASSERT_VALUES_EQUAL(record.ResultSize(), numBlobs);
                for (auto& item : record.GetResult()) {
                    UNIT_ASSERT_VALUES_EQUAL(item.GetStatus(), NKikimrProto::OK);
                    const TLogoBlobID id = LogoBlobIDFromLogoBlobID(item.GetBlobID());
                    const TString data = FastGenDataForLZ4(id.BlobSize(), id.Step());
                    std::vector<TRope> parts(info->Type.TotalPartCount());
                    ErasureSplit(static_cast<TBlobStorageGroupType::ECrcMode>(id.CrcMode()), info->Type, TRope(data), parts,
                        nullptr, allocator);
                    UNIT_ASSERT(ev->HasBlob(item));
                    const TRope& readPartData = ev->GetBlobData(item);
                    const TRope& expectedPart = parts[id.PartId() - 1];
                    const auto begin = expectedPart.Begin();
                    const TRope expectedPartSubrange(begin + item.GetShift(), begin + item.GetShift() + item.GetSize());
                    UNIT_ASSERT_VALUES_EQUAL(readPartData.size(), expectedPartSubrange.size());
                    UNIT_ASSERT_EQUAL(readPartData, expectedPartSubrange);
                }
            }
        }
    }

    Y_UNIT_TEST(Compaction) {
        TEnvironmentSetup env(TEnvironmentSetup::TSettings{
            .NodeCount = 8,
            .Erasure = TBlobStorageGroupType::Erasure4Plus2Block,
        });

        env.CreateBoxAndPool(1, 1, 0, NKikimrBlobStorage::EPDiskType::NVME);
        env.Sim(TDuration::Minutes(1));
        auto groups = env.GetGroups();
        UNIT_ASSERT_VALUES_EQUAL(groups.size(), 1);
        const TIntrusivePtr<TBlobStorageGroupInfo> info = env.GetGroupInfo(groups.front());
        env.Sim(TDuration::Minutes(5));

        const TActorId writer = env.Runtime->AllocateEdgeActor(1, __FILE__, __LINE__);

        const ui32 orderNum = 0;
        const TVDiskID& vdiskId = info->GetVDiskId(orderNum);
        const TActorId& actorId = info->GetActorId(orderNum);
        UNIT_ASSERT_VALUES_EQUAL(actorId.NodeId(), writer.NodeId());

        std::vector<TLogoBlobID> blobs;
        THashMap<TLogoBlobID, TDiskPart> prevLocation;
        auto allocator = GetDefaultRcBufAllocator();

        for (ui32 iter = 0; iter < 2; ++iter) {
            ui32 index = iter + 1;

            for (ui32 i = 0; i < 5000; ++i) {
                const size_t size = 100 + RandomNumber(10000u);
                TString data = FastGenDataForLZ4(size, index);
                const TLogoBlobID id(1, 1, index, 0, data.size(), 0);
                index += 2;

                env.Runtime->WrapInActorContext(writer, [&] {
                    SendToBSProxy(writer, info->GroupID, NActors::NewEvent<TEvBlobStorage::TEvPut>(id, TRope(data), TInstant::Max()));
                });
                const auto& res = env.WaitForEdgeActorEvent<TEvBlobStorage::TEvPutResult>(writer, false);
                UNIT_ASSERT_VALUES_EQUAL(res->Get()->Status, NKikimrProto::OK);
            }

            TAutoPtr<IEventHandle> ev = IEventHandle::Create(actorId, writer, TEvCompactVDisk::Create(EHullDbType::LogoBlobs));
            ev->Rewrite(TEvBlobStorage::EvForwardToSkeleton, actorId);
            env.Runtime->Send(ev, writer.NodeId());
            env.WaitForEdgeActorEvent<TEvCompactVDiskResult>(writer, false);

            TIntrusivePtr<TPDiskMockState> state;
            for (auto& [pdiskId, ptr] : env.PDiskMockStates) {
                const auto& [nodeId, _] = pdiskId;
                if (nodeId == writer.NodeId()) {
                    UNIT_ASSERT(!state);
                    state = ptr;
                }
            }

            auto res = env.SyncQuery<TEvBlobStorage::TEvCaptureVDiskLayoutResult, TEvBlobStorage::TEvCaptureVDiskLayout>(actorId);
            for (const auto& item : res->Layout) {
                using T = TEvBlobStorage::TEvCaptureVDiskLayoutResult;
                if (item.Database != T::EDatabase::LogoBlobs) {
                    continue;
                }
                if (!item.BlobId) {
                    continue;
                }
                const auto& location = item.Location;
                if (iter == 0) {
                    blobs.push_back(item.BlobId);
                    prevLocation[item.BlobId] = location;
                    state->SetCorruptedArea(location.ChunkIdx, location.Offset, location.Offset + location.Size / 2, true);
                } else if (prevLocation.contains(item.BlobId)) {
                    UNIT_ASSERT(prevLocation[item.BlobId] != location);
                }
            }
        }

        auto queueActorId = env.CreateQueueActor(vdiskId, NKikimrBlobStorage::GetFastRead, 0, actorId.NodeId());

        for (ui32 nodeId : env.Runtime->GetNodes()) {
            if (nodeId != queueActorId.NodeId()) {
                env.StopNode(nodeId);
            }
        }

        for (const TLogoBlobID& id : blobs) {
            auto query = TEvBlobStorage::TEvVGet::CreateExtremeDataQuery(vdiskId, TInstant::Max(),
                NKikimrBlobStorage::FastRead, TEvBlobStorage::TEvVGet::EFlags::None, {}, {id});
            env.Runtime->Send(IEventHandle::Create(queueActorId, writer, query.release()), queueActorId.NodeId());
            auto res = env.WaitForEdgeActorEvent<TEvBlobStorage::TEvVGetResult>(writer, false);
            const auto& ev = res->Get();
            auto& record = ev->Record;
            UNIT_ASSERT_VALUES_EQUAL(record.GetStatus(), NKikimrProto::OK);
            UNIT_ASSERT_VALUES_EQUAL(record.ResultSize(), 1);
            for (auto& item : record.GetResult()) {
                UNIT_ASSERT_VALUES_EQUAL(item.GetStatus(), NKikimrProto::OK);
                const TLogoBlobID id = LogoBlobIDFromLogoBlobID(item.GetBlobID());
                const TString data = FastGenDataForLZ4(id.BlobSize(), id.Step());
                std::vector<TRope> parts(info->Type.TotalPartCount());
                ErasureSplit(static_cast<TBlobStorageGroupType::ECrcMode>(id.CrcMode()), info->Type, TRope(data), parts,
                    nullptr, allocator);
                UNIT_ASSERT(ev->HasBlob(item));
                const TRope& readPartData = ev->GetBlobData(item);
                const TRope& expectedPart = parts[id.PartId() - 1];
                UNIT_ASSERT_VALUES_EQUAL(readPartData.size(), expectedPart.size());
                UNIT_ASSERT_EQUAL(readPartData, expectedPart);
            }
        }
    }
}
