#include <ydb/core/blobstorage/ut_blobstorage/lib/env.h>
#include <ydb/core/blobstorage/vdisk/common/vdisk_private_events.h>
#include <ydb/core/blobstorage/vdisk/defrag/defrag_rewriter.h>
#include <ydb/core/blobstorage/vdisk/scrub/restore_corrupted_blob_actor.h>

static TIntrusivePtr<TBlobStorageGroupInfo> PrepareEnv(TEnvironmentSetup& env, TVector<TLogoBlobID> *keep) {
    env.CreateBoxAndPool(1, 1);
    env.Sim(TDuration::Minutes(1));
    auto groups = env.GetGroups();
    UNIT_ASSERT_VALUES_EQUAL(groups.size(), 1);
    const TIntrusivePtr<TBlobStorageGroupInfo> info = env.GetGroupInfo(groups.front());
    env.Sim(TDuration::Minutes(5));

    const ui32 dataLen = 513 * 1024;
    const TString data(dataLen, 'x');
    ui32 index = 0;

    const ui32 orderNum = 0;
    const TVDiskID& vdiskId = info->GetVDiskId(orderNum);
    const TActorId& actorId = info->GetActorId(orderNum);

    const ui32 targetNumChunks = 20;
    std::map<ui32, std::vector<TLogoBlobID>> chunkToBlob;

    for (;;) {
        const TLogoBlobID id(1, 1, index /*step*/, 0, data.size(), 0);
        env.PutBlob(vdiskId, TLogoBlobID(id, 1), data);
        ++index;

        env.Sim();

        auto res = env.SyncQuery<TEvBlobStorage::TEvCaptureVDiskLayoutResult, TEvBlobStorage::TEvCaptureVDiskLayout>(actorId);
        chunkToBlob.clear();
        for (const auto& item : res->Layout) {
            using T = TEvBlobStorage::TEvCaptureVDiskLayoutResult;
            if (item.Database == T::EDatabase::LogoBlobs && item.RecordType == T::ERecordType::HugeBlob) {
                chunkToBlob[item.Location.ChunkIdx].push_back(item.BlobId);
            }
        }
        if (chunkToBlob.size() == targetNumChunks) {
            break;
        }
    }

    std::set<TLogoBlobID> blobsToDelete;
    for (auto& [_, blobsOfChunk] : chunkToBlob) {
        blobsToDelete.insert(std::next(blobsOfChunk.begin()), blobsOfChunk.end());
        keep->push_back(blobsOfChunk.front());
    }

    // issue gc command
    {
        const TActorId& sender = env.Runtime->AllocateEdgeActor(1);
        env.Runtime->WrapInActorContext(sender, [&] {
            SendToBSProxy(sender, info->GroupID, NActors::NewEvent<TEvBlobStorage::TEvCollectGarbage>(1, 1, 1, 0, true, 1, Max<ui32>(),
                new TVector<TLogoBlobID>(*keep), nullptr, TInstant::Max(), true));
        });
        const auto& res = env.WaitForEdgeActorEvent<TEvBlobStorage::TEvCollectGarbageResult>(sender);
        UNIT_ASSERT_VALUES_EQUAL(res->Get()->Status, NKikimrProto::OK);
    }

    // wait for sync
    env.Sim(TDuration::Seconds(3));

    for (;;) {
        // trigger compaction
        {
            const auto& sender = env.Runtime->AllocateEdgeActor(actorId.NodeId());
            TAutoPtr<IEventHandle> ev = IEventHandle::Create(actorId, sender, TEvCompactVDisk::Create(EHullDbType::LogoBlobs));
            ev->Rewrite(TEvBlobStorage::EvForwardToSkeleton, actorId);
            env.Runtime->Send(ev, sender.NodeId());
            auto res = env.WaitForEdgeActorEvent<TEvCompactVDiskResult>(sender);
        }

        // check layout
        ui32 numUndeleted = 0;
        std::map<ui32, ui32> chunkToBlobs;
        auto res = env.SyncQuery<TEvBlobStorage::TEvCaptureVDiskLayoutResult, TEvBlobStorage::TEvCaptureVDiskLayout>(actorId);
        for (const auto& item : res->Layout) {
            using T = TEvBlobStorage::TEvCaptureVDiskLayoutResult;
            if (item.Database == T::EDatabase::LogoBlobs && item.RecordType == T::ERecordType::HugeBlob) {
                ++chunkToBlobs[item.Location.ChunkIdx];
                numUndeleted += blobsToDelete.count(item.BlobId);
            }
        }
        if (numUndeleted) {
            env.Sim(TDuration::Seconds(10));
            continue;
        }
        ui32 numTotalBlobs = 0;
        for (const auto& [_, numBlobs] : chunkToBlobs) {
            numTotalBlobs += numBlobs;
        }
        UNIT_ASSERT_VALUES_EQUAL(numTotalBlobs, targetNumChunks);
        if (chunkToBlobs.size() != targetNumChunks) {
            return nullptr; // some huge slots were already defragmented
        }
        break;
    }

    return info;
}

Y_UNIT_TEST_SUITE(Defragmentation) {
    Y_UNIT_TEST(DoesItWork) {
        for (;;) {
            TEnvironmentSetup env(TEnvironmentSetup::TSettings{
                .NodeCount = 1,
                .Erasure = TBlobStorageGroupType::ErasureNone,
            });

            TVector<TLogoBlobID> keep;
            TIntrusivePtr<TBlobStorageGroupInfo> info = PrepareEnv(env, &keep);
            if (!info) {
                continue;
            }
            const ui32 orderNum = 0;
            const TActorId& actorId = info->GetActorId(orderNum);

            // defrag
            {
                env.Sim(TDuration::Minutes(6)); // time enough to start defragmentation automatically
                auto factory = []{ return std::unique_ptr<IEventBase>(TEvCompactVDisk::Create(EHullDbType::LogoBlobs)); };
                env.SyncQueryFactory<TEvCompactVDiskResult>(actorId, factory, true);
            }

            // check layout again
            {
                std::map<ui32, ui32> chunkToBlobs;
                auto res = env.SyncQuery<TEvBlobStorage::TEvCaptureVDiskLayoutResult, TEvBlobStorage::TEvCaptureVDiskLayout>(actorId);
                for (const auto& item : res->Layout) {
                    using T = TEvBlobStorage::TEvCaptureVDiskLayoutResult;
                    if (item.Database == T::EDatabase::LogoBlobs && item.RecordType == T::ERecordType::HugeBlob) {
                        ++chunkToBlobs[item.Location.ChunkIdx];
                    }
                }
                UNIT_ASSERT_VALUES_EQUAL(chunkToBlobs.size(), 9 + 1); // defragmentation stopping if number of can be freed chunks is 9 + 1 chunk really used
            }

            return;
        }
    }

    Y_UNIT_TEST(DefragCompactionRace) {
        for (;;) {
            TEnvironmentSetup env(TEnvironmentSetup::TSettings{
                .NodeCount = 1,
                .Erasure = TBlobStorageGroupType::ErasureNone,
            });

            TVector<TLogoBlobID> keep;
            TIntrusivePtr<TBlobStorageGroupInfo> info = PrepareEnv(env, &keep);
            if (!info) {
                continue;
            }
            const ui32 orderNum = 0;
            const TActorId& actorId = info->GetActorId(orderNum);

            // set up filtering function to catch TEvPut events from defrag rewriter
            ui32 caughtPutNodeId;
            std::unique_ptr<IEventHandle> caughtPut;
            env.Runtime->FilterFunction = [&](ui32 nodeId, std::unique_ptr<IEventHandle>& ev) {
                if (ev->Type == TEvBlobStorage::EvVPut) {
                    UNIT_ASSERT(!caughtPut);
                    caughtPutNodeId = nodeId;
                    caughtPut = std::move(ev);
                    return false;
                }
                return true;
            };

            while (!caughtPut) {
                env.Sim(TDuration::Minutes(1));
            }

            // issue collect garbage command
            {
                const TActorId& sender = env.Runtime->AllocateEdgeActor(1);
                env.Runtime->WrapInActorContext(sender, [&] {
                    SendToBSProxy(sender, info->GroupID, NActors::NewEvent<TEvBlobStorage::TEvCollectGarbage>(1, 1, 2, 0, false, 0, 0,
                        nullptr, new TVector<TLogoBlobID>(keep), TInstant::Max(), true));
                });
                const auto& res = env.WaitForEdgeActorEvent<TEvBlobStorage::TEvCollectGarbageResult>(sender);
                UNIT_ASSERT_VALUES_EQUAL(res->Get()->Status, NKikimrProto::OK);
            }

            // trigger compaction
            auto factory = []{ return std::unique_ptr<IEventBase>(TEvCompactVDisk::Create(EHullDbType::LogoBlobs)); };
            env.SyncQueryFactory<TEvCompactVDiskResult>(actorId, factory, true);

            // ensure empty layout
            {
                auto res = env.SyncQuery<TEvBlobStorage::TEvCaptureVDiskLayoutResult, TEvBlobStorage::TEvCaptureVDiskLayout>(actorId);
                for (const auto& item : res->Layout) {
                    using T = TEvBlobStorage::TEvCaptureVDiskLayoutResult;
                    if (item.Database == T::EDatabase::LogoBlobs && item.RecordType == T::ERecordType::HugeBlob) {
                        UNIT_ASSERT(false);
                    }
                }
            }

            // issue some blob metadata
            {
                const TActorId& sender = env.Runtime->AllocateEdgeActor(1);
                env.Runtime->WrapInActorContext(sender, [&] {
                    SendToBSProxy(sender, info->GroupID, NActors::NewEvent<TEvBlobStorage::TEvCollectGarbage>(1, 1, 3, 0, false, 0, 0,
                        new TVector<TLogoBlobID>(keep), nullptr, TInstant::Max(), true));
                });
                const auto& res = env.WaitForEdgeActorEvent<TEvBlobStorage::TEvCollectGarbageResult>(sender);
                UNIT_ASSERT_VALUES_EQUAL(res->Get()->Status, NKikimrProto::OK);
            }

            // resume defrag
            env.Runtime->Send(caughtPut.release(), caughtPutNodeId);
            ui32 putCounter = 0;
            env.Runtime->FilterFunction = [&](ui32 /*nodeId*/, std::unique_ptr<IEventHandle>& ev) {
                if (ev->Type == TEvBlobStorage::EvVPut) {
                    ++putCounter;
                }
                return true;
            };
            env.Sim(TDuration::Minutes(5));
            UNIT_ASSERT_VALUES_EQUAL(putCounter, 1);

            return;
        }
    }

    void TestReadErrorHandlingBase(std::function<NPDisk::TEvChunkReadResult*(const NPDisk::TEvChunkReadResult*)> messChunkReadResult) {
        for (;;) {
            TEnvironmentSetup env(TEnvironmentSetup::TSettings{
                .NodeCount = 8,
                .Erasure = TBlobStorageGroupType::ErasureMirror3of4,
            });

            TVector<TLogoBlobID> keep;
            TIntrusivePtr<TBlobStorageGroupInfo> info = PrepareEnv(env, &keep);
            if (!info) {
                continue;
            }

            std::optional<TActorId> rewriterActorId;
            TAutoPtr<NPDisk::TEvChunkReadResult> readMsg;
            bool caughtRestore = false;
            bool caughtDone = false;
            ui32 rewrittenRecs = 0;
            ui32 rewrittenBytes = 0;
            env.Runtime->FilterFunction = [&](ui32 nodeId, std::unique_ptr<IEventHandle>& ev) {
                Y_UNUSED(nodeId);
                switch(ev->Type) {
                    case TEvBlobStorage::EvChunkReadResult:
                        if (!rewriterActorId.has_value() && IsDefragRewriter(env.Runtime->GetActor(ev->Recipient))) {
                            rewriterActorId = ev->Recipient;

                            readMsg = ev->Release<NPDisk::TEvChunkReadResult>();
                            env.Runtime->Send(
                                IEventHandle::Create(
                                    *rewriterActorId,
                                    ev->Sender,
                                    messChunkReadResult(readMsg.Get())),
                                ev->Sender.NodeId());

                            return false;
                        }
                        return true;
                    case TEvBlobStorage::EvDefragRewritten:
                        {
                            caughtDone = true;

                            const TEvDefragRewritten* msg = ev->Get<TEvDefragRewritten>();
                            rewrittenRecs += msg->RewrittenRecs;
                            rewrittenBytes += msg->RewrittenBytes;
                        }
                        return true;
                    case TEvBlobStorage::EvRestoreCorruptedBlob:
                        if (rewriterActorId == ev->Sender) {
                            UNIT_ASSERT_VALUES_EQUAL(caughtRestore, false);
                            caughtRestore = true;

                            const TEvRestoreCorruptedBlob* msg = ev->Get<TEvRestoreCorruptedBlob>();
                            UNIT_ASSERT_VALUES_EQUAL(msg->WriteRestoredParts, true);
                            UNIT_ASSERT_VALUES_EQUAL(msg->ReportNonrestoredParts, false);
                            UNIT_ASSERT_VALUES_EQUAL(msg->Items.size(), 1);
                            const TEvRecoverBlob::TItem& item = msg->Items[0];
                            UNIT_ASSERT_VALUES_EQUAL(item.CorruptedPart.ChunkIdx, readMsg->ChunkIdx);
                            UNIT_ASSERT_VALUES_EQUAL(item.CorruptedPart.Offset, readMsg->Offset);
                            UNIT_ASSERT_VALUES_EQUAL(item.CorruptedPart.Size, readMsg->Data.Size());
                        }
                    default:
                        return true;
                }
            };
            env.Sim(TDuration::Minutes(10));
            UNIT_ASSERT_VALUES_EQUAL(caughtDone, true);
            UNIT_ASSERT_VALUES_EQUAL(caughtRestore, true);
            UNIT_ASSERT_VALUES_EQUAL(rewrittenRecs, 20 - (9 + 1));  // // defragmentation stopping if number of can be freed chunks is 9 + 1 chunk really used
            UNIT_ASSERT(rewrittenBytes == 5778432 /*AddHeader=false*/ || rewrittenBytes == 5778487);

            return;
        }
    }

    Y_UNIT_TEST(CorruptedReadHandling) {
        TestReadErrorHandlingBase([] (const NPDisk::TEvChunkReadResult* msg) {
            return NActors::NewEvent<NPDisk::TEvChunkReadResult>(
                NKikimrProto::EReplyStatus::CORRUPTED,
                msg->ChunkIdx,
                msg->Offset,
                msg->Cookie,
                msg->StatusFlags,
                msg->ErrorReason
            );
        });
    }

    Y_UNIT_TEST(GappedReadHandling) {
        TestReadErrorHandlingBase([] (const NPDisk::TEvChunkReadResult* msg) {
             NPDisk::TEvChunkReadResult* res = NActors::NewEvent<NPDisk::TEvChunkReadResult>(
                NKikimrProto::EReplyStatus::OK,
                msg->ChunkIdx,
                msg->Offset,
                msg->Cookie,
                msg->StatusFlags,
                msg->ErrorReason
            );

            res->Data.SetData(msg->Data.ToString());
            res->Data.AddGap(0, res->Data.Size());

            return res;
        });
    }
}
