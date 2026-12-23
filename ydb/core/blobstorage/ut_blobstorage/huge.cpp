#include <ydb/core/blobstorage/ut_blobstorage/lib/env.h>
#include <ydb/core/blobstorage/ut_blobstorage/lib/common.h>
#include <ydb/core/util/lz4_data_generator.h>
#include <ydb/core/erasure/erasure.h>

namespace {

    class THugeBlobTest {
        TEnvironmentSetup Env;
        TTestActorSystem& Runtime;
        ui32 DataSize = 32_KB;
        TString Data = FastGenDataForLZ4(DataSize, 1 /*seed*/);
        TLogoBlobID BlobId{1000, 1, 1, 0, DataSize, 0};
        ui32 GroupId;
        TIntrusivePtr<TBlobStorageGroupInfo> Info;
        TBlobStorageGroupType GType;
        TBlobStorageGroupInfo::TVDiskIds VDiskIds;
        TBlobStorageGroupInfo::TServiceIds ServiceIds;
        std::vector<TActorId> PutQueueIds;
        std::vector<TActorId> GetQueueIds;
        std::vector<TRope> Parts;
        ui8 TestSubgroupNodeId = 6;
        TActorId DSProxyId;

    public:

        static THugeBlobTest CreateHugeBlobTest(bool plannedCompaction = true) {
            TFeatureFlags ff;
            ff.SetForceDistconfDisable(true);
            ff.SetEnableVDiskPlannedCompaction(plannedCompaction);
            return THugeBlobTest(std::move(ff));
        }

        THugeBlobTest(TFeatureFlags&& featureFlags)
            : Env{{
                    .Erasure = TBlobStorageGroupType::Erasure4Plus2Block,
                    .FeatureFlags = std::move(featureFlags),
                    .UseFakeConfigDispatcher = true,
                }}
            , Runtime(*Env.Runtime)
        {
            Env.CreateBoxAndPool(1, 1);

            std::vector<ui32> groups = Env.GetGroups();
            UNIT_ASSERT(!groups.empty());
            GroupId = groups.front();

            Info = Env.GetGroupInfo(GroupId);
            GType = Info->Type;

            Info->PickSubgroup(BlobId.Hash(), &VDiskIds, &ServiceIds);

            for (const TVDiskID& vdiskId : VDiskIds) {
                PutQueueIds.push_back(Env.CreateQueueActor(vdiskId, NKikimrBlobStorage::PutTabletLog, 0));
                GetQueueIds.push_back(Env.CreateQueueActor(vdiskId, NKikimrBlobStorage::GetFastRead, 0));
            }

            Parts.resize(GType.TotalPartCount());
            const bool success = ErasureSplit(TErasureType::CrcModeNone, GType, TRope(Data), Parts,
                nullptr, GetDefaultRcBufAllocator());
            UNIT_ASSERT(success);
        }

        void Put(ui8 subgroupNodeId, ui8 partIdx) {
            Put(subgroupNodeId, BlobId, partIdx);
        }

        void Put(ui8 subgroupNodeId, const TLogoBlobID& blobId, ui8 partIdx) {
            Cerr << "writing " << blobId << " partIdx# " << (int)partIdx << " to " << (int)subgroupNodeId << Endl;
            const TActorId queueActorId = PutQueueIds[subgroupNodeId];
            auto edge = Runtime.AllocateEdgeActor(queueActorId.NodeId(), __FILE__, __LINE__);
            const TLogoBlobID putId(blobId, partIdx + 1);
            Runtime.Send(IEventHandle::Create(queueActorId, edge, new TEvBlobStorage::TEvVPut(putId, Parts[partIdx],
                VDiskIds[subgroupNodeId], false, nullptr, TInstant::Max(),
                NKikimrBlobStorage::EPutHandleClass::TabletLog, false)), queueActorId.NodeId());
            auto res = Env.WaitForEdgeActorEvent<TEvBlobStorage::TEvVPutResult>(edge);
            auto& record = res->Get()->Record;
            UNIT_ASSERT_VALUES_EQUAL(record.GetStatus(), NKikimrProto::OK);
        }

        void CheckFirstPutSentIndividually() {
            const auto probe = Env.SyncQueryFactory<TEvBlobStorage::TEvVPutResult>(PutQueueIds.front(), [&] {
                auto ev = std::make_unique<TEvBlobStorage::TEvVPut>(TLogoBlobID(BlobId, 1), Parts.front(),
                    VDiskIds.front(), false, nullptr, TInstant::Max(), NKikimrBlobStorage::TabletLog, false);
                ev->Record.MutableMsgQoS()->SetSendMeCostSettings(true);
                return ev;
            });
            UNIT_ASSERT_VALUES_EQUAL(probe->Record.GetStatus(), NKikimrProto::OK);
            const auto& cost = probe->Record.GetMsgQoS().GetCostSettings();
            UNIT_ASSERT(cost.HasMinHugeBlobInBytes());
            // A part one byte below the on-disk threshold becomes huge when its header is included.
            const ui32 partSize = cost.GetMinHugeBlobInBytes() - 1;
            const TLogoBlobID blobId2{1000, 2, 1, 0, 1024, 0};
            UNIT_ASSERT_C(partSize && partSize + GType.PartSize(blobId2) <= MaxBatchedPutSize, partSize);
            const ui32 dataSize1 = partSize * GType.DataParts();
            TString data1 = FastGenDataForLZ4(dataSize1, 1 /*seed*/);
            TLogoBlobID blobId1{1000, 1, 2, 0, dataSize1, 0};
            UNIT_ASSERT_VALUES_EQUAL(GType.PartSize(blobId1), partSize);
            Runtime.FilterFunction = [&](ui32, std::unique_ptr<IEventHandle>& ev) {
                if (ev->GetTypeRewrite() == TEvBlobStorage::EvVMultiPut) {
                    for (const auto& item : ev->Get<TEvBlobStorage::TEvVMultiPut>()->Record.GetItems()) {
                        UNIT_ASSERT_UNEQUAL(LogoBlobIDFromLogoBlobID(item.GetBlobID()).FullID(), blobId1);
                    }
                }
                return true;
            };
            Y_DEFER { Runtime.FilterFunction = {}; };

            auto* put1 = NActors::NewEvent<TEvBlobStorage::TEvPut>(blobId1, data1, TInstant::Max(),
                NKikimrBlobStorage::TabletLog, TEvBlobStorage::TEvPut::TacticDefault);

            TString data2 = FastGenDataForLZ4(blobId2.BlobSize(), 1 /*seed*/);
            auto* put2 = NActors::NewEvent<TEvBlobStorage::TEvPut>(blobId2, data2, TInstant::Max(),
                NKikimrBlobStorage::TabletLog, TEvBlobStorage::TEvPut::TacticDefault);

            auto edge = Runtime.AllocateEdgeActor(DSProxyId.NodeId(), __FILE__, __LINE__);
            Runtime.Send(IEventHandle::Create(DSProxyId, edge, put1), DSProxyId.NodeId());
            Runtime.Send(IEventHandle::Create(DSProxyId, edge, put2), DSProxyId.NodeId());

            for (size_t i = 0; i < 2; ++i) {
                auto res = Env.WaitForEdgeActorEvent<TEvBlobStorage::TEvPutResult>(edge, false);
                auto status = res->Get()->Status;
                UNIT_ASSERT_VALUES_EQUAL(status, NKikimrProto::OK);
            }
            Env.Runtime->DestroyActor(edge);
        }

        void CreateDSProxy() {
            DSProxyId = Env.CreateRealDSProxy(GroupId, TestSubgroupNodeId);
        }

        void SwitchHugeBlobSize(bool small) {
            Cerr << "small blob# " << small << Endl;

            auto ev = std::make_unique<NConsole::TEvConsole::TEvConfigNotificationRequest>();
            auto& record = ev->Record;
            auto& config = *record.MutableConfig();
            auto& bsConfig = *config.MutableBlobStorageConfig();
            auto& perf = *bsConfig.MutableVDiskPerformanceSettings();
            auto& type = *perf.AddVDiskTypes();
            type.SetPDiskType(NKikimrBlobStorage::EPDiskType::ROT);
            type.SetMinHugeBlobSizeInBytes(small ? 4096 : 524288);

            const ui32 serviceNodeId = ServiceIds[TestSubgroupNodeId].NodeId();
            TActorId edge = Runtime.AllocateEdgeActor(serviceNodeId, __FILE__, __LINE__);
            Runtime.Send(IEventHandle::Create(NConsole::MakeConfigsDispatcherID(serviceNodeId), edge, ev.release()),
                serviceNodeId);
            Env.WaitForEdgeActorEvent<NConsole::TEvConsole::TEvConfigNotificationResponse>(edge);
        }

        void SetHugeBlobSizeOnAllVDisks(ui32 hugeBlobSize) {
            Cerr << "new MinHugeBlobSize# " << hugeBlobSize << Endl;

            for (auto& serviceId : ServiceIds) {
                auto ev = std::make_unique<NConsole::TEvConsole::TEvConfigNotificationRequest>();
                auto& record = ev->Record;
                auto& config = *record.MutableConfig();
                auto& bsConfig = *config.MutableBlobStorageConfig();
                auto& perf = *bsConfig.MutableVDiskPerformanceSettings();
                auto& type = *perf.AddVDiskTypes();
                type.SetPDiskType(NKikimrBlobStorage::EPDiskType::ROT);
                type.SetMinHugeBlobSizeInBytes(hugeBlobSize);
                const ui32 serviceNodeId = serviceId.NodeId();
                TActorId edge = Runtime.AllocateEdgeActor(serviceNodeId, __FILE__, __LINE__);
                Runtime.Send(IEventHandle::Create(NConsole::MakeConfigsDispatcherID(serviceNodeId), edge, ev.release()),
                    serviceNodeId);
                Env.WaitForEdgeActorEvent<NConsole::TEvConsole::TEvConfigNotificationResponse>(edge);
            }
        }

        void CompactFresh() {
            Cerr << "compacting fresh" << Endl;

            const TActorId serviceId = ServiceIds[TestSubgroupNodeId];
            const ui32 serviceNodeId = serviceId.NodeId();
            TActorId edge = Runtime.AllocateEdgeActor(serviceNodeId, __FILE__, __LINE__);
            Runtime.Send(IEventHandle::Create(serviceId, edge, TEvCompactVDisk::Create(EHullDbType::LogoBlobs,
                TEvCompactVDisk::EMode::FRESH_ONLY)), serviceNodeId);
            Env.WaitForEdgeActorEvent<TEvCompactVDiskResult>(edge);
        }

        void CompactLevels() {
            Cerr << "compacting levels" << Endl;

            const TActorId serviceId = ServiceIds[TestSubgroupNodeId];
            const ui32 serviceNodeId = serviceId.NodeId();
            TActorId edge = Runtime.AllocateEdgeActor(serviceNodeId, __FILE__, __LINE__);
            Runtime.Send(IEventHandle::Create(serviceId, edge, TEvCompactVDisk::Create(EHullDbType::LogoBlobs,
                TEvCompactVDisk::EMode::FULL)), serviceNodeId);
            Env.WaitForEdgeActorEvent<TEvCompactVDiskResult>(edge);
       }

        void PutPartsInMask(ui32 mask) {
            for (ui32 i = 0; i < GType.TotalPartCount(); ++i) {
                if (mask & (1 << i)) {
                    Put(TestSubgroupNodeId, i);
                }
            }
        }

        void CheckPartsInPlace(ui32 mask, ui32 numDistinctSST, std::optional<ui32> numLevel0Ssts = std::nullopt) {
            Cerr << "checking parts in place mask# " << mask << Endl;

            std::set<ui64> sstIds;
            std::set<ui64> level0SstIds;
            const TActorId serviceId = ServiceIds[TestSubgroupNodeId];
            auto captureRes = Env.SyncQuery<TEvBlobStorage::TEvCaptureVDiskLayoutResult,
                TEvBlobStorage::TEvCaptureVDiskLayout>(serviceId);
            for (const auto& item : captureRes->Layout) {
                using T = TEvBlobStorage::TEvCaptureVDiskLayoutResult;
                if (item.Database == T::EDatabase::LogoBlobs) {
                    Cerr << item.ToString() << Endl;
                    if (item.RecordType == T::ERecordType::IndexRecord && item.SstId) {
                        sstIds.insert(item.SstId);
                        if (item.Level == 0) {
                            level0SstIds.insert(item.SstId);
                        }
                    }
                }
            }
            UNIT_ASSERT_VALUES_EQUAL(sstIds.size(), numDistinctSST);
            if (numLevel0Ssts) {
                UNIT_ASSERT_VALUES_EQUAL(level0SstIds.size(), *numLevel0Ssts);
            }

            auto getQuery = TEvBlobStorage::TEvVGet::CreateExtremeDataQuery(VDiskIds[TestSubgroupNodeId],
                TInstant::Max(), NKikimrBlobStorage::EGetHandleClass::FastRead, {}, {}, {{BlobId}});
            const TActorId queueId = GetQueueIds[TestSubgroupNodeId];
            const ui32 queueNodeId = queueId.NodeId();
            auto edge = Runtime.AllocateEdgeActor(queueId.NodeId(), __FILE__, __LINE__);
            Runtime.Send(IEventHandle::Create(queueId, edge, getQuery.release()), queueNodeId);
            auto res = Env.WaitForEdgeActorEvent<TEvBlobStorage::TEvVGetResult>(edge);
            auto& record = res->Get()->Record;

            UNIT_ASSERT_VALUES_EQUAL(record.GetStatus(), NKikimrProto::OK);
            if (!mask) {
                UNIT_ASSERT_VALUES_EQUAL(record.ResultSize(), 1);
                auto& result = record.GetResult(0);
                UNIT_ASSERT_VALUES_EQUAL(LogoBlobIDFromLogoBlobID(result.GetBlobID()), BlobId);
                UNIT_ASSERT_VALUES_EQUAL(result.GetStatus(), NKikimrProto::NODATA);
            } else {
                for (const auto& result : record.GetResult()) {
                    const TLogoBlobID& id = LogoBlobIDFromLogoBlobID(result.GetBlobID());
                    UNIT_ASSERT_VALUES_EQUAL(id.FullID(), BlobId);
                    UNIT_ASSERT(id.PartId());
                    const ui8 partIdx = id.PartId() - 1;

                    UNIT_ASSERT_VALUES_EQUAL(result.GetStatus(), NKikimrProto::OK);
                    UNIT_ASSERT_EQUAL(res->Get()->GetBlobData(result), Parts[partIdx]);
                    UNIT_ASSERT(mask & (1 << partIdx));

                    mask &= ~(1 << partIdx);
                }
            }

            UNIT_ASSERT_VALUES_EQUAL(mask, 0);
        }

        void RunTest(ui32 fresh1, ui32 fresh2, ui32 huge1, ui32 huge2, bool targetHuge, ui32 fresh3, ui32 huge3,
                bool targetHuge2, bool targetHuge3) {
            if (fresh1 || fresh2) {
                SwitchHugeBlobSize(false);
                PutPartsInMask(fresh1);
                PutPartsInMask(fresh2);
                CheckPartsInPlace(fresh1 | fresh2, 0);
            }
            if (huge1 || huge2) {
                SwitchHugeBlobSize(true);
                PutPartsInMask(huge1);
                PutPartsInMask(huge2);
                CheckPartsInPlace(huge1 | huge2 | fresh1 | fresh2, 0);
            }
            const ui32 baseMask = fresh1 | fresh2 | huge1 | huge2;
            if (baseMask) {
                SwitchHugeBlobSize(targetHuge);
                CompactFresh();
                CheckPartsInPlace(baseMask, 1);
            }
            if (const ui32 extraMask = fresh3 | huge3) {
                if (fresh3) {
                    SwitchHugeBlobSize(false);
                    PutPartsInMask(fresh3);
                }
                if (huge3) {
                    SwitchHugeBlobSize(true);
                    PutPartsInMask(huge3);
                }
                SwitchHugeBlobSize(targetHuge2);
                CompactFresh();
                CheckPartsInPlace(baseMask | extraMask, !!baseMask + !!extraMask);

                SwitchHugeBlobSize(targetHuge3);
                CompactLevels();
                CheckPartsInPlace(baseMask | extraMask, 1);
            }
        }

        // A part of the blob the test VDisk may keep: its own one when it is a main replica, any when a handoff.
        ui8 PartForTestVDisk(const TLogoBlobID& blobId) const {
            const ui32 idx = Info->GetIdxInSubgroup(VDiskIds[TestSubgroupNodeId], blobId.Hash());
            return idx < GType.TotalPartCount() ? idx : 0;
        }

        void CollectHard(ui64 tabletId, ui32 collectStep) {
            Cerr << "hard barrier for tablet " << tabletId << Endl;
            const TActorId queueActorId = PutQueueIds[TestSubgroupNodeId];
            auto edge = Runtime.AllocateEdgeActor(queueActorId.NodeId(), __FILE__, __LINE__);
            Runtime.Send(IEventHandle::Create(queueActorId, edge, new TEvBlobStorage::TEvVCollectGarbage(tabletId, 1, 1, 0,
                true, 1, collectStep, true, nullptr, nullptr, VDiskIds[TestSubgroupNodeId], TInstant::Max())),
                queueActorId.NodeId());
            auto res = Env.WaitForEdgeActorEvent<TEvBlobStorage::TEvVCollectGarbageResult>(edge);
            UNIT_ASSERT_VALUES_EQUAL(res->Get()->Record.GetStatus(), NKikimrProto::OK);
        }

        ui32 CountLevel0Ssts() {
            std::set<ui64> sstIds;
            auto captureRes = Env.SyncQuery<TEvBlobStorage::TEvCaptureVDiskLayoutResult,
                TEvBlobStorage::TEvCaptureVDiskLayout>(ServiceIds[TestSubgroupNodeId]);
            for (const auto& item : captureRes->Layout) {
                using T = TEvBlobStorage::TEvCaptureVDiskLayoutResult;
                if (item.Database == T::EDatabase::LogoBlobs && item.RecordType == T::ERecordType::IndexRecord &&
                        item.SstId && item.Level == 0) {
                    sstIds.insert(item.SstId);
                }
            }
            return sstIds.size();
        }

        // huge slots the test VDisk has allocated: {total, ones no index record refers to}
        std::pair<ui64, ui64> GetHugeSlots() {
            const TActorId serviceId = ServiceIds[TestSubgroupNodeId];
            const TActorId edge = Runtime.AllocateEdgeActor(serviceId.NodeId(), __FILE__, __LINE__);
            auto request = std::make_unique<TEvGetVDiskSpaceReportRequest>();
            request->Record.SetForceRecalculation(true);
            Runtime.Send(IEventHandle::Create(serviceId, edge, request.release()), serviceId.NodeId());
            const auto res = Env.WaitForEdgeActorEvent<TEvGetVDiskSpaceReportResponse>(edge);
            const auto& record = res->Get()->Record;
            UNIT_ASSERT_VALUES_EQUAL(record.GetStatus(), NKikimrProto::EReplyStatus_Name(NKikimrProto::OK));
            ui64 total = 0;
            ui64 unreferenced = 0;
            for (const auto& sizeClass : record.GetReport().GetHuge().GetSizeClasses()) {
                total += sizeClass.GetLiveSlotCount() + sizeClass.GetGcDeadSlotCount()
                    + sizeClass.GetMergeRedundantSlotCount() + sizeClass.GetUnclassifiedSlotCount();
                unreferenced += sizeClass.GetUnclassifiedSlotCount();
            }
            Cerr << "huge slots total# " << total << " unreferenced# " << unreferenced << Endl;
            return {total, unreferenced};
        }

        void RunHugeToInlineRewrite() {
            SwitchHugeBlobSize(true);
            Put(TestSubgroupNodeId, 0);
            // Put the old SST below the partially sorted levels so an opportunistic merge of
            // adjacent levels cannot reclaim the slot before we check the targeted compaction.
            CompactLevels();

            const TActorId service = ServiceIds[TestSubgroupNodeId];
            using TLayout = TEvBlobStorage::TEvCaptureVDiskLayoutResult;
            const auto layout = Env.SyncQuery<TLayout, TEvBlobStorage::TEvCaptureVDiskLayout>(service);
            THashSet<ui64> tables;
            for (const auto& item : layout->Layout) {
                if (item.RecordType == TLayout::ERecordType::HugeBlob && item.BlobId == BlobId) {
                    tables.insert(item.SstId);
                }
            }
            UNIT_ASSERT_VALUES_EQUAL(tables.size(), 1u);
            UNIT_ASSERT(!tables.contains(0));
            UNIT_ASSERT_EQUAL(GetHugeSlots(), std::make_pair(ui64(1), ui64(0)));

            // Defrag rewrites the part at the new threshold and requests compaction of just the
            // SST referencing the old slot. The request flushes the rewrite into a separate SST.
            SwitchHugeBlobSize(false);
            Put(TestSubgroupNodeId, 0);
            Env.SyncQueryFactory<TEvCompactVDiskResult>(service, [&] {
                return std::unique_ptr<TEvCompactVDisk>(TEvCompactVDisk::Create(EHullDbType::LogoBlobs, tables));
            });
            CheckPartsInPlace(1, 2);
            UNIT_ASSERT_EQUAL(GetHugeSlots(), std::make_pair(ui64(0), ui64(0)));

            Env.RestartNode(service.NodeId());
            Env.Sim(TDuration::Seconds(30));
            Env.CheckBlob(service, VDiskIds[TestSubgroupNodeId], TLogoBlobID(BlobId, 1), Parts[0].ConvertToString());
            UNIT_ASSERT_EQUAL(GetHugeSlots(), std::make_pair(ui64(0), ui64(0)));
        }

        // A table was dropped while its VDisk was short of space: blob G of the dropped tablet is collected, but its
        // huge slot is referenced from a Level 0 SST that also holds live data. The live blob is split between two
        // Level 0 SSTs: parts 0 and 2 inline in the older one, as they were written before the huge blob size went
        // down, and parts 0 and 1 in huge slots in the newer one. Under space pressure the two are compacted together.
        // The job takes no new huge slot, which part 2 would need, so the blob is written inline and all three huge
        // slots go.
        void RunEmergencyLevel0Test() {
            SwitchHugeBlobSize(false);
            Put(TestSubgroupNodeId, 0);
            Put(TestSubgroupNodeId, 2);
            CompactFresh();

            SwitchHugeBlobSize(true);
            Put(TestSubgroupNodeId, 0);
            Put(TestSubgroupNodeId, 1);
            const TLogoBlobID droppedId(2000, 1, 1, 0, DataSize, 0);
            Put(TestSubgroupNodeId, droppedId, PartForTestVDisk(droppedId));
            CompactFresh();
            CollectHard(droppedId.TabletID(), droppedId.Step());

            CheckPartsInPlace(0b111, 2, 2);
            UNIT_ASSERT_EQUAL(GetHugeSlots(), std::make_pair(ui64(3), ui64(0)));

            for (const auto& [key, state] : Env.PDiskMockStates) {
                state->SetStatusFlags(NKikimrBlobStorage::TPDiskSpaceColor::YELLOW);
            }
            for (TInstant deadline = Env.Now() + TDuration::Minutes(10); CountLevel0Ssts(); ) {
                UNIT_ASSERT_C(Env.Now() < deadline, "Level 0 was not compacted");
                Env.Sim(TDuration::Seconds(10));
            }

            CheckPartsInPlace(0b111, 1);
            UNIT_ASSERT_EQUAL(GetHugeSlots(), std::make_pair(ui64(0), ui64(0)));
        }

        static void CompactionTest(ui32 fresh1) {
            for (ui32 fresh2 = 0; fresh2 < 2; ++fresh2) {
            for (ui32 huge1 = 0; huge1 < 4; ++huge1) {
            for (ui32 huge2 = 0; huge2 < 2; ++huge2) {
            for (bool targetHuge : {true, false}) {
            for (ui32 fresh3 = 0; fresh3 < 4; ++fresh3) {
            for (ui32 huge3 = 0; huge3 < 2; ++huge3) {
            for (bool targetHuge2 : {true, false}) {
            for (bool targetHuge3 : {true, false}) {
                Cerr << "fresh1# " << fresh1 << " fresh2# " << fresh2 << " huge1# " << huge1
                    << " huge2# " << huge2 << " targetHuge# " << targetHuge
                    << " fresh3# " << fresh3
                    << " huge3# " << huge3
                    << " targetHuge2# " << targetHuge2
                    << " targetHuge3# " << targetHuge3
                    << Endl;
                THugeBlobTest test = THugeBlobTest::CreateHugeBlobTest();
                test.RunTest(fresh1, fresh2, huge1, huge2, targetHuge, fresh3, huge3, targetHuge2, targetHuge3);
            }}}}}}}}
        }
    };

}

Y_UNIT_TEST_SUITE(HugeBlobOnlineSizeChange) {

    Y_UNIT_TEST(Compaction0) { THugeBlobTest::CompactionTest(0); }
    Y_UNIT_TEST(Compaction1) { THugeBlobTest::CompactionTest(1); }
    Y_UNIT_TEST(Compaction2) { THugeBlobTest::CompactionTest(2); }
    Y_UNIT_TEST(Compaction3) { THugeBlobTest::CompactionTest(3); }
    Y_UNIT_TEST(Compaction4) { THugeBlobTest::CompactionTest(4); }
    Y_UNIT_TEST(Compaction5) { THugeBlobTest::CompactionTest(5); }
    Y_UNIT_TEST(Compaction6) { THugeBlobTest::CompactionTest(6); }
    Y_UNIT_TEST(Compaction7) { THugeBlobTest::CompactionTest(7); }

    Y_UNIT_TEST(HugeToInlineRewriteReleasesOldSlot) {
        THugeBlobTest test = THugeBlobTest::CreateHugeBlobTest();
        test.RunHugeToInlineRewrite();
    }

    Y_UNIT_TEST(EmergencyLevel0RunPlanned) {
        THugeBlobTest test = THugeBlobTest::CreateHugeBlobTest(true);
        test.RunEmergencyLevel0Test();
    }

    // An unplanned job (planned compaction off, or no pressure from the PDisk yet) takes no new huge slot either,
    // though an ordinary compaction moves part 2 into one at this huge blob size.
    Y_UNIT_TEST(EmergencyLevel0RunUnplanned) {
        THugeBlobTest test = THugeBlobTest::CreateHugeBlobTest(false);
        test.RunEmergencyLevel0Test();
    }

    Y_UNIT_TEST(SendHugeViaDSProxy) {
        // https://github.com/ydb-platform/ydb/issues/30753
        THugeBlobTest test = THugeBlobTest::CreateHugeBlobTest();
        test.SetHugeBlobSizeOnAllVDisks(32513);
        test.CreateDSProxy();
        test.CheckFirstPutSentIndividually();
    }

}
