#include "blobstorage_pdisk_ut.h"
#include "blobstorage_pdisk_ut_env.h"
#include "blobstorage_pdisk_completion_impl.h"

#include <util/generic/algorithm.h>

namespace NKikimr {

Y_UNIT_TEST_SUITE(TPDiskLogRestart) {

    static TString MakeSysLogRecord(ui32 chunkCount, ui32 head, ui32 first, ui64 version) {
        NPDisk::TSysLogRecord record;
        record.Version = version;
        if (version == PDISK_SYS_LOG_RECORD_VERSION_9) {
            record.OwnerVDisks[2] = TVDiskID(1, 1000, 0, 0, 0);
        }
        record.LogHeadChunkIdx = head;
        for (auto& nonce : record.Nonces.Value) {
            nonce = 1;
        }
        NPDisk::TChunkInfo chunk;
        chunk.OwnerId = NPDisk::OwnerUnallocated;
        NPDisk::TSysLogFirstNoncesToKeep nonces;
        const ui64 trimBytes = NPDisk::TChunkTrimInfo::SizeForChunkCount(chunkCount);
        TString data;
        auto append = [&](const auto& value) {
            data.append(reinterpret_cast<const char*>(&value), sizeof(value));
        };
        append(record);
        for (ui32 i = 0; i < chunkCount; ++i) {
            append(chunk);
        }
        append(nonces);
        append(trimBytes);
        data.append(trimBytes, '\0');
        append(first);
        if (version >= PDISK_SYS_LOG_RECORD_VERSION_7) {
            const auto info = CompatibilityInfo.MakeStored(NKikimrConfig::TCompatibilityRule::PDisk).SerializeAsString();
            append(ui32(info.size()));
            data.append(info);
        }
        return data;
    }

    static void CheckSysLogRecord(TStringBuf data, TStringBuf expectedError, ui32 groupSize = 0) {
        auto config = MakeIntrusive<TPDiskConfig>("", ui64{12345}, ui32{12345},
            TPDiskCategory(NPDisk::DEVICE_TYPE_ROT, 0).GetRaw());
        config->FeatureFlags.SetSuppressCompatibilityCheck(ReadUnaligned<ui64>(data.data()) < PDISK_SYS_LOG_RECORD_VERSION_7);
        auto pdisk = MakeHolder<NPDisk::TPDisk>(std::make_shared<NPDisk::TPDiskCtx>(), config,
            MakeIntrusive<::NMonitoring::TDynamicCounters>());
        pdisk->Format.DiskSize = 8ull * pdisk->Format.ChunkSize;
        pdisk->Format.SystemChunkCount = 2;

        const ui32 nextOffset = pdisk->Format.FirstSysLogSectorIdx() * pdisk->Format.SectorSize;
        NPDisk::TEvReadLogResult result(NKikimrProto::OK, {0, 0}, {0, nextOffset}, true, 0, {}, 0);
        result.Results.emplace_back(TLogSignature(0), TRcBuf::Copy(data.data(), data.size()), 1);
        TString error;
        UNIT_ASSERT_C(pdisk->ProcessChunk0(result, error) == expectedError.empty(), error);
        if (!expectedError.empty()) {
            UNIT_ASSERT_C(error.Contains(expectedError), error);
        }
        UNIT_ASSERT_VALUES_EQUAL(pdisk->OwnerData[2].GroupSizeInUnits, groupSize);
    }

    Y_UNIT_TEST(SysLogChunkIndexesAreValidated) {
        constexpr ui32 chunkCount = 8;
        constexpr ui32 systemChunkCount = 2;
        auto check = [&](ui32 head, ui32 first, TStringBuf expectedError) {
            CheckSysLogRecord(MakeSysLogRecord(chunkCount, head, first, PDISK_SYS_LOG_RECORD_VERSION_6), expectedError);
        };
        for (ui32 idx : {0u, systemChunkCount - 1, chunkCount, Max<ui32>()}) {
            check(idx, systemChunkCount, "LogHeadChunkIdx");
            check(systemChunkCount, idx, "FirstLogChunkToParseCommits");
        }
        check(systemChunkCount, systemChunkCount, {});
        check(chunkCount - 1, chunkCount - 1, {});
    }

    Y_UNIT_TEST(SysLogSectionsAreValidated) {
        auto bytes = [](ui32 value) {
            return TString(reinterpret_cast<const char*>(&value), sizeof(value));
        };
        const auto v6 = MakeSysLogRecord(8, 2, 2, PDISK_SYS_LOG_RECORD_VERSION_6);
        const auto v7 = MakeSysLogRecord(8, 2, 2, PDISK_SYS_LOG_RECORD_VERSION_7);
        const auto v8 = MakeSysLogRecord(8, 2, 2, PDISK_SYS_LOG_RECORD_VERSION_8);
        const auto v9 = MakeSysLogRecord(8, 2, 2, PDISK_SYS_LOG_RECORD_VERSION_9);
        CheckSysLogRecord(v7, {});
        CheckSysLogRecord(v8 + bytes(0), {});
        // v8 records can have leading zero pairs.
        CheckSysLogRecord(v8 + bytes(4) + TString("\0\0\x02\xff", 4), {}, 255);
        CheckSysLogRecord(v9 + bytes(2) + "\x02\xff", {}, 1000);
        const auto firstChunkOffset = v6.size() - sizeof(ui32);
        const auto trimOffset = firstChunkOffset - NPDisk::TChunkTrimInfo::SizeForChunkCount(8);
        CheckSysLogRecord(TStringBuf(v6).Head(trimOffset - sizeof(ui64) - 1), "FirstNoncesToKeep");
        CheckSysLogRecord(TStringBuf(v6).Head(trimOffset - 1), "ChunkTrimInfo");
        CheckSysLogRecord(TStringBuf(v6).Head(trimOffset), "ChunkTrimInfo");
        CheckSysLogRecord(TStringBuf(v6).Head(firstChunkOffset), "FirstLogChunkToParseCommits");
        for (ui32 i = 0; i < sizeof(ui32); ++i) {
            CheckSysLogRecord(TStringBuf(v7).Head(v6.size() + i), "CompatibilityInfo");
            CheckSysLogRecord(v8 + TString(i, '\0'), "GroupSizeInUnits");
            CheckSysLogRecord(v9 + TString(i, '\0'), "GroupSizeInUnits");
        }
        CheckSysLogRecord(TStringBuf(v7).Head(v7.size() - 1), "CompatibilityInfo");
        CheckSysLogRecord(TString(v7.data(), v6.size()) + bytes(1) + "\xff", "CompatibilityInfo protobuf");
        CheckSysLogRecord(v8 + bytes(2) + "\x02", "GroupSizeInUnits");
        CheckSysLogRecord(v8 + bytes(3) + "\x02\xff\x01", "GroupSizeInUnits");
        CheckSysLogRecord(v8 + bytes(Max<ui32>()), "GroupSizeInUnits");
    }

    Y_UNIT_TEST(SysLogRecordWithTruncatedGroupSizeInUnitsInfo) {
        TActorTestContext testCtx({.DiskSize = 1_GB, .ChunkSize = 1_MB});
        testCtx.GetPDisk();
        testCtx.RestartPDiskSync();

        TSignalEvent written;
        testCtx.SafeRunOnPDisk([&](NPDisk::TPDisk* pdisk) {
            const auto head = pdisk->Format.SystemChunkCount;
            auto data = MakeSysLogRecord(pdisk->Format.DiskSizeChunks(), head, head, PDISK_SYS_LOG_RECORD_VERSION_8);
            const ui32 size = 1000;
            data.append(reinterpret_cast<const char*>(&size), sizeof(size));
            const NPDisk::TReqId reqId(NPDisk::TReqId::Test0, 0);
            pdisk->SysLogger->LogHeader(0, 0, pdisk->SysLogLsn++, data.size(), reqId, {});
            pdisk->SysLogger->LogDataPart(data.data(), data.size(), reqId, {});
            pdisk->SysLogger->TerminateLog(reqId, {});
            pdisk->SysLogger->Flush(reqId, {}, new NPDisk::TCompletionSignal(&written));
        });
        written.WaitI();
        testCtx.TestResponse<NPDisk::TEvYardControlResult>(
            NActors::NewEvent<NPDisk::TEvYardControl>(NPDisk::TEvYardControl::PDiskStop, nullptr), NKikimrProto::OK);
        const auto result = testCtx.TestResponse<NPDisk::TEvYardControlResult>(
            NActors::NewEvent<NPDisk::TEvYardControl>(NPDisk::TEvYardControl::PDiskStart, &testCtx.MainKey), NKikimrProto::CORRUPTED);
        UNIT_ASSERT_STRING_CONTAINS(result->ErrorReason, "GroupSizeInUnits");
    }

    Y_UNIT_TEST(SysLogPreservesGroupSizeInUnits) {
        TActorTestContext testCtx({.DiskSize = 4_GB, .ChunkSize = 1_MB});
        auto writeRecord = [&] {
            TSignalEvent written;
            const auto size = testCtx.SafeRunOnPDisk([&](NPDisk::TPDisk* pdisk) {
                const auto before = pdisk->Mon.BandwidthPSysLogPayload->Val();
                pdisk->WriteSysLogRestorePoint(new NPDisk::TCompletionSignal(&written),
                    NPDisk::TReqId(NPDisk::TReqId::Test0, 0), {});
                return pdisk->Mon.BandwidthPSysLogPayload->Val() - before;
            });
            written.WaitI();
            return size;
        };
        const auto emptySize = writeRecord();
        TVector<std::pair<NPDisk::TOwner, ui32>> owners;
        for (ui32 size : {0u, 1u, 255u, 256u, 257u, 1000u}) {
            TVDiskMock disk(&testCtx, true);
            disk.InitFull(size);
            owners.emplace_back(disk.PDiskParams->Owner, size);
            UNIT_ASSERT_VALUES_EQUAL(writeRecord(), emptySize + owners.size() * 2);
        }
        testCtx.RestartPDiskSync();
        testCtx.SafeRunOnPDisk([&](NPDisk::TPDisk* pdisk) {
            ui32 slots = 0;
            for (const auto& [owner, size] : owners) {
                const auto weight = TPDiskConfig::GetOwnerWeight(size, pdisk->Cfg->SlotSizeInUnits);
                UNIT_ASSERT_VALUES_EQUAL(pdisk->OwnerData[owner].GroupSizeInUnits, size);
                UNIT_ASSERT_VALUES_EQUAL(pdisk->OwnerData[owner].VDiskId.GroupGeneration, Max<ui32>());
                UNIT_ASSERT_VALUES_EQUAL(pdisk->SysLogRecord.OwnerVDisks[owner].GroupGeneration, Max<ui32>());
                UNIT_ASSERT_VALUES_EQUAL(pdisk->Keeper.GetOwnerWeight(owner), weight);
                slots += weight;
            }
            UNIT_ASSERT_VALUES_EQUAL(pdisk->Keeper.GetNumActiveSlots(), slots);
        });
    }

    Y_UNIT_TEST(TornWideSysLogRecord) {
        using namespace NPDisk;
        // Six owners took four bytes each in legacy v8 records including the leading zero pairs.
        // Pick the largest disk where that record still fits in six sector sets.
        TDiskFormat format{};
        format.Clear(true);
        constexpr ui32 sets = 6;
        const auto capacity = sets * format.SectorPayloadSize() - sizeof(TFirstLogPageHeader)
            - (sets - 1) * sizeof(TLogPageHeader);
        const auto fixed = MakeSysLogRecord(0, 0, 0, PDISK_SYS_LOG_RECORD_VERSION_8).size() + sizeof(ui32) + 6 * 4;
        ui32 chunks = (capacity - fixed) / sizeof(TChunkInfo);
        while (fixed + chunks * sizeof(TChunkInfo) + TChunkTrimInfo::SizeForChunkCount(chunks) > capacity) {
            --chunks;
        }

        for (ui32 prefix = 0; prefix < sets; ++prefix) {
            TActorTestContext testCtx({.DiskSize = ui64(chunks) * format.ChunkSize, .PhysicalChunkSize = format.ChunkSize});
            TVDiskMock vdisk(&testCtx, true);
            vdisk.InitFull(256);
            for (ui32 i = 1; i < 6; ++i) {
                TVDiskMock(&testCtx, true).Init(1);
            }

            // Fill the ring, then simulate a power loss by restoring the unwritten suffix.
            const auto& map = testCtx.TestCtx.SectorMap;
            const ui32 setSize = ReplicationFactor * format.SectorSize;
            TAlignedData oldRecord(sets * setSize);
            ui64 offset = 0;
            for (ui32 i = 0; i <= RecordsInSysLog; ++i) {
                TSignalEvent written;
                testCtx.SafeRunOnPDisk([&](TPDisk* pdisk) {
                    const auto& logger = *pdisk->SysLogger;
                    const auto begin = logger.SectorIdx;
                    if (i == RecordsInSysLog) {
                        UNIT_ASSERT_LE(begin + sets * ReplicationFactor, logger.EndSectorIdx);
                        offset = begin * format.SectorSize;
                        UNIT_ASSERT(map->Read(oldRecord.Get(), oldRecord.Size(), offset));
                    }
                    pdisk->WriteSysLogRestorePoint(new TCompletionSignal(&written), TReqId(TReqId::Test0, 0), {});
                    const auto end = logger.SectorIdx == logger.FirstSectorIdx ? logger.EndSectorIdx : logger.SectorIdx;
                    UNIT_ASSERT_VALUES_EQUAL(end - begin, sets * ReplicationFactor);
                });
                written.WaitI();
            }
            const ui32 kept = prefix * setSize;
            UNIT_ASSERT(map->Write(oldRecord.Get() + kept, oldRecord.Size() - kept, offset + kept));
            testCtx.RestartPDiskSync();
            vdisk.Init(256);
            UNIT_ASSERT_VALUES_EQUAL(vdisk.ReadLog(), vdisk.OwnedLogRecords());
        }
    }

    Y_UNIT_TEST(DecommitInProgressChunkKeepsItsOwnerInSysLog) {
        TActorTestContext testCtx({
            .DiskSize = 1ull << 30,
            .ChunkSize = 1 << 20,
            .SmallDisk = true,
        });
        TVDiskMock vdisk(&testCtx);
        vdisk.InitFull();
        vdisk.ReserveChunk();
        vdisk.CommitReservedChunks();
        const auto owner = vdisk.PDiskParams->Owner;
        const TChunkIdx chunk = *vdisk.Chunks[EChunkState::COMMITTED].begin();

        // Cut away the allocation record so replay cannot restore ownership on its own.
        const auto logHead = testCtx.SafeRunOnPDisk([](NPDisk::TPDisk* pdisk) {
            return pdisk->SysLogRecord.LogHeadChunkIdx;
        });
        vdisk.SendEvLogSync(testCtx.GetPDisk()->Format.ChunkSize);
        vdisk.CutLogAllButOne();
        testCtx.GetRuntime()->WaitFor("log head to advance", [&] {
            return testCtx.SafeRunOnPDisk([&](NPDisk::TPDisk* pdisk) {
                return pdisk->SysLogRecord.LogHeadChunkIdx != logHead;
            });
        }, TDuration::Seconds(10));

        // Stop between BeforeLoggingCommitRecord and the durable DeleteToDecommitted record.
        TSignalEvent written;
        const ui64 nonce = testCtx.SafeRunOnPDisk([&](NPDisk::TPDisk* pdisk) {
            auto& state = pdisk->ChunkState[chunk];
            UNIT_ASSERT_VALUES_EQUAL(state.CommitState, NPDisk::TChunkState::DATA_COMMITTED);
            state.CommitState = NPDisk::TChunkState::DATA_COMMITTED_DECOMMIT_IN_PROGRESS;
            pdisk->WriteSysLogRestorePoint(new NPDisk::TCompletionSignal(&written),
                NPDisk::TReqId(NPDisk::TReqId::Test0, 0), {});
            return state.Nonce;
        });
        written.WaitI();

        testCtx.RestartPDiskSync();
        vdisk.Init();
        testCtx.SafeRunOnPDisk([&](NPDisk::TPDisk* pdisk) {
            const auto& state = pdisk->ChunkState[chunk];
            UNIT_ASSERT_VALUES_EQUAL(state.OwnerId, owner);
            UNIT_ASSERT_VALUES_EQUAL(state.Nonce, nonce);
            UNIT_ASSERT_VALUES_EQUAL(state.CommitState, NPDisk::TChunkState::DATA_COMMITTED);
        });
    }

    // The log can end exactly at the end of a log chunk with no valid reference to the next chunk, for example when
    // the PDisk stops after writing the last sector of the chunk and before writing the reference. After a restart
    // the PDisk continues the log in a new chunk, and the old chunk must be released once no owner needs it.
    Y_UNIT_TEST(ChunkAtTheEndOfTheLogIsReleasedAfterRestart) {
        TActorTestContext testCtx({
            .IsBad = false,
            .DiskSize = 1ull << 30,
            .ChunkSize = 1ull * (1 << 20),
            .SmallDisk = true,
        });
        TVDiskMock vdisk(&testCtx);
        vdisk.InitFull();

        // Every log write ends its last sector, so the logger is at the first sector of a new chunk only when the
        // previous chunk is full and nothing has been written into the new one yet.
        do {
            vdisk.SendEvLogSync(1024);
        } while (!testCtx.GetPDisk()->CommonLogger->OnFirstSectorInChunk());

        const auto [chunkIdx, referenceOffset] = testCtx.SafeRunOnPDisk([](NPDisk::TPDisk *pdisk) {
            UNIT_ASSERT_VALUES_EQUAL(pdisk->LogChunks.size(), 2);
            const ui32 chunkIdx = pdisk->LogChunks.front().ChunkIdx;
            return std::make_pair(chunkIdx, pdisk->Format.Offset(chunkIdx, pdisk->UsableSectorsPerLogChunk()));
        });

        // Lose the reference to the next chunk, as if the PDisk had stopped before writing it.
        const TString zeroes(testCtx.GetPDisk()->Format.SectorSize * NPDisk::ReplicationFactor, '\0');
        UNIT_ASSERT(testCtx.TestCtx.SectorMap->Write((const ui8*)zeroes.data(), zeroes.size(), referenceOffset));

        testCtx.RestartPDiskSync();
        vdisk.Init();
        vdisk.ReadLog();
        testCtx.SafeRunOnPDisk([&](NPDisk::TPDisk *pdisk) {
            Cerr << "after restart logger chunkIdx# " << pdisk->CommonLogger->ChunkIdx
                << " sectorIdx# " << pdisk->CommonLogger->SectorIdx << " log chunks#";
            for (const NPDisk::TLogChunkInfo& info : pdisk->LogChunks) {
                Cerr << " " << info.ChunkIdx << ":" << (ui32)pdisk->ChunkState[info.ChunkIdx].CommitState;
            }
            Cerr << Endl;
        });

        // Move the owner's log past the old chunk.
        vdisk.SendEvLogSync();
        vdisk.CutLogAllButOne();

        auto isLogChunk = [&] {
            return testCtx.SafeRunOnPDisk([&](NPDisk::TPDisk *pdisk) {
                return AnyOf(pdisk->LogChunks, [&](const NPDisk::TLogChunkInfo& info) {
                    return info.ChunkIdx == chunkIdx;
                });
            });
        };
        for (ui32 i = 0; i < 500 && isLogChunk(); ++i) {
            Sleep(TDuration::MilliSeconds(10));
        }
        UNIT_ASSERT_C(!isLogChunk(), "chunkIdx# " << chunkIdx << " is still a log chunk although no owner needs it");
    }
}

} // namespace NKikimr
