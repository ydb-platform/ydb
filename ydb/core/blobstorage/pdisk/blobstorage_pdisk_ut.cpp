#include "blobstorage_pdisk_ut.h"

#include "blobstorage_pdisk_abstract.h"
#include "blobstorage_pdisk_completion_impl.h"
#include "blobstorage_pdisk_impl.h"
#include "blobstorage_pdisk_params.h"
#include "blobstorage_pdisk_tools.h"
#include "blobstorage_pdisk_ut_env.h"

#include <algorithm>
#include <tuple>
#include <type_traits>
#include <library/cpp/logger/record.h>
#include <library/cpp/logger/stream.h>
#include <ydb/core/blobstorage/base/blobstorage_events.h>
#include <ydb/core/blobstorage/crypto/default.h>
#include <ydb/core/driver_lib/version/ut/ut_helpers.h>
#include <ydb/core/testlib/actors/test_runtime.h>

#include <ydb/library/actors/interconnect/rdma/mem_pool.h>

#include <util/system/hp_timer.h>
#include <util/generic/scope.h>
#if defined(__linux__)
#include "blobstorage_pdisk_test_peer.h"
#include <ydb/library/pdisk_io/uring_router_test_peer.h>
#include <ydb/library/pdisk_io/uring_test_support.h>
#include <thread>
#include <sys/file.h>
#endif
#include <array>

namespace NKikimr {

NPDisk::TEvChunkWrite::TPartsPtr GenParts(TReallyFastRng32& rng, size_t size) {
    if (size == 0) {
        return MakeIntrusive<NPDisk::TEvChunkWrite::TAlignedParts>(PrepareData(0));
    }
    static int testCase = 0;
    switch(testCase++) {
        case 0: {
            auto data = PrepareData(size);

            auto counter = MakeIntrusive<::NMonitoring::TCounterForPtr>();
            TMemoryConsumer consumer(counter);
            TTrackableBuffer buffer(std::move(consumer), data.data(), data.size());
            return MakeIntrusive<NPDisk::TEvChunkWrite::TBufBackedUpParts>(std::move(buffer));
        }
        case 1: {
            size_t partsCount = rng.Uniform(1, 10);
            partsCount = Min(partsCount, size);
            TRope rope;
            size_t createdBytes = 0;
            if (size >= partsCount) {
                for (size_t i = 0; i < partsCount - 1; ++i) {
                    TRope x(PrepareData(1 + rng.Uniform(size / partsCount)));
                    createdBytes += x.size();
                    rope.Insert(rope.End(), std::move(x));
                }
            }
            if (createdBytes < size) {
                rope.Insert(rope.End(), TRope(PrepareData(size - createdBytes)));
            }
            return MakeIntrusive<NPDisk::TEvChunkWrite::TRopeAlignedParts>(std::move(rope), size);
        }
        case 2: {
            testCase = 0;
            return MakeIntrusive<NPDisk::TEvChunkWrite::TAlignedParts>(PrepareData(size));
        }
    }
    UNIT_ASSERT(false);
    return nullptr;
}

Y_UNIT_TEST_SUITE(TPDiskTest) {
    Y_UNIT_TEST(CommitRecordValidation) {
        using namespace NPDisk;
        TTestActorRuntime runtime;
        auto appData = MakeHolder<TAppData>(0, 0, 0, 0, TMap<TString, ui32>(), nullptr, nullptr, nullptr, nullptr);
        runtime.Initialize(TTestActorRuntime::TEgg{appData.Release(), nullptr, {}, {}, {}});
        auto context = std::make_shared<TPDiskCtx>(runtime.GetActorSystem(0), 12345, runtime.AllocateEdgeActor());
        auto config = MakeIntrusive<TPDiskConfig>("", ui64{12345}, ui32{12345},
            TPDiskCategory(DEVICE_TYPE_ROT, 0).GetRaw());
        auto disk = MakeHolder<TPDisk>(context, config, MakeIntrusive<::NMonitoring::TDynamicCounters>());
        disk->ChunkState = TVector<TChunkState>(8);
        const TOwner owner = OwnerBeginUser;
        TLogRecordHeader header(owner, TLogSignature(0, true), 8);
        auto& ownerData = disk->OwnerData[owner];
        ownerData.VDiskId = TVDiskID(0, 1, 0, 0, 0);

        auto makeRecord = [](TString data, const TVector<ui32>& commits = {},
                const TVector<ui32>& deletes = {}, const TVector<ui32>& dirties = {}) {
            TCommitRecordFooter footer(data.size(), 8, commits.size(), deletes.size(), dirties.size(), true);
            auto append = [&](const auto& value) {
                data.append(reinterpret_cast<const char*>(&value), sizeof(value));
            };
            for (ui32 chunk : commits) { append(chunk); }
            for (size_t i = 0; i < commits.size(); ++i) { append(ui64{42}); }
            for (ui32 chunk : deletes) { append(chunk); }
            if (TPDisk::IS_SHRED_ENABLED) {
                for (ui32 chunk : dirties) { append(chunk); }
            }
            append(footer);
            return data;
        };
        auto footerRecord = [](const TCommitRecordFooter& footer) {
            TString data = "abc";
            data.append(reinterpret_cast<const char*>(&footer), sizeof(footer));
            return data;
        };
        TVector<std::pair<TString, TStringBuf>> invalidRecords = {
            {TString(), "footer"},
            {TString(sizeof(TCommitRecordFooter) - 1, '\0'), "footer"},
            {footerRecord({3, 8, Max<ui32>(), 0, 0, true}), "CommitCount"},
            {footerRecord({3, 8, 0, Max<ui32>(), 0, true}), "DeleteCount"},
            {footerRecord({Max<ui64>(), 8, 0, 0, 0, true}), "UserDataSize"},
            {footerRecord({0, 8, 0, 0, 0, true}), "UserDataSize"},
            {makeRecord("abc", {1, 8}, {2}, {3}), "CommitChunks"},
            {makeRecord("abc", {1}, {2, Max<ui32>()}, {3}), "DeleteChunks"},
        };
#ifdef ENABLE_PDISK_SHRED
        invalidRecords.emplace_back(footerRecord({3, 8, 0, Max<ui32>(), Max<ui32>(), true}), "DirtyCount");
        invalidRecords.emplace_back(makeRecord("abc", {1}, {2}, {3, 8}), "DirtyChunks");
#endif
        for (bool isInitial : {false, true}) {
            auto resetOwner = [&] {
                ownerData.CurrentFirstLsnToKeep = 4;
                ownerData.LogRecordsInitiallyRead = 5;
                ownerData.LogRecordsConsequentlyRead = 6;
                ownerData.LastSeenLsn = 7;
                ownerData.StartingPoints.clear();
            };
            for (const auto& [record, field] : invalidRecords) {
                resetOwner();
                TString data = record;
                TMap<ui32, TChunkState> chunks;
                chunks[0].Nonce = 77;
                TEvReadLogResult result(NKikimrProto::OK, {}, {}, true, 0, "", owner);
                UNIT_ASSERT_C(!disk->ProcessReadLogRecord(header, data, owner, 0, &result, &chunks,
                    isInitial, true), field);
                UNIT_ASSERT_STRING_CONTAINS(result.ErrorReason, field);
                UNIT_ASSERT_VALUES_EQUAL(data, record);
                UNIT_ASSERT_VALUES_EQUAL(chunks.size(), 1);
                UNIT_ASSERT_VALUES_EQUAL(chunks.at(0).Nonce, 77);
                UNIT_ASSERT_VALUES_EQUAL(ownerData.CurrentFirstLsnToKeep, 4);
                UNIT_ASSERT_VALUES_EQUAL(ownerData.LogRecordsInitiallyRead, 5);
                UNIT_ASSERT_VALUES_EQUAL(ownerData.LogRecordsConsequentlyRead, 6);
                UNIT_ASSERT_VALUES_EQUAL(ownerData.LastSeenLsn, 7);
                UNIT_ASSERT(ownerData.StartingPoints.empty());
                UNIT_ASSERT(result.Results.empty());
            }
            for (bool hasArrays : {false, true}) {
                resetOwner();
                TString data = hasArrays ? makeRecord("abc", {1}, {2}, {3}) : makeRecord("");
                TMap<ui32, TChunkState> chunks;
                TEvReadLogResult result(NKikimrProto::OK, {}, {}, true, 0, "", owner);
                UNIT_ASSERT_C(disk->ProcessReadLogRecord(header, data, owner, 0, &result, &chunks,
                    isInitial, true), result.ErrorReason);
                UNIT_ASSERT_VALUES_EQUAL(data, hasArrays ? "abc" : "");
                UNIT_ASSERT_VALUES_EQUAL(result.Results.size(), 1);
                UNIT_ASSERT_VALUES_EQUAL(result.Results.front().Data.Slice(), data);
                UNIT_ASSERT_VALUES_EQUAL(ownerData.CurrentFirstLsnToKeep, isInitial ? 8 : 4);
                UNIT_ASSERT_VALUES_EQUAL(ownerData.LogRecordsInitiallyRead, isInitial ? 6 : 5);
                UNIT_ASSERT_VALUES_EQUAL(ownerData.LogRecordsConsequentlyRead, isInitial ? 6 : 7);
                UNIT_ASSERT_VALUES_EQUAL(ownerData.LastSeenLsn, 8);
                UNIT_ASSERT_VALUES_EQUAL(ownerData.StartingPoints.size(), isInitial ? 1 : 0);
                UNIT_ASSERT_VALUES_EQUAL(chunks.size(), isInitial && hasArrays ? 2 + TPDisk::IS_SHRED_ENABLED : 0);
                if (isInitial && hasArrays) {
                    UNIT_ASSERT_VALUES_EQUAL(chunks.at(1).OwnerId, owner);
                    UNIT_ASSERT_VALUES_EQUAL(chunks.at(1).Nonce, 42);
                    UNIT_ASSERT_VALUES_EQUAL(chunks.at(2).OwnerId, OwnerUnallocated);
                    UNIT_ASSERT(chunks.at(2).IsDirty.load());
                    if (TPDisk::IS_SHRED_ENABLED) {
                        UNIT_ASSERT(chunks.at(3).IsDirty.load());
                    }
                }
            }
        }
    }

#ifdef ENABLE_PDISK_SHRED
    Y_UNIT_TEST(InvalidDirtyChunkRejectedBeforeCommit) {
        TActorTestContext testCtx{{}};
        TVDiskMock vdisk(&testCtx);
        vdisk.InitFull();
        vdisk.ReserveChunk();
        const ui32 chunk = *vdisk.Chunks[EChunkState::RESERVED].begin();
        const auto [invalidChunk, committed, uncommitted, isDirty] = testCtx.SafeRunOnPDisk([&](NPDisk::TPDisk* p) {
            return std::make_tuple(ui32(p->ChunkState.size()), p->Mon.CommitedDataChunks->Val(),
                p->Mon.UncommitedDataChunks->Val(), p->ChunkState[chunk].IsDirty.load());
        });
        NPDisk::TCommitRecord commit;
        commit.CommitChunks = {chunk};
        commit.DirtyChunks = {chunk, invalidChunk};
        const auto result = testCtx.TestResponse<NPDisk::TEvLogResult>(NActors::NewEvent<NPDisk::TEvLog>(
            vdisk.PDiskParams->Owner, vdisk.PDiskParams->OwnerRound, 0, commit, TRcBuf(TString("abc")),
            vdisk.GetLsnSeg(), nullptr), NKikimrProto::ERROR);
        UNIT_ASSERT_STRING_CONTAINS(result->ErrorReason, "DirtyChunks");
        testCtx.SafeRunOnPDisk([&](NPDisk::TPDisk* p) {
            UNIT_ASSERT_VALUES_EQUAL(p->ChunkState[chunk].CommitsInProgress, 0);
            UNIT_ASSERT_VALUES_EQUAL(p->ChunkState[chunk].CommitState, NPDisk::TChunkState::DATA_RESERVED);
            UNIT_ASSERT_VALUES_EQUAL(p->ChunkState[chunk].IsDirty.load(), isDirty);
            UNIT_ASSERT_VALUES_EQUAL(p->Mon.CommitedDataChunks->Val(), committed);
            UNIT_ASSERT_VALUES_EQUAL(p->Mon.UncommitedDataChunks->Val(), uncommitted);
        });
        vdisk.CommitReservedChunks();
    }
#endif

    // A reservation that was never committed leaves no persistent trace, so the owner's
    // next incarnation cannot reference it. PDisk releases it at YardInit instead of
    // keeping it DATA_RESERVED -- holding quota that nobody can free -- until the PDisk
    // itself restarts, with the VDisk only able to log it as a leak.
    Y_UNIT_TEST(UncommittedReservationsReleasedOnOwnerReinit) {
        TActorTestContext testCtx{{}}; // Real PDisk with a sector-map device.
        TVDiskMock vdisk(&testCtx);
        vdisk.InitFull();

        auto usedChunks = [&] {
            return testCtx.TestResponse<NPDisk::TEvCheckSpaceResult>(
                NActors::NewEvent<NPDisk::TEvCheckSpace>(vdisk.PDiskParams->Owner, vdisk.PDiskParams->OwnerRound),
                NKikimrProto::OK)->UsedChunks;
        };

        const ui32 before = usedChunks();
        vdisk.ReserveChunk(4);
        const TSet<TChunkIdx> reserved = vdisk.Chunks[EChunkState::RESERVED];
        UNIT_ASSERT_VALUES_EQUAL(reserved.size(), 4);
        UNIT_ASSERT_VALUES_EQUAL(usedChunks(), before + 4);

        const auto reinit = testCtx.TestResponse<NPDisk::TEvYardInitResult>(
            NActors::NewEvent<NPDisk::TEvYardInit>(TVDiskMock::OwnerRound.fetch_add(1), vdisk.VDiskID,
                testCtx.TestCtx.PDiskGuid, testCtx.Sender), NKikimrProto::OK);
        UNIT_ASSERT_VALUES_EQUAL(reinit->OwnedChunks.size(), 0);
        vdisk.PDiskParams = reinit->PDiskParams;
        vdisk.ReadLog();
        // The new incarnation has no memory of the reservations either.
        vdisk.Chunks[EChunkState::RESERVED].clear();

        testCtx.SafeRunOnPDisk([&](NPDisk::TPDisk* p) {
            for (TChunkIdx chunk : reserved) {
                const auto& state = p->ChunkState[chunk];
                UNIT_ASSERT_VALUES_EQUAL(state.CommitState, NPDisk::TChunkState::FREE);
                UNIT_ASSERT_VALUES_EQUAL(state.OwnerId, NPDisk::OwnerUnallocated);
            }
        });
        // The quota comes back too, not only the chunk states.
        UNIT_ASSERT_VALUES_EQUAL(usedChunks(), before);

        testCtx.RestartPDiskSync();
        // InitFull verifies that PDisk reports exactly the committed chunks: none here.
        vdisk.InitFull();
    }

    // Small enough to drain the chunk pool chunk by chunk within a test.
    TActorTestContext::TSettings FewChunksSettings() {
        TActorTestContext::TSettings settings{};
        settings.UseSectorMap = true;
        settings.ChunkSize = NPDisk::SmallDiskMaximumChunkSize;
        settings.DiskSize = (ui64)settings.ChunkSize * 50;
        settings.SmallDisk = true;
        return settings;
    }

    // Reserve chunk by chunk until PDisk refuses, which drains all but a handful of the
    // chunks it is willing to hand out.
    TVector<ui32> ReserveUntilOutOfSpace(TActorTestContext& testCtx, TVDiskMock& vdisk) {
        TVector<ui32> chunks;
        for (;;) {
            const auto res = testCtx.TestResponse<NPDisk::TEvChunkReserveResult>(
                    NActors::NewEvent<NPDisk::TEvChunkReserve>(vdisk.PDiskParams->Owner, vdisk.PDiskParams->OwnerRound, 1),
                    std::nullopt);
            if (res->Status != NKikimrProto::OK) {
                UNIT_ASSERT_VALUES_EQUAL(res->Status, NKikimrProto::OUT_OF_SPACE);
                break;
            }
            UNIT_ASSERT_VALUES_EQUAL(res->ChunkIds.size(), 1);
            chunks.push_back(res->ChunkIds.front());
        }
        UNIT_ASSERT(!chunks.empty());
        return chunks;
    }

    Y_UNIT_TEST(ChunkReserveMockSuccessCookiesRemainOptIn) {
        TActorTestContext testCtx({.UsePDiskMock = true});
        TVDiskMock vdisk(&testCtx);
        vdisk.InitFull();
        constexpr ui64 cookie = 0x1234'5678'9abc'def0ULL;

        for (const bool isDDisk : {false, true}) {
            auto* request = NActors::NewEvent<NPDisk::TEvChunkReserve>(vdisk.PDiskParams->Owner,
                vdisk.PDiskParams->OwnerRound, 1);
            UNIT_ASSERT(!request->IsDDisk);
            request->IsDDisk = isDDisk;
            testCtx.Send(request, cookie);
            auto reply = testCtx.GetRuntime()->GrabEdgeEventRethrow<NPDisk::TEvChunkReserveResult>(
                testCtx.Sender, TDuration::Seconds(10));
            UNIT_ASSERT(reply);
            UNIT_ASSERT_VALUES_EQUAL(reply->Get()->Status, NKikimrProto::OK);
            UNIT_ASSERT_VALUES_EQUAL(reply->Get()->ChunkIds.size(), 1);
            UNIT_ASSERT_VALUES_EQUAL(reply->Cookie, isDDisk ? cookie : 0);
        }
    }

    Y_UNIT_TEST(ChunkReserveMockFailureCookiesRemainOptIn) {
        TActorTestContext testCtx({.UsePDiskMock = true});
        TVDiskMock vdisk(&testCtx);
        vdisk.InitFull();
        constexpr ui64 cookie = 0x1234'5678'9abc'def0ULL;
        const auto space = testCtx.TestResponse<NPDisk::TEvCheckSpaceResult>(
            NActors::NewEvent<NPDisk::TEvCheckSpace>(vdisk.PDiskParams->Owner, vdisk.PDiskParams->OwnerRound),
            NKikimrProto::OK);
        UNIT_ASSERT(space->FreeChunks < Max<ui32>());

        for (const bool isDDisk : {false, true}) {
            for (const bool invalidRound : {false, true}) {
                auto* request = NActors::NewEvent<NPDisk::TEvChunkReserve>(vdisk.PDiskParams->Owner,
                    vdisk.PDiskParams->OwnerRound + (invalidRound ? 1 : 0),
                    invalidRound ? 1 : space->FreeChunks + 1);
                request->IsDDisk = isDDisk;
                testCtx.Send(request, cookie);
                auto reply = testCtx.GetRuntime()->GrabEdgeEventRethrow<NPDisk::TEvChunkReserveResult>(
                    testCtx.Sender, TDuration::Seconds(10));
                UNIT_ASSERT(reply);
                UNIT_ASSERT_VALUES_EQUAL(reply->Get()->Status,
                    invalidRound ? NKikimrProto::INVALID_ROUND : NKikimrProto::OUT_OF_SPACE);
                UNIT_ASSERT_VALUES_EQUAL(reply->Get()->ErrorReason,
                    invalidRound ? "invalid OwnerRound" : "no free chunks");
                UNIT_ASSERT(reply->Get()->ChunkIds.empty());
                UNIT_ASSERT_VALUES_EQUAL(reply->Cookie, isDDisk ? cookie : 0);
            }
        }
    }

    Y_UNIT_TEST(ChunkReserveMockErrorCookiesRemainOptIn) {
        TActorTestContext testCtx({.UsePDiskMock = true});
        TVDiskMock vdisk(&testCtx);
        vdisk.InitFull();
        constexpr ui64 cookie = 0x1234'5678'9abc'def0ULL;
        // The mock does not acknowledge PDiskStop; same-sender ordering puts it
        // into the error state before either reservation is handled.
        testCtx.Send(NActors::NewEvent<NPDisk::TEvYardControl>(NPDisk::TEvYardControl::PDiskStop, nullptr));

        for (const bool isDDisk : {false, true}) {
            auto* request = NActors::NewEvent<NPDisk::TEvChunkReserve>(vdisk.PDiskParams->Owner,
                vdisk.PDiskParams->OwnerRound, 1);
            request->IsDDisk = isDDisk;
            testCtx.Send(request, cookie);
            auto reply = testCtx.GetRuntime()->GrabEdgeEventRethrow<NPDisk::TEvChunkReserveResult>(
                testCtx.Sender, TDuration::Seconds(10));
            UNIT_ASSERT(reply);
            UNIT_ASSERT_VALUES_EQUAL(reply->Get()->Status, NKikimrProto::CORRUPTED);
            UNIT_ASSERT_VALUES_EQUAL(reply->Get()->ErrorReason, "Stopped by control message");
            UNIT_ASSERT(reply->Get()->ChunkIds.empty());
            UNIT_ASSERT_VALUES_EQUAL(reply->Cookie, isDDisk ? cookie : 0);
        }
    }

    Y_UNIT_TEST(ChunkForgetReleasesReservedChunk) {
        TActorTestContext testCtx(FewChunksSettings());
        TVDiskMock vdisk(&testCtx);
        vdisk.InitFull();

        const TVector<ui32> chunks = ReserveUntilOutOfSpace(testCtx, vdisk);

        // A reservation was never committed, so PDisk can drop it without a log record.
        testCtx.TestResponse<NPDisk::TEvChunkForgetResult>(
                NActors::NewEvent<NPDisk::TEvChunkForget>(vdisk.PDiskParams->Owner, vdisk.PDiskParams->OwnerRound,
                    TVector<ui32>{chunks.back()}),
                NKikimrProto::OK);
        // Returning one chunk undoes the allocation that was refused, so one more fits again.
        testCtx.TestResponse<NPDisk::TEvChunkReserveResult>(
                NActors::NewEvent<NPDisk::TEvChunkReserve>(vdisk.PDiskParams->Owner, vdisk.PDiskParams->OwnerRound, 1),
                NKikimrProto::OK);

        // Forgetting a chunk that is no longer held is refused rather than double-freed.
        testCtx.TestResponse<NPDisk::TEvChunkForgetResult>(
                NActors::NewEvent<NPDisk::TEvChunkForget>(vdisk.PDiskParams->Owner, vdisk.PDiskParams->OwnerRound,
                    TVector<ui32>{chunks.front()}),
                NKikimrProto::OK);
        testCtx.TestResponse<NPDisk::TEvChunkForgetResult>(
                NActors::NewEvent<NPDisk::TEvChunkForget>(vdisk.PDiskParams->Owner, vdisk.PDiskParams->OwnerRound,
                    TVector<ui32>{chunks.front()}),
                NKikimrProto::ERROR);

        // Nothing was committed along the way, so PDisk must not report anything as owned.
        testCtx.RestartPDiskSync();
        vdisk.InitFull();
    }

    Y_UNIT_TEST(ChunkForgetDeduplicatesValidChunk) {
        TActorTestContext testCtx(FewChunksSettings());
        TVDiskMock vdisk(&testCtx);
        vdisk.InitFull();
        vdisk.ReserveChunk();
        const TChunkIdx chunk = *vdisk.Chunks[EChunkState::RESERVED].begin();
        const auto owner = vdisk.PDiskParams->Owner;
        const auto round = vdisk.PDiskParams->OwnerRound;

        testCtx.TestResponse<NPDisk::TEvChunkForgetResult>(
            NActors::NewEvent<NPDisk::TEvChunkForget>(owner, round, TVector<NKikimr::TChunkIdx>{chunk, chunk}), NKikimrProto::OK);
        testCtx.TestResponse<NPDisk::TEvChunkForgetResult>(
            NActors::NewEvent<NPDisk::TEvChunkForget>(owner, round, TVector<NKikimr::TChunkIdx>{chunk}), NKikimrProto::ERROR);
    }

    Y_UNIT_TEST(ChunkForgetDeduplicatesInRequestOrder) {
        const NPDisk::TEvChunkForget ev(1, 1, {5, 3, 5, 4, 3});
        NPDisk::TChunkForget request(ev, {}, 0);

        request.DeduplicateChunks();

        const TVector<TChunkIdx> expected{5, 3, 4};
        UNIT_ASSERT_VALUES_EQUAL(request.ForgetChunks, expected);
    }

    Y_UNIT_TEST(ChunkForgetRejectsOutOfRangeChunkWithoutReleasingReservation) {
        TActorTestContext testCtx(FewChunksSettings());
        TVDiskMock vdisk(&testCtx);
        vdisk.InitFull();
        vdisk.ReserveChunk();
        const TChunkIdx chunk = *vdisk.Chunks[EChunkState::RESERVED].begin();
        const auto owner = vdisk.PDiskParams->Owner;
        const auto round = vdisk.PDiskParams->OwnerRound;

        testCtx.TestResponse<NPDisk::TEvChunkForgetResult>(
            NActors::NewEvent<NPDisk::TEvChunkForget>(owner, round, TVector<NKikimr::TChunkIdx>{chunk, Max<TChunkIdx>()}), NKikimrProto::ERROR);
        testCtx.TestResponse<NPDisk::TEvChunkForgetResult>(
            NActors::NewEvent<NPDisk::TEvChunkForget>(owner, round, TVector<NKikimr::TChunkIdx>{chunk}), NKikimrProto::OK);
    }

    Y_UNIT_TEST(ChunkForgetRejectsCommittedChunksAndPreservesCookies) {
        for (const bool mock : {false, true}) {
            for (const bool isDDisk : {false, true}) {
                auto settings = FewChunksSettings();
                settings.UsePDiskMock = mock;
                TActorTestContext testCtx(settings);
                TVDiskMock vdisk(&testCtx);
                vdisk.InitFull();
                vdisk.ReserveChunk();
                const ui32 committed = *vdisk.Chunks[EChunkState::RESERVED].begin();
                vdisk.CommitReservedChunks();
                vdisk.ReserveChunk();
                const ui32 reserved = *vdisk.Chunks[EChunkState::RESERVED].begin();
                auto sendForget = [&](TVector<ui32> chunks, auto status) {
                    auto* ev = NActors::NewEvent<NPDisk::TEvChunkForget>(vdisk.PDiskParams->Owner,
                        vdisk.PDiskParams->OwnerRound, std::move(chunks));
                    UNIT_ASSERT(!ev->IsDDisk);
                    ev->IsDDisk = isDDisk;
                    // Cover cookie propagation through actor admission.
                    testCtx.Send(ev, 98765);
                    auto reply = testCtx.GetRuntime()->GrabEdgeEventRethrow<NPDisk::TEvChunkForgetResult>(
                        testCtx.Sender, TDuration::Seconds(10));
                    UNIT_ASSERT(reply);
                    UNIT_ASSERT_VALUES_EQUAL(reply->Cookie, mock || isDDisk ? 98765 : 0);
                    UNIT_ASSERT_VALUES_EQUAL(reply->Get()->Status, status);
                };
                if (mock && !isDDisk) {
                    // The legacy mock permits forgetting committed chunks.
                    sendForget({reserved, committed}, NKikimrProto::OK);
                } else {
                    // Rejection is atomic and leaves the reservation available for cleanup.
                    sendForget({reserved, committed}, NKikimrProto::ERROR);
                    sendForget({reserved}, NKikimrProto::OK);
                }
            }
        }
    }

    Y_UNIT_TEST(ChunkForgetErrorCookiesRemainOptIn) {
        for (const bool mock : {false, true}) {
            auto settings = FewChunksSettings();
            settings.UsePDiskMock = mock;
            TActorTestContext testCtx(settings);
            TVDiskMock vdisk(&testCtx);
            vdisk.InitFull();
            // Both actors enter their existing error state on PDiskStop. The mock
            // does not acknowledge this control request; same-sender ordering suffices.
            testCtx.Send(NActors::NewEvent<NPDisk::TEvYardControl>(NPDisk::TEvYardControl::PDiskStop, nullptr));
            for (const bool isDDisk : {false, true}) {
                auto* ev = NActors::NewEvent<NPDisk::TEvChunkForget>(vdisk.PDiskParams->Owner,
                    vdisk.PDiskParams->OwnerRound, TVector<ui32>{123});
                ev->IsDDisk = isDDisk;
                testCtx.Send(ev, 54321);
                auto reply = testCtx.GetRuntime()->GrabEdgeEventRethrow<NPDisk::TEvChunkForgetResult>(
                    testCtx.Sender, TDuration::Seconds(10));
                UNIT_ASSERT(reply);
                UNIT_ASSERT_VALUES_EQUAL(reply->Get()->Status, NKikimrProto::CORRUPTED);
                UNIT_ASSERT_VALUES_EQUAL(reply->Cookie, isDDisk ? 54321 : 0);
            }
        }
    }

    Y_UNIT_TEST(ChunkForgetReadOnlyCookiesRemainOptIn) {
        TActorTestContext testCtx(FewChunksSettings());
        TVDiskMock vdisk(&testCtx);
        vdisk.InitFull();
        testCtx.SafeRunOnPDisk([](auto* p) { p->Cfg->ReadOnly = true; });
        for (const bool isDDisk : {false, true}) {
            auto* ev = NActors::NewEvent<NPDisk::TEvChunkForget>(vdisk.PDiskParams->Owner,
                vdisk.PDiskParams->OwnerRound, TVector<ui32>{123});
            ev->IsDDisk = isDDisk;
            testCtx.Send(ev, 54321);
            auto reply = testCtx.GetRuntime()->GrabEdgeEventRethrow<NPDisk::TEvChunkForgetResult>(
                testCtx.Sender, TDuration::Seconds(10));
            UNIT_ASSERT(reply);
            UNIT_ASSERT_VALUES_EQUAL(reply->Get()->Status, NKikimrProto::CORRUPTED);
            UNIT_ASSERT_VALUES_EQUAL(reply->Cookie, isDDisk ? 54321 : 0);
        }
    }

    Y_UNIT_TEST(ChunkForgetRevalidatesOwnerRoundAtExecution) {
        for (const bool isDDisk : {false, true}) {
            TActorTestContext testCtx(FewChunksSettings());
            TVDiskMock vdisk(&testCtx);
            vdisk.InitFull();
            // The specimen has to outlive the re-init below, or there is nothing left for the
            // stale forget to act on. An uncommitted reservation does not -- YardInit releases
            // it -- so decommit a committed chunk instead: a decommitted chunk has a persistent
            // trace, survives re-init, and is still something TEvChunkForget accepts.
            vdisk.ReserveChunk();
            vdisk.CommitReservedChunks();
            const ui32 chunk = *vdisk.Chunks[EChunkState::COMMITTED].begin();
            vdisk.DecommitCommitedChunks();
            // DATA_DECOMMITTED is set by OnLogCommitDone(), which need not have run by the time
            // TEvLogResult arrives. The forget below behaves differently in the transitional
            // DATA_COMMITTED_DECOMMIT_IN_PROGRESS state, so wait for the final one.
            const auto deadline = TMonotonic::Now() + TDuration::Seconds(10);
            while (!testCtx.SafeRunOnPDisk([&](NPDisk::TPDisk* p) {
                return p->ChunkState[chunk].CommitState == NPDisk::TChunkState::DATA_DECOMMITTED;
            })) {
                UNIT_ASSERT_C(TMonotonic::Now() < deadline, "chunk never reached DATA_DECOMMITTED");
                Sleep(TDuration::MilliSeconds(1));
            }
            auto* pdisk = testCtx.GetPDisk();
            NPDisk::TEvChunkForget ev(vdisk.PDiskParams->Owner,
                vdisk.PDiskParams->OwnerRound, TVector<ui32>{chunk});
            ev.IsDDisk = isDDisk;
            auto* request = pdisk->ReqCreator.CreateFromEv<NPDisk::TChunkForget>(ev, testCtx.Sender, 12345);
            UNIT_ASSERT(testCtx.SafeRunOnPDisk([&](auto* p) { return p->PreprocessRequest(request); }));
            const auto reinit = testCtx.TestResponse<NPDisk::TEvYardInitResult>(
                NActors::NewEvent<NPDisk::TEvYardInit>(TVDiskMock::OwnerRound.fetch_add(1), vdisk.VDiskID,
                    testCtx.TestCtx.PDiskGuid, testCtx.Sender), NKikimrProto::OK);
            vdisk.PDiskParams = reinit->PDiskParams;
            vdisk.ReadLog();
            testCtx.SafeRunOnPDisk([&](auto* p) { p->ChunkForget(*request); });
            delete request;
            auto reply = testCtx.GetRuntime()->GrabEdgeEventRethrow<NPDisk::TEvChunkForgetResult>(
                testCtx.Sender, TDuration::Seconds(10));
            UNIT_ASSERT(reply);
            UNIT_ASSERT_VALUES_EQUAL(reply->Cookie, isDDisk ? 12345 : 0);
            UNIT_ASSERT_VALUES_EQUAL(reply->Get()->Status, NKikimrProto::INVALID_ROUND);
            testCtx.SafeRunOnPDisk([&](auto* p) {
                UNIT_ASSERT_VALUES_EQUAL(p->ChunkState[chunk].CommitState, NPDisk::TChunkState::DATA_DECOMMITTED);
            });
        }
    }

    // What makes the check above matter: YardInit hands a restarted owner's reservations back to
    // the free pool, and its new incarnation may reserve the same chunks again. A forget the old
    // incarnation sends late must not take them away from it.
    Y_UNIT_TEST(ChunkForgetFromPreviousOwnerRoundLeavesReservationsAlone) {
        TActorTestContext testCtx(FewChunksSettings());
        TVDiskMock vdisk(&testCtx);
        vdisk.InitFull();
        const auto owner = vdisk.PDiskParams->Owner;
        const auto staleRound = vdisk.PDiskParams->OwnerRound;

        vdisk.InitFull();
        UNIT_ASSERT_VALUES_EQUAL(vdisk.PDiskParams->Owner, owner);
        vdisk.ReserveChunk();
        const TChunkIdx chunk = *vdisk.Chunks[EChunkState::RESERVED].begin();

        testCtx.TestResponse<NPDisk::TEvChunkForgetResult>(
            NActors::NewEvent<NPDisk::TEvChunkForget>(owner, staleRound, TVector<ui32>{chunk}), NKikimrProto::INVALID_ROUND);
        testCtx.SafeRunOnPDisk([&](NPDisk::TPDisk* p) {
            const auto& state = p->ChunkState[chunk];
            UNIT_ASSERT_VALUES_EQUAL(state.CommitState, NPDisk::TChunkState::DATA_RESERVED);
            UNIT_ASSERT_VALUES_EQUAL(state.OwnerId, owner);
        });
        // The current incarnation still forgets its own reservations as usual.
        testCtx.TestResponse<NPDisk::TEvChunkForgetResult>(
            NActors::NewEvent<NPDisk::TEvChunkForget>(owner, vdisk.PDiskParams->OwnerRound, TVector<ui32>{chunk}), NKikimrProto::OK);
    }

    Y_UNIT_TEST(ChunkForgetAndReserveReceiveOneTerminalReplyOnStop) {
        TActorTestContext testCtx(FewChunksSettings());
        TVDiskMock vdisk(&testCtx);
        vdisk.InitFull();
        auto* pdisk = testCtx.GetPDisk();
        pdisk->PDiskThread.StopSync();
        enum class EClient { DDisk, VDisk, FullSyncSpool };
        for (const auto client : {EClient::DDisk, EClient::VDisk, EClient::FullSyncSpool}) {
            for (ui64 queue = 1; queue <= 5; ++queue) {
                const ui64 cookie = queue + 10 * static_cast<ui64>(client);
                if (queue <= 2) {
                    NPDisk::TEvChunkReserve ev(vdisk.PDiskParams->Owner, vdisk.PDiskParams->OwnerRound, 1);
                    UNIT_ASSERT(!ev.IsDDisk);
                    UNIT_ASSERT(!ev.ReplyOnStop);
                    ev.IsDDisk = client == EClient::DDisk;
                    ev.ReplyOnStop = client == EClient::FullSyncSpool;
                    auto* request = pdisk->ReqCreator.CreateFromEv<NPDisk::TChunkReserve>(ev, testCtx.Sender, cookie);
                    if (queue == 1) {
                        pdisk->InputRequest(request);
                    } else {
                        pdisk->FastOperationsQueue.emplace_back(request);
                    }
                } else {
                    NPDisk::TEvChunkForget ev(vdisk.PDiskParams->Owner,
                        vdisk.PDiskParams->OwnerRound, TVector<ui32>{123});
                    UNIT_ASSERT(!ev.ReplyOnStop);
                    ev.IsDDisk = client == EClient::DDisk;
                    ev.ReplyOnStop = client == EClient::FullSyncSpool;
                    auto* request = pdisk->ReqCreator.CreateFromEv<NPDisk::TChunkForget>(ev, testCtx.Sender, cookie);
                    if (queue == 3) {
                        pdisk->InputRequest(request);
                    } else if (queue == 4) {
                        pdisk->FastOperationsQueue.emplace_back(request);
                    } else {
                        pdisk->JointChunkForgets.emplace_back(request);
                    }
                }
            }
        }
        pdisk->Stop();
        pdisk->Stop();
        testCtx.GetRuntime()->Send(IEventHandle::New(testCtx.Sender, testCtx.Sender, NActors::NewEvent<TEvents::TEvWakeup>()));
        std::set<ui64> replies;
        for (;;) {
            TAutoPtr<IEventHandle> handle;
            auto [reserve, forget, barrier] = testCtx.GetRuntime()->GrabEdgeEventsRethrow<
                NPDisk::TEvChunkReserveResult, NPDisk::TEvChunkForgetResult, TEvents::TEvWakeup>(
                    handle, TDuration::Seconds(10));
            UNIT_ASSERT(handle);
            if (barrier) {
                break;
            }
            UNIT_ASSERT_C(replies.insert(handle->Cookie).second, "duplicate terminal reply");
            UNIT_ASSERT_VALUES_EQUAL(reserve ? reserve->Status : forget->Status, NKikimrProto::CORRUPTED);
        }
        UNIT_ASSERT(replies == std::set<ui64>({1, 2, 3, 4, 5, 21, 22, 23, 24, 25}));
    }

    Y_UNIT_TEST(ChunkForgetTransitionalRejectionsPreserveStateAndSeverity) {
        class TForgetLogBackend : public TStreamLogBackend {
        public:
            TForgetLogBackend(IOutputStream* stream, TManualEvent* logged)
                : TStreamLogBackend(stream)
                , Logged(logged)
            {}

            void WriteData(const TLogRecord& record) override {
                TStreamLogBackend::WriteData(record);
                if (TStringBuf(record.Data, record.Len).Contains("BPD91")) {
                    Logged->Signal();
                }
            }

        private:
            TManualEvent* const Logged;
        };

        using TState = NPDisk::TChunkState;
        for (const bool isDDisk : {false, true}) {
            for (const auto state : {TState::DATA_ON_QUARANTINE,
                    TState::DATA_RESERVED_DELETE_IN_PROGRESS, TState::DATA_COMMITTED_DELETE_IN_PROGRESS,
                    TState::DATA_RESERVED_DELETE_ON_QUARANTINE, TState::DATA_COMMITTED_DELETE_ON_QUARANTINE,
                    TState::DATA_COMMITTED}) {
                TStringStream log;
                TManualEvent logged;
                {
                    auto settings = FewChunksSettings();
                    settings.LogBackend = new TForgetLogBackend(&log, &logged);
                    TActorTestContext testCtx(settings);
                    TVDiskMock vdisk(&testCtx);
                    vdisk.InitFull();
                    vdisk.ReserveChunk();
                    const ui32 chunk = *vdisk.Chunks[EChunkState::RESERVED].begin();
                    auto* pdisk = testCtx.GetPDisk();
                    NPDisk::TEvChunkForget ev(vdisk.PDiskParams->Owner,
                        vdisk.PDiskParams->OwnerRound, TVector<ui32>{chunk});
                    ev.IsDDisk = isDDisk;
                    auto* request = pdisk->ReqCreator.CreateFromEv<NPDisk::TChunkForget>(ev, testCtx.Sender);
                    testCtx.SafeRunOnPDisk([&](auto* p) {
                        // Exercise execution atomically so background reclamation cannot race this fixture.
                        p->ChunkState[chunk].CommitState = state;
                        p->ChunkForget(*request);
                        UNIT_ASSERT_VALUES_EQUAL(p->ChunkState[chunk].CommitState, state);
                        UNIT_ASSERT_VALUES_EQUAL(p->ChunkState[chunk].OwnerId, vdisk.PDiskParams->Owner);
                        p->ChunkState[chunk].CommitState = TState::DATA_RESERVED;
                    });
                    delete request;
                    auto reply = testCtx.GetRuntime()->GrabEdgeEventRethrow<NPDisk::TEvChunkForgetResult>(
                        testCtx.Sender, TDuration::Seconds(10));
                    UNIT_ASSERT(reply);
                    UNIT_ASSERT_VALUES_EQUAL(reply->Get()->Status, NKikimrProto::ERROR);
                    UNIT_ASSERT_C(reply->Get()->ErrorReason.Contains("BPD91"), reply->Get()->ErrorReason);
                    // The reply and the log use different actors. Keep the runtime alive
                    // until the logger writes BPD91; shutdown does not drain its mailbox.
                    UNIT_ASSERT_C(logged.WaitT(TDuration::Seconds(10)), "BPD91 was not written by the logger");
                }
                const TString text = log.Str();
                const size_t marker = text.find("BPD91");
                UNIT_ASSERT_C(marker != TString::npos, text);
                const size_t lineStart = text.rfind(":BS_PDISK ", marker);
                UNIT_ASSERT_C(lineStart != TString::npos, text);
                const auto line = text.substr(lineStart, marker - lineStart);
                UNIT_ASSERT_C(line.Contains(isDDisk && state != TState::DATA_COMMITTED ? "WARN" : "ERROR"), line);
            }
        }
    }

    void TestRawChunkBounds(bool write) {
        auto settings = FewChunksSettings();
        settings.PlainDataChunks = true;
        TActorTestContext testCtx(settings);
        TVDiskMock vdisk(&testCtx);
        vdisk.InitFull();
        auto chunks = ReserveUntilOutOfSpace(testCtx, vdisk);
        std::sort(chunks.begin(), chunks.end());
        auto adjacent = std::adjacent_find(chunks.begin(), chunks.end(), [](ui32 a, ui32 b) { return b == a + 1; });
        UNIT_ASSERT_C(adjacent != chunks.end(), "no adjacent reserved chunks");
        const ui32 chunk = *adjacent;
        const auto owner = vdisk.PDiskParams->Owner;
        const auto round = vdisk.PDiskParams->OwnerRound;
        const auto [chunkSize, sectorSize] = testCtx.SafeRunOnPDisk([](NPDisk::TPDisk* p) {
            return std::pair{p->Format.ChunkSize, p->Format.SectorSize};
        });
        const TString seedTail(sectorSize, 's');
        const TString validTail(sectorSize, 'v');
        const TString neighbor(2 * sectorSize, 'n');
        testCtx.TestResponse<NPDisk::TEvChunkWriteRawResult>(
            NActors::NewEvent<NPDisk::TEvChunkWriteRaw>(owner, round, chunk, chunkSize - sectorSize, TRope(seedTail)), NKikimrProto::OK);
        testCtx.TestResponse<NPDisk::TEvChunkWriteRawResult>(
            NActors::NewEvent<NPDisk::TEvChunkWriteRaw>(owner, round, chunk + 1, 0, TRope(neighbor)), NKikimrProto::OK);

        ui64 cookie = 0x1234'5678'9abc'def0ULL;
        auto request = [&](ui32 offset, ui32 size, NKikimrProto::EReplyStatus status) {
            ++cookie;
            if (write) {
                testCtx.Send(NActors::NewEvent<NPDisk::TEvChunkWriteRaw>(owner, round, chunk, offset,
                    TRope(TString(size, status == NKikimrProto::OK ? 'v' : 'r'))), cookie);
                auto reply = testCtx.GetRuntime()->GrabEdgeEventRethrow<NPDisk::TEvChunkWriteRawResult>(
                    testCtx.Sender, TDuration::Seconds(10));
                UNIT_ASSERT(reply);
                UNIT_ASSERT_VALUES_EQUAL_C(reply->Get()->Status, status, reply->Get()->ToString());
                UNIT_ASSERT_VALUES_EQUAL(reply->Cookie, cookie);
                if (status != NKikimrProto::OK) {
                    UNIT_ASSERT(!reply->Get()->ErrorReason.empty());
                }
            } else {
                testCtx.Send(NActors::NewEvent<NPDisk::TEvChunkReadRaw>(owner, round, chunk, offset, size), cookie);
                auto reply = testCtx.GetRuntime()->GrabEdgeEventRethrow<NPDisk::TEvChunkReadRawResult>(
                    testCtx.Sender, TDuration::Seconds(10));
                UNIT_ASSERT(reply);
                UNIT_ASSERT_VALUES_EQUAL_C(reply->Get()->Status, status, reply->Get()->ToString());
                UNIT_ASSERT_VALUES_EQUAL(reply->Cookie, cookie);
                if (status == NKikimrProto::OK) {
                    UNIT_ASSERT_VALUES_EQUAL(reply->Get()->Data.ConvertToString(), seedTail);
                } else {
                    UNIT_ASSERT(!reply->Get()->ErrorReason.empty());
                    UNIT_ASSERT(reply->Get()->Data.empty());
                }
            }
        };

        request(chunkSize - sectorSize, sectorSize, NKikimrProto::OK);
        if (write) {
            const auto read = testCtx.TestResponse<NPDisk::TEvChunkReadRawResult>(
                NActors::NewEvent<NPDisk::TEvChunkReadRaw>(owner, round, chunk, chunkSize - sectorSize, sectorSize), NKikimrProto::OK);
            UNIT_ASSERT_VALUES_EQUAL(read->Data.ConvertToString(), validTail);
        }
        // On a broken PDisk this first invalid write only reaches another reserved data chunk.
        request(chunkSize - sectorSize, 2 * sectorSize, NKikimrProto::ERROR);
        request(chunkSize, sectorSize, NKikimrProto::ERROR);
        request(chunkSize + sectorSize, sectorSize, NKikimrProto::ERROR);
        const ui32 largeOffset = Max<ui32>() - Max<ui32>() % sectorSize;
        UNIT_ASSERT(ui64(largeOffset) + 2 * sectorSize > Max<ui32>());
        request(largeOffset, 2 * sectorSize, NKikimrProto::ERROR);
        if (!write) {
            request(2 * sectorSize, largeOffset, NKikimrProto::ERROR);
        }

        const auto tailRead = testCtx.TestResponse<NPDisk::TEvChunkReadRawResult>(
            NActors::NewEvent<NPDisk::TEvChunkReadRaw>(owner, round, chunk, chunkSize - sectorSize, sectorSize), NKikimrProto::OK);
        UNIT_ASSERT_VALUES_EQUAL(tailRead->Data.ConvertToString(), write ? validTail : seedTail);
        const auto neighborRead = testCtx.TestResponse<NPDisk::TEvChunkReadRawResult>(
            NActors::NewEvent<NPDisk::TEvChunkReadRaw>(owner, round, chunk + 1, 0, 2 * sectorSize), NKikimrProto::OK);
        UNIT_ASSERT_VALUES_EQUAL(neighborRead->Data.ConvertToString(), neighbor);
    }

    Y_UNIT_TEST(RawChunkReadChecksBounds) {
        TestRawChunkBounds(false);
    }

    Y_UNIT_TEST(RawChunkWriteChecksBounds) {
        TestRawChunkBounds(true);
    }

    void TestChunkForgetWaitsForRawIo(bool write, bool failRead = false) {
        auto settings = FewChunksSettings();
        settings.PlainDataChunks = true;
        TActorTestContext testCtx(settings);
        TVDiskMock vdisk(&testCtx);
        vdisk.InitFull();
        const auto chunks = ReserveUntilOutOfSpace(testCtx, vdisk);
        UNIT_ASSERT_GT(chunks.size(), 1);
        const ui32 chunk = chunks.back();
        const auto owner = vdisk.PDiskParams->Owner;
        const auto ownerRound = vdisk.PDiskParams->OwnerRound;
        auto* pdisk = testCtx.GetPDisk();

        struct TReadGate {
            TManualEvent Entered;
            TManualEvent Resume;
        };
        auto gate = std::make_shared<TReadGate>();
        Y_SCOPE_EXIT(&) {
            gate->Resume.Signal();
            testCtx.TestCtx.SectorMap->SetReadCallback({});
        };
        // The sector-map device has one I/O worker. Holding a read also keeps
        // subsequent raw writes queued before they can touch the device.
        testCtx.TestCtx.SectorMap->SetReadCallback([gate] {
            gate->Entered.Signal();
            gate->Resume.WaitI();
        });
        testCtx.Send(NActors::NewEvent<NPDisk::TEvChunkReadRaw>(owner, ownerRound,
            write ? chunks.front() : chunk, 0, 4096));
        UNIT_ASSERT_C(gate->Entered.WaitT(TDuration::Seconds(10)), "raw read did not reach the device");
        if (write) {
            for (ui32 offset : {0, 4096}) {
                testCtx.Send(NActors::NewEvent<NPDisk::TEvChunkWriteRaw>(owner, ownerRound, chunk, offset,
                    TRope(PrepareData(4096))));
            }
        }

        testCtx.TestResponse<NPDisk::TEvChunkForgetResult>(
            NActors::NewEvent<NPDisk::TEvChunkForget>(owner, ownerRound, TVector<ui32>{chunk}), NKikimrProto::OK);
        testCtx.SafeRunOnPDisk([&](NPDisk::TPDisk* p) {
            const auto& state = p->ChunkState[chunk];
            UNIT_ASSERT_VALUES_EQUAL(state.OwnerId, owner);
            UNIT_ASSERT_VALUES_EQUAL(state.CommitState, NPDisk::TChunkState::DATA_ON_QUARANTINE);
            UNIT_ASSERT_VALUES_EQUAL(state.OperationsInProgress.load(), write ? 2 : 1);
            UNIT_ASSERT_VALUES_EQUAL(p->OwnerData[owner].InFlight->ChunkReads.load(), 1);
            UNIT_ASSERT_VALUES_EQUAL(p->OwnerData[owner].InFlight->ChunkWrites.load(), write ? 2 : 0);
        });
        testCtx.TestResponse<NPDisk::TEvChunkReserveResult>(
            NActors::NewEvent<NPDisk::TEvChunkReserve>(owner, ownerRound, 1), NKikimrProto::OUT_OF_SPACE);

        if (failRead) {
            testCtx.TestCtx.SectorMap->ReadIoErrorEveryNthRequests = 1;
        }
        gate->Resume.Signal();
        testCtx.TestResponse<NPDisk::TEvChunkReadRawResult>(nullptr,
            failRead ? NKikimrProto::ERROR : NKikimrProto::OK);
        if (write) {
            for (ui32 i = 0; i < 2; ++i) {
                testCtx.TestResponse<NPDisk::TEvChunkWriteRawResult>(nullptr, NKikimrProto::OK);
            }
        }

        // Replies precede completion destruction, and quarantine is cleared by
        // the PDisk worker. Wait for both before checking that allocation works.
        const auto deadline = TMonotonic::Now() + TDuration::Seconds(10);
        while (!testCtx.SafeRunOnPDisk([&](NPDisk::TPDisk* p) {
            return p->ChunkState[chunk].CommitState == NPDisk::TChunkState::FREE
                && !p->OwnerData[owner].InFlight->ChunkReads.load()
                && !p->OwnerData[owner].InFlight->ChunkWrites.load();
        })) {
            UNIT_ASSERT_C(TMonotonic::Now() < deadline, "raw I/O did not release the quarantined chunk");
            Sleep(TDuration::MilliSeconds(1));
        }
        UNIT_ASSERT_VALUES_EQUAL(pdisk->ChunkState[chunk].OperationsInProgress.load(), 0);
        testCtx.TestResponse<NPDisk::TEvChunkReserveResult>(
            NActors::NewEvent<NPDisk::TEvChunkReserve>(owner, ownerRound, 1), NKikimrProto::OK);
    }

    Y_UNIT_TEST(ChunkForgetWaitsForRawReads) {
        TestChunkForgetWaitsForRawIo(false);
    }

    Y_UNIT_TEST(ChunkForgetWaitsForRawWrites) {
        TestChunkForgetWaitsForRawIo(true);
    }

    // A restarted owner's reservations are released only once the previous incarnation's I/O is
    // over: YardInit waits for it, so nothing is handed out while a write may still land in it.
    Y_UNIT_TEST(OwnerReinitReleasesReservationsAfterIoDrains) {
        auto settings = FewChunksSettings();
        settings.PlainDataChunks = true;
        TActorTestContext testCtx(settings);
        TVDiskMock vdisk(&testCtx);
        vdisk.InitFull();
        vdisk.ReserveChunk(2);
        const TSet<TChunkIdx> reserved = vdisk.Chunks[EChunkState::RESERVED];
        const TChunkIdx chunk = *reserved.begin();
        const auto owner = vdisk.PDiskParams->Owner;

        struct TReadGate {
            TManualEvent Entered;
            TManualEvent Resume;
        };
        auto gate = std::make_shared<TReadGate>();
        Y_SCOPE_EXIT(&) {
            gate->Resume.Signal();
            testCtx.TestCtx.SectorMap->SetReadCallback({});
        };
        testCtx.TestCtx.SectorMap->SetReadCallback([gate] {
            gate->Entered.Signal();
            gate->Resume.WaitI();
        });
        testCtx.Send(NActors::NewEvent<NPDisk::TEvChunkReadRaw>(owner, vdisk.PDiskParams->OwnerRound, chunk, 0, 4096));
        UNIT_ASSERT_C(gate->Entered.WaitT(TDuration::Seconds(10)), "raw read did not reach the device");

        const ui64 newRound = TVDiskMock::OwnerRound.fetch_add(1);
        testCtx.Send(NActors::NewEvent<NPDisk::TEvYardInit>(newRound, vdisk.VDiskID, testCtx.TestCtx.PDiskGuid, testCtx.Sender));
        const auto deadline = TMonotonic::Now() + TDuration::Seconds(10);
        while (!testCtx.SafeRunOnPDisk([&](NPDisk::TPDisk* p) { return p->OwnerData[owner].OwnerRound == newRound; })) {
            UNIT_ASSERT_C(TMonotonic::Now() < deadline, "YardInit did not start");
            Sleep(TDuration::MilliSeconds(1));
        }
        // The new round is in effect, but the read of the previous one still holds the chunk.
        testCtx.SafeRunOnPDisk([&](NPDisk::TPDisk* p) {
            const auto& state = p->ChunkState[chunk];
            UNIT_ASSERT_VALUES_EQUAL(state.CommitState, NPDisk::TChunkState::DATA_RESERVED);
            UNIT_ASSERT_VALUES_EQUAL(state.OwnerId, owner);
            UNIT_ASSERT_VALUES_EQUAL(state.OperationsInProgress.load(), 1);
        });

        gate->Resume.Signal();
        testCtx.TestResponse<NPDisk::TEvChunkReadRawResult>(nullptr);
        const auto reinit = testCtx.Recv<NPDisk::TEvYardInitResult>();
        UNIT_ASSERT_VALUES_EQUAL(reinit->Status, NKikimrProto::OK);
        UNIT_ASSERT_VALUES_EQUAL(reinit->OwnedChunks.size(), 0);
        testCtx.SafeRunOnPDisk([&](NPDisk::TPDisk* p) {
            for (TChunkIdx idx : reserved) {
                const auto& state = p->ChunkState[idx];
                UNIT_ASSERT_VALUES_EQUAL(state.CommitState, NPDisk::TChunkState::FREE);
                UNIT_ASSERT_VALUES_EQUAL(state.OwnerId, NPDisk::OwnerUnallocated);
            }
        });
    }

    // Should a reservation still be busy when its owner restarts all the same, it goes to
    // quarantine, is not reported as owned, and is released once the I/O is over.
    Y_UNIT_TEST(BusyUncommittedReservationQuarantinedOnOwnerReinit) {
        TActorTestContext testCtx(FewChunksSettings());
        TVDiskMock vdisk(&testCtx);
        vdisk.InitFull();
        vdisk.ReserveChunk(1);
        const TChunkIdx chunk = *vdisk.Chunks[EChunkState::RESERVED].begin();
        const auto owner = vdisk.PDiskParams->Owner;

        // YardInit waits for the owner's requests to drain, so this can not be staged with real I/O.
        testCtx.SafeRunOnPDisk([&](NPDisk::TPDisk* p) {
            auto& state = p->ChunkState[chunk];
            state.IsDirty = true; // keeps the release from writing a sys log record from this thread
            ++state.OperationsInProgress;
            UNIT_ASSERT_VALUES_EQUAL(p->ReleaseUncommittedChunks(owner), 1);
            UNIT_ASSERT_VALUES_EQUAL(state.CommitState, NPDisk::TChunkState::DATA_ON_QUARANTINE);
            UNIT_ASSERT_VALUES_EQUAL(state.OwnerId, owner);
        });

        const auto reinit = testCtx.TestResponse<NPDisk::TEvYardInitResult>(
            NActors::NewEvent<NPDisk::TEvYardInit>(TVDiskMock::OwnerRound.fetch_add(1), vdisk.VDiskID,
                testCtx.TestCtx.PDiskGuid, testCtx.Sender), NKikimrProto::OK);
        UNIT_ASSERT_VALUES_EQUAL(reinit->OwnedChunks.size(), 0);

        testCtx.SafeRunOnPDisk([&](NPDisk::TPDisk* p) {
            --p->ChunkState[chunk].OperationsInProgress;
        });
        const auto deadline = TMonotonic::Now() + TDuration::Seconds(10);
        while (!testCtx.SafeRunOnPDisk([&](NPDisk::TPDisk* p) {
            return p->ChunkState[chunk].CommitState == NPDisk::TChunkState::FREE
                && p->ChunkState[chunk].OwnerId == NPDisk::OwnerUnallocated;
        })) {
            UNIT_ASSERT_C(TMonotonic::Now() < deadline, "quarantine did not release the chunk");
            Sleep(TDuration::MilliSeconds(1));
        }
    }

    // Counterpart to UncommittedReservationsReleasedOnOwnerReinit: releasing uncommitted
    // reservations at YardInit must leave a committed chunk exactly where it was.
    Y_UNIT_TEST(CommittedChunksSurviveOwnerRestart) {
        TActorTestContext testCtx({});
        TVDiskMock vdisk(&testCtx);
        vdisk.InitFull();

        vdisk.ReserveChunk(2);
        vdisk.CommitReservedChunks();
        const TSet<TChunkIdx> committed = vdisk.Chunks[EChunkState::COMMITTED];
        UNIT_ASSERT_VALUES_EQUAL(committed.size(), 2);

        vdisk.InitFull();

        testCtx.SafeRunOnPDisk([&](NPDisk::TPDisk* p) {
            for (TChunkIdx chunk : committed) {
                const auto& state = p->ChunkState[chunk];
                UNIT_ASSERT_VALUES_EQUAL(state.CommitState, NPDisk::TChunkState::DATA_COMMITTED);
                UNIT_ASSERT_VALUES_EQUAL(state.OwnerId, vdisk.PDiskParams->Owner);
            }
        });
    }

    Y_UNIT_TEST(ChunkForgetWaitsForFailedRawRead) {
        TestChunkForgetWaitsForRawIo(false, true);
    }

    Y_UNIT_TEST(ForgottenReservedChunkIsReusedAsEmpty) {
        TActorTestContext testCtx(FewChunksSettings());
        TVDiskMock vdisk(&testCtx);
        vdisk.InitFull();

        const TVector<ui32> chunks = ReserveUntilOutOfSpace(testCtx, vdisk);
        const TString writeData = PrepareData(4096);
        for (const ui32 chunk : chunks) {
            testCtx.TestResponse<NPDisk::TEvChunkWriteResult>(
                    NActors::NewEvent<NPDisk::TEvChunkWrite>(vdisk.PDiskParams->Owner, vdisk.PDiskParams->OwnerRound,
                        chunk, 0, new NPDisk::TEvChunkWrite::TAlignedParts(TString(writeData)), nullptr, false, 0),
                    NKikimrProto::OK);
        }
        {
            const auto readRes = testCtx.TestResponse<NPDisk::TEvChunkReadResult>(
                    NActors::NewEvent<NPDisk::TEvChunkRead>(vdisk.PDiskParams->Owner, vdisk.PDiskParams->OwnerRound,
                        chunks.front(), 0, writeData.size(), 0, nullptr),
                    NKikimrProto::OK);
            UNIT_ASSERT_VALUES_EQUAL(readRes->Data.ToString(), writeData);
        }

        testCtx.TestResponse<NPDisk::TEvChunkForgetResult>(
                NActors::NewEvent<NPDisk::TEvChunkForget>(vdisk.PDiskParams->Owner, vdisk.PDiskParams->OwnerRound,
                    TVector<ui32>(chunks)),
                NKikimrProto::OK);

        // Draining the pool again hands most of the very same chunks back.
        const TVector<ui32> reused = ReserveUntilOutOfSpace(testCtx, vdisk);
        const TSet<ui32> before(chunks.begin(), chunks.end());
        size_t recycled = 0;
        for (const ui32 chunk : reused) {
            recycled += before.count(chunk);
        }
        UNIT_ASSERT_C(recycled, "no forgotten chunk was handed out again");

        // Each of them got a fresh nonce range, so nothing the previous reservation wrote
        // still validates: the data must read back as a gap rather than as its old contents.
        for (const ui32 chunk : reused) {
            const auto readRes = testCtx.TestResponse<NPDisk::TEvChunkReadResult>(
                    NActors::NewEvent<NPDisk::TEvChunkRead>(vdisk.PDiskParams->Owner, vdisk.PDiskParams->OwnerRound,
                        chunk, 0, writeData.size(), 0, nullptr),
                    std::nullopt);
            if (readRes->Status == NKikimrProto::OK) {
                UNIT_ASSERT_C(!readRes->Data.IsReadable(0, writeData.size()),
                    "recycled chunkIdx# " << chunk << " still serves the data of its previous owner");
            }
        }
    }

    // Sectors an owner seals itself (TEvChunkWrite::PreformattedSectors) must be exactly what PDisk writes: byte for
    // byte, read back the ordinary way by PDisk, and opened by the owner after a RawSectors read. The write and the
    // reads are long enough to go to the device in several pieces.
    void TestPreformattedSectors(bool encrypt) {
        TActorTestContext testCtx({.EnableSectorEncryption = encrypt});
        TVDiskMock vdisk(&testCtx);
        vdisk.InitFull();
        UNIT_ASSERT(vdisk.FormatContext);
        const NPDisk::TFormatContextPtr format = vdisk.FormatContext;
        const ui32 payloadSize = format->GetSectorPayloadSize();
        const ui32 sectorSize = format->GetSectorSize();
        UNIT_ASSERT_VALUES_EQUAL(vdisk.PDiskParams->AppendBlockSize, payloadSize);
        const NPDisk::TOwner owner = vdisk.PDiskParams->Owner;
        const NPDisk::TOwnerRound ownerRound = vdisk.PDiskParams->OwnerRound;

        vdisk.ReserveChunk(2);
        const TSet<TChunkIdx> reserved = vdisk.Chunks[EChunkState::RESERVED];
        const TChunkIdx sealedChunk = *reserved.begin();
        const TChunkIdx pdiskChunk = *reserved.rbegin();
        const ui64 sealedNonce = vdisk.ChunkNonces->Get(sealedChunk).value();
        const ui64 pdiskNonce = vdisk.ChunkNonces->Get(pdiskChunk).value();

        // 300 sectors from sector 2 on, the last one half full
        const ui32 firstSector = 2;
        const ui32 sectors = 300;
        const TString payload = PrepareData((sectors - 1) * payloadSize + payloadSize / 2);
        const ui32 offset = firstSector * payloadSize;

        auto seal = [&](TChunkIdx chunkIdx, ui64 chunkNonce) {
            TRcBuf buf = TRcBuf::UninitializedPageAligned(sectors * sectorSize);
            NPDisk::TFormatContext::TSealer sealer(format, chunkIdx, chunkNonce, {});
            for (ui32 i = 0; i < sectors; ++i) {
                const ui32 size = Min<ui32>(payloadSize, payload.size() - i * payloadSize);
                sealer.Seal(reinterpret_cast<ui8*>(buf.GetDataMut()) + (ui64)i * sectorSize,
                    payload.data() + (ui64)i * payloadSize, size, firstSector + i);
            }
            return buf;
        };
        auto preformattedWrite = [&](TChunkIdx chunkIdx, ui32 writeOffset, ui64 firstSectorNonce, TRcBuf buf) {
            const size_t size = buf.size();
            NPDisk::TEvChunkWrite *ev = NActors::NewEvent<NPDisk::TEvChunkWrite>(owner, ownerRound, chunkIdx, writeOffset,
                new NPDisk::TEvChunkWrite::TRopeAlignedParts(TRope(std::move(buf)), size), nullptr, false, 0);
            ev->PreformattedSectors = true;
            ev->FirstSectorNonce = firstSectorNonce;
            return ev;
        };
        auto rawRead = [&](TChunkIdx chunkIdx, ui64 chunkNonce) {
            NPDisk::TEvChunkRead *ev = NActors::NewEvent<NPDisk::TEvChunkRead>(owner, ownerRound, chunkIdx, offset, payload.size(), 0, nullptr);
            ev->RawSectors = true;
            auto res = testCtx.TestResponse<NPDisk::TEvChunkReadResult>(ev, NKikimrProto::OK);
            UNIT_ASSERT(res->RawSectors);
            UNIT_ASSERT_VALUES_EQUAL(res->ChunkNonce, chunkNonce);
            UNIT_ASSERT_VALUES_EQUAL(res->Offset, firstSector * sectorSize);
            UNIT_ASSERT_VALUES_EQUAL(res->Data.Size(), sectors * sectorSize);
            const ui8 *raw = res->Data.RawDataPtr(0, sectors * sectorSize);
            return TString(reinterpret_cast<const char*>(raw), sectors * sectorSize);
        };

        // what PDisk refuses
        testCtx.TestResponse<NPDisk::TEvChunkWriteResult>(
            preformattedWrite(sealedChunk, offset, sealedNonce + firstSector + 1, seal(sealedChunk, sealedNonce)),
            NKikimrProto::ERROR);
        testCtx.TestResponse<NPDisk::TEvChunkWriteResult>(
            preformattedWrite(sealedChunk, offset + 1, sealedNonce + firstSector, seal(sealedChunk, sealedNonce)),
            NKikimrProto::ERROR);
        testCtx.TestResponse<NPDisk::TEvChunkWriteResult>(
            preformattedWrite(0, offset, firstSector, seal(sealedChunk, sealedNonce)),
            NKikimrProto::ERROR);

        // sealed by the owner: PDisk writes exactly these bytes and reads them back the ordinary way
        const TRcBuf sealed = seal(sealedChunk, sealedNonce);
        const TString sealedBytes(sealed.data(), sealed.size());
        testCtx.TestResponse<NPDisk::TEvChunkWriteResult>(
            preformattedWrite(sealedChunk, offset, sealedNonce + firstSector, sealed), NKikimrProto::OK);
        auto readTraffic = [&] {
            return testCtx.SafeRunOnPDisk([](NPDisk::TPDisk* p) {
                return std::pair{p->Mon.BandwidthPChunkReadPayload->Val(), p->Mon.BandwidthPChunkReadSectorFooter->Val()};
            });
        };
        auto checkReadTraffic = [&](auto before) {
            const auto after = readTraffic();
            const ui64 footerBytes = sectors * sizeof(NPDisk::TDataSectorFooter);
            UNIT_ASSERT_VALUES_EQUAL(after.first - before.first, sectors * sectorSize - footerBytes);
            UNIT_ASSERT_VALUES_EQUAL(after.second - before.second, footerBytes);
        };
        const auto beforeRaw = readTraffic();
        UNIT_ASSERT(rawRead(sealedChunk, sealedNonce) == sealedBytes);
        checkReadTraffic(beforeRaw);
        const auto beforeOrdinary = readTraffic();
        {
            const auto res = testCtx.TestResponse<NPDisk::TEvChunkReadResult>(
                NActors::NewEvent<NPDisk::TEvChunkRead>(owner, ownerRound, sealedChunk, offset + 123, payload.size() - 173, 0,
                    nullptr),
                NKikimrProto::OK);
            UNIT_ASSERT(res->Data.IsReadable());
            const TRcBuf data = res->Data.ToString();
            UNIT_ASSERT(TString(data.data(), data.size()) == payload.substr(123, payload.size() - 173));
        }

        checkReadTraffic(beforeOrdinary);

        // written by PDisk: byte for byte what the owner would have sealed, and it opens to the payload
        testCtx.TestResponse<NPDisk::TEvChunkWriteResult>(
            NActors::NewEvent<NPDisk::TEvChunkWrite>(owner, ownerRound, pdiskChunk, offset,
                new NPDisk::TEvChunkWrite::TAlignedParts(TString(payload)), nullptr, false, 0),
            NKikimrProto::OK);
        TString raw = rawRead(pdiskChunk, pdiskNonce);
        const TRcBuf expected = seal(pdiskChunk, pdiskNonce);
        UNIT_ASSERT(raw == TString(expected.data(), expected.size()));
        NPDisk::TFormatContext::TOpener opener(format, pdiskChunk, pdiskNonce, {});
        TString opened = TString::Uninitialized(sectors * payloadSize);
        for (ui32 i = 0; i < sectors; ++i) {
            UNIT_ASSERT_C(opener.Open(reinterpret_cast<ui8*>(opened.Detach()) + (ui64)i * payloadSize,
                reinterpret_cast<ui8*>(raw.Detach()) + (ui64)i * sectorSize, firstSector + i, 0, payloadSize),
                "sector# " << firstSector + i);
        }
        UNIT_ASSERT(opened.substr(0, payload.size()) == payload);
        UNIT_ASSERT(opened.substr(payload.size()) == TString(opened.size() - payload.size(), '\0'));
    }

    // No TEvChunkWriteResult arrives within a second. With nothing at all to deliver the test runtime throws instead
    // of timing out, which means the same.
    bool NoMoreWriteAnswers(TActorTestContext& testCtx) {
        try {
            return !testCtx.GetRuntime()->GrabEdgeEvent<NPDisk::TEvChunkWriteResult>(TDuration::Seconds(1));
        } catch (const NActors::TEmptyEventQueueException&) {
            return true;
        }
    }

    // Long writes go to the device in pieces; a PDiskStop that drops the pieces still queued must leave every write
    // answered exactly once (with an error if it was cut short), never waiting forever.
    void TestWritesInPiecesAnsweredOnStop(bool preformatted) {
        TActorTestContext testCtx({});
        TVDiskMock vdisk(&testCtx);
        vdisk.InitFull();
        const NPDisk::TFormatContextPtr format = vdisk.FormatContext;
        const ui32 payloadSize = format->GetSectorPayloadSize();
        const ui32 sectorSize = format->GetSectorSize();
        const NPDisk::TOwner owner = vdisk.PDiskParams->Owner;
        const NPDisk::TOwnerRound ownerRound = vdisk.PDiskParams->OwnerRound;
        vdisk.ReserveChunk();
        const TChunkIdx chunkIdx = *vdisk.Chunks[EChunkState::RESERVED].begin();
        const ui64 chunkNonce = vdisk.ChunkNonces->Get(chunkIdx).value();

        const ui32 writes = 4;
        const ui32 sectors = 1000; // many Forseti pieces each
        const TString payload = PrepareData(sectors * payloadSize);
        for (ui32 w = 0; w < writes; ++w) {
            const ui32 firstSector = w * sectors;
            NPDisk::TEvChunkWrite *ev;
            if (preformatted) {
                TRcBuf buf = TRcBuf::UninitializedPageAligned(sectors * sectorSize);
                NPDisk::TFormatContext::TSealer sealer(format, chunkIdx, chunkNonce, {});
                for (ui32 i = 0; i < sectors; ++i) {
                    sealer.Seal(reinterpret_cast<ui8*>(buf.GetDataMut()) + (ui64)i * sectorSize,
                        payload.data() + (ui64)i * payloadSize, payloadSize, firstSector + i);
                }
                ev = NActors::NewEvent<NPDisk::TEvChunkWrite>(owner, ownerRound, chunkIdx, firstSector * payloadSize,
                    new NPDisk::TEvChunkWrite::TRopeAlignedParts(TRope(std::move(buf)), sectors * sectorSize),
                    reinterpret_cast<void*>(w + 1), false, 0);
                ev->PreformattedSectors = true;
                ev->FirstSectorNonce = chunkNonce + firstSector;
            } else {
                ev = NActors::NewEvent<NPDisk::TEvChunkWrite>(owner, ownerRound, chunkIdx, firstSector * payloadSize,
                    new NPDisk::TEvChunkWrite::TAlignedParts(TString(payload)), reinterpret_cast<void*>(w + 1), false, 0);
            }
            testCtx.Send(ev);
        }
        testCtx.Send(NActors::NewEvent<NPDisk::TEvYardControl>(NPDisk::TEvYardControl::PDiskStop, nullptr));

        // one answer per write, whatever its status; a missing one would hang here, a second one would repeat a cookie
        // (where exactly the stop falls is up to timing; WritePiecesAccounting covers the cases one by one)
        TSet<ui64> answered;
        while (answered.size() < writes) {
            const auto res = testCtx.Recv<NPDisk::TEvChunkWriteResult>();
            const ui64 cookie = reinterpret_cast<ui64>(res->Cookie);
            UNIT_ASSERT_C(cookie >= 1 && cookie <= writes, cookie);
            UNIT_ASSERT_C(answered.insert(cookie).second, "write# " << cookie << " answered twice");
        }
        testCtx.Recv<NPDisk::TEvYardControlResult>();
        UNIT_ASSERT_C(NoMoreWriteAnswers(testCtx), "an extra write answer");
    }

    // The accounting of a write's pieces, driven by hand: a write whose first piece was done and the others dropped
    // is answered once, with an error, however the pieces interleave; a write answered already is not answered
    // again. The answers are checked in order, so a missing or a repeated one shows.
    Y_UNIT_TEST(WritePiecesAccounting) {
        TActorTestContext testCtx({});
        TActorSystem *actorSystem = testCtx.SafeRunOnPDisk([](NPDisk::TPDisk *pdisk) {
            return pdisk->PCtx->ActorSystem;
        });

        struct TWrite {
            TIntrusivePtr<NPDisk::TChunkWrite> Write;
            std::vector<std::unique_ptr<NPDisk::TChunkWritePiece>> Pieces;
        };
        auto makeWrite = [&](ui64 cookie, bool preformatted, ui32 pieces) {
            NPDisk::TEvChunkWrite ev(1, 1, 1, 0, new NPDisk::TEvChunkWrite::TAlignedParts(TString(4096, 'x')),
                reinterpret_cast<void*>(cookie), false, 0);
            ev.PreformattedSectors = preformatted;
            TWrite res;
            res.Write = new NPDisk::TChunkWrite(ev, testCtx.Sender, NPDisk::TReqId(NPDisk::TReqId::Test0, cookie), {});
            res.Write->Completion = std::make_unique<NPDisk::TCompletionChunkWrite>(testCtx.Sender,
                NActors::MakeEventUnique<NPDisk::TEvChunkWriteResult>(NKikimrProto::OK, 1, reinterpret_cast<void*>(cookie), 0, TString()),
                nullptr, 0, HPNow(), 4096, 0, [] {}, NPDisk::TReqId(), NWilson::TSpan());
            if (preformatted) {
                res.Write->PreformattedPieceCount = pieces;
                res.Write->PreformattedPiecesInFlight.store(pieces);
            }
            for (ui32 i = 0; i < pieces; ++i) {
                res.Pieces.emplace_back(new NPDisk::TChunkWritePiece(res.Write, i * 4096, 4096, NWilson::TSpan()));
            }
            return res;
        };
        auto pieceSent = [&](TWrite& w) { // a preformatted piece handed to the device
            return new NPDisk::TCompletionChunkWritePreformattedPiece(w.Write.Get());
        };

        // 1: ordinary, first piece done, the rest dropped
        TWrite w1 = makeWrite(1, false, 3);
        w1.Write->PieceDone(actorSystem);
        w1.Pieces[1]->Abort(actorSystem);
        w1.Pieces[2]->Abort(actorSystem);

        // 2: ordinary, refused already (SendChunkWriteError), then the rest dropped: no second answer
        TWrite w2 = makeWrite(2, false, 3);
        w2.Write->IsReplied = true;
        w2.Write->PieceDone(actorSystem);
        w2.Pieces[1]->Abort(actorSystem);
        w2.Pieces[2]->Abort(actorSystem);

        // 3: preformatted, first piece done on the device, the rest dropped
        TWrite w3 = makeWrite(3, true, 3);
        pieceSent(w3)->Exec(actorSystem);
        w3.Pieces[1]->Abort(actorSystem);
        w3.Pieces[2]->Abort(actorSystem);

        // 4: preformatted, the rest dropped while the first piece is still on the device
        TWrite w4 = makeWrite(4, true, 3);
        NPDisk::TCompletionChunkWritePreformattedPiece *inFlight = pieceSent(w4);
        w4.Pieces[1]->Abort(actorSystem);
        w4.Pieces[2]->Abort(actorSystem);
        inFlight->Exec(actorSystem);

        // 5: preformatted, all pieces done: one answer, OK
        TWrite w5 = makeWrite(5, true, 2);
        pieceSent(w5)->Exec(actorSystem);
        pieceSent(w5)->Exec(actorSystem);

        // 6: ordinary, every piece dropped before any was sent
        TWrite w6 = makeWrite(6, false, 2);
        w6.Pieces[0]->Abort(actorSystem);
        w6.Pieces[1]->Abort(actorSystem);

        const std::pair<ui64, NKikimrProto::EReplyStatus> expected[] = {
            {1, NKikimrProto::CORRUPTED}, {3, NKikimrProto::CORRUPTED}, {4, NKikimrProto::CORRUPTED},
            {5, NKikimrProto::OK}, {6, NKikimrProto::CORRUPTED}};
        for (const auto& [cookie, status] : expected) {
            const auto res = testCtx.Recv<NPDisk::TEvChunkWriteResult>();
            UNIT_ASSERT_VALUES_EQUAL(reinterpret_cast<ui64>(res->Cookie), cookie);
            UNIT_ASSERT_VALUES_EQUAL_C(res->Status, status, cookie);
        }
        UNIT_ASSERT_C(NoMoreWriteAnswers(testCtx), "an extra write answer");
    }

    Y_UNIT_TEST(ChunkLockIsAllOrNothing) {
        for (bool useMock : {false, true}) {
            TActorTestContext testCtx({.UsePDiskMock = useMock});
            TVDiskMock vdisk(&testCtx);
            vdisk.InitFull();
            const auto owner = vdisk.PDiskParams->Owner;
            auto lock = [&](ui32 count) {
                return testCtx.TestResponse<NPDisk::TEvChunkLockResult>(
                    NActors::NewEvent<NPDisk::TEvChunkLock>(NPDisk::TEvChunkLock::PERSONAL_QUOTA, owner, count,
                        NKikimrBlobStorage::TPDiskSpaceColor::GREEN), NKikimrProto::OK);
            };
            const auto first = lock(1);
            UNIT_ASSERT_VALUES_EQUAL(first->LockedChunks.size(), 1);
            const ui32 free = first->AvailableChunksCount;
            UNIT_ASSERT_GT(free, 2);
            for (ui32 count : {free - 1, free, free + 1}) {
                const auto res = lock(count);
                UNIT_ASSERT(res->LockedChunks.empty());
                UNIT_ASSERT_VALUES_EQUAL(res->AvailableChunksCount, free);
            }
            const auto unlocked = testCtx.TestResponse<NPDisk::TEvChunkUnlockResult>(
                NActors::NewEvent<NPDisk::TEvChunkUnlock>(NPDisk::TEvChunkLock::PERSONAL_QUOTA, owner), NKikimrProto::OK);
            UNIT_ASSERT_VALUES_EQUAL(unlocked->UnlockedChunks, 1);
        }
    }

    Y_UNIT_TEST(PreformattedWriteReportsEarlierDeviceError) {
        using namespace NPDisk;
        TManualEvent readFailed;
        TManualEvent resume;
        TRcBuf readBuffer;
        TActorTestContext testCtx({});
        TVDiskMock vdisk(&testCtx);
        vdisk.InitFull();
        vdisk.ReserveChunk();
        const auto format = vdisk.FormatContext;
        const auto chunk = *vdisk.Chunks[EChunkState::RESERVED].begin();
        const ui64 nonce = vdisk.ChunkNonces->Get(chunk).value();
        const ui32 sectorSize = format->GetSectorSize();
        readBuffer = TRcBuf::UninitializedPageAligned(sectorSize);
        const TString payload = PrepareData(format->GetSectorPayloadSize());
        TRcBuf sealed = TRcBuf::UninitializedPageAligned(sectorSize);
        TFormatContext::TSealer(format, chunk, nonce, {}).Seal(
            reinterpret_cast<ui8*>(sealed.GetDataMut()), payload.data(), payload.size(), 0);

        // A failed read on the completion thread would normally stop the device immediately.
        // Hold that thread so the write can succeed and only the ordered completion sees the earlier error.
        struct TFailedRead : TCompletionAction {
            TManualEvent& Failed;
            TManualEvent& Resume;

            TFailedRead(TManualEvent& failed, TManualEvent& resume)
                : Failed(failed)
                , Resume(resume)
            {}

            void Exec(TActorSystem*) override {
                delete this;
            }

            void Release(TActorSystem*) override {
                Failed.Signal();
                Resume.WaitI();
                delete this;
            }
        };

        const auto map = testCtx.TestCtx.SectorMap;
        Y_SCOPE_EXIT(&) {
            map->ReadIoErrorEveryNthRequests = 0;
            resume.Signal();
        };
        const ui64 offset = testCtx.SafeRunOnPDisk([&](TPDisk* p) {
            const ui64 offset = p->Format.Offset(chunk, 0);
            map->ReadIoErrorEveryNthRequests = 1;
            p->BlockDevice->PreadAsync(readBuffer.GetDataMut(), readBuffer.size(), offset + sectorSize,
                new TFailedRead(readFailed, resume), TReqId(TReqId::Test0, 1), nullptr);
            return offset;
        });
        UNIT_ASSERT_C(readFailed.WaitT(TDuration::Seconds(10)), "the earlier read did not fail");
        map->ReadIoErrorEveryNthRequests = 0;

        auto* ev = NActors::NewEvent<TEvChunkWrite>(vdisk.PDiskParams->Owner, vdisk.PDiskParams->OwnerRound, chunk, 0,
            new TEvChunkWrite::TRopeAlignedParts(TRope(sealed), sectorSize), nullptr, false, 0);
        ev->PreformattedSectors = true;
        ev->FirstSectorNonce = nonce;
        testCtx.Send(ev);
        auto reply = testCtx.GetRuntime()->GrabEdgeEventRethrow<TEvChunkWriteResult>(testCtx.Sender, TDuration::Seconds(10));
        UNIT_ASSERT_C(reply, "the write did not answer");
        UNIT_ASSERT_VALUES_EQUAL(reply->Get()->Status, NKikimrProto::CORRUPTED);
        UNIT_ASSERT_STRING_CONTAINS(reply->Get()->ErrorReason, "an earlier device operation failed");
        UNIT_ASSERT_STRING_CONTAINS(reply->Get()->ErrorReason, TStringBuilder() << "offset# " << offset + sectorSize);
        UNIT_ASSERT(map->Read(reinterpret_cast<ui8*>(readBuffer.GetDataMut()), sectorSize, offset));
        UNIT_ASSERT_VALUES_EQUAL(TStringBuf(readBuffer.data(), sectorSize), TStringBuf(sealed.data(), sectorSize));
        resume.Signal();
        UNIT_ASSERT_C(NoMoreWriteAnswers(testCtx), "an extra write answer");
    }

    Y_UNIT_TEST(WritesInPiecesAnsweredOnStopPreformatted) {
        TestWritesInPiecesAnsweredOnStop(true);
    }

    Y_UNIT_TEST(WritesInPiecesAnsweredOnStopEncrypted) {
        TestWritesInPiecesAnsweredOnStop(false);
    }

    Y_UNIT_TEST(PreformattedSectorsEncrypted) {
        TestPreformattedSectors(true);
    }

    Y_UNIT_TEST(PreformattedSectorsNotEncrypted) {
        TestPreformattedSectors(false);
    }

    Y_UNIT_TEST(TestAbstractPDiskInterface) {
        TString path = "/tmp/asdqwe";
        TIntrusivePtr<TPDiskConfig> cfg = new TPDiskConfig(path, 12345, 0xffffffffull,
                    TPDiskCategory(NPDisk::DEVICE_TYPE_ROT, 0).GetRaw());
        const TIntrusivePtr<::NMonitoring::TDynamicCounters> counters(new ::NMonitoring::TDynamicCounters);

        auto pCtx = std::make_shared<NPDisk::TPDiskCtx>();
        THolder<NPDisk::IPDisk> pDisk = MakeHolder<NPDisk::TPDisk>(pCtx, cfg, counters);
        pDisk->Wakeup();
    }

#if defined(__linux__)
    Y_UNIT_TEST(TestProductionStopRetiresRouterWithRetainedInitResult) {
        if (!NPDisk::RequireUring()) {
            return;
        }
        TActorTestContext::TSettings settings;
        settings.UseSectorMap = false;
        settings.SmallDisk = true;
        settings.ChunkSize = 16 << 20;
        settings.DiskSize = ui64{16} << 30;
        TActorTestContext ctx(settings);
        TManualEvent callback, release, joining;
        std::shared_ptr<NPDisk::TUringRouter> router;
        ctx.SafeRunOnPDisk([&](NPDisk::TPDisk* pdisk) {
            NPDisk::TPDiskTestPeer::ConfigureRouter(*pdisk, [&](NPDisk::TUringRouter& instance) {
                NPDisk::NUringPrivate::TRouterHooks hooks;
                hooks.BeforeTerminalCallback = [&] { callback.Signal(); release.WaitI(); };
                hooks.BeforeJoin = [&] { joining.Signal(); };
                NPDisk::TUringRouterTestPeer::SetHooks(instance, std::move(hooks));
            });
        });
        auto init = ctx.TestResponse<NPDisk::TEvYardInitResult>(NActors::NewEvent<NPDisk::TEvYardInit>(
            2, TVDiskID(0, 1, 0, 0, 0), ctx.TestCtx.PDiskGuid, NActors::TActorId{}, NActors::TActorId{}, 1, 0, true), NKikimrProto::OK);
        UNIT_ASSERT(init->UringRouter);
        router = std::dynamic_pointer_cast<NPDisk::TUringRouter>(init->UringRouter);
        UNIT_ASSERT(router);
        struct TRead : NPDisk::TUringOperationBase {
            ui32 Completed = 0;
            ui32 Dropped = 0;
            void OnComplete(TActorSystem*) noexcept override { ++Completed; }
            void OnDrop(TActorSystem*) noexcept override { ++Dropped; }
        } op;
        alignas(4096) char buffer[4096];
        auto* pdisk = ctx.GetPDisk();
        std::atomic<bool> stopped = false;
        std::thread stop;
        Y_DEFER {
            release.Signal();
            if (stop.joinable()) { stop.join(); }
        };
        op.SetOperationType(NPDisk::TUringOperationBase::EREAD);
        op.PrepareIov(buffer, sizeof(buffer), 0);
        UNIT_ASSERT(router->Read(&op));
        callback.WaitI();
        stop = std::thread([&] { pdisk->Stop(); stopped.store(true); });
        joining.WaitI();
        // The native callback owns one inflight operation until released.
        const bool premature = stopped.load();
        release.Signal();
        stop.join();
        UNIT_ASSERT(!premature);
        UNIT_ASSERT_VALUES_EQUAL(op.Completed, 1);
        UNIT_ASSERT_VALUES_EQUAL(op.Dropped, 0);
        UNIT_ASSERT_VALUES_EQUAL(router->GetInflight(), 0);
        UNIT_ASSERT(NPDisk::TUringRouterTestPeer::Retired(*router));
        UNIT_ASSERT(!pdisk->BlockDevice->DuplicateFd().IsOpen());
        UNIT_ASSERT(!init->UringRouter->Read(&op));
        UNIT_ASSERT_VALUES_EQUAL(op.Completed, 1);
        TFile independent(ctx.TestCtx.Path, OpenExisting | RdWr);
        UNIT_ASSERT_VALUES_EQUAL(flock(independent.GetHandle(), LOCK_EX | LOCK_NB), 0);
        UNIT_ASSERT_VALUES_EQUAL(flock(independent.GetHandle(), LOCK_UN), 0);
    }

    Y_UNIT_TEST(DevNullSharedRouterRejectsBothMismatchOrders) {
        if (!NPDisk::RequireUring()) {
            return;
        }
        for (const bool firstMode : {false, true}) {
            TActorTestContext::TSettings settings;
            settings.UseSectorMap = false;
            settings.SmallDisk = true;
            settings.ChunkSize = 16 << 20;
            settings.DiskSize = ui64{16} << 30;
            TActorTestContext ctx(settings);
            auto first = ctx.TestResponse<NPDisk::TEvYardInitResult>(NActors::NewEvent<NPDisk::TEvYardInit>(
                2, TVDiskID(0, 1, 0, 0, 0), ctx.TestCtx.PDiskGuid, NActors::TActorId{}, NActors::TActorId{}, 1, 0,
                true, 10, firstMode), NKikimrProto::OK);
            UNIT_ASSERT(first->UringRouter);
            UNIT_ASSERT_VALUES_EQUAL(first->UringRouter->GetConfig().DevNullMode, firstMode);

            auto rejected = ctx.TestResponse<NPDisk::TEvYardInitResult>(NActors::NewEvent<NPDisk::TEvYardInit>(
                3, TVDiskID(1, 1, 0, 0, 0), ctx.TestCtx.PDiskGuid, NActors::TActorId{}, NActors::TActorId{}, 2, 0,
                true, 10, !firstMode), NKikimrProto::ERROR);
            UNIT_ASSERT(rejected->ErrorReason.find("DevNullMode conflicts") != TString::npos);
            auto second = ctx.TestResponse<NPDisk::TEvYardInitResult>(NActors::NewEvent<NPDisk::TEvYardInit>(
                3, TVDiskID(1, 1, 0, 0, 0), ctx.TestCtx.PDiskGuid, NActors::TActorId{}, NActors::TActorId{}, 2, 0,
                true, 10, firstMode), NKikimrProto::OK);
            UNIT_ASSERT(second->UringRouter);
            UNIT_ASSERT_VALUES_EQUAL(second->UringRouter->GetConfig().DevNullMode, firstMode);
        }
    }

    Y_UNIT_TEST(RejectedStaleInitCannotSelectSharedDevNullMode) {
        if (!NPDisk::RequireUring()) {
            return;
        }
        TActorTestContext::TSettings settings;
        settings.UseSectorMap = false;
        settings.SmallDisk = true;
        settings.ChunkSize = 16 << 20;
        settings.DiskSize = ui64{16} << 30;
        TActorTestContext ctx(settings);
        const TVDiskID firstDisk(0, 1, 0, 0, 0);
        ctx.TestResponse<NPDisk::TEvYardInitResult>(NActors::NewEvent<NPDisk::TEvYardInit>(
            2, firstDisk, ctx.TestCtx.PDiskGuid, NActors::TActorId{}, NActors::TActorId{}, 1, 0,
            false), NKikimrProto::OK);
        auto stale = ctx.TestResponse<NPDisk::TEvYardInitResult>(NActors::NewEvent<NPDisk::TEvYardInit>(
            2, firstDisk, ctx.TestCtx.PDiskGuid, NActors::TActorId{}, NActors::TActorId{}, 1, 0,
            true, 10, true), NKikimrProto::ERROR);
        UNIT_ASSERT(stale->ErrorReason.find("OwnerRound") != TString::npos);
        auto normal = ctx.TestResponse<NPDisk::TEvYardInitResult>(NActors::NewEvent<NPDisk::TEvYardInit>(
            3, TVDiskID(1, 1, 0, 0, 0), ctx.TestCtx.PDiskGuid, NActors::TActorId{}, NActors::TActorId{}, 2, 0,
            true, 10, false), NKikimrProto::OK);
        UNIT_ASSERT(normal->UringRouter);
        UNIT_ASSERT(!normal->UringRouter->GetConfig().DevNullMode);
    }

    Y_UNIT_TEST(RejectedReadOnlyNewOwnerCannotSelectSharedDevNullMode) {
        if (!NPDisk::RequireUring()) {
            return;
        }
        TActorTestContext::TSettings settings;
        settings.UseSectorMap = false;
        settings.SmallDisk = true;
        settings.ChunkSize = 16 << 20;
        settings.DiskSize = ui64{16} << 30;
        TActorTestContext ctx(settings);
        const TVDiskID knownDisk(0, 1, 0, 0, 0);
        ctx.TestResponse<NPDisk::TEvYardInitResult>(NActors::NewEvent<NPDisk::TEvYardInit>(
            2, knownDisk, ctx.TestCtx.PDiskGuid, NActors::TActorId{}, NActors::TActorId{}, 1, 0,
            false), NKikimrProto::OK);
        ctx.SafeRunOnPDisk([](auto* pdisk) { pdisk->Cfg->ReadOnly = true; });
        auto rejected = ctx.TestResponse<NPDisk::TEvYardInitResult>(NActors::NewEvent<NPDisk::TEvYardInit>(
            3, TVDiskID(1, 1, 0, 0, 0), ctx.TestCtx.PDiskGuid, NActors::TActorId{}, NActors::TActorId{}, 2, 0,
            true, 10, true), NKikimrProto::CORRUPTED);
        UNIT_ASSERT(rejected->ErrorReason.find("ReadOnly") != TString::npos);
        ctx.SafeRunOnPDisk([](auto* pdisk) { pdisk->Cfg->ReadOnly = false; });
        auto normal = ctx.TestResponse<NPDisk::TEvYardInitResult>(NActors::NewEvent<NPDisk::TEvYardInit>(
            3, knownDisk, ctx.TestCtx.PDiskGuid, NActors::TActorId{}, NActors::TActorId{}, 1, 0,
            true, 10, false), NKikimrProto::OK);
        UNIT_ASSERT(normal->UringRouter);
        UNIT_ASSERT(!normal->UringRouter->GetConfig().DevNullMode);
    }

    Y_UNIT_TEST(DevNullRequiresRouterAndCannotFallBackToRawPDiskIo) {
        TActorTestContext::TSettings settings;
        settings.UseSectorMap = true; // no duplicable device fd
        settings.SmallDisk = true;
        settings.ChunkSize = 16 << 20;
        settings.DiskSize = ui64{16} << 30;
        TActorTestContext ctx(settings);
        auto unavailable = ctx.TestResponse<NPDisk::TEvYardInitResult>(NActors::NewEvent<NPDisk::TEvYardInit>(
            2, TVDiskID(0, 1, 0, 0, 0), ctx.TestCtx.PDiskGuid, NActors::TActorId{}, NActors::TActorId{}, 1, 0,
            true, 10, true), NKikimrProto::ERROR);
        UNIT_ASSERT(unavailable->ErrorReason.find("requires an available shared io_uring router") != TString::npos);
        auto incompatible = ctx.TestResponse<NPDisk::TEvYardInitResult>(NActors::NewEvent<NPDisk::TEvYardInit>(
            2, TVDiskID(0, 1, 0, 0, 0), ctx.TestCtx.PDiskGuid, NActors::TActorId{}, NActors::TActorId{}, 1, 0,
            false, 10, true), NKikimrProto::ERROR);
        UNIT_ASSERT(incompatible->ErrorReason.find("ForcePDiskFallback") != TString::npos);
        auto normal = ctx.TestResponse<NPDisk::TEvYardInitResult>(NActors::NewEvent<NPDisk::TEvYardInit>(
            2, TVDiskID(0, 1, 0, 0, 0), ctx.TestCtx.PDiskGuid, NActors::TActorId{}, NActors::TActorId{}, 1, 0,
            true, 10, false), NKikimrProto::OK);
        UNIT_ASSERT(!normal->UringRouter);
    }

    Y_UNIT_TEST(TestErrorStopRetiresRouterWithRetainedInitResult) {
        if (!NPDisk::RequireUring()) {
            return;
        }
        TActorTestContext::TSettings settings;
        settings.UseSectorMap = false;
        settings.SmallDisk = true;
        settings.ChunkSize = 16 << 20;
        settings.DiskSize = ui64{16} << 30;
        TActorTestContext ctx(settings);
        TManualEvent retired;
        ctx.SafeRunOnPDisk([&](NPDisk::TPDisk* pdisk) {
            NPDisk::TPDiskTestPeer::ConfigureRouter(*pdisk, [&](NPDisk::TUringRouter& instance) {
                NPDisk::NUringPrivate::TRouterHooks hooks;
                hooks.Retired = [&] { retired.Signal(); };
                NPDisk::TUringRouterTestPeer::SetHooks(instance, std::move(hooks));
            });
        });
        auto init = ctx.TestResponse<NPDisk::TEvYardInitResult>(NActors::NewEvent<NPDisk::TEvYardInit>(
            2, TVDiskID(0, 1, 0, 0, 0), ctx.TestCtx.PDiskGuid, NActors::TActorId{}, NActors::TActorId{}, 1, 0, true), NKikimrProto::OK);
        auto router = std::dynamic_pointer_cast<NPDisk::TUringRouter>(init->UringRouter);
        UNIT_ASSERT(router);

        auto* pdisk = ctx.GetPDisk();
        pdisk->InputRequest(pdisk->ReqCreator.CreateFromArgs<NPDisk::TStopDevice>());
        UNIT_ASSERT_C(retired.WaitT(TDuration::Seconds(10)), "shared router was not retired by error stop");
        UNIT_ASSERT(!ctx.SafeRunOnPDisk([](NPDisk::TPDisk* p) { return p->BlockDevice->IsGood(); }));

        UNIT_ASSERT(router->IsBroken());
        UNIT_ASSERT(NPDisk::TUringRouterTestPeer::Retired(*router));
        UNIT_ASSERT(!pdisk->BlockDevice->DuplicateFd().IsOpen());
        TFile independent(ctx.TestCtx.Path, OpenExisting | RdWr);
        UNIT_ASSERT_VALUES_EQUAL(flock(independent.GetHandle(), LOCK_EX | LOCK_NB), 0);
        UNIT_ASSERT_VALUES_EQUAL(flock(independent.GetHandle(), LOCK_UN), 0);
    }

    Y_UNIT_TEST(TestSharedUringCompletionResetsIdleProbeWindow) {
        if (!NPDisk::RequireUring()) {
            return;
        }
        TActorTestContext::TSettings settings;
        settings.UseSectorMap = false;
        settings.SmallDisk = true;
        settings.ChunkSize = 16 << 20;
        settings.DiskSize = ui64{16} << 30;
        TActorTestContext ctx(settings);
        auto init = ctx.TestResponse<NPDisk::TEvYardInitResult>(NActors::NewEvent<NPDisk::TEvYardInit>(
            2, TVDiskID(0, 1, 0, 0, 0), ctx.TestCtx.PDiskGuid, NActors::TActorId{}, NActors::TActorId{}, 1, 0, true), NKikimrProto::OK);
        auto router = std::dynamic_pointer_cast<NPDisk::TUringRouter>(init->UringRouter);
        UNIT_ASSERT(router);

        auto* pdisk = ctx.GetPDisk();
        auto generation = pdisk->Mon.DeviceIoCompletionGeneration;
        const ui64 generationBefore = generation->load(std::memory_order_relaxed);
        struct TRead final : NPDisk::TUringOperationBase {
            std::shared_ptr<std::atomic<ui64>> Generation;
            TManualEvent Done;
            std::atomic<ui64> GenerationAtCallback = 0;
            std::atomic<bool> Dropped = false;

            void OnComplete(TActorSystem*) noexcept override {
                GenerationAtCallback.store(Generation->load(std::memory_order_relaxed), std::memory_order_relaxed);
                Done.Signal();
            }

            void OnDrop(TActorSystem*) noexcept override {
                Dropped.store(true, std::memory_order_relaxed);
                Done.Signal();
            }
        } op;
        op.Generation = generation;
        alignas(4096) char buffer[4096];
        op.SetOperationType(NPDisk::TUringOperationBase::EREAD);
        op.PrepareIov(buffer, sizeof(buffer), 0);
        UNIT_ASSERT(router->Read(&op));
        UNIT_ASSERT_C(op.Done.WaitT(TDuration::Seconds(10)), "shared-router read did not complete");
        UNIT_ASSERT(!op.Dropped.load(std::memory_order_relaxed));
        UNIT_ASSERT_VALUES_EQUAL(op.GetResult(), sizeof(buffer));
        UNIT_ASSERT_C(op.GenerationAtCallback.load(std::memory_order_relaxed) > generationBefore,
            "shared-router completion did not update PDisk activity generation before its callback");

        auto control = ctx.GetRuntime()->GetAppData().Icb->
            PDiskControls.IdleDeviceProbeIntervalSeconds.AtomicLoad();
        UNIT_ASSERT(control);
        control->SetFromHtmlRequest(1);
        const bool scheduled = ctx.SafeRunOnPDisk([&](NPDisk::TPDisk* p) {
            p->ObservedDeviceIoCompletionGeneration = generationBefore;
            p->LastDeviceIoCompletionGenerationChange = 0;
            return p->MaybeScheduleIdleDeviceProbe();
        });
        UNIT_ASSERT(!scheduled);
        UNIT_ASSERT(!pdisk->IdleDeviceProbeInFlight.load(std::memory_order_acquire));
    }

    Y_UNIT_TEST(TestUringSampleSinkOutlivesPDiskAndMonitor) {
        auto cfg = MakeIntrusive<TPDiskConfig>("", ui64{12345}, ui32{12345},
            TPDiskCategory(NPDisk::DEVICE_TYPE_ROT, 0).GetRaw());
        auto pdisk = MakeHolder<NPDisk::TPDisk>(std::make_shared<NPDisk::TPDiskCtx>(), cfg,
            MakeIntrusive<::NMonitoring::TDynamicCounters>());
        auto sink = pdisk->MakeUringSampleSink();
        auto completionSink = pdisk->MakeUringCompletionSink();
        std::weak_ptr<NPDisk::TDeviceOverestimationAggregator> aggregator = pdisk->Mon.DeviceOverestimationMerged;
        std::weak_ptr<std::atomic<ui64>> generation = pdisk->Mon.DeviceIoCompletionGeneration;
        pdisk.Reset();
        UNIT_ASSERT(!aggregator.expired());
        UNIT_ASSERT(!generation.expired());
        NPDisk::TDeviceIoSample sample;
        sample.Size = 4096;
        sample.SubmitCycles = 1;
        sample.CompleteCycles = 2;
        sink(sample);
        UNIT_ASSERT_VALUES_EQUAL(aggregator.lock()->ComputeAndReset(0).SampleCount, 1);
        completionSink();
        UNIT_ASSERT_VALUES_EQUAL(generation.lock()->load(std::memory_order_relaxed), 1u);
        sink = {};
        UNIT_ASSERT(aggregator.expired());
        UNIT_ASSERT(!generation.expired());
        completionSink = {};
        UNIT_ASSERT(generation.expired());
    }

    Y_UNIT_TEST(TestSharedUringRouterFailureNotification) {
        TTestActorRuntimeBase runtime;
        runtime.Initialize();
        const TActorId recipient = runtime.AllocateEdgeActor();

        auto pCtx = std::make_shared<NPDisk::TPDiskCtx>(runtime.GetActorSystem(0), 12345, recipient);
        auto cfg = MakeIntrusive<TPDiskConfig>("", ui64{12345}, ui32{12345},
            TPDiskCategory(NPDisk::DEVICE_TYPE_ROT, 0).GetRaw());
        auto counters = MakeIntrusive<::NMonitoring::TDynamicCounters>();
        auto pDisk = MakeHolder<NPDisk::TPDisk>(pCtx, cfg, counters);

        pDisk->CheckSharedUringRouter();
        UNIT_ASSERT(runtime.CaptureMailboxEvents(recipient.Hint(), recipient.NodeId()).empty());

        // No worker or I/O is started, so this also works without kernel io_uring support.
        pDisk->SharedUringRouter = std::make_shared<NPDisk::TUringRouter>(TFileHandle{}, pCtx->ActorSystem);
        pDisk->SharedUringRouter->StopAsync(true);
        UNIT_ASSERT(pDisk->SharedUringRouter->IsBroken());
        for (ui32 i = 0; i < 3; ++i) {
            pDisk->CheckSharedUringRouter();
        }

        auto events = runtime.CaptureMailboxEvents(recipient.Hint(), recipient.NodeId());
        UNIT_ASSERT_VALUES_EQUAL(events.size(), 1);
        UNIT_ASSERT_VALUES_EQUAL(events.front()->GetTypeRewrite(), NPDisk::TEvDeviceError::EventType);
        UNIT_ASSERT_VALUES_EQUAL(events.front()->Get<NPDisk::TEvDeviceError>()->Info,
            "shared TUringRouter entered broken state");

        pDisk->CheckSharedUringRouter();
        UNIT_ASSERT(runtime.CaptureMailboxEvents(recipient.Hint(), recipient.NodeId()).empty());
    }
#endif

    Y_UNIT_TEST(TestThatEveryValueOfEStateEnumKeepsItIntegerValue) {
        ////////////////////////////////////////////////////////////////////////////////////////////////////////////////
        // Warning!
        // Kikimr Admins use Integer values of EState in their scripts!
        ////////////////////////////////////////////////////////////////////////////////////////////////////////////////
        UNIT_ASSERT(NKikimrBlobStorage::TPDiskState::Initial == 0);
        UNIT_ASSERT(NKikimrBlobStorage::TPDiskState::InitialFormatRead == 1);
        UNIT_ASSERT(NKikimrBlobStorage::TPDiskState::InitialFormatReadError == 2);
        UNIT_ASSERT(NKikimrBlobStorage::TPDiskState::InitialSysLogRead == 3);
        UNIT_ASSERT(NKikimrBlobStorage::TPDiskState::InitialSysLogReadError == 4);
        UNIT_ASSERT(NKikimrBlobStorage::TPDiskState::InitialSysLogParseError == 5);
        UNIT_ASSERT(NKikimrBlobStorage::TPDiskState::InitialCommonLogRead == 6);
        UNIT_ASSERT(NKikimrBlobStorage::TPDiskState::InitialCommonLogReadError == 7);
        UNIT_ASSERT(NKikimrBlobStorage::TPDiskState::InitialCommonLogParseError == 8);
        UNIT_ASSERT(NKikimrBlobStorage::TPDiskState::CommonLoggerInitError == 9);
        UNIT_ASSERT(NKikimrBlobStorage::TPDiskState::Normal == 10);
        UNIT_ASSERT(NKikimrBlobStorage::TPDiskState::OpenFileError == 11);
        UNIT_ASSERT(NKikimrBlobStorage::TPDiskState::ChunkQuotaError == 12);
        UNIT_ASSERT(NKikimrBlobStorage::TPDiskState::DeviceIoError == 13);
        UNIT_ASSERT(NKikimrBlobStorage::TPDiskState::Stopped == 14);
    }

    Y_UNIT_TEST(TestPDiskActorErrorState) {
        TActorTestContext::TSettings settings{};
        settings.IsBad = true;
        TActorTestContext testCtx(settings);

        const TVDiskID vDiskID(0, 1, 0, 0, 0);
        testCtx.TestResponse<NPDisk::TEvYardInitResult>(
                NActors::NewEvent<NPDisk::TEvYardInit>(1, vDiskID, testCtx.TestCtx.PDiskGuid),
                NKikimrProto::CORRUPTED);
        testCtx.TestResponse<NPDisk::TEvCheckSpaceResult>(
                NActors::NewEvent<NPDisk::TEvCheckSpace>(1, 1),
                NKikimrProto::CORRUPTED);
        testCtx.TestResponse<NPDisk::TEvLogResult>(
                NActors::NewEvent<NPDisk::TEvLog>(1, 1, 0, TRcBuf(TString()), TLsnSeg(1, 1), nullptr),
                NKikimrProto::CORRUPTED);
        testCtx.TestResponse<NPDisk::TEvReadLogResult>(
                NActors::NewEvent<NPDisk::TEvReadLog>(1, 1, NPDisk::TLogPosition{0, 0}),
                NKikimrProto::CORRUPTED);

        testCtx.TestResponse<NPDisk::TEvChunkWriteResult>(
                NActors::NewEvent<NPDisk::TEvChunkWrite>(1, 1, 1, 0, nullptr, nullptr, false, 1),
                NKikimrProto::CORRUPTED);
        testCtx.TestResponse<NPDisk::TEvChunkReadResult>(
                NActors::NewEvent<NPDisk::TEvChunkRead>(1, 1, 17, 0, 4096, 1, nullptr),
                NKikimrProto::CORRUPTED);
        testCtx.TestResponse<NPDisk::TEvHarakiriResult>(
                NActors::NewEvent<NPDisk::TEvHarakiri>(1, 1),
                NKikimrProto::CORRUPTED);
        testCtx.TestResponse<NPDisk::TEvSlayResult>(
                NActors::NewEvent<NPDisk::TEvSlay>(vDiskID, 1, 1, 1),
                NKikimrProto::CORRUPTED);
        testCtx.TestResponse<NPDisk::TEvChunkReserveResult>(
                NActors::NewEvent<NPDisk::TEvChunkReserve>(1, 1, 3),
                NKikimrProto::CORRUPTED);
        testCtx.TestResponse<NPDisk::TEvYardControlResult>(
                NActors::NewEvent<NPDisk::TEvYardControl>(NPDisk::TEvYardControl::ActionPause, nullptr),
                NKikimrProto::CORRUPTED);
        testCtx.TestResponse<NPDisk::TEvYardResizeResult>(
                NActors::NewEvent<NPDisk::TEvYardResize>(1, 1, 1),
                NKikimrProto::CORRUPTED);
        testCtx.TestResponse<NPDisk::TEvChangeExpectedSlotCountResult>(
                NActors::NewEvent<NPDisk::TEvChangeExpectedSlotCount>(1, 1u),
                NKikimrProto::CORRUPTED);

        testCtx.Send(new NActors::TEvents::TEvPoisonPill());
    }

    Y_UNIT_TEST(TestPDiskActorPDiskStopStart) {
        for (bool encryption: {true, false}) {
            TActorTestContext::TSettings settings{};
            settings.EnableFormatAndMetadataEncryption = encryption;
            settings.EnableSectorEncryption = encryption;
            TActorTestContext testCtx(settings);

            const TVDiskID vDiskID(0, 1, 0, 0, 0);
            testCtx.TestResponse<NPDisk::TEvYardInitResult>(
                    NActors::NewEvent<NPDisk::TEvYardInit>(2, vDiskID, testCtx.TestCtx.PDiskGuid),
                    NKikimrProto::OK);
            testCtx.TestResponse<NPDisk::TEvYardControlResult>(
                    NActors::NewEvent<NPDisk::TEvYardControl>(NPDisk::TEvYardControl::PDiskStop, nullptr),
                    NKikimrProto::OK);
            testCtx.TestResponse<NPDisk::TEvYardInitResult>(
                    NActors::NewEvent<NPDisk::TEvYardInit>(3, vDiskID, testCtx.TestCtx.PDiskGuid),
                    NKikimrProto::CORRUPTED);
            testCtx.TestResponse<NPDisk::TEvYardControlResult>(
                    NActors::NewEvent<NPDisk::TEvYardControl>(NPDisk::TEvYardControl::PDiskStart, reinterpret_cast<void*>(&testCtx.MainKey)),
                    NKikimrProto::OK);
            testCtx.TestResponse<NPDisk::TEvYardInitResult>(
                    NActors::NewEvent<NPDisk::TEvYardInit>(3, vDiskID, testCtx.TestCtx.PDiskGuid),
                    NKikimrProto::OK);

            testCtx.Send(new NActors::TEvents::TEvPoisonPill());
        }
    }

    Y_UNIT_TEST(TestPDiskActorPDiskStopBroken) {
        for (bool encryption: {true, false}) {
            TActorTestContext::TSettings settings{};
            settings.EnableFormatAndMetadataEncryption = encryption;
            settings.EnableSectorEncryption = encryption;
            TActorTestContext testCtx(settings);

            testCtx.GetRuntime()->WaitFor("Block device start", [&] {
                return testCtx.SafeRunOnPDisk([&] (auto* pdisk) {
                    // Check that the PDisk is up
                    return pdisk->BlockDevice->IsGood();
                });
            });

            testCtx.Send(NActors::NewEvent<NPDisk::TEvDeviceError>("test"));

            // This doesn't stop the PDisk, it will be stopped by TEvDeviceError some time in the future
            testCtx.TestResponse<NPDisk::TEvYardControlResult>(
                    NActors::NewEvent<NPDisk::TEvYardControl>(NPDisk::TEvYardControl::PDiskStop, nullptr),
                    NKikimrProto::CORRUPTED);

            testCtx.GetRuntime()->WaitFor("Block device stop", [&] {
                return testCtx.SafeRunOnPDisk([&] (auto* pdisk) {
                    // Check that the PDisk is stopped
                    return !pdisk->BlockDevice->IsGood();
                });
            });

            testCtx.Send(new NActors::TEvents::TEvPoisonPill());
        }
    }

    Y_UNIT_TEST(TestPDiskActorPDiskStopUninitialized) {
        for (bool encryption: {true, false}) {
            TActorTestContext::TSettings settings{};
            settings.EnableFormatAndMetadataEncryption = encryption;
            settings.EnableSectorEncryption = encryption;
            TActorTestContext testCtx(settings);

            testCtx.TestResponse<NPDisk::TEvYardControlResult>(
                    NActors::NewEvent<NPDisk::TEvYardControl>(NPDisk::TEvYardControl::PDiskStop, nullptr),
                    NKikimrProto::OK);

            testCtx.Send(new NActors::TEvents::TEvPoisonPill());
        }
    }

    Y_UNIT_TEST(TestChunkWriteRelease) {
        for (ui32 i = 0; i < 16; ++i) {
            TestChunkWriteReleaseRun(true);
        }
    }

    Y_UNIT_TEST(TestChunkWriteReleaseNoEncryption) {
        for (ui32 i = 0; i < 16; ++i) {
            TestChunkWriteReleaseRun(false);
        }
    }

    Y_UNIT_TEST(TestPDiskOwnerRecreation) {
        for (bool encryption: {true, false}) {
            TActorTestContext::TSettings settings{};
            settings.EnableFormatAndMetadataEncryption = encryption;
            settings.EnableSectorEncryption = encryption;
            TActorTestContext testCtx(settings);

            const TVDiskID vDiskID(0, 1, 0, 0, 0);
            for (ui32 i = 2; i < 2000; ++i) {
                const auto evInitRes = testCtx.TestResponse<NPDisk::TEvYardInitResult>(
                        NActors::NewEvent<NPDisk::TEvYardInit>(i, vDiskID, testCtx.TestCtx.PDiskGuid),
                        NKikimrProto::OK);

                testCtx.TestResponse<NPDisk::TEvSlayResult>(
                        NActors::NewEvent<NPDisk::TEvSlay>(vDiskID, evInitRes->PDiskParams->OwnerRound + 1, 0, 0),
                        NKikimrProto::OK);
            }
        }
    }

    Y_UNIT_TEST(TestPDiskOwnerRecreationWithStableOwner) {
        for (bool encryption: {true, false}) {
            TActorTestContext::TSettings settings{};
            settings.EnableFormatAndMetadataEncryption = encryption;
            settings.EnableSectorEncryption = encryption;
            TActorTestContext testCtx(settings);

            // Create "stable" owner, who will be alive during all test
            ui32 i = 2;
            const TVDiskID vDiskID_stable(0, 1, 0, 0, 0);
            testCtx.TestResponse<NPDisk::TEvYardInitResult>(
                    NActors::NewEvent<NPDisk::TEvYardInit>(i++, vDiskID_stable, testCtx.TestCtx.PDiskGuid),
                    NKikimrProto::OK);

            const TVDiskID vDiskID(1, 1, 0, 0, 0);
            for (; i < 2000; ++i) {
                const auto evInitRes = testCtx.TestResponse<NPDisk::TEvYardInitResult>(
                        NActors::NewEvent<NPDisk::TEvYardInit>(i, vDiskID, testCtx.TestCtx.PDiskGuid),
                        NKikimrProto::OK);

                testCtx.TestResponse<NPDisk::TEvSlayResult>(
                        NActors::NewEvent<NPDisk::TEvSlay>(vDiskID, evInitRes->PDiskParams->OwnerRound + 1, 0, 0),
                        NKikimrProto::OK);
            }
        }
    }

    Y_UNIT_TEST(TestPDiskManyOwnersInitiation) {
        for (bool encryption: {true, false}) {
            TActorTestContext::TSettings settings{};
            settings.EnableFormatAndMetadataEncryption = encryption;
            settings.EnableSectorEncryption = encryption;
            TActorTestContext testCtx(settings);

            TVector<TVDiskIDOwnerRound> goodIds;
            ui64 badIdsCount = 0;

            for (int i = 2; i < 2000; ++i) {
                const TVDiskID vDiskID(i, 1, 0, 0, 0);
                if (badIdsCount == 0) {
                    testCtx.Send(NActors::NewEvent<NPDisk::TEvYardInit>(i, vDiskID, testCtx.TestCtx.PDiskGuid));
                    const auto evInitRes = testCtx.Recv<NPDisk::TEvYardInitResult>();
                    if (evInitRes->Status == NKikimrProto::OK) {
                        goodIds.push_back({vDiskID, evInitRes->PDiskParams->OwnerRound});
                    } else {
                        ++badIdsCount;
                    }
                } else {
                    const auto evInitRes = testCtx.TestResponse<NPDisk::TEvYardInitResult>(
                            NActors::NewEvent<NPDisk::TEvYardInit>(i, vDiskID, testCtx.TestCtx.PDiskGuid),
                            NKikimrProto::ERROR);
                    ++badIdsCount;
                }
            }

            RecreateOwner(testCtx, goodIds.front());

            UNIT_ASSERT(badIdsCount > 0 && goodIds.size() > 0);
            for (auto v : goodIds) {
                testCtx.TestResponse<NPDisk::TEvSlayResult>(
                        NActors::NewEvent<NPDisk::TEvSlay>(v.VDiskID, v.OwnerRound + 1, 0, 0),
                        NKikimrProto::OK);
            }
        }
    }


    // the test is supposed to be fast enough to be used with a lot of different configuration parameters
    void BasicTest(TActorTestContext& testCtx, TVDiskMock& mock) {
        for (ui32 restarts = 0; restarts < 2; restarts++) {
            mock.InitFull();
            const int logsSent = 100;
            for (int i = 0; i < logsSent; ++i) {
                mock.SendEvLogSync();
                mock.ReserveChunk();
                mock.CommitReservedChunks();
            }

            mock.Init(); // asserts owned chunks
            UNIT_ASSERT(mock.ReadLog() == mock.OwnedLogRecords());

            mock.DeleteCommitedChunks();
            mock.CutLogAllButOne();
            mock.Init(); // asserts log is cut and no chunks owned
            testCtx.RestartPDiskSync();
        }
    }

    Y_UNIT_TEST(TestVDiskMock) {
        for (bool encryption: {true, false}) {
            TActorTestContext::TSettings settings{};
            settings.EnableFormatAndMetadataEncryption = encryption;
            settings.EnableSectorEncryption = encryption;
            TActorTestContext testCtx(settings);

            TVDiskMock mock(&testCtx);
            BasicTest(testCtx, mock);
        }
    }

    Y_UNIT_TEST(TestRealFile) {
        for (bool encryption: {true, false}) {
            TActorTestContext::TSettings settings{};
            settings.EnableFormatAndMetadataEncryption = encryption;
            settings.EnableSectorEncryption = encryption;
            settings.UseSectorMap = false;
            TActorTestContext testCtx(settings);

            TVDiskMock mock(&testCtx);

            BasicTest(testCtx, mock);
        }
    }

    Y_UNIT_TEST(TestLogWriteReadWithRestarts) {
        for (bool encryption: {true, false}) {
            TActorTestContext::TSettings settings{};
            settings.EnableFormatAndMetadataEncryption = encryption;
            settings.EnableSectorEncryption = encryption;
            TActorTestContext testCtx(settings);

            TVDiskMock vdisk(&testCtx, true);
            vdisk.InitFull();

            for (ui32 i = 0; i < 1000; ++i) {
                vdisk.SendEvLogSync(12346);
                if (i % 17 == 16) {
                    vdisk.InitFull();
                }
                if (i % 117 == 116) {
                    testCtx.RestartPDiskSync();
                    vdisk.InitFull();
                }
            }
        }
    }

    // Test to reproduce bug from KIKIMR-10192
    Y_UNIT_TEST(TestLogSpliceNonceJump) {
        for (bool encryption: {true, false}) {
            TActorTestContext testCtx({
                .IsBad = false,
                .DiskSize = 1ull << 30,
                .ChunkSize = 1ull * (1 << 20),
                .SmallDisk = true,
                .EnableFormatAndMetadataEncryption = encryption,
                .EnableSectorEncryption = encryption,
            });
            TVDiskMock sporadicVDisk(&testCtx);
            TVDiskMock intensiveVDisk(&testCtx);

            sporadicVDisk.InitFull(); // writes log into logChunk# 1
            intensiveVDisk.InitFull();

            sporadicVDisk.SendEvLogSync();

            for (ui32 i = 0; i < 5; i++) {
                do {
                    intensiveVDisk.SendEvLogSync(1024);
                } while (!testCtx.GetPDisk()->CommonLogger->OnFirstSectorInChunk());
            }
            // expect log chunks list looks like 1 -> 2 -> ... -> 6 (empty)

            testCtx.RestartPDiskSync(); // writes NonceJump
            UNIT_ASSERT_C(testCtx.GetPDisk()->CommonLogger->SectorIdx == 1, "To reproduce bug nonce jump record"
                    " should be written in chunk's first sector");
            sporadicVDisk.InitFull(); // sends EvLog into chunk with recently written nonce jump
            intensiveVDisk.InitFull();

            {
                // initiate log splicing, expect transition to be
                // 1 -> 2 -> ... -> 6
                NPDisk::TPDisk *pdisk = testCtx.GetPDisk();
                UNIT_ASSERT(pdisk->LogChunks.size() == 6);
                intensiveVDisk.CutLogAllButOne();
                // 1 -> 6
                pdisk->PDiskThread.StopSync();
                while (pdisk->LogChunks.size() != 2) {
                    pdisk->Update();
                }
            }

            testCtx.RestartPDiskSync();
            intensiveVDisk.Init();
            UNIT_ASSERT_VALUES_EQUAL(intensiveVDisk.ReadLog(), intensiveVDisk.OwnedLogRecords());
            sporadicVDisk.Init();
            UNIT_ASSERT_VALUES_EQUAL(sporadicVDisk.ReadLog(), sporadicVDisk.OwnedLogRecords());

            testCtx.Send(new NActors::TEvents::TEvPoisonPill());
        }
    }

    // Test to reproduce bug with multiple chunk splices from
    Y_UNIT_TEST(TestMultipleLogSpliceNonceJump) {
        for (bool encryption: {true, false}) {
            TActorTestContext testCtx({
                .IsBad = false,
                .DiskSize = 1ull << 30,
                .ChunkSize = 1ull * (1 << 20),
                .SmallDisk = true,
                .EnableFormatAndMetadataEncryption = encryption,
                .EnableSectorEncryption = encryption,
            });
            TVDiskMock sporadicVDisk(&testCtx);
            TVDiskMock moderateVDisk(&testCtx);
            TVDiskMock intensiveVDisk(&testCtx);

            sporadicVDisk.InitFull(); // writes log into logChunk# 1
            moderateVDisk.InitFull(); // writes log into logChunk# 1
            intensiveVDisk.InitFull();

            sporadicVDisk.SendEvLogSync();

            for (ui32 i = 0; i < 8; i++) {
                bool alreadyWriteThisChunk = false;
                do {
                    if (1 <= i && i <= 4 && !alreadyWriteThisChunk) {
                        alreadyWriteThisChunk = true;
                        moderateVDisk.SendEvLogSync(1024);
                    } else {
                        intensiveVDisk.SendEvLogSync(1024);
                    }
                } while (!testCtx.GetPDisk()->CommonLogger->OnFirstSectorInChunk());
            }
            // expect log chunks list looks like 1 -> 2 -> ... -> 9 (empty)

            testCtx.RestartPDiskSync(); // writes NonceJump
            UNIT_ASSERT_C(testCtx.GetPDisk()->CommonLogger->SectorIdx == 1, "To reproduce bug nonce jump record"
                    " should be written in chunk's first sector");
            sporadicVDisk.InitFull(); // sends EvLog into chunk with recently written nonce jump
            moderateVDisk.InitFull();
            intensiveVDisk.InitFull();

            {
                // initiate log splicing, expect transition to be
                // 1 -> 2 -> ... -> 9
                NPDisk::TPDisk *pdisk = testCtx.GetPDisk();
                UNIT_ASSERT_C(pdisk->LogChunks.size() == 9, pdisk->LogChunks.size());
                intensiveVDisk.CutLogAllButOne();
                // 1 -> 2 -> 3 -> 4 -> 5 -> 9
                pdisk->PDiskThread.StopSync();
                while (pdisk->LogChunks.size() != 6 || pdisk->IsLogChunksReleaseInflight) {
                    pdisk->Update();
                }
            }

            testCtx.RestartPDiskSync();
            moderateVDisk.Init();
            {
                // initiate log splicing, expect transition to be
                // 1 -> 2 -> 3 -> 4 -> 5 -> 9
                NPDisk::TPDisk *pdisk = testCtx.GetPDisk();
                UNIT_ASSERT(pdisk->LogChunks.size() == 6);
                moderateVDisk.CutLogAllButOne();
                // 1 -> 9
                pdisk->PDiskThread.StopSync();
                while (pdisk->LogChunks.size() != 2 || pdisk->IsLogChunksReleaseInflight) {
                    pdisk->Update();
                }
            }

            testCtx.RestartPDiskSync();
            intensiveVDisk.Init();
            UNIT_ASSERT_VALUES_EQUAL(intensiveVDisk.ReadLog(), intensiveVDisk.OwnedLogRecords());
            moderateVDisk.Init();
            UNIT_ASSERT_VALUES_EQUAL(moderateVDisk.ReadLog(), moderateVDisk.OwnedLogRecords());
            sporadicVDisk.Init();
            UNIT_ASSERT_VALUES_EQUAL(sporadicVDisk.ReadLog(), sporadicVDisk.OwnedLogRecords());

            testCtx.Send(new NActors::TEvents::TEvPoisonPill());
        }
    }

    Y_UNIT_TEST(TestFakeErrorPDiskManyLogWrite) {
        for (bool encryption: {true, false}) {
            TActorTestContext::TSettings settings{};
            settings.EnableFormatAndMetadataEncryption = encryption;
            settings.EnableSectorEncryption = encryption;
            TActorTestContext testCtx(settings);
            testCtx.TestCtx.SectorMap->IoErrorEveryNthRequests = 1000;

            const TVDiskID vDiskID(0, 1, 0, 0, 0);
            const auto evInitRes = testCtx.TestResponse<NPDisk::TEvYardInitResult>(
                    NActors::NewEvent<NPDisk::TEvYardInit>(2, vDiskID, testCtx.TestCtx.PDiskGuid),
                    NKikimrProto::OK);

            ui32 errors = 0;
            ui32 lsn = 2;
            for (ui32 i = 0; i < 10'000; ++i) {
                testCtx.Send(NActors::NewEvent<NPDisk::TEvLog>(evInitRes->PDiskParams->Owner, evInitRes->PDiskParams->OwnerRound, 0,
                            TRcBuf(TString("abc")), TLsnSeg(lsn, lsn), nullptr));
                ++lsn;
                const auto logRes = testCtx.Recv<NPDisk::TEvLogResult>();
                if (logRes->Status != NKikimrProto::OK) {
                    ++errors;
                } else {
                    UNIT_ASSERT(errors == 0);
                }
            }
            UNIT_ASSERT(errors > 0);
        }
    }

    Y_UNIT_TEST(TestFakeErrorPDiskLogRead) {
        for (bool encryption: {true, false}) {
            TActorTestContext::TSettings settings{};
            settings.EnableFormatAndMetadataEncryption = encryption;
            settings.EnableSectorEncryption = encryption;
            TActorTestContext testCtx(settings);

            TVDiskMock vdisk(&testCtx);
            vdisk.InitFull();

            for (int i = 0; i < 100; i++) {
                vdisk.SendEvLogSync(1024);
            }

            testCtx.RestartPDiskSync();

            vdisk.Init();

            // Make sure there will be read error.
            testCtx.TestCtx.SectorMap->ReadIoErrorEveryNthRequests = 1;

            auto res = vdisk.ReadLog(true);

            // Zero log records should be read.
            UNIT_ASSERT_EQUAL(0, res);

            auto device = testCtx.GetPDisk()->BlockDevice.Get();

            // After unsuccessful log read, pdisk should be shut down.
            UNIT_ASSERT(!device->IsGood());
        }
    }

    Y_UNIT_TEST(TestFakeErrorPDiskSysLogRead) {
        for (bool encryption: {true, false}) {
            TActorTestContext::TSettings settings{};
            settings.EnableFormatAndMetadataEncryption = encryption;
            settings.EnableSectorEncryption = encryption;
            TActorTestContext testCtx(settings);

            TVDiskMock vdisk(&testCtx);
            vdisk.InitFull();

            // Make sure there will be syslog read error.
            testCtx.TestCtx.SectorMap->ReadIoErrorEveryNthRequests = 1;

            testCtx.TestResponse<NPDisk::TEvYardControlResult>(
                    NActors::NewEvent<NPDisk::TEvYardControl>(NPDisk::TEvYardControl::PDiskStop, nullptr),
                    NKikimrProto::OK);

            testCtx.TestResponse<NPDisk::TEvYardControlResult>(
                    NActors::NewEvent<NPDisk::TEvYardControl>(NPDisk::TEvYardControl::PDiskStart, (void*)(&testCtx.MainKey)),
                    NKikimrProto::CORRUPTED);
        }
    }

    Y_UNIT_TEST(TestFakeErrorPDiskManyChunkRead) {
        for (bool encryption: {true, false}) {
            TActorTestContext::TSettings settings{};
            settings.EnableFormatAndMetadataEncryption = encryption;
            settings.EnableSectorEncryption = encryption;
            TActorTestContext testCtx(settings);
            testCtx.TestCtx.SectorMap->ReadIoErrorEveryNthRequests = 100;

            TVDiskMock vdisk(&testCtx);
            vdisk.InitFull();

            vdisk.ReserveChunk();
            vdisk.CommitReservedChunks();
            UNIT_ASSERT(vdisk.Chunks[EChunkState::COMMITTED].size() == 1);
            const ui32 reservedChunk = *vdisk.Chunks[EChunkState::COMMITTED].begin();

            testCtx.TestResponse<NPDisk::TEvChunkWriteResult>(
                    NActors::NewEvent<NPDisk::TEvChunkWrite>(vdisk.PDiskParams->Owner, vdisk.PDiskParams->OwnerRound,
                        reservedChunk, 0, new NPDisk::TEvChunkWrite::TAlignedParts(PrepareData(1024)), nullptr, false, 0),
                    NKikimrProto::OK);

            bool printed = false;
            ui32 errors = 0;
            for (ui32 i = 0; i < 10'000; ++i) {
                testCtx.Send(NActors::NewEvent<NPDisk::TEvChunkRead>(vdisk.PDiskParams->Owner, vdisk.PDiskParams->OwnerRound,
                        reservedChunk, 0, 1024, 0, nullptr));

                const auto res = testCtx.Recv<NPDisk::TEvChunkReadResult>();
                //Ctest << res->ToString() << Endl;
                if (res->Status != NKikimrProto::OK) {
                    if (!printed) {
                        printed = true;
                        Ctest << res->ToString() << Endl;
                    }
                    ++errors;
                }
            }
            UNIT_ASSERT(errors > 0);
            // Check that PDisk is in working state now
            vdisk.InitFull();
        }
    }

    Y_UNIT_TEST(TestFakeErrorPDiskManyChunkWrite) {
        for (bool encryption: {true, false}) {
            TActorTestContext::TSettings settings{};
            settings.EnableFormatAndMetadataEncryption = encryption;
            settings.EnableSectorEncryption = encryption;
            TActorTestContext testCtx(settings);
            testCtx.TestCtx.SectorMap->IoErrorEveryNthRequests = 1000;

            const TVDiskID vDiskID(0, 1, 0, 0, 0);
            const auto evInitRes = testCtx.TestResponse<NPDisk::TEvYardInitResult>(
                    NActors::NewEvent<NPDisk::TEvYardInit>(2, vDiskID, testCtx.TestCtx.PDiskGuid),
                    NKikimrProto::OK);

            const auto evReserveRes = testCtx.TestResponse<NPDisk::TEvChunkReserveResult>(
                    NActors::NewEvent<NPDisk::TEvChunkReserve>(evInitRes->PDiskParams->Owner, evInitRes->PDiskParams->OwnerRound, 1),
                    NKikimrProto::OK);
            UNIT_ASSERT(evReserveRes->ChunkIds.size() == 1);
            const ui32 reservedChunk = evReserveRes->ChunkIds.front();

            ui32 errors = 0;
            bool printed = false;
            for (ui32 i = 0; i < 10'000; ++i) {
                testCtx.Send(NActors::NewEvent<NPDisk::TEvChunkWrite>(evInitRes->PDiskParams->Owner, evInitRes->PDiskParams->OwnerRound,
                        reservedChunk, 0, new NPDisk::TEvChunkWrite::TAlignedParts(PrepareData(1024)), nullptr, false, 0));

                const auto res = testCtx.Recv<NPDisk::TEvChunkWriteResult>();
                //Ctest << res->ToString() << Endl;
                if (res->Status != NKikimrProto::OK) {
                    ++errors;
                    if (!printed) {
                        printed = true;
                        Ctest << res->ToString() << Endl;
                    }
                } else {
                    UNIT_ASSERT(errors == 0);
                }
            }
            UNIT_ASSERT(errors > 0);
        }
    }

    Y_UNIT_TEST(TestSIGSEGVInTUndelivered) {
        for (bool encryption: {true, false}) {
            TActorTestContext::TSettings settings{};
            settings.EnableFormatAndMetadataEncryption = encryption;
            settings.EnableSectorEncryption = encryption;
            TActorTestContext testCtx(settings);
            const TVDiskID vDiskID(0, 1, 0, 0, 0);
            const auto evInitRes = testCtx.TestResponse<NPDisk::TEvYardInitResult>(
                    NActors::NewEvent<NPDisk::TEvYardInit>(2, vDiskID, testCtx.TestCtx.PDiskGuid),
                    NKikimrProto::OK);

            TEvents::TEvUndelivered::TPtr ev = reinterpret_cast<TEventHandle<TEvents::TEvUndelivered>*>(
                IEventHandle::New(
                    testCtx.Sender, testCtx.Sender,
                    new TEvents::TEvUndelivered(0, 0)
                )
            );

            const auto& sender = ev->Sender;
            THolder<NPDisk::TUndelivered> req{testCtx.GetPDisk()->ReqCreator.CreateFromEv<NPDisk::TUndelivered>(ev, sender)};
        }
    }

    Y_UNIT_TEST(PDiskRestart) {
        for (bool encryption: {true, false}) {
            TActorTestContext::TSettings settings{};
            settings.EnableFormatAndMetadataEncryption = encryption;
            settings.EnableSectorEncryption = encryption;
            TActorTestContext testCtx(settings);
            TVDiskMock vdisk(&testCtx);
            vdisk.InitFull();
            vdisk.SendEvLogSync();

            testCtx.GracefulPDiskRestart();

            vdisk.InitFull();
            vdisk.SendEvLogSync();
        }
    }

    Y_UNIT_TEST(StartWithAllEncryptionDisabled) {
        TActorTestContext::TSettings settings{};
        settings.UseSectorMap = false;

        TActorTestContext testCtx(settings);
        {
            auto cfg = testCtx.GetPDiskConfig();
            cfg->FeatureFlags.SetEnablePDiskDataEncryption(false);
            cfg->EnableFormatAndMetadataEncryption = false;
            testCtx.UpdateConfigRecreatePDisk(cfg, true);
        }

        TVDiskMock vdisk(&testCtx);
        vdisk.InitFull();

        vdisk.ReserveChunk();
        vdisk.CommitReservedChunks();
        UNIT_ASSERT_VALUES_EQUAL(vdisk.Chunks[EChunkState::COMMITTED].size(), 1);
        const ui32 chunk = *vdisk.Chunks[EChunkState::COMMITTED].begin();
        vdisk.SendEvLogSync();

        const TString writeData = PrepareData(4096);
        testCtx.TestResponse<NPDisk::TEvChunkWriteResult>(
                NActors::NewEvent<NPDisk::TEvChunkWrite>(vdisk.PDiskParams->Owner, vdisk.PDiskParams->OwnerRound,
                    chunk, 0, new NPDisk::TEvChunkWrite::TAlignedParts(TString(writeData)), nullptr, false, 0),
                NKikimrProto::OK);

        testCtx.RestartPDiskSync();

        vdisk.InitFull();

        const auto readRes = testCtx.TestResponse<NPDisk::TEvChunkReadResult>(
                NActors::NewEvent<NPDisk::TEvChunkRead>(vdisk.PDiskParams->Owner, vdisk.PDiskParams->OwnerRound,
                    chunk, 0, writeData.size(), 0, nullptr),
                NKikimrProto::OK);
        UNIT_ASSERT_VALUES_EQUAL(readRes->Data.ToString(), writeData);
    }

    void AfterObliterateShouldNotReadLog(bool enableFormatAndMetadataEncryption) {
        // regression test for #31337
        const TString expectedLogData = PrepareData(12346);
        TActorTestContext::TSettings settings{};
        settings.UseSectorMap = true;
        settings.InitiallyZeroed = true;
        settings.ChunkSize = NPDisk::SmallDiskMaximumChunkSize;
        settings.DiskSize = (ui64)settings.ChunkSize * 50;
        settings.SmallDisk = true;
        settings.EnableFormatAndMetadataEncryption = enableFormatAndMetadataEncryption;
        settings.EnableSectorEncryption = false;
        settings.NonceRandNum = 13;

        TActorTestContext testCtx(settings);

        {
            TVDiskMock vdisk(&testCtx);
            vdisk.InitFull();
            vdisk.SendEvLogSync(12346);

            vdisk.Init();
            bool foundExpected = false;
            const ui64 logRecordsRead = vdisk.ReadLog(false, [&](const NPDisk::TLogRecord& rec) {
                if (rec.Data.size() == expectedLogData.size()) {
                    const TString data = TRcBuf(rec.Data).ExtractUnderlyingContainerOrCopy<TString>();
                    if (data == expectedLogData) {
                        foundExpected = true;
                    }
                }
            });
            UNIT_ASSERT(logRecordsRead > 0);
            UNIT_ASSERT(foundExpected);
        }

        {
            const ui64 formatBytes = NPDisk::FormatSectorSize * NPDisk::ReplicationFactor;
            const ui64 obliterateSectors = formatBytes /  NPDisk::NSectorMap::SECTOR_SIZE;
            testCtx.TestCtx.SectorMap->ZeroInit(obliterateSectors);

            // finally restart: disk must be clean/empty
            testCtx.RestartPDiskSync();

            TVDiskMock vdisk(&testCtx);
            vdisk.Init();
            const ui64 logRecordsRead = vdisk.ReadLog();
            UNIT_ASSERT_VALUES_EQUAL(logRecordsRead, 0UL);

            // if the old log is still readable, startup randomizes nonces by ForceLogNonceDiff
            const auto [nonceLog, nonceLogDiff] = testCtx.SafeRunOnPDisk([&](NPDisk::TPDisk* pdisk) {
                return std::pair{
                    pdisk->SysLogRecord.Nonces.Value[NPDisk::NonceLog],
                    pdisk->ForceLogNonceDiff.Value[NPDisk::NonceLog],
                };
            });

            const ui64 initialNonce = 1;
            ui64 nonceDelta = nonceLogDiff + 1 + *settings.NonceRandNum % nonceLogDiff;
            ui64 expectedNonce = initialNonce + nonceDelta + 1;
            UNIT_ASSERT_VALUES_EQUAL(nonceLog, expectedNonce);
        }
    }

    Y_UNIT_TEST(AfterObliterateShouldNotReadLog) {
        AfterObliterateShouldNotReadLog(true);
    }

    Y_UNIT_TEST(AfterObliterateShouldNotReadLogNoEncryption) {
        AfterObliterateShouldNotReadLog(false);
    }

    void AfterObliterateDontReuseOldChunkData(bool enableFormatAndMetadataEncryption) {
        // regression test for #31337
        const TString writeData = PrepareData(4096);
        const size_t chunkCount = 10;
        TVector<ui32> firstChunks;

        TActorTestContext::TSettings settings{};
        settings.UseSectorMap = true;
        settings.InitiallyZeroed = true;
        settings.ChunkSize = NPDisk::SmallDiskMaximumChunkSize;
        settings.DiskSize = (ui64)settings.ChunkSize * 50;
        settings.SmallDisk = true;
        settings.PlainDataChunks = false;
        settings.EnableFormatAndMetadataEncryption = enableFormatAndMetadataEncryption;
        settings.EnableSectorEncryption = false;
        settings.NonceRandNum = 13;

        TActorTestContext testCtx(settings);

        {
            TVDiskMock vdisk(&testCtx);
            vdisk.InitFull();

            // here we write unencrypted data
            for (ui32 i = 0; i < chunkCount; ++i) {
                vdisk.ReserveChunk();
            }
            vdisk.CommitReservedChunks();
            UNIT_ASSERT_VALUES_EQUAL(vdisk.Chunks[EChunkState::COMMITTED].size(), chunkCount);
            firstChunks.assign(vdisk.Chunks[EChunkState::COMMITTED].begin(), vdisk.Chunks[EChunkState::COMMITTED].end());
            vdisk.SendEvLogSync();

            for (ui32 chunkIdx = 0; chunkIdx < firstChunks.size(); ++chunkIdx) {
                testCtx.TestResponse<NPDisk::TEvChunkWriteResult>(
                        NActors::NewEvent<NPDisk::TEvChunkWrite>(vdisk.PDiskParams->Owner, vdisk.PDiskParams->OwnerRound,
                            firstChunks[chunkIdx], 0, new NPDisk::TEvChunkWrite::TAlignedParts(TString(writeData)), nullptr, false, 0),
                        NKikimrProto::OK);
            }

            // sanity check read
            for (ui32 chunkIdx = 0; chunkIdx < firstChunks.size(); ++chunkIdx) {
                const auto readRes = testCtx.TestResponse<NPDisk::TEvChunkReadResult>(
                    NActors::NewEvent<NPDisk::TEvChunkRead>(vdisk.PDiskParams->Owner, vdisk.PDiskParams->OwnerRound,
                        firstChunks[chunkIdx], 0, writeData.size(), 0, nullptr),
                    std::nullopt);

                if (readRes->Status == NKikimrProto::OK) {
                    UNIT_ASSERT(readRes->Data.IsReadable(0, writeData.size()));
                    UNIT_ASSERT_VALUES_EQUAL(writeData, readRes->Data.ToString());
                }
            }
        }

        // below we want format disk and check there is no way to read old chunks

        {
            // now, we format PDisk via obliterate
            const ui64 formatBytes = NPDisk::FormatSectorSize * NPDisk::ReplicationFactor;
            const ui64 obliterateSectors = formatBytes /  NPDisk::NSectorMap::SECTOR_SIZE;
            testCtx.TestCtx.SectorMap->ZeroInit(obliterateSectors);

            // also we zero log (it's beyond obliteration): with the bug we are fixing,
            // we were able to read the log and advance nonce as it would after regular
            // restart: with nonce advanced we can't read old chunk data. However,
            // it's still legit to have log zeroed (for example after dd'ing).

            ui64 sysLogOffsetBytes = 0;
            ui64 sysLogBytes = 0;
            ui64 chunkSizeBytes = 0;
            TSet<ui32> logChunkIds;
            testCtx.SafeRunOnPDisk([&](auto* pdisk) {
                const auto& format = pdisk->Format;
                sysLogOffsetBytes = format.FirstSysLogSectorIdx() * format.SectorSize;
                sysLogBytes = format.SysLogSectorCount * NPDisk::ReplicationFactor * format.SectorSize;
                chunkSizeBytes = format.ChunkSize;
                for (const auto& chunk : pdisk->LogChunks) {
                    logChunkIds.insert(chunk.ChunkIdx);
                }
                logChunkIds.insert(pdisk->SysLogRecord.LogHeadChunkIdx);
            });
            auto zeroRange = [&](ui64 offsetBytes, ui64 sizeBytes) {
                if (sizeBytes == 0) {
                    return;
                }
                const ui64 sectorSize = NPDisk::NSectorMap::SECTOR_SIZE;
                const ui64 alignedSize = (sizeBytes + sectorSize - 1) / sectorSize * sectorSize;
                NPDisk::TAlignedData zero(alignedSize);
                memset(zero.Get(), 0, alignedSize);
                testCtx.TestCtx.SectorMap->Write(zero.Get(), alignedSize, offsetBytes);
            };
            zeroRange(sysLogOffsetBytes, sysLogBytes);
            for (ui32 chunkIdx : logChunkIds) {
                zeroRange(chunkSizeBytes * chunkIdx, chunkSizeBytes);
            }

            // finally restart: disk must be clean/empty
            testCtx.RestartPDiskSync();

            // reserve chunks as we did before (but don't write to chunks)
            TVDiskMock vdisk(&testCtx);
            vdisk.InitFull();
            for (ui32 i = 0; i < chunkCount; ++i) {
                vdisk.ReserveChunk();
            }
            vdisk.CommitReservedChunks();
            UNIT_ASSERT_VALUES_EQUAL(vdisk.Chunks[EChunkState::COMMITTED].size(), chunkCount);
            TVector<ui32> newChunks(vdisk.Chunks[EChunkState::COMMITTED].begin(), vdisk.Chunks[EChunkState::COMMITTED].end());

            // note, chunk ids in firstChunks and newChunks might slightly differ,
            // but it is OK to check both

            // firstChunks
            for (ui32 chunkIdx = 0; chunkIdx < firstChunks.size(); ++chunkIdx) {
                const auto readRes = testCtx.TestResponse<NPDisk::TEvChunkReadResult>(
                        NActors::NewEvent<NPDisk::TEvChunkRead>(vdisk.PDiskParams->Owner, vdisk.PDiskParams->OwnerRound,
                            firstChunks[chunkIdx], 0, writeData.size(), 0, nullptr),
                        std::nullopt);

                if (readRes->Status == NKikimrProto::OK) {
                    UNIT_ASSERT(!readRes->Data.IsReadable(0, writeData.size()));
                }
            }

            // newChunks
            for (ui32 chunkIdx = 0; chunkIdx < newChunks.size(); ++chunkIdx) {
                const auto readRes = testCtx.TestResponse<NPDisk::TEvChunkReadResult>(
                        NActors::NewEvent<NPDisk::TEvChunkRead>(vdisk.PDiskParams->Owner, vdisk.PDiskParams->OwnerRound,
                            newChunks[chunkIdx], 0, writeData.size(), 0, nullptr),
                        std::nullopt);

                if (readRes->Status == NKikimrProto::OK) {
                    UNIT_ASSERT(!readRes->Data.IsReadable(0, writeData.size()));
                }
            }
        }
    }

    Y_UNIT_TEST(AfterObliterateDontReuseOldChunkData) {
        AfterObliterateDontReuseOldChunkData(true);
    }

    Y_UNIT_TEST(AfterObliterateDontReuseOldChunkDataNoEncryption) {
        AfterObliterateDontReuseOldChunkData(false);
    }

    void ShouldSwitchEncryptionOnOffWithoutReformatting(bool initialEncryption) {
        const TString expectedLogData = PrepareData(12346);
        const TString writeData = PrepareData(4096);

        TVector<ui32> chunkIds;
        size_t expectedLogCount = 0;
        ui32 metadataSeq = 0;
        TString lastMetadata;
        bool hasMetadata = false;

        // we start with a default settings, i.e. sector encryption is on
        TActorTestContext::TSettings settings{};
        settings.UseSectorMap = true;
        settings.InitiallyZeroed = true;
        settings.ChunkSize = NPDisk::SmallDiskMaximumChunkSize;
        settings.DiskSize = (ui64)settings.ChunkSize * 50;
        settings.SmallDisk = true;
        settings.PlainDataChunks = false;
        settings.EnableSectorEncryption = initialEncryption;

        TActorTestContext testCtx(settings);

        // our checker function
        auto verifyVdiskData = [&](TVDiskMock& vdisk, size_t expectedCount) {
            // Re-init to reset HasReadTheWholeLog before verification reads.
            vdisk.Init();
            // sanity log read
            size_t foundExpectedCount = 0;
            const ui64 logRecordsRead = vdisk.ReadLog(false, [&](const NPDisk::TLogRecord& rec) {
                if (rec.Data.size() == expectedLogData.size()) {
                    const TString data = TRcBuf(rec.Data).ExtractUnderlyingContainerOrCopy<TString>();
                    if (data == expectedLogData) {
                        ++foundExpectedCount;
                    }
                }
            });
            UNIT_ASSERT(logRecordsRead > 0);
            UNIT_ASSERT_VALUES_EQUAL(foundExpectedCount, expectedCount);

            // sanity check read chunkdata
            for (ui32 chunkIdx = 0; chunkIdx < chunkIds.size(); ++chunkIdx) {
                const auto readRes = testCtx.TestResponse<NPDisk::TEvChunkReadResult>(
                    NActors::NewEvent<NPDisk::TEvChunkRead>(vdisk.PDiskParams->Owner, vdisk.PDiskParams->OwnerRound,
                        chunkIds[chunkIdx], 0, writeData.size(), 0, nullptr),
                    std::nullopt);

                if (readRes->Status == NKikimrProto::OK) {
                    UNIT_ASSERT(readRes->Data.IsReadable(0, writeData.size()));
                    UNIT_ASSERT_VALUES_EQUAL(writeData, readRes->Data.ToString());
                }
            }
        };

        auto readMetadata = [&]() -> TRcBuf {
            testCtx.Send(NActors::NewEvent<NPDisk::TEvReadMetadata>());
            auto res = testCtx.Recv<NPDisk::TEvReadMetadataResult>();
            UNIT_ASSERT_VALUES_EQUAL(res->Outcome, NPDisk::EPDiskMetadataOutcome::OK);
            return std::move(res->Metadata);
        };

        auto doWritesAndCheck = [&]() {
            TVDiskMock vdisk(&testCtx, true);
            vdisk.InitFull();
            vdisk.SendEvLogSync(12346);
            expectedLogCount = 1;

            vdisk.ReserveChunk();
            vdisk.CommitReservedChunks();

            UNIT_ASSERT_VALUES_EQUAL(vdisk.Chunks[EChunkState::COMMITTED].size(), 1UL);
            chunkIds.assign(vdisk.Chunks[EChunkState::COMMITTED].begin(), vdisk.Chunks[EChunkState::COMMITTED].end());
            vdisk.SendEvLogSync();

            auto lastChunkId = chunkIds.back();

            testCtx.TestResponse<NPDisk::TEvChunkWriteResult>(
                    NActors::NewEvent<NPDisk::TEvChunkWrite>(vdisk.PDiskParams->Owner, vdisk.PDiskParams->OwnerRound,
                        lastChunkId, 0, new NPDisk::TEvChunkWrite::TAlignedParts(TString(writeData)), nullptr, false, 0),
                    NKikimrProto::OK);

            verifyVdiskData(vdisk, expectedLogCount);

            if (hasMetadata) {
                const TString metadata = TRcBuf(readMetadata()).ExtractUnderlyingContainerOrCopy<TString>();
                UNIT_ASSERT_VALUES_EQUAL(metadata, lastMetadata);
            }

            const TString newMetadata = TStringBuilder() << "metadata-" << metadataSeq++;
            testCtx.Send(NActors::NewEvent<NPDisk::TEvWriteMetadata>(TRcBuf(newMetadata)));
            auto writeRes = testCtx.Recv<NPDisk::TEvWriteMetadataResult>();
            UNIT_ASSERT_VALUES_EQUAL(writeRes->Outcome, NPDisk::EPDiskMetadataOutcome::OK);

            const TString readBack = TRcBuf(readMetadata()).ExtractUnderlyingContainerOrCopy<TString>();
            UNIT_ASSERT_VALUES_EQUAL(readBack, newMetadata);
            lastMetadata = newMetadata;
            hasMetadata = true;
        };

        auto restartPDisk = [&](bool enableSectorEncryption) {
            auto cfg = testCtx.GetPDiskConfig();
            cfg->FeatureFlags.SetEnablePDiskDataEncryption(enableSectorEncryption);
            testCtx.RestartPDiskSync();
        };

        // encryption is on
        doWritesAndCheck();

        // off
        restartPDisk(false);
        doWritesAndCheck();

        // on
        restartPDisk(true);
        doWritesAndCheck();

        // off
        restartPDisk(false);
        doWritesAndCheck();

        // on
        restartPDisk(true);
        doWritesAndCheck();
    }

    Y_UNIT_TEST(SectorEncryptionOnOffEncryptedInitially) {
        ShouldSwitchEncryptionOnOffWithoutReformatting(true);
    }

    Y_UNIT_TEST(SectorEncryptionOnOffNonEncryptedInitially) {
        ShouldSwitchEncryptionOnOffWithoutReformatting(false);
    }

    // Each phase owns a separate runtime; destroy it before reopening or obliterating the file.
    struct TMetadataPDiskPhase {
        std::shared_ptr<NPDisk::TIoContextFactoryOSS> IoContext = std::make_shared<NPDisk::TIoContextFactoryOSS>();
        TTestActorRuntime Runtime{1, 1, true};
        TActorId Sender;
        TActorId PDisk;

        TMetadataPDiskPhase(const TString& path, ui64 guid, bool metadataOnly, bool encryption) {
            auto appData = MakeHolder<TAppData>(0, 0, 0, 0, TMap<TString, ui32>(), nullptr, nullptr, nullptr, nullptr);
            appData->IoContextFactory = IoContext.get();
            Runtime.SetLogBackend(CreateNullBackend());
            Runtime.Initialize(TTestActorRuntime::TEgg{appData.Release(), nullptr, {}, {}, {}});
            Sender = Runtime.AllocateEdgeActor();
            auto cfg = MakeIntrusive<TPDiskConfig>(path, guid, ui32(1), ui64(0));
            cfg->MetadataOnly = metadataOnly;
            cfg->EnableFormatAndMetadataEncryption = encryption;
            cfg->ChunkSize = NPDisk::SmallDiskMaximumChunkSize;
            cfg->FeatureFlags.SetEnableSmallDiskOptimization(true);
            cfg->FeatureFlags.SetEnablePDiskLogForSmallDisks(false);
            cfg->GetDriveDataSwitch = NKikimrBlobStorage::TPDiskConfig::DoNotTouch;
            cfg->WriteCacheSwitch = NKikimrBlobStorage::TPDiskConfig::DoNotTouch;
            const NPDisk::TMainKey mainKey{
                .Keys = {NPDisk::YdbDefaultPDiskSequence},
                .IsInitialized = true,
            };
            PDisk = Runtime.Register(CreatePDisk(cfg, mainKey, MakeIntrusive<::NMonitoring::TDynamicCounters>()));
        }
    };

    using EMetadataOutcome = NPDisk::EPDiskMetadataOutcome;

    void ExpectMetadataWriteResult(TTestActorRuntime& runtime, TActorId sender, EMetadataOutcome outcome,
            bool conditionFailed = false) {
        const auto result = runtime.GrabEdgeEvent<NPDisk::TEvWriteMetadataResult>(sender, TDuration::Seconds(10));
        UNIT_ASSERT(result);
        UNIT_ASSERT_VALUES_EQUAL(result->Get()->Outcome, outcome);
        UNIT_ASSERT_VALUES_EQUAL(result->Get()->ConditionFailed, conditionFailed);
    }

    void ExpectMetadataValue(TTestActorRuntime& runtime, TActorId sender, TStringBuf expected) {
        const auto read = runtime.GrabEdgeEvent<NPDisk::TEvReadMetadataResult>(sender, TDuration::Seconds(10));
        UNIT_ASSERT(read);
        UNIT_ASSERT_VALUES_EQUAL(read->Get()->Outcome, EMetadataOutcome::OK);
        UNIT_ASSERT_VALUES_EQUAL(TStringBuf(read->Get()->Metadata), expected);
    }

    Y_UNIT_TEST(ReadOnlyPDiskRejectsMetadataWrites) {
        for (const bool mock : {false, true}) {
            TActorTestContext ctx({.UsePDiskMock = mock});
            auto& runtime = *ctx.GetRuntime();
            ctx.GetPDisk();
            const TString original = "original";
            ctx.Send(NActors::NewEvent<NPDisk::TEvWriteMetadata>(TRcBuf(original)));
            ExpectMetadataWriteResult(runtime, ctx.Sender, EMetadataOutcome::OK);

            if (mock) {
                auto cfg = MakeIntrusive<TPDiskConfig>(ctx.TestCtx.PDiskGuid, 1u, ui64{0});
                cfg->ReadOnly = true;
                ctx.Send(NActors::NewEvent<TEvBlobStorage::TEvAskWardenRestartPDiskResult>(1, ctx.MainKey, true, cfg));
                UNIT_ASSERT_VALUES_EQUAL(ctx.Recv<TEvBlobStorage::TEvNotifyWardenPDiskRestarted>()->Status, NKikimrProto::OK);
            } else {
                auto cfg = MakeIntrusive<TPDiskConfig>(*ctx.GetPDiskConfig());
                cfg->ReadOnly = true;
                ctx.UpdateConfigRecreatePDisk(cfg);
            }

            ctx.Send(NActors::NewEvent<NPDisk::TEvWriteMetadata>(TRcBuf{}, TRcBuf(original)));
            ExpectMetadataWriteResult(runtime, ctx.Sender, EMetadataOutcome::ERROR);
            ctx.Send(NActors::NewEvent<NPDisk::TEvWriteMetadata>(TRcBuf{}, TRcBuf(TString("different"))));
            ExpectMetadataWriteResult(runtime, ctx.Sender, EMetadataOutcome::ERROR);
            ctx.Send(NActors::NewEvent<NPDisk::TEvWriteMetadata>(TRcBuf{}));
            ExpectMetadataWriteResult(runtime, ctx.Sender, EMetadataOutcome::ERROR);
            ctx.Send(NActors::NewEvent<NPDisk::TEvReadMetadata>());
            ExpectMetadataValue(runtime, ctx.Sender, original);
        }
    }

    Y_UNIT_TEST(MetadataCompareAndSwapOrdersWriters) {
        for (const bool mock : {false, true}) {
            TActorTestContext ctx({.UsePDiskMock = mock});
            ctx.GetPDisk();
            auto& runtime = *ctx.GetRuntime();
            const TString oldRecord("vote\0A", 6);
            const TString newRecord("vote\0B", 6);

            ctx.Send(NActors::NewEvent<NPDisk::TEvWriteMetadata>(TRcBuf(oldRecord), TRcBuf{}));
            ExpectMetadataWriteResult(runtime, ctx.Sender, EMetadataOutcome::OK);
            if (!mock) {
                ctx.TestResponse<NPDisk::TEvYardControlResult>(
                    NActors::NewEvent<NPDisk::TEvYardControl>(NPDisk::TEvYardControl::ActionPause, nullptr), NKikimrProto::OK);
            }
            const auto allowsOld = [](const TRcBuf* current) { return current && TStringBuf(*current).EndsWith("A"); };
            ctx.Send(NActors::NewEvent<NPDisk::TEvWriteMetadata>(TRcBuf(newRecord), TRcBuf(oldRecord), allowsOld));
            ctx.Send(NActors::NewEvent<NPDisk::TEvWriteMetadata>(TRcBuf(TString("stale")), TRcBuf(oldRecord)));
            ctx.Send(NActors::NewEvent<NPDisk::TEvWriteMetadata>(TRcBuf(TString("stale")), std::nullopt, allowsOld));
            ctx.Send(NActors::NewEvent<NPDisk::TEvReadMetadata>());
            if (!mock) {
                ctx.TestResponse<NPDisk::TEvYardControlResult>(
                    NActors::NewEvent<NPDisk::TEvYardControl>(NPDisk::TEvYardControl::ActionResume, nullptr), NKikimrProto::OK);
            }
            ExpectMetadataWriteResult(runtime, ctx.Sender, EMetadataOutcome::OK);
            ExpectMetadataWriteResult(runtime, ctx.Sender, EMetadataOutcome::ERROR, true);
            ExpectMetadataWriteResult(runtime, ctx.Sender, EMetadataOutcome::ERROR, true);
            ExpectMetadataValue(runtime, ctx.Sender, newRecord);

            if (!mock) {
                ctx.RestartPDiskSync();
            }
            ctx.Send(NActors::NewEvent<NPDisk::TEvWriteMetadata>(TRcBuf(TString("late")), TRcBuf(oldRecord)));
            ExpectMetadataWriteResult(runtime, ctx.Sender, EMetadataOutcome::ERROR, true);
            ctx.Send(NActors::NewEvent<NPDisk::TEvReadMetadata>());
            ExpectMetadataValue(runtime, ctx.Sender, newRecord);
            ctx.Send(NActors::NewEvent<NPDisk::TEvWriteMetadata>(TRcBuf{}));
            ExpectMetadataWriteResult(runtime, ctx.Sender, EMetadataOutcome::OK);
            ctx.Send(NActors::NewEvent<NPDisk::TEvWriteMetadata>(TRcBuf(newRecord), TRcBuf{}));
            ExpectMetadataWriteResult(runtime, ctx.Sender, EMetadataOutcome::OK);
        }
    }

    Y_UNIT_TEST(MetadataCompareAndSwapAfterWriteError) {
        TActorTestContext ctx({});
        ctx.GetPDisk();
        auto& runtime = *ctx.GetRuntime();
        auto cas = [&](const TString& expected, const TString& value) {
            ctx.Send(NActors::NewEvent<NPDisk::TEvWriteMetadata>(TRcBuf(value), TRcBuf(expected)));
        };
        cas("", "current");
        ExpectMetadataWriteResult(runtime, ctx.Sender, EMetadataOutcome::OK);

        auto& completionError = ctx.TestCtx.SectorMap->IoErrorEveryNthRequests;
        completionError = 1;
        cas("current", "attempted");
        ExpectMetadataWriteResult(runtime, ctx.Sender, EMetadataOutcome::ERROR);
        completionError = 0;
        auto& readError = ctx.TestCtx.SectorMap->ReadIoErrorEveryNthRequests;
        readError = 1;
        cas("current", "next");
        ExpectMetadataWriteResult(runtime, ctx.Sender, EMetadataOutcome::ERROR);
        readError = 0;
        const auto expectsCurrent = [](const TRcBuf* data) { return data && TStringBuf(*data) == "current"; };
        ctx.Send(NActors::NewEvent<NPDisk::TEvWriteMetadata>(TRcBuf(TString("stale")), std::nullopt, expectsCurrent));
        ExpectMetadataWriteResult(runtime, ctx.Sender, EMetadataOutcome::ERROR, true);
        ctx.Send(NActors::NewEvent<NPDisk::TEvReadMetadata>());
        ExpectMetadataValue(runtime, ctx.Sender, "attempted");
        const auto expectsAttempted = [](const TRcBuf* data) { return data && TStringBuf(*data) == "attempted"; };
        ctx.Send(NActors::NewEvent<NPDisk::TEvWriteMetadata>(TRcBuf(TString("next")), std::nullopt, expectsAttempted));
        ExpectMetadataWriteResult(runtime, ctx.Sender, EMetadataOutcome::OK);
        ctx.RestartPDiskSync();
        ctx.Send(NActors::NewEvent<NPDisk::TEvReadMetadata>());
        ExpectMetadataValue(runtime, ctx.Sender, "next");
    }

    Y_UNIT_TEST(MetadataRescanAfterWriteErrorBeforePersistence) {
        TActorTestContext ctx({});
        auto* pdisk = ctx.GetPDisk();
        auto& runtime = *ctx.GetRuntime();
        ctx.Send(NActors::NewEvent<NPDisk::TEvWriteMetadata>(TRcBuf(TString("current"))));
        ExpectMetadataWriteResult(runtime, ctx.Sender, EMetadataOutcome::OK);

        auto& map = *ctx.TestCtx.SectorMap;
        const auto setWriteErrors = [&](bool enabled) {
            pdisk->SectorMapWriteErrorProbability = enabled ? 1'000'000'000 : 0;
            const auto deadline = TMonotonic::Now() + TDuration::Seconds(10);
            while (map.GetFailureProbabilities()->WriteErrorProbability.load() != double(enabled)) {
                UNIT_ASSERT(TMonotonic::Now() < deadline);
                Sleep(TDuration::MilliSeconds(10));
            }
        };
        setWriteErrors(true);
        ctx.Send(NActors::NewEvent<NPDisk::TEvWriteMetadata>(TRcBuf(TString("attempted")), TRcBuf(TString("current"))));
        ExpectMetadataWriteResult(runtime, ctx.Sender, EMetadataOutcome::ERROR);
        setWriteErrors(false);
        ctx.Send(NActors::NewEvent<NPDisk::TEvWriteMetadata>(TRcBuf(TString("next")), TRcBuf(TString("current"))));
        ExpectMetadataWriteResult(runtime, ctx.Sender, EMetadataOutcome::OK);
        ctx.Send(NActors::NewEvent<NPDisk::TEvReadMetadata>());
        ExpectMetadataValue(runtime, ctx.Sender, "next");
    }

    Y_UNIT_TEST(ConfirmedMetadataWriteSupersedesFailedWrite) {
        TActorTestContext ctx({});
        ctx.GetPDisk();
        auto& runtime = *ctx.GetRuntime();
        ctx.Send(NActors::NewEvent<NPDisk::TEvWriteMetadata>(TRcBuf(TString("initial"))));
        ExpectMetadataWriteResult(runtime, ctx.Sender, EMetadataOutcome::OK);
        auto& writeError = ctx.TestCtx.SectorMap->IoErrorEveryNthRequests;
        writeError = 1;
        ctx.Send(NActors::NewEvent<NPDisk::TEvWriteMetadata>(TRcBuf(TString("ambiguous"))));
        ExpectMetadataWriteResult(runtime, ctx.Sender, EMetadataOutcome::ERROR);
        writeError = 0;
        ctx.Send(NActors::NewEvent<NPDisk::TEvWriteMetadata>(TRcBuf(TString("repair"))));
        ExpectMetadataWriteResult(runtime, ctx.Sender, EMetadataOutcome::OK);
        ctx.Send(NActors::NewEvent<NPDisk::TEvWriteMetadata>(TRcBuf(TString("next")), TRcBuf(TString("repair"))));
        ExpectMetadataWriteResult(runtime, ctx.Sender, EMetadataOutcome::OK);
        ctx.RestartPDiskSync();
        ctx.Send(NActors::NewEvent<NPDisk::TEvReadMetadata>());
        ExpectMetadataValue(runtime, ctx.Sender, "next");
    }

    Y_UNIT_TEST(MetadataCompareAndSwapOnUnformattedDisk) {
        TTestContext ctx(false, TTestContext::EDiskMode::DM_NONE, 8_MB);
        const TString latest = "new promise";
        for (const bool restart : {false, true}) {
            TMetadataPDiskPhase disk(ctx.Path, 0, true, true);
            const TString value = restart ? "stale" : latest;
            disk.Runtime.Send(IEventHandle::New(disk.PDisk, disk.Sender,
                NActors::NewEvent<NPDisk::TEvWriteMetadata>(TRcBuf(value), TRcBuf{})));
            ExpectMetadataWriteResult(disk.Runtime, disk.Sender,
                restart ? EMetadataOutcome::ERROR : EMetadataOutcome::OK, restart);
            disk.Runtime.Send(IEventHandle::New(disk.PDisk, disk.Sender, NActors::NewEvent<NPDisk::TEvReadMetadata>()));
            ExpectMetadataValue(disk.Runtime, disk.Sender, latest);
        }
    }

    Y_UNIT_TEST(MetadataQueueContinuesAfterCapacityError) {
        for (const bool metadataOnly : {true, false}) {
            TTestContext ctx(false, TTestContext::EDiskMode::DM_NONE, metadataOnly ? 8_MB : 1_GB);
            TMetadataPDiskPhase disk(ctx.Path, metadataOnly ? 0 : 12345, metadataOnly, true);
            auto send = [&](IEventBase* request) {
                disk.Runtime.Send(IEventHandle::New(disk.PDisk, disk.Sender, request));
            };
            send(NActors::NewEvent<NPDisk::TEvReadMetadata>());
            const auto initial = disk.Runtime.GrabEdgeEvent<NPDisk::TEvReadMetadataResult>(disk.Sender, TDuration::Seconds(10));
            UNIT_ASSERT(initial);
            UNIT_ASSERT_VALUES_EQUAL(initial->Get()->Outcome, EMetadataOutcome::NO_METADATA);
            UNIT_ASSERT_VALUES_EQUAL(initial->Get()->PDiskGuid.has_value(), !metadataOnly);

            send(NActors::NewEvent<NPDisk::TEvWriteMetadata>(TRcBuf(TString("first"))));
            send(NActors::NewEvent<NPDisk::TEvWriteMetadata>(TRcBuf(TString(metadataOnly ? 8_MB : 64_MB, 'x')), TRcBuf(TString("first"))));
            send(NActors::NewEvent<NPDisk::TEvWriteMetadata>(TRcBuf(TString("after")), TRcBuf(TString("first"))));
            send(NActors::NewEvent<NPDisk::TEvReadMetadata>());

            ExpectMetadataWriteResult(disk.Runtime, disk.Sender, EMetadataOutcome::OK);
            const auto failed = disk.Runtime.GrabEdgeEvent<NPDisk::TEvWriteMetadataResult>(disk.Sender, TDuration::Seconds(10));
            UNIT_ASSERT(failed);
            UNIT_ASSERT_VALUES_EQUAL(failed->Get()->Outcome, EMetadataOutcome::ERROR);
            UNIT_ASSERT(!failed->Get()->ConditionFailed);
            UNIT_ASSERT(failed->Get()->CurrentOnCapacityError);
            UNIT_ASSERT_VALUES_EQUAL(TStringBuf(*failed->Get()->CurrentOnCapacityError), "first");
            ExpectMetadataWriteResult(disk.Runtime, disk.Sender, EMetadataOutcome::OK);
            ExpectMetadataValue(disk.Runtime, disk.Sender, "after");
        }
    }

    Y_UNIT_TEST(MetadataRetryConfirmsIdenticalRecordOnFullDisk) {
        for (const bool metadataOnly : {true, false}) {
            TTestContext ctx(false, TTestContext::EDiskMode::DM_NONE, metadataOnly ? 8_MB : 1_GB);
            const ui64 guid = metadataOnly ? 0 : 12345;
            const TString data(metadataOnly ? 5_MB : 40_MB, 'x');
            {
                TMetadataPDiskPhase disk(ctx.Path, guid, metadataOnly, true);
                disk.Runtime.Send(IEventHandle::New(disk.PDisk, disk.Runtime.AllocateEdgeActor(),
                    NActors::NewEvent<NPDisk::TEvWriteMetadata>(TRcBuf(data))));
                disk.Runtime.Send(IEventHandle::New(disk.PDisk, disk.Sender, NActors::NewEvent<NPDisk::TEvReadMetadata>()));
                ExpectMetadataValue(disk.Runtime, disk.Sender, data);
            }

            TMetadataPDiskPhase disk(ctx.Path, guid, metadataOnly, true);
            const auto retry = [&](const TString& value, NPDisk::TMetadataWriteGuard guard) {
                disk.Runtime.Send(IEventHandle::New(disk.PDisk, disk.Sender,
                    NActors::NewEvent<NPDisk::TEvWriteMetadata>(TRcBuf(value), std::nullopt, guard)));
            };
            const auto allow = [](const TRcBuf*) { return true; };
            TString different = data;
            different.back() = 'y';
            retry(different, allow);
            const auto full = disk.Runtime.GrabEdgeEvent<NPDisk::TEvWriteMetadataResult>(disk.Sender, TDuration::Seconds(10));
            UNIT_ASSERT(full && full->Get()->Outcome == EMetadataOutcome::ERROR && full->Get()->CurrentOnCapacityError);
            UNIT_ASSERT(TStringBuf(*full->Get()->CurrentOnCapacityError) == data);
            retry(data, [](const TRcBuf*) { return false; });
            ExpectMetadataWriteResult(disk.Runtime, disk.Sender, EMetadataOutcome::ERROR, true);
            retry(data, allow);
            ExpectMetadataWriteResult(disk.Runtime, disk.Sender, EMetadataOutcome::OK);
        }
    }

    void UnformattedMetadataSurvivesRestartAndFormatting(bool encryption) {
        // A real file rejects reads extending beyond EOF; a sector map would hide them.
        TTestContext testCtx(false, TTestContext::EDiskMode::DM_NONE, 1_GB);
        const TString metadata = PrepareData(5000);
        enum class EPhase { Write, Read, Format };
        for (const auto phase : {EPhase::Write, EPhase::Read, EPhase::Format}) {
            const bool metadataOnly = phase != EPhase::Format;
            TMetadataPDiskPhase fixture(testCtx.Path, ui64(metadataOnly ? 0 : 12345), metadataOnly, encryption);
            auto& runtime = fixture.Runtime;
            const auto sender = fixture.Sender;
            const auto pdisk = fixture.PDisk;

            if (phase == EPhase::Write) {
                runtime.Send(IEventHandle::New(pdisk, sender, NActors::NewEvent<NPDisk::TEvWriteMetadata>(TRcBuf(metadata))));
                const auto result = runtime.GrabEdgeEvent<NPDisk::TEvWriteMetadataResult>(sender);
                UNIT_ASSERT_VALUES_EQUAL(result->Get()->Outcome, NPDisk::EPDiskMetadataOutcome::OK);
                UNIT_ASSERT(!result->Get()->PDiskGuid);
            }
            runtime.Send(IEventHandle::New(pdisk, sender, NActors::NewEvent<NPDisk::TEvReadMetadata>()));
            const auto result = runtime.GrabEdgeEvent<NPDisk::TEvReadMetadataResult>(sender);
            UNIT_ASSERT_VALUES_EQUAL(result->Get()->Outcome, NPDisk::EPDiskMetadataOutcome::OK);
            UNIT_ASSERT_VALUES_EQUAL(
                TRcBuf(result->Get()->Metadata).ExtractUnderlyingContainerOrCopy<TString>(), metadata);
            UNIT_ASSERT_VALUES_EQUAL(result->Get()->PDiskGuid.has_value(), !metadataOnly);
        }
    }

    Y_UNIT_TEST(UnformattedMetadataSurvivesRestartAndFormatting) {
        UnformattedMetadataSurvivesRestartAndFormatting(true);
    }

    Y_UNIT_TEST(UnformattedMetadataSurvivesRestartAndFormattingNoEncryption) {
        UnformattedMetadataSurvivesRestartAndFormatting(false);
    }

    std::pair<ui64, ui64> GetOccupiedMetadataSlot(TActorTestContext& ctx) {
        return ctx.SafeRunOnPDisk([](NPDisk::TPDisk* pdisk) -> std::pair<ui64, ui64> {
            for (const auto& [key, state] : pdisk->GetFormattedMeta().Slots) {
                if (state == NPDisk::NMeta::ESlotState::OCCUPIED) {
                    return {pdisk->Format.Offset(key.ChunkIdx, key.OffsetInSectors), ui64(pdisk->Format.ChunkKey)};
                }
            }
            Y_ABORT("missing occupied metadata slot");
        });
    }

    Y_UNIT_TEST(ConditionalMetadataWriteRejectsChangedHeaderOnReread) {
        TActorTestContext ctx({});
        ctx.GetPDisk();
        auto& runtime = *ctx.GetRuntime();
        ctx.Send(NActors::NewEvent<NPDisk::TEvWriteMetadata>(TRcBuf(TString("first"))));
        ExpectMetadataWriteResult(runtime, ctx.Sender, EMetadataOutcome::OK);
        const ui64 offset = GetOccupiedMetadataSlot(ctx).first;
        auto& map = *ctx.TestCtx.SectorMap;
        map.ReplaySectorOnMultiSectorRead = offset;

        ctx.Send(NActors::NewEvent<NPDisk::TEvWriteMetadata>(TRcBuf(TString("second"))));
        ExpectMetadataWriteResult(runtime, ctx.Sender, EMetadataOutcome::OK);
        const TString latest(2 * NPDisk::NSectorMap::SECTOR_SIZE, 'x');
        ctx.Send(NActors::NewEvent<NPDisk::TEvWriteMetadata>(TRcBuf(latest)));
        ExpectMetadataWriteResult(runtime, ctx.Sender, EMetadataOutcome::OK);
        UNIT_ASSERT_VALUES_EQUAL(GetOccupiedMetadataSlot(ctx).first, offset);

        ctx.RestartPDiskSync();
        ctx.Send(NActors::NewEvent<NPDisk::TEvReadMetadata>());
        ExpectMetadataValue(runtime, ctx.Sender, "second");
        UNIT_ASSERT_GT(map.EmulatedReadReplays.load(), 0);
        ctx.Send(NActors::NewEvent<NPDisk::TEvWriteMetadata>(TRcBuf(TString("stale")), TRcBuf(TString("second"))));
        ExpectMetadataWriteResult(runtime, ctx.Sender, EMetadataOutcome::ERROR);

        map.ReplaySectorOnMultiSectorRead = Max<ui64>();
        ctx.RestartPDiskSync();
        ctx.Send(NActors::NewEvent<NPDisk::TEvReadMetadata>());
        ExpectMetadataValue(runtime, ctx.Sender, latest);
    }

    Y_UNIT_TEST(ConditionalMetadataWriteAfterOlderDataCorruption) {
        TActorTestContext ctx({.EnableFormatAndMetadataEncryption = false});
        ctx.GetPDisk();
        auto& runtime = *ctx.GetRuntime();
        ctx.Send(NActors::NewEvent<NPDisk::TEvWriteMetadata>(TRcBuf(TString("old"))));
        ExpectMetadataWriteResult(runtime, ctx.Sender, EMetadataOutcome::OK);
        const ui64 offset = GetOccupiedMetadataSlot(ctx).first;
        ctx.Send(NActors::NewEvent<NPDisk::TEvWriteMetadata>(TRcBuf(TString("current"))));
        ExpectMetadataWriteResult(runtime, ctx.Sender, EMetadataOutcome::OK);

        auto& map = *ctx.TestCtx.SectorMap;
        std::array<ui8, NPDisk::NSectorMap::SECTOR_SIZE> sector;
        UNIT_ASSERT(map.Read(sector.data(), sector.size(), offset));
        sector[sizeof(NPDisk::TMetadataHeader)] ^= 1;
        UNIT_ASSERT(map.Write(sector.data(), sector.size(), offset));
        ctx.RestartPDiskSync();
        ctx.Send(NActors::NewEvent<NPDisk::TEvReadMetadata>());
        ExpectMetadataValue(runtime, ctx.Sender, "current");
        ctx.Send(NActors::NewEvent<NPDisk::TEvWriteMetadata>(TRcBuf(TString("next")), TRcBuf(TString("current"))));
        ExpectMetadataWriteResult(runtime, ctx.Sender, EMetadataOutcome::OK);
    }

    Y_UNIT_TEST(ConditionalMetadataWriteRejectsIncompleteScan) {
        enum class EFault { ReadError, BadDataHash, BadLength };
        for (const auto fault : {EFault::ReadError, EFault::BadDataHash, EFault::BadLength}) {
            TActorTestContext testCtx({.EnableFormatAndMetadataEncryption = false});
            testCtx.GetPDisk();
            for (const char* value : {"old", "new"}) {
                testCtx.Send(NActors::NewEvent<NPDisk::TEvWriteMetadata>(TRcBuf(TString(value))));
                UNIT_ASSERT_VALUES_EQUAL(testCtx.Recv<NPDisk::TEvWriteMetadataResult>()->Outcome, NPDisk::EPDiskMetadataOutcome::OK);
            }

            const auto [newestSlot, chunkKey] = GetOccupiedMetadataSlot(testCtx);
            auto& map = *testCtx.TestCtx.SectorMap;
            std::array<ui8, NPDisk::NSectorMap::SECTOR_SIZE> original;
            UNIT_ASSERT(map.Read(original.data(), original.size(), newestSlot));
            if (fault == EFault::ReadError) {
                map.ReadErrorOffset = newestSlot;
            } else {
                auto damaged = original;
                if (fault == EFault::BadDataHash) {
                    damaged[sizeof(NPDisk::TMetadataHeader)] ^= 1;
                } else {
                    NPDisk::TMetadataHeader header;
                    std::memcpy(&header, damaged.data(), sizeof(header));
                    header.Length = Max<ui32>();
                    header.SetHash(&chunkKey);
                    std::memcpy(damaged.data(), &header, sizeof(header));
                }
                UNIT_ASSERT(map.Write(damaged.data(), damaged.size(), newestSlot));
            }

            testCtx.RestartPDiskSync();
            testCtx.Send(NActors::NewEvent<NPDisk::TEvReadMetadata>());
            const auto read = testCtx.Recv<NPDisk::TEvReadMetadataResult>();
            UNIT_ASSERT_VALUES_EQUAL(read->Outcome, NPDisk::EPDiskMetadataOutcome::OK);
            UNIT_ASSERT_VALUES_EQUAL(TStringBuf(read->Metadata), "old");
            UNIT_ASSERT(read->Uncertain);
            testCtx.Send(NActors::NewEvent<NPDisk::TEvWriteMetadata>(TRcBuf(TString("stale")), TRcBuf(read->Metadata)));
            const auto rejected = testCtx.Recv<NPDisk::TEvWriteMetadataResult>();
            UNIT_ASSERT_VALUES_EQUAL(rejected->Outcome, NPDisk::EPDiskMetadataOutcome::ERROR);
            UNIT_ASSERT(!rejected->ConditionFailed);
            testCtx.Send(NActors::NewEvent<NPDisk::TEvWriteMetadata>(TRcBuf(TString("stale")), std::nullopt,
                [](const TRcBuf*) { return true; }));
            ExpectMetadataWriteResult(*testCtx.GetRuntime(), testCtx.Sender, EMetadataOutcome::ERROR);

            if (fault == EFault::BadDataHash) {
                std::array<ui8, NPDisk::NSectorMap::SECTOR_SIZE> empty{};
                UNIT_ASSERT(map.Write(empty.data(), empty.size(), newestSlot));
                testCtx.Send(NActors::NewEvent<NPDisk::TEvWriteMetadata>(TRcBuf(TString("stale")), TRcBuf(TString("old"))));
                ExpectMetadataWriteResult(*testCtx.GetRuntime(), testCtx.Sender, EMetadataOutcome::ERROR);
            }
            if (fault == EFault::ReadError) {
                map.ReadErrorOffset = Max<ui64>();
            } else {
                UNIT_ASSERT(map.Write(original.data(), original.size(), newestSlot));
            }
            testCtx.Send(NActors::NewEvent<NPDisk::TEvReadMetadata>());
            const auto recovered = testCtx.Recv<NPDisk::TEvReadMetadataResult>();
            UNIT_ASSERT_VALUES_EQUAL(recovered->Outcome, NPDisk::EPDiskMetadataOutcome::OK);
            UNIT_ASSERT_VALUES_EQUAL(TStringBuf(recovered->Metadata), "new");
            UNIT_ASSERT(!recovered->Uncertain);

            if (fault == EFault::ReadError) {
                map.ReadErrorOffset = newestSlot;
                testCtx.RestartPDiskSync();
                auto& runtime = *testCtx.GetRuntime();
                testCtx.Send(NActors::NewEvent<NPDisk::TEvWriteMetadata>(TRcBuf(TString("overwrite"))));
                ExpectMetadataWriteResult(runtime, testCtx.Sender, EMetadataOutcome::OK);
                testCtx.Send(NActors::NewEvent<NPDisk::TEvWriteMetadata>(TRcBuf(TString("unsafe")), TRcBuf(TString("overwrite"))));
                ExpectMetadataWriteResult(runtime, testCtx.Sender, EMetadataOutcome::ERROR);
            }
        }
    }

    Y_UNIT_TEST(MetadataRescanAfterMultipartWrite) {
        for (const bool lastPartWritten : {false, true}) {
            TActorTestContext ctx({.DiskSize = 1_GB, .ChunkSize = 1_MB, .EnableFormatAndMetadataEncryption = false});
            ctx.GetPDisk();
            auto& runtime = *ctx.GetRuntime();
            ctx.Send(NActors::NewEvent<NPDisk::TEvWriteMetadata>(TRcBuf(TString("current"))));
            ExpectMetadataWriteResult(runtime, ctx.Sender, EMetadataOutcome::OK);

            const auto [halfChunk, slots] = ctx.SafeRunOnPDisk([](NPDisk::TPDisk* pdisk) {
                std::vector<ui64> slots;
                for (const auto& [key, state] : pdisk->GetFormattedMeta().Slots) {
                    if (state == NPDisk::NMeta::ESlotState::FREE) {
                        slots.push_back(pdisk->Format.Offset(key.ChunkIdx, key.OffsetInSectors));
                    }
                }
                return std::pair{ui32(pdisk->Format.ChunkSize / 2), std::move(slots)};
            });
            UNIT_ASSERT_GE(slots.size(), 2u);
            auto& map = *ctx.TestCtx.SectorMap;
            std::array<ui8, NPDisk::NSectorMap::SECTOR_SIZE> empty{};
            const ui64 payloadSector = slots[0] + empty.size();
            UNIT_ASSERT(map.Write(empty.data(), empty.size(), payloadSector));
            map.ReplaySectorOnMultiSectorRead = payloadSector;
            map.IoErrorEveryNthRequests = lastPartWritten ? 0 : 1;
            ctx.Send(NActors::NewEvent<NPDisk::TEvWriteMetadata>(TRcBuf(TString(halfChunk, 'x'))));
            ExpectMetadataWriteResult(runtime, ctx.Sender, lastPartWritten ? EMetadataOutcome::OK : EMetadataOutcome::ERROR);
            map.IoErrorEveryNthRequests = 0;
            if (lastPartWritten) {
                ctx.RestartPDiskSync();
            }

            ctx.Send(NActors::NewEvent<NPDisk::TEvReadMetadata>());
            const auto read = ctx.Recv<NPDisk::TEvReadMetadataResult>();
            UNIT_ASSERT_VALUES_EQUAL(read->Outcome, EMetadataOutcome::OK);
            UNIT_ASSERT_VALUES_EQUAL(TStringBuf(read->Metadata), "current");
            UNIT_ASSERT(read->Uncertain);
            UNIT_ASSERT_GT(map.EmulatedReadReplays.load(), 0);

            map.ReplaySectorOnMultiSectorRead = Max<ui64>();
            if (lastPartWritten) {
                UNIT_ASSERT(map.Write(empty.data(), empty.size(), slots[1]));
            }
            ctx.Send(NActors::NewEvent<NPDisk::TEvWriteMetadata>(TRcBuf(TString("next")), TRcBuf(TString("current"))));
            ExpectMetadataWriteResult(runtime, ctx.Sender, lastPartWritten ? EMetadataOutcome::ERROR : EMetadataOutcome::OK);
        }
    }

    Y_UNIT_TEST(UnreadableUnformattedMetadataPreventsAutoformat) {
        TTestContext testCtx(false, TTestContext::EDiskMode::DM_NONE, 1_GB);
        const TString metadata = PrepareData(5000);
        {
            TMetadataPDiskPhase disk(testCtx.Path, 0, true, true);
            disk.Runtime.Send(IEventHandle::New(disk.PDisk, disk.Sender, NActors::NewEvent<NPDisk::TEvWriteMetadata>(TRcBuf(metadata))));
            auto reply = disk.Runtime.GrabEdgeEvent<NPDisk::TEvWriteMetadataResult>(disk.Sender);
            UNIT_ASSERT_VALUES_EQUAL(reply->Get()->Outcome, NPDisk::EPDiskMetadataOutcome::OK);
        }
        auto flipPayloadByte = [&] {
            TFile file(testCtx.Path, OpenExisting | RdWr);
            const ui64 offset = file.GetLength() - 4096;
            char byte;
            UNIT_ASSERT_VALUES_EQUAL(file.Pread(&byte, 1, offset), 1);
            byte ^= 1;
            file.Pwrite(&byte, 1, offset);
            file.Flush();
        };
        flipPayloadByte();
        {
            TMetadataPDiskPhase disk(testCtx.Path, 12345, false, true);
            disk.Runtime.Send(IEventHandle::New(disk.PDisk, disk.Sender, NActors::NewEvent<NPDisk::TEvReadMetadata>()));
            auto reply = disk.Runtime.GrabEdgeEvent<NPDisk::TEvReadMetadataResult>(disk.Sender);
            UNIT_ASSERT_VALUES_EQUAL(reply->Get()->Outcome, NPDisk::EPDiskMetadataOutcome::ERROR);
        }
        flipPayloadByte();
        TMetadataPDiskPhase disk(testCtx.Path, 12345, false, true);
        disk.Runtime.Send(IEventHandle::New(disk.PDisk, disk.Sender, NActors::NewEvent<NPDisk::TEvReadMetadata>()));
        auto reply = disk.Runtime.GrabEdgeEvent<NPDisk::TEvReadMetadataResult>(disk.Sender);
        UNIT_ASSERT_VALUES_EQUAL(reply->Get()->Outcome, NPDisk::EPDiskMetadataOutcome::OK);
        UNIT_ASSERT_VALUES_EQUAL(TStringBuf(reply->Get()->Metadata), metadata);
    }

    Y_UNIT_TEST(ObliterateForgetsEncryptedMetadataAndAllowsNewGuid) {
        TTestContext testCtx(false, TTestContext::EDiskMode::DM_NONE, 1_GB);
        const TString metadata = "old committed distconf configuration";
        enum class EPhase { Write, WrongGuid, Read, Obliterate, Reuse };
        for (const auto phase : {EPhase::Write, EPhase::WrongGuid, EPhase::Read, EPhase::Obliterate, EPhase::Reuse}) {
            // The preceding runtime has stopped and released the file before the actual CLI primitive runs.
            if (phase == EPhase::Obliterate) {
                ObliterateDisk(testCtx.Path);
            }
            const bool metadataOnly = phase == EPhase::Read || phase == EPhase::Obliterate;
            const ui64 guid = phase == EPhase::WrongGuid || phase == EPhase::Reuse ? 67890 : 12345;
            TMetadataPDiskPhase fixture(testCtx.Path, metadataOnly ? 0 : guid, metadataOnly, true);
            auto& runtime = fixture.Runtime;
            const auto sender = fixture.Sender;
            const auto pdisk = fixture.PDisk;

            if (phase == EPhase::WrongGuid) {
                // Reusing the uncleared device is an ordinary disk error, not a process abort or reformat.
                runtime.Send(IEventHandle::New(pdisk, sender,
                    NActors::NewEvent<NPDisk::TEvYardInit>(1, TVDiskID(0, 1, 0, 0, 0), guid, sender)));
                const auto result = runtime.GrabEdgeEvent<NPDisk::TEvYardInitResult>(sender);
                UNIT_ASSERT_VALUES_EQUAL(result->Get()->Status, NKikimrProto::CORRUPTED);
                UNIT_ASSERT_STRING_CONTAINS(result->Get()->ErrorReason, "guid error");
                UNIT_ASSERT_STRING_CONTAINS(result->Get()->ErrorReason, "12345");
                UNIT_ASSERT_STRING_CONTAINS(result->Get()->ErrorReason, "67890");
                continue; // the following read verifies that the old GUID and metadata survived rejection
            }
            if (phase == EPhase::Write) {
                runtime.Send(IEventHandle::New(pdisk, sender, NActors::NewEvent<NPDisk::TEvWriteMetadata>(TRcBuf(metadata))));
                const auto result = runtime.GrabEdgeEvent<NPDisk::TEvWriteMetadataResult>(sender);
                UNIT_ASSERT_VALUES_EQUAL(result->Get()->Outcome, NPDisk::EPDiskMetadataOutcome::OK);
            }
            runtime.Send(IEventHandle::New(pdisk, sender, NActors::NewEvent<NPDisk::TEvReadMetadata>()));
            const auto result = runtime.GrabEdgeEvent<NPDisk::TEvReadMetadataResult>(sender);
            const bool erased = phase == EPhase::Obliterate || phase == EPhase::Reuse;
            UNIT_ASSERT_VALUES_EQUAL(result->Get()->Outcome,
                erased ? NPDisk::EPDiskMetadataOutcome::NO_METADATA : NPDisk::EPDiskMetadataOutcome::OK);
            if (!erased) {
                UNIT_ASSERT_VALUES_EQUAL(
                    TRcBuf(result->Get()->Metadata).ExtractUnderlyingContainerOrCopy<TString>(), metadata);
            }
            if (phase == EPhase::Obliterate) {
                UNIT_ASSERT(!result->Get()->PDiskGuid);
            } else {
                UNIT_ASSERT(result->Get()->PDiskGuid);
                UNIT_ASSERT_VALUES_EQUAL(*result->Get()->PDiskGuid, guid);
            }
        }
    }

    Y_UNIT_TEST(EmptyMetadataIsReportedAsNoMetadata) {
        TActorTestContext testCtx({});
        testCtx.GetPDisk();

        const TString metadata = "metadata";
        testCtx.Send(NActors::NewEvent<NPDisk::TEvWriteMetadata>(TRcBuf(metadata)));
        auto writeResult = testCtx.Recv<NPDisk::TEvWriteMetadataResult>();
        UNIT_ASSERT_VALUES_EQUAL(writeResult->Outcome, NPDisk::EPDiskMetadataOutcome::OK);

        testCtx.Send(NActors::NewEvent<NPDisk::TEvReadMetadata>());
        auto readResult = testCtx.Recv<NPDisk::TEvReadMetadataResult>();
        UNIT_ASSERT_VALUES_EQUAL(readResult->Outcome, NPDisk::EPDiskMetadataOutcome::OK);
        UNIT_ASSERT_VALUES_EQUAL(
            TRcBuf(readResult->Metadata).ExtractUnderlyingContainerOrCopy<TString>(),
            metadata);

        testCtx.Send(NActors::NewEvent<NPDisk::TEvWriteMetadata>(TRcBuf()));
        writeResult = testCtx.Recv<NPDisk::TEvWriteMetadataResult>();
        UNIT_ASSERT_VALUES_EQUAL(writeResult->Outcome, NPDisk::EPDiskMetadataOutcome::OK);

        testCtx.Send(NActors::NewEvent<NPDisk::TEvReadMetadata>());
        readResult = testCtx.Recv<NPDisk::TEvReadMetadataResult>();
        UNIT_ASSERT_VALUES_EQUAL(readResult->Outcome, NPDisk::EPDiskMetadataOutcome::NO_METADATA);

        testCtx.RestartPDiskSync();

        testCtx.Send(NActors::NewEvent<NPDisk::TEvReadMetadata>());
        readResult = testCtx.Recv<NPDisk::TEvReadMetadataResult>();
        UNIT_ASSERT_VALUES_EQUAL(readResult->Outcome, NPDisk::EPDiskMetadataOutcome::NO_METADATA);
    }

    Y_UNIT_TEST(PDiskOwnerSlayRace) {
        for (bool encryption: {true, false}) {
            TActorTestContext::TSettings settings{};
            settings.EnableFormatAndMetadataEncryption = encryption;
            settings.EnableSectorEncryption = encryption;
            TActorTestContext testCtx(settings);
            testCtx.GetPDisk(); // inits pdisk
            TVDiskMock vdisk(&testCtx);

            testCtx.TestResponse<NPDisk::TEvYardControlResult>(
                NActors::NewEvent<NPDisk::TEvYardControl>(NPDisk::TEvYardControl::ActionPause, nullptr),
                NKikimrProto::OK);

            auto* yardInit = NActors::NewEvent<NPDisk::TEvYardInit>(TVDiskMock::OwnerRound.fetch_add(1), vdisk.VDiskID, testCtx.TestCtx.PDiskGuid, testCtx.Sender);
            testCtx.Send(yardInit);
            auto* slay = NActors::NewEvent<NPDisk::TEvSlay>(vdisk.VDiskID, TVDiskMock::OwnerRound.load(), 0, 0);
            testCtx.Send(slay);

            testCtx.TestResponse<NPDisk::TEvYardControlResult>(
                NActors::NewEvent<NPDisk::TEvYardControl>(NPDisk::TEvYardControl::ActionResume, nullptr),
                NKikimrProto::OK);

            auto slayResult = testCtx.Recv<NPDisk::TEvSlayResult>();

            UNIT_ASSERT_VALUES_EQUAL(NKikimrProto::NOTREADY, slayResult->Status);

            testCtx.TestResponse<NPDisk::TEvSlayResult>(
                NActors::NewEvent<NPDisk::TEvSlay>(vdisk.VDiskID, TVDiskMock::OwnerRound.load(), 0, 0),
                NKikimrProto::OK);
        }
    }

    Y_UNIT_TEST(PDiskRestartManyLogWrites) {
        for (bool encryption: {true, false}) {
            TActorTestContext::TSettings settings{};
            settings.EnableFormatAndMetadataEncryption = encryption;
            settings.EnableSectorEncryption = encryption;
            TActorTestContext testCtx(settings);

            const TVDiskID vDiskID(0, 1, 0, 0, 0);
            const auto evInitRes = testCtx.TestResponse<NPDisk::TEvYardInitResult>(
                    NActors::NewEvent<NPDisk::TEvYardInit>(2, vDiskID, testCtx.TestCtx.PDiskGuid),
                    NKikimrProto::OK);

            ui32 lsn = 2;
            TRcBuf logData = TRcBuf(PrepareData(4096));

            for (ui32 i = 0; i < 1000; ++i) {
                testCtx.Send(NActors::NewEvent<NPDisk::TEvLog>(evInitRes->PDiskParams->Owner, evInitRes->PDiskParams->OwnerRound, 0,
                            logData, TLsnSeg(lsn, lsn), nullptr));
                if (i == 100) {
                    testCtx.GracefulPDiskRestart(false);
                }
                if (i == 600) {
                    const auto evInitRes = testCtx.Recv<TEvBlobStorage::TEvNotifyWardenPDiskRestarted>();
                    UNIT_ASSERT_VALUES_EQUAL(NKikimrProto::EReplyStatus::OK, evInitRes->Status);
                }
                ++lsn;
            }

            for (ui32 i = 0; i < 100;) {
                const auto logRes = testCtx.Recv<NPDisk::TEvLogResult>();
                i += logRes->Results.size();
                if (logRes->Status == NKikimrProto::OK) {
                    Ctest << "TEvLogResult status is ok" << Endl;
                } else {
                    Ctest << "TEvLogResult status is error" << Endl;
                }
            }
        }
    }

    Y_UNIT_TEST(CommitDeleteChunks) {
        for (bool encryption: {true, false}) {
            TActorTestContext::TSettings settings{};
            settings.EnableFormatAndMetadataEncryption = encryption;
            settings.EnableSectorEncryption = encryption;
            TActorTestContext testCtx(settings);
            TVDiskMock intensiveVDisk(&testCtx);
            intensiveVDisk.InitFull();
            intensiveVDisk.ReserveChunk();
            intensiveVDisk.ReserveChunk();
            intensiveVDisk.CommitReservedChunks();
            intensiveVDisk.SendEvLogSync();
            intensiveVDisk.DeleteCommitedChunks();
            intensiveVDisk.InitFull();
        }
    }

    // Test to reproduce bug from
    Y_UNIT_TEST(TestLogSpliceChunkReserve) {
        for (bool encryption: {true, false}) {
            TActorTestContext testCtx({
                .IsBad = false,
                .DiskSize = 1ull << 30,
                .ChunkSize = 1ull * (1 << 20),
                .SmallDisk = true,
                .EnableFormatAndMetadataEncryption = encryption,
                .EnableSectorEncryption = encryption,
            });

            TVDiskMock intensiveVDisk(&testCtx);    // idx# 1
            TVDiskMock formerVDisk(&testCtx);       // idx# 2
            TVDiskMock latterVDisk(&testCtx);       // idx# 3
            TVDiskMock fillerVDisk(&testCtx);

            // [1, 2, 3] -> [2] -> [1, 2, 3(+15)] -> [3(-15)] -> [1, 2, 3] -> ... -> [1, 2, 3]
            //
            // latter (owner 3) cuts log
            // [1, 2]  ->   [2] -> [1, 2]         *->            [1, 2]    -> ... -> [1, 2, 3]
            //
            // former (owner 2) cuts log
            // [1]     *->         [1]            *->            [1]       -> ... -> [1, 2, 3]

            intensiveVDisk.InitFull();
            formerVDisk.InitFull();
            latterVDisk.InitFull();
            fillerVDisk.InitFull();


            auto logChunks = [&] () {
                return testCtx.SafeRunOnPDisk([](NPDisk::TPDisk *pdisk) {
                    return pdisk->LogChunks.size();
                });
            };

            const ui32 targetLogChunkCount = 9;
            for (ui32 i = 0; i < targetLogChunkCount - 1; i++) {
                if (i != 1 && i != 3) {
                    intensiveVDisk.SendEvLogSync(16);
                }

                if (i != 3) {
                    formerVDisk.SendEvLogSync(16);
                }

                if (i != 1) {
                    latterVDisk.SendEvLogSync(16);
                }
                if (i == 2) {
                    latterVDisk.ReserveChunk();
                    latterVDisk.CommitReservedChunks();
                }
                if (i == 3) {
                    latterVDisk.DeleteCommitedChunks();
                }

                do {
                    fillerVDisk.SendEvLogSync(16);
                } while (logChunks() != i + 2);
            }

            // To remove obstructing owner in PDisk's Log prints
            fillerVDisk.CutLogAllButOne();

            {
                auto printLog = [&] () {
                    testCtx.SafeRunOnPDisk([](NPDisk::TPDisk *pdisk) {
                        TStringStream out;
                        for (auto& info : pdisk->LogChunks) {
                            out << "[";
                            out << info.ChunkIdx << ": ";
                            for (size_t i = 0; i < info.OwnerLsnRange.size(); ++i) {
                                const NPDisk::TLogChunkInfo::TLsnRange &range = info.OwnerLsnRange[i];
                                if (range.IsPresent) {
                                    out << i << ",";
                                }
                            }
                            out << "]";
                            out << " -> ";
                        }
                        out << Endl;
                        Ctest << out.Str();
                    });
                };

                printLog();

                UNIT_ASSERT_C(logChunks() == targetLogChunkCount, "LogChunks.size()# " << logChunks());

                do {
                    latterVDisk.CutLogAllButOne();
                    printLog();
                    Sleep(TDuration::Seconds(1));
                } while (logChunks() != targetLogChunkCount - 1);
                printLog();

                do {
                    formerVDisk.CutLogAllButOne();
                    printLog();
                    Sleep(TDuration::Seconds(1));
                } while (logChunks() != targetLogChunkCount - 2);
                printLog();

                testCtx.RestartPDiskSync();
            }

            intensiveVDisk.InitFull();
            formerVDisk.InitFull();
            latterVDisk.InitFull();
        }
    }

    Y_UNIT_TEST(SpaceColor) {
        TActorTestContext testCtx{{}};
        TVDiskMock vdisk(&testCtx);

        using TColor = NKikimrBlobStorage::TPDiskSpaceColor;
        for (auto color : {
                    TColor::GREEN,
                    TColor::CYAN,
                    TColor::LIGHT_YELLOW,
                    TColor::YELLOW,
                    TColor::LIGHT_ORANGE,
                    TColor::ORANGE,
                    TColor::RED,
                    //TColor::BLACK,
                } ){
            auto colorName = NKikimrBlobStorage::TPDiskSpaceColor::E_Name(color);
            Cerr << (TStringBuilder() << "- Testing " << colorName << Endl);

            auto pdiskConfig = testCtx.GetPDiskConfig();
            pdiskConfig->SpaceColorBorder = color;
            pdiskConfig->ExpectedSlotCount = 10;
            testCtx.UpdateConfigRecreatePDisk(pdiskConfig);

            vdisk.InitFull();
            auto initialSpace = testCtx.TestResponse<NPDisk::TEvCheckSpaceResult>(
                    NActors::NewEvent<NPDisk::TEvCheckSpace>(vdisk.PDiskParams->Owner, vdisk.PDiskParams->OwnerRound),
                    NKikimrProto::OK);
            UNIT_ASSERT_VALUES_EQUAL(initialSpace->VDiskRawUsage, 0.);
            UNIT_ASSERT_VALUES_EQUAL(initialSpace->PDiskUsage, 0.);

            for (ui32 i = 0; i < initialSpace->TotalChunks + 1; ++i) {
                vdisk.ReserveChunk();
            }
            vdisk.CommitReservedChunks();

            auto resultSpace = testCtx.TestResponse<NPDisk::TEvCheckSpaceResult>(
                    NActors::NewEvent<NPDisk::TEvCheckSpace>(vdisk.PDiskParams->Owner, vdisk.PDiskParams->OwnerRound),
                    NKikimrProto::OK);
            UNIT_ASSERT_VALUES_EQUAL(color, StatusFlagToSpaceColor(resultSpace->StatusFlags));
            UNIT_ASSERT_GT(resultSpace->VDiskRawUsage, 100.);
            vdisk.DeleteCommitedChunks();
        }
    }

    Y_UNIT_TEST(TightSpaceColorsLargeDiskCyanAtThreePercent) {
        using TColor = NKikimrBlobStorage::TPDiskSpaceColor;

        TActorTestContext testCtx({
            .DiskSize = ui64(128) << 20 << 11, // 2048 chunks of 128 MB
            .EnableTightPDiskSpaceColors = true,
        });
        TVDiskMock vdisk(&testCtx);
        vdisk.InitFull();

        auto checkSpace = [&] {
            return testCtx.TestResponse<NPDisk::TEvCheckSpaceResult>(
                NActors::NewEvent<NPDisk::TEvCheckSpace>(vdisk.PDiskParams->Owner, vdisk.PDiskParams->OwnerRound),
                NKikimrProto::OK);
        };

        std::unique_ptr<NPDisk::TEvCheckSpaceResult> space;
        for (int i = 0; i < 100000; ++i) {
            space = checkSpace();
            const auto color = StatusFlagToSpaceColor(space->StatusFlags);
            if (color >= TColor::CYAN) {
                UNIT_ASSERT_VALUES_EQUAL(color, TColor::CYAN);
                UNIT_ASSERT_C(space->NormalizedOccupancy > 0.96 && space->NormalizedOccupancy < 0.985,
                    "occupancy# " << space->NormalizedOccupancy
                    << " expected ~0.97 (3% free), not ~0.87 (13% free)");
                return;
            }
            UNIT_ASSERT_GT(space->FreeChunks, 0);
            ui32 n = 1;
            if (space->NormalizedOccupancy < 0.90 && space->FreeChunks > 16) {
                n = Min<ui32>(32, space->FreeChunks - 16);
            }
            vdisk.ReserveChunk(n);
            vdisk.CommitReservedChunks();
        }
        UNIT_ASSERT_C(false, "never reached CYAN");
    }

    Y_UNIT_TEST(TightSpaceColorsSmallDiskUsesChunkFloors) {
        using TColor = NKikimrBlobStorage::TPDiskSpaceColor;

        TActorTestContext testCtx({
            .DiskSize = 10_GB,
            .SmallDisk = true,
            .EnableTightPDiskSpaceColors = true,
        });
        TVDiskMock vdisk(&testCtx);
        vdisk.InitFull();

        auto checkSpace = [&] {
            return testCtx.TestResponse<NPDisk::TEvCheckSpaceResult>(
                NActors::NewEvent<NPDisk::TEvCheckSpace>(vdisk.PDiskParams->Owner, vdisk.PDiskParams->OwnerRound),
                NKikimrProto::OK);
        };

        std::unique_ptr<NPDisk::TEvCheckSpaceResult> space;
        for (int i = 0; i < 100000; ++i) {
            space = checkSpace();
            const auto color = StatusFlagToSpaceColor(space->StatusFlags);
            if (color >= TColor::CYAN) {
                UNIT_ASSERT_VALUES_EQUAL(color, TColor::CYAN);
                UNIT_ASSERT_C(space->NormalizedOccupancy < 0.95,
                    "occupancy# " << space->NormalizedOccupancy
                    << " small-disk cyan should be the chunk floor, not 3% (~0.97)");
                UNIT_ASSERT_C(space->NormalizedOccupancy > 0.70,
                    "occupancy# " << space->NormalizedOccupancy);
                return;
            }
            UNIT_ASSERT_GT(space->FreeChunks, 0);
            ui32 n = 1;
            if (space->NormalizedOccupancy < 0.70 && space->FreeChunks > 16) {
                n = Min<ui32>(16, space->FreeChunks - 16);
            }
            vdisk.ReserveChunk(n);
            vdisk.CommitReservedChunks();
        }
        UNIT_ASSERT_C(false, "never reached CYAN");
    }

    // TEvChunkReserve::RefuseAtColor lets the caller have PDisk decide, under the same
    // lock that does the allocation, whether the reservation is worth the colour it
    // would cost -- instead of reserving first and discovering from the reply that the
    // colour has already moved.
    Y_UNIT_TEST(ChunkReserveProtectsSystemFromUserAndRecovery) {
        using TColor = NKikimrBlobStorage::TPDiskSpaceColor;
        using TPurpose = NPDisk::EAllocationPurpose;
        TActorTestContext testCtx({.DiskSize = 10_GB, .SmallDisk = true, .EnableTightPDiskSpaceColors = true});
        TVDiskMock vdisk(&testCtx);
        vdisk.InitFull();
        const auto owner = vdisk.PDiskParams->Owner;
        const auto round = vdisk.PDiskParams->OwnerRound;
        TControlWrapper systemReserve(8, 0, 1000000);
        TControlWrapper maintenanceReserve(12, 0, 1000000);
        auto& controls = testCtx.GetRuntime()->GetAppData().Icb->PDiskControls;
        TControlBoard::RegisterSharedControl(systemReserve, controls.SystemReserveChunks);
        TControlBoard::RegisterSharedControl(maintenanceReserve, controls.MaintenanceReserveChunks);
        systemReserve = 8;
        maintenanceReserve = 12;

        const auto space = testCtx.TestResponse<NPDisk::TEvCheckSpaceResult>(
            NActors::NewEvent<NPDisk::TEvCheckSpace>(owner, round), NKikimrProto::OK);
        UNIT_ASSERT(space->Headroom.ToRed > 20);
        TVector<ui32> chunks;
        auto reserve = [&](ui32 count, TPurpose purpose, NKikimrProto::EReplyStatus expected) {
            auto result = testCtx.TestResponse<NPDisk::TEvChunkReserveResult>(NActors::NewEvent<NPDisk::TEvChunkReserve>(
                owner, round, count, purpose == TPurpose::Maintenance, TColor::RED, purpose), expected);
            chunks.insert(chunks.end(), result->ChunkIds.begin(), result->ChunkIds.end());
            return result;
        };
        reserve(space->Headroom.ToRed - 20, TPurpose::User, NKikimrProto::OK);
        reserve(1, TPurpose::User, NKikimrProto::OUT_OF_SPACE);
        reserve(12, TPurpose::Recovery, NKikimrProto::OK);
        reserve(1, TPurpose::Recovery, NKikimrProto::OUT_OF_SPACE);
        // Same VDisk owner and RED cutoff, but SYSTEM can spend its reserve, and maintenance is never held back by
        // it: it is what gives space back.
        reserve(1, TPurpose::System, NKikimrProto::OK);
        reserve(1, TPurpose::Maintenance, NKikimrProto::OK);
        testCtx.TestResponse<NPDisk::TEvChunkForgetResult>(
            NActors::NewEvent<NPDisk::TEvChunkForget>(owner, round, std::move(chunks)), NKikimrProto::OK);
        reserve(1, TPurpose::User, NKikimrProto::OK);
    }

    Y_UNIT_TEST(ChunkReserveRefusesAtColorBound) {
        using TColor = NKikimrBlobStorage::TPDiskSpaceColor;

        TActorTestContext testCtx({
            .DiskSize = 10_GB,
            .SmallDisk = true,
            .EnableTightPDiskSpaceColors = true,
        });
        TVDiskMock vdisk(&testCtx);
        vdisk.InitFull();
        const auto owner = vdisk.PDiskParams->Owner;
        const auto ownerRound = vdisk.PDiskParams->OwnerRound;

        auto reserve = [&](TColor::E bound, NKikimrProto::EReplyStatus expected) {
            return testCtx.TestResponse<NPDisk::TEvChunkReserveResult>(
                NActors::NewEvent<NPDisk::TEvChunkReserve>(owner, ownerRound, 1, false, bound), expected);
        };
        auto reserveDefault = [&](NKikimrProto::EReplyStatus expected) {
            return testCtx.TestResponse<NPDisk::TEvChunkReserveResult>(
                NActors::NewEvent<NPDisk::TEvChunkReserve>(owner, ownerRound, 1), expected);
        };
        auto forget = [&](ui32 chunk) {
            testCtx.TestResponse<NPDisk::TEvChunkForgetResult>(
                NActors::NewEvent<NPDisk::TEvChunkForget>(owner, ownerRound, TVector<ui32>{chunk}), NKikimrProto::OK);
        };

        // The bound is "stay strictly better than this colour", the sense
        // GetHeadroomBelow() uses. On an empty disk the estimate is GREEN, so a GREEN
        // bound can never be satisfied and nothing is taken.
        {
            auto refused = reserve(TColor::GREEN, NKikimrProto::OUT_OF_SPACE);
            UNIT_ASSERT_VALUES_EQUAL(refused->EstimatedColor, TColor::GREEN);
            UNIT_ASSERT(refused->ChunkIds.empty());
            UNIT_ASSERT_C(refused->ErrorReason.Contains("refuseAtColor# GREEN"), refused->ErrorReason);
        }

        // The default bound is BLACK, which reproduces the historical rule exactly: an
        // allocation is refused only when it would black out the disk.
        {
            auto ok = reserveDefault(NKikimrProto::OK);
            UNIT_ASSERT_VALUES_EQUAL(ok->ChunkIds.size(), 1);
            UNIT_ASSERT_VALUES_EQUAL(ok->EstimatedColor, TColor::GREEN);
            forget(ok->ChunkIds.front());
        }

        // Now drive the disk to CYAN and check the bound at a real boundary rather than
        // at the degenerate GREEN one.
        bool reachedCyan = false;
        for (int i = 0; i < 100000 && !reachedCyan; ++i) {
            auto space = testCtx.TestResponse<NPDisk::TEvCheckSpaceResult>(
                NActors::NewEvent<NPDisk::TEvCheckSpace>(owner, ownerRound), NKikimrProto::OK);
            if (StatusFlagToSpaceColor(space->StatusFlags) >= TColor::CYAN) {
                reachedCyan = true;
                break;
            }
            UNIT_ASSERT_GT(space->FreeChunks, 0);
            ui32 n = 1;
            if (space->NormalizedOccupancy < 0.70 && space->FreeChunks > 16) {
                n = Min<ui32>(16, space->FreeChunks - 16);
            }
            vdisk.ReserveChunk(n);
            vdisk.CommitReservedChunks();
        }
        UNIT_ASSERT_C(reachedCyan, "never reached CYAN");

        {
            auto refused = reserve(TColor::CYAN, NKikimrProto::OUT_OF_SPACE);
            UNIT_ASSERT_GE(refused->EstimatedColor, TColor::CYAN);
            UNIT_ASSERT(refused->ChunkIds.empty());
        }
        {
            // Same disk, same instant: only the bound differs.
            auto ok = reserveDefault(NKikimrProto::OK);
            UNIT_ASSERT_VALUES_EQUAL(ok->ChunkIds.size(), 1);
            UNIT_ASSERT_GE(ok->EstimatedColor, TColor::CYAN);
            forget(ok->ChunkIds.front());
        }
    }

    Y_UNIT_TEST(SpaceColorDcbOverride) {
        using TColor = NKikimrBlobStorage::TPDiskSpaceColor;

        TActorTestContext testCtx{{ .EnablePDiskSpaceColorOverride = true }};
        TVDiskMock vdisk(&testCtx, false, testCtx.Sender);
        vdisk.InitFull();

        // Register the node whiteboard service on the test sender so that
        // TEvPDiskStateUpdate messages (carrying PDiskCapacityAlert) are
        // delivered to the test and can be inspected.
        const ui32 firstNodeId = testCtx.GetRuntime()->GetFirstNodeId();
        testCtx.GetRuntime()->SetDispatchTimeout(10 * TDuration::MilliSeconds(testCtx.GetPDiskConfig()->StatisticsUpdateIntervalMs));
        testCtx.GetRuntime()->RegisterService(NNodeWhiteboard::MakeNodeWhiteboardServiceId(firstNodeId), testCtx.Sender);

        auto& appData = testCtx.GetRuntime()->GetAppData();
        const ui32 pdiskId = testCtx.GetPDisk()->PCtx->PDiskId;
        const TString controlName = Sprintf("PDisk_%u_ForcedPDiskSpaceColor", pdiskId);

        auto setColor = [&](i64 color) {
            TAtomic prev = 0;
            appData.Dcb->SetValue(controlName, color, prev);
        };

        auto checkColor = [&](TColor::E expected) {
            auto space = testCtx.TestResponse<NPDisk::TEvCheckSpaceResult>(
                NActors::NewEvent<NPDisk::TEvCheckSpace>(vdisk.PDiskParams->Owner, vdisk.PDiskParams->OwnerRound),
                NKikimrProto::OK);
            UNIT_ASSERT_VALUES_EQUAL(StatusFlagToSpaceColor(space->StatusFlags), expected);
        };

        auto checkPDiskCapacityAlert = [&](TColor::E expected) {
            Cerr << (TStringBuilder() << "... Awaiting TEvPDiskStateUpdate"
                << " PDiskCapacityAlert# " << TColor::E_Name(expected)
                << Endl);
            bool found = false;
            for (int numInspect = 10; numInspect > 0; --numInspect) {
                const auto ev = testCtx.Recv<NNodeWhiteboard::TEvWhiteboard::TEvPDiskStateUpdate>();
                Cerr << (TStringBuilder() << "Got TEvPDiskStateUpdate# " << ev->ToString() << Endl);
                const auto& pdiskInfo = ev->Record;
                if (pdiskInfo.HasPDiskCapacityAlert() && pdiskInfo.GetPDiskCapacityAlert() == expected) {
                    found = true;
                    break;
                }
            }
            UNIT_ASSERT_C(found, "No TEvPDiskStateUpdate with expected PDiskCapacityAlert received");
        };

        auto checkVDiskCapacityAlert = [&](TColor::E expected) {
            Cerr << (TStringBuilder() << "... Awaiting TEvVDiskStateUpdate"
                << " CapacityAlert# " << TColor::E_Name(expected)
                << Endl);
            bool found = false;
            for (int numInspect = 10; numInspect > 0; --numInspect) {
                const auto ev = testCtx.Recv<NNodeWhiteboard::TEvWhiteboard::TEvVDiskStateUpdate>();
                Cerr << (TStringBuilder() << "Got TEvVDiskStateUpdate# " << ev->ToString() << Endl);
                const auto& vdiskInfo = ev->Record;
                if (vdiskInfo.HasCapacityAlert() && vdiskInfo.GetCapacityAlert() == expected) {
                    found = true;
                    break;
                }
            }
            UNIT_ASSERT_C(found, "No TEvVDiskStateUpdate with expected CapacityAlert received");
        };

        auto checkCapacityAlerts = [&](TColor::E expected) {
            testCtx.Send(NActors::NewEvent<TEvents::TEvWakeup>());
            checkPDiskCapacityAlert(expected);
            checkVDiskCapacityAlert(expected);
        };

        checkColor(TColor::GREEN);

        setColor(TColor::YELLOW);
        checkColor(TColor::YELLOW);
        // The PDiskCapacityAlert and VDisk CapacityAlert reported to the
        // whiteboard/UI must also respect the ForcedPDiskSpaceColor ICB
        // override. A single wakeup triggers a whiteboard report that emits
        // both TEvPDiskStateUpdate and TEvVDiskStateUpdate; each check grabs
        // its own event type from the edge, so they don't interfere.
        checkCapacityAlerts(TColor::YELLOW);

        setColor(TColor::RED);
        checkColor(TColor::RED);
        checkCapacityAlerts(TColor::RED);

        setColor(TColor::GREEN);
        checkColor(TColor::GREEN);
        checkCapacityAlerts(TColor::GREEN);

        setColor(0);
        checkColor(TColor::GREEN);
    }

    // Bids go through the queue of the PDisk worker, so a round opened on every cycle of it would call for the next.
    Y_UNIT_TEST(CompactionArbiterOpensRoundOnlyWhenSpaceChanges) {
        using TColor = NKikimrBlobStorage::TPDiskSpaceColor;
        using EArbiter = NPDisk::TEvCompactionArbiter::EKind;
        using EBidder = NPDisk::TEvCompactionBidder::EKind;

        TActorTestContext testCtx{{ .EnablePDiskSpaceColorOverride = true }};
        TVDiskMock vdisk(&testCtx, true);
        vdisk.InitFull();

        auto send = [&](EBidder kind, ui64 roundId) {
            auto ev = NActors::MakeEventUnique<NPDisk::TEvCompactionBidder>(kind, vdisk.PDiskParams->Owner,
                vdisk.PDiskParams->OwnerRound, 0);
            ev->RoundId = roundId;
            testCtx.Send(ev.release());
        };
        auto recv = [&](EArbiter kind) {
            auto ev = testCtx.Recv<NPDisk::TEvCompactionArbiter>();
            UNIT_ASSERT_C(ev->Kind == kind, ev->ToString());
            return ev;
        };
        auto bidNothingAndCheckIdle = [&](ui64 roundId) {
            send(EBidder::Bid, roundId);
            for (ui32 i = 0; i < 10; ++i) { // each response takes a cycle of the worker
                testCtx.TestResponse<NPDisk::TEvCheckSpaceResult>(
                    NActors::NewEvent<NPDisk::TEvCheckSpace>(vdisk.PDiskParams->Owner, vdisk.PDiskParams->OwnerRound),
                    NKikimrProto::OK);
            }
            testCtx.SafeRunOnPDisk([&](NPDisk::TPDisk *pdisk) {
                const auto& arbiter = *pdisk->CompactionArbiter;
                UNIT_ASSERT_C(arbiter.IsPressure() && !arbiter.IsRoundOpen(), arbiter.ToString());
                UNIT_ASSERT_VALUES_EQUAL_C(arbiter.GetRoundId(), roundId, arbiter.ToString());
            });
        };

        send(EBidder::Register, 0);
        UNIT_ASSERT(!recv(EArbiter::Pressure)->Pressure);

        TAtomic prev = 0;
        testCtx.GetRuntime()->GetAppData().Dcb->SetValue(
            Sprintf("PDisk_%u_ForcedPDiskSpaceColor", testCtx.GetPDisk()->PCtx->PDiskId), TColor::YELLOW, prev);
        UNIT_ASSERT(recv(EArbiter::Pressure)->Pressure);
        const ui64 roundId = recv(EArbiter::CallForBids)->RoundId;
        bidNothingAndCheckIdle(roundId);

        vdisk.ReserveChunk();
        UNIT_ASSERT_VALUES_EQUAL(recv(EArbiter::CallForBids)->RoundId, roundId + 1);
        bidNothingAndCheckIdle(roundId + 1);
    }

    // Verifies the UseDeviceOverestimationRatioMerged ICB option:
    //  - it is registered under NKikimrConfig::TImmediateControlsConfig
    //    ("icb->PDiskControls.UseDeviceOverestimationRatioMerged") as soon as
    //    the PDisk actor is bootstrapped;
    //  - it defaults to enabled (1), i.e. the merged (cross-source) metric is
    //    used by default;
    //  - its value can be flipped at runtime (0/1), without a PDisk/cluster
    //    restart, exactly the way an admin would toggle it back to the legacy
    //    algorithm via a console ICB command if the new metric misbehaved.
    Y_UNIT_TEST(UseDeviceOverestimationRatioMergedControlDefaultsToEnabledAndIsToggleable) {
        TActorTestContext testCtx{{}};
        testCtx.GetPDisk(); // inits pdisk, which registers the ICB control

        auto &icb = testCtx.GetRuntime()->GetAppData().Icb;
        auto control = icb->PDiskControls.UseDeviceOverestimationRatioMerged.AtomicLoad();
        UNIT_ASSERT_C(control, "UseDeviceOverestimationRatioMerged control must be registered by PDisk::Initialize");

        // Enabled (merged metric) by default, as required: no operator action
        // needed to get the improved metric.
        UNIT_ASSERT_VALUES_EQUAL(control->Get(), 1);
        UNIT_ASSERT_VALUES_EQUAL(control->GetDefault(), 1);
        UNIT_ASSERT(control->IsDefault());

        // Disabling reverts to the legacy algorithm -- this must be possible
        // without restarting the PDisk/cluster, i.e. purely via the ICB value.
        // This mirrors how a console ICB command (SetFromHtmlRequest under the
        // hood) would toggle the option at runtime.
        control->SetFromHtmlRequest(0);
        UNIT_ASSERT_VALUES_EQUAL(control->Get(), 0);

        // Re-enabling brings back the merged metric, again without a restart.
        control->SetFromHtmlRequest(1);
        UNIT_ASSERT_VALUES_EQUAL(control->Get(), 1);

        // Out-of-range values must be clamped to [0, 1], same as any other
        // boolean-like ICB control (e.g. SemiStrictSpaceIsolation's bounds).
        control->SetFromHtmlRequest(5);
        UNIT_ASSERT_VALUES_EQUAL(control->Get(), 1);
        control->SetFromHtmlRequest(-5);
        UNIT_ASSERT_VALUES_EQUAL(control->Get(), 0);

        control->RestoreDefault();
        UNIT_ASSERT_VALUES_EQUAL(control->Get(), 1);
    }

    Y_UNIT_TEST(IdleDeviceProbeControlDefaultsToDisabledAndUsesSeconds) {
        TActorTestContext testCtx{{}};
        testCtx.GetPDisk();

        auto& icb = testCtx.GetRuntime()->GetAppData().Icb;
        auto control = icb->PDiskControls.IdleDeviceProbeIntervalSeconds.AtomicLoad();
        UNIT_ASSERT_C(control, "IdleDeviceProbeIntervalSeconds must be registered by PDisk::Initialize");
        UNIT_ASSERT_VALUES_EQUAL(control->Get(), 0);
        UNIT_ASSERT_VALUES_EQUAL(control->GetDefault(), 0);

        control->SetFromHtmlRequest(5);
        UNIT_ASSERT_VALUES_EQUAL(control->Get(), 5);
        control->SetFromHtmlRequest(100000);
        UNIT_ASSERT_VALUES_EQUAL(control->Get(), 86400);
        control->RestoreDefault();
        UNIT_ASSERT_VALUES_EQUAL(control->Get(), 0);
    }

    Y_UNIT_TEST(IdleDeviceProbeReadsAfterCompletionGenerationStalls) {
        TActorTestContext testCtx{{}};
        auto* pdisk = testCtx.GetPDisk();
        auto control = testCtx.GetRuntime()->GetAppData().Icb->
            PDiskControls.IdleDeviceProbeIntervalSeconds.AtomicLoad();
        UNIT_ASSERT(control);
        control->SetFromHtmlRequest(1);

        ui64 generationBefore = 0;
        const bool scheduled = testCtx.SafeRunOnPDisk([&](NPDisk::TPDisk* p) {
            generationBefore = p->Mon.DeviceIoCompletionGeneration->load(std::memory_order_relaxed);
            p->ObservedDeviceIoCompletionGeneration = generationBefore;
            p->LastDeviceIoCompletionGenerationChange = 0;
            return p->MaybeScheduleIdleDeviceProbe();
        });
        UNIT_ASSERT(scheduled);

        const auto deadline = TMonotonic::Now() + TDuration::Seconds(10);
        while (pdisk->Mon.DeviceIoCompletionGeneration->load(std::memory_order_relaxed) == generationBefore ||
                pdisk->IdleDeviceProbeInFlight.load(std::memory_order_acquire)) {
            UNIT_ASSERT_C(TMonotonic::Now() < deadline, "idle device probe did not complete");
            Sleep(TDuration::MilliSeconds(1));
        }
        UNIT_ASSERT_VALUES_EQUAL(pdisk->Mon.PDiskState->Val(), NKikimrBlobStorage::TPDiskState::Normal);
    }

    Y_UNIT_TEST(IdleDeviceProbeFailureMovesPDiskToDeviceErrorAndStopsIo) {
        TActorTestContext testCtx{{}};
        auto* pdisk = testCtx.GetPDisk();
        auto control = testCtx.GetRuntime()->GetAppData().Icb->
            PDiskControls.IdleDeviceProbeIntervalSeconds.AtomicLoad();
        UNIT_ASSERT(control);
        control->SetFromHtmlRequest(1);
        testCtx.TestCtx.SectorMap->ReadIoErrorEveryNthRequests = 1;

        const bool scheduled = testCtx.SafeRunOnPDisk([&](NPDisk::TPDisk* p) {
            p->ObservedDeviceIoCompletionGeneration =
                p->Mon.DeviceIoCompletionGeneration->load(std::memory_order_relaxed);
            p->LastDeviceIoCompletionGenerationChange = 0;
            return p->MaybeScheduleIdleDeviceProbe();
        });
        UNIT_ASSERT(scheduled);

        const auto deadline = TMonotonic::Now() + TDuration::Seconds(10);
        while (pdisk->Mon.PDiskState->Val() != NKikimrBlobStorage::TPDiskState::DeviceIoError) {
            UNIT_ASSERT_C(TMonotonic::Now() < deadline, "probe failure did not stop PDisk device I/O");
            Sleep(TDuration::MilliSeconds(1));
        }
        while (testCtx.SafeRunOnPDisk([](NPDisk::TPDisk* p) { return p->BlockDevice->IsGood(); })) {
            UNIT_ASSERT_C(TMonotonic::Now() < deadline, "probe failure did not stop PDisk device I/O");
            Sleep(TDuration::MilliSeconds(1));
        }
        UNIT_ASSERT(!pdisk->IdleDeviceProbeInFlight.load(std::memory_order_acquire));
        testCtx.SafeRunOnPDisk([&](NPDisk::TPDisk* p) {
            p->LastDeviceIoCompletionGenerationChange = 0;
            UNIT_ASSERT(!p->MaybeScheduleIdleDeviceProbe());
            UNIT_ASSERT(!p->IdleDeviceProbeInFlight.load(std::memory_order_acquire));
        });
    }

    Y_UNIT_TEST(DeviceHaltTooLong) {
        TActorTestContext testCtx{{}};
        testCtx.TestCtx.SectorMap->ImitateRandomWait = {TDuration::Seconds(1), TDuration::Seconds(2)};

        TVDiskMock mock(&testCtx);

        mock.InitFull();
        const int logsSent = 100;
        for (int i = 0; i < logsSent; ++i) {
            mock.SendEvLogSync();
        }

        mock.Init();
        UNIT_ASSERT(mock.ReadLog() == mock.OwnedLogRecords());
    }

    Y_UNIT_TEST(TestPDiskOnDifferentKeys) {
        TActorTestContext testCtx{{}};

        int round = 2;
        const TVDiskID vDiskID(0, 1, 0, 0, 0);
        auto evInitRes = testCtx.TestResponse<NPDisk::TEvYardInitResult>(
                NActors::NewEvent<NPDisk::TEvYardInit>(round, vDiskID, testCtx.TestCtx.PDiskGuid),
                NKikimrProto::OK);
        testCtx.TestResponse<NPDisk::TEvCheckSpaceResult>(
                NActors::NewEvent<NPDisk::TEvCheckSpace>(evInitRes->PDiskParams->Owner, evInitRes->PDiskParams->OwnerRound),
                NKikimrProto::OK);
        round = evInitRes->PDiskParams->OwnerRound + 1;

        testCtx.MainKey.Keys[0] += 123;
        testCtx.UpdateConfigRecreatePDisk(testCtx.GetPDiskConfig());

        evInitRes = testCtx.TestResponse<NPDisk::TEvYardInitResult>(
                NActors::NewEvent<NPDisk::TEvYardInit>(round, vDiskID, testCtx.TestCtx.PDiskGuid),
                NKikimrProto::CORRUPTED);
        testCtx.TestResponse<NPDisk::TEvCheckSpaceResult>(
                NActors::NewEvent<NPDisk::TEvCheckSpace>(evInitRes->PDiskParams->Owner, evInitRes->PDiskParams->OwnerRound),
                NKikimrProto::CORRUPTED);
    }

    Y_UNIT_TEST(ChangePDiskKey) {
        const TString data = PrepareData(4096);

        TActorTestContext testCtx{{}};

        TVDiskMock mock(&testCtx);
        mock.InitFull();

        mock.ReserveChunk();
        const ui32 chunk = *mock.Chunks[EChunkState::RESERVED].begin();

        auto readChunk = [&]() {
            auto evReadRes = testCtx.TestResponse<NPDisk::TEvChunkReadResult>(
                    NActors::NewEvent<NPDisk::TEvChunkRead>(mock.PDiskParams->Owner, mock.PDiskParams->OwnerRound,
                            chunk, 0, data.size(), 0, nullptr),
                    NKikimrProto::OK);
            UNIT_ASSERT_VALUES_EQUAL(evReadRes->Data.ToString(), data);
        };

        testCtx.TestResponse<NPDisk::TEvChunkWriteResult>(NActors::NewEvent<NPDisk::TEvChunkWrite>(mock.PDiskParams->Owner, mock.PDiskParams->OwnerRound,
            chunk, 0, new NPDisk::TEvChunkWrite::TAlignedParts(TString(data)), nullptr, false, 0),
            NKikimrProto::OK);
        mock.CommitReservedChunks();

        readChunk();

        testCtx.MainKey.Keys.push_back(0xFull);
        testCtx.RestartPDiskSync();

        mock.InitFull();
        readChunk();
        testCtx.MainKey.Keys = { 0xFull };
        testCtx.RestartPDiskSync();
        mock.InitFull();
        readChunk();

        testCtx.MainKey.Keys = { 0xFull, 0xA };
        testCtx.RestartPDiskSync();
        mock.InitFull();
        readChunk();

        testCtx.MainKey.Keys = { 0xFull, 0xA, 0xB, 0xC };
        testCtx.RestartPDiskSync();
        mock.InitFull();
        readChunk();

        testCtx.MainKey.Keys = { 0xC };
        testCtx.RestartPDiskSync();
        mock.InitFull();
        readChunk();
    }


    Y_UNIT_TEST(EmptyPDiskKeyFailsRestartWithResponse) {
        TActorTestContext testCtx{{}};
        testCtx.GetPDisk();
        testCtx.TestResponse<NPDisk::TEvYardControlResult>(
                NActors::NewEvent<NPDisk::TEvYardControl>(NPDisk::TEvYardControl::PDiskStop, nullptr),
                NKikimrProto::OK);

        NPDisk::TMainKey emptyKey;
        emptyKey.ErrorReason = "Missing test key";
        testCtx.Send(NActors::NewEvent<NPDisk::TEvYardControl>(NPDisk::TEvYardControl::PDiskStart, &emptyKey));
        const auto result = testCtx.GetRuntime()->GrabEdgeEvent<NPDisk::TEvYardControlResult>(TDuration::Seconds(10));
        UNIT_ASSERT(result);
        UNIT_ASSERT_VALUES_EQUAL(result->Status, NKikimrProto::CORRUPTED);
        UNIT_ASSERT(result->Cookie == &emptyKey);
        UNIT_ASSERT_STRING_CONTAINS(result->ErrorReason, "MainKey is invalid");
        UNIT_ASSERT_STRING_CONTAINS(result->ErrorReason, emptyKey.ErrorReason);
    }

    Y_UNIT_TEST(WrongPDiskKey) {
        const TString data = PrepareData(4096);

        TActorTestContext testCtx{{}};

        TVDiskMock mock(&testCtx);
        mock.InitFull();

        mock.ReserveChunk();
        const ui32 chunk = *mock.Chunks[EChunkState::RESERVED].begin();

        testCtx.TestResponse<NPDisk::TEvChunkWriteResult>(NActors::NewEvent<NPDisk::TEvChunkWrite>(mock.PDiskParams->Owner, mock.PDiskParams->OwnerRound,
            chunk, 0, new NPDisk::TEvChunkWrite::TAlignedParts(TString(data)), nullptr, false, 0),
            NKikimrProto::OK);
        mock.CommitReservedChunks();
        testCtx.TestResponse<NPDisk::TEvCheckSpaceResult>(
                NActors::NewEvent<NPDisk::TEvCheckSpace>(mock.PDiskParams->Owner, mock.PDiskParams->OwnerRound),
                NKikimrProto::OK);
        testCtx.TestResponse<NPDisk::TEvChunkReadResult>(
                NActors::NewEvent<NPDisk::TEvChunkRead>(mock.PDiskParams->Owner, mock.PDiskParams->OwnerRound,
                        chunk, 0, data.size(), 0, nullptr),
                NKikimrProto::OK);

        testCtx.MainKey.Keys = { 0xABCDEF };
        testCtx.TestResponse<NPDisk::TEvYardControlResult>(
                NActors::NewEvent<NPDisk::TEvYardControl>(NPDisk::TEvYardControl::PDiskStop, nullptr),
                NKikimrProto::OK);

        testCtx.TestResponse<NPDisk::TEvYardControlResult>(
                NActors::NewEvent<NPDisk::TEvYardControl>(NPDisk::TEvYardControl::PDiskStart, (void*)(&testCtx.MainKey)),
                NKikimrProto::CORRUPTED);
    }

    Y_UNIT_TEST(RecreateWithInvalidPDiskKey) {
        TActorTestContext testCtx{{}};
        int round = 2;
        const TVDiskID vDiskID(0, 1, 0, 0, 0);

        auto evInitRes = testCtx.TestResponse<NPDisk::TEvYardInitResult>(
                NActors::NewEvent<NPDisk::TEvYardInit>(round, vDiskID, testCtx.TestCtx.PDiskGuid),
                NKikimrProto::OK);
        round = evInitRes->PDiskParams->OwnerRound + 1;

        testCtx.MainKey.Keys = {};
        testCtx.UpdateConfigRecreatePDisk(testCtx.GetPDiskConfig());

        evInitRes = testCtx.TestResponse<NPDisk::TEvYardInitResult>(
                NActors::NewEvent<NPDisk::TEvYardInit>(round, vDiskID, testCtx.TestCtx.PDiskGuid),
                NKikimrProto::CORRUPTED);
    }

    Y_UNIT_TEST(SmallDisk10Gb) {
        ui64 diskSize = 10_GB;
        TActorTestContext testCtx({
            .IsBad = false,
            .DiskSize = diskSize,
            .SmallDisk = true,
        });

        TVDiskMock vdisk(&testCtx);
        vdisk.InitFull();

        ui64 reservedSpace = 0;
        // Assert that it is possible for single owner to allocated and commit 85% of small disk size
        while (reservedSpace < diskSize * 0.85) {
            vdisk.ReserveChunk();
            vdisk.CommitReservedChunks();
            reservedSpace += NPDisk::SmallDiskMaximumChunkSize;
        }
    }

    Y_UNIT_TEST(SuprisinglySmallDisk) {
        try {
            TActorTestContext testCtx({
                .IsBad = false,
                .DiskSize = 16_MB,
                .SmallDisk = true,
            });

            UNIT_ASSERT(false);
        } catch (const yexception &e) {
            UNIT_ASSERT_STRING_CONTAINS(e.what(), "Total chunks# 0, System chunks needed# 1, cant run with < 3 free chunks!");
        }

        TActorTestContext testCtx({
            .IsBad = false,
            .DiskSize = 16_MB,
            .SmallDisk = true,
            .InitiallyZeroed = true
        });

        TVDiskID vdiskID;

        const auto evInitRes = testCtx.TestResponse<NPDisk::TEvYardInitResult>(
            NActors::NewEvent<NPDisk::TEvYardInit>(1, vdiskID, testCtx.TestCtx.PDiskGuid),
            NKikimrProto::CORRUPTED);

        UNIT_ASSERT_STRING_CONTAINS(evInitRes->ErrorReason, "Total chunks# 0, System chunks needed# 1, cant run with < 3 free chunks!");
    }

    Y_UNIT_TEST(FailedToFormatDiskInfoUpdate) {
        TActorTestContext testCtx({
            .IsBad = false,
            .DiskSize = 16_MB,
            .SmallDisk = true,
            .InitiallyZeroed = true
        });

        TVDiskID vdiskID;

        testCtx.TestResponse<NPDisk::TEvYardInitResult>(
            NActors::NewEvent<NPDisk::TEvYardInit>(1, vdiskID, testCtx.TestCtx.PDiskGuid),
            NKikimrProto::CORRUPTED);

        bool received = false;

        struct TTestActor : public NActors::TActorBootstrapped<TTestActor> {

            bool& Received;

            TTestActor(bool& received) : Received(received) {}

            void Bootstrap() {
                Become(&TThis::StateDefault);
            }

            STATEFN(StateDefault) {
                switch (ev->GetTypeRewrite()) {
                    case TEvBlobStorage::TEvControllerUpdateDiskStatus::EventType: {
                        Received = true;
                        break;
                    }
                }
            }
        };

        TActorId nodeWardenFake = testCtx.GetRuntime()->Register(new TTestActor(received));

        testCtx.Send(NActors::NewEvent<TEvents::TEvWakeup>());

        const ui32 firstNodeId = testCtx.GetRuntime()->GetFirstNodeId();
        testCtx.GetRuntime()->RegisterService(MakeBlobStorageNodeWardenID(firstNodeId), nodeWardenFake);

        testCtx.GetRuntime()->WaitFor("TEvControllerUpdateDiskStatus", [&received]() {
            return received;
        });
    }

    Y_UNIT_TEST(PDiskIncreaseLogChunksLimitAfterRestart) {
        for (bool encryption: {true, false}) {
            TActorTestContext testCtx({
                .IsBad=false,
                .DiskSize = 1_GB,
                .ChunkSize = 1_MB,
                .EnableFormatAndMetadataEncryption = encryption,
                .EnableSectorEncryption = encryption,
            });

            TVDiskMock vdisk(&testCtx);
            vdisk.InitFull();
            vdisk.SendEvLogSync();

            TRcBuf buf(TString(64_MB, 'a'));
            auto writeLog = [&]() {
                testCtx.Send(NActors::NewEvent<NPDisk::TEvLog>(vdisk.PDiskParams->Owner, vdisk.PDiskParams->OwnerRound, 0,
                            buf, vdisk.GetLsnSeg(), nullptr));
                const auto logRes = testCtx.Recv<NPDisk::TEvLogResult>();
                return logRes->Status;
            };

            while (writeLog() == NKikimrProto::OK) {}
            UNIT_ASSERT_VALUES_EQUAL(writeLog(), NKikimrProto::OUT_OF_SPACE);

            testCtx.GracefulPDiskRestart();

            vdisk.InitFull();
            vdisk.SendEvLogSync();

            UNIT_ASSERT_VALUES_EQUAL(writeLog(), NKikimrProto::OK);
        }
    }

    void AwaitAndCheckEvPDiskStateUpdate(
        TActorTestContext& testCtx,
        ui32 expectedSlotSizeInUnits,
        ui32 expectedNumActiveSlots
    ) {
        bool assertion_disarmed = false;
        Cerr << (TStringBuilder() << "... Awaiting EvPDiskStateUpdate"
            << " SlotSizeInUnits# " << expectedSlotSizeInUnits
            << " NumActiveSlots# " << expectedNumActiveSlots
            << Endl);
        for (int num_inspect=10; num_inspect>0; --num_inspect) {
            const auto evPDiskStateUpdate = testCtx.Recv<NNodeWhiteboard::TEvWhiteboard::TEvPDiskStateUpdate>();
            NKikimrWhiteboard::TPDiskStateInfo pdiskInfo = evPDiskStateUpdate->Record;
            Cerr << (TStringBuilder() << "Got EvPDiskStateUpdate# " << evPDiskStateUpdate->ToString() << Endl);
            if (!pdiskInfo.HasSlotSizeInUnits()) {
                continue;
            }
            UNIT_ASSERT_VALUES_EQUAL(pdiskInfo.GetSlotSizeInUnits(), expectedSlotSizeInUnits);
            UNIT_ASSERT_VALUES_EQUAL(pdiskInfo.GetNumActiveSlots(), expectedNumActiveSlots);
            assertion_disarmed = true;
            break;
        }
        UNIT_ASSERT_C(assertion_disarmed, "No appropriate TEvPDiskStateUpdate received");
    };

    Y_UNIT_TEST(PDiskSlotSizeInUnits) {
        TActorTestContext testCtx({});
        const ui32 firstNodeId = testCtx.GetRuntime()->GetFirstNodeId();

        // Setup receiving whiteboard state updates
        testCtx.GetRuntime()->SetDispatchTimeout(10 * TDuration::MilliSeconds(testCtx.GetPDiskConfig()->StatisticsUpdateIntervalMs));
        testCtx.GetRuntime()->RegisterService(NNodeWhiteboard::MakeNodeWhiteboardServiceId(firstNodeId), testCtx.Sender);
        AwaitAndCheckEvPDiskStateUpdate(testCtx, 0u, 0);

        // Setup 2 vdisks
        TVDiskMock vdisk1(&testCtx);
        TVDiskMock vdisk2(&testCtx);

        vdisk1.InitFull(0u);
        vdisk2.InitFull(4u);

        vdisk1.SendEvLogSync();
        vdisk2.SendEvLogSync();

        vdisk1.ReserveChunk();
        vdisk2.ReserveChunk();

        vdisk1.CommitReservedChunks();
        vdisk2.CommitReservedChunks();

        // State 1:
        // PDisk.SlotSizeUnits: 0
        // Owners.GroupSizeInUnits: [0, 4]
        Cerr << (TStringBuilder() << "- State 1" << Endl);

        // Assert NumActiveSlots == 5
        const auto evCheckSpaceResponse1 = testCtx.TestResponse<NPDisk::TEvCheckSpaceResult>(
            NActors::NewEvent<NPDisk::TEvCheckSpace>(vdisk1.PDiskParams->Owner, vdisk1.PDiskParams->OwnerRound),
            NKikimrProto::OK);
        UNIT_ASSERT_VALUES_EQUAL(evCheckSpaceResponse1->NumActiveSlots, 5);
        AwaitAndCheckEvPDiskStateUpdate(testCtx, 0u, 5);

        // Graceful restart with same config
        testCtx.GracefulPDiskRestart();
        vdisk1.InitFull(0u);
        vdisk1.SendEvLogSync();

        // Don't restart vdisk2 yet, check NumActiveSlots
        const auto evCheckSpaceResponse2 = testCtx.TestResponse<NPDisk::TEvCheckSpaceResult>(
            NActors::NewEvent<NPDisk::TEvCheckSpace>(vdisk1.PDiskParams->Owner, vdisk1.PDiskParams->OwnerRound),
            NKikimrProto::OK);
        UNIT_ASSERT_VALUES_EQUAL(evCheckSpaceResponse2->NumActiveSlots, 5);
        AwaitAndCheckEvPDiskStateUpdate(testCtx, 0u, 5);

        // Check YardResize handler validates Owner and OwnerRound
        testCtx.TestResponse<NPDisk::TEvYardResizeResult>(
            NActors::NewEvent<NPDisk::TEvYardResize>(vdisk1.PDiskParams->Owner-1, 1, 2u),
            NKikimrProto::INVALID_OWNER);
        testCtx.TestResponse<NPDisk::TEvYardResizeResult>(
            NActors::NewEvent<NPDisk::TEvYardResize>(NPDisk::OwnerEndUser-1, 1, 2u),
            NKikimrProto::INVALID_OWNER);
        testCtx.TestResponse<NPDisk::TEvYardResizeResult>(
            NActors::NewEvent<NPDisk::TEvYardResize>(NPDisk::OwnerSystem, 1, 2u),
            NKikimrProto::ERROR);
        testCtx.TestResponse<NPDisk::TEvYardResizeResult>(
            NActors::NewEvent<NPDisk::TEvYardResize>(vdisk1.PDiskParams->Owner, vdisk1.PDiskParams->OwnerRound-1, 2u),
            NKikimrProto::INVALID_ROUND);

        // Successfull YardResize for vdiskId1 with GroupSizeInUnits=2
        testCtx.TestResponse<NPDisk::TEvYardResizeResult>(
            NActors::NewEvent<NPDisk::TEvYardResize>(vdisk1.PDiskParams->Owner, vdisk1.PDiskParams->OwnerRound, 2u),
            NKikimrProto::OK);

        // State 2:
        // PDisk.SlotSizeUnits: 0
        // Owners.GroupSizeInUnits: [2, 4]
        Cerr << (TStringBuilder() << "- State 2" << Endl);

        // Assert NumActiveSlots == 6
        const auto evCheckSpaceResponse3 = testCtx.TestResponse<NPDisk::TEvCheckSpaceResult>(
            NActors::NewEvent<NPDisk::TEvCheckSpace>(vdisk1.PDiskParams->Owner, vdisk1.PDiskParams->OwnerRound),
            NKikimrProto::OK);
        UNIT_ASSERT_VALUES_EQUAL(evCheckSpaceResponse3->NumActiveSlots, 6);
        AwaitAndCheckEvPDiskStateUpdate(testCtx, 0u, 6);

        // Graceful restart with SlotSizeInUnits=2
        auto cfg = testCtx.GetPDiskConfig();
        cfg->SlotSizeInUnits = 2;
        testCtx.UpdateConfigRecreatePDisk(cfg);
        TVDiskMock vdisk3(&testCtx);
        vdisk3.InitFull(2u);

        // State 3:
        // PDisk.SlotSizeUnits: 2
        // Owners.GroupSizeInUnits: [2, 4, 2]
        Cerr << (TStringBuilder() << "- State 3" << Endl);

        // Assert NumActiveSlots == 4
        const auto evCheckSpaceResponse4 = testCtx.TestResponse<NPDisk::TEvCheckSpaceResult>(
            NActors::NewEvent<NPDisk::TEvCheckSpace>(vdisk3.PDiskParams->Owner, vdisk3.PDiskParams->OwnerRound),
            NKikimrProto::OK);
        UNIT_ASSERT_VALUES_EQUAL(evCheckSpaceResponse4->NumActiveSlots, 4);
        AwaitAndCheckEvPDiskStateUpdate(testCtx, 2u, 4);
    }

    std::unique_ptr<NPDisk::TEvCheckSpaceResult> CheckEvCheckSpace(
        TActorTestContext& testCtx,
        const TVDiskMock& vdisk,
        ui32 expectedFreeChunks,
        ui32 expectedTotalChunks,
        ui32 expectedUsedChunks,
        double expectedNormalizedOccupancy,
        double expectedVDiskSlotUsage,
        double expectedPDiskUsage,
        ui32 expectedNumOwners,
        ui32 expectedNumActiveSlots,
        NKikimrBlobStorage::TPDiskSpaceColor::E expectedColor
    ) {
        UNIT_ASSERT_GT(expectedTotalChunks, 0);
        double expectedVDiskRawUsage = 100. * ((double)expectedUsedChunks) / expectedTotalChunks;

        Cerr << (TStringBuilder() << "... Checking EvCheckSpace"
            << " VDisk# " << vdisk.VDiskID
            << " FreeChunks# " << expectedFreeChunks
            << " TotalChunks# " << expectedTotalChunks
            << " UsedChunks# " << expectedUsedChunks
            << " NormalizedOccupancy# " << expectedNormalizedOccupancy
            << " VDiskSlotUsage# " << expectedVDiskSlotUsage
            << " VDiskRawUsage# " << expectedVDiskRawUsage
            << " PDiskUsage# " << expectedPDiskUsage
            << " NumOwners# " << expectedNumOwners
            << " NumActiveSlots# " << expectedNumActiveSlots
            << " Color# " << NKikimrBlobStorage::TPDiskSpaceColor::E_Name(expectedColor)
            << Endl);
        auto evCheckSpaceResult = testCtx.TestResponse<NPDisk::TEvCheckSpaceResult>(
            NActors::NewEvent<NPDisk::TEvCheckSpace>(vdisk.PDiskParams->Owner, vdisk.PDiskParams->OwnerRound),
            NKikimrProto::OK);
        Cerr << (TStringBuilder() << "Got " << evCheckSpaceResult->ToString()
            << " NormalizedOccupancy# " << evCheckSpaceResult->NormalizedOccupancy
            << " VDiskSlotUsage# " << evCheckSpaceResult->VDiskSlotUsage
            << " VDiskRawUsage# " << evCheckSpaceResult->VDiskRawUsage
            << " PDiskUsage# " << evCheckSpaceResult->PDiskUsage
            << Endl);
        UNIT_ASSERT_VALUES_EQUAL(evCheckSpaceResult->FreeChunks, expectedFreeChunks);
        UNIT_ASSERT_VALUES_EQUAL(evCheckSpaceResult->TotalChunks, expectedTotalChunks);
        UNIT_ASSERT_VALUES_EQUAL(evCheckSpaceResult->UsedChunks, expectedUsedChunks);
        UNIT_ASSERT_VALUES_EQUAL(evCheckSpaceResult->NumOwners, expectedNumOwners);
        UNIT_ASSERT_VALUES_EQUAL(evCheckSpaceResult->NumActiveSlots, expectedNumActiveSlots);
        UNIT_ASSERT_VALUES_EQUAL(StatusFlagToSpaceColor(evCheckSpaceResult->StatusFlags), expectedColor);

        UNIT_ASSERT_DOUBLES_EQUAL(evCheckSpaceResult->NormalizedOccupancy, expectedNormalizedOccupancy, 0.01);
        UNIT_ASSERT_DOUBLES_EQUAL(evCheckSpaceResult->VDiskSlotUsage, expectedVDiskSlotUsage, 1e-6);
        UNIT_ASSERT_DOUBLES_EQUAL(evCheckSpaceResult->PDiskUsage, expectedPDiskUsage, 0.1);

        UNIT_ASSERT_DOUBLES_EQUAL(evCheckSpaceResult->VDiskRawUsage, expectedVDiskRawUsage, 0.1);

        return evCheckSpaceResult;
    };

    Y_UNIT_TEST(ChangeExpectedSlotCount) {
        TActorTestContext testCtx({});
        const ui32 firstNodeId = testCtx.GetRuntime()->GetFirstNodeId();
        auto pdiskConfig = testCtx.GetPDiskConfig();
        using TColor = NKikimrBlobStorage::TPDiskSpaceColor;
        pdiskConfig->SpaceColorBorder = TColor::ORANGE;

        // TVDiskMock creates VDisks of static groups, turn off their chunk reserve to measure the shared quota alone
        TControlWrapper staticGroupChunkReservePerMille(0, 0, 1000);
        TControlBoard::RegisterSharedControl(staticGroupChunkReservePerMille,
                testCtx.GetRuntime()->GetAppData().Icb->PDiskControls.StaticGroupChunkReservePerMille);
        staticGroupChunkReservePerMille = 0;

        testCtx.UpdateConfigRecreatePDisk(pdiskConfig);
        // The actual value of SharedQuota.HardLimit is initialized in TActorTestContext
        // with quite a complex formula. The value used here was obtained experimentally.
        // Feel free to update if some day it changes
        const ui32 sharedQuota = 778;

        // Setup receiving whiteboard state updates
        testCtx.GetRuntime()->SetDispatchTimeout(10 * TDuration::MilliSeconds(testCtx.GetPDiskConfig()->StatisticsUpdateIntervalMs));
        testCtx.GetRuntime()->RegisterService(NNodeWhiteboard::MakeNodeWhiteboardServiceId(firstNodeId), testCtx.Sender);

        // State 1:
        // PDisk.ExpectedSlotCount: 0
        // Owners.GroupSizeInUnits: [0u, 2u]
        // Owners.Weight: [1, 2]
        Cerr << (TStringBuilder() << "- State 1" << Endl);

        TVDiskMock vdisk0(&testCtx);
        vdisk0.InitFull(1u);
        vdisk0.SendEvLogSync();
        CheckEvCheckSpace(testCtx, vdisk0, sharedQuota, sharedQuota, 0, 0.0, 0.0, 0.0, 1, 1, TColor::GREEN);

        TVDiskMock vdisk1(&testCtx);
        vdisk1.InitFull(2u);
        vdisk1.SendEvLogSync();
        CheckEvCheckSpace(testCtx, vdisk0, sharedQuota, sharedQuota/3*1, 0, 0.0, 0.0, 0.0, 2, 3, TColor::GREEN);
        CheckEvCheckSpace(testCtx, vdisk1, sharedQuota, sharedQuota/3*2, 0, 0.0, 0.0, 0.0, 2, 3, TColor::GREEN);

        // State 2:
        // PDisk.ExpectedSlotCount: 4
        Cerr << (TStringBuilder() << "- State 2" << Endl);

        testCtx.TestResponse<NPDisk::TEvChangeExpectedSlotCountResult>(
            NActors::NewEvent<NPDisk::TEvChangeExpectedSlotCount>(4, 0u),
            NKikimrProto::OK);
        pdiskConfig = testCtx.GetPDiskConfig();
        UNIT_ASSERT_VALUES_EQUAL(pdiskConfig->ExpectedSlotCount, 4);
        UNIT_ASSERT_VALUES_EQUAL(pdiskConfig->SlotSizeInUnits, 0u);
        AwaitAndCheckEvPDiskStateUpdate(testCtx, 0u, 3);

        ui32 fairQuota = sharedQuota / 4;
        UNIT_ASSERT_VALUES_EQUAL(fairQuota, 194);
        CheckEvCheckSpace(testCtx, vdisk0, sharedQuota, fairQuota, 0, 0.0, 0.0, 0.0, 2, 3, TColor::GREEN);
        CheckEvCheckSpace(testCtx, vdisk1, sharedQuota, fairQuota*2, 0, 0.0, 0.0, 0.0, 2, 3, TColor::GREEN);

        // State 3:
        // vdisk0 consumes all it's fair quota (1/4 pdisk)
        Cerr << (TStringBuilder() << "- State 3" << Endl);

        ui32 vdisk0Used = fairQuota;
        ui32 sharedFree = sharedQuota - vdisk0Used;
        UNIT_ASSERT_VALUES_EQUAL(vdisk0Used, 194);
        UNIT_ASSERT_VALUES_EQUAL(sharedFree, 584);
        for (ui32 i = 0; i < vdisk0Used; ++i) {
            vdisk0.ReserveChunk();
        }
        vdisk0.CommitReservedChunks();

        ui32 vdisk0LightYellowLimit = 168;
        double vdisk0SlotUtilization = 100. * ((double)vdisk0Used) / vdisk0LightYellowLimit;
        UNIT_ASSERT_DOUBLES_EQUAL(vdisk0SlotUtilization, 115.5, 0.1);
        CheckEvCheckSpace(testCtx, vdisk0, sharedFree, fairQuota, vdisk0Used, 0.97, vdisk0SlotUtilization, 25.0, 2, 3, TColor::ORANGE);
        CheckEvCheckSpace(testCtx, vdisk1, sharedFree, fairQuota*2, 0, 0.25, 0.0, 25.0, 2, 3, TColor::GREEN);

        // State 4:
        // PDisk.ExpectedSlotCount: 2
        // PDisk.SlotSizeInUnits: 2u
        // Owners.GroupSizeInUnits: [0u, 2u]
        // Owners.Weight: [1, 1]
        Cerr << (TStringBuilder() << "- State 4" << Endl);

        testCtx.TestResponse<NPDisk::TEvChangeExpectedSlotCountResult>(
            NActors::NewEvent<NPDisk::TEvChangeExpectedSlotCount>(2, 2u),
            NKikimrProto::OK);
        pdiskConfig = testCtx.GetPDiskConfig();
        UNIT_ASSERT_VALUES_EQUAL(pdiskConfig->ExpectedSlotCount, 2);
        UNIT_ASSERT_VALUES_EQUAL(pdiskConfig->SlotSizeInUnits, 2u);
        AwaitAndCheckEvPDiskStateUpdate(testCtx, 2u, 2);

        fairQuota = sharedQuota / 2;
        UNIT_ASSERT_VALUES_EQUAL(fairQuota, 389);
        UNIT_ASSERT_VALUES_EQUAL(vdisk0Used, 194);
        UNIT_ASSERT_VALUES_EQUAL(vdisk0Used, fairQuota/2);
        vdisk0LightYellowLimit = 344;
        vdisk0SlotUtilization = 100. * ((double)vdisk0Used) / vdisk0LightYellowLimit;
        UNIT_ASSERT_DOUBLES_EQUAL(vdisk0SlotUtilization, 56.4, 0.1);
        CheckEvCheckSpace(testCtx, vdisk0, sharedFree, fairQuota, vdisk0Used, 0.5, vdisk0SlotUtilization, 25.0, 2, 2, TColor::GREEN);
        CheckEvCheckSpace(testCtx, vdisk1, sharedFree, fairQuota, 0, 0.25, 0.0, 25.0, 2, 2, TColor::GREEN);

        // State 5:
        // Owners.GroupSizeInUnits: [0u, 2u, 4u]
        // Owners.Weight: [1, 1, 2]
        Cerr << (TStringBuilder() << "- State 5" << Endl);

        TVDiskMock vdisk2(&testCtx);
        vdisk2.InitFull(4u);
        vdisk2.SendEvLogSync();

        fairQuota = sharedQuota / 4;
        UNIT_ASSERT_VALUES_EQUAL(fairQuota, 194);
        UNIT_ASSERT_VALUES_EQUAL(vdisk0Used, fairQuota);
        vdisk0LightYellowLimit = 168;
        vdisk0SlotUtilization = 100. * ((double)vdisk0Used) / vdisk0LightYellowLimit;
        UNIT_ASSERT_DOUBLES_EQUAL(vdisk0SlotUtilization, 115.5, 0.1);
        CheckEvCheckSpace(testCtx, vdisk0, sharedFree, fairQuota, vdisk0Used, 0.97, vdisk0SlotUtilization, 25.0, 3, 4, TColor::ORANGE);
        CheckEvCheckSpace(testCtx, vdisk1, sharedFree, fairQuota, 0, 0.25, 0.0, 25.0, 3, 4, TColor::GREEN);
        CheckEvCheckSpace(testCtx, vdisk2, sharedFree, fairQuota*2, 0, 0.25, 0.0, 25.0, 3, 4, TColor::GREEN);

        auto &icb = testCtx.GetRuntime()->GetAppData().Icb;
        TControlWrapper semiStrictSpaceIsolation(0, 0, 2);
        TControlBoard::RegisterSharedControl(semiStrictSpaceIsolation, icb->PDiskControls.SemiStrictSpaceIsolation);
        semiStrictSpaceIsolation = 1;
        CheckEvCheckSpace(testCtx, vdisk0, sharedFree, fairQuota, vdisk0Used, 0.90, vdisk0SlotUtilization, 25.0, 3, 4, TColor::LIGHT_YELLOW);
        semiStrictSpaceIsolation = 2;
        CheckEvCheckSpace(testCtx, vdisk0, sharedFree, fairQuota, vdisk0Used, 0.92, vdisk0SlotUtilization, 25.0, 3, 4, TColor::YELLOW);
        semiStrictSpaceIsolation = 0;

        // State 6:
        // Owners.GroupSizeInUnits: [0u, 2u, 1u]
        // Owners.Weight: [1, 1, 1]
        Cerr << (TStringBuilder() << "- State 6" << Endl);

        testCtx.TestResponse<NPDisk::TEvYardResizeResult>(
            NActors::NewEvent<NPDisk::TEvYardResize>(vdisk2.PDiskParams->Owner, vdisk2.PDiskParams->OwnerRound, 1u),
            NKikimrProto::OK);
        AwaitAndCheckEvPDiskStateUpdate(testCtx, 2u, 3);

        fairQuota = sharedQuota / 3;
        UNIT_ASSERT_VALUES_EQUAL(fairQuota, 259);
        vdisk0LightYellowLimit = 227;
        vdisk0SlotUtilization = 100. * ((double)vdisk0Used) / vdisk0LightYellowLimit;
        double vdisk0FairOccupancy = ((double)vdisk0Used) / fairQuota;
        UNIT_ASSERT_DOUBLES_EQUAL(vdisk0FairOccupancy, 0.749, 0.001);
        UNIT_ASSERT_DOUBLES_EQUAL(vdisk0SlotUtilization, 85.4, 0.1);
        CheckEvCheckSpace(testCtx, vdisk0, sharedFree, fairQuota, vdisk0Used, vdisk0FairOccupancy, vdisk0SlotUtilization, 25.0, 3, 3, TColor::GREEN);
        CheckEvCheckSpace(testCtx, vdisk1, sharedFree, fairQuota, 0, 0.25, 0.0, 25.0, 3, 3, TColor::GREEN);
        CheckEvCheckSpace(testCtx, vdisk2, sharedFree, fairQuota, 0, 0.25, 0.0, 25.0, 3, 3, TColor::GREEN);

        // State 7:
        // PDisk.ExpectedSlotCount: 8
        // PDisk.SlotSizeInUnits: 1u
        // Owners.GroupSizeInUnits: [0u, 2u, 1u]
        // Owners.Weight: [1, 2, 1]
        Cerr << (TStringBuilder() << "- State 7" << Endl);

        testCtx.TestResponse<NPDisk::TEvChangeExpectedSlotCountResult>(
            NActors::NewEvent<NPDisk::TEvChangeExpectedSlotCount>(8, 1u),
            NKikimrProto::OK);
        pdiskConfig = testCtx.GetPDiskConfig();
        UNIT_ASSERT_VALUES_EQUAL(pdiskConfig->ExpectedSlotCount, 8);
        UNIT_ASSERT_VALUES_EQUAL(pdiskConfig->SlotSizeInUnits, 1u);
        AwaitAndCheckEvPDiskStateUpdate(testCtx, 1u, 4);

        fairQuota = sharedQuota / 8;
        UNIT_ASSERT_VALUES_EQUAL(fairQuota, 97);
        UNIT_ASSERT_VALUES_EQUAL(vdisk0Used, 194);
        UNIT_ASSERT_VALUES_EQUAL(vdisk0Used, fairQuota*2);
        vdisk0LightYellowLimit = 81;
        vdisk0SlotUtilization = 100. * ((double)vdisk0Used) / vdisk0LightYellowLimit;
        UNIT_ASSERT_DOUBLES_EQUAL(vdisk0FairOccupancy, 0.749, 0.001);
        UNIT_ASSERT_DOUBLES_EQUAL(vdisk0SlotUtilization, 239.5, 0.1);
        CheckEvCheckSpace(testCtx, vdisk0, sharedFree, fairQuota, vdisk0Used, 0.965, vdisk0SlotUtilization, 25.0, 3, 4, TColor::ORANGE);
        CheckEvCheckSpace(testCtx, vdisk1, sharedFree, fairQuota*2, 0, 0.25, 0.0, 25.0, 3, 4, TColor::GREEN);
        CheckEvCheckSpace(testCtx, vdisk2, sharedFree, fairQuota, 0, 0.25, 0.0, 25.0, 3, 4, TColor::GREEN);

        // State 8:
        // vdisk1 makes the whole PDisk Red
        Cerr << (TStringBuilder() << "- State 8" << Endl);

        ui32 vdisk1Used = sharedFree - 3;
        UNIT_ASSERT_VALUES_EQUAL(vdisk1Used, 581);
        sharedFree = 3;
        for (ui32 i = 0; i < vdisk1Used; ++i) {
            vdisk1.ReserveChunk();
        }
        vdisk1.CommitReservedChunks();

        ui32 vdisk1LightYellowLimit = 168;
        UNIT_ASSERT_GE(vdisk1LightYellowLimit, vdisk0LightYellowLimit*2);
        double vdisk1SlotUtilization = 100. * ((double)vdisk1Used) / vdisk1LightYellowLimit;
        UNIT_ASSERT_DOUBLES_EQUAL(vdisk1SlotUtilization, 345.8, 0.1);

        UNIT_ASSERT_VALUES_EQUAL(vdisk0Used, fairQuota*2);
        UNIT_ASSERT_VALUES_EQUAL(vdisk1Used, fairQuota*6-1);
        UNIT_ASSERT_VALUES_EQUAL(vdisk0Used + vdisk1Used, sharedQuota - sharedFree);
        CheckEvCheckSpace(testCtx, vdisk0, sharedFree, fairQuota, vdisk0Used, 0.99, vdisk0SlotUtilization, 99.6, 3, 4, TColor::RED);
        CheckEvCheckSpace(testCtx, vdisk1, sharedFree, fairQuota*2, vdisk1Used, 0.99, vdisk1SlotUtilization, 99.6, 3, 4, TColor::RED);
        CheckEvCheckSpace(testCtx, vdisk2, sharedFree, fairQuota, 0, 0.99, 0.0, 99.6, 3, 4, TColor::RED);
    }

    Y_UNIT_TEST(ExpectedSlotSizeMetricsBeforeInitialization) {
        TTestActorRuntime runtime;
        auto appData = MakeHolder<TAppData>(0, 0, 0, 0, TMap<TString, ui32>(), nullptr, nullptr, nullptr, nullptr);
        runtime.Initialize(TTestActorRuntime::TEgg{appData.Release(), nullptr, {}, {}, {}});
        const auto recipient = runtime.AllocateEdgeActor();
        auto context = std::make_shared<NPDisk::TPDiskCtx>(runtime.GetActorSystem(0), 12345, recipient);
        auto config = MakeIntrusive<TPDiskConfig>("", ui64{12345}, ui32{12345},
            TPDiskCategory(NPDisk::DEVICE_TYPE_ROT, 0).GetRaw());
        config->ExpectedSlotSize = 100_MB;
        auto disk = MakeHolder<NPDisk::TPDisk>(context, config, MakeIntrusive<::NMonitoring::TDynamicCounters>());
        auto* report = NActors::NewEvent<NPDisk::TEvWhiteboardReportResult>();
        report->PDiskState = std::make_unique<NNodeWhiteboard::TEvWhiteboard::TEvPDiskStateUpdate>();
        auto request = std::unique_ptr<NPDisk::TWhiteboardReport>(
            disk->ReqCreator.CreateFromArgs<NPDisk::TWhiteboardReport>(recipient, report));
        disk->WhiteboardReport(*request);
        const auto result = runtime.GrabEdgeEvent<NPDisk::TEvWhiteboardReportResult>(recipient);
        const auto& metrics = result->Get()->DiskMetrics->Record.GetPDisksMetrics(0);
        UNIT_ASSERT(metrics.HasUserChunkPoolSize());
        UNIT_ASSERT_VALUES_EQUAL(metrics.GetUserChunkPoolSize(), 0);
        const auto& state = result->Get()->PDiskState->Record;
        UNIT_ASSERT(state.HasUserChunkPoolSize());
        UNIT_ASSERT_VALUES_EQUAL(state.GetUserChunkPoolSize(), 0);
    }

    Y_UNIT_TEST(ExpectedSlotSizeRestoresOwnerQuotasWhenDisabled) {
        TActorTestContext testCtx({.DiskSize = 1_GB, .ChunkSize = 1_MB});
        const ui32 chunkSize = testCtx.SafeRunOnPDisk([](const NPDisk::TPDisk* pdisk) {
            return pdisk->Format.ChunkSize;
        });
        TVDiskMock disk(&testCtx, true);
        disk.InitFull(3);
        TVDiskMock otherDisk(&testCtx, true);
        otherDisk.InitFull(2);
        const ui32 poolSize = testCtx.SafeRunOnPDisk([](const NPDisk::TPDisk* pdisk) {
            return pdisk->Keeper.GetUserChunkPoolSize();
        });

        auto checkOwner = [&](const TVDiskMock& owner, ui32 weight, ui32 quota) {
            const auto result = testCtx.TestResponse<NPDisk::TEvCheckSpaceResult>(
                NActors::NewEvent<NPDisk::TEvCheckSpace>(owner.PDiskParams->Owner, owner.PDiskParams->OwnerRound), NKikimrProto::OK);
            UNIT_ASSERT_VALUES_EQUAL(result->TotalChunks, quota);
            testCtx.SafeRunOnPDisk([&](NPDisk::TPDisk* pdisk) {
                UNIT_ASSERT_VALUES_EQUAL(pdisk->Keeper.GetOwnerWeight(owner.PDiskParams->Owner), weight);
            });
        };
        auto changeSettings = [&](ui32 slotCount, ui32 slotSizeInUnits, ui64 expectedSlotSize) {
            testCtx.TestResponse<NPDisk::TEvChangeExpectedSlotCountResult>(
                NActors::NewEvent<NPDisk::TEvChangeExpectedSlotCount>(slotCount, slotSizeInUnits, expectedSlotSize), NKikimrProto::OK);
        };
        auto checkReportedSlotSize = [&](ui64 expectedSlotSize) {
            testCtx.SafeRunOnPDisk([&](NPDisk::TPDisk* pdisk) {
                auto* report = NActors::NewEvent<NPDisk::TEvWhiteboardReportResult>();
                report->PDiskState = std::make_unique<NNodeWhiteboard::TEvWhiteboard::TEvPDiskStateUpdate>();
                pdisk->InputRequest(pdisk->ReqCreator.CreateFromArgs<NPDisk::TWhiteboardReport>(testCtx.Sender, report));
            });
            const auto report = testCtx.Recv<NPDisk::TEvWhiteboardReportResult>();
            const auto& metrics = report->DiskMetrics->Record.GetPDisksMetrics(0);
            UNIT_ASSERT_VALUES_EQUAL(metrics.GetUserChunkPoolSize(), ui64(poolSize) * chunkSize);
            UNIT_ASSERT_VALUES_EQUAL(metrics.GetEnforcedDynamicSlotSize(), expectedSlotSize);
            UNIT_ASSERT_VALUES_EQUAL(report->PDiskState->Record.GetEnforcedDynamicSlotSize(), expectedSlotSize);
        };

        changeSettings(8, 2, 0);
        checkOwner(disk, 2, poolSize / 8 * 2);
        checkOwner(otherDisk, 1, poolSize / 8);
        changeSettings(8, 2, 100ull * chunkSize);
        checkOwner(disk, 2, 300);
        checkOwner(otherDisk, 1, 200);
        checkReportedSlotSize(100ull * chunkSize);
        // Resizing beyond the physical pool caps the owner's quota without affecting its neighbour.
        UNIT_ASSERT(poolSize < 900);
        testCtx.TestResponse<NPDisk::TEvYardResizeResult>(
            NActors::NewEvent<NPDisk::TEvYardResize>(disk.PDiskParams->Owner, disk.PDiskParams->OwnerRound, 9), NKikimrProto::OK);
        checkOwner(disk, 5, poolSize);
        checkOwner(otherDisk, 1, 200);
        checkReportedSlotSize(100ull * chunkSize);

        // Use the resized group and the new slot settings. Active weights now exceed the expected count.
        changeSettings(2, 4, 0);
        checkOwner(disk, 3, poolSize / 4 * 3);
        checkOwner(otherDisk, 1, poolSize / 4);
        changeSettings(2, 4, 100ull * chunkSize);
        checkOwner(disk, 3, poolSize);
        checkOwner(otherDisk, 1, 200);
        checkReportedSlotSize(100ull * chunkSize);
        changeSettings(2, 4, Max<ui64>());
        checkOwner(disk, 3, poolSize);
        checkOwner(otherDisk, 1, poolSize);
        checkReportedSlotSize(Max<ui64>() / chunkSize * chunkSize);
        changeSettings(8, 2, 0);
        checkOwner(disk, 5, poolSize / 8 * 5);
        checkOwner(otherDisk, 1, poolSize / 8);
        checkReportedSlotSize(ui64(poolSize / 8) * chunkSize);
    }

    void CheckFairShareMetricsWithSubChunkSlotSize(TActorTestContext& testCtx, ui64 expectedSlotSize) {
        testCtx.SafeRunOnPDisk([&](NPDisk::TPDisk* pdisk) {
            auto* report = NActors::NewEvent<NPDisk::TEvWhiteboardReportResult>();
            report->PDiskState = std::make_unique<NNodeWhiteboard::TEvWhiteboard::TEvPDiskStateUpdate>();
            pdisk->InputRequest(pdisk->ReqCreator.CreateFromArgs<NPDisk::TWhiteboardReport>(testCtx.Sender, report));
        });
        const auto report = testCtx.Recv<NPDisk::TEvWhiteboardReportResult>();
        const auto& metrics = report->DiskMetrics->Record.GetPDisksMetrics(0);
        UNIT_ASSERT(metrics.HasExpectedSlotSize());
        UNIT_ASSERT_VALUES_EQUAL(metrics.GetExpectedSlotSize(), 0);
        UNIT_ASSERT_VALUES_EQUAL(metrics.GetEnforcedDynamicSlotSize(), expectedSlotSize);
        const auto& state = report->PDiskState->Record;
        UNIT_ASSERT(state.HasExpectedSlotSize());
        UNIT_ASSERT_VALUES_EQUAL(state.GetExpectedSlotSize(), 0);
        UNIT_ASSERT_VALUES_EQUAL(state.GetEnforcedDynamicSlotSize(), expectedSlotSize);
        testCtx.SafeRunOnPDisk([&](const NPDisk::TPDisk* pdisk) {
            UNIT_ASSERT_VALUES_EQUAL(pdisk->Mon.SlotSizeBytes->Val(), expectedSlotSize);
        });
    }

    Y_UNIT_TEST(ExpectedSlotSizeBelowChunkFallsBackOnStartup) {
        TActorTestContext testCtx({.DiskSize = 1_GB, .ChunkSize = 1_MB});
        const ui32 chunkSize = testCtx.SafeRunOnPDisk([](const NPDisk::TPDisk* pdisk) {
            return pdisk->Format.ChunkSize;
        });
        auto config = testCtx.GetPDiskConfig();
        config->ExpectedSlotCount = 8;
        config->SlotSizeInUnits = 2;
        config->ExpectedSlotSize = chunkSize - 1;
        testCtx.UpdateConfigRecreatePDisk(config);

        TVDiskMock disk(&testCtx, true);
        disk.InitFull(3);
        const ui32 poolSize = testCtx.SafeRunOnPDisk([](const NPDisk::TPDisk* pdisk) {
            return pdisk->Keeper.GetUserChunkPoolSize();
        });
        const auto result = testCtx.TestResponse<NPDisk::TEvCheckSpaceResult>(
            NActors::NewEvent<NPDisk::TEvCheckSpace>(disk.PDiskParams->Owner, disk.PDiskParams->OwnerRound), NKikimrProto::OK);
        UNIT_ASSERT_VALUES_EQUAL(result->TotalChunks, poolSize / 8 * 2);
        UNIT_ASSERT_VALUES_EQUAL(result->ExpectedSlotCount, 8);
        UNIT_ASSERT_VALUES_EQUAL(result->NumActiveSlots, 2);
        CheckFairShareMetricsWithSubChunkSlotSize(testCtx, ui64(poolSize / 8) * chunkSize);
    }

    Y_UNIT_TEST(ExpectedSlotSizeBelowChunkFallsBackAtRuntime) {
        TActorTestContext testCtx({.DiskSize = 1_GB, .ChunkSize = 1_MB});
        const ui32 chunkSize = testCtx.SafeRunOnPDisk([](const NPDisk::TPDisk* pdisk) {
            return pdisk->Format.ChunkSize;
        });
        TVDiskMock disk(&testCtx, true);
        disk.InitFull(3);
        disk.ReserveChunk(1);
        disk.CommitReservedChunks();
        const ui32 poolSize = testCtx.SafeRunOnPDisk([](const NPDisk::TPDisk* pdisk) {
            return pdisk->Keeper.GetUserChunkPoolSize();
        });
        auto checkSpace = [&] {
            return testCtx.TestResponse<NPDisk::TEvCheckSpaceResult>(
                NActors::NewEvent<NPDisk::TEvCheckSpace>(disk.PDiskParams->Owner, disk.PDiskParams->OwnerRound), NKikimrProto::OK);
        };

        for (ui64 expectedSlotSize : {ui64{0}, ui64{100} * chunkSize}) {
            testCtx.TestResponse<NPDisk::TEvChangeExpectedSlotCountResult>(
                NActors::NewEvent<NPDisk::TEvChangeExpectedSlotCount>(8, 2, expectedSlotSize), NKikimrProto::OK);
            const auto before = checkSpace();
            testCtx.TestResponse<NPDisk::TEvChangeExpectedSlotCountResult>(
                NActors::NewEvent<NPDisk::TEvChangeExpectedSlotCount>(4, 4, chunkSize - 1), NKikimrProto::OK);
            const auto after = checkSpace();
            UNIT_ASSERT_VALUES_EQUAL(after->TotalChunks, poolSize / 4);
            UNIT_ASSERT_VALUES_EQUAL(after->UsedChunks, before->UsedChunks);
            UNIT_ASSERT_VALUES_EQUAL(after->NumActiveSlots, 1);
            UNIT_ASSERT_VALUES_EQUAL(after->ExpectedSlotCount, 4);
            CheckFairShareMetricsWithSubChunkSlotSize(testCtx, ui64(poolSize / 4) * chunkSize);
            testCtx.SafeRunOnPDisk([&](const NPDisk::TPDisk* pdisk) {
                UNIT_ASSERT_VALUES_EQUAL(pdisk->Cfg->ExpectedSlotSize, chunkSize - 1);
                UNIT_ASSERT_VALUES_EQUAL(pdisk->Cfg->ExpectedSlotCount, 4);
                UNIT_ASSERT_VALUES_EQUAL(pdisk->Cfg->SlotSizeInUnits, 4);
            });
        }

        testCtx.GracefulPDiskRestart();
        disk.InitFull(3);
        UNIT_ASSERT_VALUES_EQUAL(checkSpace()->TotalChunks, poolSize / 4);
        CheckFairShareMetricsWithSubChunkSlotSize(testCtx, ui64(poolSize / 4) * chunkSize);

        // Exactly one physical chunk is valid; zero still disables fixed-size quotas.
        testCtx.TestResponse<NPDisk::TEvChangeExpectedSlotCountResult>(
            NActors::NewEvent<NPDisk::TEvChangeExpectedSlotCount>(8, 0, chunkSize), NKikimrProto::OK);
        UNIT_ASSERT_VALUES_EQUAL(checkSpace()->TotalChunks, 3);
        testCtx.GracefulPDiskRestart();
        disk.InitFull(3);
        UNIT_ASSERT_VALUES_EQUAL(checkSpace()->TotalChunks, 3);
        testCtx.TestResponse<NPDisk::TEvChangeExpectedSlotCountResult>(
            NActors::NewEvent<NPDisk::TEvChangeExpectedSlotCount>(8, 2, 0), NKikimrProto::OK);
        UNIT_ASSERT_GT(checkSpace()->TotalChunks, 3);
    }

    Y_UNIT_TEST(ExpectedSlotSizeHardLimitRoundsDownToChunkSize) {
        TActorTestContext testCtx({
            .DiskSize = 1_GB,
            .ChunkSize = 1_MB,
        });

        const ui32 formatChunkSize = testCtx.SafeRunOnPDisk([](const NPDisk::TPDisk* pdisk) {
            return pdisk->Format.ChunkSize;
        });
        const ui64 expectedSlotSize = 3ull * formatChunkSize + 1;

        auto pdiskConfig = testCtx.GetPDiskConfig();
        pdiskConfig->ExpectedSlotSize = expectedSlotSize;
        testCtx.UpdateConfigRecreatePDisk(pdiskConfig);

        TVDiskMock vdisk(&testCtx);
        vdisk.InitFull();
        vdisk.SendEvLogSync();

        const auto evCheckSpaceResult = testCtx.TestResponse<NPDisk::TEvCheckSpaceResult>(
            NActors::NewEvent<NPDisk::TEvCheckSpace>(vdisk.PDiskParams->Owner, vdisk.PDiskParams->OwnerRound),
            NKikimrProto::OK);

        const ui32 expectedHardLimitChunks = expectedSlotSize / formatChunkSize;
        UNIT_ASSERT_VALUES_EQUAL(expectedHardLimitChunks, 3u);
        UNIT_ASSERT_VALUES_EQUAL(evCheckSpaceResult->TotalChunks, expectedHardLimitChunks);
        UNIT_ASSERT_LE(ui64(evCheckSpaceResult->TotalChunks) * formatChunkSize, expectedSlotSize);
    }

    Y_UNIT_TEST(ExpectedSlotSizeGroupSizeSurvivesRestartAndRuntimeChange) {
        TActorTestContext testCtx({.DiskSize = 1_GB, .ChunkSize = 1_MB});
        const ui32 chunkSize = testCtx.SafeRunOnPDisk([](const NPDisk::TPDisk* pdisk) {
            return pdisk->Format.ChunkSize;
        });
        auto config = testCtx.GetPDiskConfig();
        config->ExpectedSlotCount = 8;
        config->SlotSizeInUnits = 2;
        config->ExpectedSlotSize = 100ull * chunkSize + chunkSize - 1;
        testCtx.UpdateConfigRecreatePDisk(config);
        TVDiskMock single(&testCtx, true);
        TVDiskMock twice(&testCtx, true);
        single.InitFull(1);
        twice.InitFull(2);
        single.ReserveChunk(10);
        single.CommitReservedChunks();
        twice.ReserveChunk(10);
        twice.CommitReservedChunks();
        single.SendEvLogSync();
        twice.SendEvLogSync();

        auto check = [&](TVDiskMock& disk, ui32 quota, ui32 groupSizeInUnits, ui32 slotSizeInUnits, ui32 numActiveSlots) {
            const auto result = testCtx.TestResponse<NPDisk::TEvCheckSpaceResult>(
                NActors::NewEvent<NPDisk::TEvCheckSpace>(disk.PDiskParams->Owner, disk.PDiskParams->OwnerRound), NKikimrProto::OK);
            UNIT_ASSERT_VALUES_EQUAL(result->TotalChunks, quota);
            UNIT_ASSERT_VALUES_EQUAL(result->NumActiveSlots, numActiveSlots);
            UNIT_ASSERT_VALUES_EQUAL(testCtx.GetPDiskConfig()->SlotSizeInUnits, slotSizeInUnits);
            testCtx.SafeRunOnPDisk([&](NPDisk::TPDisk* pdisk) {
                const auto owner = disk.PDiskParams->Owner;
                UNIT_ASSERT_VALUES_EQUAL(pdisk->Keeper.GetOwnerWeight(owner), TPDiskConfig::GetOwnerWeight(groupSizeInUnits, slotSizeInUnits));
                auto* report = NActors::NewEvent<NPDisk::TEvWhiteboardReportResult>();
                report->PDiskState = std::make_unique<NNodeWhiteboard::TEvWhiteboard::TEvPDiskStateUpdate>();
                pdisk->InputRequest(pdisk->ReqCreator.CreateFromArgs<NPDisk::TWhiteboardReport>(testCtx.Sender, report));
            });
            const auto report = testCtx.Recv<NPDisk::TEvWhiteboardReportResult>();
            const ui64 roundedSlotSize = ui64(quota / groupSizeInUnits) * chunkSize;
            UNIT_ASSERT_VALUES_EQUAL(report->PDiskState->Record.GetEnforcedDynamicSlotSize(), roundedSlotSize);
            UNIT_ASSERT_VALUES_EQUAL(report->DiskMetrics->Record.GetPDisksMetrics(0).GetEnforcedDynamicSlotSize(),
                roundedSlotSize);
            bool found = false;
            for (size_t i = 0; i < report->VDiskStateVect.size(); ++i) {
                const auto& state = std::get<1>(report->VDiskStateVect[i]);
                if (state.GetGroupSizeInUnits() != groupSizeInUnits) {
                    continue;
                }
                found = true;
                const auto& metrics = report->DiskMetrics->Record.GetVDisksMetrics(i);
                UNIT_ASSERT_VALUES_EQUAL(state.GetAllocatedSize(), 10ull * chunkSize);
                UNIT_ASSERT_VALUES_EQUAL(state.GetAllocatedSize() + state.GetAvailableSize(), ui64(quota) * chunkSize);
                UNIT_ASSERT_VALUES_EQUAL(metrics.GetAllocatedSize(), state.GetAllocatedSize());
                UNIT_ASSERT_VALUES_EQUAL(metrics.GetAvailableSize(), state.GetAvailableSize());
                UNIT_ASSERT_GT(metrics.GetLightYellowLimitBytes(), 0);
                UNIT_ASSERT_DOUBLES_EQUAL(metrics.GetVDiskSlotUsage(),
                    100.0 * metrics.GetAllocatedSize() / metrics.GetLightYellowLimitBytes(), 1e-6);
                UNIT_ASSERT_DOUBLES_EQUAL(metrics.GetVDiskRawUsage(), 100.0 * 10 / quota, 1e-6);
                UNIT_ASSERT_DOUBLES_EQUAL(state.GetVDiskRawUsage(), metrics.GetVDiskRawUsage(), 1e-6);
            }
            UNIT_ASSERT(found);
        };
        check(single, 100, 1, 2, 2);
        check(twice, 200, 2, 2, 2);
        testCtx.GracefulPDiskRestart();
        single.InitFull(1);
        twice.InitFull(2);
        check(single, 100, 1, 2, 2);
        check(twice, 200, 2, 2, 2);
        testCtx.TestResponse<NPDisk::TEvChangeExpectedSlotCountResult>(
            NActors::NewEvent<NPDisk::TEvChangeExpectedSlotCount>(8, 0, 50ull * chunkSize + chunkSize - 1), NKikimrProto::OK);
        check(single, 50, 1, 0, 3);
        check(twice, 100, 2, 0, 3);

        testCtx.TestResponse<NPDisk::TEvYardResizeResult>(
            NActors::NewEvent<NPDisk::TEvYardResize>(twice.PDiskParams->Owner, twice.PDiskParams->OwnerRound, 3), NKikimrProto::OK);
        check(twice, 150, 3, 0, 4);

        testCtx.TestResponse<NPDisk::TEvChangeExpectedSlotCountResult>(
            NActors::NewEvent<NPDisk::TEvChangeExpectedSlotCount>(8, 2, 0), NKikimrProto::OK);
        const auto result = testCtx.TestResponse<NPDisk::TEvCheckSpaceResult>(
            NActors::NewEvent<NPDisk::TEvCheckSpace>(twice.PDiskParams->Owner, twice.PDiskParams->OwnerRound), NKikimrProto::OK);
        UNIT_ASSERT_VALUES_EQUAL(result->NumActiveSlots, 3);
        testCtx.SafeRunOnPDisk([&](NPDisk::TPDisk* pdisk) {
            UNIT_ASSERT_VALUES_EQUAL(pdisk->Keeper.GetOwnerWeight(single.PDiskParams->Owner), 1);
            UNIT_ASSERT_VALUES_EQUAL(pdisk->Keeper.GetOwnerWeight(twice.PDiskParams->Owner), 2);
        });

        testCtx.TestResponse<NPDisk::TEvChangeExpectedSlotCountResult>(
            NActors::NewEvent<NPDisk::TEvChangeExpectedSlotCount>(8, 0, 50ull * chunkSize + chunkSize - 1), NKikimrProto::OK);
        check(single, 50, 1, 0, 4);
        check(twice, 150, 3, 0, 4);
    }

    static std::pair<ui32, ui32> GetFormatChunkSizes(TActorTestContext& testCtx) {
        return testCtx.SafeRunOnPDisk([](const NPDisk::TPDisk* pdisk) {
            return std::make_pair(pdisk->Format.ChunkSize, pdisk->Format.GetUserAccessibleChunkSize());
        });
    }

    Y_UNIT_TEST(PhysicalChunkSizeIsUsedAsIs) {
        constexpr ui32 physicalChunkSize = 128_MB;
        TActorTestContext testCtx({
            .PhysicalChunkSize = physicalChunkSize,
        });

        const auto [formatChunkSize, userAccessibleChunkSize] = GetFormatChunkSizes(testCtx);
        UNIT_ASSERT_VALUES_EQUAL(formatChunkSize, physicalChunkSize);
        // The user-accessible size is what is left after the per-sector PDisk metadata.
        UNIT_ASSERT_LT(userAccessibleChunkSize, physicalChunkSize);

        TVDiskMock vdisk(&testCtx);
        vdisk.InitFull();
        UNIT_ASSERT_VALUES_EQUAL(vdisk.PDiskParams->ChunkSize, userAccessibleChunkSize);

        vdisk.ReserveChunk();
        vdisk.CommitReservedChunks();
        const ui32 chunk = *vdisk.Chunks[EChunkState::COMMITTED].begin();
        vdisk.SendEvLogSync();

        // A VDisk may use its whole user-accessible chunk, including the very last block.
        const TString writeData = PrepareData(vdisk.PDiskParams->AppendBlockSize);
        const ui32 offset = userAccessibleChunkSize - writeData.size();
        testCtx.TestResponse<NPDisk::TEvChunkWriteResult>(
            NActors::NewEvent<NPDisk::TEvChunkWrite>(vdisk.PDiskParams->Owner, vdisk.PDiskParams->OwnerRound,
                chunk, offset, new NPDisk::TEvChunkWrite::TAlignedParts(TString(writeData)), nullptr, false, 0),
            NKikimrProto::OK);

        const auto readRes = testCtx.TestResponse<NPDisk::TEvChunkReadResult>(
            NActors::NewEvent<NPDisk::TEvChunkRead>(vdisk.PDiskParams->Owner, vdisk.PDiskParams->OwnerRound,
                chunk, offset, writeData.size(), 0, nullptr),
            NKikimrProto::OK);
        UNIT_ASSERT_VALUES_EQUAL(readRes->Data.ToString(), writeData);
    }

    Y_UNIT_TEST(PhysicalChunkSizeAutomaticFormatting) {
        TActorTestContext testCtx({
            .PhysicalChunkSize = 128_MB,
            .InitiallyZeroed = true,
        });
        TVDiskMock vdisk(&testCtx);
        vdisk.InitFull();
        const auto [physical, usable] = GetFormatChunkSizes(testCtx);
        UNIT_ASSERT_VALUES_EQUAL(physical, 128_MB);
        UNIT_ASSERT_VALUES_EQUAL(vdisk.PDiskParams->ChunkSize, usable);
        UNIT_ASSERT_VALUES_EQUAL(usable % vdisk.PDiskParams->AppendBlockSize, 0);
    }

    Y_UNIT_TEST(PhysicalChunkSizeSmallDiskAutomaticFormatting) {
        TActorTestContext testCtx({
            .DiskSize = 10_GB,
            .PhysicalChunkSize = 128_MB,
            .SmallDisk = true,
            .InitiallyZeroed = true,
        });
        TVDiskMock vdisk(&testCtx);
        vdisk.InitFull();
        const auto [physical, usable] = GetFormatChunkSizes(testCtx);
        // The retry must preserve physical mode, rather than adding metadata headroom to 32 MiB.
        UNIT_ASSERT_VALUES_EQUAL(physical, NPDisk::SmallDiskMaximumChunkSize);
        UNIT_ASSERT_VALUES_EQUAL(vdisk.PDiskParams->ChunkSize, usable);
        UNIT_ASSERT_VALUES_EQUAL(usable % vdisk.PDiskParams->AppendBlockSize, 0);
        vdisk.ReserveChunk();
        vdisk.CommitReservedChunks();
        vdisk.SendEvLogSync();
    }

    Y_UNIT_TEST(PhysicalChunkSizeMustBeAligned) {
        TTestContext testCtx(true /*useSectorMap*/);
        ui32 chunkSize = 128_MB;
        // A multiple of the sector size, but not of NPDisk::ChunkSizeAlignment.
        const ui32 physicalChunkSize = 128_MB + (4 << 10);
        UNIT_ASSERT_EXCEPTION(FormatPDiskForTest(testCtx.Path, 1, chunkSize, 0, false, testCtx.SectorMap,
            false, false, true, std::nullopt, std::nullopt, physicalChunkSize), yexception);
    }

    Y_UNIT_TEST(PhysicalChunkSizeSurvivesConfigOptionRemoval) {
        constexpr ui32 physicalChunkSize = 128_MB;
        TActorTestContext testCtx({
            .PhysicalChunkSize = physicalChunkSize,
        });

        TVDiskMock vdisk(&testCtx);
        vdisk.InitFull();
        vdisk.ReserveChunk();
        vdisk.CommitReservedChunks();
        const ui32 chunk = *vdisk.Chunks[EChunkState::COMMITTED].begin();
        vdisk.SendEvLogSync();

        const TString writeData = PrepareData(4096);
        testCtx.TestResponse<NPDisk::TEvChunkWriteResult>(
            NActors::NewEvent<NPDisk::TEvChunkWrite>(vdisk.PDiskParams->Owner, vdisk.PDiskParams->OwnerRound,
                chunk, 0, new NPDisk::TEvChunkWrite::TAlignedParts(TString(writeData)), nullptr, false, 0),
            NKikimrProto::OK);

        // The physical chunk size lives in the format record, so dropping the config option changes nothing.
        auto cfg = testCtx.GetPDiskConfig();
        cfg->PhysicalChunkSize = 0;
        testCtx.UpdateConfigRecreatePDisk(cfg);

        const auto [formatChunkSize, userAccessibleChunkSize] = GetFormatChunkSizes(testCtx);
        UNIT_ASSERT_VALUES_EQUAL(formatChunkSize, physicalChunkSize);

        vdisk.InitFull();
        UNIT_ASSERT_VALUES_EQUAL(vdisk.PDiskParams->ChunkSize, userAccessibleChunkSize);

        const auto readRes = testCtx.TestResponse<NPDisk::TEvChunkReadResult>(
            NActors::NewEvent<NPDisk::TEvChunkRead>(vdisk.PDiskParams->Owner, vdisk.PDiskParams->OwnerRound,
                chunk, 0, writeData.size(), 0, nullptr),
            NKikimrProto::OK);
        UNIT_ASSERT_VALUES_EQUAL(readRes->Data.ToString(), writeData);
    }

    Y_UNIT_TEST(PhysicalChunkSizeHasNoEffectWithoutFormatting) {
        TActorTestContext testCtx({});

        const auto [formatChunkSize, userAccessibleChunkSize] = GetFormatChunkSizes(testCtx);
        // Derived from the 128 MiB user-accessible default, so bigger than 128 MiB.
        UNIT_ASSERT_GT(formatChunkSize, 128_MB);

        TVDiskMock vdisk(&testCtx);
        vdisk.InitFull();
        vdisk.ReserveChunk();
        vdisk.CommitReservedChunks();
        const ui32 chunk = *vdisk.Chunks[EChunkState::COMMITTED].begin();
        vdisk.SendEvLogSync();

        const TString writeData = PrepareData(4096);
        testCtx.TestResponse<NPDisk::TEvChunkWriteResult>(
            NActors::NewEvent<NPDisk::TEvChunkWrite>(vdisk.PDiskParams->Owner, vdisk.PDiskParams->OwnerRound,
                chunk, 0, new NPDisk::TEvChunkWrite::TAlignedParts(TString(writeData)), nullptr, false, 0),
            NKikimrProto::OK);

        auto cfg = testCtx.GetPDiskConfig();
        cfg->PhysicalChunkSize = 128_MB;
        testCtx.UpdateConfigRecreatePDisk(cfg);

        const auto sizesAfterRestart = GetFormatChunkSizes(testCtx);
        UNIT_ASSERT_VALUES_EQUAL(sizesAfterRestart.first, formatChunkSize);
        UNIT_ASSERT_VALUES_EQUAL(sizesAfterRestart.second, userAccessibleChunkSize);

        vdisk.InitFull();
        const auto readRes = testCtx.TestResponse<NPDisk::TEvChunkReadResult>(
            NActors::NewEvent<NPDisk::TEvChunkRead>(vdisk.PDiskParams->Owner, vdisk.PDiskParams->OwnerRound,
                chunk, 0, writeData.size(), 0, nullptr),
            NKikimrProto::OK);
        UNIT_ASSERT_VALUES_EQUAL(readRes->Data.ToString(), writeData);
    }

    Y_UNIT_TEST(StaticGroupChunkReserve) {
        using TColor = NKikimrBlobStorage::TPDiskSpaceColor;

        TActorTestContext testCtx({});

        // TVDiskMock makes a group id with the top bit clear, i.e. a static group, unless asked otherwise
        TVDiskMock staticVDisk(&testCtx);
        TVDiskMock dynamicVDisk(&testCtx, true);
        staticVDisk.InitFull();
        dynamicVDisk.InitFull();

        auto checkSpace = [&](TVDiskMock &vdisk) {
            return testCtx.TestResponse<NPDisk::TEvCheckSpaceResult>(
                NActors::NewEvent<NPDisk::TEvCheckSpace>(vdisk.PDiskParams->Owner, vdisk.PDiskParams->OwnerRound),
                NKikimrProto::OK);
        };

        // The neighbour from the dynamic group takes chunks until it is told to stop taking user writes
        ui32 dynamicChunks = 0;
        while (StatusFlagToSpaceColor(checkSpace(dynamicVDisk)->StatusFlags) < TColor::YELLOW) {
            testCtx.TestResponse<NPDisk::TEvChunkReserveResult>(
                NActors::NewEvent<NPDisk::TEvChunkReserve>(dynamicVDisk.PDiskParams->Owner, dynamicVDisk.PDiskParams->OwnerRound, 1),
                NKikimrProto::OK);
            ++dynamicChunks;
        }
        UNIT_ASSERT_GT(dynamicChunks, 0);

        // The reserve of the static group VDisk is not reported to the neighbour, so it gives up while the reserve
        // is still there and the static group VDisk is still allowed to write
        auto dynamicSpace = checkSpace(dynamicVDisk);
        auto staticSpace = checkSpace(staticVDisk);
        UNIT_ASSERT_GT(staticSpace->FreeChunks, dynamicSpace->FreeChunks);
        UNIT_ASSERT_LT(StatusFlagToSpaceColor(staticSpace->StatusFlags), TColor::YELLOW);

        // And it can indeed allocate and commit chunks
        staticVDisk.ReserveChunk();
        staticVDisk.CommitReservedChunks();
        UNIT_ASSERT_GT(checkSpace(staticVDisk)->FreeChunks, 0);
    }

    Y_UNIT_TEST(SlotSizeBytesUsesFormulaUnlessExpectedSlotSizeIsSet) {
        TActorTestContext testCtx({
            .DiskSize = 1_GB,
            .ChunkSize = 1_MB,
        });

        const ui32 firstNodeId = testCtx.GetRuntime()->GetFirstNodeId();
        testCtx.GetRuntime()->SetDispatchTimeout(10 * TDuration::MilliSeconds(testCtx.GetPDiskConfig()->StatisticsUpdateIntervalMs));
        testCtx.GetRuntime()->RegisterService(NNodeWhiteboard::MakeNodeWhiteboardServiceId(firstNodeId), testCtx.Sender);

        auto waitForPDiskStateUpdate = [&](ui32 expectedSlotCount, ui64 expectedSlotSize) {
            for (ui32 i = 0; i < 10; ++i) {
                const auto evPDiskStateUpdate = testCtx.Recv<NNodeWhiteboard::TEvWhiteboard::TEvPDiskStateUpdate>();
                const NKikimrWhiteboard::TPDiskStateInfo& pdiskInfo = evPDiskStateUpdate->Record;
                if (pdiskInfo.GetExpectedSlotCount() == expectedSlotCount &&
                        pdiskInfo.GetExpectedSlotSize() == expectedSlotSize) {
                    return;
                }
            }
            UNIT_ASSERT_C(false, "No PDisk state update with expected slot settings received");
        };

        auto getSlotSizeBytes = [&] {
            return testCtx.SafeRunOnPDisk([](const NPDisk::TPDisk* pdisk) {
                return pdisk->Mon.SlotSizeBytes->Val();
            });
        };

        const ui32 expectedSlotCount = 4;
        const ui32 slotSizeInUnits = 0;

        testCtx.TestResponse<NPDisk::TEvChangeExpectedSlotCountResult>(
            NActors::NewEvent<NPDisk::TEvChangeExpectedSlotCount>(expectedSlotCount, slotSizeInUnits),
            NKikimrProto::OK);
        testCtx.Send(NActors::NewEvent<TEvents::TEvWakeup>());
        waitForPDiskStateUpdate(expectedSlotCount, 0);

        const ui64 formulaSlotSizeBytes = testCtx.SafeRunOnPDisk([&](const NPDisk::TPDisk* pdisk) {
            return ui64(pdisk->Keeper.GetUserChunkPoolSize() / expectedSlotCount) * ui64(pdisk->Format.ChunkSize);
        });
        UNIT_ASSERT_VALUES_EQUAL(getSlotSizeBytes(), formulaSlotSizeBytes);

        const ui32 chunkSize = GetFormatChunkSizes(testCtx).first;
        const ui64 expectedSlotSize = 3ull * chunkSize + 1;
        UNIT_ASSERT_VALUES_UNEQUAL(expectedSlotSize, formulaSlotSizeBytes);

        testCtx.TestResponse<NPDisk::TEvChangeExpectedSlotCountResult>(
            NActors::NewEvent<NPDisk::TEvChangeExpectedSlotCount>(expectedSlotCount, slotSizeInUnits, expectedSlotSize),
            NKikimrProto::OK);
        testCtx.Send(NActors::NewEvent<TEvents::TEvWakeup>());
        waitForPDiskStateUpdate(expectedSlotCount, expectedSlotSize);

        UNIT_ASSERT_VALUES_EQUAL(getSlotSizeBytes(), 3ull * chunkSize);
    }

    Y_UNIT_TEST(PDiskCapacityAlertWithFullCommonLog) {
        using TColor = NKikimrBlobStorage::TPDiskSpaceColor;

        TActorTestContext testCtx({
            .IsBad = false,
            .DiskSize = 1_GB,
            .ChunkSize = 1_MB,
        });

        const ui32 firstNodeId = testCtx.GetRuntime()->GetFirstNodeId();
        testCtx.GetRuntime()->SetDispatchTimeout(10 * TDuration::MilliSeconds(testCtx.GetPDiskConfig()->StatisticsUpdateIntervalMs));
        testCtx.GetRuntime()->RegisterService(NNodeWhiteboard::MakeNodeWhiteboardServiceId(firstNodeId), testCtx.Sender);

        TVDiskMock vdisk(&testCtx);
        vdisk.InitFull();
        vdisk.SendEvLogSync();

        // Fill the CommonLog by writing large log entries
        TRcBuf buf(TString(64_MB, 'a'));
        auto writeLog = [&]() {
            testCtx.Send(NActors::NewEvent<NPDisk::TEvLog>(vdisk.PDiskParams->Owner, vdisk.PDiskParams->OwnerRound, 0,
                        buf, vdisk.GetLsnSeg(), nullptr));
            const auto logRes = testCtx.Recv<NPDisk::TEvLogResult>();
            return logRes->Status;
        };

        while (writeLog() == NKikimrProto::OK) {}

        // State 1: VDisk is empty while CommonLog is full
        auto evCheckSpaceResult = testCtx.TestResponse<NPDisk::TEvCheckSpaceResult>(
            NActors::NewEvent<NPDisk::TEvCheckSpace>(vdisk.PDiskParams->Owner, vdisk.PDiskParams->OwnerRound),
            NKikimrProto::OK);
        Cerr << (TStringBuilder() << "Got " << evCheckSpaceResult->ToString() << Endl);
        UNIT_ASSERT_VALUES_EQUAL(evCheckSpaceResult->UsedChunks, 0);
        UNIT_ASSERT_VALUES_EQUAL(StatusFlagToSpaceColor(evCheckSpaceResult->StatusFlags), TColor::GREEN);
        UNIT_ASSERT_VALUES_EQUAL(StatusFlagToSpaceColor(evCheckSpaceResult->LogStatusFlags), TColor::ORANGE);

        bool foundPDiskCapacityAlert = false;
        for (int num_inspect = 10; num_inspect > 0; --num_inspect) {
            const auto evPDiskStateUpdate = testCtx.Recv<NNodeWhiteboard::TEvWhiteboard::TEvPDiskStateUpdate>();
            NKikimrWhiteboard::TPDiskStateInfo pdiskInfo = evPDiskStateUpdate->Record;
            Cerr << (TStringBuilder() << "Got EvPDiskStateUpdate {" << pdiskInfo.ShortDebugString() << "}" << Endl);
            if (!pdiskInfo.HasPDiskCapacityAlert()) {
                continue;
            }
            UNIT_ASSERT_VALUES_EQUAL(pdiskInfo.GetPDiskCapacityAlert(), TColor::ORANGE);
            foundPDiskCapacityAlert = true;
            break;
        }
        UNIT_ASSERT_C(foundPDiskCapacityAlert, "No TEvPDiskStateUpdate with PDiskCapacityAlert received");
    }

    Y_UNIT_TEST(TestChunkWriteCrossOwner) {
        TActorTestContext testCtx{{}};

        TVDiskMock vdisk1(&testCtx);
        TVDiskMock vdisk2(&testCtx);

        vdisk1.InitFull();
        vdisk2.InitFull();

        vdisk1.ReserveChunk();
        vdisk2.ReserveChunk();

        vdisk1.CommitReservedChunks();
        vdisk2.CommitReservedChunks();

        UNIT_ASSERT(vdisk1.Chunks[EChunkState::COMMITTED].size() == 1);
        UNIT_ASSERT(vdisk2.Chunks[EChunkState::COMMITTED].size() == 1);

        auto chunk1 = *vdisk1.Chunks[EChunkState::COMMITTED].begin();
        auto chunk2 = *vdisk2.Chunks[EChunkState::COMMITTED].begin();

        auto parts = MakeIntrusive<NPDisk::TEvChunkWrite::TAlignedParts>(TString(123, '0'));

        // write to own chunk is OK
        testCtx.TestResponse<NPDisk::TEvChunkWriteResult>(NActors::NewEvent<NPDisk::TEvChunkWrite>(
            vdisk1.PDiskParams->Owner, vdisk1.PDiskParams->OwnerRound,
            chunk1, 0, parts, nullptr, false, 0),
            NKikimrProto::OK);
        testCtx.TestResponse<NPDisk::TEvChunkWriteResult>(NActors::NewEvent<NPDisk::TEvChunkWrite>(
            vdisk2.PDiskParams->Owner, vdisk2.PDiskParams->OwnerRound,
            chunk2, 0, parts, nullptr, false, 0),
            NKikimrProto::OK);

        // write to neighbour's chunk is ERROR
        testCtx.TestResponse<NPDisk::TEvChunkWriteResult>(NActors::NewEvent<NPDisk::TEvChunkWrite>(
            vdisk1.PDiskParams->Owner, vdisk1.PDiskParams->OwnerRound,
            chunk2, 0, parts, nullptr, false, 0),
            NKikimrProto::ERROR);
        testCtx.TestResponse<NPDisk::TEvChunkWriteResult>(NActors::NewEvent<NPDisk::TEvChunkWrite>(
            vdisk2.PDiskParams->Owner, vdisk2.PDiskParams->OwnerRound,
            chunk1, 0, parts, nullptr, false, 0),
            NKikimrProto::ERROR);
    }

    Y_UNIT_TEST(AllRequestsAreAnsweredOnPDiskRestart) {
        TActorTestContext::TSettings settings{};
        settings.IsBad = false;
        TActorTestContext testCtx(settings);
        TVDiskMock vdisk(&testCtx);

        vdisk.InitFull();
        vdisk.ReserveChunk();
        vdisk.CommitReservedChunks();
        UNIT_ASSERT(vdisk.Chunks[EChunkState::COMMITTED].size() == 1);
        auto chunk = *vdisk.Chunks[EChunkState::COMMITTED].begin();

        ui32 logBuffSize = 250;
        ui32 chunkBuffSize = 128_KB;

        for (ui32 testCase = 0; testCase < 8; testCase++) {
            Cerr << "restart# " << bool(testCase & 4) << " start with noop scheduler# " << bool(testCase & 1)
                << " end with noop scheduler# " << bool(testCase & 2) << Endl;
            testCtx.SafeRunOnPDisk([=] (NPDisk::TPDisk* pdisk) {
                pdisk->UseNoopSchedulerHDD = testCase & 1;
                pdisk->UseNoopSchedulerSSD = testCase & 1;
            });

            vdisk.InitFull();
            for (ui32 i = 0; i < 100; ++i) {
                testCtx.Send(NActors::NewEvent<NPDisk::TEvLog>(
                    vdisk.PDiskParams->Owner, vdisk.PDiskParams->OwnerRound, 0, TRcBuf(PrepareData(logBuffSize)), vdisk.GetLsnSeg(), nullptr));
                auto parts = MakeIntrusive<NPDisk::TEvChunkWrite::TAlignedParts>(PrepareData(chunkBuffSize));
                testCtx.Send(NActors::NewEvent<NPDisk::TEvChunkWrite>(
                    vdisk.PDiskParams->Owner, vdisk.PDiskParams->OwnerRound,
                    chunk, 0, parts, nullptr, false, 0));
                testCtx.Send(NActors::NewEvent<NPDisk::TEvChunkRead>(
                    vdisk.PDiskParams->Owner, vdisk.PDiskParams->OwnerRound,
                    chunk, 0, chunkBuffSize, 0, nullptr));
            }

            if (testCase & 4) {
                Cerr << "restart" << Endl;
                testCtx.RestartPDiskSync();
            }

            testCtx.SafeRunOnPDisk([=] (NPDisk::TPDisk* pdisk) {
                pdisk->UseNoopSchedulerHDD = testCase & 2;
                pdisk->UseNoopSchedulerSSD = testCase & 2;
            });


            for (ui32 i = 0; i < 100; ++i) {
                auto read = testCtx.Recv<NPDisk::TEvChunkReadResult>();
            }
            Cerr << "all chunk reads are received" << Endl;

            for (ui32 i = 0; i < 100; ++i) {
                auto write = testCtx.Recv<NPDisk::TEvChunkWriteResult>();
            }
            Cerr << "all chunk writes are received" << Endl;

            for (ui32 i = 0; i < 100;) {
                auto result = testCtx.Recv<NPDisk::TEvLogResult>();
                i += result->Results.size();
            }
            Cerr << "all log writes are received" << Endl;
        }
    }

    NPDisk::TEvChunkWrite::TPartsPtr GenAlignedPart(size_t size, bool useRope) {
        if (useRope) {
            TRope rope(PrepareData(size));
            return MakeIntrusive<NPDisk::TEvChunkWrite::TRopeAlignedParts>(std::move(rope), size);
        } else {
            static TString data = PrepareData(size);
            TString copy = data;
            return MakeIntrusive<NPDisk::TEvChunkWrite::TAlignedParts>(std::move(copy));
        }
    }

    TString ConvertIPartsToString(NPDisk::TEvChunkWrite::IParts* parts) {
        auto data = TString::Uninitialized(parts->ByteSize());
        char *ptr = data.Detach();
        for (ui32 i = 0; i < parts->Size(); ++i) {
            auto [buf, bufSize] = (*parts)[i];
            memcpy(ptr, buf, bufSize);
            ptr += bufSize;
        }
        return data;
    }

    void ChunkWriteDifferentOffsetAndSizeImpl(bool plainDataChunks, bool rdmaAlloc) {
        TActorTestContext testCtx({
            .PlainDataChunks = plainDataChunks,
            .UseRdmaAllocator = rdmaAlloc,
        });
        Cerr << "plainDataChunks# " << plainDataChunks << Endl;

        TVDiskMock vdisk(&testCtx);
        vdisk.InitFull();

        vdisk.ReserveChunk();
        vdisk.CommitReservedChunks();
        UNIT_ASSERT(vdisk.Chunks[EChunkState::COMMITTED].size() == 1);
        const ui32 reservedChunk = *vdisk.Chunks[EChunkState::COMMITTED].begin();

        auto seed = TInstant::Now().MicroSeconds();
        Cerr << "seed# " << seed << Endl;
        TReallyFastRng32 rng(seed);

        auto blockSize = vdisk.PDiskParams->AppendBlockSize;
        size_t maxSize = 8 * blockSize;
        for (ui32 offset = 0; offset <= vdisk.PDiskParams->ChunkSize - maxSize; offset += rng.Uniform(vdisk.PDiskParams->ChunkSize / 100)) {
            offset = offset / blockSize * blockSize;
            auto size = rng.Uniform(1, maxSize + 1); // + 1 for maxSize to be included in distribution
            Cerr << "offset# " << offset << " size# " << size << Endl;
            NPDisk::TEvChunkWrite::TPartsPtr parts = GenParts(rng, size);
            testCtx.TestResponse<NPDisk::TEvChunkWriteResult>(
                    NActors::NewEvent<NPDisk::TEvChunkWrite>(vdisk.PDiskParams->Owner, vdisk.PDiskParams->OwnerRound,
                        reservedChunk, offset, parts, nullptr, false, 0),
                    NKikimrProto::OK);
            auto res = testCtx.TestResponse<NPDisk::TEvChunkReadResult>(
                    NActors::NewEvent<NPDisk::TEvChunkRead>(vdisk.PDiskParams->Owner, vdisk.PDiskParams->OwnerRound,
                        reservedChunk, offset, size, 0, nullptr),
                    NKikimrProto::OK);
            Cerr << ConvertIPartsToString(parts.Get()).size() << " ?= " << res->Data.ToString().size() << Endl;
            UNIT_ASSERT_EQUAL(ConvertIPartsToString(parts.Get()).size(), res->Data.ToString().size());

            if (false) {
                Cerr << "ConvertIPartsToString(parts.Get())# ";
                Cerr << ConvertIPartsToString(parts.Get()).Quote() << Endl;
                Cerr << "res->Data.ToString()# ";
                auto x = res->Data.ToString();
                Cerr << TString(x.data(), x.size()).Quote() << Endl;
            }
            UNIT_ASSERT(ConvertIPartsToString(parts.Get()) == res->Data.ToString().Slice());
        }
    }

    Y_UNIT_TEST(ChunkWriteDifferentOffsetAndSize) {
        for (ui32 i = 0; i <= 1; ++i) {
            ChunkWriteDifferentOffsetAndSizeImpl(i & 1, false);
        }
    }

    Y_UNIT_TEST(PlainChunksWriteReadALot) {
        TActorTestContext testCtx{{
            .PlainDataChunks = true,
        }};

        TVDiskMock vdisk(&testCtx);
        vdisk.InitFull();

        for (ui32 i = 0; i < 10; ++i) {
            vdisk.ReserveChunk();
        }
        vdisk.CommitReservedChunks();
        UNIT_ASSERT(vdisk.Chunks[EChunkState::COMMITTED].size() >= 1);
        const ui32 reservedChunk = *vdisk.Chunks[EChunkState::COMMITTED].begin();

        auto seed = TInstant::Now().MicroSeconds();
        Cerr << "seed# " << seed << Endl;
        TReallyFastRng32 rng(seed);

        size_t size = 2_MB;
        const bool useRope = false;
        size = size / vdisk.PDiskParams->AppendBlockSize * vdisk.PDiskParams->AppendBlockSize;
        size_t written = 0;
        auto duration = TDuration::Seconds(15);
        TInstant end = TInstant::Now() + duration;
        while (TInstant::Now() < end) {
            for (ui32 offset = 0; offset <= vdisk.PDiskParams->ChunkSize - size; offset += size) {
                NPDisk::TEvChunkWrite::TPartsPtr parts = GenAlignedPart(size, useRope);
                testCtx.TestResponse<NPDisk::TEvChunkWriteResult>(
                        NActors::NewEvent<NPDisk::TEvChunkWrite>(vdisk.PDiskParams->Owner, vdisk.PDiskParams->OwnerRound,
                            reservedChunk, offset, parts, nullptr, false, 0),
                        NKikimrProto::OK);
                auto res = testCtx.TestResponse<NPDisk::TEvChunkReadResult>(
                        NActors::NewEvent<NPDisk::TEvChunkRead>(vdisk.PDiskParams->Owner, vdisk.PDiskParams->OwnerRound,
                            reservedChunk, offset, size, 0, nullptr),
                        NKikimrProto::OK);
                written += size;
                UNIT_ASSERT_EQUAL(ConvertIPartsToString(parts.Get()).size(), res->Data.ToString().size());

                if (false) {
                    Cerr << "ConvertIPartsToString(parts.Get())# ";
                    Cerr << ConvertIPartsToString(parts.Get()).Quote() << Endl;
                    Cerr << "res->Data.ToString()# ";
                    auto x = res->Data.ToString();
                    Cerr << TString(x.data(), x.size()).Quote() << Endl;
                }
                UNIT_ASSERT(ConvertIPartsToString(parts.Get()) == res->Data.ToString().Slice());
            }
        }
        Cerr << " total_speed# " << 2 * written / duration.SecondsFloat() / 1e9 << " GB/s" << Endl;
    }

    Y_UNIT_TEST(ChunkWriteBadOffset) {
        for (bool encryption: {true, false}) {
            TActorTestContext::TSettings settings{};
            settings.EnableFormatAndMetadataEncryption = encryption;
            settings.EnableSectorEncryption = encryption;
            TActorTestContext testCtx(settings);

            TVDiskMock vdisk(&testCtx);
            vdisk.InitFull();

            vdisk.ReserveChunk();
            vdisk.CommitReservedChunks();
            UNIT_ASSERT(vdisk.Chunks[EChunkState::COMMITTED].size() == 1);
            const ui32 reservedChunk = *vdisk.Chunks[EChunkState::COMMITTED].begin();

            auto seed = TInstant::Now().MicroSeconds();
            Cerr << "seed# " << seed << Endl;
            TReallyFastRng32 rng(seed);

            auto blockSize = vdisk.PDiskParams->AppendBlockSize;
            for (ui32 offset = 1; offset < blockSize; offset += rng.Uniform(1, blockSize / 20)) {
                NPDisk::TEvChunkWrite::TPartsPtr parts = GenParts(rng, 1);
                testCtx.TestResponse<NPDisk::TEvChunkWriteResult>(
                        NActors::NewEvent<NPDisk::TEvChunkWrite>(vdisk.PDiskParams->Owner, vdisk.PDiskParams->OwnerRound,
                            reservedChunk, offset, parts, nullptr, false, 0),
                        NKikimrProto::ERROR);
            }
        }
    }

    Y_UNIT_TEST(TestStartEncryptedOrPlainAndRestart) {
        for (ui32 plain = 0; plain <= 1; ++plain) {
            TActorTestContext testCtx({
                .PlainDataChunks = static_cast<bool>(plain),
            });
            TVDiskMock vdisk(&testCtx);

            vdisk.InitFull();
            vdisk.ReserveChunk();
            vdisk.CommitReservedChunks();
            UNIT_ASSERT(vdisk.Chunks[EChunkState::COMMITTED].size() == 1);
            auto chunk = *vdisk.Chunks[EChunkState::COMMITTED].begin();

            ui32 logBuffSize = 250;
            ui32 chunkBuffSize = 128_KB;

            for (ui32 testCase = 0; testCase < 4; testCase++) {
                Cerr << "testCase# " << testCase << Endl;
                auto cfg = testCtx.GetPDiskConfig();
                cfg->PlainDataChunks = testCase & 1;
                Cerr << "plainDataChunk# " << cfg->PlainDataChunks  << Endl;
                testCtx.UpdateConfigRecreatePDisk(cfg);

                vdisk.InitFull();
                for (ui32 i = 0; i < 100; ++i) {
                    testCtx.Send(NActors::NewEvent<NPDisk::TEvLog>(
                        vdisk.PDiskParams->Owner, vdisk.PDiskParams->OwnerRound, 0, TRcBuf(PrepareData(logBuffSize)), vdisk.GetLsnSeg(), nullptr));
                    auto parts = MakeIntrusive<NPDisk::TEvChunkWrite::TAlignedParts>(PrepareData(chunkBuffSize));
                    testCtx.Send(NActors::NewEvent<NPDisk::TEvChunkWrite>(
                        vdisk.PDiskParams->Owner, vdisk.PDiskParams->OwnerRound,
                        chunk, 0, parts, nullptr, false, 0));
                    testCtx.Send(NActors::NewEvent<NPDisk::TEvChunkRead>(
                        vdisk.PDiskParams->Owner, vdisk.PDiskParams->OwnerRound,
                        chunk, 0, chunkBuffSize, 0, nullptr));
                }

                if (testCase & 2) {
                    Cerr << "restart" << Endl;
                    testCtx.RestartPDiskSync();
                }

                for (ui32 i = 0; i < 100; ++i) {
                    auto read = testCtx.Recv<NPDisk::TEvChunkReadResult>();
                }
                Cerr << "all chunk reads are received" << Endl;

                for (ui32 i = 0; i < 100; ++i) {
                    auto write = testCtx.Recv<NPDisk::TEvChunkWriteResult>();
                }
                Cerr << "all chunk writes are received" << Endl;

                for (ui32 i = 0; i < 100;) {
                    auto result = testCtx.Recv<NPDisk::TEvLogResult>();
                    i += result->Results.size();
                }
                Cerr << "all log writes are received" << Endl;
            }

            Cerr << "reformat" << Endl;
            auto cfg = testCtx.GetPDiskConfig();
            cfg->PlainDataChunks = true;
            testCtx.Settings.PlainDataChunks = true;
            testCtx.UpdateConfigRecreatePDisk(cfg, true);
            testCtx.TestResponse<NPDisk::TEvChunkReadResult>(
                NActors::NewEvent<NPDisk::TEvChunkRead>( vdisk.PDiskParams->Owner, vdisk.PDiskParams->OwnerRound,
                    chunk, 0, chunkBuffSize, 0, nullptr),
                NKikimrProto::CORRUPTED);

            TVDiskMock vdisk2(&testCtx);
            vdisk2.InitFull();
        }
    }

    std::map<ui8, double> GetChunkOperationPriorities(bool read, const std::vector<ui8>& priorities) {
        TActorTestContext testCtx{{}};
        auto ioDuration = TDuration::MilliSeconds(5);
        Cerr << "ioDuration# " << ioDuration << Endl;
        testCtx.TestCtx.SectorMap->ImitateRandomWait = {ioDuration, ioDuration};

        auto cfg = testCtx.GetPDiskConfig();
        cfg->SeparateHugePriorities = true;
        testCtx.UpdateConfigRecreatePDisk(cfg);

        TVDiskMock vdisk(&testCtx);
        vdisk.InitFull();

        size_t chunksToReserve = priorities.size();
        for (size_t i = 0; i < chunksToReserve; ++i) {
            vdisk.ReserveChunk();
        }

        vdisk.CommitReservedChunks();
        UNIT_ASSERT(vdisk.Chunks[EChunkState::COMMITTED].size() == chunksToReserve);
        std::vector<TChunkIdx> chunks;
        for (const auto& chunk : vdisk.Chunks[EChunkState::COMMITTED]) {
            chunks.push_back(chunk);
        }

        auto seed = TInstant::Now().MicroSeconds();
        Cerr << "seed# " << seed << Endl;
        TReallyFastRng32 rng(seed);
        size_t size = 128_KB;
        size = size / vdisk.PDiskParams->AppendBlockSize * vdisk.PDiskParams->AppendBlockSize;

        TSimpleTimer t;
        const size_t eventsToSend = 1000 * priorities.size();
        const size_t eventsToWait = eventsToSend / 5;
        NPDisk::TEvChunkWrite::TPartsPtr parts = GenParts(rng, size);


        testCtx.TestResponse<NPDisk::TEvYardControlResult>(
            NActors::NewEvent<NPDisk::TEvYardControl>(NPDisk::TEvYardControl::ActionPause, nullptr),
            NKikimrProto::OK);

        for (ui64 p = 0; p < priorities.size(); ++p) {
            for (size_t i = 0; i < eventsToSend; ++i) {
                if (read) {
                    testCtx.Send(NActors::NewEvent<NPDisk::TEvChunkRead>(vdisk.PDiskParams->Owner, vdisk.PDiskParams->OwnerRound,
                            chunks[p], 0, size, priorities[p], (void*)p));
                } else {
                    testCtx.Send(NActors::NewEvent<NPDisk::TEvChunkWrite>(vdisk.PDiskParams->Owner, vdisk.PDiskParams->OwnerRound,
                                chunks[p], 0, parts, (void*)p, false, priorities[p]));
                }
            }
        }
        Cout << (read ? "read" : "write") << " load. Time spent to send " << eventsToSend << " events# " << t.Get() << Endl;
        testCtx.TestResponse<NPDisk::TEvYardControlResult>(
            NActors::NewEvent<NPDisk::TEvYardControl>(NPDisk::TEvYardControl::ActionResume, nullptr),
            NKikimrProto::OK);

        std::vector<size_t> results(priorities.size(), 0);
        for (size_t i = 0; i < eventsToWait; ++i) {
            size_t cookie;
            if (read) {
                auto result = testCtx.Recv<NPDisk::TEvChunkReadResult>();
                cookie = (size_t)result->Cookie;
            } else {
                auto result = testCtx.Recv<NPDisk::TEvChunkWriteResult>();
                cookie = (size_t)result->Cookie;
            }
            results[cookie] += size;
        }
        auto max_v = *std::max_element(results.begin(), results.end());
        Cout << "bytes_max# " << max_v << " weights: " << Endl;
        std::map<ui8, double> shares;
        for (size_t i = 0; i < results.size(); ++i) {
            auto x = (double)results[i] / max_v;
            shares[priorities[i]] = x;
            Cout << "    " << Sprintf("%.3f", x) << " " << PriToString(priorities[i]) << Endl;
        }
        Cout << Endl;
        return shares;
    }

    Y_UNIT_TEST(ConfigureSchedulerAppliesWeights) {
        TActorTestContext testCtx{{}};
        TVDiskMock vdisk(&testCtx);
        vdisk.InitFull();

        const ui32 owner = vdisk.PDiskParams->Owner;
        const ui32 ownerRound = vdisk.PDiskParams->OwnerRound;

        TPDiskSchedulerConfig cfg;
        cfg.LowReadWeight = 42;

        auto *ev = NActors::NewEvent<NPDisk::TEvConfigureScheduler>(owner, ownerRound);
        ev->SchedulerCfg = cfg;
        testCtx.TestResponse<NPDisk::TEvConfigureSchedulerResult>(ev, NKikimrProto::OK);

        testCtx.SafeRunOnPDisk([&](NPDisk::TPDisk* pdisk) {
            auto* low = pdisk->ForsetiScheduler.GetCbs(owner, NPDisk::GateLow);
            UNIT_ASSERT(low);
            UNIT_ASSERT_EQUAL(low->Weight, cfg.LowReadWeight);
        });
    }

    Y_UNIT_TEST(ConfigureSchedulerWeightLimitAcrossOwners) {
        TActorTestContext testCtx{{}};
        TVDiskMock first(&testCtx, true);
        first.InitFull();
        const auto owner = first.PDiskParams->Owner;
        auto configure = [&](ui64 low, NKikimrProto::EReplyStatus expected) {
            auto* ev = NActors::NewEvent<NPDisk::TEvConfigureScheduler>(owner, first.PDiskParams->OwnerRound);
            ev->SchedulerCfg.LowReadWeight = low;
            testCtx.TestResponse<NPDisk::TEvConfigureSchedulerResult>(ev, expected);
        };
        // The default gates other than GateLow contribute 240 per owner.
        constexpr ui64 limit = Max<ui64>() / NPDisk::OwnerCount - 240;
        configure(limit, NKikimrProto::OK);
        configure(limit + 1, NKikimrProto::ERROR);

        TVDiskMock second(&testCtx, true);
        second.InitFull();
        const auto other = second.PDiskParams->Owner;
        UNIT_ASSERT(owner != other);
        testCtx.SafeRunOnPDisk([&](NPDisk::TPDisk* pdisk) {
            for (auto id : {owner, other}) {
                auto* low = pdisk->ForsetiScheduler.GetCbs(id, NPDisk::GateLow);
                UNIT_ASSERT(low);
                UNIT_ASSERT_VALUES_EQUAL(low->Weight, limit);
            }
        });
    }

    Y_UNIT_TEST(ConfigureSchedulerRejectsInvalidOverlay) {
        TPDiskSchedulerConfig cfg;
        NKikimrBlobStorage::TPDiskConfig drive;
        drive.SetLogWeight(1ull << 32);
        UNIT_ASSERT(!cfg.Apply(&drive));

        NKikimrBlobStorage::TPDiskConfig overlay;
        overlay.SetBytesSchedulerWeight(1ull << 32);
        overlay.SetLowReadWeight(42);
        UNIT_ASSERT(!TPDiskSchedulerConfig{}.Apply(&overlay));
        const auto before = cfg.ToString(false);
        UNIT_ASSERT(cfg.Apply(&overlay));
        UNIT_ASSERT_VALUES_EQUAL(cfg.ToString(false), before);
    }

    Y_UNIT_TEST(ConfigureSchedulerRejectsInvalidWeights) {
        TActorTestContext testCtx{{}};
        TVDiskMock vdisk(&testCtx);
        vdisk.InitFull();

        const auto owner = vdisk.PDiskParams->Owner;
        auto weights = [&] {
            return testCtx.SafeRunOnPDisk([&](NPDisk::TPDisk* pdisk) {
                TVector<ui64> values;
                for (ui8 gate = NPDisk::GateLog; gate <= NPDisk::GateLow; ++gate) {
                    if (auto* cbs = pdisk->ForsetiScheduler.GetCbs(owner, gate)) {
                        values.push_back(cbs->Weight);
                    }
                }
                return std::pair{pdisk->Cfg->SchedulerCfg.ToString(false), values};
            });
        };
        const auto before = weights();
        auto reject = [&](const TPDiskSchedulerConfig& cfg) {
            auto* ev = NActors::NewEvent<NPDisk::TEvConfigureScheduler>(owner, vdisk.PDiskParams->OwnerRound);
            ev->SchedulerCfg = cfg;
            testCtx.TestResponse<NPDisk::TEvConfigureSchedulerResult>(ev, NKikimrProto::ERROR);
            UNIT_ASSERT(weights() == before);
        };

        reject({.LogWeight = 42, .LowReadWeight = 0});
        reject({.BytesSchedulerWeight = 1ull << 32, .LogWeight = 1ull << 32});
        reject({.SyncLogWeight = Max<ui64>()});
        reject({.LogWeight = Max<ui64>()});
        reject({.LowReadWeight = Max<ui64>()});
        // With the default weights, the remaining gates contribute 272 including system gates.
        reject({.LowReadWeight = Max<ui64>() - 271});

        testCtx.SafeRunOnPDisk([&](NPDisk::TPDisk* pdisk) {
            pdisk->ConfigureCbs(owner, NPDisk::GateLow, 0);
            UNIT_ASSERT_VALUES_EQUAL(pdisk->ForsetiScheduler.GetCbs(owner, NPDisk::GateLow)->Weight, 1);
        });
    }

    Y_UNIT_TEST(CheckChunkReadOperationPriorities) {
        using namespace NPriRead;
        std::vector<ui8> PriRead = {SyncLog, HullComp, HullOnlineRt, HullOnlineOther, HullLoad, HullLow};
        auto shares = GetChunkOperationPriorities(true, PriRead);

        // compare with 10% tolerance
        UNIT_ASSERT(shares[SyncLog] * 0.90 > shares[HullLoad]);
        UNIT_ASSERT(shares[HullLoad] * 0.90 > shares[HullOnlineRt]);
        UNIT_ASSERT(shares[HullOnlineRt] * 0.90 > shares[HullComp]);
        // test equality with 20% tolerance
        UNIT_ASSERT(shares[HullOnlineRt] * 0.80 < shares[HullOnlineOther] &&
                    shares[HullOnlineOther] * 0.80 < shares[HullOnlineRt]);
        UNIT_ASSERT(shares[HullComp] * 0.90 > shares[HullLow]);
    }

    Y_UNIT_TEST(CheckChunkWriteOperationPriorities) {
        using namespace NPriWrite;
        std::vector<ui8> PriWrite = {SyncLog, HullFresh, HullHugeAsyncBlob, HullHugeUserData, HullComp};
        auto shares = GetChunkOperationPriorities(false, PriWrite);

        // compare with 10% tolerance
        UNIT_ASSERT(shares[SyncLog] * 0.90 > shares[HullHugeUserData]);
        UNIT_ASSERT(shares[HullHugeUserData] * 0.90 > shares[HullComp]);
        // test equality with 20% tolerance
        UNIT_ASSERT(shares[HullHugeUserData] * 0.80 < shares[HullHugeAsyncBlob] &&
                    shares[HullHugeAsyncBlob] * 0.80 < shares[HullHugeUserData]);
        UNIT_ASSERT(shares[HullComp] * 0.90 > shares[HullFresh]);
    }

    Y_UNIT_TEST(CompactionWriteShouldNotAffectRtWriteLatency) {
        using namespace NPriWrite;

        TActorTestContext testCtx{{}};
        auto ioDuration = TDuration::MilliSeconds(5);
        testCtx.TestCtx.SectorMap->ImitateRandomWait = {ioDuration, TDuration::MicroSeconds(1)};

        auto cfg = testCtx.GetPDiskConfig();
        cfg->SeparateHugePriorities = true;
        cfg->UseBytesFlightControl = true;
        testCtx.UpdateConfigRecreatePDisk(cfg);

        TVDiskMock compVDisk(&testCtx);
        compVDisk.InitFull();
        TVDiskMock rtVDisk(&testCtx);
        rtVDisk.InitFull();

        constexpr ui32 compChunkCount = 32;
        constexpr ui32 rtChunkCount = 8;
        compVDisk.ReserveChunk(compChunkCount);
        compVDisk.CommitReservedChunks();
        rtVDisk.ReserveChunk(rtChunkCount);
        rtVDisk.CommitReservedChunks();

        TVector<TChunkIdx> compChunks(compVDisk.Chunks[EChunkState::COMMITTED].begin(),
                compVDisk.Chunks[EChunkState::COMMITTED].end());
        TVector<TChunkIdx> rtChunks(rtVDisk.Chunks[EChunkState::COMMITTED].begin(),
                rtVDisk.Chunks[EChunkState::COMMITTED].end());

        UNIT_ASSERT_VALUES_EQUAL(compChunks.size(), compChunkCount);
        UNIT_ASSERT_VALUES_EQUAL(rtChunks.size(), rtChunkCount);

        auto alignToAppendBlock = [] (size_t size, ui32 appendBlockSize) {
            return (size + appendBlockSize - 1) / appendBlockSize * appendBlockSize;
        };
        const size_t compWriteSize = alignToAppendBlock(2_MB, compVDisk.PDiskParams->AppendBlockSize);
        const size_t rtWriteSize = alignToAppendBlock(500_KB, rtVDisk.PDiskParams->AppendBlockSize);

        auto seed = TInstant::Now().MicroSeconds();
        Cerr << "seed# " << seed << Endl;
        TReallyFastRng32 rng(seed);
        auto compParts = GenParts(rng, compWriteSize);
        auto rtParts = GenParts(rng, rtWriteSize);

        constexpr ui32 compInflight = 10;
        constexpr ui32 compTotalWrites = 1000;
        constexpr ui32 compWritesPerRtWrite = 20;
        const ui32 rtTotalWrites = Max<ui32>(1, compTotalWrites / compWritesPerRtWrite);

        void* compCookie = reinterpret_cast<void*>(1);
        void* rtCookie = reinterpret_cast<void*>(2);

        // statistics section
        ui32 compSent = 0;
        ui32 compDone = 0;
        ui32 rtSent = 0;
        ui32 rtDone = 0;
        ui32 nextRtAtCompDone = 0;
        std::optional<TInstant> rtWriteStartedAt;
        TVector<double> rtLatenciesMs;
        ui64 compBytesWritten = 0;
        ui64 rtBytesWritten = 0;
        TSimpleTimer totalWriteTimer;

        auto sendCompWrite = [&] {
            const TChunkIdx chunk = compChunks[compSent % compChunks.size()];
            testCtx.Send(NActors::NewEvent<NPDisk::TEvChunkWrite>(
                    compVDisk.PDiskParams->Owner, compVDisk.PDiskParams->OwnerRound,
                    chunk, 0, compParts, compCookie, false, HullComp));
            ++compSent;
        };

        auto sendRtWrite = [&] {
            const TChunkIdx chunk = rtChunks[rtSent % rtChunks.size()];
            rtWriteStartedAt = TInstant::Now();
            // Intentional: write request with NPriRead::HullOnlineRt to reproduce production traffic tagging.
            testCtx.Send(NActors::NewEvent<NPDisk::TEvChunkWrite>(
                    rtVDisk.PDiskParams->Owner, rtVDisk.PDiskParams->OwnerRound,
                    chunk, 0, rtParts, rtCookie, false, NPriRead::HullOnlineRt));
            ++rtSent;
        };

        auto trySendRtWrite = [&] {
            if (!rtWriteStartedAt && rtSent < rtTotalWrites && compDone >= nextRtAtCompDone) {
                sendRtWrite();
                nextRtAtCompDone += compWritesPerRtWrite;
            }
        };

        for (ui32 i = 0; i < compInflight && compSent < compTotalWrites; ++i) {
            sendCompWrite();
        }
        trySendRtWrite();

        while (compDone < compTotalWrites || rtDone < rtTotalWrites) {
            auto result = testCtx.Recv<NPDisk::TEvChunkWriteResult>();
            UNIT_ASSERT_VALUES_EQUAL(result->Status, NKikimrProto::OK);

            if (result->Cookie == rtCookie) {
                UNIT_ASSERT(rtWriteStartedAt);
                const auto latency = TInstant::Now() - *rtWriteStartedAt;
                rtLatenciesMs.push_back((double)latency.MicroSeconds() / 1000.0);
                rtWriteStartedAt.reset();
                ++rtDone;
                rtBytesWritten += rtWriteSize;
            } else {
                UNIT_ASSERT_VALUES_EQUAL(result->Cookie, compCookie);
                ++compDone;
                compBytesWritten += compWriteSize;
                if (compSent < compTotalWrites) {
                    sendCompWrite();
                }
            }

            trySendRtWrite();
        }

        UNIT_ASSERT(!rtLatenciesMs.empty());
        UNIT_ASSERT_VALUES_EQUAL(rtDone, rtTotalWrites);

        double minLatencyMs = rtLatenciesMs.front();
        double maxLatencyMs = rtLatenciesMs.front();
        double avgLatencyMs = 0;
        for (double latencyMs : rtLatenciesMs) {
            minLatencyMs = Min(minLatencyMs, latencyMs);
            maxLatencyMs = Max(maxLatencyMs, latencyMs);
            avgLatencyMs += latencyMs;
        }
        avgLatencyMs /= rtLatenciesMs.size();

        Cout << "HullOnlineRt chunk write latency on vdisk2, ms:"
             << " min# " << Sprintf("%.3f", minLatencyMs)
             << " avg# " << Sprintf("%.3f", avgLatencyMs)
             << " max# " << Sprintf("%.3f", maxLatencyMs) << Endl;
        Cout << "HullOnlineRt chunk write latency samples on vdisk2, ms:";
        for (double latencyMs : rtLatenciesMs) {
            Cout << " " << Sprintf("%.3f", latencyMs);
        }
        Cout << Endl;

        const double durationSec = Max(totalWriteTimer.Get().SecondsFloat(), 1e-9);
        constexpr double bytesInMB = 1'000'000.0;
        constexpr double bytesInGB = 1'000'000'000.0;
        Cout << "Chunk write throughput:" << " duration_sec# " << Sprintf("%.3f", durationSec) << Endl
             << " comp_avg_speed# " << Sprintf("%.3f", (double)compBytesWritten / durationSec / bytesInMB) << "MB/s"
             << " rt_avg_speed# " << Sprintf("%.3f", (double)rtBytesWritten / durationSec / bytesInMB) << "MB/s" << Endl
             << " comp_written# " << Sprintf("%.3f", (double)compBytesWritten / bytesInGB) << "GB"
             << " rt_written# " << Sprintf("%.3f", (double)rtBytesWritten / bytesInGB) << "GB"
             << Endl;

        // All in-flight device requests are expected to complete before the new request starts.
        // This results in approximately 4x ioDuration latency. Additionally, there are
        // one request handled by the Submit thread and one by the PDisk main thread.
        //
        // In this test we observe ~35 ms, which is close to the theoretical expectation.
        // We use a ×10 margin in the assertion to avoid false positives due to timing noise.
        //
        // For comparison, the noop scheduler produces ~×60 latency in the same test.
        UNIT_ASSERT_LE(avgLatencyMs, ioDuration.MillisecondsFloat() * 10);
    }

    Y_UNIT_TEST(TestPDiskFormattingCases) {
        TActorTestContext testCtx{{}};
        auto cfg = testCtx.GetPDiskConfig();

        TVDiskMock vdisk(&testCtx);

        auto writeFormatArea = [&](bool fillWithGarbage, bool addIncompleteMagic) {
            constexpr ui32 formatAreaSize = NPDisk::FormatSectorSize * NPDisk::ReplicationFactor;
            NPDisk::TAlignedData data(formatAreaSize);
            ui8 fillByte = 0xab;
            memset(data.Get(), fillByte, data.Size());

            if (fillWithGarbage) {
                UNIT_ASSERT(testCtx.TestCtx.SectorMap->Write(data.Get(), data.Size(), 0));
            }

            if (addIncompleteMagic) {
                auto* magicBegin = reinterpret_cast<ui64*>(data.Get());
                auto* magicEnd = reinterpret_cast<ui64*>(data.Get() + NPDisk::MagicIncompleteFormatSize);
                for (auto* p = magicBegin; p != magicEnd; ++p) {
                    *p = NPDisk::MagicIncompleteFormat;
                }
                // write only one Format record
                UNIT_ASSERT(testCtx.TestCtx.SectorMap->Write(data.Get(), NPDisk::FormatSectorSize, 0));
            }
        };

        auto restartPDiskFromErrorState = [&] {
            testCtx.TestResponse<NPDisk::TEvYardControlResult>(
                NActors::NewEvent<NPDisk::TEvYardControl>(NPDisk::TEvYardControl::PDiskStart, reinterpret_cast<void*>(&testCtx.MainKey)),
                NKikimrProto::OK);
        };

        auto assertVDiskIsKnown = [&] {
            const ui64 expectedLogRecords = vdisk.OwnedLogRecords();
            vdisk.Init();
            UNIT_ASSERT_VALUES_EQUAL(vdisk.ReadLog(), expectedLogRecords);
            vdisk.CutLogAllButOne();
        };

        auto assertVDiskIsNew = [&] {
            vdisk.Init();
            UNIT_ASSERT_VALUES_EQUAL(vdisk.ReadLog(), 0);

            vdisk.Chunks.clear();
            vdisk.LastUsedLsn = 0;
            vdisk.FirstLsnToKeep = 1;
            vdisk.CutLogAllButOne();
        };

        auto assertVDiskInitFails = [&] {
            testCtx.Send(NActors::NewEvent<NPDisk::TEvYardInit>(TVDiskMock::OwnerRound.fetch_add(1), vdisk.VDiskID,
                testCtx.TestCtx.PDiskGuid, testCtx.Sender));
            const auto evInitRes = testCtx.Recv<NPDisk::TEvYardInitResult>();
            UNIT_ASSERT_C(evInitRes->Status != NKikimrProto::OK, evInitRes->ToString());
            UNIT_ASSERT_C(!evInitRes->ErrorReason.empty(), evInitRes->ToString());
        };

        // Test start

        assertVDiskIsNew();

        testCtx.UpdateConfigRecreatePDisk(cfg);
        assertVDiskIsKnown();

        writeFormatArea(false, true);
        testCtx.UpdateConfigRecreatePDisk(cfg);
        assertVDiskIsKnown();

        writeFormatArea(true, false);
        testCtx.UpdateConfigRecreatePDisk(cfg);
        assertVDiskInitFails();

        writeFormatArea(true, true);
        restartPDiskFromErrorState();
        assertVDiskIsNew();
    }

}

Y_UNIT_TEST_SUITE(PDiskCompatibilityInfo) {
    using TCurrent = NKikimrConfig::TCurrentCompatibilityInfo;
    std::unique_ptr<NPDisk::TEvYardInitResult> RestartPDisk(TActorTestContext& testCtx, ui32 pdiskId, TVDiskMock& vdisk, TCurrent* newInfo) {
        TCompatibilityInfoTest::Reset(newInfo);
        Y_UNUSED(pdiskId);
        testCtx.GracefulPDiskRestart();
        testCtx.Send(NActors::NewEvent<NPDisk::TEvYardInit>(vdisk.OwnerRound.fetch_add(1), vdisk.VDiskID, testCtx.TestCtx.PDiskGuid));
        return testCtx.Recv<NPDisk::TEvYardInitResult>();
    }

    void TestRestartWithDifferentVersion(TCurrent oldInfo, TCurrent newInfo, bool isCompatible, bool suppressCompatibilityCheck = false) {
        TCompatibilityInfoTest::Reset(&oldInfo);

        TActorTestContext testCtx({
            .IsBad = false,
            .SuppressCompatibilityCheck = suppressCompatibilityCheck,
        });

        TVDiskMock vdisk(&testCtx);
        vdisk.InitFull();
        vdisk.SendEvLogSync();
        auto pdiskId = testCtx.GetPDisk()->PCtx->PDiskId;

        const auto evInitRes = RestartPDisk(testCtx, pdiskId, vdisk, &newInfo);
        if (isCompatible) {
            UNIT_ASSERT(evInitRes->Status == NKikimrProto::OK);
        } else {
            UNIT_ASSERT(evInitRes->Status != NKikimrProto::OK);
        }
    }

    void TestMajorVerionMigration(TCurrent oldInfo, TCurrent intermediateInfo, TCurrent newInfo) {
        TCompatibilityInfoTest::Reset(&oldInfo);

        TActorTestContext testCtx({
            .IsBad = false,
            .SuppressCompatibilityCheck = false,
        });

        TVDiskMock vdisk(&testCtx);
        vdisk.InitFull();
        vdisk.SendEvLogSync();
        auto pdiskId = testCtx.GetPDisk()->PCtx->PDiskId;

        {
            const auto evInitRes = RestartPDisk(testCtx, pdiskId, vdisk, &intermediateInfo);
            UNIT_ASSERT(evInitRes->Status == NKikimrProto::OK);
        }

        {
            const auto evInitRes = RestartPDisk(testCtx, pdiskId, vdisk, &newInfo);
            UNIT_ASSERT(evInitRes->Status == NKikimrProto::OK);
        }
    }

    Y_UNIT_TEST(OldCompatible) {
        TestRestartWithDifferentVersion(
            TCompatibilityInfo::TProtoConstructor::TCurrentCompatibilityInfo{
                .Application = "ydb",
                .Version = TCompatibilityInfo::TProtoConstructor::TVersion{ .Year = 23, .Major = 1, .Minor = 26, .Hotfix = 0 },
            }.ToPB(),
            TCompatibilityInfo::TProtoConstructor::TCurrentCompatibilityInfo{
                .Application = "ydb",
                .Version = TCompatibilityInfo::TProtoConstructor::TVersion{ .Year = 23, .Major = 2, .Minor = 1, .Hotfix = 0 },
            }.ToPB(),
            true
        );
    }

    Y_UNIT_TEST(Incompatible) {
        TestRestartWithDifferentVersion(
            TCompatibilityInfo::TProtoConstructor::TCurrentCompatibilityInfo{
                .Application = "ydb",
                .Version = TCompatibilityInfo::TProtoConstructor::TVersion{ .Year = 23, .Major = 1, .Minor = 26, .Hotfix = 0 },
            }.ToPB(),
            TCompatibilityInfo::TProtoConstructor::TCurrentCompatibilityInfo{
                .Application = "ydb",
                .Version = TCompatibilityInfo::TProtoConstructor::TVersion{ .Year = 23, .Major = 3, .Minor = 1, .Hotfix = 0 },
            }.ToPB(),
            false
        );
    }

    Y_UNIT_TEST(NewIncompatibleWithDefault) {
        TestRestartWithDifferentVersion(
            TCompatibilityInfo::TProtoConstructor::TCurrentCompatibilityInfo{
                .Application = "ydb",
                .Version = TCompatibilityInfo::TProtoConstructor::TVersion{ .Year = 24, .Major = 3, .Minor = 1, .Hotfix = 0 },
            }.ToPB(),
            TCompatibilityInfo::TProtoConstructor::TCurrentCompatibilityInfo{
                .Application = "ydb",
                .Version = TCompatibilityInfo::TProtoConstructor::TVersion{ .Year = 24, .Major = 4, .Minor = 1, .Hotfix = 0 },
            }.ToPB(),
            true
        );
    }

    Y_UNIT_TEST(Trunk) {
        TestRestartWithDifferentVersion(
            TCompatibilityInfo::TProtoConstructor::TCurrentCompatibilityInfo{
                .Application = "ydb",
            }.ToPB(),
            TCompatibilityInfo::TProtoConstructor::TCurrentCompatibilityInfo{
                .Application = "ydb",
            }.ToPB(),
            true
        );
    }

    Y_UNIT_TEST(SuppressCompatibilityCheck) {
        TestRestartWithDifferentVersion(
            TCompatibilityInfo::TProtoConstructor::TCurrentCompatibilityInfo{
                .Application = "trunk",
            }.ToPB(),
            TCompatibilityInfo::TProtoConstructor::TCurrentCompatibilityInfo{
                .Application = "ydb",
                .Version = TCompatibilityInfo::TProtoConstructor::TVersion{ .Year = 23, .Major = 3, .Minor = 8, .Hotfix = 0 },
            }.ToPB(),
            true,
            true
        );
    }

    Y_UNIT_TEST(Migration) {
        TestMajorVerionMigration(
            TCompatibilityInfo::TProtoConstructor::TCurrentCompatibilityInfo{
                .Application = "ydb",
                .Version = TCompatibilityInfo::TProtoConstructor::TVersion{ .Year = 23, .Major = 3, .Minor = 20, .Hotfix = 0 },
            }.ToPB(),
            TCompatibilityInfo::TProtoConstructor::TCurrentCompatibilityInfo{
                .Application = "ydb",
                .Version = TCompatibilityInfo::TProtoConstructor::TVersion{ .Year = 23, .Major = 4, .Minor = 1, .Hotfix = 0 },
            }.ToPB(),
            TCompatibilityInfo::TProtoConstructor::TCurrentCompatibilityInfo{
                .Application = "ydb",
                .Version = TCompatibilityInfo::TProtoConstructor::TVersion{ .Year = 23, .Major = 5, .Minor = 1, .Hotfix = 0 },
            }.ToPB()
        );
    }

}


Y_UNIT_TEST_SUITE(WilsonTrace) {
    Y_UNIT_TEST(LogWriteChunkWriteChunkRead) {
        TActorTestContext testCtx{{}};
        auto* uploader = testCtx.WilsonUploader;

        TVDiskMock vdisk(&testCtx);
        vdisk.InitFull();

        vdisk.ReserveChunk();
        vdisk.CommitReservedChunks();
        const ui32 reservedChunk = *vdisk.Chunks[EChunkState::COMMITTED].begin();

        ui64 seed = 0;
        size_t size = 1_MB;
        size_t offset = 0;
        TReallyFastRng32 rng(seed);
        NPDisk::TEvChunkWrite::TPartsPtr parts = GenParts(rng, size);
        Ctest << "offset# " << offset << " size# " << size << Endl;
        testCtx.TestResponse<NPDisk::TEvChunkWriteResult>(
                NActors::NewEvent<NPDisk::TEvChunkWrite>(vdisk.PDiskParams->Owner, vdisk.PDiskParams->OwnerRound,
                    reservedChunk, offset, parts, nullptr, false, 0),
                NKikimrProto::OK);
        testCtx.TestResponse<NPDisk::TEvChunkReadResult>(
                NActors::NewEvent<NPDisk::TEvChunkRead>(vdisk.PDiskParams->Owner, vdisk.PDiskParams->OwnerRound,
                    reservedChunk, offset, size, 0, nullptr),
                NKikimrProto::OK);

        UNIT_ASSERT(uploader->BuildTraceTrees());

        UNIT_ASSERT(uploader->BuildTraceTrees());
        UNIT_ASSERT(uploader->Traces.size() > 0);

        TStringStream str;
        for (auto& [_, trace] : uploader->Traces) {
            str << trace.ToString() << Endl;
        }
        auto string = str.Str();
        Cerr << string;
        UNIT_ASSERT(string.Contains("LogWrite"));
        UNIT_ASSERT(string.Contains("LogRead"));
        UNIT_ASSERT(string.Contains("ChunkWrite"));
        UNIT_ASSERT(string.Contains("ChunkRead"));
    }
}


Y_UNIT_TEST_SUITE(ReadOnlyPDisk) {
    Y_UNIT_TEST(SimpleRestartReadOnly) {
        TActorTestContext testCtx{{}};

        auto cfg = testCtx.GetPDiskConfig();
        cfg->ReadOnly = true;
        testCtx.UpdateConfigRecreatePDisk(cfg);
    }

    Y_UNIT_TEST(StartReadOnlyUnformattedShouldFail) {
        TActorTestContext testCtx{{
            .ReadOnly = true,
        }};
        auto res = testCtx.TestResponse<NPDisk::TEvYardControlResult>(
                NActors::NewEvent<NPDisk::TEvYardControl>(NPDisk::TEvYardControl::PDiskStart, (void*)(&testCtx.MainKey)),
                NKikimrProto::CORRUPTED);

        UNIT_ASSERT_STRING_CONTAINS(res->ErrorReason, "Magic sector is not present on disk");
    }

    Y_UNIT_TEST(StartReadOnlyZeroedShouldFail) {
        TActorTestContext testCtx{{
            .ReadOnly = true,
            .InitiallyZeroed = true,
        }};
        auto res = testCtx.TestResponse<NPDisk::TEvYardControlResult>(
                NActors::NewEvent<NPDisk::TEvYardControl>(NPDisk::TEvYardControl::PDiskStart, (void*)(&testCtx.MainKey)),
                NKikimrProto::CORRUPTED);

        UNIT_ASSERT_STRING_CONTAINS(res->ErrorReason, "PDisk is in read-only mode");
    }

    Y_UNIT_TEST(StartWithDamagedFormatAndLogCopies) {
        TActorTestContext testCtx({
            .DiskSize = 1ull << 30,
            .ChunkSize = 1 << 20,
            .SmallDisk = true,
        });
        TVDiskMock vdisk(&testCtx);
        vdisk.InitFull();
        const auto format = testCtx.GetPDisk()->Format;
        vdisk.SendEvLogSync(format.ChunkSize);
        const ui64 sysLog = format.FirstSysLogSectorIdx() * format.SectorSize;
        const ui64 nextChunk = testCtx.SafeRunOnPDisk([](NPDisk::TPDisk* pdisk) {
            UNIT_ASSERT(pdisk->LogChunks.size() > 1);
            return pdisk->Format.Offset(pdisk->LogChunks.front().ChunkIdx, pdisk->UsableSectorsPerLogChunk());
        });

        // Damage the first sector of one format copy, one sys log copy and two next chunk references.
        const auto& map = testCtx.TestCtx.SectorMap;
        const TString zeroes(format.SectorSize, '\0');
        const ui64 damaged[] = {0, sysLog, nextChunk, nextChunk + format.SectorSize};
        for (ui64 offset : damaged) {
            UNIT_ASSERT(map->Write((const ui8*)zeroes.data(), zeroes.size(), offset));
        }
        auto read = [&](ui64 offset) {
            TString sector(format.SectorSize, '\0');
            UNIT_ASSERT(map->Read((ui8*)sector.Detach(), sector.size(), offset));
            return sector;
        };

        const auto writable = testCtx.GetPDiskConfig();
        auto readOnly = MakeIntrusive<TPDiskConfig>(*writable);
        readOnly->ReadOnly = true;
        for (ui32 i = 0; i < 2; ++i) {
            testCtx.UpdateConfigRecreatePDisk(readOnly);
            vdisk.Init();
            UNIT_ASSERT_VALUES_EQUAL(vdisk.ReadLog(), vdisk.OwnedLogRecords());
            for (ui64 offset : damaged) {
                UNIT_ASSERT(read(offset) == zeroes);
            }
        }

        testCtx.UpdateConfigRecreatePDisk(writable);
        testCtx.GetPDisk();
        testCtx.GetRuntime()->WaitFor("format and log copies to be repaired", [&] {
            return read(0) == read(2 * NPDisk::FormatSectorSize)
                && read(sysLog) == read(sysLog + format.SectorSize)
                && read(nextChunk) == read(nextChunk + 2 * format.SectorSize)
                && read(nextChunk + format.SectorSize) == read(nextChunk + 2 * format.SectorSize);
        }, TDuration::Seconds(10));
    }

    Y_UNIT_TEST(VDiskStartsOnReadOnlyPDisk) {
        TActorTestContext testCtx{{}};
        TVDiskMock vdisk(&testCtx);
        vdisk.InitFull();
        vdisk.SendEvLogSync();

        auto cfg = testCtx.GetPDiskConfig();
        cfg->ReadOnly = true;
        testCtx.UpdateConfigRecreatePDisk(cfg);

        vdisk.Init(); // Should start ok.
        vdisk.ReadLog(); // Should be able to read log.
    }

    template <class Request, class Response, NKikimrProto::EReplyStatus ExpectedStatus = NKikimrProto::CORRUPTED, class... Args>
    auto CheckReadOnlyRequest(Args&&... args) {
        return [args = std::make_tuple(std::forward<Args>(args)...)](TActorTestContext& testCtx) {
            Request* req = std::apply([](auto&&... unpackedArgs) {
                return NActors::NewEvent<Request>(std::forward<decltype(unpackedArgs)>(unpackedArgs)...);
            }, args);

            auto res = testCtx.TestResponse<Response>(req);

            UNIT_ASSERT_VALUES_EQUAL(res->Status, ExpectedStatus);
            UNIT_ASSERT_STRING_CONTAINS(res->ErrorReason, "PDisk is in read-only mode");
        };
    }

    Y_UNIT_TEST(ReadOnlyPDiskEvents) {
        TActorTestContext testCtx{{}};
        const ui32 firstNodeId = testCtx.GetRuntime()->GetFirstNodeId();
        // The actual value of SharedQuota.HardLimit internally initialized in TActorTestContext
        // Feel free to update if some day it changes
        const ui32 sharedQuota = 708;

        // Setup receiving whiteboard state updates
        testCtx.GetRuntime()->SetDispatchTimeout(10 * TDuration::MilliSeconds(testCtx.GetPDiskConfig()->StatisticsUpdateIntervalMs));
        testCtx.GetRuntime()->RegisterService(NNodeWhiteboard::MakeNodeWhiteboardServiceId(firstNodeId), testCtx.Sender);

        TVDiskMock vdisk(&testCtx);
        vdisk.InitFull();
        vdisk.SendEvLogSync();

        auto cfg = testCtx.GetPDiskConfig();
        cfg->ReadOnly = true;
        testCtx.UpdateConfigRecreatePDisk(cfg);

        vdisk.Init();
        vdisk.ReadLog();

        std::vector<std::function<void(TActorTestContext&)>> eventSenders = {
            // Should fail on writing log. (ERequestType::RequestLogWrite)
            CheckReadOnlyRequest<NPDisk::TEvLog, NPDisk::TEvLogResult>(
                vdisk.PDiskParams->Owner, vdisk.PDiskParams->OwnerRound, 0,
                TRcBuf(PrepareData(1)), TLsnSeg(), nullptr
            ),
            // Should fail on writing chunk. (ERequestType::RequestChunkWrite)
            CheckReadOnlyRequest<NPDisk::TEvChunkWrite, NPDisk::TEvChunkWriteResult>(
                vdisk.PDiskParams->Owner, vdisk.PDiskParams->OwnerRound,
                0, 0, nullptr, nullptr, false, 0
            ),
            // Should fail on reserving chunk. (ERequestType::RequestChunkReserve)
            CheckReadOnlyRequest<NPDisk::TEvChunkReserve, NPDisk::TEvChunkReserveResult>(
                vdisk.PDiskParams->Owner, vdisk.PDiskParams->OwnerRound, 1
            ),
            // Should fail on chunk lock. (ERequestType::RequestChunkLock)
            CheckReadOnlyRequest<NPDisk::TEvChunkLock, NPDisk::TEvChunkLockResult>(
                NPDisk::TEvChunkLock::ELockFrom::LOG, 0, NKikimrBlobStorage::TPDiskSpaceColor::YELLOW
            ),
            // Should fail on chunk unlock. (ERequestType::RequestChunkUnlock)
            CheckReadOnlyRequest<NPDisk::TEvChunkUnlock, NPDisk::TEvChunkUnlockResult>(
                NPDisk::TEvChunkLock::ELockFrom::LOG
            ),
            // Should fail on chunk forget. (ERequestType::RequestChunkForget)
            CheckReadOnlyRequest<NPDisk::TEvChunkForget, NPDisk::TEvChunkForgetResult>(
                vdisk.PDiskParams->Owner, vdisk.PDiskParams->OwnerRound + 1
            ),
            // Should fail on harakiri. (ERequestType::RequestHarakiri)
            CheckReadOnlyRequest<NPDisk::TEvHarakiri, NPDisk::TEvHarakiriResult>(
                vdisk.PDiskParams->Owner, vdisk.PDiskParams->OwnerRound + 1
            ),
            // Should fail on slaying vdisk. (ERequestType::RequestYardSlay)
            CheckReadOnlyRequest<NPDisk::TEvSlay, NPDisk::TEvSlayResult, NKikimrProto::NOTREADY>(
                vdisk.VDiskID, vdisk.PDiskParams->OwnerRound + 1, 0, 0
            )
        };

        for (auto sender : eventSenders) {
            sender(testCtx);
        }

        using TColor = NKikimrBlobStorage::TPDiskSpaceColor;
        using NTestSuiteTPDiskTest::AwaitAndCheckEvPDiskStateUpdate;
        using NTestSuiteTPDiskTest::CheckEvCheckSpace;

        testCtx.TestResponse<NPDisk::TEvYardResizeResult>(
            NActors::NewEvent<NPDisk::TEvYardResize>(vdisk.PDiskParams->Owner, vdisk.PDiskParams->OwnerRound, 4u),
            NKikimrProto::OK);

        AwaitAndCheckEvPDiskStateUpdate(testCtx, 0u, 4);
        CheckEvCheckSpace(testCtx, vdisk, sharedQuota, sharedQuota, 0, 0.0, 0.0, 0.0, 1, 4, TColor::GREEN);

        testCtx.TestResponse<NPDisk::TEvChangeExpectedSlotCountResult>(
            NActors::NewEvent<NPDisk::TEvChangeExpectedSlotCount>(8, 2u),
            NKikimrProto::OK);
        auto pdiskConfig = testCtx.GetPDiskConfig();
        UNIT_ASSERT_VALUES_EQUAL(pdiskConfig->ExpectedSlotCount, 8);
        UNIT_ASSERT_VALUES_EQUAL(pdiskConfig->SlotSizeInUnits, 2u);

        AwaitAndCheckEvPDiskStateUpdate(testCtx, 2u, 2);
        CheckEvCheckSpace(testCtx, vdisk, sharedQuota, sharedQuota/8*2, 0, 0.0, 0.0, 0.0, 1, 2, TColor::GREEN);
    }
}

Y_UNIT_TEST_SUITE(ShredPDisk) {
    Y_UNIT_TEST(EmptyShred) {
        ui64 shredGeneration = 1;
        TActorTestContext testCtx{{}};
        TVDiskMock vdisk(&testCtx);
        auto res = testCtx.TestResponse<NPDisk::TEvShredPDiskResult>(NActors::NewEvent<NPDisk::TEvShredPDisk>(shredGeneration), NKikimrProto::OK);
        UNIT_ASSERT_VALUES_EQUAL(res->ErrorReason, "");
        UNIT_ASSERT_VALUES_EQUAL(res->ShredGeneration, shredGeneration);
    }
    Y_UNIT_TEST(SimpleShred) {
        ui64 shredGeneration = 1;
        TActorTestContext testCtx{{}};
        TVDiskMock vdisk(&testCtx);
        vdisk.InitFull();
        vdisk.SendEvLogSync();
        testCtx.Send(NActors::NewEvent<NPDisk::TEvShredPDisk>(shredGeneration));
        vdisk.RespondToPreShredCompact(shredGeneration, NKikimrProto::OK, "");
        vdisk.RespondToCutLog();
        auto res = testCtx.TestResponse<NPDisk::TEvShredPDiskResult>(nullptr, NKikimrProto::OK);
        UNIT_ASSERT_VALUES_EQUAL(res->ErrorReason, "");
        UNIT_ASSERT_VALUES_EQUAL(res->ShredGeneration, shredGeneration);
    }
    Y_UNIT_TEST(SimpleShredRepeat) {
        ui64 shredGeneration = 1;
        TActorTestContext testCtx{{}};
        TVDiskMock vdisk(&testCtx);
        vdisk.InitFull();
        vdisk.SendEvLogSync();
        testCtx.Send(NActors::NewEvent<NPDisk::TEvShredPDisk>(shredGeneration));
        vdisk.RespondToPreShredCompact(shredGeneration, NKikimrProto::OK, "");
        vdisk.RespondToCutLog();
        auto res = testCtx.TestResponse<NPDisk::TEvShredPDiskResult>(nullptr, NKikimrProto::OK);
        UNIT_ASSERT_VALUES_EQUAL(res->ErrorReason, "");
        UNIT_ASSERT_VALUES_EQUAL(res->ShredGeneration, shredGeneration);

        testCtx.Send(NActors::NewEvent<NPDisk::TEvShredPDisk>(shredGeneration));
        res = testCtx.TestResponse<NPDisk::TEvShredPDiskResult>(nullptr, NKikimrProto::OK);
        UNIT_ASSERT_VALUES_EQUAL(res->ShredGeneration, shredGeneration);
    }
    Y_UNIT_TEST(SimpleShredRepeatAfterPDiskRestart) {
        ui64 shredGeneration = 1;
        TActorTestContext testCtx{{}};
        TVDiskMock vdisk(&testCtx);
        vdisk.InitFull();
        vdisk.SendEvLogSync();
        testCtx.Send(NActors::NewEvent<NPDisk::TEvShredPDisk>(shredGeneration));
        vdisk.RespondToPreShredCompact(shredGeneration, NKikimrProto::OK, "");
        vdisk.RespondToCutLog();
        auto res = testCtx.TestResponse<NPDisk::TEvShredPDiskResult>(nullptr, NKikimrProto::OK);
        UNIT_ASSERT_VALUES_EQUAL(res->ErrorReason, "");
        UNIT_ASSERT_VALUES_EQUAL(res->ShredGeneration, shredGeneration);

        testCtx.RestartPDiskSync();
        vdisk.InitFull();
        vdisk.SendEvLogSync();
        testCtx.Send(NActors::NewEvent<NPDisk::TEvShredPDisk>(shredGeneration));
        res = testCtx.TestResponse<NPDisk::TEvShredPDiskResult>(nullptr, NKikimrProto::OK);
        UNIT_ASSERT_VALUES_EQUAL(res->ShredGeneration, shredGeneration);
    }
    Y_UNIT_TEST(SimpleShredDirtyChunks) {
        ui64 shredGeneration = 1;
        TActorTestContext testCtx{{}};
        TVDiskMock vdisk(&testCtx);
        vdisk.InitFull();
        vdisk.SendEvLogSync();
        vdisk.ReserveChunk();
        vdisk.CommitReservedChunks();
        vdisk.MarkCommitedChunksDirty();
        testCtx.Send(NActors::NewEvent<NPDisk::TEvShredPDisk>(shredGeneration));
        vdisk.RespondToPreShredCompact(shredGeneration, NKikimrProto::OK, "");
        if (NPDisk::TPDisk::IS_SHRED_ENABLED) {
            vdisk.RespondToShred(shredGeneration, NKikimrProto::OK, "");
        }
        vdisk.RespondToCutLog();
        auto res = testCtx.TestResponse<NPDisk::TEvShredPDiskResult>(nullptr, NKikimrProto::OK);
        UNIT_ASSERT_VALUES_EQUAL(res->ErrorReason, "");
        UNIT_ASSERT_VALUES_EQUAL(res->ShredGeneration, shredGeneration);
    }
    Y_UNIT_TEST(KillVDiskWhilePreShredding) {
        ui64 shredGeneration = 1;
        TActorTestContext testCtx{{}};
        TVDiskMock vdisk(&testCtx);
        vdisk.InitFull();
        vdisk.SendEvLogSync();
        testCtx.Send(NActors::NewEvent<NPDisk::TEvShredPDisk>(shredGeneration));
        auto evReq = testCtx.Recv<NPDisk::TEvPreShredCompactVDisk>();
        UNIT_ASSERT_VALUES_UNEQUAL(evReq.get(), nullptr);
        vdisk.PerformHarakiri();
        auto res = testCtx.TestResponse<NPDisk::TEvShredPDiskResult>(
            nullptr, NKikimrProto::OK);
        UNIT_ASSERT_VALUES_EQUAL(res->ErrorReason, "");
        UNIT_ASSERT_VALUES_EQUAL(res->ShredGeneration, shredGeneration);
    }
    Y_UNIT_TEST(KillVDiskWhileShredding) {
        ui64 shredGeneration = 1;
        TActorTestContext testCtx{{}};
        TVDiskMock vdisk(&testCtx);
        vdisk.InitFull();
        vdisk.SendEvLogSync();
        vdisk.ReserveChunk();
        vdisk.CommitReservedChunks();
        vdisk.MarkCommitedChunksDirty();
        testCtx.Send(NActors::NewEvent<NPDisk::TEvShredPDisk>(shredGeneration));
        vdisk.RespondToPreShredCompact(shredGeneration, NKikimrProto::OK, "");
        if (NPDisk::TPDisk::IS_SHRED_ENABLED) {
            auto evReq = testCtx.Recv<NPDisk::TEvShredVDisk>();
            UNIT_ASSERT_VALUES_UNEQUAL(evReq.get(), nullptr);
        }
        vdisk.PerformHarakiri();
        auto res = testCtx.TestResponse<NPDisk::TEvShredPDiskResult>(
            nullptr, NKikimrProto::OK);
        UNIT_ASSERT_VALUES_EQUAL(res->ErrorReason, "");
        UNIT_ASSERT_VALUES_EQUAL(res->ShredGeneration, shredGeneration);
    }
    Y_UNIT_TEST(InitVDiskAfterShredding) {
        ui64 shredGeneration = 1;
        TActorTestContext testCtx{{}};
        TVDiskMock vdisk(&testCtx);
        TVDiskMock vdisk2(&testCtx);
        vdisk.InitFull();
        vdisk.SendEvLogSync();
        vdisk2.InitFull();
        vdisk2.SendEvLogSync();
        testCtx.RestartPDiskSync();

        vdisk.InitFull();
        vdisk.SendEvLogSync();
        vdisk.ReserveChunk();
        vdisk.CommitReservedChunks();
        vdisk.MarkCommitedChunksDirty();
        testCtx.Send(NActors::NewEvent<NPDisk::TEvShredPDisk>(shredGeneration));
        vdisk.RespondToPreShredCompact(shredGeneration, NKikimrProto::OK, "");
        vdisk2.InitFull();
        vdisk2.ReserveChunk();
        vdisk2.CommitReservedChunks();
        vdisk2.MarkCommitedChunksDirty();
        vdisk2.SendEvLogSync();
        vdisk2.RespondToPreShredCompact(shredGeneration, NKikimrProto::OK, "");
        if (NPDisk::TPDisk::IS_SHRED_ENABLED) {
            vdisk.RespondToShred(shredGeneration, NKikimrProto::OK, "");
            vdisk2.RespondToShred(shredGeneration, NKikimrProto::OK, "");
        }
        vdisk.RespondToCutLog();
        vdisk2.RespondToCutLog();
        auto res = testCtx.TestResponse<NPDisk::TEvShredPDiskResult>(nullptr, NKikimrProto::OK);
        UNIT_ASSERT_VALUES_EQUAL(res->ErrorReason, "");
        UNIT_ASSERT_VALUES_EQUAL(res->ShredGeneration, shredGeneration);
    }
    Y_UNIT_TEST(ReinitVDiskWhilePreShredding) {
        ui64 shredGeneration = 1;
        TActorTestContext testCtx{{}};
        TVDiskMock vdisk(&testCtx);
        vdisk.InitFull();
        vdisk.SendEvLogSync();
        vdisk.ReserveChunk();
        vdisk.CommitReservedChunks();
        vdisk.MarkCommitedChunksDirty();
        testCtx.Send(NActors::NewEvent<NPDisk::TEvShredPDisk>(shredGeneration));
        auto evReq = testCtx.Recv<NPDisk::TEvPreShredCompactVDisk>();
        UNIT_ASSERT_VALUES_UNEQUAL(evReq.get(), nullptr);
        vdisk.InitFull();
        vdisk.SendEvLogSync();
        vdisk.RespondToPreShredCompact(shredGeneration, NKikimrProto::OK, "");
        if (NPDisk::TPDisk::IS_SHRED_ENABLED) {
            vdisk.RespondToShred(shredGeneration, NKikimrProto::OK, "");
        }
        vdisk.RespondToCutLog();
        auto res = testCtx.TestResponse<NPDisk::TEvShredPDiskResult>(nullptr, NKikimrProto::OK);
        UNIT_ASSERT_VALUES_EQUAL(res->ErrorReason, "");
        UNIT_ASSERT_VALUES_EQUAL(res->ShredGeneration, shredGeneration);
    }
    Y_UNIT_TEST(ReinitVDiskWhileShredding) {
        ui64 shredGeneration = 1;
        TActorTestContext testCtx{{}};
        TVDiskMock vdisk(&testCtx);
        vdisk.InitFull();
        vdisk.SendEvLogSync();
        vdisk.ReserveChunk();
        vdisk.CommitReservedChunks();
        vdisk.MarkCommitedChunksDirty();
        testCtx.Send(NActors::NewEvent<NPDisk::TEvShredPDisk>(shredGeneration));
        vdisk.RespondToPreShredCompact(shredGeneration, NKikimrProto::OK, "");
        if (NPDisk::TPDisk::IS_SHRED_ENABLED) {
            auto evReq = testCtx.Recv<NPDisk::TEvShredVDisk>();
            UNIT_ASSERT_VALUES_UNEQUAL(evReq.get(), nullptr);
        }
        vdisk.InitFull();
        vdisk.SendEvLogSync();
        if (NPDisk::TPDisk::IS_SHRED_ENABLED) {
            vdisk.RespondToShred(shredGeneration, NKikimrProto::OK, "");
        }
        vdisk.RespondToCutLog();
        auto res = testCtx.TestResponse<NPDisk::TEvShredPDiskResult>(nullptr, NKikimrProto::OK);
        UNIT_ASSERT_VALUES_EQUAL(res->ErrorReason, "");
        UNIT_ASSERT_VALUES_EQUAL(res->ShredGeneration, shredGeneration);
    }
    Y_UNIT_TEST(RetryPreShredCompactError) {
        ui64 shredGeneration = 1;
        TActorTestContext testCtx{{}};
        TVDiskMock vdisk(&testCtx);
        vdisk.InitFull();
        vdisk.SendEvLogSync();
        vdisk.ReserveChunk();
        vdisk.CommitReservedChunks();
        vdisk.MarkCommitedChunksDirty();
        testCtx.Send(NActors::NewEvent<NPDisk::TEvShredPDisk>(shredGeneration));
        vdisk.RespondToPreShredCompact(shredGeneration, NKikimrProto::ERROR, "");
        auto res1 = testCtx.TestResponse<NPDisk::TEvShredPDiskResult>(nullptr, NKikimrProto::ERROR);
        UNIT_ASSERT_VALUES_EQUAL(res1->ShredGeneration, shredGeneration);
        testCtx.Send(NActors::NewEvent<NPDisk::TEvShredPDisk>(shredGeneration));
        vdisk.RespondToPreShredCompact(shredGeneration, NKikimrProto::OK, "");
        if (NPDisk::TPDisk::IS_SHRED_ENABLED) {
            vdisk.RespondToShred(shredGeneration, NKikimrProto::OK, "");
        }
        vdisk.RespondToCutLog();
        auto res2 = testCtx.TestResponse<NPDisk::TEvShredPDiskResult>(nullptr, NKikimrProto::OK);
        UNIT_ASSERT_VALUES_EQUAL(res2->ErrorReason, "");
        UNIT_ASSERT_VALUES_EQUAL(res2->ShredGeneration, shredGeneration);
    }
    Y_UNIT_TEST(RetryShredError) {
        ui64 shredGeneration = 1;
        TActorTestContext testCtx{{}};
        TVDiskMock vdisk(&testCtx);
        vdisk.InitFull();
        vdisk.SendEvLogSync();
        vdisk.ReserveChunk();
        vdisk.CommitReservedChunks();
        vdisk.MarkCommitedChunksDirty();
        testCtx.Send(NActors::NewEvent<NPDisk::TEvShredPDisk>(shredGeneration));
        vdisk.RespondToPreShredCompact(shredGeneration, NKikimrProto::OK, "");
        if (NPDisk::TPDisk::IS_SHRED_ENABLED) {
            vdisk.RespondToShred(shredGeneration, NKikimrProto::ERROR, "");
            auto res1 = testCtx.TestResponse<NPDisk::TEvShredPDiskResult>(nullptr, NKikimrProto::ERROR);
            UNIT_ASSERT_VALUES_EQUAL(res1->ShredGeneration, shredGeneration);

            testCtx.Send(NActors::NewEvent<NPDisk::TEvShredPDisk>(shredGeneration));
            vdisk.RespondToPreShredCompact(shredGeneration, NKikimrProto::OK, "");
            vdisk.RespondToShred(shredGeneration, NKikimrProto::OK, "");
        }
        vdisk.RespondToCutLog();
        auto res2 = testCtx.TestResponse<NPDisk::TEvShredPDiskResult>(nullptr, NKikimrProto::OK);
        UNIT_ASSERT_VALUES_EQUAL(res2->ErrorReason, "");
        UNIT_ASSERT_VALUES_EQUAL(res2->ShredGeneration, shredGeneration);
    }
#ifdef ENABLE_PDISK_SHRED
    Y_UNIT_TEST(RetryShredErrorAfterPDiskRestart) {
        UNIT_ASSERT_VALUES_EQUAL(true, NPDisk::TPDisk::IS_SHRED_ENABLED);
        ui64 shredGeneration = 1;
        TActorTestContext testCtx{{}};
        TVDiskMock vdisk(&testCtx);
        vdisk.InitFull();
        vdisk.SendEvLogSync();
        vdisk.ReserveChunk();
        vdisk.CommitReservedChunks();
        vdisk.MarkCommitedChunksDirty();
        testCtx.Send(NActors::NewEvent<NPDisk::TEvShredPDisk>(shredGeneration));
        vdisk.RespondToPreShredCompact(shredGeneration, NKikimrProto::OK, "");
        vdisk.RespondToShred(shredGeneration, NKikimrProto::ERROR, "");
        auto res1 = testCtx.TestResponse<NPDisk::TEvShredPDiskResult>(nullptr, NKikimrProto::ERROR);
        UNIT_ASSERT_VALUES_EQUAL(res1->ShredGeneration, shredGeneration);
        testCtx.RestartPDiskSync();
        vdisk.InitFull();
        vdisk.SendEvLogSync();
        testCtx.Send(NActors::NewEvent<NPDisk::TEvShredPDisk>(shredGeneration));
        vdisk.RespondToShred(shredGeneration, NKikimrProto::OK, "");
        vdisk.RespondToCutLog();
        auto res2 = testCtx.TestResponse<NPDisk::TEvShredPDiskResult>(nullptr, NKikimrProto::OK);
        UNIT_ASSERT_VALUES_EQUAL(res2->ErrorReason, "");
        UNIT_ASSERT_VALUES_EQUAL(res2->ShredGeneration, shredGeneration);
    }
#endif
}


Y_UNIT_TEST_SUITE(TPDiskPrefailureDiskTest) {

    struct TSectorInfo {
        ui64 PatternNumber = 0;
        TInstant WriteTimestamp;
        bool LastReadSuccessful = false;
        bool WasWritten = false;
    };

    struct TChunkInfo {
        TChunkIdx ChunkIdx;
        std::vector<TSectorInfo> Sectors;

        TChunkInfo(TChunkIdx chunkIdx, ui32 sectorCount)
            : ChunkIdx(chunkIdx)
            , Sectors(sectorCount)
        {}
    };

    struct TDelayedReadRequest {
        TChunkIdx ChunkIdx;
        ui32 SectorOffset;
        ui32 SectorCount;
        TInstant ScheduledTime;
    };

    struct TPdt {
        TActorTestContext* TestCtx;
        THolder<TVDiskMock> VDisk;

        // Member variables moved from Run()
        ui64 ChunkSize;
        ui64 AppendBlockSize;
        std::vector<TChunkInfo> ChunkInfos;
        std::unordered_map<TChunkIdx, size_t> ChunkIndexMap;
        ui64 CurrentPattern;
        std::deque<TDelayedReadRequest> DelayedReads;
        TReallyFastRng32 Random;
        ui64 IterationCount;
        ui64 WriteCount;
        ui64 ReadCount;
        ui64 BytesWritten;
        ui64 BytesRead;
        ui64 AnomalyCount;
        ui64 UnreadableSectorCount;
        ui64 DirectReadMismatchCount;
        TInstant TestStartTime;

        TPdt()
            : ChunkSize(0)
            , AppendBlockSize(0)
            , CurrentPattern(1)
            , Random(TInstant::Now().MicroSeconds())
            , IterationCount(0)
            , WriteCount(0)
            , ReadCount(0)
            , BytesWritten(0)
            , BytesRead(0)
            , AnomalyCount(0)
            , UnreadableSectorCount(0)
            , DirectReadMismatchCount(0)
        {}

        TString GeneratePattern(ui32 size) {
            TString data(size, 0);
            ui64 pattern = CurrentPattern++;
            char* dataPtr = data.Detach();
            for (ui32 i = 0; i < size; i += sizeof(ui64)) {
                memcpy(dataPtr + i, &pattern, Min<ui32>(sizeof(ui64), size - i));
            }
            return data;
        }

        bool VerifyPattern(TRcBuf& data, ui64 expectedPattern) {
            size_t remainingSize = data.GetSize();
            const char* ptr = data.GetData();
            while (remainingSize >= sizeof(ui64)) {
                ui64 actual;
                memcpy(&actual, ptr, sizeof(ui64));
                if (actual != expectedPattern) {
                    Cerr << "CRITICAL ERROR: Pattern mismatch! Expected: " << expectedPattern
                         << " Actual: " << actual << " at offset " << (data.GetSize() - remainingSize)
                         << " inside the buffer!" << Endl;
                    return false;
                }
                ptr += sizeof(ui64);
                remainingSize -= sizeof(ui64);
            }
            return true;
        }

        bool PerformDirectIo(TChunkIdx chunkIdx, ui32 sectorOffset, TString& data, bool isWrite) {
            ui64 fileOffset = (ui64)chunkIdx * ChunkSize + (ui64)sectorOffset * 4096;

            try {
                TFile file(TestCtx->TestCtx.Path, OpenExisting | RdWr | DirectAligned | Sync);

                // Check file size
                i64 fileSize = file.GetLength();
                if ((i64)fileOffset + (i64)data.size() > fileSize) {
                    Cerr << "Direct I/O out of bounds: offset " << fileOffset << " + size " << data.size()
                         << " > file size " << fileSize << Endl;
                    return false;
                }

                // Allocate aligned buffer for direct I/O
                constexpr size_t alignment = 4096;
                void* alignedBuffer = nullptr;
                if (posix_memalign(&alignedBuffer, alignment, data.size()) != 0) {
                    Cerr << "Failed to allocate aligned buffer for direct I/O" << Endl;
                    return false;
                }

                if (isWrite) {
                    memcpy(alignedBuffer, data.data(), data.size());
                    file.Pwrite(alignedBuffer, data.size(), fileOffset);
                    free(alignedBuffer);
                    Cerr << "Direct write at chunk " << chunkIdx << " sector " << sectorOffset
                         << " offset " << fileOffset << " size " << data.size() << Endl;
                } else {
                    file.Pread(alignedBuffer, data.size(), fileOffset);
                    memcpy(data.Detach(), alignedBuffer, data.size());
                    free(alignedBuffer);
                    Cerr << "Direct read at chunk " << chunkIdx << " sector " << sectorOffset
                         << " offset " << fileOffset << " size " << data.size() << Endl;
                }
                return true;
            } catch (const TFileError& e) {
                Cerr << "Direct I/O ERROR at chunk " << chunkIdx << " sector " << sectorOffset
                     << " offset " << fileOffset << " size " << data.size()
                     << " operation: " << (isWrite ? "WRITE" : "READ")
                     << " error: " << e.what() << Endl;
                return false;
            } catch (...) {
                Cerr << "Direct I/O UNKNOWN ERROR at chunk " << chunkIdx << " sector " << sectorOffset
                     << " offset " << fileOffset << " size " << data.size()
                     << " operation: " << (isWrite ? "WRITE" : "READ") << Endl;
                return false;
            }
        }

        void Init() {
            VDisk = MakeHolder<TVDiskMock>(TestCtx);
            VDisk->InitFull();
            VDisk->SendEvLogSync();
            ChunkSize = VDisk->PDiskParams->ChunkSize;
            AppendBlockSize = VDisk->PDiskParams->AppendBlockSize;

            NPDisk::TDiskFormat format = TestCtx->SafeRunOnPDisk([&](NPDisk::TPDisk* pDisk) {
                NPDisk::TDiskFormat diskFormat = pDisk->Format;
                return diskFormat;
            });

            ui32 totalChunks = format.DiskSizeChunks();
            Cerr << "Total chunks: " << totalChunks << Endl;
            ui32 chunksToReserve = (totalChunks - 200) * 0.85;
            Cerr << "Reserving " << chunksToReserve << " chunks" << Endl;
            VDisk->ReserveChunk(chunksToReserve);
            VDisk->CommitReservedChunks();
            UNIT_ASSERT(VDisk->Chunks[EChunkState::COMMITTED].size() == chunksToReserve);

            ChunkInfos.reserve(chunksToReserve);
            for (const auto& chunk : VDisk->Chunks[EChunkState::COMMITTED]) {
                ChunkIndexMap[chunk] = ChunkInfos.size();
                ChunkInfos.emplace_back(chunk, ChunkSize / AppendBlockSize);
            }

            Cerr << "Chunk size: " << ChunkSize << ", AppendBlockSize: " << AppendBlockSize
                 << ", Sectors per chunk: " << (ChunkSize / AppendBlockSize) << Endl;

            TestStartTime = TInstant::Now();
        }

        void RecheckSector(TChunkIdx chunkIdx, ui32 sectorIdx) {
            // Find chunk info
            auto mapIt = ChunkIndexMap.find(chunkIdx);
            if (mapIt == ChunkIndexMap.end()) {
                Cerr << "CRITICAL ERROR in RecheckSector: Chunk not found in index map! Chunk: " << chunkIdx << Endl;
                Cerr << "Now: " << TInstant::Now() << Endl;
                return;
            }
            TChunkInfo& chunkInfo = ChunkInfos[mapIt->second];

            // Direct I/O test sequence: read - write - read
            Cerr << "  Performing direct I/O test..." << Endl;

            TString directRead1(4096, 0);
            bool directRead1Success = PerformDirectIo(chunkIdx, sectorIdx, directRead1, false);
            if (!directRead1Success) {
                Cerr << "  Direct read 1: FAILED (I/O error)" << Endl;
            } else {
                Cerr << "  Direct read 1 done." << Endl;
            }

            TString testData = GeneratePattern(4096);
            ui64 testPattern = CurrentPattern - 1;
            bool directWriteSuccess = PerformDirectIo(chunkIdx, sectorIdx, testData, true);
            if (!directWriteSuccess) {
                Cerr << "  Direct write: FAILED (I/O error)" << Endl;
            } else {
                Cerr << "  Direct write completed with test pattern " << testPattern << Endl;
            }

            TString directRead2(4096, 0);
            bool directRead2Success = PerformDirectIo(chunkIdx, sectorIdx, directRead2, false);
            if (!directRead2Success) {
                Cerr << "  Direct read 2: FAILED (I/O error)" << Endl;
            } else {
                TRcBuf directRead2Buf{TString(directRead2)};
                bool directRead2Valid = VerifyPattern(directRead2Buf, testPattern);
                Cerr << "  Direct read 2: " << (directRead2Valid ? "VALID" : "INVALID") << Endl;

                if (!directRead2Valid) {
                    ++DirectReadMismatchCount;
                }

                if (directRead1Success) {
                    bool directRead2MatchesPreWrite = true;
                    for (size_t i = 0; i < 4096; i++) {
                        if (directRead2[i] != directRead1[i]) {
                            directRead2MatchesPreWrite = false;
                            break;
                        }
                    }
                    Cerr << "  Direct read 2: " << (directRead2MatchesPreWrite ? "MATCHES PRE WRITE VALUE" : "DOES NOT MATCH PRE WRITE VALUE") << Endl;
                }
            }

            // PDisk write-read test
            Cerr << "  Performing PDisk I/O test..." << Endl;
            TString pdiskTestData = GeneratePattern(AppendBlockSize);
            ui64 pdiskTestPattern = CurrentPattern - 1;

            auto counter = MakeIntrusive<::NMonitoring::TCounterForPtr>();
            TMemoryConsumer consumer(counter);
            TTrackableBuffer pdiskWriteBuf(std::move(consumer), pdiskTestData.data(), pdiskTestData.size());
            auto evWrite = NActors::MakeEventUnique<NPDisk::TEvChunkWrite>(
                VDisk->PDiskParams->Owner, VDisk->PDiskParams->OwnerRound,
                chunkIdx, sectorIdx * AppendBlockSize,
                MakeIntrusive<NPDisk::TEvChunkWrite::TBufBackedUpParts>(std::move(pdiskWriteBuf)),
                nullptr, false, 0);
            TestCtx->TestResponse<NPDisk::TEvChunkWriteResult>(evWrite.release(), NKikimrProto::OK);

            const auto evPDiskRead = TestCtx->TestResponse<NPDisk::TEvChunkReadResult>(
                NActors::NewEvent<NPDisk::TEvChunkRead>(VDisk->PDiskParams->Owner, VDisk->PDiskParams->OwnerRound,
                    chunkIdx, sectorIdx * AppendBlockSize, AppendBlockSize, 0, nullptr),
                NKikimrProto::OK);

            TBufferWithGaps& bwg = evPDiskRead->Data;

            if (!bwg.IsReadable(0, AppendBlockSize)) {
                ui64 physicalOffset = (ui64)chunkIdx * ChunkSize + (ui64)sectorIdx * 4096;
                Cerr << "  REREAD CRITICAL ERROR: Sector not readable!" << Endl;
                Cerr << "    Chunk: " << chunkIdx << " Sector: " << sectorIdx << Endl;
                Cerr << "    Physical offset: " << physicalOffset << " bytes (" << (physicalOffset / (1024*1024*1024)) << " GiB)" << Endl;
                Cerr << "    Pattern number: " << chunkInfo.Sectors[sectorIdx].PatternNumber << Endl;
                Cerr << "    Write timestamp: " << chunkInfo.Sectors[sectorIdx].WriteTimestamp << Endl;
                Cerr << "    Last read successful: " << (chunkInfo.Sectors[sectorIdx].LastReadSuccessful ? "true" : "false") << Endl;
                Cerr << "Now: " << TInstant::Now() << Endl;
            } else {
                TRcBuf sectorData = bwg.Substr(0, AppendBlockSize);

                bool pdiskReadValid = VerifyPattern(sectorData, pdiskTestPattern);
                Cerr << "  PDisk REREAD Chunk: " << chunkIdx << " Sector: " << sectorIdx << " after write: " << (pdiskReadValid ? "VALID" : "INVALID") << Endl;

                // Output first ui64
                if (sectorData.size() >= sizeof(ui64)) {
                    ui64 firstValue = 0;
                    memcpy(&firstValue, sectorData.data(), sizeof(ui64));
                    Cerr << "  First ui64 from reread: " << firstValue << Endl;
                }
                Cerr << "Now: " << TInstant::Now() << Endl;
            }
            chunkInfo.Sectors[sectorIdx].PatternNumber = pdiskTestPattern;
            chunkInfo.Sectors[sectorIdx].LastReadSuccessful = false;
        }

        void ReadWithPDisk(TChunkIdx chunkIdx, ui32 sectorOffset, ui32 sectorCount) {
            ++ReadCount;
            // Read from PDisk
            ui32 readSize = sectorCount * AppendBlockSize;
            ui64 offset = sectorOffset * AppendBlockSize;

            const auto evReadRes = TestCtx->TestResponse<NPDisk::TEvChunkReadResult>(
                NActors::NewEvent<NPDisk::TEvChunkRead>(VDisk->PDiskParams->Owner, VDisk->PDiskParams->OwnerRound,
                    chunkIdx, offset, readSize, 0, nullptr),
                std::nullopt);  // Don't assert status, check it manually

            if (evReadRes->Status != NKikimrProto::OK) {
                Cerr << "ERROR: Read failed with status " << NKikimrProto::EReplyStatus_Name(evReadRes->Status)
                     << " reason: " << evReadRes->ErrorReason << Endl;
                Cerr << "  Chunk: " << chunkIdx << " Offset: " << offset << " Size: " << readSize << Endl;
                Cerr << "  Read is terminating due to PDisk error" << Endl;
                Cerr << "Now: " << TInstant::Now() << Endl;
                return;
            }

            BytesRead += readSize;

            TBufferWithGaps& bwg = evReadRes->Data;
            //const_cast<TBufferWithGaps&>(bwg).Commit();

            // Find chunk info
            auto mapIt = ChunkIndexMap.find(chunkIdx);
            if (mapIt == ChunkIndexMap.end()) {
                Cerr << "CRITICAL ERROR: Chunk not found in index map! Chunk: " << chunkIdx << Endl;
                Cerr << "Read request had size: " << readSize << Endl;
                Cerr << "Read request had offset: " << offset << Endl;
                Cerr << "Now: " << TInstant::Now() << Endl;
                return;
            }
            TChunkInfo& chunkInfo = ChunkInfos[mapIt->second];

            for (ui32 i = 0; i < sectorCount; ++i) {
                ui32 sectorIdx = sectorOffset + i;
                if (sectorIdx < chunkInfo.Sectors.size() && chunkInfo.Sectors[sectorIdx].WasWritten) {
                    ui64 expectedPattern = chunkInfo.Sectors[sectorIdx].PatternNumber;

                    if (!bwg.IsReadable(i * AppendBlockSize, AppendBlockSize)) {
                        ++UnreadableSectorCount;
                        ui64 physicalOffset = (ui64)chunkIdx * ChunkSize + (ui64)sectorIdx * 4096;
                        Cerr << "ERROR: Sector not readable!" << Endl;
                        Cerr << "  Chunk: " << chunkIdx << " Sector: " << sectorIdx << Endl;
                        Cerr << "  Physical offset: " << physicalOffset << " bytes (" << (physicalOffset / (1024*1024*1024)) << " GiB)" << Endl;
                        Cerr << "  Pattern number: " << chunkInfo.Sectors[sectorIdx].PatternNumber << Endl;
                        Cerr << "  Write timestamp: " << chunkInfo.Sectors[sectorIdx].WriteTimestamp << Endl;
                        Cerr << "  Last read successful: " << (chunkInfo.Sectors[sectorIdx].LastReadSuccessful ? "true" : "false") << Endl;
                        Cerr << "  Time since write: " << (TInstant::Now() - chunkInfo.Sectors[sectorIdx].WriteTimestamp).Seconds() << " seconds" << Endl;
                        Cerr << "  Now: " << TInstant::Now() << Endl;

                        RecheckSector(chunkIdx, sectorIdx);
                        continue;
                    }

                    TRcBuf sectorData = bwg.Substr(i * AppendBlockSize, AppendBlockSize);

                    if (!VerifyPattern(sectorData, expectedPattern)) {
                        ++AnomalyCount;

                        Cerr << "ANOMALY DETECTED!" << Endl;
                        Cerr << "  Chunk: " << chunkIdx << " Sector: " << sectorIdx << Endl;
                        Cerr << "  Expected pattern: " << expectedPattern << Endl;
                        Cerr << "  Write time: " << chunkInfo.Sectors[sectorIdx].WriteTimestamp << Endl;
                        Cerr << "  Read time: " << TInstant::Now() << Endl;
                        Cerr << "  Now: " << TInstant::Now() << Endl;

                        // Output first ui64 from the sector
                        if (sectorData.size() >= sizeof(ui64)) {
                            ui64 firstValue = 0;
                            memcpy(&firstValue, sectorData.data(), sizeof(ui64));
                            Cerr << "  First ui64 read: " << firstValue << " (expected: " << expectedPattern << ")" << Endl;
                        }

                        RecheckSector(chunkIdx, sectorIdx);
                    } else {
                        chunkInfo.Sectors[sectorIdx].LastReadSuccessful = true;
                    }
                }
            }
        }

        void RandomReadWithPDisk() {

            ui32 chunkIdx = Random.GenRand() % ChunkInfos.size();
            TChunkInfo& chunkInfo = ChunkInfos[chunkIdx];

            ui32 sectorsPerChunk = chunkInfo.Sectors.size();
            ui32 sectorOffset = Random.GenRand() % sectorsPerChunk;
            ui32 initialSectorOffset = sectorOffset;
            while (sectorOffset < sectorsPerChunk && !chunkInfo.Sectors[sectorOffset].WasWritten) {
                sectorOffset++;
            }
            if (sectorOffset >= sectorsPerChunk) {
                for (sectorOffset = 0; sectorOffset < initialSectorOffset; sectorOffset++) {
                    if (chunkInfo.Sectors[sectorOffset].WasWritten) {
                        break;
                    }
                }
            }
            if (!chunkInfo.Sectors[sectorOffset].WasWritten) {
                return;
            }
            ui32 maxSectors = Min<ui32>(sectorsPerChunk - sectorOffset, 2048);
            ui32 sectorCount = 1 + Random.GenRand() % maxSectors;

            ReadWithPDisk(chunkInfo.ChunkIdx, sectorOffset, sectorCount);
        }

        void RandomWriteWithPDisk() {
            ++WriteCount;

            ui32 chunkIdx = Random.GenRand() % ChunkInfos.size();
            TChunkInfo& chunkInfo = ChunkInfos[chunkIdx];

            ui32 sectorsPerChunk = chunkInfo.Sectors.size();
            ui32 sectorOffset = Random.GenRand() % sectorsPerChunk;
            ui32 maxSectors = Min<ui32>(sectorsPerChunk - sectorOffset, 2048);
            ui32 sectorCount = 1 + Random.GenRand() % maxSectors;

            ui32 writeSize = sectorCount * AppendBlockSize;
            TString writeData = GeneratePattern(writeSize);
            ui64 pattern = CurrentPattern - 1;

            auto counter = MakeIntrusive<::NMonitoring::TCounterForPtr>();
            TMemoryConsumer consumer(counter);
            TTrackableBuffer writeBuf(std::move(consumer), writeData.data(), writeData.size());
            auto evWrite = NActors::MakeEventUnique<NPDisk::TEvChunkWrite>(
                VDisk->PDiskParams->Owner, VDisk->PDiskParams->OwnerRound,
                chunkInfo.ChunkIdx, sectorOffset * AppendBlockSize,
                MakeIntrusive<NPDisk::TEvChunkWrite::TBufBackedUpParts>(std::move(writeBuf)),
                nullptr, false, 0);

            const auto evWriteRes = TestCtx->TestResponse<NPDisk::TEvChunkWriteResult>(evWrite.release(), std::nullopt);

            if (evWriteRes->Status != NKikimrProto::OK) {
                Cerr << "ERROR: Write failed with status " << NKikimrProto::EReplyStatus_Name(evWriteRes->Status)
                     << " reason: " << evWriteRes->ErrorReason << Endl;
                Cerr << "  Chunk: " << chunkInfo.ChunkIdx << " Offset: " << (sectorOffset * AppendBlockSize)
                     << " Size: " << writeSize << Endl;
                Cerr << "  Write is terminating due to PDisk error (likely out of space)" << Endl;
                return;
            }

            BytesWritten += writeSize;
            // Update sector info
            TInstant writeTime = TInstant::Now();
            for (ui32 i = 0; i < sectorCount; ++i) {
                chunkInfo.Sectors[sectorOffset + i].PatternNumber = pattern;
                chunkInfo.Sectors[sectorOffset + i].WriteTimestamp = writeTime;
                chunkInfo.Sectors[sectorOffset + i].WasWritten = true;
            }

            // 50% probability: read immediately or schedule delayed read
            if (Random.GenRand() % 2 == 0) {
                ReadWithPDisk(chunkInfo.ChunkIdx, sectorOffset, sectorCount);
            } else {
                // Schedule delayed read
                TDelayedReadRequest delayedReq;
                delayedReq.ChunkIdx = chunkInfo.ChunkIdx;
                delayedReq.SectorOffset = sectorOffset;
                delayedReq.SectorCount = sectorCount;
                delayedReq.ScheduledTime = TInstant::Now() + TDuration::Seconds(30);
                DelayedReads.push_back(delayedReq);
            }
        }

        void Run() {
            Init();

            Cerr << "Starting test loop..." << Endl;

            TInstant lastInfoTime;
            while (true) {
                ++IterationCount;

                if (IterationCount % 100 == 0) {
                    if (TInstant::Now() - lastInfoTime > TDuration::Seconds(60)) {
                        Cerr << "Time: " << TInstant::Now()
                            << " Duration: " << (TInstant::Now() - TestStartTime).Seconds() << " seconds"
                            << " Iteration: " << IterationCount
                            << " writes=" << WriteCount
                            << " reads=" << ReadCount
                            << " anomalies=" << AnomalyCount
                            << " unreadable_sectors=" << UnreadableSectorCount
                            << " direct_read_mismatches=" << DirectReadMismatchCount
                            << " bytes written=" << BytesWritten
                            << " bytes read=" << BytesRead
                            << Endl;
                        lastInfoTime = TInstant::Now();
                    }
                }

                // Process delayed reads
                TInstant now = TInstant::Now();
                while (!DelayedReads.empty() && DelayedReads.front().ScheduledTime <= now) {
                    const auto& req = DelayedReads.front();
                    ReadWithPDisk(req.ChunkIdx, req.SectorOffset, req.SectorCount);
                    DelayedReads.pop_front();
                }

                // Random write operation
                if (Random.GenRand() % 2 == 0) {
                    RandomWriteWithPDisk();
                }

                // Random read operation
                if (Random.GenRand() % 3 == 0 && ChunkInfos.size() > 0) {
                    RandomReadWithPDisk();
                }
            }

            Cerr << "Test completed!" << Endl;
            Cerr << "Total iterations: " << IterationCount << Endl;
            Cerr << "Total writes: " << WriteCount << Endl;
            Cerr << "Total reads: " << ReadCount << Endl;
            Cerr << "Total anomalies: " << AnomalyCount << Endl;
            Cerr << "Total unreadable sectors: " << UnreadableSectorCount << Endl;
            Cerr << "Total direct read mismatches: " << DirectReadMismatchCount << Endl;
            Cerr << "Total bytes written: " << BytesWritten << Endl;
            Cerr << "Total bytes read: " << BytesRead << Endl;
            Cerr << "Test duration: " << (TInstant::Now() - TestStartTime).Seconds() << " seconds" << Endl;
        }
    };

    Y_UNIT_TEST(TestWriteReadRepeat) {
        // Check for prefailure_path.txt file
        TString pathConfigFile = "prefailure_path.txt";

        if (!NFs::Exists(pathConfigFile)) {
            Cerr << "WARNING: " << pathConfigFile << " does not exist. Test skipped." << Endl;
            return;  // Test completes successfully
        }

        // Read path from config file
        TFileInput input(pathConfigFile);
        TString path = input.ReadAll();
        path = StripString(path);  // Remove whitespace and newlines

        if (path.empty()) {
            Cerr << "WARNING: " << pathConfigFile << " is empty. Test skipped." << Endl;
            return;  // Test completes successfully
        }

        Cerr << "Using path from " << pathConfigFile << ": " << path << Endl;

        // Detect disk size from existing file or block device
        ui64 diskSize = 0;
        bool isBlockDevice = false;

        if (NFs::Exists(path)) {
            // Use DetectFileParameters to handle both regular files and block devices
            ::NKikimr::DetectFileParameters(path, diskSize, isBlockDevice);
            Cerr << "Detected file type: " << (isBlockDevice ? "block device" : "regular file") << Endl;
            Cerr << "Detected size: " << diskSize << " bytes ("
                 << (diskSize / (1024*1024*1024)) << " GiB)" << Endl;
        } else {
            Cerr << "File does not exist, will be created with default size" << Endl;
        }

        TActorTestContext testCtx{
            {.DiskSize = diskSize,
             .UsePath = path,
             .UseSectorMap = false}};
        TPdt pdt;
        pdt.TestCtx = &testCtx;
        pdt.Run();
    }
}

// RDMA use ibverbs shared library which is part of hardware vendor provided drivers and can't be linked staticaly
// This library is not MSan-instrumented, so it causes msan fail if we run. So skip such run...
static bool IsMsanEnabled() {
#if defined(_msan_enabled_)
    return true;
#else
    return false;
#endif
}

Y_UNIT_TEST_SUITE(RDMA) {
    void TestChunkReadWithRdmaAllocator(bool plainDataChunks) {
        TActorTestContext testCtx({
            .PlainDataChunks = plainDataChunks,
            .UseRdmaAllocator = true,
        });
        TVDiskMock vdisk(&testCtx);

        vdisk.InitFull();
        vdisk.ReserveChunk();
        vdisk.CommitReservedChunks();
        auto chunk = *vdisk.Chunks[EChunkState::COMMITTED].begin();

        for (i64 writeSize: {1_KB - 123, 64_KB, 128_KB + 8765}) {
            for (i64 readOffset: {0_KB, 0_KB + 123, 4_KB, 8_KB + 123}) {
                for (i64 readSize: {writeSize, writeSize - 567, writeSize - i64(8_KB), writeSize - i64(8_KB) + 987}) {
                    if (readOffset < 0 || readSize < 0 || readOffset + readSize > writeSize) {
                        continue;
                    }
                    Cerr << "chunkBufSize: " << writeSize << ", readOffset: " << readOffset << ", readSize: " << readSize << Endl;
                    auto parts = MakeIntrusive<NPDisk::TEvChunkWrite::TAlignedParts>(PrepareData(writeSize));
                    testCtx.Send(NActors::NewEvent<NPDisk::TEvChunkWrite>(
                        vdisk.PDiskParams->Owner, vdisk.PDiskParams->OwnerRound,
                        chunk, 0, parts, nullptr, false, 0));
                    auto write = testCtx.Recv<NPDisk::TEvChunkWriteResult>();

                    testCtx.Send(NActors::NewEvent<NPDisk::TEvChunkRead>(
                        vdisk.PDiskParams->Owner, vdisk.PDiskParams->OwnerRound,
                        chunk, readOffset, readSize, 0, nullptr));
                    auto read = testCtx.Recv<NPDisk::TEvChunkReadResult>();
                    TRcBuf readBuf = read->Data.ToString();
                    NInterconnect::NRdma::TMemRegionSlice memReg = NInterconnect::NRdma::TryExtractFromRcBuf(readBuf);
                    UNIT_ASSERT_C(!memReg.Empty(), "Failed to extract RDMA memory region from RcBuf");
                    UNIT_ASSERT_VALUES_EQUAL_C(memReg.GetSize(), readSize, "Unexpected size of RDMA memory region");
                }
            }
        }
    }

    Y_UNIT_TEST(TestChunkReadWithRdmaAllocatorEncryptedChunks) {
        if (IsMsanEnabled())
            return;

        TestChunkReadWithRdmaAllocator(false);
    }

    Y_UNIT_TEST(TestChunkReadWithRdmaAllocatorPlainChunks) {
        if (IsMsanEnabled())
            return;

        TestChunkReadWithRdmaAllocator(true);
    }

    Y_UNIT_TEST(TestRcBuf) {
        if (IsMsanEnabled())
            return;

        ui32 size = 129961;
        ui32 offset = 123;
        ui32 tailRoom = 1111;
        ui32 totalSize = size + tailRoom;
        UNIT_ASSERT_VALUES_EQUAL(totalSize, 131072);

        auto alloc1 = [](ui32 size, ui32 headRoom, ui32 tailRoom) {
            TRcBuf buf = TRcBuf::UninitializedPageAligned(size + headRoom + tailRoom);
            buf.TrimFront(size + tailRoom);
            buf.TrimBack(size);
            Cerr << "alloc1: " << buf.Size() << " " << buf.Tailroom() << " " << buf.UnsafeTailroom() << Endl;
            return buf;
        };
        auto memPool = NInterconnect::NRdma::CreateDummyMemPool();
        auto alloc2 = [memPool](ui32 size, ui32 headRoom, ui32 tailRoom) -> TRcBuf {
            TRcBuf buf = memPool->AllocRcBuf(size + headRoom + tailRoom, NInterconnect::NRdma::IMemPool::EMPTY).value();
            buf.TrimFront(size + tailRoom);
            buf.TrimBack(size);
            Cerr << "alloc2: " << buf.Size() << " " << buf.Tailroom() << " " << buf.UnsafeTailroom() << Endl;
            return buf;
        };

        auto buf1 = TBufferWithGaps(offset, alloc1(size, 0, tailRoom));
        auto buf2 = TBufferWithGaps(offset, alloc2(size, 0, tailRoom));

        Cerr << "buf1: " << buf1.PrintState() << " " << buf1.Size() << " " << buf1.SizeWithTail() << Endl;
        Cerr << "buf2: " << buf2.PrintState() << " " << buf2.Size() << " " << buf2.SizeWithTail() << Endl;

        UNIT_ASSERT_VALUES_EQUAL_C(buf1.Size(), buf2.Size(), "Buffers should have the same size");

        buf1.RawDataPtr(0, totalSize);
        buf2.RawDataPtr(0, totalSize);
    }

    Y_UNIT_TEST(ChunkWriteDifferentOffsetAndSize) {
        if (IsMsanEnabled())
            return;

        for (ui32 i = 0; i <= 1; ++i) {
            NTestSuiteTPDiskTest::ChunkWriteDifferentOffsetAndSizeImpl(i & 1, true);
        }
    }
}

} // namespace NKikimr
