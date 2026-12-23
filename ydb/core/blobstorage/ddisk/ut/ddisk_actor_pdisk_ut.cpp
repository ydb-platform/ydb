#include "ddisk_actor_pdisk_common_ut.h"
#include <ydb/library/pdisk_io/uring_test_support.h>

#include <array>

namespace NKikimr {

namespace {

void WaitNativeGate(TTestContext& ctx, size_t count = 1) {
    const auto deadline = TInstant::Now() + TDuration::Seconds(30);
    for (;;) {
        auto state = ctx.SendAndGrab<TEvGateState>(NActors::NewEvent<TEvControlGate>());
        if (state->Get()->Held >= count) {
            return;
        }
        UNIT_ASSERT_C(TInstant::Now() < deadline, "native completion did not reach event gate");
        Sleep(TDuration::MilliSeconds(1));
    }
}

enum class EPayloadLayout {
    Unaligned,
    FragmentedUnaligned,
    FragmentedAligned,
};

void TestShutdownReleasesReservations(NDDisk::TDDiskConfig config, bool abandonReservations = false) {
    TTestContext ctx(config, NLog::PRI_ERROR, 1, std::nullopt, /*probeReservations=*/true, abandonReservations);
    for (ui32 cycle = 0; cycle < 3; ++cycle) {
        const auto creds = Connect(ctx, 701, 1);
        ctx.WaitForReservationsSettled();
        // The previous incarnation's unused reserve must not accumulate across restarts.
        UNIT_ASSERT_VALUES_EQUAL(ctx.UncommittedChunks(), cycle == 0 ? 4 : 0);
        const auto readBack = [&](ui32 chunk) {
            AssertReadResult(ctx.SendAndGrab<NDDisk::TEvReadResult>(
                new NDDisk::TEvRead(creds, {chunk, 0, MinBlockSize}, {true})),
                MakeData('A' + chunk, MinBlockSize), config.EnableChecksums);
        };
        for (ui32 chunk = 0; chunk < cycle; ++chunk) {
            readBack(chunk);
        }
        auto write = std::make_unique<NDDisk::TEvWrite>(creds,
            NDDisk::TBlockSelector(cycle, 0, MinBlockSize), NDDisk::TWriteInstruction(0));
        write->AddPayloadThenChecksum(MakeAlignedRope(MakeData('A' + cycle, MinBlockSize)));
        AssertStatus<NDDisk::TEvWriteResult>(ctx.SendAndGrab<NDDisk::TEvWriteResult>(write.release()), TReplyStatus::OK);
        readBack(cycle);
        ctx.WaitForReservationsSettled();
        UNIT_ASSERT_C(ctx.UncommittedChunks() > 0, "test requires unused live PDisk reservations");
        const auto reserved = ctx.UncommittedChunks();
        ctx.StopDDisk(0);
        if (abandonReservations) {
            UNIT_ASSERT_VALUES_EQUAL(ctx.UncommittedChunks(), reserved);
        } else {
            ctx.WaitForReservationsReleased();
            UNIT_ASSERT_VALUES_EQUAL(ctx.UncommittedChunks(), 0);
        }
        ctx.StartDDisk(0);
    }
    const auto creds = Connect(ctx, 701, 1);
    for (ui32 chunk = 0; chunk < 3; ++chunk) {
        AssertReadResult(ctx.SendAndGrab<NDDisk::TEvReadResult>(
            new NDDisk::TEvRead(creds, {chunk, 0, MinBlockSize}, {true})),
            MakeData('A' + chunk, MinBlockSize), config.EnableChecksums);
    }
    ctx.WaitForReservationsSettled();
    UNIT_ASSERT_VALUES_EQUAL(ctx.UncommittedChunks(), 0);
    ctx.StopDDisk(0);
    if (!abandonReservations) {
        ctx.WaitForReservationsReleased();
    }
}

void TestWriteAndReadPayloadLayout(NDDisk::TDDiskConfig config, EPayloadLayout layout) {
    config.CheckChecksumBeforeWrite = true;
    TTestContext ctx(std::move(config), NLog::PRI_INFO);
    const auto creds = Connect(ctx, 32, 1);
    const TString expected = MakeData('A', MinBlockSize) + MakeData('B', MinBlockSize);
    TRope payload;
    if (layout == EPayloadLayout::Unaligned) {
        payload = MakeAlignedRope(TString("!") + expected);
        payload.EraseFront(1);
        UNIT_ASSERT_VALUES_EQUAL(payload.Begin().ContiguousSize(), expected.size());
        UNIT_ASSERT_VALUES_EQUAL(reinterpret_cast<uintptr_t>(payload.Begin().ContiguousData()) % MinBlockSize, 1u);
    } else {
        // Split inside an integrity block to exercise streaming checksum validation as well as copying.
        const ui32 split = layout == EPayloadLayout::FragmentedUnaligned ? MinBlockSize - 1 : MinBlockSize;
        payload = MakeAlignedRope(expected.substr(0, split));
        payload.Insert(payload.End(), MakeAlignedRope(expected.substr(split)));
        UNIT_ASSERT_VALUES_EQUAL(payload.Begin().ContiguousSize(), split);
        UNIT_ASSERT_C(payload.Begin().ContiguousSize() < payload.size(), "payload must remain fragmented");
    }

    // Exercise both initial allocation and an overwrite of an existing chunk.
    for (ui32 attempt = 0; attempt < 2; ++attempt) {
        auto write = std::make_unique<NDDisk::TEvWrite>(creds,
            NDDisk::TBlockSelector(7, MinBlockSize, expected.size()), NDDisk::TWriteInstruction(0));
        write->AddPayloadThenChecksum(TRope(payload));
        AssertStatus<NDDisk::TEvWriteResult>(
            ctx.SendAndGrab<NDDisk::TEvWriteResult>(write.release()), TReplyStatus::OK);

        auto read = ctx.SendAndGrab<NDDisk::TEvReadResult>(
            new NDDisk::TEvRead(creds, {7, MinBlockSize, static_cast<ui32>(expected.size())}, {true}));
        AssertReadResult(read, expected);
    }
}

void TestDevNullWriteAndRead(bool checksums) {
    NDDisk::TDDiskConfig config;
    config.DevNullMode = true;
    config.EnableChecksums = checksums;
    config.CheckChecksumBeforeWrite = true;
    config.CheckChecksumWhenRead = true;
    TTestContext ctx(config);
    const auto creds = Connect(ctx, 702, 1);
    const TString zeros(2 * MinBlockSize, '\0');
    // With checksums enabled, zero writes seed resident metadata for used blocks.
    // Nonzero writes without checksums demonstrate that the payload is discarded.
    const TString payload = checksums ? zeros : MakeData('D', zeros.size());
    for (ui32 attempt = 0; attempt < 2; ++attempt) {
        auto write = std::make_unique<NDDisk::TEvWrite>(creds,
            NDDisk::TBlockSelector(7, MinBlockSize, payload.size()), NDDisk::TWriteInstruction(0));
        if (checksums) {
            write->AddPayloadThenChecksum(MakeAlignedRope(payload));
        } else {
            write->AddPayload(MakeAlignedRope(payload));
        }
        AssertStatus<NDDisk::TEvWriteResult>(
            ctx.SendAndGrab<NDDisk::TEvWriteResult>(write.release()), TReplyStatus::OK);
        auto read = ctx.SendAndGrab<NDDisk::TEvReadResult>(
            new NDDisk::TEvRead(creds, {7, MinBlockSize, static_cast<ui32>(zeros.size())}, {true}));
        AssertReadResult(read, zeros, checksums);
    }
    ctx.StopDDisk(0);
}

} // anonymous namespace

Y_UNIT_TEST_SUITE(TDDiskActorPDiskTest) {
    Y_UNIT_TEST(DirectBlockGroupOwnershipReplay) {
        using namespace NDDisk;
        for (const bool checksums : {false, true}) {
            TDDiskConfig config;
            config.EnableChecksums = checksums;
            config.ForcePDiskFallback = true;
            TTestContext ctx(config, NLog::PRI_ERROR, 1, ChunkSize, false, false,
                MakeIntrusive<NPDisk::TSectorMap>(64_GB));

            const auto write = [&](const TQueryCredentials& creds, ui32 chunk, char value, TReplyStatus::E status) {
                auto request = std::make_unique<TEvWrite>(creds, TBlockSelector(chunk, 0, MinBlockSize), TWriteInstruction(0));
                request->AddPayloadThenChecksum(MakeAlignedRope(MakeData(value, MinBlockSize)));
                AssertStatus<TEvWriteResult>(ctx.SendAndGrab<TEvWriteResult>(request.release()), status);
            };
            for (ui32 pass = 0; pass < 3; ++pass) {
                const auto zero = Connect(ctx, 701, pass + 1, 0);
                const auto high = Connect(ctx, 701, pass + 1, 0x100ff);
                const auto other = Connect(ctx, 701, pass + 1, 255);
                if (!pass) {
                    write(zero, 32, 'A', TReplyStatus::OK);
                    write(high, 33, 'B', TReplyStatus::OK);
                }
                write(other, 32, 'C', TReplyStatus::INCORRECT_REQUEST);
                write(other, 33, 'D', TReplyStatus::INCORRECT_REQUEST);
                AssertReadResult(ctx.SendAndGrab<TEvReadResult>(
                    new TEvRead(other, {32, 0, MinBlockSize}, {true})), MakeData('A', MinBlockSize), checksums);
                AssertReadResult(ctx.SendAndGrab<TEvReadResult>(
                    new TEvRead(zero, {33, 0, MinBlockSize}, {true})), MakeData('B', MinBlockSize), checksums);
                write(high, 33, 'B', TReplyStatus::OK);
                if (pass == 1) {
                    ctx.ForceCutLog(0);
                    ctx.ForceCutLog(0);
                    write(other, 34, 'E', TReplyStatus::OK);
                } else if (pass == 2) {
                    write(high, 34, 'F', TReplyStatus::INCORRECT_REQUEST);
                    AssertReadResult(ctx.SendAndGrab<TEvReadResult>(
                        new TEvRead(other, {34, 0, MinBlockSize}, {true})), MakeData('E', MinBlockSize), checksums);
                }
                if (pass < 2) {
                    ctx.RestartDDisk(0);
                }
            }
        }
    }

    Y_UNIT_TEST(DeleteDirectBlockGroupChunksRecoveryBeforeReply) {
        using namespace NDDisk;
        for (const ui32 phase : {0u, 1u, 2u}) {
            TDDiskConfig config;
            config.EnableChecksums = phase != 0;
            config.ForcePDiskFallback = true;
            TTestContext ctx(config, NLog::PRI_ERROR, 1, ChunkSize, true, false,
                MakeIntrusive<NPDisk::TSectorMap>(64_GB));
            const auto write = [&](const TQueryCredentials& creds, char value) {
                auto request = std::make_unique<TEvWrite>(creds, TBlockSelector(32, 0, MinBlockSize), TWriteInstruction(0));
                request->AddPayloadThenChecksum(MakeAlignedRope(MakeData(value, MinBlockSize)));
                AssertStatus<TEvWriteResult>(ctx.SendAndGrab<TEvWriteResult>(request.release()), TReplyStatus::OK);
            };
            const auto creds = Connect(ctx, 731, 4, 255);
            write(creds, 'A');
            ctx.WaitForReservationsSettled();
            ctx.SendAndGrab<TEvGateState>(NActors::NewEvent<TEvControlGate>(NPDisk::TEvLogResult::EventType));
            ctx.Send(new TEvDeleteDirectBlockGroupChunks(creds), 701);
            WaitNativeGate(ctx);
            if (phase == 2) {
                ctx.SendAndGrab<TEvGateState>(NActors::NewEvent<TEvControlGate>(NPDisk::TEvLogResult::EventType, true));
                WaitNativeGate(ctx);
            }

            // PDisk has durably applied the removal, but DDisk still awaits its
            // result. In phase one boot must also reclaim the empty integrity chunk.
            ctx.StopDDisk(0);
            auto interrupted = ctx.Grab<TEvDeleteDirectBlockGroupChunksResult>();
            AssertStatus<TEvDeleteDirectBlockGroupChunksResult>(interrupted, TReplyStatus::ERROR);
            UNIT_ASSERT_VALUES_EQUAL(interrupted->Cookie, 701);
            ctx.StartDDisk(0);
            AssertStatus<TEvDeleteDirectBlockGroupChunksResult>(ctx.SendAndGrab<TEvDeleteDirectBlockGroupChunksResult>(
                new TEvDeleteDirectBlockGroupChunks(creds)), TReplyStatus::SESSION_MISMATCH);
            const auto fresh = Connect(ctx, 731, 5, 255);
            AssertReadResult(ctx.SendAndGrab<TEvReadResult>(new TEvRead(fresh, {32, 0, MinBlockSize}, {true})),
                TString(MinBlockSize, '\0'), config.EnableChecksums);
            AssertStatus<TEvDeleteDirectBlockGroupChunksResult>(ctx.SendAndGrab<TEvDeleteDirectBlockGroupChunksResult>(
                new TEvDeleteDirectBlockGroupChunks(fresh)), TReplyStatus::OK);

            write(Connect(ctx, 731, 5, 256), 'B');
            ctx.WaitForReservationsSettled();
            ctx.StopDDisk(0);
            ctx.RestartPDisk(0);
            ctx.StartDDisk(0);
            const auto replacement = Connect(ctx, 731, 6, 256);
            AssertReadResult(ctx.SendAndGrab<TEvReadResult>(new TEvRead(replacement, {32, 0, MinBlockSize}, {true})),
                MakeData('B', MinBlockSize), config.EnableChecksums);
        }
    }

    Y_UNIT_TEST(DeleteDirectBlockGroupChunksAtRedLogPressure) {
        using namespace NDDisk;
        using TLock = NPDisk::TEvChunkLock;
        TTestContext ctx({.ForcePDiskFallback = true}, NLog::PRI_ERROR, 1, ChunkSize, true, false,
            MakeIntrusive<NPDisk::TSectorMap>(64_GB), std::nullopt, /*separateLog=*/true);
        // Use a dynamic owner so no static-group log bonus can mask RED.
        const auto slot = ctx.AddDDiskOnPDisk(0, EGroupConfigurationType::Dynamic);
        ctx.DDiskServiceId = ctx.Disks[slot].DDiskServiceId;
        const auto removed = Connect(ctx, 730, 1);
        const auto kept = Connect(ctx, 730, 1, 1);
        const auto retained = Connect(ctx, 730, 1, 2);
        const auto startWrite = [&](const TQueryCredentials& creds, ui32 chunk, char value) {
            auto request = std::make_unique<TEvWrite>(creds, TBlockSelector(chunk, 0, MinBlockSize), TWriteInstruction(0));
            request->AddPayloadThenChecksum(MakeAlignedRope(MakeData(value, MinBlockSize)));
            ctx.Send(request.release());
        };
        startWrite(removed, 32, 'A');
        AssertStatus<TEvWriteResult>(ctx.Grab<TEvWriteResult>(), TReplyStatus::OK);
        startWrite(retained, 35, 'D');
        AssertStatus<TEvWriteResult>(ctx.Grab<TEvWriteResult>(), TReplyStatus::OK);
        startWrite(kept, 33, 'B');
        AssertStatus<TEvWriteResult>(ctx.Grab<TEvWriteResult>(), TReplyStatus::OK);
        ctx.WaitForReservationsSettled();
        const auto before = ctx.SendAndGrab<TEvGateState>(NActors::NewEvent<TEvControlGate>());
        const auto locked = ctx.SendToPDiskAndGrab<NPDisk::TEvChunkLockResult>(
            NActors::NewEvent<TLock>(TLock::LOG, 0, NKikimrBlobStorage::TPDiskSpaceColor::RED));
        UNIT_ASSERT_C(!locked->Get()->LockedChunks.empty(), locked->Get()->ToString());
        AssertStatus<TEvDeleteDirectBlockGroupChunksResult>(ctx.SendAndGrab<TEvDeleteDirectBlockGroupChunksResult>(
            new TEvDeleteDirectBlockGroupChunks(removed)), TReplyStatus::OK);
        const auto deletion = ctx.SendAndGrab<TEvGateState>(NActors::NewEvent<TEvControlGate>());
        UNIT_ASSERT_GT(deletion->Get()->LastLogLsn, before->Get()->LastLogLsn);
        UNIT_ASSERT(deletion->Get()->LastLogStatus == NKikimrProto::OK);

        // Hold PDisk's actual rejection of another group's increment. The
        // dependent snapshot must never become a starting point at RED.
        auto gate = NActors::MakeEventUnique<TEvControlGate>(NPDisk::TEvLogResult::EventType);
        gate->LogStatus = NKikimrProto::OUT_OF_SPACE;
        ctx.SendAndGrab<TEvGateState>(gate.release());
        startWrite(kept, 34, 'C');
        WaitNativeGate(ctx);
        const auto failure = ctx.SendAndGrab<TEvGateState>(NActors::NewEvent<TEvControlGate>());
        UNIT_ASSERT_GT(failure->Get()->LastLogLsn, deletion->Get()->LastLogLsn);
        UNIT_ASSERT(failure->Get()->LastLogStatus == NKikimrProto::OUT_OF_SPACE);
        ctx.Send(new TEvDeleteDirectBlockGroupChunks(retained), 704);
        AssertStatus<TEvReadResult>(ctx.SendAndGrab<TEvReadResult>(
            new TEvRead(retained, {35, 0, MinBlockSize}, {true})), TReplyStatus::BUSY);
        ctx.SendAndGrab<TEvGateState>(NActors::NewEvent<TEvControlGate>(0, true));
        auto interrupted = ctx.Grab<TEvDeleteDirectBlockGroupChunksResult>();
        UNIT_ASSERT_VALUES_EQUAL(interrupted->Cookie, 704);
        AssertStatus<TEvDeleteDirectBlockGroupChunksResult>(interrupted, TReplyStatus::ERROR);
        AssertStatus<TEvWriteResult>(ctx.Grab<TEvWriteResult>(), TReplyStatus::SESSION_MISMATCH);
        const auto unlocked = ctx.SendToPDiskAndGrab<NPDisk::TEvChunkUnlockResult>(
            NActors::NewEvent<NPDisk::TEvChunkUnlock>(TLock::LOG));
        UNIT_ASSERT_VALUES_EQUAL(unlocked->Get()->UnlockedChunks, locked->Get()->LockedChunks.size());

        for (const bool restartPDisk : {false, true}) {
            ctx.StopDDisk(slot);
            if (restartPDisk) {
                ctx.RestartPDisk(slot);
            }
            ctx.StartDDisk(slot);
            ctx.DDiskServiceId = ctx.Disks[slot].DDiskServiceId;
            const auto fresh = Connect(ctx, 730, 2, 1);
            for (ui32 chunk : {32u, 33u, 34u, 35u}) {
                AssertReadResult(ctx.SendAndGrab<TEvReadResult>(new TEvRead(fresh, {chunk, 0, MinBlockSize}, {true})),
                    MakeData(chunk == 33 ? 'B' : chunk == 35 ? 'D' : '\0', MinBlockSize));
            }
        }
    }

    Y_UNIT_TEST(DeleteDirectBlockGroupChunksReplay) {
        using namespace NDDisk;
        for (const bool checksums : {false, true}) {
            TDDiskConfig config;
            config.EnableChecksums = checksums;
            config.ForcePDiskFallback = true;
            TTestContext ctx(config, NLog::PRI_ERROR, 1, ChunkSize, false, false,
                MakeIntrusive<NPDisk::TSectorMap>(64_GB));
            auto zero = Connect(ctx, 701, 1);
            auto one = Connect(ctx, 701, 1, 1);
            auto other = Connect(ctx, 702, 1);
            const auto write = [&](const TQueryCredentials& creds, ui32 chunk, char value) {
                auto request = std::make_unique<TEvWrite>(creds, TBlockSelector(chunk, 0, MinBlockSize), TWriteInstruction(0));
                request->AddPayloadThenChecksum(MakeAlignedRope(MakeData(value, MinBlockSize)));
                AssertStatus<TEvWriteResult>(ctx.SendAndGrab<TEvWriteResult>(request.release()), TReplyStatus::OK);
            };
            const auto read = [&](const TQueryCredentials& creds, ui32 chunk, char value) {
                AssertReadResult(ctx.SendAndGrab<TEvReadResult>(
                    new TEvRead(creds, {chunk, 0, MinBlockSize}, {true})), MakeData(value, MinBlockSize), checksums);
            };
            write(zero, 0, 'A');
            write(zero, 32, 'B');
            write(one, 1, 'C');
            write(one, 33, 'D');
            write(other, 0, 'E');

            for (ui32 pass = 0; pass < 3; ++pass) {
                if (pass == 2) {
                    AssertStatus<TEvDeleteTabletChunksResult>(ctx.SendAndGrab<TEvDeleteTabletChunksResult>(
                        new TEvDeleteTabletChunks(zero)), TReplyStatus::OK);
                } else {
                    AssertStatus<TEvDeleteDirectBlockGroupChunksResult>(ctx.SendAndGrab<TEvDeleteDirectBlockGroupChunksResult>(
                        new TEvDeleteDirectBlockGroupChunks(zero)), TReplyStatus::OK);
                    read(one, 1, 'C');
                    read(one, 33, 'D');
                }
                read(other, 0, 'E');
                const auto old = zero;
                ctx.RestartDDisk(0);
                AssertStatus<TEvDeleteDirectBlockGroupChunksResult>(ctx.SendAndGrab<TEvDeleteDirectBlockGroupChunksResult>(
                    new TEvDeleteDirectBlockGroupChunks(old)), TReplyStatus::SESSION_MISMATCH);
                zero = Connect(ctx, 701, 1);
                one = Connect(ctx, 701, 1, 1);
                other = Connect(ctx, 702, 1);
                read(zero, 0, '\0');
                read(zero, 32, '\0');
                read(one, 1, pass == 2 ? '\0' : 'C');
                read(one, 33, pass == 2 ? '\0' : 'D');
                read(other, 0, 'E');
            }
            write(one, 32, 'F');
            ctx.RestartDDisk(0);
            read(Connect(ctx, 701, 2, 1), 32, 'F');
        }
    }

    Y_UNIT_TEST(PersistentBufferCutoffSurvivesRestart) {
        using namespace NDDisk;
        constexpr ui64 tabletId = 1201;
        constexpr ui32 generation = 2;
        constexpr ui64 lsn = 17;
        const TBlockSelector selector(7, 3 * MinBlockSize, MinBlockSize);
        const TString payload = MakeData('P', selector.Size);

        TPersistentBufferFormat format;
        format.EnableWritesBatching = false;
        TTestContext ctx({.ForcePDiskFallback = true}, NLog::PRI_ERROR, 1, ChunkSize,
            false, false, MakeIntrusive<NPDisk::TSectorMap>(64_GB), format);
        TQueryCredentials dataCreds;
        const auto connect = [&] {
            dataCreds = Connect(ctx, tabletId, generation);
            ctx.DDiskServiceId = MakeBlobStoragePersistentBufferId(ctx.NodeId, PDiskId, SlotId);
            auto creds = TQueryCredentials::ToPersistentBuffer(tabletId, generation, std::nullopt, 0);
            auto result = ctx.SendAndGrab<TEvConnectResult>(new TEvConnect(creds));
            AssertStatus<TEvConnectResult>(result, TReplyStatus::OK);
            creds.DDiskInstanceGuid = result->Get()->Record.GetDDiskInstanceGuid();
            creds.ConnectionToken.emplace(result->Get()->Record.GetConnectionToken());
            return creds;
        };
        auto creds = connect();
        const auto token = ctx.SendAndGrab<TEvGetPersistentBufferRegistrationTokenResult>(
            new TEvGetPersistentBufferRegistrationToken(creds));
        AssertStatus<TEvGetPersistentBufferRegistrationTokenResult>(token, TReplyStatus::OK);
        AssertStatus<TEvRegisterPersistentBufferResult>(ctx.SendAndGrab<TEvRegisterPersistentBufferResult>(
            new TEvRegisterPersistentBuffer(creds, token->Get()->Record.GetToken())), TReplyStatus::OK);

        auto write = std::make_unique<TEvWritePersistentBuffer>(creds, selector, lsn, TWriteInstruction(0));
        write->AddPayloadThenChecksum(MakeAlignedRope(payload));
        AssertStatus<TEvWritePersistentBufferResult>(
            ctx.SendAndGrab<TEvWritePersistentBufferResult>(write.release()), TReplyStatus::OK);

        const auto list = [&] {
            auto result = ctx.SendAndGrab<TEvListPersistentBufferResult>(new TEvListPersistentBuffer(creds));
            AssertStatus<TEvListPersistentBufferResult>(result, TReplyStatus::OK);
            return result;
        };
        const auto read = [&] {
            return ctx.SendAndGrab<TEvReadPersistentBufferResult>(
                new TEvReadPersistentBuffer(creds, selector, lsn, generation, {true}));
        };

        // Pull the first data mapping from this very PB. Local DDisk deletion
        // must preserve the PB registration, payload and erase barrier.
        auto sync = std::make_unique<TEvSync>(dataCreds);
        sync->AddSegmentFromPB({ctx.NodeId, PDiskId, SlotId}, *creds.DDiskInstanceGuid, selector, lsn, generation);
        AssertStatus<TEvSyncResult>(ctx.SendToAndGrab<TEvSyncResult>(0, sync.release()), TReplyStatus::OK);
        AssertReadResult(ctx.SendToAndGrab<TEvReadResult>(0, new TEvRead(dataCreds, selector, {true})), payload);
        auto remove = [&] {
            AssertStatus<TEvDeleteDirectBlockGroupChunksResult>(ctx.SendToAndGrab<TEvDeleteDirectBlockGroupChunksResult>(
                0, new TEvDeleteDirectBlockGroupChunks(dataCreds)), TReplyStatus::OK);
        };
        remove();
        UNIT_ASSERT_VALUES_EQUAL(list()->Get()->Record.RecordsSize(), 1);
        ctx.RestartDDisk(0);
        creds = connect();
        AssertReadResult(ctx.SendToAndGrab<TEvReadResult>(0, new TEvRead(dataCreds, selector, {true})),
            TString(selector.Size, '\0'));
        const auto retained = list();
        UNIT_ASSERT_VALUES_EQUAL(retained->Get()->Record.RecordsSize(), 1);
        const auto& record = retained->Get()->Record.GetRecords(0);
        UNIT_ASSERT_VALUES_EQUAL(record.GetGeneration(), generation);
        UNIT_ASSERT_VALUES_EQUAL(record.GetLsn(), lsn);
        UNIT_ASSERT_VALUES_EQUAL(record.GetSelector().GetVChunkIndex(), selector.VChunkIndex);
        UNIT_ASSERT_VALUES_EQUAL(record.GetSelector().GetOffsetInBytes(), selector.OffsetInBytes);
        UNIT_ASSERT_VALUES_EQUAL(record.GetSelector().GetSize(), selector.Size);
        const auto data = read();
        AssertStatus<TEvReadPersistentBufferResult>(data, TReplyStatus::OK);
        UNIT_ASSERT_VALUES_EQUAL(data->Get()->GetPayload(0).ConvertToString(), payload);

        AssertStatus<TEvErasePersistentBufferResult>(ctx.SendAndGrab<TEvErasePersistentBufferResult>(
            new TEvErasePersistentBuffer(creds, lsn)), TReplyStatus::OK);
        auto rewrite = std::make_unique<TEvWrite>(dataCreds, selector, TWriteInstruction(0));
        rewrite->AddPayloadThenChecksum(MakeAlignedRope(payload));
        AssertStatus<TEvWriteResult>(ctx.SendToAndGrab<TEvWriteResult>(0, rewrite.release()), TReplyStatus::OK);
        remove();
        ctx.RestartDDisk(0);
        creds = connect();
        const auto erased = list();
        UNIT_ASSERT_VALUES_EQUAL(erased->Get()->Record.GetBarrierLsn(), lsn);
        UNIT_ASSERT_VALUES_EQUAL(erased->Get()->Record.RecordsSize(), 0);
        AssertStatus<TEvReadPersistentBufferResult>(read(), TReplyStatus::MISSING_RECORD);
    }

    Y_UNIT_TEST(SectorMapRejectsMultiplePDisks) {
        auto sectors = MakeIntrusive<NPDisk::TSectorMap>(64_GB);
        UNIT_ASSERT_EXCEPTION_CONTAINS(
            TTestContext({}, NLog::PRI_ERROR, 2, ChunkSize, false, false, sectors),
            yexception, "SectorMap supports exactly one PDisk");

        TTestContext ctx({.ForcePDiskFallback = true}, NLog::PRI_ERROR, 1,
            ChunkSize, false, false, sectors);
        UNIT_ASSERT_EXCEPTION_CONTAINS(ctx.AddPDisk(), yexception,
            "SectorMap supports exactly one PDisk");
        UNIT_ASSERT_EXCEPTION_CONTAINS(ctx.AddDisk(), yexception,
            "SectorMap supports exactly one PDisk");
        UNIT_ASSERT_VALUES_EQUAL(ctx.PDisks.size(), 1);
        UNIT_ASSERT_VALUES_EQUAL(ctx.Disks.size(), 1);

        // Rejected additions must leave the existing PDisk usable.
        const auto creds = Connect(ctx, 703, 1);
        const TString data = MakeData('S', MinBlockSize);
        auto write = std::make_unique<NDDisk::TEvWrite>(creds,
            NDDisk::TBlockSelector(0, 0, MinBlockSize), NDDisk::TWriteInstruction(0));
        write->AddPayloadThenChecksum(MakeAlignedRope(data));
        AssertStatus<NDDisk::TEvWriteResult>(ctx.SendAndGrab<NDDisk::TEvWriteResult>(write.release()), TReplyStatus::OK);
        AssertReadResult(ctx.SendAndGrab<NDDisk::TEvReadResult>(
            new NDDisk::TEvRead(creds, {0, 0, MinBlockSize}, {true})), data);
    }

    Y_UNIT_TEST(DevNullDiscardsNonzeroWritesWithoutChecksums_Uring) {
        if (!NPDisk::RequireUring()) { return; }
        TestDevNullWriteAndRead(false);
    }

    Y_UNIT_TEST(DevNullVerifiesZeroWritesAndReadsWithChecksums_Uring) {
        if (!NPDisk::RequireUring()) { return; }
        TestDevNullWriteAndRead(true);
    }

    Y_UNIT_TEST(CoroutineParkedWriteSessionReplacement_Uring) {
        if (!NPDisk::RequireUring()) {
            return;
        }
        for (bool generation : {false, true}) {
            TTestContext ctx({}, NLog::PRI_ERROR, 1, std::nullopt, true);
            auto creds = Connect(ctx, 994, 1);

            auto write = [&](const auto& credentials, ui64 chunk, ui64 cookie, ui32 block = 2) {
                auto request = std::make_unique<NDDisk::TEvWrite>(credentials,
                    NDDisk::TBlockSelector(chunk, block * MinBlockSize, MinBlockSize), NDDisk::TWriteInstruction(0));
                request->AddPayloadThenChecksum(MakeAlignedRope(MakeData('A', MinBlockSize)));
                ctx.Send(request.release(), cookie);
            };
            write(creds, 0, 500);
            AssertStatus<NDDisk::TEvWriteResult>(ctx.Grab<NDDisk::TEvWriteResult>(), TReplyStatus::OK);
            ctx.WaitForReservationsSettled();
            auto initial = ctx.SendAndGrab<TEvGateState>(NActors::NewEvent<TEvControlGate>(NPDisk::TEvChunkReserveResult::EventType));
            const auto reserved = initial->Get()->Reserved;
            UNIT_ASSERT(reserved > 0);
            for (size_t i = 0; i < reserved; ++i) {
                write(creds, i + 1, 500);
                AssertStatus<NDDisk::TEvWriteResult>(ctx.Grab<NDDisk::TEvWriteResult>(), TReplyStatus::OK);
            }
            WaitNativeGate(ctx);
            auto empty = ctx.SendAndGrab<TEvGateState>(NActors::NewEvent<TEvControlGate>());
            UNIT_ASSERT_VALUES_EQUAL(empty->Get()->Reserved, 0);
            write(creds, 100, 501);
            // The write parks until a reserve arrives; the read of its unpublished chunk
            // answers zeroes without waiting for that allocation.
            ctx.Send(new NDDisk::TEvRead(creds, {100, 0, MinBlockSize}, {true}), 502);
            auto unpublished = ctx.Grab<NDDisk::TEvReadResult>();
            AssertStatus<NDDisk::TEvReadResult>(unpublished, TReplyStatus::OK);
            UNIT_ASSERT_VALUES_EQUAL(unpublished->Cookie, 502);
            UNIT_ASSERT_VALUES_EQUAL(unpublished->Get()->GetPayload(0).ConvertToString(),
                TString(MinBlockSize, '\0'));
            auto fresh = NDDisk::TQueryCredentials::ToDDisk(994, generation ? 2 : 1,
                generation ? 0 : 1, std::nullopt, 0);
            auto connected = ctx.SendAndGrab<NDDisk::TEvConnectResult>(new NDDisk::TEvConnect(fresh));
            AssertStatus<NDDisk::TEvConnectResult>(connected, TReplyStatus::OK);
            fresh.DDiskInstanceGuid = connected->Get()->Record.GetDDiskInstanceGuid();
            fresh.ConnectionToken.emplace(connected->Get()->Record.GetConnectionToken());
            write(fresh, 100, 503, 3);
            ctx.SendAndGrab<TEvGateState>(NActors::NewEvent<TEvControlGate>(0, true));
            std::set<ui64> cookies;
            for (ui32 i = 0; i < 2; ++i) {
                auto result = ctx.Grab<NDDisk::TEvWriteResult>();
                UNIT_ASSERT(cookies.insert(result->Cookie).second);
                AssertStatus<NDDisk::TEvWriteResult>(result, result->Cookie == 501 ? TReplyStatus::SESSION_MISMATCH : TReplyStatus::OK);
            }
            auto completed = ctx.SendAndGrab<TEvGateState>(NActors::NewEvent<TEvControlGate>());
            UNIT_ASSERT(completed->Get()->Router);
            UNIT_ASSERT_VALUES_EQUAL(completed->Get()->Held, 0);
            // Batches that complete inline emit no mailbox event. Verify the revoked
            // write left its block untouched and the replacement wrote its own block.
            AssertReadResult(ctx.SendAndGrab<NDDisk::TEvReadResult>(
                new NDDisk::TEvRead(fresh, {100, 2 * MinBlockSize, MinBlockSize}, {true})),
                TString(MinBlockSize, '\0'));
            AssertReadResult(ctx.SendAndGrab<NDDisk::TEvReadResult>(
                new NDDisk::TEvRead(fresh, {100, 3 * MinBlockSize, MinBlockSize}, {true})),
                MakeData('A', MinBlockSize));
            ctx.StopDDisk(0);
        }
    }

    Y_UNIT_TEST(DisjointNativeWritesAcrossConnectionReplacement_Uring) {
        if (!NPDisk::RequireUring()) {
            return;
        }
        TTestContext ctx({}, NLog::PRI_ERROR, 1, std::nullopt, true);
        auto creds = Connect(ctx, 991, 1);

        auto write = [&](const auto& credentials, ui32 block, char value, ui64 cookie) {
            auto request = std::make_unique<NDDisk::TEvWrite>(credentials,
                NDDisk::TBlockSelector(0, block * MinBlockSize, MinBlockSize), NDDisk::TWriteInstruction(0));
            request->AddPayloadThenChecksum(MakeAlignedRope(MakeData(value, MinBlockSize)));
            ctx.Send(request.release(), cookie);
        };
        write(creds, 0, 'I', 500);
        AssertStatus<NDDisk::TEvWriteResult>(ctx.Grab<NDDisk::TEvWriteResult>(), TReplyStatus::OK);
        ctx.WaitForReservationsSettled();
        ctx.SendAndGrab<TEvGateState>(NActors::NewEvent<TEvControlGate>(TEvents::TEvResumeRunnable::EventType));
        write(creds, 1, 'A', 501);
        WaitNativeGate(ctx);
        write(creds, 2, 'S', 502);
        // The second writer waits for the first writer to release their shared metadata
        // pair before admitting anything. The first writer is already accepted.
        auto fresh = Connect(ctx, 991, 2);
        write(fresh, 3, 'B', 503);
        write(fresh, 4, 'C', 504);
        const auto held = ctx.SendAndGrab<TEvGateState>(NActors::NewEvent<TEvControlGate>());
        UNIT_ASSERT(held->Get()->Held >= 1);
        UNIT_ASSERT(held->Get()->Router);
        ctx.SendAndGrab<TEvGateState>(NActors::NewEvent<TEvControlGate>(0, true));
        // The writer which was parked before admission sees the replaced session; the
        // accepted writer and both writers on the fresh connection complete.
        std::set<ui64> cookies;
        for (ui32 i = 0; i < 4; ++i) {
            auto result = ctx.Grab<NDDisk::TEvWriteResult>();
            UNIT_ASSERT(cookies.insert(result->Cookie).second);
            AssertStatus<NDDisk::TEvWriteResult>(result,
                result->Cookie == 502 ? TReplyStatus::SESSION_MISMATCH : TReplyStatus::OK);
        }
        UNIT_ASSERT(cookies == (std::set<ui64>{501, 502, 503, 504}));
        const auto state = ctx.SendAndGrab<TEvGateState>(NActors::NewEvent<TEvControlGate>());
        UNIT_ASSERT_VALUES_EQUAL(state->Get()->Held, 0);
        UNIT_ASSERT(state->Get()->IoCompletions >= 4);
        for (const auto& [block, value] : std::array<std::pair<ui32, char>, 4>{{
                {1, 'A'}, {2, '\0'}, {3, 'B'}, {4, 'C'}}}) {
            AssertReadResult(ctx.SendAndGrab<NDDisk::TEvReadResult>(
                new NDDisk::TEvRead(fresh, {0, block * MinBlockSize, MinBlockSize}, {true})),
                MakeData(value, MinBlockSize));
        }
        ctx.StopDDisk(0);
    }

    Y_UNIT_TEST(CoroutineDeletionInterruption_Uring) {
        if (!NPDisk::RequireUring()) {
            return;
        }
        for (bool broken : {false, true}) for (ui32 phase : {0u, 1u, 2u}) {
            TTestContext ctx({.EnableChecksums = phase != 0}, NLog::PRI_ERROR, 1, std::nullopt, true);
            const auto creds = Connect(ctx, 992, 1);
            auto write = std::make_unique<NDDisk::TEvWrite>(creds,
                NDDisk::TBlockSelector(0, 0, MinBlockSize), NDDisk::TWriteInstruction(0));
            write->AddPayloadThenChecksum(MakeAlignedRope(MakeData('A', MinBlockSize)));
            AssertStatus<NDDisk::TEvWriteResult>(ctx.SendAndGrab<NDDisk::TEvWriteResult>(write.release()), TReplyStatus::OK);
            ctx.WaitForReservationsSettled();
            auto before = ctx.SendAndGrab<TEvGateState>(NActors::NewEvent<TEvControlGate>(NPDisk::TEvLogResult::EventType));
            UNIT_ASSERT(before->Get()->Router && before->Get()->IoCompletions > 0);
            ctx.Send(new NDDisk::TEvDeleteTabletChunks(creds), 501);
            WaitNativeGate(ctx);
            if (phase == 2) {
                // Release phase one and arm phase two in the same activation.
                ctx.SendAndGrab<TEvGateState>(NActors::NewEvent<TEvControlGate>(NPDisk::TEvLogResult::EventType, true));
                WaitNativeGate(ctx);
            }
            if (broken) {
                ctx.SendAndGrab<TEvGateState>(NActors::NewEvent<TEvControlGate>(0, false, true));
            }
            else {
                ctx.Send(NActors::NewEvent<NPDisk::TEvLogResult>(NKikimrProto::INVALID_ROUND, 0, "native session loss", 0));
            }
            auto reply = ctx.Grab<NDDisk::TEvDeleteTabletChunksResult>();
            AssertStatus<NDDisk::TEvDeleteTabletChunksResult>(reply, TReplyStatus::ERROR);
            UNIT_ASSERT_VALUES_EQUAL(reply->Cookie, 501);
            ctx.SendAndGrab<TEvGateState>(NActors::NewEvent<TEvControlGate>(0, true));
            // A same-type reply barrier catches a duplicate completion without a timed quiet window.
            ctx.Send(new NDDisk::TEvDeleteTabletChunks(creds), 502);
            auto barrier = ctx.Grab<NDDisk::TEvDeleteTabletChunksResult>();
            UNIT_ASSERT_VALUES_EQUAL(barrier->Cookie, 502);
            AssertStatus<NDDisk::TEvDeleteTabletChunksResult>(barrier, broken ? TReplyStatus::ERROR : TReplyStatus::SESSION_MISMATCH);
            ctx.StopDDisk(0);
        }
    }

    Y_UNIT_TEST(DisjointNativeSyncSourcesRetainCompletePayloads_Uring) {
        if (!NPDisk::RequireUring()) {
            return;
        }
        for (bool checksums : {false, true}) for (bool partial : {false, true}) {
            TTestContext ctx({.EnableChecksums = checksums}, NLog::PRI_ERROR, 1, std::nullopt, true);
            ctx.AddDisk();
            const auto creds = Connect(ctx, 993, 1);
            const auto source = ConnectTo(ctx, 1, 993, 1);
            const TString payload = MakeData('S', 3 * MinBlockSize);
            auto write = std::make_unique<NDDisk::TEvWrite>(source,
                NDDisk::TBlockSelector(0, 0, payload.size()), NDDisk::TWriteInstruction(0));
            write->AddPayloadThenChecksum(MakeAlignedRope(payload));
            AssertStatus<NDDisk::TEvWriteResult>(ctx.SendToAndGrab<NDDisk::TEvWriteResult>(1, write.release()), TReplyStatus::OK);
            auto sourceState = ctx.SendToAndGrab<TEvGateState>(1, NActors::NewEvent<TEvControlGate>());
            UNIT_ASSERT(sourceState->Get()->Router && sourceState->Get()->IoCompletions > 0);
            ctx.SendAndGrab<TEvGateState>(NActors::NewEvent<TEvControlGate>(NDDisk::TEvReadResult::EventType));

            auto sync = [&](ui32 offset, ui32 size, ui64 cookie) {
                auto request = std::make_unique<NDDisk::TEvSync>(creds);
                request->AddSegmentFromDDisk({ctx.NodeId, ctx.Disks[1].PDiskId, ctx.Disks[1].SlotId},
                    *source.DDiskInstanceGuid, {0, offset, size});
                ctx.Send(request.release(), cookie);
            };
            sync(0, payload.size(), 501);
            WaitNativeGate(ctx);
            const ui32 secondSize = partial ? MinBlockSize : 2 * MinBlockSize;
            const TString newer = MakeData('N', secondSize);
            auto overwrite = std::make_unique<NDDisk::TEvWrite>(source,
                NDDisk::TBlockSelector(0, 3 * MinBlockSize, newer.size()), NDDisk::TWriteInstruction(0));
            overwrite->AddPayloadThenChecksum(MakeAlignedRope(newer));
            AssertStatus<NDDisk::TEvWriteResult>(ctx.SendToAndGrab<NDDisk::TEvWriteResult>(1, overwrite.release()), TReplyStatus::OK);
            sync(3 * MinBlockSize, secondSize, 502);
            WaitNativeGate(ctx, 2);
            ctx.SendAndGrab<TEvGateState>(NActors::NewEvent<TEvControlGate>(0, true));
            std::set<ui64> cookies;
            for (ui32 i = 0; i < 2; ++i) {
                auto result = ctx.Grab<NDDisk::TEvSyncResult>();
                AssertStatus<NDDisk::TEvSyncResult>(result, TReplyStatus::OK);
                UNIT_ASSERT(cookies.insert(result->Cookie).second);
                UNIT_ASSERT(result->Get()->Record.GetSegmentResults(0).GetStatus() == TReplyStatus::OK);
            }
            AssertReadResult(ctx.SendAndGrab<NDDisk::TEvReadResult>(
                new NDDisk::TEvRead(creds, {0, 0, static_cast<ui32>(payload.size() + newer.size())}, {true})),
                payload + newer, checksums);
            auto state = ctx.SendAndGrab<TEvGateState>(NActors::NewEvent<TEvControlGate>());
            UNIT_ASSERT(state->Get()->Router && state->Get()->IoCompletions > 0);
            UNIT_ASSERT_VALUES_EQUAL(state->Get()->Held, 0);
            ctx.StopDDisk(0);
            ctx.StopDDisk(1);
        }
    }

    Y_UNIT_TEST(StartupRepairsAbandonedReservations_PDiskFallback) {
        TestShutdownReleasesReservations({.ForcePDiskFallback = true}, true);
    }

    Y_UNIT_TEST(StartupRepairsAbandonedReservationsWithoutChecksums_PDiskFallback) {
        TestShutdownReleasesReservations({.ForcePDiskFallback = true, .EnableChecksums = false}, true);
    }

    Y_UNIT_TEST(StartupRepairsAbandonedReservations_Uring) {
        if (!NPDisk::RequireUring()) { return; }
        TestShutdownReleasesReservations({}, true);
    }

    Y_UNIT_TEST(StartupRepairsAbandonedReservationsWithoutChecksums_Uring) {
        if (!NPDisk::RequireUring()) { return; }
        TestShutdownReleasesReservations({.EnableChecksums = false}, true);
    }

    Y_UNIT_TEST(ShutdownReleasesReservations_Uring) {
        if (!NPDisk::RequireUring()) { return; }
        TestShutdownReleasesReservations({});
    }

    Y_UNIT_TEST(ShutdownReleasesReservations_PDiskFallback) {
        TestShutdownReleasesReservations({.ForcePDiskFallback = true});
    }

    Y_UNIT_TEST(ShutdownReleasesReservationsWithoutChecksums_Uring) {
        if (!NPDisk::RequireUring()) { return; }
        TestShutdownReleasesReservations({.EnableChecksums = false});
    }

    Y_UNIT_TEST(ShutdownReleasesReservationsWithoutChecksums_PDiskFallback) {
        TestShutdownReleasesReservations({.ForcePDiskFallback = true, .EnableChecksums = false});
    }
    Y_UNIT_TEST(WriteAndReadUnalignedPayload_Uring) {
        TestWriteAndReadPayloadLayout({}, EPayloadLayout::Unaligned);
    }

    Y_UNIT_TEST(WriteAndReadUnalignedPayload_PDiskFallback) {
        TestWriteAndReadPayloadLayout({.ForcePDiskFallback = true}, EPayloadLayout::Unaligned);
    }

    Y_UNIT_TEST(WriteAndReadFragmentedUnalignedPayload_Uring) {
        TestWriteAndReadPayloadLayout({}, EPayloadLayout::FragmentedUnaligned);
    }

    Y_UNIT_TEST(WriteAndReadFragmentedUnalignedPayload_PDiskFallback) {
        TestWriteAndReadPayloadLayout({.ForcePDiskFallback = true}, EPayloadLayout::FragmentedUnaligned);
    }

    Y_UNIT_TEST(WriteAndReadFragmentedAlignedPayload_Uring) {
        TestWriteAndReadPayloadLayout({}, EPayloadLayout::FragmentedAligned);
    }

    Y_UNIT_TEST(WriteAndReadFragmentedAlignedPayload_PDiskFallback) {
        TestWriteAndReadPayloadLayout({.ForcePDiskFallback = true}, EPayloadLayout::FragmentedAligned);
    }

    Y_UNIT_TEST(WriteAndRead_4KiB_Uring) {
        if (!NPDisk::RequireUring()) { return; }
        TestWriteAndRead({}, 4_KB);
    }

    Y_UNIT_TEST(WriteAndRead_4KiB_PDiskFallback) {
        TestWriteAndRead({.ForcePDiskFallback = true}, 4_KB);
    }

    Y_UNIT_TEST(WriteAndRead_8KiB_Uring) {
        if (!NPDisk::RequireUring()) { return; }
        TestWriteAndRead({}, 8_KB);
    }

    Y_UNIT_TEST(WriteAndRead_8KiB_PDiskFallback) {
        TestWriteAndRead({.ForcePDiskFallback = true}, 8_KB);
    }

    Y_UNIT_TEST(WriteAndRead_1MiB_Uring) {
        if (!NPDisk::RequireUring()) { return; }
        TestWriteAndRead({}, 1_MB);
    }

    Y_UNIT_TEST(WriteAndRead_1MiB_PDiskFallback) {
        TestWriteAndRead({.ForcePDiskFallback = true}, 1_MB);
    }

    Y_UNIT_TEST(WriteAndReadWithoutChecksums_Uring) {
        if (!NPDisk::RequireUring()) { return; }
        TestWriteAndReadWithoutChecksums({});
    }

    Y_UNIT_TEST(WriteAndReadWithoutChecksums_PDiskFallback) {
        TestWriteAndReadWithoutChecksums({.ForcePDiskFallback = true});
    }

    Y_UNIT_TEST(CheckVChunksArePerTablet_Uring) {
        if (!NPDisk::RequireUring()) { return; }
        TestCheckVChunksArePerTablet({});
    }

    Y_UNIT_TEST(CheckVChunksArePerTablet_PDiskFallback) {
        TestCheckVChunksArePerTablet({.ForcePDiskFallback = true});
    }

    Y_UNIT_TEST(OverwriteSameOffset_Uring) {
        if (!NPDisk::RequireUring()) { return; }
        TestOverwrite({});
    }

    Y_UNIT_TEST(OverwriteSameOffset_PDiskFallback) {
        TestOverwrite({.ForcePDiskFallback = true});
    }

    Y_UNIT_TEST(ReadUnallocatedChunk_Uring) {
        if (!NPDisk::RequireUring()) { return; }
        TestReadUnallocatedChunk({});
    }

    Y_UNIT_TEST(ReadUnallocatedChunk_PDiskFallback) {
        TestReadUnallocatedChunk({.ForcePDiskFallback = true});
    }

    Y_UNIT_TEST(ManyVChunksPerTablet_Uring) {
        if (!NPDisk::RequireUring()) { return; }
        TestManyVChunks({});
    }

    Y_UNIT_TEST(ManyVChunksPerTablet_PDiskFallback) {
        TestManyVChunks({.ForcePDiskFallback = true});
    }

    Y_UNIT_TEST(MultiTabletInterleavedWrites_Uring) {
        if (!NPDisk::RequireUring()) { return; }
        TestMultiTabletInterleaved({});
    }

    Y_UNIT_TEST(MultiTabletInterleavedWrites_PDiskFallback) {
        TestMultiTabletInterleaved({.ForcePDiskFallback = true});
    }

    Y_UNIT_TEST(MultiTabletInterleavedWritesWithDDiskRestart_Uring) {
        if (!NPDisk::RequireUring()) { return; }
        TestMultiTabletInterleavedWritesWithDDiskRestart({});
    }

    Y_UNIT_TEST(MultiTabletInterleavedWritesWithDDiskRestart_PDiskFallback) {
        TestMultiTabletInterleavedWritesWithDDiskRestart({.ForcePDiskFallback = true});
    }

    Y_UNIT_TEST(MultipleRestarts_Uring) {
        if (!NPDisk::RequireUring()) { return; }
        TestMultipleRestarts({});
    }

    Y_UNIT_TEST(MultipleRestarts_PDiskFallback) {
        TestMultipleRestarts({.ForcePDiskFallback = true});
    }

    Y_UNIT_TEST(OverwriteAfterRestart_Uring) {
        if (!NPDisk::RequireUring()) { return; }
        TestOverwriteAfterRestart({});
    }

    Y_UNIT_TEST(OverwriteAfterRestart_PDiskFallback) {
        TestOverwriteAfterRestart({.ForcePDiskFallback = true});
    }

    Y_UNIT_TEST(EmptyRestart_Uring) {
        if (!NPDisk::RequireUring()) { return; }
        TestEmptyRestart({});
    }

    Y_UNIT_TEST(EmptyRestart_PDiskFallback) {
        TestEmptyRestart({.ForcePDiskFallback = true});
    }

    Y_UNIT_TEST(ConnectionTokenAcrossRestart) {
        TestConnectionTokenAcrossRestart();
    }

    Y_UNIT_TEST(ConnectionTokenCollisionAcrossRestart) {
        TestConnectionTokenCollisionAcrossRestart();
    }

    Y_UNIT_TEST(RestartAfterCutLog_Uring) {
        if (!NPDisk::RequireUring()) { return; }
        TestRestartAfterCutLog({});
    }

    Y_UNIT_TEST(RestartAfterCutLog_PDiskFallback) {
        TestRestartAfterCutLog({.ForcePDiskFallback = true});
    }

    Y_UNIT_TEST(ReadWithoutConnect_Uring) {
        if (!NPDisk::RequireUring()) { return; }
        TestReadWithoutConnect({});
    }

    Y_UNIT_TEST(ReadWithoutConnect_PDiskFallback) {
        TestReadWithoutConnect({.ForcePDiskFallback = true});
    }

    Y_UNIT_TEST(PDiskRestartWithReservedChunks_DDiskZombie_Uring) {
        if (!NPDisk::RequireUring()) { return; }
        TestPDiskRestartWithReservedChunks({}, /*restartDDisk=*/false);
    }

    Y_UNIT_TEST(PDiskRestartWithReservedChunks_DDiskZombie_PDiskFallback) {
        TestPDiskRestartWithReservedChunks({.ForcePDiskFallback = true}, /*restartDDisk=*/false);
    }

    Y_UNIT_TEST(PDiskRestartWithReservedChunks_DDiskRestart_Uring) {
        if (!NPDisk::RequireUring()) { return; }
        TestPDiskRestartWithReservedChunks({}, /*restartDDisk=*/true);
    }

    Y_UNIT_TEST(PDiskRestartWithReservedChunks_DDiskRestart_PDiskFallback) {
        TestPDiskRestartWithReservedChunks({.ForcePDiskFallback = true}, /*restartDDisk=*/true);
    }

    Y_UNIT_TEST(Smoke_2Tablets_2VChunks_1Segment) {
        TestSync(2, 2, 8, 1);
    }

    Y_UNIT_TEST(PhysicalChunkSizeFullChunkIo_Uring) {
        if (!NPDisk::RequireUring()) { return; }
        TestPhysicalChunkSizeFullChunkIo({});
    }

    Y_UNIT_TEST(PhysicalChunkSizeFullChunkIo_PDiskFallback) {
        TestPhysicalChunkSizeFullChunkIo({.ForcePDiskFallback = true});
    }

    Y_UNIT_TEST(DeleteTabletChunks_Uring) {
        if (!NPDisk::RequireUring()) { return; }
        TestDeleteTabletChunks({});
    }

    Y_UNIT_TEST(DeleteTabletChunks_PDiskFallback) {
        TestDeleteTabletChunks({.ForcePDiskFallback = true});
    }
}

} // NKikimr
