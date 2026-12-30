#include <ydb/core/blobstorage/ddisk/ut/ddisk_actor_pdisk_common_ut.h>

#include <util/datetime/base.h>

#include <bitset>

namespace NKikimr {
    namespace {

        void TestFillAndRestart() {
            constexpr ui64 capacity = 32_GB;
            ui64 records = 0;
            ui64 lastLsn = 0;
            constexpr ui32 window = 256;
            NDDisk::TPersistentBufferFormat format;
            format.MaxChunks = capacity / ChunkSize;
            format.PerTabletStorageLimit = 64_GB;
            format.MaxInMemoryCache = 0;
            auto sectors = MakeIntrusive<NPDisk::TSectorMap>(64_GB);
            TTestContext ctx({.ForcePDiskFallback = true}, NLog::PRI_ERROR, 1,
                             ChunkSize, false, false, sectors, format);
            Connect(ctx, 1201, 1);
            ctx.DDiskServiceId = MakeBlobStoragePersistentBufferId(ctx.NodeId, PDiskId, SlotId);

            auto connect = [&] {
                auto creds = NDDisk::TQueryCredentials::ToPersistentBuffer(1201, 1, std::nullopt, 0);
                auto result = ctx.SendAndGrab<NDDisk::TEvConnectResult>(new NDDisk::TEvConnect(creds));
                AssertStatus<NDDisk::TEvConnectResult>(result, TReplyStatus::OK);
                creds.DDiskInstanceGuid = result->Get()->Record.GetDDiskInstanceGuid();
                creds.ConnectionToken.emplace(result->Get()->Record.GetConnectionToken());
                return creds;
            };
            auto creds = connect();
            auto token = ctx.SendAndGrab<NDDisk::TEvGetPersistentBufferRegistrationTokenResult>(
                new NDDisk::TEvGetPersistentBufferRegistrationToken(creds));
            AssertStatus<NDDisk::TEvGetPersistentBufferRegistrationTokenResult>(token, TReplyStatus::OK);
            AssertStatus<NDDisk::TEvRegisterPersistentBufferResult>(
                ctx.SendAndGrab<NDDisk::TEvRegisterPersistentBufferResult>(
                    new NDDisk::TEvRegisterPersistentBuffer(creds, token->Get()->Record.GetToken())), TReplyStatus::OK);

            const TString payload(MinBlockSize, '\0');
            // This test verifies recovery after filling the buffer. Keep a watchdog for
            // the fill, and report throughput via the measured bytes and elapsed time.
            constexpr auto fillTimeout = TDuration::Minutes(5);
            const auto writeStart = TMonotonic::Now();
            const auto writeDeadline = writeStart + fillTimeout;
            const auto remainingWriteTime = [&] {
                const auto now = TMonotonic::Now();
                UNIT_ASSERT_C(now < writeDeadline, "PersistentBuffer fill deadline exceeded after "
                    << records << " confirmed writes");
                return writeDeadline - now;
            };
            bool fillingSerially = false;
            for (ui64 base = 0;;) {
                remainingWriteTime();
                const ui64 end = base + (fillingSerially ? 1 : window);
                for (ui64 i = base; i < end; ++i) {
                    auto request = std::make_unique<NDDisk::TEvWritePersistentBuffer>(creds,
                                                                                      NDDisk::TBlockSelector(i / (ChunkSize / MinBlockSize),
                                                                                                             (i % (ChunkSize / MinBlockSize)) * MinBlockSize, MinBlockSize),
                                                                                      i + 1, NDDisk::TWriteInstruction(0));
                    request->AddPayloadThenChecksum(MakeAlignedRope(payload));
                    ctx.Send(request.release(), i + 1);
                }
                std::bitset<window> replies;
                bool overfill = false;
                for (ui64 i = base; i < end; ++i) {
                    const auto timeout = std::min(remainingWriteTime(), TDuration::Seconds(30));
                    auto result = ctx.Grab<NDDisk::TEvWritePersistentBufferResult>(timeout);
                    UNIT_ASSERT_C(result, "Timed out waiting for a PersistentBuffer write reply after "
                        << records << " confirmed writes");
                    UNIT_ASSERT(result->Cookie > base && result->Cookie <= end);
                    const auto offset = result->Cookie - base - 1;
                    UNIT_ASSERT_C(!replies.test(offset), "Duplicate write reply cookie " << result->Cookie);
                    replies.set(offset);
                    if (result->Get()->Record.GetStatus() == TReplyStatus::OVERFILL) {
                        overfill = true;
                    } else {
                        AssertStatus<NDDisk::TEvWritePersistentBufferResult>(result, TReplyStatus::OK);
                        ++records;
                        lastLsn = std::max(lastLsn, result->Cookie);
                    }
                }
                if (overfill) {
                    if (fillingSerially) {
                        break;
                    }
                    // An open batch can reserve sectors that its completion returns.
                    // Finish filling with one write in flight at a time.
                    fillingSerially = true;
                }
                base = end;
                if (base % (1_GB / MinBlockSize) == 0) {
                    Cerr << "PB written bytes=" << records * MinBlockSize
                         << " elapsed=" << TMonotonic::Now() - writeStart << Endl;
                }
            }
            UNIT_ASSERT(records > 0);
            const ui64 bytes = records * MinBlockSize;
            const auto writeTime = TMonotonic::Now() - writeStart;
            UNIT_ASSERT_C(writeTime <= fillTimeout, "Filling PersistentBuffer took " << writeTime
                << " after " << records << " confirmed writes; timeout is " << fillTimeout);
            Cerr << "PB filled: bytes=" << bytes << " records=" << records << " write=" << writeTime << Endl;
            auto verifyInfo = [&] {
                auto info = ctx.SendAndGrab<NDDisk::TEvPersistentBufferInfo>(
                    NActors::NewEvent<NDDisk::TEvGetPersistentBufferInfo>(/*describeFreeSpace=*/false, /*describeTablets=*/true));
                UNIT_ASSERT_VALUES_EQUAL(info->Get()->AllocatedChunks, format.MaxChunks);
                UNIT_ASSERT_C(info->Get()->FreeSectors < format.MinFreeSectorsReserve,
                    "PersistentBuffer still has " << info->Get()->FreeSectors
                    << " free sectors with reserve " << format.MinFreeSectorsReserve
                    << " after writing " << bytes << " bytes");
                UNIT_ASSERT_VALUES_EQUAL(info->Get()->TabletInfos.size(), 1);
                const auto& tablet = info->Get()->TabletInfos.front();
                UNIT_ASSERT_VALUES_EQUAL(tablet.LsnsCount, records);
                UNIT_ASSERT_VALUES_EQUAL(tablet.Size, bytes);
                UNIT_ASSERT_VALUES_EQUAL(tablet.FirstLsn, 1);
                UNIT_ASSERT_VALUES_EQUAL(tablet.LastLsn, lastLsn);
            };
            verifyInfo();
            ctx.StopDDisk(0);
            const auto restoreStart = TMonotonic::Now();
            ctx.StartDDisk(0);
            ctx.DDiskServiceId = ctx.Disks[0].DDiskServiceId;
            Connect(ctx, 1201, 1);
            ctx.DDiskServiceId = MakeBlobStoragePersistentBufferId(ctx.NodeId, PDiskId, SlotId);
            creds = connect();
            ctx.Send(new NDDisk::TEvReadPersistentBuffer(creds, {0, 0, MinBlockSize}, 1, 1, {true}));
            auto read = ctx.Grab<NDDisk::TEvReadPersistentBufferResult>(TDuration::Seconds(40));
            AssertStatus<NDDisk::TEvReadPersistentBufferResult>(read, TReplyStatus::OK);
            const auto restoreTime = TMonotonic::Now() - restoreStart;
            UNIT_ASSERT_C(restoreTime <= TDuration::Seconds(40), "Restoring PersistentBuffer took " << restoreTime << "; limit is 40 seconds");
            UNIT_ASSERT_VALUES_EQUAL(read->Get()->GetPayload(0).ConvertToString(), payload);
            verifyInfo();
            Cerr << "PB benchmark: bytes=" << bytes << " records=" << records
                 << " write=" << writeTime << " restore=" << restoreTime << Endl;
        }

    } // anonymous namespace

    Y_UNIT_TEST_SUITE(TPersistentBufferBenchmark) {
        Y_UNIT_TEST(Zero4KiBFill32GiBAndRestartSectorMap) {
            TestFillAndRestart();
        }
    } // Y_UNIT_TEST_SUITE(TPersistentBufferBenchmark)

} // namespace NKikimr
