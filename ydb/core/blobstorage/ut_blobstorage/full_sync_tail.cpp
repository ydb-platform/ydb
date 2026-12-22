#include <ydb/core/blobstorage/ut_blobstorage/lib/env.h>
#include <ydb/core/blobstorage/vdisk/syncer/syncer_tail_spool.h>
#include <ydb/core/util/lz4_data_generator.h>

namespace NKikimr::NSyncer {
namespace {

    struct TSpoolTest {
        TEnvironmentSetup Env{{.NodeCount = 1}};
        const TActorId Edge = Env.Runtime->AllocateEdgeActor(1);
        const TPDiskMockState::TPtr Disk = MakeIntrusive<TPDiskMockState>(1u, 42u, 101ull, 1_GB, ui32(2_MB));
        const TActorId DiskId = Env.Runtime->Register(CreatePDiskMockActor(Disk), 1);
        const TActorId Spool;

        TSpoolTest()
            : Spool(Env.Runtime->Register(CreateSyncerTailSpool(InitOwner(1), Edge), 1))
        {}

        TPDiskCtxPtr InitOwner(ui64 round) {
            Env.Runtime->Send(IEventHandle::Create(DiskId, Edge, NActors::NewEvent<NPDisk::TEvYardInit>(round,
                    TVDiskID(1, 1, 0, 0, 0), 101)), 1);
            const auto reply = Receive<NPDisk::TEvYardInitResult>();
            UNIT_ASSERT_VALUES_EQUAL(reply->Get()->Status, NKikimrProto::OK);
            UNIT_ASSERT(reply->Get()->OwnedChunks.empty());
            return std::make_shared<TPDiskCtx>(reply->Get()->PDiskParams, DiskId, "test");
        }

        template<class T>
        typename T::TPtr Receive() {
            auto ev = Env.WaitForEdgeActorEvent<T>(Edge, false, Env.Runtime->GetClock() + TDuration::Seconds(10));
            UNIT_ASSERT_C(ev, "Timed out waiting for " << T::EventType);
            return ev;
        }

        void Send(IEventBase* msg) {
            Env.Runtime->Send(IEventHandle::Create(Spool, Edge, msg), 1);
        }

        void Append(ui64 lsn, const TString& data) {
            Send(NActors::NewEvent<TEvTailAppend>(TSyncState{7, lsn}, data));
            UNIT_ASSERT(Receive<TEvTailAppended>()->Get()->End == TSyncState(7, lsn));
        }

        void Read(ui64 lsn, const TString& expected) {
            Send(NActors::NewEvent<TEvTailRead>());
            const auto ev = Receive<TEvTailFragment>();
            UNIT_ASSERT(ev->Get()->End == TSyncState(7, lsn));
            UNIT_ASSERT_C(ev->Get()->Data == expected, "Wrong data at LSN " << lsn);
        }
    };

} // namespace

Y_UNIT_TEST_SUITE(FullSyncTailSpool) {

    Y_UNIT_TEST(SpillAndReplayInOrderAcrossChunks) {
        TSpoolTest t;
        const TString first = GenDataForLZ4(5_MB, 10);
        const TString second(850_KB, 'b');
        const TString third = GenDataForLZ4(5_MB, 25);
        t.Append(10, first);
        t.Append(12, {});
        t.Append(20, second);
        UNIT_ASSERT(t.Disk->GetChunks().size() >= 2);
        t.Read(10, first);
        t.Append(25, third);
        t.Read(12, {});
        t.Read(20, second);
        t.Read(25, third);
        UNIT_ASSERT(t.Disk->GetChunks().empty());
    }

    Y_UNIT_TEST(OutOfSpaceReleasesWrittenChunks) {
        TSpoolTest t;
        t.Append(10, TString(3_MB, 'a'));
        UNIT_ASSERT(!t.Disk->GetChunks().empty());
        t.Disk->SetAllocationReserves(1000, 0);
        t.Send(NActors::NewEvent<TEvTailAppend>(TSyncState{7, 11}, TString(3_MB, 'b')));
        UNIT_ASSERT_VALUES_EQUAL(t.Receive<TEvTailSpoolError>()->Get()->Status, NKikimrProto::OUT_OF_SPACE);
        t.Env.Sim(TDuration::MilliSeconds(10));
        UNIT_ASSERT(t.Disk->GetChunks().empty());
        UNIT_ASSERT(!t.Env.Runtime->GetActor(t.Spool));
    }

    Y_UNIT_TEST(SpillToStoppedPDiskReportsFailure) {
        TSpoolTest t;
        t.Env.Runtime->Send(IEventHandle::Create(t.DiskId, t.Edge, new TEvents::TEvPoison, 0, 1), 1);
        t.Receive<TEvents::TEvPoisonTaken>();
        t.Send(NActors::NewEvent<TEvTailAppend>(TSyncState{7, 10}, TString(3_MB, 'a')));
        UNIT_ASSERT_VALUES_EQUAL(t.Receive<TEvTailSpoolError>()->Get()->Status, NKikimrProto::ERROR);
        UNIT_ASSERT(!t.Env.Runtime->GetActor(t.Spool));
    }

    Y_UNIT_TEST(CancelWhileWriteReplyInFlight) {
        TSpoolTest t;
        std::unique_ptr<IEventHandle> reply;
        t.Env.Runtime->FilterFunction = [&](ui32, std::unique_ptr<IEventHandle>& ev) {
            if (ev->GetRecipientRewrite() == t.Spool && ev->GetTypeRewrite() == NPDisk::TEvChunkWriteResult::EventType) {
                reply = std::move(ev);
                return false;
            }
            return true;
        };
        t.Send(NActors::NewEvent<TEvTailAppend>(TSyncState{7, 10}, TString(3_MB, 'a')));
        t.Env.Sim(TDuration::MilliSeconds(10));
        UNIT_ASSERT(reply);
        UNIT_ASSERT(!t.Disk->GetChunks().empty());
        t.Env.Runtime->FilterFunction = {};
        t.Send(new TEvents::TEvPoisonPill);
        t.Env.Sim(TDuration::MilliSeconds(10));
        UNIT_ASSERT(t.Env.Runtime->GetActor(t.Spool));
        t.Env.Runtime->Send(std::move(reply), 1);
        t.Env.Sim(TDuration::MilliSeconds(10));
        UNIT_ASSERT(!t.Env.Runtime->GetActor(t.Spool));
        UNIT_ASSERT(t.Disk->GetChunks().empty());
    }

    Y_UNIT_TEST(OwnerRestartReclaimsScratchWithoutCommit) {
        TSpoolTest t;
        t.Append(10, TString(3_MB, 'a'));
        UNIT_ASSERT(!t.Disk->GetChunks().empty());
        // A crash cannot run the job's cancellation path.
        t.Env.Runtime->DestroyActor(t.Spool);
        t.InitOwner(2);
        UNIT_ASSERT(t.Disk->GetChunks().empty());
    }
}

} // namespace NKikimr::NSyncer
