#include "guid_proxyobtain.h"

#include <ydb/core/blobstorage/groupinfo/blobstorage_groupinfo.h>
#include <ydb/core/blobstorage/vdisk/common/vdisk_context.h>
#include <ydb/core/blobstorage/vdisk/common/vdisk_events.h>
#include <ydb/core/testlib/actors/test_runtime.h>
#include <ydb/core/testlib/basics/appdata.h>

#include <library/cpp/testing/unittest/registar.h>

using namespace NKikimr;
using namespace NActors;

namespace {

    // A fake neighbour VDisk: answers every TEvVSyncGuid read request with the next
    // scripted reply, so the test can feed the guid proxy malformed responses.
    class TFakeGuidResponder : public TActorBootstrapped<TFakeGuidResponder> {
    public:
        struct TReply {
            TVDiskID VDiskId;
            ui64 Guid;
            NKikimrBlobStorage::TSyncGuidInfo::EState State;
        };

        TFakeGuidResponder(TVector<TReply> replies)
            : Replies(std::move(replies))
        {}

        void Bootstrap() {
            Become(&TThis::StateFunc);
        }

        STRICT_STFUNC(StateFunc,
            HFunc(TEvBlobStorage::TEvVSyncGuid, Handle);
        )

        void Handle(TEvBlobStorage::TEvVSyncGuid::TPtr &ev, const TActorContext &ctx) {
            Y_ABORT_UNLESS(!Replies.empty(), "unexpected extra TEvVSyncGuid request");
            const TReply reply = Replies.front();
            Replies.erase(Replies.begin());
            auto result = std::make_unique<TEvBlobStorage::TEvVSyncGuidResult>(NKikimrProto::OK,
                reply.VDiskId, TInstant::Now(), reply.Guid, reply.State, nullptr, nullptr,
                ev->GetChannel());
            ctx.Send(ev->Sender, result.release());
        }

    private:
        TVector<TReply> Replies;
    };

    struct TGuidProxyTestEnv {
        TTestActorRuntime Runtime;
        TIntrusivePtr<TVDiskContext> VCtx;
        TVDiskID Self;
        TVDiskID Target;
        TVDiskID Other;
        TActorId Client;

        TGuidProxyTestEnv() {
            Runtime.Initialize(TAppPrepare().Unwrap());
            Runtime.SetLogPriority(NKikimrServices::BS_SYNCER, NActors::NLog::PRI_DEBUG);

            // mirror-3dc group of three disks: self, target and one more neighbour
            auto top = std::make_shared<TBlobStorageGroupInfo::TTopology>(
                TBlobStorageGroupType::ErasureMirror3dc, 3, 1, 1, true);
            Self = TVDiskID(TGroupId::FromValue(0), 1, 0, 0, 0);
            Target = TVDiskID(TGroupId::FromValue(0), 1, 1, 0, 0);
            Other = TVDiskID(TGroupId::FromValue(0), 1, 2, 0, 0);

            auto counters = MakeIntrusive<::NMonitoring::TDynamicCounters>();
            VCtx = MakeIntrusive<TVDiskContext>(TActorId(), top, counters, Self, nullptr,
                NPDisk::DEVICE_TYPE_UNKNOWN);

            Client = Runtime.AllocateEdgeActor();
        }

        void StartProxy(TVector<TFakeGuidResponder::TReply> replies) {
            auto responderId = Runtime.Register(new TFakeGuidResponder(std::move(replies)));
            auto *proxy = CreateProxyForObtainingVDiskGuid(VCtx, Self, Target, responderId, Client);
            Runtime.Register(proxy);
        }

        TEvVDiskGuidObtained::TPtr WaitForGuid() {
            return Runtime.GrabEdgeEventRethrow<TEvVDiskGuidObtained>(Client, TDuration::Seconds(10));
        }
    };

} // anonymous namespace

Y_UNIT_TEST_SUITE(TSyncerGuidProxyTests) {

    // A neighbour replies OK with Final state and zero eternal guid. Such a reply is
    // invalid: the proxy must retry the request instead of delivering it (delivering it
    // aborts the process in the TEvVDiskGuidObtained constructor).
    Y_UNIT_TEST(FinalZeroGuidReplyIsRetried) {
        TGuidProxyTestEnv env;
        env.StartProxy({
            {env.Target, 0, NKikimrBlobStorage::TSyncGuidInfo::Final},
            {env.Target, 42, NKikimrBlobStorage::TSyncGuidInfo::Final},
        });

        auto ev = env.WaitForGuid();
        UNIT_ASSERT_VALUES_EQUAL(ev->Get()->Guid.Guid, ui64(42));
        UNIT_ASSERT_VALUES_EQUAL(ev->Get()->State, NKikimrBlobStorage::TSyncGuidInfo::Final);
        UNIT_ASSERT(ev->Get()->VDiskId == env.Target);
    }

    // A reply claims to come from a different disk of the same group and generation.
    // The proxy must not attribute that guid to the target disk: it retries until the
    // target disk itself answers.
    Y_UNIT_TEST(ReplyFromWrongDiskIsRetried) {
        TGuidProxyTestEnv env;
        env.StartProxy({
            {env.Other, 7, NKikimrBlobStorage::TSyncGuidInfo::Final},
            {env.Target, 7, NKikimrBlobStorage::TSyncGuidInfo::Final},
        });

        auto ev = env.WaitForGuid();
        UNIT_ASSERT(ev->Get()->VDiskId == env.Target);
        UNIT_ASSERT_VALUES_EQUAL(ev->Get()->Guid.Guid, ui64(7));
    }

    // Initial state with zero guid is legitimate (a disk that has never completed the
    // sync guid phase); such a reply must still be delivered as is.
    Y_UNIT_TEST(InitialZeroGuidReplyIsAccepted) {
        TGuidProxyTestEnv env;
        env.StartProxy({
            {env.Target, 0, NKikimrBlobStorage::TSyncGuidInfo::Initial},
        });

        auto ev = env.WaitForGuid();
        UNIT_ASSERT_VALUES_EQUAL(ev->Get()->Guid.Guid, ui64(0));
        UNIT_ASSERT_VALUES_EQUAL(ev->Get()->State, NKikimrBlobStorage::TSyncGuidInfo::Initial);
        UNIT_ASSERT(ev->Get()->VDiskId == env.Target);
    }

} // Y_UNIT_TEST_SUITE
