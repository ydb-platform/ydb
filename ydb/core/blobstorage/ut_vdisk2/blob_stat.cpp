#include "env.h"

#include <ydb/core/blobstorage/vdisk/common/vdisk_events.h>

using namespace NKikimr;

namespace {

    constexpr ui64 RequestCookie = 42;

    std::unique_ptr<TEvGetLogoBlobRequest> MakeGetBlobRequest(const TLogoBlobID& id, bool needData) {
        auto request = std::make_unique<TEvGetLogoBlobRequest>();
        if (needData) {
            request->Record.set_need_data(true);
        }
        auto* range = request->Record.mutable_range();
        auto* from = range->mutable_from();
        const ui64* raw = id.GetRaw();
        from->set_raw_x1(raw[0]);
        from->set_raw_x2(raw[1]);
        from->set_raw_x3(raw[2]);
        range->mutable_to()->CopyFrom(*from);
        return request;
    }

    void SendRequest(TTestEnv& env, const TActorId& edge) {
        auto request = std::make_unique<TEvGetLogoBlobIndexStatRequest>();
        request->Record.set_stream(true);
        env.GetRuntime()->Send(IEventHandle::Create(
            env.GetVDiskServiceId(), edge, request.release(), 0, RequestCookie), 1);
    }

    std::unique_ptr<TEventHandle<TEvGetLogoBlobIndexStatResponse>> WaitForResponse(
            TTestEnv& env,
            const TActorId& edge)
    {
        return env.GetRuntime()->WaitForEdgeActorEvent<TEvGetLogoBlobIndexStatResponse>(edge);
    }

} // anonymous namespace

Y_UNIT_TEST_SUITE(VDiskBlobStatTests) {

    Y_UNIT_TEST(GetLogoBlobBeforeRecoveryReturnsError) {
        TTestEnv env(nullptr, false, 0, TTestEnv::EStartMode::BeforeRecovery);
        auto* runtime = env.GetRuntime();
        const TActorId edge = runtime->AllocateEdgeActor(1);
        auto request = MakeGetBlobRequest(TLogoBlobID(1, 1, 1, 0, 1, 0), false);
        runtime->Send(new IEventHandle(
            env.GetVDiskServiceId(), edge, request.release(), 0, RequestCookie), 1);
        auto response = runtime->WaitForEdgeActorEvent<TEvGetLogoBlobResponse>(edge);
        UNIT_ASSERT_VALUES_EQUAL(response->Cookie, RequestCookie);
        UNIT_ASSERT_VALUES_EQUAL(response->Get()->Record.error_msg(), "VDisk is not ready");
        UNIT_ASSERT_VALUES_EQUAL(response->Get()->Record.logoblobs_size(), 0);
    }

    Y_UNIT_TEST(GetLogoBlobRejectsPartOutsideGroup) {
        TTestEnv env(nullptr, false, 1);
        auto* runtime = env.GetRuntime();
        const TActorId edge = runtime->AllocateEdgeActor(1);
        // The test group uses ErasureNone and has only part 1.
        auto request = MakeGetBlobRequest(TLogoBlobID(1, 1, 1, 0, 1, 0, 2), false);
        runtime->Send(new IEventHandle(
            env.GetVDiskServiceId(), edge, request.release()), 1);
        auto response = runtime->WaitForEdgeActorEvent<TEvGetLogoBlobResponse>(edge);
        UNIT_ASSERT_VALUES_EQUAL(response->Get()->Record.error_msg(), "Blob part ID exceeds group part count");
        UNIT_ASSERT_VALUES_EQUAL(response->Get()->Record.logoblobs_size(), 0);
    }

    Y_UNIT_TEST(GetLogoBlobExactMetadataOmitsData) {
        TTestEnv env(nullptr, false, 1);
        const TString data = "x";
        const TLogoBlobID part(1, 1, 1, 0, data.size(), 0, 1);
        UNIT_ASSERT_VALUES_EQUAL(env.Put(part, data).GetStatus(), NKikimrProto::OK);

        auto getBlob = [&](const TLogoBlobID& id, bool needData) {
            const TActorId edge = env.GetRuntime()->AllocateEdgeActor(1);
            auto request = MakeGetBlobRequest(id, needData);
            env.GetRuntime()->Send(new IEventHandle(
                env.GetVDiskServiceId(), edge, request.release()), 1);
            auto response = env.GetRuntime()->WaitForEdgeActorEvent<TEvGetLogoBlobResponse>(edge);
            const auto& record = response->Get()->Record;
            UNIT_ASSERT_VALUES_EQUAL_C(record.logoblobs_size(), 1, record.error_msg());
            const auto& blob = record.logoblobs(0);
            UNIT_ASSERT_VALUES_EQUAL(blob.status(), NKikimrProto::EReplyStatus_Name(NKikimrProto::OK));
            return blob;
        };

        const auto metadata = getBlob(part.FullID(), false);
        UNIT_ASSERT_VALUES_EQUAL(metadata.id(), part.FullID().ToString());
        UNIT_ASSERT(!metadata.has_data_base64());
        UNIT_ASSERT_VALUES_EQUAL(getBlob(part.FullID(), true).data_base64(), "eA==");
        UNIT_ASSERT_VALUES_EQUAL(getBlob(part, false).data_base64(), "eA==");
    }

    Y_UNIT_TEST(OnlyOneStreamingScanIsAdmitted) {
        // A one-byte response limit makes the first completed tablet flush a
        // nonterminal batch, leaving the scan alive while it waits for an ACK.
        TTestEnv env(nullptr, false, 1);
        const TString data(1, 'x');
        for (ui64 tabletId : {1, 2, 3}) {
            const TLogoBlobID id(tabletId, 1, 1, 0, data.size(), 0, 1);
            UNIT_ASSERT_VALUES_EQUAL(env.Put(id, data).GetStatus(), NKikimrProto::OK);
        }

        const TActorId firstEdge = env.GetRuntime()->AllocateEdgeActor(1);
        SendRequest(env, firstEdge);
        auto first = WaitForResponse(env, firstEdge);
        UNIT_ASSERT_VALUES_EQUAL(
            first->Get()->Record.status(),
            NKikimrProto::EReplyStatus_Name(NKikimrProto::OK));
        UNIT_ASSERT(first->Get()->Record.has_more());
        UNIT_ASSERT_VALUES_EQUAL(first->Get()->Record.sequence_id(), 1);

        const TActorId secondEdge = env.GetRuntime()->AllocateEdgeActor(1);
        SendRequest(env, secondEdge);
        auto second = WaitForResponse(env, secondEdge);
        UNIT_ASSERT_VALUES_EQUAL(
            second->Get()->Record.status(),
            NKikimrProto::EReplyStatus_Name(NKikimrProto::TRYLATER));
        UNIT_ASSERT(!second->Get()->Record.has_more());

        env.GetRuntime()->Send(IEventHandle::Create(
            first->Sender,
            firstEdge,
            new TEvGetLogoBlobIndexStatResponseAck(1, true),
            0,
            RequestCookie), 1);

        // Cancellation releases the admission slot. TEvGone races with a new
        // request, so retry TRYLATER responses just as a real client would.
        const TActorId retryEdge = env.GetRuntime()->AllocateEdgeActor(1);
        bool admitted = false;
        for (ui32 attempt = 0; attempt < 100 && !admitted; ++attempt) {
            SendRequest(env, retryEdge);
            auto retry = WaitForResponse(env, retryEdge);
            const auto& status = retry->Get()->Record.status();
            if (status == NKikimrProto::EReplyStatus_Name(NKikimrProto::OK)) {
                admitted = true;
                UNIT_ASSERT(retry->Get()->Record.has_more());
                env.GetRuntime()->Send(IEventHandle::Create(
                    retry->Sender,
                    retryEdge,
                    new TEvGetLogoBlobIndexStatResponseAck(1, true),
                    0,
                    RequestCookie), 1);
            } else {
                UNIT_ASSERT_VALUES_EQUAL(
                    status,
                    NKikimrProto::EReplyStatus_Name(NKikimrProto::TRYLATER));
            }
        }
        UNIT_ASSERT_C(admitted, "the scan admission slot was not released after cancellation");
    }

}
