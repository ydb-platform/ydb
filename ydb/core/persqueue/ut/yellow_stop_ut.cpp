#include <ydb/core/persqueue/ut/common/pq_ut_common.h>
#include <ydb/core/testlib/actors/yellow_stop.h>

#include <library/cpp/testing/unittest/registar.h>

namespace NKikimr::NPQ {

namespace {

void CheckWrite(size_t messageSize) {
    TTestContext tc;
    TFinalizer finalizer(tc);
    tc.Prepare();
    tc.Runtime->SetScheduledLimit(100'000);
    // A write takes a few hundred events. Do not wait for millions of them if
    // the answer never comes.
    tc.Runtime->SetDispatchedEventsLimit(100'000);

    PQTabletPrepare({.deleteTime = 86400, .partitions = 1}, {{"user", true}}, tc);

    ui64 seqNo = 0;
    CheckUserWritesStopOnYellowStop(*tc.Runtime, tc.TabletId, {
        .Write = [&](const TString& marker) {
            const TString cookie = CmdSetOwner(0, tc).first;
            WriteData(0, "source", {{++seqNo, marker + TString(messageSize, 'v')}}, tc, cookie, /* msgSeqNo */ 0, /* offset */ -1);

            TAutoPtr<IEventHandle> handle;
            const TEvPersQueue::TEvResponse* response = tc.Runtime->GrabEdgeEventIf<TEvPersQueue::TEvResponse>(handle,
                [](const TEvPersQueue::TEvResponse& ev) {
                    return ev.Record.GetPartitionResponse().CmdWriteResultSize() > 0
                        || ev.Record.GetErrorCode() != NPersQueue::NErrorCode::OK;
                });
            UNIT_ASSERT(response);
            const NPersQueue::NErrorCode::EErrorCode error = response->Record.GetErrorCode();
            if (error != NPersQueue::NErrorCode::OK) {
                UNIT_ASSERT_VALUES_EQUAL_C(NPersQueue::NErrorCode::EErrorCode_Name(error), "WRITE_ERROR_DISK_IS_FULL",
                    response->Record.ShortDebugString());
                return false;
            }
            return true;
        },
        .Read = [&](const TString& marker) {
            const NKikimrClient::TCmdReadResult result = CmdReadAndGetResult(
                TPQCmdReadSettings("", 0, 0, 1000, 16_MB, 0), tc);
            for (const NKikimrClient::TCmdReadResult::TResult& message : result.GetResult()) {
                if (message.GetData().StartsWith(marker)) {
                    return true;
                }
            }
            return false;
        },
    });
}

} // namespace

Y_UNIT_TEST_SUITE(TPersQueueYellowStopTest) {

// Small messages are stored inside of the tablet database, the large ones are
// stored as separate blobs. The partition learns about the lack of space in
// different ways in these two cases.
Y_UNIT_TEST(WriteSmallMessage) {
    CheckWrite(100);
}

Y_UNIT_TEST(WriteLargeMessage) {
    CheckWrite(100_KB);
}

} // Y_UNIT_TEST_SUITE(TPersQueueYellowStopTest)

} // namespace NKikimr::NPQ
