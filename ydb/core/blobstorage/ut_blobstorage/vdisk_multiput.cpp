#include <ydb/core/blobstorage/ut_blobstorage/lib/env.h>
#include <ydb/core/blobstorage/ut_blobstorage/lib/common.h>
#include <ydb/core/blobstorage/pdisk/blobstorage_pdisk.h>

Y_UNIT_TEST_SUITE(VDiskMultiPut) {
    Y_UNIT_TEST(ReplyAfterLastLogRecord) {
        TEnvironmentSetup env(true, GetErasureTypeByString("none"));
        const auto test = InitTest(env);
        const auto& info = test.Info;
        const TActorId edge = test.Edge;
        constexpr ui32 size = 256;
        const TString data(size, 'x');
        const ui64 cookie = 123;
        ui64 itemCookie = 456;
        const TLogoBlobID ids[] = {TLogoBlobID(1000, 1, 1, 0, size, 0, 1), TLogoBlobID(1000, 1, 2, 0, size, 0, 1)};
        auto request = std::make_unique<TEvBlobStorage::TEvVMultiPut>(info->GetVDiskId(0), TInstant::Max(),
            NKikimrBlobStorage::TabletLog, false, &cookie);
        for (size_t i = 0; i < 2; ++i) {
            request->AddVPut(ids[i], TRcBuf(data), i == 0 ? &itemCookie : nullptr, false, false, false, nullptr, {}, false);
        }

        // Deliver the first log acknowledgement but hold the last one and anything behind it in the same FIFO.
        TActorId skeleton;
        ui64 firstLsn = 0, lastLsn = 0;
        bool firstAck = false;
        size_t replies = 0;
        TVector<std::unique_ptr<IEventHandle>> held;
        env.Runtime->FilterFunction = [&](ui32, std::unique_ptr<IEventHandle>& ev) {
            if (ev->GetTypeRewrite() == TEvBlobStorage::EvMultiLog) {
                const auto& logs = ev->Get<NPDisk::TEvMultiLog>()->Logs;
                if (logs.size() == 2 && !skeleton) {
                    skeleton = ev->Sender;
                    firstLsn = logs.front().Event->Lsn;
                    lastLsn = logs.back().Event->Lsn;
                }
            } else if (ev->GetTypeRewrite() == TEvBlobStorage::EvLogResult && skeleton && ev->Recipient == skeleton) {
                if (!held.empty()) {
                    held.push_back(std::move(ev));
                    return false;
                }
                auto& log = *ev->Get<NPDisk::TEvLogResult>();
                for (auto it = log.Results.begin(); it != log.Results.end(); ++it) {
                    if (it->Lsn == firstLsn) {
                        firstAck = true;
                    }
                    if (it->Lsn == lastLsn) {
                        if (it == log.Results.begin()) {
                            held.push_back(std::move(ev));
                            return false;
                        }
                        auto tail = std::make_unique<NPDisk::TEvLogResult>(log.Status, log.StatusFlags,
                            log.ErrorReason, log.LogChunkCount);
                        tail->Headroom = log.Headroom;
                        std::move(it, log.Results.end(), std::back_inserter(tail->Results));
                        log.Results.erase(it, log.Results.end());
                        held.emplace_back(new IEventHandle(ev->Recipient, ev->Sender, tail.release(), ev->Flags, ev->Cookie));
                        break;
                    }
                }
            } else if (ev->GetTypeRewrite() == TEvBlobStorage::EvVMultiPutResult && ev->Recipient == edge) {
                ++replies;
            }
            return true;
        };

        env.Runtime->Send(new IEventHandle(info->GetActorId(0), edge, request.release(), 0, 789), 1);
        const auto deadline = env.Runtime->GetClock() + TDuration::Seconds(1);
        env.Runtime->Sim([&] { return held.empty() && env.Runtime->GetClock() < deadline; });
        UNIT_ASSERT(firstAck && !held.empty());
        env.Sim(TDuration::MilliSeconds(10));
        UNIT_ASSERT_VALUES_EQUAL(replies, 0);
        env.Runtime->FilterFunction = [&](ui32, std::unique_ptr<IEventHandle>& ev) {
            replies += ev->GetTypeRewrite() == TEvBlobStorage::EvVMultiPutResult && ev->Recipient == edge;
            return true;
        };
        for (auto& ev : held) {
            env.Runtime->Send(ev.release(), skeleton.NodeId());
        }
        auto result = env.WaitForEdgeActorEvent<TEvBlobStorage::TEvVMultiPutResult>(edge, false, deadline);
        UNIT_ASSERT(result);
        UNIT_ASSERT_VALUES_EQUAL(result->Cookie, 789);
        const auto& record = result->Get()->Record;
        UNIT_ASSERT_VALUES_EQUAL(record.GetStatus(), NKikimrProto::OK);
        UNIT_ASSERT_VALUES_EQUAL(record.GetCookie(), cookie);
        UNIT_ASSERT_VALUES_EQUAL(record.ItemsSize(), 2);
        for (size_t i = 0; i < 2; ++i) {
            UNIT_ASSERT_VALUES_EQUAL(record.GetItems(i).GetStatus(), NKikimrProto::OK);
            UNIT_ASSERT_VALUES_EQUAL(LogoBlobIDFromLogoBlobID(record.GetItems(i).GetBlobID()), ids[i]);
        }
        UNIT_ASSERT_VALUES_EQUAL(record.GetItems(0).GetCookie(), itemCookie);
        UNIT_ASSERT(!record.GetItems(1).HasCookie());
        env.Sim(TDuration::MilliSeconds(10));
        UNIT_ASSERT_VALUES_EQUAL(replies, 1);
        env.Runtime->FilterFunction = {};
    }

    Y_UNIT_TEST(ReplyIncludesFailedAndLoggedItems) {
        TEnvironmentSetup env(true, GetErasureTypeByString("none"));
        const auto test = InitTest(env);
        const TString data(256, 'x');
        const TLogoBlobID invalid(1000, 1, 1, 0, data.size() + 1, 0, 1);
        const TLogoBlobID valid(1000, 1, 2, 0, data.size(), 0, 1);
        auto request = std::make_unique<TEvBlobStorage::TEvVMultiPut>(test.Info->GetVDiskId(0), TInstant::Max(),
            NKikimrBlobStorage::TabletLog, false);
        for (const auto& id : {invalid, valid}) {
            request->AddVPut(id, TRcBuf(data), nullptr, false, false, false, nullptr, {}, false);
        }
        env.Runtime->Send(new IEventHandle(test.Info->GetActorId(0), test.Edge, request.release()), 1);
        auto result = env.WaitForEdgeActorEvent<TEvBlobStorage::TEvVMultiPutResult>(test.Edge, false,
            env.Runtime->GetClock() + TDuration::Seconds(1));
        UNIT_ASSERT(result);
        const auto& record = result->Get()->Record;
        UNIT_ASSERT_VALUES_EQUAL(record.GetStatus(), NKikimrProto::OK);
        UNIT_ASSERT_VALUES_EQUAL(record.ItemsSize(), 2);
        UNIT_ASSERT_VALUES_EQUAL(record.GetItems(0).GetStatus(), NKikimrProto::ERROR);
        UNIT_ASSERT_VALUES_EQUAL(LogoBlobIDFromLogoBlobID(record.GetItems(0).GetBlobID()), invalid);
        UNIT_ASSERT_VALUES_EQUAL(record.GetItems(1).GetStatus(), NKikimrProto::OK);
        UNIT_ASSERT_VALUES_EQUAL(LogoBlobIDFromLogoBlobID(record.GetItems(1).GetBlobID()), valid);
    }
}
