#include "pqrb_ut_common.h"

#include <ydb/core/persqueue/pqrb/read_balancer__ymq_quotas.h>

namespace NKikimr::NPQ {

namespace {

constexpr auto Send = NKikimrPQ::YMQ_QUOTA_RESOURCE_SEND_MESSAGE;
constexpr auto Receive = NKikimrPQ::YMQ_QUOTA_RESOURCE_RECEIVE_MESSAGE;

TActorId Node(ui32 id) {
    return TActorId(id, "quoter");
}

ui64 GetAmount(const std::vector<TYmqQuotas::TResponse>& responses, const TActorId& recipient) {
    ui64 result = 0;
    for (const auto& response : responses) {
        if (response.Recipient == recipient) {
            result += response.Amount;
        }
    }
    return result;
}

} // namespace

Y_UNIT_TEST_SUITE(TYmqQuotasTest) {

Y_UNIT_TEST(LimitsRate) {
    TYmqQuotas quotas;
    TInstant now = TInstant::Seconds(1000);
    const TInstant start = now;

    ui64 cookie = 0;
    ui64 total = 0;
    std::optional<TInstant> next = now;
    while (now < start + TDuration::Seconds(10)) {
        auto responses = quotas.Request({.Sender = Node(1), .Cookie = ++cookie, .Resource = Send, .Rate = 10, .Amount = 5}, now);
        while (responses.empty()) {
            next = quotas.GetNextProcessTime();
            UNIT_ASSERT(next);
            UNIT_ASSERT(*next > now);
            now = *next;
            responses = quotas.Process(now);
        }
        UNIT_ASSERT_VALUES_EQUAL(responses.size(), 1);
        UNIT_ASSERT_VALUES_EQUAL(responses[0].Cookie, cookie);
        total += responses[0].Amount;
    }
    // the burst of the first second and 10 seconds of the rate
    UNIT_ASSERT_GE(total, 108);
    UNIT_ASSERT_LE(total, 111);
}

Y_UNIT_TEST(ResourcesAreIndependent) {
    TYmqQuotas quotas;
    const TInstant now = TInstant::Seconds(1000);
    UNIT_ASSERT_VALUES_EQUAL(GetAmount(quotas.Request({.Sender = Node(1), .Resource = Send, .Rate = 10, .Amount = 100}, now), Node(1)), 10);
    UNIT_ASSERT(quotas.Request({.Sender = Node(1), .Resource = Send, .Rate = 10, .Amount = 1}, now).empty());
    UNIT_ASSERT_VALUES_EQUAL(GetAmount(quotas.Request({.Sender = Node(1), .Resource = Receive, .Rate = 20, .Amount = 100}, now), Node(1)), 20);
}

Y_UNIT_TEST(SharesQuotaBetweenNodes) {
    TYmqQuotas quotas;
    TInstant now = TInstant::Seconds(1000);
    UNIT_ASSERT_VALUES_EQUAL(GetAmount(quotas.Request({.Sender = Node(1), .Resource = Send, .Rate = 100, .Amount = 100}, now), Node(1)), 100);
    for (ui32 node : {1, 2, 3, 4}) {
        UNIT_ASSERT(quotas.Request({.Sender = Node(node), .Resource = Send, .Rate = 100, .Amount = node == 4 ? 1ul : 1000ul}, now).empty());
    }

    now += TDuration::MilliSeconds(90);
    const auto responses = quotas.Process(now);
    UNIT_ASSERT_VALUES_EQUAL(responses.size(), 4);
    UNIT_ASSERT_VALUES_EQUAL(GetAmount(responses, Node(1)), 2);
    UNIT_ASSERT_VALUES_EQUAL(GetAmount(responses, Node(2)), 2);
    UNIT_ASSERT_VALUES_EQUAL(GetAmount(responses, Node(3)), 2);
    UNIT_ASSERT_VALUES_EQUAL(GetAmount(responses, Node(4)), 1);
    UNIT_ASSERT(!quotas.GetNextProcessTime());
}

Y_UNIT_TEST(NodeKeepsItsPlace) {
    TYmqQuotas quotas;
    TInstant now = TInstant::Seconds(1000);
    UNIT_ASSERT_VALUES_EQUAL(GetAmount(quotas.Request({.Sender = Node(1), .Resource = Send, .Rate = 1, .Amount = 1}, now), Node(1)), 1);

    // 11 nodes repeat their requests all the time, one token appears in a second.
    std::vector<ui32> order;
    ui64 cookie = 0;
    for (ui32 node = 1; node <= 11; ++node) {
        UNIT_ASSERT(quotas.Request({.Sender = Node(node), .Cookie = ++cookie, .Resource = Send, .Rate = 1, .Amount = 1}, now).empty());
    }
    while (order.size() < 11) {
        const auto next = quotas.GetNextProcessTime();
        UNIT_ASSERT(next);
        now = *next;
        for (const auto& response : quotas.Process(now)) {
            if (response.Amount) {
                UNIT_ASSERT_VALUES_EQUAL(response.Amount, 1);
                order.push_back(response.Recipient.NodeId());
            } else {
                quotas.Request({.Sender = response.Recipient, .Cookie = ++cookie, .Resource = Send, .Rate = 1, .Amount = 1}, now);
            }
        }
    }
    for (ui32 i = 0; i < order.size(); ++i) {
        UNIT_ASSERT_VALUES_EQUAL(order[i], i + 1);
    }
}

Y_UNIT_TEST(GoneNodeDoesNotTakeQuota) {
    TYmqQuotas quotas;
    TInstant now = TInstant::Seconds(1000);
    UNIT_ASSERT_VALUES_EQUAL(GetAmount(quotas.Request({.Sender = Node(1), .Resource = Send, .Rate = 1, .Amount = 1}, now), Node(1)), 1);
    UNIT_ASSERT(quotas.Request({.Sender = Node(2), .Resource = Send, .Rate = 1, .Amount = 1}, now).empty());

    now += TYmqQuotas::HoldPeriod;
    const auto responses = quotas.Process(now);
    UNIT_ASSERT_VALUES_EQUAL(responses.size(), 1);
    UNIT_ASSERT_VALUES_EQUAL(responses[0].Amount, 0);
    UNIT_ASSERT(!quotas.GetNextProcessTime());

    // the second node does not repeat the request
    now += TDuration::Seconds(1);
    UNIT_ASSERT_VALUES_EQUAL(GetAmount(quotas.Request({.Sender = Node(1), .Resource = Send, .Rate = 1, .Amount = 1}, now), Node(1)), 1);
}

Y_UNIT_TEST(RateChange) {
    TYmqQuotas quotas;
    TInstant now = TInstant::Seconds(1000);
    UNIT_ASSERT_VALUES_EQUAL(GetAmount(quotas.Request({.Sender = Node(1), .Resource = Send, .Rate = 100, .Amount = 1}, now), Node(1)), 1);
    UNIT_ASSERT_VALUES_EQUAL(GetAmount(quotas.Request({.Sender = Node(1), .Resource = Send, .Rate = 10, .Amount = 100}, now), Node(1)), 10);
    now += TDuration::Seconds(1);
    UNIT_ASSERT_VALUES_EQUAL(GetAmount(quotas.Request({.Sender = Node(1), .Resource = Send, .Rate = 1000, .Amount = 5}, now), Node(1)), 5);
    now += TDuration::Seconds(1);
    UNIT_ASSERT_VALUES_EQUAL(GetAmount(quotas.Request({.Sender = Node(1), .Resource = Send, .Rate = 1000, .Amount = 5000}, now), Node(1)), 1000);
}

Y_UNIT_TEST(ZeroRateAndUnknownResource) {
    TYmqQuotas quotas;
    TInstant now = TInstant::Seconds(1000);
    UNIT_ASSERT(quotas.Request({.Sender = Node(1), .Resource = Send, .Rate = 0, .Amount = 1}, now).empty());
    UNIT_ASSERT_VALUES_EQUAL(*quotas.GetNextProcessTime(), now + TYmqQuotas::HoldPeriod);
    now += TYmqQuotas::HoldPeriod;
    const auto responses = quotas.Process(now);
    UNIT_ASSERT_VALUES_EQUAL(responses.size(), 1);
    UNIT_ASSERT_VALUES_EQUAL(responses[0].Amount, 0);

    UNIT_ASSERT(quotas.Request({.Sender = Node(1), .Rate = 10, .Amount = 1}, now).empty());
    UNIT_ASSERT(!quotas.GetNextProcessTime());
}

Y_UNIT_TEST(BalancerDoesNotAnswerForResourceOfNewerVersion) {
    TTestContext tc;
    tc.Prepare();
    tc.Runtime->SetScheduledLimit(10000);

    auto request = MakeHolder<TEvPQ::TEvYmqQuotaRequest>();
    // Resource = 99, Rate = 10, Amount = 1
    UNIT_ASSERT(request->Record.ParseFromString(TString("\x08\x63\x10\x0a\x18\x01", 6)));
    UNIT_ASSERT_EQUAL(request->Record.GetResource(), NKikimrPQ::YMQ_QUOTA_RESOURCE_UNSPECIFIED);
    UNIT_ASSERT_VALUES_EQUAL(request->Record.GetRate(), 10);
    tc.Runtime->SendToPipe(tc.BalancerTabletId, tc.Edge, request.Release(), 0, GetPipeConfigWithRetries());
    UNIT_ASSERT(!tc.Runtime->GrabEdgeEvent<TEvPQ::TEvYmqQuotaResponse>(TDuration::Seconds(1)));

    // the known resources still work
    tc.Runtime->SendToPipe(tc.BalancerTabletId, tc.Edge, new TEvPQ::TEvYmqQuotaRequest(Send, 10, 1), 0, GetPipeConfigWithRetries());
    const auto response = tc.Runtime->GrabEdgeEvent<TEvPQ::TEvYmqQuotaResponse>(TDuration::Seconds(10));
    UNIT_ASSERT(response);
    UNIT_ASSERT_VALUES_EQUAL(response->Record.GetAmount(), 1);
}

Y_UNIT_TEST(BalancerAnswers) {
    TTestContext tc;
    tc.Prepare();
    tc.Runtime->SetScheduledLimit(10000);

    // the balancer has no config yet, but quotas do not depend on it
    ui64 cookie = 0;
    const auto request = [&](ui64 amount) {
        tc.Runtime->SendToPipe(tc.BalancerTabletId, tc.Edge, new TEvPQ::TEvYmqQuotaRequest(Send, 10, amount), 0, GetPipeConfigWithRetries(), TActorId(), ++cookie);
        TAutoPtr<IEventHandle> handle;
        const auto* response = tc.Runtime->GrabEdgeEvent<TEvPQ::TEvYmqQuotaResponse>(handle, TDuration::Seconds(10));
        UNIT_ASSERT(response);
        UNIT_ASSERT_VALUES_EQUAL(handle->Cookie, cookie);
        UNIT_ASSERT_EQUAL(response->Record.GetResource(), Send);
        return response->Record.GetAmount();
    };
    UNIT_ASSERT_VALUES_EQUAL(request(7), 7);
    UNIT_ASSERT_VALUES_EQUAL(request(100), 3);

    // these answers are produced by the wakeups
    const TInstant start = tc.Runtime->GetCurrentTime();
    ui64 total = 0;
    while (total < 10) {
        total += request(1);
    }
    const TDuration duration = tc.Runtime->GetCurrentTime() - start;
    UNIT_ASSERT_GE_C(duration, TDuration::MilliSeconds(900), duration);
}

} // Y_UNIT_TEST_SUITE(TYmqQuotasTest)

} // namespace NKikimr::NPQ
