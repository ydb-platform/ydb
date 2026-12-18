#include <ydb/library/actors/interconnect/rdma_handshake.h>
#include <library/cpp/testing/unittest/registar.h>

namespace NInterconnect::NRdma {
namespace {

struct TFakeQp {
    TEce Local{0x15b3, 0x80000007, 3};
    TEce Accepted{0x15b3, 0x80000002, 1};
    std::optional<TEce> Applied;
    bool Initialized = false;
    bool Ready = false;
    unsigned Queries = 0;
    int QueryError = 0;
    int SetError = 0;
    int AcceptedQueryError = 0;
    int TransitionError = 0;

    int QueryEce(TEce& ece) {
        ++Queries;
        ece = Ready ? Accepted : Local;
        return Ready ? AcceptedQueryError : QueryError;
    }

    int SetEce(const TEce& ece) {
        UNIT_ASSERT(Initialized && !Ready && !Applied);
        Applied = ece;
        return SetError;
    }

    int ToInitState() {
        UNIT_ASSERT(!Initialized);
        Initialized = true;
        return 0;
    }

    int InitToRtsState(const THandshakeData&) {
        UNIT_ASSERT(Initialized && !Ready);
        Ready = !TransitionError;
        return TransitionError;
    }
};

TRdmaHandshake RoundTrip(TRdmaHandshake handshake) {
    handshake.SetQpNum(1);
    handshake.SetSubnetPrefix(2);
    handshake.SetInterfaceId(3);
    handshake.SetMtuIndex(4);
    TRdmaHandshake result;
    UNIT_ASSERT(result.ParseFromString(handshake.SerializeAsString()));
    return result;
}

void CheckEce(const TFakeQp& qp, const TEce& expected) {
    UNIT_ASSERT(qp.Applied);
    UNIT_ASSERT_VALUES_EQUAL(qp.Applied->VendorId, expected.VendorId);
    UNIT_ASSERT_VALUES_EQUAL(qp.Applied->Options, expected.Options);
    UNIT_ASSERT_VALUES_EQUAL(qp.Applied->CompMask, expected.CompMask);
}

} // namespace

Y_UNIT_TEST_SUITE(InterconnectRdmaEce) {
    Y_UNIT_TEST(ProviderSelectsOptionsDuringQpTransition) {
        TFakeQp initiator, responder;
        TRdmaHandshake request, response;
        OfferEce(initiator, true, request);
        UNIT_ASSERT_VALUES_EQUAL(PrepareIncomingQp(responder, {}, true, RoundTrip(request), response), 0);
        UNIT_ASSERT_VALUES_EQUAL(PrepareOutgoingQp(initiator, {}, request, RoundTrip(response)), 0);
        UNIT_ASSERT(initiator.Ready && responder.Ready);
        CheckEce(responder, initiator.Local);
        CheckEce(initiator, responder.Accepted);
    }

    Y_UNIT_TEST(DisabledOrLegacyPeerUsesPlainRdma) {
        for (bool outgoingEnabled : {false, true}) {
            TFakeQp initiator, responder;
            TRdmaHandshake request, response;
            OfferEce(initiator, outgoingEnabled, request);
            UNIT_ASSERT_VALUES_EQUAL(request.HasEce(), outgoingEnabled);
            UNIT_ASSERT_VALUES_EQUAL(initiator.Queries, outgoingEnabled ? 1u : 0u);
            UNIT_ASSERT_VALUES_EQUAL(PrepareIncomingQp(responder, {}, !outgoingEnabled, request, response), 0);
            UNIT_ASSERT(!response.HasEce());
            UNIT_ASSERT_VALUES_EQUAL(responder.Queries, 0u);
            UNIT_ASSERT_VALUES_EQUAL(PrepareOutgoingQp(initiator, {}, request, response), 0);
            UNIT_ASSERT(initiator.Ready && responder.Ready);
            UNIT_ASSERT(!initiator.Applied && !responder.Applied);
        }
    }

    Y_UNIT_TEST(UnsupportedOrIncompatibleProvider) {
        TFakeQp initiator;
        TRdmaHandshake request;
        initiator.QueryError = EOPNOTSUPP;
        OfferEce(initiator, true, request);
        UNIT_ASSERT(!request.HasEce());
        initiator.QueryError = 0;
        OfferEce(initiator, true, request);
        UNIT_ASSERT(request.HasEce());

        TFakeQp unsupported, differentVendor, declined;
        unsupported.QueryError = EOPNOTSUPP;
        differentVendor.Local.VendorId++;
        declined.SetError = EOPNOTSUPP;
        for (auto* qp : {&unsupported, &differentVendor, &declined}) {
            TRdmaHandshake response;
            UNIT_ASSERT_VALUES_EQUAL(PrepareIncomingQp(*qp, {}, true, request, response), 0);
            UNIT_ASSERT(qp->Ready && !response.HasEce());
        }
        UNIT_ASSERT(!unsupported.Applied && !differentVendor.Applied);
        UNIT_ASSERT(declined.Applied);
    }

    Y_UNIT_TEST(ZeroOptionsInOfferAndSelection) {
        TFakeQp initiator, responder;
        TRdmaHandshake request, response;
        initiator.Local.Options = 0;
        OfferEce(initiator, true, request);
        UNIT_ASSERT(!request.HasEce());

        initiator.Local.Options = 7;
        responder.Accepted.Options = 0;
        OfferEce(initiator, true, request);
        UNIT_ASSERT_VALUES_EQUAL(PrepareIncomingQp(responder, {}, true, request, response), 0);
        UNIT_ASSERT_VALUES_EQUAL(PrepareOutgoingQp(initiator, {}, request, RoundTrip(response)), 0);
        CheckEce(initiator, responder.Accepted);
    }

    Y_UNIT_TEST(FailureAfterSetCannotProducePlainRdmaReply) {
        TFakeQp initiator, responder, failedTransition;
        TRdmaHandshake request, response;
        OfferEce(initiator, true, request);
        responder.AcceptedQueryError = EIO;
        UNIT_ASSERT_VALUES_EQUAL(PrepareIncomingQp(responder, {}, true, request, response), EIO);
        UNIT_ASSERT(!response.HasEce());
        failedTransition.TransitionError = EINVAL;
        UNIT_ASSERT_VALUES_EQUAL(PrepareIncomingQp(failedTransition, {}, true, request, response), EINVAL);
        UNIT_ASSERT(!response.HasEce());
        UNIT_ASSERT_VALUES_EQUAL(failedTransition.Queries, 1u);
    }

    Y_UNIT_TEST(RejectUnsolicitedOrUnusableSelection) {
        TFakeQp disabled, mismatch, incomplete, failed;
        TRdmaHandshake request, response;
        WriteEce(response, disabled.Accepted);
        UNIT_ASSERT_VALUES_EQUAL(PrepareOutgoingQp(disabled, {}, request, response), EINVAL);
        UNIT_ASSERT(!disabled.Applied && !disabled.Ready);
        mismatch.Local.VendorId++;
        OfferEce(mismatch, true, request);
        UNIT_ASSERT_VALUES_EQUAL(PrepareOutgoingQp(mismatch, {}, request, response), EINVAL);
        UNIT_ASSERT(!mismatch.Applied && !mismatch.Ready);
        OfferEce(failed, true, request);
        response.MutableEce()->ClearOptions();
        UNIT_ASSERT_VALUES_EQUAL(PrepareOutgoingQp(incomplete, {}, request, response), EINVAL);
        UNIT_ASSERT(!incomplete.Applied && !incomplete.Ready);
        WriteEce(response, failed.Accepted);
        failed.SetError = EIO;
        UNIT_ASSERT_VALUES_EQUAL(PrepareOutgoingQp(failed, {}, request, response), EIO);
        UNIT_ASSERT(!failed.Ready);
    }
}

} // namespace NInterconnect::NRdma
