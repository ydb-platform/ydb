#include "counters.h"

namespace NYdb::NBS::NBlockStore::NIcV2 {

namespace {

////////////////////////////////////////////////////////////////////////////////

TRequestCountersPtr MakeRequestCounters(
    const NMonitoring::TDynamicCountersPtr& counters,
    const TString& kind,
    const TRequestCounters& common,
    bool withBytes)
{
    auto result = std::make_shared<TRequestCounters>(common);
    result->Requests = counters->GetCounter(kind + "Requests", true);
    result->Errors = counters->GetCounter(kind + "Errors", true);
    if (withBytes) {
        result->Bytes = counters->GetCounter(kind + "Bytes", true);
    }
    return result;
}

TDataPlaneCounters MakeDataCounters(
    const NMonitoring::TDynamicCountersPtr& counters,
    const TString& direction,
    NMonitoring::TDynamicCounters::TCounterPtr replyErrors)
{
    TDataPlaneCounters result;
    TRequestCounters common;
    common.Timeouts = counters->GetCounter(direction + "RequestTimeouts", true);
    common.Rejected = counters->GetCounter(direction + "RequestRejected", true);
    common.Unavailable =
        counters->GetCounter(direction + "RequestUnavailable", true);
    common.ReplyErrors = std::move(replyErrors);
    result.Read =
        MakeRequestCounters(counters, direction + "Read", common, true);
    result.Write =
        MakeRequestCounters(counters, direction + "Write", common, true);
    result.Zero =
        MakeRequestCounters(counters, direction + "Zero", common, false);
    result.Tracker = {
        .InflightRequests =
            counters->GetCounter(direction + "InflightRequests", false),
        .InflightBytes =
            counters->GetCounter(direction + "InflightBytes", false),
        .AdmissionLimitReached =
            counters->GetCounter(direction + "AdmissionLimitReached", true),
        .ByteBudgetExceeded =
            counters->GetCounter(direction + "ByteBudgetExceeded", true),
    };
    return result;
}

}   // namespace

////////////////////////////////////////////////////////////////////////////////

void CountError(const TRequestCounters& counters, const NProto::TError& error)
{
    ++*counters.Errors;
    switch (error.GetCode()) {
        case E_TIMEOUT:
            ++*counters.Timeouts;
            break;
        case E_REJECTED:
            ++*counters.Rejected;
            break;
        case E_UNAVAILABLE:
            ++*counters.Unavailable;
            break;
        default:
            break;
    }
}

void CountBytes(const TRequestCounters& counters, ui64 bytes)
{
    if (counters.Bytes) {
        counters.Bytes->Add(static_cast<i64>(bytes));
    }
}

TDataPlaneCounters MakeOutgoingDataCounters(
    const NMonitoring::TDynamicCountersPtr& counters)
{
    return MakeDataCounters(counters, "Outgoing", nullptr);
}

TDataPlaneCounters MakeIncomingDataCounters(
    const NMonitoring::TDynamicCountersPtr& counters)
{
    return MakeDataCounters(
        counters,
        "Incoming",
        counters->GetCounter("IncomingReplyErrors", true));
}

TDataPlaneCounters CreateDataCountersStub()
{
    return MakeIncomingDataCounters(
        MakeIntrusive<NMonitoring::TDynamicCounters>());
}

}   // namespace NYdb::NBS::NBlockStore::NIcV2
