#pragma once

#include <ydb/core/nbs/cloud/storage/core/libs/common/error.h>
#include <ydb/core/nbs/cloud/storage/core/libs/diagnostics/public.h>

#include <library/cpp/monlib/dynamic_counters/counters.h>

#include <memory>

namespace NYdb::NBS::NBlockStore::NIcV2 {

////////////////////////////////////////////////////////////////////////////////

// Timeouts, Rejected, Unavailable and ReplyErrors are shared by all kinds of
// the side.
struct TRequestCounters
{
    NMonitoring::TDynamicCounters::TCounterPtr Requests;
    NMonitoring::TDynamicCounters::TCounterPtr Errors;
    // Null when the kind transfers no payload.
    NMonitoring::TDynamicCounters::TCounterPtr Bytes;
    NMonitoring::TDynamicCounters::TCounterPtr Timeouts;
    // Outgoing counts the final E_REJECTED, including translated transport
    // errors.
    NMonitoring::TDynamicCounters::TCounterPtr Rejected;
    NMonitoring::TDynamicCounters::TCounterPtr Unavailable;
    // Incoming only: the reply could not be sent.
    NMonitoring::TDynamicCounters::TCounterPtr ReplyErrors;
};

using TRequestCountersPtr = std::shared_ptr<const TRequestCounters>;

struct TRequestTrackerCounters
{
    NMonitoring::TDynamicCounters::TCounterPtr InflightRequests;
    NMonitoring::TDynamicCounters::TCounterPtr InflightBytes;
    NMonitoring::TDynamicCounters::TCounterPtr AdmissionLimitReached;
    NMonitoring::TDynamicCounters::TCounterPtr ByteBudgetExceeded;
};

// One side of the data plane: Outgoing* for requests sent to a cell,
// Incoming* for requests received from other cells.
struct TDataPlaneCounters
{
    TRequestCountersPtr Read;
    TRequestCountersPtr Write;
    TRequestCountersPtr Zero;
    TRequestTrackerCounters Tracker;
};

void CountError(const TRequestCounters& counters, const NProto::TError& error);

void CountBytes(const TRequestCounters& counters, ui64 bytes);

TDataPlaneCounters MakeOutgoingDataCounters(
    const NMonitoring::TDynamicCountersPtr& counters);

TDataPlaneCounters MakeIncomingDataCounters(
    const NMonitoring::TDynamicCountersPtr& counters);

TDataPlaneCounters CreateDataCountersStub();

}   // namespace NYdb::NBS::NBlockStore::NIcV2
