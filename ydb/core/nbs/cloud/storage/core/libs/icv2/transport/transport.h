#pragma once

#include "connection.h"

#include <util/generic/ptr.h>

namespace NActors {

class IUringEngine;
class IEventDestructor;
using TUringEnginePtr = TIntrusivePtr<IUringEngine>;

}   // namespace NActors

namespace NInterconnect {

class TStreamSocket;

}   // namespace NInterconnect

namespace NYdb::NBS::NIcV2 {

////////////////////////////////////////////////////////////////////////////////

struct ITransport
{
    virtual ~ITransport() = default;

    // xdcSocket is optional. Activate the returned connection before use.
    // An error in either socket closes both; idle XDC failures may remain
    // undetected until data is sent.
    // Returns null for a null socket or handler, or after shutdown begins.
    virtual IConnectionPtr CreateConnection(
        TIntrusivePtr<NInterconnect::TStreamSocket> socket,
        TIntrusivePtr<NInterconnect::TStreamSocket> xdcSocket,
        std::shared_ptr<IConnectionHandler> handler,
        bool sendPings) = 0;

    // Begins shutdown without waiting. Safe in callbacks.
    virtual void RequestStop() = 0;

    // Waits for callbacks, including WhenClosed() subscribers. Call outside
    // callbacks and keep the transport alive until it returns.
    virtual void Stop() = 0;
};

using ITransportPtr = std::shared_ptr<ITransport>;

// Informational callbacks: must not throw or block.
struct ITransportMetrics
{
    virtual ~ITransportMetrics() = default;

    // Signed delta of the queued outgoing bytes.
    virtual void OnOutputQueueBytesChanged(i64 delta) noexcept = 0;

    virtual void OnOutputQueueLimitReached() noexcept = 0;
};

using ITransportMetricsPtr = std::shared_ptr<ITransportMetrics>;

// Returns metrics that ignore all notifications.
ITransportMetricsPtr CreateTransportMetricsStub();

// Pass an unused engine and do not use it elsewhere.
// maxOutputQueueBytes limits total outgoing data, including data retained
// after closure. Optional eventDestructor defers releasing outgoing payloads;
// Stop() does not wait for it.
// Returns null if engine is null, maxOutputQueueBytes is zero or metrics is
// null.
ITransportPtr CreateTransport(
    NActors::TUringEnginePtr engine,
    ui64 maxOutputQueueBytes,
    std::shared_ptr<NActors::IEventDestructor> eventDestructor,
    ITransportMetricsPtr metrics);

}   // namespace NYdb::NBS::NIcV2
