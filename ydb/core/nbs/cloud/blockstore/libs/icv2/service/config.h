#pragma once

#include <ydb/core/protos/config.pb.h>

#include <util/datetime/base.h>
#include <util/generic/string.h>

namespace NYdb::NBS::NBlockStore::NIcV2 {

////////////////////////////////////////////////////////////////////////////////

// Incoming ICv2 listener settings. Defaults match NBS1 TCellsIcV2Config,
// without the outgoing-only fields.
class TNbsIcv2Config
{
public:
    explicit TNbsIcv2Config(NKikimrConfig::TNbsIcv2Config config);

    [[nodiscard]] bool GetEnabled() const;
    [[nodiscard]] TString GetListenAddress() const;
    [[nodiscard]] ui32 GetPort() const;
    [[nodiscard]] bool GetEnableXdc() const;
    [[nodiscard]] TDuration GetHandshakeTimeout() const;
    [[nodiscard]] bool GetChecksumEvents() const;
    [[nodiscard]] ui32 GetMaxIncomingConnections() const;
    [[nodiscard]] ui32 GetMaxIncomingInflightRequests() const;
    [[nodiscard]] ui64 GetMaxIncomingInflightBytes() const;
    [[nodiscard]] ui64 GetMaxTotalOutputQueueBytes() const;
    [[nodiscard]] ui32 GetNetworkIoThreads() const;
    [[nodiscard]] ui32 GetIncomingRequestThreads() const;
    [[nodiscard]] TDuration GetWorkerSpinTimeout() const;

private:
    NKikimrConfig::TNbsIcv2Config Config;
};

}   // namespace NYdb::NBS::NBlockStore::NIcV2
