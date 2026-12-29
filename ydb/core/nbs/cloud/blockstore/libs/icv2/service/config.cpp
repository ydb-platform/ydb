#include "config.h"

#include <util/generic/size_literals.h>

namespace NYdb::NBS::NBlockStore::NIcV2 {

////////////////////////////////////////////////////////////////////////////////

TNbsIcv2Config::TNbsIcv2Config(NKikimrConfig::TNbsIcv2Config config)
    : Config(std::move(config))
{}

bool TNbsIcv2Config::GetEnabled() const
{
    return Config.GetEnabled();
}

TString TNbsIcv2Config::GetListenAddress() const
{
    return Config.GetListenAddress() ? Config.GetListenAddress() : "::";
}

ui32 TNbsIcv2Config::GetPort() const
{
    return Config.GetPort();
}

bool TNbsIcv2Config::GetEnableXdc() const
{
    return Config.GetEnableXdc();
}

TDuration TNbsIcv2Config::GetHandshakeTimeout() const
{
    return Config.HasHandshakeTimeout()
               ? TDuration::MilliSeconds(Config.GetHandshakeTimeout())
               : TDuration::Seconds(5);
}

bool TNbsIcv2Config::GetChecksumEvents() const
{
    return Config.GetChecksumEvents();
}

ui32 TNbsIcv2Config::GetMaxIncomingConnections() const
{
    return Config.HasMaxIncomingConnections()
               ? Config.GetMaxIncomingConnections()
               : 128;
}

ui32 TNbsIcv2Config::GetMaxIncomingInflightRequests() const
{
    return Config.HasMaxIncomingInflightRequests()
               ? Config.GetMaxIncomingInflightRequests()
               : 1024;
}

ui64 TNbsIcv2Config::GetMaxIncomingInflightBytes() const
{
    return Config.HasMaxIncomingInflightBytes()
               ? Config.GetMaxIncomingInflightBytes()
               : 1_GB;
}

ui64 TNbsIcv2Config::GetMaxTotalOutputQueueBytes() const
{
    return Config.HasMaxTotalOutputQueueBytes()
               ? Config.GetMaxTotalOutputQueueBytes()
               : 1_GB;
}

ui32 TNbsIcv2Config::GetNetworkIoThreads() const
{
    return Config.HasNetworkIoThreads() ? Config.GetNetworkIoThreads() : 1;
}

ui32 TNbsIcv2Config::GetIncomingRequestThreads() const
{
    return Config.HasIncomingRequestThreads()
               ? Config.GetIncomingRequestThreads()
               : 1;
}

TDuration TNbsIcv2Config::GetWorkerSpinTimeout() const
{
    return Config.HasWorkerSpinTimeoutUs()
               ? TDuration::MicroSeconds(Config.GetWorkerSpinTimeoutUs())
               : TDuration::MicroSeconds(100);
}

}   // namespace NYdb::NBS::NBlockStore::NIcV2
