#include "io.h"

#include <util/system/yassert.h>

namespace NYT {

////////////////////////////////////////////////////////////////////////////////

TMaybe<size_t> IReaderImplBase::GetReadByteCount() const
{
    return Nothing();
}

i64 IReaderImplBase::GetTabletIndex() const
{
    Y_ABORT("Unimplemented");
}

bool IReaderImplBase::IsEndOfStream() const
{
    Y_ABORT("Unimplemented");
}

bool IReaderImplBase::IsRawReaderExhausted() const
{
    Y_ABORT("Unimplemented");
}

void IReaderImplBase::Abort()
{
    Y_ABORT("Unimplemented");
}

bool IReaderImplBase::IsAborted() const
{
    return false;
}

////////////////////////////////////////////////////////////////////////////////

TTableReaderStatistics::TTiming& TTableReaderStatistics::TTiming::operator+=(const TTiming& other)
{
    auto addDataReadTiming = [] (TMaybe<TDataReadTiming>* sum, const TMaybe<TDataReadTiming>& timing) {
        if (timing) {
            auto& accumulated = sum->GetOrEmplace();
            accumulated.ReadTime += timing->ReadTime;
            accumulated.WaitTime += timing->WaitTime;
            accumulated.IdleTime += timing->IdleTime;
        }
    };

    if (other.Client) {
        auto& client = Client.GetOrEmplace();
        client.TotalTime += other.Client->TotalTime;
        addDataReadTiming(&client.DataReadTiming, other.Client->DataReadTiming);
    }

    if (other.Remote) {
        auto& remote = Remote.GetOrEmplace();
        remote.TotalTime += other.Remote->TotalTime;
        if (other.Remote->MasterFetchTime) {
            remote.MasterFetchTime.GetOrEmplace() += *other.Remote->MasterFetchTime;
        }
        addDataReadTiming(&remote.DataReadTiming, other.Remote->DataReadTiming);
        remote.EncodeTime += other.Remote->EncodeTime;
        remote.WriteStallTime += other.Remote->WriteStallTime;
        remote.WindowDrainedTime += other.Remote->WindowDrainedTime;
    }

    return *this;
}

////////////////////////////////////////////////////////////////////////////////

TMaybe<TTableReaderStatistics> TRawTableReader::GetStatistics() const
{
    return Nothing();
}

////////////////////////////////////////////////////////////////////////////////

} // namespace NYT
