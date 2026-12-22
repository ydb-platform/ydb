#include "blobstorage_host_record.h"

namespace NKikimr::NBsController {

const TNodeLocation* THostRecordMapImpl::FindLocation(TNodeId nodeId) const {
    const auto hostId = NodeIdToHostId.find(nodeId);
    if (hostId == NodeIdToHostId.end()) {
        return nullptr;
    }
    const auto record = HostIdToRecord.find(hostId->second);
    if (record == HostIdToRecord.end()) {
        return nullptr;
    }
    return &record->second.Location;
}

const TNodeLocation& THostRecordMapImpl::GetLocation(TNodeId nodeId) const {
    const TNodeLocation* location = FindLocation(nodeId);
    Y_ABORT_UNLESS(location);
    return *location;
}

} // namespace NKikimr::NBsController
