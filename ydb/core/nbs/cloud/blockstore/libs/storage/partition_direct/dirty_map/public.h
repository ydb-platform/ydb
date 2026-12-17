#pragma once

#include <memory>

namespace NYdb::NBS::NBlockStore::NStorage::NPartitionDirect {

////////////////////////////////////////////////////////////////////////////////

class TInflightInfo;

class TBlocksDirtyMap;
using TBlocksDirtyMapPtr = std::shared_ptr<TBlocksDirtyMap>;

struct ILockableRanges;
using ILockableRangesWeakPtr = std::weak_ptr<ILockableRanges>;

struct IDirtyMapClient;
using IDirtyMapClientWeakPtr = std::weak_ptr<IDirtyMapClient>;

////////////////////////////////////////////////////////////////////////////////

}   // namespace NYdb::NBS::NBlockStore::NStorage::NPartitionDirect
