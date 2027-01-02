#pragma once

#include <ydb/core/nbs/nbs1_compat_api/cloud/blockstore/libs/common/iovector.h>
#include <ydb/core/nbs/nbs1_compat_api/cloud/blockstore/libs/service/public.h>
#include <ydb/core/nbs/nbs1_compat_api/cloud/blockstore/libs/service/request.h>
#include <ydb/core/nbs/nbs1_compat_api/cloud/blockstore/libs/service/request_helpers.h>
#include <ydb/core/nbs/nbs1_compat_api/cloud/blockstore/libs/service/service.h>
#include <ydb/core/nbs/nbs1_compat_api/cloud/blockstore/libs/service/service_method.h>
#include <ydb/core/nbs/nbs1_compat_api/cloud/blockstore/libs/storage/api/service.h>

namespace NYdb::NBS::NBlockStore {

using IBlockStore = NNbs1CompatApi::NBlockStore::IBlockStore;
using IBlockStorePtr = NNbs1CompatApi::NBlockStore::IBlockStorePtr;
using TStorageBuffer = NNbs1CompatApi::NBlockStore::TStorageBuffer;

using NNbs1CompatApi::NBlockStore::CalculateBytesCount;
using NNbs1CompatApi::NBlockStore::GetBlocksCount;
using NNbs1CompatApi::NBlockStore::GetSgList;
using NNbs1CompatApi::NBlockStore::ResizeIOVector;
using NNbs1CompatApi::NBlockStore::TBlockStoreImpl;
using NNbs1CompatApi::NBlockStore::TBlockStoreMethod;
using NNbs1CompatApi::NBlockStore::TBlockStoreReadBlocksLocalMethod;
using NNbs1CompatApi::NBlockStore::TBlockStoreReadBlocksMethod;
using NNbs1CompatApi::NBlockStore::TBlockStoreWriteBlocksLocalMethod;
using NNbs1CompatApi::NBlockStore::TBlockStoreWriteBlocksMethod;
using NNbs1CompatApi::NBlockStore::TBlockStoreZeroBlocksMethod;

namespace NCompatProto = NNbs1CompatApi::NBlockStore::NProto;

namespace NStorage {
using TEvService = NNbs1CompatApi::NBlockStore::TEvService;
}   // namespace NStorage

}   // namespace NYdb::NBS::NBlockStore
