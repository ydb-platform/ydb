#pragma once

#include "index_metadata.h"

#include <ydb/core/protos/flat_scheme_op.pb.h>

namespace Ydb::Table {

class CreateTableRequest;

}

namespace NKikimr::NBackup {

bool RequiresIndexRebuild(NKikimrSchemeOp::EIndexType type);
TVector<TBackupIndex> GetBackupIndexes(const Ydb::Table::CreateTableRequest& scheme);

} // namespace NKikimr::NBackup
