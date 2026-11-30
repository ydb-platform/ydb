#pragma once

#include <ydb/core/tx/schemeshard/sql_backup/sql_backup.h>

namespace NKikimr::NSchemeShard::NSqlBackup {

IProvider* CreateProvider();

} // namespace NKikimr::NSchemeShard::NSqlBackup
