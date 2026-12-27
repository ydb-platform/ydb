#pragma once

#include "ydb_command.h"

namespace NYdb::NConsoleClient::NMaintenance {

std::unique_ptr<TClientCommand> MakeMaintenanceCommand();
void AddNodeCommands(TClientCommandTree& node);

} // namespace NYdb::NConsoleClient::NMaintenance
