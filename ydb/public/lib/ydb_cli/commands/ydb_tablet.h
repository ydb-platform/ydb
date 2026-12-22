#pragma once

#include "ydb_command.h"

namespace NYdb::NConsoleClient {

class TCommandTablet : public TClientCommandTree {
public:
    TCommandTablet();
};

} // namespace NYdb::NConsoleClient
