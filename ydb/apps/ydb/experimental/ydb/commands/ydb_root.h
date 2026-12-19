#pragma once

#include <ydb/public/lib/ydb_cli/commands/ydb_root_common.h>

namespace NYdb {
namespace NConsoleClient {

class TClientCommandInternalRoot : public TClientCommandRootCommon
{
public:
    TClientCommandInternalRoot(const TString& name, const TClientSettings& settings);
};

int NewInternalClient(int argc, char** argv);

} // NConsoleClient
} // NYdb
