#pragma once

#include <ydb/public/lib/ydb_cli/commands/ydb_root_common.h>

namespace NYdb::NConsoleClient {

class TYdbClientCommandRoot : public TClientCommandRootCommon {
public:
    TYdbClientCommandRoot(const TString& name, const TClientSettings& settings);
    int Run(TConfig& config) override;
};

int NewYdbClient(int argc, char** argv);

} // namespace NYdb::NConsoleClient
