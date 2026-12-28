#pragma once

#include <ydb/public/lib/ydb_cli/common/command.h>

#include <optional>

namespace NYdb::NConsoleClient {

class TCommandWorkloadScheme : public TClientCommandTree {
public:
    TCommandWorkloadScheme();

private:
    void Config(TConfig& config) override;

    std::optional<TString> Path_;
};

} // namespace NYdb::NConsoleClient
