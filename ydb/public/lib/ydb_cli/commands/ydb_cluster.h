#pragma once

#include "ydb_command.h"
#include "ydb_common.h"

#include <util/generic/set.h>

namespace NYdb::NConsoleClient::NCluster {

void ValidateClusterDatabase(const TClientCommand::TConfig& config);

class TCommandCluster : public TClientCommandTree {
public:
    TCommandCluster();
    void Validate(TConfig& config) override;
};

class TCommandClusterBootstrap : public TYdbCommand {
    TString SelfAssemblyUUID;
    bool AllowUnknownFields = false;

public:
    TCommandClusterBootstrap();
    void Config(TConfig& config) override;
    void Parse(TConfig& config) override;
    int Run(TConfig& config) override;
};

class TCommandClusterDump : public TYdbReadOnlyCommand {
public:
    TCommandClusterDump();
    void Config(TConfig& config) override;
    void Parse(TConfig& config) override;
    int Run(TConfig& config) override;

private:
    TString FilePath;
};

class TCommandClusterRestore : public TYdbCommand {
public:
    TCommandClusterRestore();
    void Config(TConfig& config) override;
    void Parse(TConfig& config) override;
    int Run(TConfig& config) override;

private:
    TString FilePath;
    TDuration WaitNodesDuration;
};

} // namespace NYdb::NConsoleClient::NCluster
