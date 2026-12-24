#pragma once

#include "ydb_command.h"

namespace NYdb::NConsoleClient {

class TDatabaseCommand : public TYdbOperationCommand {
public:
    enum class EScope {
        TargetFromConnection,
        ExplicitTarget,
        NewDatabase,
        Cluster,
    };

    TDatabaseCommand(const TString& name, std::initializer_list<TString> aliases, const TString& description,
        EScope scope = EScope::TargetFromConnection);

    void Config(TConfig& config) override;
    void Validate(TConfig& config) override;

protected:
    const TString& TargetDatabase(const TConfig& config) const;

private:
    const EScope Scope;
    TString DatabasePath;
};

void AddDatabaseManagementCommands(TClientCommandTree& database);

} // namespace NYdb::NConsoleClient
