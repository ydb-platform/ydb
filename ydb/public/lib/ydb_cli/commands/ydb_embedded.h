#pragma once

#include "ydb_root_common.h"

namespace NYdb::NConsoleClient {

// Construct the client tree only on invocation or when expanding detailed help.
class TEmbeddedYdbClientCommand final : public TClientCommand {
public:
    TEmbeddedYdbClientCommand();

    static TConfig MakeConfig(const TConfig& parent, char** clientArgv);

    // The client root parses the remaining arguments using its own configuration.
    void Prepare(TConfig&) override {}
    int Run(TConfig& config) override;
    void RenderCommandDescription(TStringStream& stream, bool renderTree, const NColorizer::TColors& colors,
        RenderEntryType type, TString prefix, bool shortForm) override;

private:
    TClientSettings Settings;
};

} // namespace NYdb::NConsoleClient
