#include "ydb_tablet.h"

#include <ydb/public/lib/json_value/ydb_json_value.h>
#include <ydb/public/lib/ydb_cli/common/command_utils.h>
#include <ydb/public/sdk/cpp/include/ydb-cpp-sdk/client/draft/ydb_tablet.h>

#include <util/stream/file.h>
#include <util/string/type.h>

namespace NYdb::NConsoleClient {
namespace {

class TTabletCommand : public TYdbSimpleCommand {
public:
    TTabletCommand(const TString& name, const TString& description)
        : TYdbSimpleCommand(name, {}, description)
    {
        Experimental = true;
    }

    void Config(TConfig& config) override {
        TYdbSimpleCommand::Config(config);
        config.AllowEmptyDatabase = true;
        config.SetFreeArgsNum(1);
        SetFreeArgTitle(0, "<TABLET_ID>", "Tablet identifier");
        config.Opts->GetOpts().GetFreeArgSpec(0).CompletionArgHelp("positive tablet ID");
    }

    void Parse(TConfig& config) override {
        TYdbSimpleCommand::Parse(config);
        const auto id = config.ParseResult->GetFreeArgs().at(0);
        if (!IsNumber(id) || !TryFromString(id, TabletId) || !TabletId) {
            throw TMisuseException() << "TABLET_ID must be a positive integer.";
        }
    }

protected:
    ui64 TabletId = 0;
};

class TCommandTabletRestart : public TTabletCommand {
public:
    TCommandTabletRestart()
        : TTabletCommand("restart", "Restart a tablet")
    {}

    int Run(TConfig& config) override {
        auto settings = FillSettings(NTablet::TRestartTabletSettings());
        auto driver = CreateDriver(config);
        NTablet::TTabletClient client(driver);
        NStatusHelpers::ThrowOnErrorOrPrintIssues(client.RestartTablet(TabletId, settings).GetValueSync());
        return EXIT_SUCCESS;
    }
};

class TCommandTabletExecute : public TTabletCommand {
public:
    TCommandTabletExecute()
        : TTabletCommand("execute", "Execute MiniKQL on a tablet and print the result, if any, as JSON")
    {}

    void Config(TConfig& config) override {
        TTabletCommand::Config(config);
        config.Opts->AddLongOption("program", "MiniKQL program")
            .RequiredArgument("TEXT").StoreResult(&Program);
        config.Opts->AddLongOption("file", "Read the MiniKQL program from a file instead")
            .RequiredArgument("PATH").StoreResult(&File);
        config.Opts->MutuallyExclusive("program", "file");
        config.Opts->AddLongOption("dry-run", "Compile the program without executing it or returning a result")
            .StoreTrue(&DryRun);
    }

    void Parse(TConfig& config) override {
        TTabletCommand::Parse(config);
        if (config.ParseResult->Has("file")) {
            Program = TUnbufferedFileInput(File).ReadAll();
        } else if (!config.ParseResult->Has("program")) {
            throw TMisuseException() << "Specify either --program or --file.";
        }
    }

    int Run(TConfig& config) override {
        auto settings = FillSettings(NTablet::TExecuteTabletMiniKQLSettings()).DryRun(DryRun);
        auto driver = CreateDriver(config);
        NTablet::TTabletClient client(driver);
        auto result = client.ExecuteTabletMiniKQL(TabletId, std::string(Program), settings).ExtractValueSync();
        NStatusHelpers::ThrowOnErrorOrPrintIssues(result);
        if (result.GetResult()) {
            NJsonWriter::TBuf writer(NJsonWriter::HEM_UNSAFE);
            writer.SetWriteNanAsString();
            FormatValueJson(*result.GetResult(), writer, EBinaryStringEncoding::Unicode);
            Cout << writer.Str() << Endl;
        }
        return EXIT_SUCCESS;
    }

private:
    TString Program;
    TString File;
    bool DryRun = false;
};

} // namespace

TCommandTablet::TCommandTablet()
    : TClientCommandTree("tablet", {}, "Tablet administration")
{
    AddCommand(std::make_unique<TCommandTabletRestart>());
    AddCommand(std::make_unique<TCommandTabletExecute>());
}

} // namespace NYdb::NConsoleClient
