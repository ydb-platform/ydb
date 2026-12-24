#pragma once

#include <ydb/public/lib/ydb_cli/commands/ydb_command.h>
#include <ydb/public/lib/ydb_cli/commands/ydb_service_table.h>
#include <ydb/public/lib/ydb_cli/common/command.h>
#include <ydb/public/lib/ydb_cli/common/format.h>
#include <ydb/public/lib/json_value/ydb_json_value.h>
#include <ydb/public/sdk/cpp/include/ydb-cpp-sdk/client/draft/ydb_scripting.h>
#include <ydb/public/sdk/cpp/include/ydb-cpp-sdk/client/driver/driver.h>

namespace NYdb {
namespace NConsoleClient {

class TCommandExperimental : public TClientCommandTree {
public:
    TCommandExperimental();
};

class TCommandReassignTablets : public TYdbCommand, public TCommandWithOutput {
public:
    TCommandReassignTablets();
    void Config(TConfig& config) override;
    void Parse(TConfig& config) override;
    int Run(TConfig& config) override;

private:
    TString StoragePool;
    ui32 GroupId = 0;
    ui32 MaxInFlight = 1;
    ui32 Percent = 100;
    bool OnRestart = false;
};

class TCommandStreamQuery : public TYdbCommand
{
public:
    TCommandStreamQuery();

    virtual void Config(TConfig& config) override;
    virtual int Run(TConfig& config) override;

private:
    void OutputResult(NTable::TScanQueryPartIterator& it, IOutputStream& out);

private:
    TString Query;
    TString FileName;
    TString StatsFileName;
    TString ProfileFileName;
};

class TCommandGetConnection : public TClientCommand {
public:
    TCommandGetConnection();
    virtual void Config(TConfig& config) override;
    virtual int Run(TConfig& config) override;
};

class TCommandDeleteSession : public TYdbSimpleCommand {
public:
    TCommandDeleteSession();
    virtual void Config(TConfig& config) override;
    virtual int Run(TConfig& config) override;

private:
    TString SessionId;
};

// Avoid class name collision with public client
namespace NExperimentalConsoleClient {

    class TCommandExplain : public TTableCommand, TCommandQueryBase,
        public TInterruptableCommand
    {
    public:
        TCommandExplain();
        virtual void Config(TConfig& config) override;
        virtual void Parse(TConfig& config) override;
        virtual int Run(TConfig& config) override;

    private:
        void PrettyPrintPlan(IOutputStream* out, const NJson::TJsonValue& planValue, TVector<TString>& offsets);
        TString JsonToString(const NJson::TJsonValue& value);
        void DotPrintPlan(IOutputStream* out, const TString& planJson);
        void DotPrintWalk(IOutputStream* out, const NJson::TJsonValue& planValue, int parent_id);
        bool ThrowVersionError();
        void SvgPrintPlan(IOutputStream* out, const TString& planJson);

        bool PrintAst = false;
        TString QueryType;
        TString Format;
        bool Analyze = false;

        const TString Edge = "|  ";
        const TString EdgeBranch = "├──";
        const TString EdgeBranchLast = "└──";
        const TString NoEdge = "   ";
        const THashSet<TString> PPrintSkipKeys{"Plans", "Node Type", "Name", "PlanNodeType", "Parent Relationship",
                                               "Subplan Name", "PlanNodeId", "Operators", "meta", "tables"};
    };

}

class TCommandGenerate : public TClientCommandTree {
public:
    TCommandGenerate();
};

class TCommandGenerateBase : public TYdbCommand,
                                public TCommandWithPath,
                                public TCommandWithFormat {
public:
    TCommandGenerateBase(const TString& cmd, const TString& cmdDescription)
      : TYdbCommand(cmd, {}, cmdDescription)
    {}

    void Config(TConfig& config) override;
    void Parse(TConfig& config) override;

protected:
    ui64 RowsPerRequest;
    ui64 RowsToGenerate;
    ui64 MaxInFlightRequests = 1;
    ui64 Threads = 0;
    TDuration OperationTimeout;
};

class TCommandGenerateNumbers : public TCommandGenerateBase {
public:
    TCommandGenerateNumbers(const TString& cmd = "numbers", const TString& cmdDescription = "Generate numbers")
        : TCommandGenerateBase(cmd, cmdDescription)
    {}

    void Config(TConfig& config) override;
    int Run(TConfig& config) override;
};

class TCommandJson2Svg : public TYdbCommand, public TCommandWithPath, public TCommandWithFormat {
public:
    TCommandJson2Svg()
        : TYdbCommand("json2svg", {}, "Convert plan in JSON to SVG format")
    {}

    void Config(TConfig& config) override;
    int Run(TConfig& config) override;
private:
    TString InputFileName;
    TString OutputFileName;
};

} // NConsoleClient
} // NYdb
