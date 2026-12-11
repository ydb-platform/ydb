#pragma once

#include "ydb_command.h"
#include "ydb_common.h"
#include <ydb/public/lib/ydb_cli/common/format.h>
#include <ydb/public/sdk/cpp/include/ydb-cpp-sdk/client/draft/ydb_bridge.h>

#include <util/generic/string.h>

#include <optional>
#include <vector>

namespace NYdb::NConsoleClient {

class TCommandBridge : public TClientCommandTree {
public:
    TCommandBridge(bool allowEmptyDatabase);
};

class TCommandBridgeSetDatabaseMode : public TYdbCommand {
public:
    TCommandBridgeSetDatabaseMode();
    void Config(TConfig& config) override;
    void Parse(TConfig& config) override;
    int Run(TConfig& config) override;

private:
    TString DatabasePath;
    bool Bridged = false;
    TString RetainPile;
};

class TCommandBridgeUpdate : public TYdbCommand {
public:
    TCommandBridgeUpdate(bool allowEmptyDatabase);
    void Config(TConfig& config) override;
    void Parse(TConfig& config) override;
    int Run(TConfig& config) override;

private:
    bool AllowEmptyDatabase = false;

    TVector<TString> PileStateUpdates;
    TString FilePath;
    std::optional<ui64> ExpectedGeneration;

    std::vector<NYdb::NBridge::TPileStateUpdate> Updates;
};

class TCommandBridgeList : public TYdbReadOnlyCommand, public TCommandWithOutput {
public:
    TCommandBridgeList(bool allowEmptyDatabase);
    void Config(TConfig& config) override;
    void Parse(TConfig& config) override;
    int Run(TConfig& config) override;

private:
    enum class EView { Piles, Databases, Groups };

    const bool AllowEmptyDatabase;
    EView View = EView::Piles;
    bool AllColumns = false;
    TString ColumnsOption;
    TVector<TString> Columns;
    bool NotSynced = false;
    TString DatabasePath;
    TString StoragePool;
    std::optional<NBridge::TStoragePoolId> StoragePoolId;
    std::optional<TString> PileName;
    std::optional<NBridge::EStorageMode> StorageModeFilter;
};

class TCommandBridgeRollback : public TYdbCommand {
public:
    TCommandBridgeRollback(bool allowEmptyDatabase);
    void Config(TConfig& config) override;
    void Parse(TConfig& config) override;
    bool Prompt(TConfig& config) override;
    int Run(TConfig& config) override;

private:
    bool AllowEmptyDatabase = false;
    bool SkipBscValidation = false;
};

class TCommandBridgeSwitchover : public TYdbCommand {
public:
    TCommandBridgeSwitchover(bool allowEmptyDatabase);
    void Config(TConfig& config) override;
    void Parse(TConfig& config) override;
    int Run(TConfig& config) override;

private:
    bool AllowEmptyDatabase = false;
    TString NewPrimaryPile;
};

class TCommandBridgeFailover : public TYdbCommand {
public:
    TCommandBridgeFailover(bool allowEmptyDatabase);
    void Config(TConfig& config) override;
    void Parse(TConfig& config) override;
    int Run(TConfig& config) override;

private:
    bool AllowEmptyDatabase = false;
    TVector<TString> DownPiles;
    TString NewPrimaryPile;
};


class TCommandBridgeTakedown : public TYdbCommand {
public:
    TCommandBridgeTakedown(bool allowEmptyDatabase);
    void Config(TConfig& config) override;
    void Parse(TConfig& config) override;
    int Run(TConfig& config) override;

private:
    bool AllowEmptyDatabase = false;
    TString DownPile;
    TString NewPrimaryPile;
};

class TCommandBridgeJoinPile : public TYdbCommand {
public:
    TCommandBridgeJoinPile(bool allowEmptyDatabase);
    void Config(TConfig& config) override;
    void Parse(TConfig& config) override;
    int Run(TConfig& config) override;

private:
    bool AllowEmptyDatabase = false;
    TString Pile;
};

class TCommandBridgeConvert : public TYdbCommand {
public:
    TCommandBridgeConvert(bool allowEmptyDatabase);
    void Config(TConfig& config) override;
    void Parse(TConfig& config) override;
    int Run(TConfig& config) override;

private:
    bool AllowEmptyDatabase = false;
    bool SkipStoragePoolConversion = false;
};

class TCommandBridgeSetS3Keys : public TYdbCommand {
public:
    explicit TCommandBridgeSetS3Keys(bool allowEmptyDatabase);
    void Config(TConfig& config) override;
    bool Prompt(TConfig& config) override;
    int Run(TConfig& config) override;

private:
    bool AllowEmptyDatabase;
    TString Pile;
};

class TCommandBridgeProvisionPile : public TYdbCommand {
public:
    TCommandBridgeProvisionPile(bool allowEmptyDatabase);
    void Config(TConfig& config) override;
    void Parse(TConfig& config) override;
    int Run(TConfig& config) override;

private:
    bool AllowEmptyDatabase = false;
    TString Pile;
};

class TCommandBridgeDestroyPile : public TYdbCommand {
public:
    TCommandBridgeDestroyPile(bool allowEmptyDatabase);
    void Config(TConfig& config) override;
    void Parse(TConfig& config) override;
    bool Prompt(TConfig& config) override;
    int Run(TConfig& config) override;

private:
    bool AllowEmptyDatabase = false;
    TString Pile;
};

}
