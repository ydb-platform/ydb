#pragma once

#include <ydb/public/lib/ydb_cli/common/client_command_options.h>
#include <ydb/public/lib/ydb_cli/common/print_utils.h>
#include <ydb/public/lib/ydb_cli/dump/files/files.h>

#include <util/generic/hash_set.h>
#include <util/string/join.h>

namespace NYdb::NConsoleClient {

class TBackupTypeFilter {
public:
    void AddOption(TClientCommandOptions& opts, const TString& help) {
        using EType = NScheme::ESchemeEntryType;
        static const std::pair<EType, TStringBuf> types[] = {
            {EType::Table, NDump::NFiles::TableScheme().FileName},
            {EType::View, NDump::NFiles::CreateView().FileName},
            {EType::Topic, NDump::NFiles::CreateTopic().FileName},
            {EType::CoordinationNode, NDump::NFiles::CreateCoordinationNode().FileName},
            {EType::ExternalDataSource, NDump::NFiles::CreateExternalDataSource().FileName},
        };
        TVector<TString> names;
        TVector<NLastGetopt::NComp::TChoice> choices;
        for (const auto& type : types) {
            names.push_back(EntryTypeToString(type.first));
            choices.emplace_back(names.back());
        }
        opts.AddLongOption("exclude-type", help + " Can be repeated. Supported types: " + JoinSeq(", ", names)
            + ". The table type covers both row and column tables.")
            .RequiredArgument("TYPE")
            .ChoicesWithCompletion(std::move(choices))
            .Handler([this](const TString& value) {
                for (const auto& [type, file] : types) {
                    if (EntryTypeToString(type) == value) {
                        Types.insert(type);
                        Files.insert(file);
                        break;
                    }
                }
            });
    }

    bool Empty() const {
        return Types.empty();
    }

    bool Excludes(NScheme::ESchemeEntryType type) const {
        // Row and column tables share the same scheme.pb in a backup.
        using EType = NScheme::ESchemeEntryType;
        return Types.contains(type == EType::ColumnTable ? EType::Table : type);
    }

    bool ExcludesKey(TStringBuf key) const {
        return !Files.empty() && Files.contains(key.RAfter('/'));
    }

private:
    THashSet<NScheme::ESchemeEntryType> Types;
    THashSet<TStringBuf> Files;
};

} // namespace NYdb::NConsoleClient
