#pragma once

#include "sql_translation.h"

#include <yql/essentials/parser/proto_ast/gen/v1_proto_split_antlr4/SQLv1Antlr4Parser.pb.main.h>
#include <util/string/split.h>

namespace NSQLTranslationV1 {

using namespace NSQLv1Generated;

bool NeedUseForAllStatements(const NSQLv1Generated::TRule_sql_stmt_core::AltCase& subquery);

NYql::TProjectSettings FilterScopedProjectSettings(const NYql::TProjectSettings& settings);

class TSqlQuery: public TSqlTranslation {
public:
    TSqlQuery(TContext& ctx, NSQLTranslation::ESqlMode mode, bool topLevel, bool allowTopLevelPragmas = false)
        : TSqlTranslation(ctx, mode)
        , TopLevel_(topLevel)
        , AllowTopLevelPragmas_(allowTopLevelPragmas)
    {
    }

    TNodePtr Build(const TSQLv1ParserAST& ast);
    TNodePtr Build(const std::vector<::NSQLv1Generated::TRule_sql_stmt_core>& statements);

    bool Statement(TVector<TNodePtr>& blocks, const TRule_sql_stmt_core& core, const TTokenIndexRange& range);

    bool HasSqlStatements() const {
        return HasSqlStatements_;
    }

private:
    bool DeclareStatement(const TRule_declare_stmt& stmt);
    bool ExportStatement(const TRule_export_stmt& stmt);
    bool AlterTableAction(const TRule_alter_table_action& node, TAlterTableParameters& params);
    bool AlterExternalTableAction(const TRule_alter_external_table_action& node, TAlterTableParameters& params);
    bool AlterTableAddColumn(const TRule_alter_table_add_column& node, TAlterTableParameters& params);
    bool AlterTableDropColumn(const TRule_alter_table_drop_column& node, TAlterTableParameters& params);
    bool AlterTableAlterColumn(const TRule_alter_table_alter_column& node, TAlterTableParameters& params);
    bool AlterTableAddFamily(const TRule_family_entry& node, TAlterTableParameters& params);
    bool AlterTableAlterFamily(const TRule_alter_table_alter_column_family& node, TAlterTableParameters& params);
    bool AlterTableAddTier(const TRule_tier_entry& node, TAlterTableParameters& params);
    bool AlterTableAlterTier(const TRule_alter_table_alter_tier& node, TAlterTableParameters& params);
    bool AlterTableDataPlacementSetting(TDataPlacementSettingsEntry& entry, const TIdentifier& settingName,
                                        const TRule_family_setting_value& value, TStringBuf entity);
    bool AlterTableSetTableSetting(const TRule_alter_table_set_table_setting_uncompat& node, TTableSettings& tableSettings, ETableType tableType);
    bool AlterTableSetTableSetting(const TRule_alter_table_set_table_setting_compat& node, TTableSettings& tableSettings, ETableType tableType);
    bool AlterTableSetIndexSetting(const TRule_alter_table_set_table_setting_uncompat& node, TTableSettings& tableSettings, TIndexDescription::TIndexSettings& indexSettings, ETableType tableType);
    bool AlterTableSetIndexSetting(const TRule_alter_table_set_table_setting_compat& node, TTableSettings& tableSettings, TIndexDescription::TIndexSettings& indexSettings, ETableType tableType);
    bool AlterTableResetTableSetting(const TRule_alter_table_reset_table_setting& node, TTableSettings& tableSettings, ETableType tableType);
    bool AlterTableAddIndex(const TRule_alter_table_add_index& node, TAlterTableParameters& params);
    bool AlterTableDropIndex(const TRule_alter_table_drop_index& node, TAlterTableParameters& params);
    bool AlterTableAddStatistics(const TRule_alter_table_add_statistics& node, TAlterTableParameters& params);
    bool AlterTableDropStatistics(const TRule_alter_table_drop_statistics& node, TAlterTableParameters& params);
    void AlterTableRenameTo(const TRule_alter_table_rename_to& node, TAlterTableParameters& params);
    bool AlterTableAddChangefeed(const TRule_alter_table_add_changefeed& node, TAlterTableParameters& params);
    bool AlterTableAlterChangefeed(const TRule_alter_table_alter_changefeed& node, TAlterTableParameters& params);
    void AlterTableDropChangefeed(const TRule_alter_table_drop_changefeed& node, TAlterTableParameters& params);
    void AlterTableRenameIndexTo(const TRule_alter_table_rename_index_to& node, TAlterTableParameters& params);
    bool AlterTableAlterIndex(const TRule_alter_table_alter_index& node, TAlterTableParameters& params);
    bool AlterSequenceAction(const TRule_alter_sequence_action& node, TSequenceParameters& params);
    TMaybe<TNodePtr> PragmaStatement(const TRule_pragma_stmt& stmt);
    TMaybe<TNodePtr> ApplyPragma(const TString& prefix, const TString& pragma, const TString& normalizedPragma,
                                 TVector<TDeferredAtom>& values, bool pragmaValueDefault, bool allowTopLevelPragmas, bool hasLexicalScope, bool failOnUnknownPragma = true);
    bool ApplyProjectSettings(TVector<TNodePtr>& blocks);
    void AddStatementToBlocks(TVector<TNodePtr>& blocks, TNodePtr node);
    bool ParseTableStoreFeatures(std::map<TString, TDeferredAtom>& result, const TRule_alter_table_store_action& actions);
    bool AlterTableAlterColumnDropNotNull(const TRule_alter_table_alter_column_drop_not_null& node, TAlterTableParameters& params);
    bool AlterTableAlterColumnSetNotNull(const TRule_alter_table_alter_column_set_not_null& node, TAlterTableParameters& params);
    bool AlterTableAlterColumnSetCompression(const TRule_alter_table_alter_column_set_compression& node, TAlterTableParameters& params);
    bool AlterTableRebuildIndex(const TRule_alter_table_rebuild_index& node, TAlterTableParameters& params);
    bool AlterTableCompact(const TRule_alter_table_compact& node, TAlterTableParameters& params);
    bool AlterTableAlterColumnSetDefault(const TRule_alter_table_alter_column_set_default& node, TAlterTableParameters& params);
    bool AlterTableAlterColumnDropDefault(const TRule_alter_table_alter_column_drop_default& node, TAlterTableParameters& params);
    bool AlterTableAlterColumnSetEncoding(const TRule_alter_table_alter_column_set_encoding& node, TAlterTableParameters& params);

    TNodePtr Build(const TRule_delete_stmt& stmt);

    TNodePtr Build(const TRule_update_stmt& stmt);
    TSourcePtr Build(const TRule_set_clause_choice& stmt);
    bool FillSetClause(const TRule_set_clause& node, TVector<TString>& targetList, TVector<TNodePtr>& values);
    TSourcePtr Build(const TRule_set_clause_list& stmt);
    TSourcePtr Build(const TRule_multiple_column_assignment& stmt);

    const bool TopLevel_;
    const bool AllowTopLevelPragmas_;
    bool HasSqlStatements_ = false;
};

bool IsYqlSelectCompatiblePragma(TStringBuf prefix, TStringBuf pragma);

bool AcceptsSqlProjectSetting(const NYql::TProjectSettings::TPragma& pragma);

void EnumeratePragmas(std::function<void(std::string_view)> callback);
void EnumerateStmtContexts(std::function<void(std::string_view)> callback);

} // namespace NSQLTranslationV1
