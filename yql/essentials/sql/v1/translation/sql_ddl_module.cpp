#include "sql_ddl_module.h"

#include "object_processing.h"

#include <yql/essentials/parser/proto_ast/gen/v1_proto_split_antlr4/SQLv1Antlr4Parser.pb.main.h>
#include <yql/essentials/utils/yql_paths.h>

#include <util/string/ascii.h>

namespace NSQLTranslationV1 {

namespace {

constexpr TStringBuf SourceTable = "source_table";
constexpr TStringBuf DataSource = "data_source";
constexpr TStringBuf ObjectKey = "object_key";

} // namespace

TMaybe<TDeferredAtom> TModuleTranslation::ModulePath(const TRule_object_ref& ref, TObjectOperatorContext& context) {
    auto path = ParseObjectPath(ref, context);
    if (path && context.ServiceId != KikimrProviderName) {
        Ctx_.Error(ref) << "CREATE/DROP MODULE is supported only for YDB";
        return Nothing();
    }
    return path;
}

bool TModuleTranslation::AddSetting(const TRule_table_settings_entry& entry, TObjectFeatureNode& features) {
    const auto id = IdEx(entry.GetRule_an_id1(), *this);
    if (Ctx_.HasPendingErrors) {
        return false;
    }

    const auto name = to_lower(id.Name);
    if (name == SourceTable || name == DataSource || name == ObjectKey) {
        Ctx_.Error(id.Pos) << "Module source must be specified in FROM";
        return false;
    }

    auto [feature, inserted] = features.AddFeature(name, id.Pos);
    if (!inserted) {
        Ctx_.Error(id.Pos) << "Duplicate CREATE MODULE setting: " << id.Name;
        return false;
    }
    TDeferredAtom value;
    if (!StoreString(entry.GetRule_table_setting_value3(), value, Ctx_, id.Name)) {
        return false;
    }
    feature = value.Build();
    return true;
}

TNodePtr TModuleTranslation::Build(const TRule_create_module_stmt& node) {
    TObjectOperatorContext context(Ctx_.Scoped);
    auto module = ModulePath(node.GetRule_object_ref3(), context);
    if (!module) {
        return {};
    }

    const auto pos = Ctx_.Position(node);
    TObjectFeatureNodePtr features = new TObjectFeatureNode(pos);
    const auto& source = node.GetRule_module_source5();
    const auto name = IdEx(source.GetRule_an_id_or_type1(), *this);
    if (Ctx_.HasPendingErrors) {
        return {};
    }

    const auto path = BuildTablePath(Ctx_.GetPrefixPath(context.ServiceId, context.Cluster), name.Name);
    if (source.HasBlock2()) {
        const auto key = IdEx(source.GetBlock2().GetRule_an_id_or_type2(), *this);
        if (Ctx_.HasPendingErrors) {
            return {};
        }

        features->AddFeature(DataSource, name.Pos).first = BuildQuotedAtom(name.Pos, path);
        features->AddFeature(ObjectKey, key.Pos).first = BuildQuotedAtom(key.Pos, key.Name);
    } else {
        features->AddFeature(SourceTable, name.Pos).first = BuildQuotedAtom(name.Pos, path);
    }

    const auto& settings = node.GetRule_with_table_settings6();
    if (!AddSetting(settings.GetRule_table_settings_entry3(), *features)) {
        return {};
    }
    for (const auto& block : settings.GetBlock4()) {
        if (!AddSetting(block.GetRule_table_settings_entry2(), *features)) {
            return {};
        }
    }

    return BuildCreateObjectOperation(pos, *module, "MODULE", /*existingOk=*/false, /*replaceIfExists=*/false, features, context);
}

TNodePtr TModuleTranslation::Build(const TRule_drop_module_stmt& node) {
    TObjectOperatorContext context(Ctx_.Scoped);
    auto module = ModulePath(node.GetRule_object_ref3(), context);
    if (!module) {
        return {};
    }
    return BuildDropObjectOperation(Ctx_.Position(node), *module, "MODULE", /*missingOk=*/false, {}, context);
}

} // namespace NSQLTranslationV1
