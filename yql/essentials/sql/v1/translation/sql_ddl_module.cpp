#include "sql_ddl_module.h"

#include "object_processing.h"

#include <yql/essentials/parser/proto_ast/gen/v1_proto_split_antlr4/SQLv1Antlr4Parser.pb.main.h>
#include <yql/essentials/utils/yql_paths.h>

namespace NSQLTranslationV1 {

TMaybe<TDeferredAtom> TModuleTranslation::ModulePath(const TRule_object_ref& ref, TObjectOperatorContext& context) {
    auto path = ParseObjectPath(ref, context);
    if (path && context.ServiceId != KikimrProviderName) {
        Ctx_.Error(ref) << "CREATE/DROP MODULE is supported only for YDB";
        return Nothing();
    }
    return path;
}

TNodePtr TModuleTranslation::Build(const TRule_create_module_stmt& node) {
    TObjectOperatorContext context(Ctx_.Scoped);
    auto module = ModulePath(node.GetRule_object_ref3(), context);
    if (!module) {
        return {};
    }

    const auto& typeToken = node.GetToken8();
    const auto typePos = Ctx_.TokenPosition(typeToken);
    const auto type = StringContent(Ctx_, typePos, Ctx_.Token(typeToken));
    if (!type) {
        return {};
    }
    if (type->Content != "wasm" || type->PgType ||
        (type->Type != NUdf::EDataSlot::String && type->Type != NUdf::EDataSlot::Utf8)) {
        Ctx_.Error(typePos) << "Unsupported module type, expected 'wasm'";
        return {};
    }

    const auto& source = node.GetRule_module_source11();
    const auto name = IdEx(source.GetRule_id_or_type1(), *this);
    const auto path = BuildTablePath(Ctx_.GetPrefixPath(context.ServiceId, context.Cluster), name.Name);
    std::map<TString, TDeferredAtom> features;
    features.emplace("type", TDeferredAtom(typePos, type->Content));
    if (source.HasBlock2()) {
        const auto key = IdEx(source.GetBlock2().GetRule_id_or_type2(), *this);
        features.emplace("data_source", TDeferredAtom(name.Pos, path));
        features.emplace("object_key", TDeferredAtom(key.Pos, key.Name));
    } else {
        features.emplace("source_table", TDeferredAtom(name.Pos, path));
    }

    const auto pos = Ctx_.Position(node);
    return BuildCreateObjectOperation(pos, *module, "MODULE", /*existingOk=*/false, /*replaceIfExists=*/false,
                                      new TObjectFeatureNode(pos, features), context);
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
