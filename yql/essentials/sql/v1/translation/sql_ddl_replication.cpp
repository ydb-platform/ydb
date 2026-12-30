#include "sql_ddl_replication.h"

#include "object_processing.h"
#include "secret_settings.h"
#include "sql_expression.h"

#include <yql/essentials/utils/yql_paths.h>

namespace NSQLTranslationV1 {

namespace {

enum class EReplicationAction {
    Create,
    Alter,
};

bool AsyncReplicationSettingsEntry(std::map<TString, TNodePtr>& out,
                                   const TRule_replication_settings_entry& in, TSqlExpression& ctx, EReplicationAction action)
{
    const auto key = IdEx(in.GetRule_an_id1(), ctx);
    const auto valuePos = ctx.Context().Position(in.GetRule_expr3());
    TNodePtr value = Unwrap(ctx.Build(in.GetRule_expr3()));

    if (!value) {
        ctx.Context().Error(valuePos) << "Invalid replication setting: " << key.Name;
        return false;
    }

    static const TSet<TString> ConfigSettings = [] {
        TSet<TString> settings = {
            "connection_string",
            "endpoint",
            "database",
            "token",
            "user",
            "password",
            "service_account_id",
            "initial_token",
            "resource_id",
            "ca_cert",
        };
        for (const auto& names : REPLICATION_AND_TRANSFER_SECRETS_SETTINGS) {
            settings.insert(names.Name);
            settings.insert(names.Path);
        }

        return settings;
    }();

    static const TSet<TString> ModeSettings = {
        "consistency_level",
        "commit_interval",
        "initial_scan",
        "consumer",
        "bootstrap",
        "bootstrap_storage",
        "bootstrap_prefix",
        "availability_period",
    };

    static const TSet<TString> StateSettings = {
        "state",
        "failover_mode",
    };

    const auto keyName = to_lower(key.Name);
    if (!ConfigSettings.contains(keyName) && !ModeSettings.contains(keyName) && !StateSettings.contains(keyName)) {
        ctx.Context().Error(key.Pos) << "Unknown replication setting: " << key.Name;
        return false;
    }

    if (action == EReplicationAction::Create && StateSettings.contains(keyName)) {
        ctx.Context().Error(key.Pos) << key.Name << " is not supported in CREATE";
        return false;
    }

    if (action == EReplicationAction::Alter && ModeSettings.contains(keyName)) {
        ctx.Context().Error(key.Pos) << key.Name << " is not supported in ALTER";
        return false;
    }

    if (keyName == "availability_period") {
        if (value->GetOpName() != "Interval") {
            if (!value->IsLiteral() || value->GetLiteralType() != "String") {
                ctx.Context().Error(valuePos) << "UNLIMITED or a literal of Interval type is expected for " << key.Name;
                return false;
            }
            if (to_lower(value->GetLiteralValue()) != "unlimited") {
                ctx.Context().Error(valuePos) << "Unknown availability period: " << value->GetLiteralValue();
                return false;
            }
        }
    } else if (keyName == "commit_interval") {
        if (value->GetOpName() != "Interval") {
            ctx.Context().Error(valuePos) << "Literal of Interval type is expected for " << key.Name;
            return false;
        }
    } else if (keyName == "initial_scan") {
        if (!value->IsLiteral() || value->GetLiteralType() != "Bool") {
            ctx.Context().Error(valuePos) << "Literal of Bool type is expected for " << key.Name;
            return false;
        }
    } else if (keyName == "consumer") {
        if (!value->IsLiteral() || value->GetLiteralType() != "String" || value->GetLiteralValue().empty()) {
            ctx.Context().Error(valuePos) << "Non-empty literal of String type is expected for " << key.Name;
            return false;
        }
    } else if (action == EReplicationAction::Alter && keyName == "initial_token_secret_path") {
        if (!ValidateAlterInitialTokenSecretPath(ctx.Context(), valuePos, ESecretSettingOwner::AsyncReplication, key.Name, value, out)) {
            return false;
        }
    } else {
        if (!value->IsLiteral() || value->GetLiteralType() != "String") {
            ctx.Context().Error(valuePos) << "Literal of String type is expected for " << key.Name;
            return false;
        }
    }

    if (!out.emplace(keyName, value).second) {
        ctx.Context().Error(key.Pos) << "Duplicate replication setting: " << key.Name;
    }

    return true;
}

bool AsyncReplicationSettings(std::map<TString, TNodePtr>& out,
                              const TRule_replication_settings& in, TSqlExpression& ctx, EReplicationAction action,
                              TStringBuf tablePathPrefix)
{
    if (!AsyncReplicationSettingsEntry(out, in.GetRule_replication_settings_entry1(), ctx, action)) {
        return false;
    }

    for (const auto& block : in.GetBlock2()) {
        if (!AsyncReplicationSettingsEntry(out, block.GetRule_replication_settings_entry2(), ctx, action)) {
            return false;
        }
    }

    return VerifyAndAdjustSecretSettings(out, ctx.Context(), REPLICATION_AND_TRANSFER_SECRETS_SETTINGS, tablePathPrefix);
}

} // namespace

bool TReplicationTranslation::ParseCluster(const TRule_object_ref& ref, TObjectOperatorContext& context) {
    return !ref.HasBlock1() || ClusterExpr(ref.GetBlock1().GetRule_cluster_expr1(), /*allowWildcard=*/false, context.ServiceId, context.Cluster);
}

TNodePtr TReplicationTranslation::Build(const TRule_create_replication_stmt& node) {
    TObjectOperatorContext context(Ctx_.Scoped);
    const auto& ref = node.GetRule_object_ref4();
    if (!ParseCluster(ref, context)) {
        return {};
    }
    const auto prefixPath = Ctx_.GetPrefixPath(context.ServiceId, context.Cluster);

    std::vector<std::pair<TString, TString>> targets;
    auto addTarget = [&](const TRule_replication_target& target) {
        const TString remote = Id(target.GetRule_object_ref1().GetRule_id_or_at2(), *this).second;
        const TString local = Id(target.GetRule_object_ref3().GetRule_id_or_at2(), *this).second;
        targets.emplace_back(remote, BuildTablePath(prefixPath, local));
    };
    addTarget(node.GetRule_replication_target6());
    for (const auto& block : node.GetBlock7()) {
        addTarget(block.GetRule_replication_target2());
    }

    std::map<TString, TNodePtr> settings;
    TSqlExpression expr(*this);
    if (!AsyncReplicationSettings(settings, node.GetRule_replication_settings10(), expr, EReplicationAction::Create, prefixPath)) {
        return {};
    }

    const TString id = Id(ref.GetRule_id_or_at2(), *this).second;
    return BuildCreateAsyncReplication(Ctx_.Position(node), BuildTablePath(prefixPath, id), std::move(targets), std::move(settings), context);
}

TNodePtr TReplicationTranslation::Build(const TRule_alter_replication_stmt& node) {
    TObjectOperatorContext context(Ctx_.Scoped);
    const auto& ref = node.GetRule_object_ref4();
    if (!ParseCluster(ref, context)) {
        return {};
    }
    const auto prefixPath = Ctx_.GetPrefixPath(context.ServiceId, context.Cluster);

    std::map<TString, TNodePtr> settings;
    TSqlExpression expr(*this);
    auto alterAction = [&](const TRule_alter_replication_action& action) {
        const auto& set = action.GetRule_alter_replication_set_setting1();
        return AsyncReplicationSettings(settings, set.GetRule_replication_settings3(), expr, EReplicationAction::Alter, prefixPath);
    };
    if (!alterAction(node.GetRule_alter_replication_action5())) {
        return {};
    }
    for (const auto& block : node.GetBlock6()) {
        if (!alterAction(block.GetRule_alter_replication_action2())) {
            return {};
        }
    }

    const TString id = Id(ref.GetRule_id_or_at2(), *this).second;
    return BuildAlterAsyncReplication(Ctx_.Position(node), BuildTablePath(prefixPath, id), std::move(settings), context);
}

TNodePtr TReplicationTranslation::Build(const TRule_drop_replication_stmt& node) {
    TObjectOperatorContext context(Ctx_.Scoped);
    const auto& ref = node.GetRule_object_ref4();
    if (!ParseCluster(ref, context)) {
        return {};
    }

    const TString id = Id(ref.GetRule_id_or_at2(), *this).second;
    TString mode = "drop";
    if (node.HasBlock5()) {
        mode += "Cascade";
    }
    if (node.HasBlock6()) {
        mode += "Force";
    }
    return BuildDropAsyncReplication(Ctx_.Position(node), BuildTablePath(Ctx_.GetPrefixPath(context.ServiceId, context.Cluster), id), mode, context);
}

} // namespace NSQLTranslationV1
