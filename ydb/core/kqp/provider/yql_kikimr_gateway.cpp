#include "yql_kikimr_gateway.h"

#include <ydb/library/yql/providers/common/db_id_async_resolver/database_type.h>

#include <util/string/cast.h>

#include <yql/essentials/public/issue/yql_issue_message.h>
#include <yql/essentials/providers/common/proto/gateways_config.pb.h>
#include <yql/essentials/providers/common/structured_token/yql_token_builder.h>
#include <yql/essentials/parser/pg_wrapper/interface/type_desc.h>
#include <yql/essentials/utils/yql_panic.h>
#include <yql/essentials/minikql/mkql_node.h>
#include <yql/essentials/minikql/mkql_string_util.h>
#include <ydb/core/base/path.h>
#include <ydb/core/base/table_index.h>
#include <ydb/core/kqp/gateway/utils/scheme_helpers.h>
#include <ydb/core/protos/replication.pb.h>
#include <ydb/core/scheme/scheme_type_info.h>

#include <util/string/split.h>
#include <util/string/strip.h>

namespace NYql {

using namespace NThreading;
using namespace NKikimr::NMiniKQL;
using namespace NUdf;

void TExternalSourceAuth::InitSecretValues(const std::vector<TString>& secretValues) {
    Y_ENSURE(std::holds_alternative<std::monostate>(SecretValue),
        "TExternalSourceAuth: secret values can only be set once");
    SecretValue = TValueLess{};
    switch (Config.identity_case()) {
        case NKikimrSchemeOp::TAuth::kServiceAccount: {
            if (secretValues.size() != 1) {
                throw yexception() << "Service account auth contains invalid count of secrets: " << secretValues.size() << " instead of 1";
            }
            if (Config.GetServiceAccount().GetId().empty()) {
                throw yexception() << "Service account auth requires non-empty SERVICE_ACCOUNT_ID";
            }
            if (secretValues[0].empty()) {
                throw yexception() << "Service account auth requires non-empty value for the secret referenced by SERVICE_ACCOUNT_SECRET_NAME";
            }
            SecretValue = TServiceAccountSecret{secretValues[0]};
            return;
        }

        case NKikimrSchemeOp::TAuth::kIam: {
            // SERVICE_ACCOUNT_ID and RESOURCE_ID are not user-provided here:
            // RESOURCE_ID is auto-resolved from the database's cloud_id at CREATE
            // time, and post-creation INITIAL_TOKEN_SECRET is not resolved into
            // SecretValues. Emptiness of these fields/secret list is therefore an
            // internal-contract violation and not an actionable BAD_REQUEST.
            return;
        }

        case NKikimrSchemeOp::TAuth::kNone: {
            if (secretValues.size() != 0) {
                throw yexception() << "None auth contains invalid count of secrets: " << secretValues.size() << " instead of 0";
            }
            return;
        }

        case NKikimrSchemeOp::TAuth::kBasic: {
            if (secretValues.size() != 1) {
                throw yexception() << "Basic auth contains invalid count of secrets: " << secretValues.size() << " instead of 1";
            }
            if (Config.GetBasic().GetLogin().empty()) {
                throw yexception() << "Basic auth requires non-empty LOGIN";
            }
            SecretValue = TBasicSecret{secretValues[0]};
            return;
        }

        case NKikimrSchemeOp::TAuth::kMdbBasic: {
            if (secretValues.size() != 2) {
                throw yexception() << "Mdb basic auth contains invalid count of secrets: " << secretValues.size() << " instead of 2";
            }
            if (Config.GetMdbBasic().GetServiceAccountId().empty()) {
                throw yexception() << "Mdb basic auth requires non-empty SERVICE_ACCOUNT_ID";
            }
            if (Config.GetMdbBasic().GetLogin().empty()) {
                throw yexception() << "Mdb basic auth requires non-empty LOGIN";
            }
            if (secretValues[0].empty()) {
                throw yexception() << "Mdb basic auth requires non-empty value for the secret referenced by SERVICE_ACCOUNT_SECRET_NAME";
            }
            if (secretValues[1].empty()) {
                throw yexception() << "Mdb basic auth requires non-empty value for the secret referenced by PASSWORD_SECRET_NAME";
            }
            SecretValue = TMdbBasicSecrets{secretValues[0], secretValues[1]};
            return;
        }

        case NKikimrSchemeOp::TAuth::kAws: {
            if (secretValues.size() != 2) {
                throw yexception() << "Aws auth contains invalid count of secrets: " << secretValues.size() << " instead of 2";
            }
            if (secretValues[0].empty()) {
                throw yexception() << "AWS auth requires non-empty value for the secret referenced by AWS_ACCESS_KEY_ID_SECRET_NAME";
            }
            if (secretValues[1].empty()) {
                throw yexception() << "AWS auth requires non-empty value for the secret referenced by AWS_SECRET_ACCESS_KEY_SECRET_NAME";
            }
            SecretValue = TAwsSecrets{secretValues[0], secretValues[1]};
            return;
        }

        case NKikimrSchemeOp::TAuth::kToken: {
            if (secretValues.size() != 1) {
                throw yexception() << "Token auth contains invalid count of secrets: " << secretValues.size() << " instead of 1";
            }
            if (secretValues[0].empty()) {
                throw yexception() << "Token auth requires non-empty value for the secret referenced by TOKEN_SECRET_NAME";
            }
            SecretValue = TTokenSecret{secretValues[0]};
            return;
        }

        case NKikimrSchemeOp::TAuth::IDENTITY_NOT_SET: {
            throw yexception() << "identity case is not specified in case of update external data source secrets";
        }
    }
    throw yexception() << "unknown auth method";
}

THashMap<TString, TString> TExternalSourceAuth::BuildAuthProperties() const {
    THashMap<TString, TString> properties;
    switch (Config.identity_case()) {
        case NKikimrSchemeOp::TAuth::kServiceAccount:
            properties["authMethod"] = "SERVICE_ACCOUNT";
            properties["serviceAccountId"] = Config.GetServiceAccount().GetId();
            properties["serviceAccountIdSignature"] = GetSecretValue<TServiceAccountSecret>().Signature;
            properties["serviceAccountIdSignatureReference"] = Config.GetServiceAccount().GetSecretName();
            return properties;

        case NKikimrSchemeOp::TAuth::kNone:
            properties["authMethod"] = "NONE";
            return properties;

        case NKikimrSchemeOp::TAuth::kBasic:
            properties["authMethod"] = "BASIC";
            properties["login"] = Config.GetBasic().GetLogin();
            properties["password"] = GetSecretValue<TBasicSecret>().Password;
            properties["passwordReference"] = Config.GetBasic().GetPasswordSecretName();
            return properties;

        case NKikimrSchemeOp::TAuth::kMdbBasic:
            properties["authMethod"] = "MDB_BASIC";
            properties["serviceAccountId"] = Config.GetMdbBasic().GetServiceAccountId();
            properties["serviceAccountIdSignature"] = GetSecretValue<TMdbBasicSecrets>().Signature;
            properties["serviceAccountIdSignatureReference"] = Config.GetMdbBasic().GetServiceAccountSecretName();

            properties["login"] = Config.GetMdbBasic().GetLogin();
            properties["password"] = GetSecretValue<TMdbBasicSecrets>().Password;
            properties["passwordReference"] = Config.GetMdbBasic().GetPasswordSecretName();
            return properties;

        case NKikimrSchemeOp::TAuth::kAws:
            properties["authMethod"] = "AWS";
            properties["awsAccessKeyId"] = GetSecretValue<TAwsSecrets>().AccessKeyId;
            properties["awsAccessKeyIdReference"] = Config.GetAws().GetAwsAccessKeyIdSecretName();
            properties["awsSecretAccessKey"] = GetSecretValue<TAwsSecrets>().SecretAccessKey;
            properties["awsSecretAccessKeyReference"] = Config.GetAws().GetAwsSecretAccessKeySecretName();
            properties["awsRegion"] = Config.GetAws().GetAwsRegion();
            return properties;

        case NKikimrSchemeOp::TAuth::kToken:
            properties["authMethod"] = "TOKEN";
            properties["token"] = GetSecretValue<TTokenSecret>().Token;
            properties["tokenReference"] = Config.GetToken().GetTokenSecretName();
            return properties;

        case NKikimrSchemeOp::TAuth::kIam:
            properties["authMethod"] = "IAM";
            properties["iamServiceAccountId"] = Config.GetIam().GetServiceAccountId();
            properties["iamResourceId"] = Config.GetIam().GetResourceId();
            return properties;

        case NKikimrSchemeOp::TAuth::IDENTITY_NOT_SET:
            throw yexception() << "Identity case is not specified";
    }
}

TString TExternalSourceAuth::ComposeStructuredTokenJson() const {
    switch (Config.identity_case()) {
        case NKikimrSchemeOp::TAuth::kNone:
            return ComposeStructuredTokenJsonForServiceAccount("", "", "");

        case NKikimrSchemeOp::TAuth::kBasic:
            return ComposeStructuredTokenJsonForBasicAuthWithSecret(
                Config.GetBasic().GetLogin(),
                Config.GetBasic().GetPasswordSecretName(),
                GetSecretValue<TBasicSecret>().Password);

        case NKikimrSchemeOp::TAuth::kMdbBasic:
            return ComposeStructuredTokenJsonForBasicAuthWithSecret(
                Config.GetMdbBasic().GetLogin(),
                Config.GetMdbBasic().GetPasswordSecretName(),
                GetSecretValue<TMdbBasicSecrets>().Password);

        case NKikimrSchemeOp::TAuth::kServiceAccount:
            return ComposeStructuredTokenJsonForServiceAccountWithSecret(
                Config.GetServiceAccount().GetId(),
                Config.GetServiceAccount().GetSecretName(),
                GetSecretValue<TServiceAccountSecret>().Signature);

        case NKikimrSchemeOp::TAuth::kToken:
            return ComposeStructuredTokenJsonForTokenAuthWithSecret(
                Config.GetToken().GetTokenSecretName(),
                GetSecretValue<TTokenSecret>().Token);

        case NKikimrSchemeOp::TAuth::kIam:
            return ComposeStructuredTokenJsonForIamAuth(
                Config.GetIam().GetServiceAccountId(),
                Config.GetIam().GetResourceId());

        case NKikimrSchemeOp::TAuth::kAws:
            throw yexception() << "Unhandled auth method: Aws";

        case NKikimrSchemeOp::TAuth::IDENTITY_NOT_SET:
            throw yexception() << "Unhandled auth method: unset";
    }
    throw yexception() << "Unhandled auth method: unknown";
}

NKikimr::NExternalSource::TAuth TExternalSourceAuth::MakeExternalSourceAuth() const {
    switch (Config.identity_case()) {
    case NKikimrSchemeOp::TAuth::IDENTITY_NOT_SET:
    case NKikimrSchemeOp::TAuth::kNone:
        return NKikimr::NExternalSource::NAuth::MakeNone();
    case NKikimrSchemeOp::TAuth::kServiceAccount:
        return NKikimr::NExternalSource::NAuth::MakeServiceAccount(
            Config.GetServiceAccount().GetId(), GetSecretValue<TServiceAccountSecret>().Signature);
    case NKikimrSchemeOp::TAuth::kAws:
        return NKikimr::NExternalSource::NAuth::MakeAws(GetSecretValue<TAwsSecrets>().AccessKeyId, GetSecretValue<TAwsSecrets>().SecretAccessKey, Config.GetAws().GetAwsRegion());
    case NKikimrSchemeOp::TAuth::kIam:
        return NKikimr::NExternalSource::NAuth::MakeIamImpersonate(
            Config.GetIam().GetServiceAccountId(), Config.GetIam().GetResourceId());
    case NKikimrSchemeOp::TAuth::kBasic:
    case NKikimrSchemeOp::TAuth::kMdbBasic:
    case NKikimrSchemeOp::TAuth::kToken:
        Y_ABORT("Unimplemented external source auth: %d", Config.identity_case());
        break;
    }
    Y_UNREACHABLE();
}

TExternalDataSource::TExternalDataSource(
    const NKikimrSchemeOp::TExternalDataSourceDescription& description,
    const TString& dataSourcePath)
    : DatabaseType(DatabaseTypeFromString(description.GetSourceType()))
    , Location(description.GetLocation())
    , Installation(description.GetInstallation())
    , DataSourcePath(dataSourcePath)
    , Auth(description.GetAuth())
    , Properties(description.GetProperties())
{
    Y_ENSURE(!description.GetSourceType().empty(), "TExternalDataSource: Type is required");
    Y_ENSURE(!IsYdb() || !Auth.IsAws(), "TExternalDataSource: YDB sources do not support AWS auth");
}

TExternalDataSource TExternalDataSource::CreateFromDescription(
    const NKikimrSchemeOp::TExternalDataSourceDescription& description,
    const TString& dataSourcePath,
    EKind kind)
{
    auto source = TExternalDataSource(description, dataSourcePath);
    if (kind != EKind::Unknown) {
        source.InitObjectKind(kind);
    }
    return source;
}

TExternalDataSource TExternalDataSource::CreateForLocalTopic(const TString& cluster,
    const TString& database, const TString& transientToken)
{
    NKikimrSchemeOp::TExternalDataSourceDescription description;
    description.SetSourceType(ToString(EDatabaseType::Ydb));
    description.MutableAuth()->MutableNone();
    (*description.MutableProperties()->mutable_properties())["database_name"] = database;
    if (!transientToken.empty()) {
        (*description.MutableProperties()->mutable_properties())["transient_token"] = transientToken;
    }
    return CreateFromDescription(description, cluster, EKind::MessageStream);
}

void TExternalDataSource::ApplyInferredMetadata(const TString& type, const TString& dataSourcePath) {
    TExternalDataSource updated = *this;
    updated.DatabaseType = DatabaseTypeFromString(type);
    if (updated.Kind == EKind::Unknown) {
        updated.Kind = EKind::Table;
    }
    updated.DataSourcePath = dataSourcePath;
    Y_ENSURE(updated.DatabaseType, "TExternalDataSource: unknown source type: " << type);
    Y_ENSURE(!updated.IsYdb() || !updated.Auth.IsAws(), "TExternalDataSource: YDB sources do not support AWS auth");
    *this = std::move(updated);
}

void TExternalDataSource::InitObjectKind(EKind kind) {
    const bool isYt = DatabaseType == EDatabaseType::YT;
    Y_ENSURE((IsYdb() || isYt) && Kind == EKind::Unknown,
        "TExternalDataSource: only an unresolved Ydb or YT source can initialize object kind");
    Y_ENSURE(kind == EKind::Table || kind == EKind::MessageStream,
        "TExternalDataSource: object kind does not match the connection type");
    Kind = kind;
}

TString TExternalDataSource::GetProviderName(const NKikimr::NExternalSource::IExternalSourceFactory::TPtr& externalSourceFactory) const {
    YQL_ENSURE(externalSourceFactory, "External source factory is null");
    if (IsMessageStream()) {
        YQL_ENSURE(IsYdb() || DatabaseType == EDatabaseType::YT,
            "A message stream must use a Ydb or YT connection");
        return IsYdb() ? TString{NYql::PqProviderName} : TString{NYql::YtProviderName};
    }
    YQL_ENSURE(DatabaseType, "Unknown source type for external data source \"" << DataSourcePath << "\"");
    return externalSourceFactory->GetOrCreate(*DatabaseType)->GetName();
}

bool TExternalDataSource::IsYdb() const {
    return DatabaseType == EDatabaseType::Ydb;
}

bool TExternalDataSource::IsMessageStream() const {
    return Kind == EKind::MessageStream;
}

TString TExternalDataSource::GetDatabaseName() const {
    const auto& properties = Properties.GetProperties();
    const auto it = properties.find("database_name");
    return it != properties.end() ? it->second : TString();
}

bool TExternalDataSource::IsTlsEnabled() const {
    const auto& properties = Properties.GetProperties();
    const auto it = properties.find("use_tls");
    if (it == properties.end()) {
        return false;
    }
    TString value = it->second;
    value.to_lower();
    return value == "true";
}

THashMap<TString, TString> TExternalDataSource::BuildConnectorProperties() const {
    THashMap<TString, TString> properties;
    properties["location"] = Location;
    properties["installation"] = Installation;
    properties["source_type"] = ToStringDatabaseType(DatabaseType);

    properties.insert(Properties.GetProperties().begin(), Properties.GetProperties().end());

    auto authProperties = Auth.BuildAuthProperties();
    for (const auto& [key, value] : authProperties) {
        properties[key] = value;
    }
    return properties;
}

NKikimr::NExternalSource::TMetadata TExternalDataSource::MakeExternalSourceMetadata() const {
    NKikimr::NExternalSource::TMetadata metadata;
    metadata.DataSourceLocation = Location;
    metadata.DataSourcePath = DataSourcePath;
    metadata.Type = ToStringDatabaseType(DatabaseType);
    metadata.Auth = Auth.MakeExternalSourceAuth();
    return metadata;
}

TExternalTable TExternalTable::CreateFromDescription(const NKikimrSchemeOp::TExternalTableDescription& description)
{
    TExternalTable table;
    table.State = TUnresolved{DatabaseTypeFromString(description.GetSourceType()), description.GetDataSourcePath()};
    table.Location = description.GetLocation();
    table.Content = description.GetContent();
    Y_ENSURE(!description.GetSourceType().empty(), "TExternalTable: Type is required");
    return table;
}

void TExternalTable::InitExternalDataSource(const TKikimrTableMetadataPtr& metadata) {
    Y_ENSURE(std::holds_alternative<TUnresolved>(State), "TExternalTable: already initialized");
    Y_ENSURE(metadata && metadata->IsExternalDataSource(), "TExternalTable: underlying data source metadata is required");
    const auto& dataSource = metadata->ExternalDataSource();
    const auto& unresolved = std::get<TUnresolved>(State);
    Y_ENSURE(unresolved.DatabaseType == dataSource.GetDatabaseType(),
        "TExternalTable: type mismatch, expected: " << ToStringDatabaseType(unresolved.DatabaseType, "<unknown>")
        << ", but underlying external data source has type: " << ToStringDatabaseType(dataSource.GetDatabaseType(), "<unknown>"));
    State = TResolved{metadata};
}

const TExternalDataSource& TExternalTable::GetUnderlyingDataSource() const {
    return GetUnderlyingDataSourceMetadata()->ExternalDataSource();
}

static void CreateDirs(std::shared_ptr<TVector<TString>> partsHolder, size_t index,
    TPromise<IKikimrGateway::TGenericResult>& promise, IKikimrGateway::TCreateDirFunc createDir)
{
    auto partPromise = NewPromise<IKikimrGateway::TGenericResult>();
    auto& parts = *partsHolder;

    partPromise.GetFuture().Apply(
        [partsHolder, index, promise, createDir](const TFuture<IKikimrGateway::TGenericResult>& future) mutable {
            auto& result = future.GetValue();
            if (index == partsHolder->size() - 1) {
                promise.SetValue(result);
                return;
            }

            if (!result.Success() && result.Status() != TIssuesIds::KIKIMR_ACCESS_DENIED) {
                promise.SetValue(result);
                return;
            }

            CreateDirs(partsHolder, index + 1, promise, createDir);
        });

    TString basePath = NKikimr::CombinePath(parts.begin(), parts.begin() + index);

    createDir(basePath, parts[index], partPromise);
}

TKikimrPathId TKikimrPathId::Parse(const TStringBuf& str) {
    TStringBuf ownerStr;
    TStringBuf idStr;
    YQL_ENSURE(str.TrySplit(':', ownerStr, idStr));

    return TKikimrPathId(FromString<ui64>(ownerStr), FromString<ui64>(idStr));
}

void TReplicationSettings::TOAuthToken::Serialize(NKikimrReplication::TOAuthToken& proto) const {
    if (Token) {
        proto.SetToken(Token);
    }
    if (TokenSecretName) {
        proto.SetTokenSecretName(TokenSecretName);
    }
}

void TReplicationSettings::TStaticCredentials::Serialize(NKikimrReplication::TStaticCredentials& proto) const {
    if (UserName) {
        proto.SetUser(UserName);
    }
    if (Password) {
        proto.SetPassword(Password);
    }
    if (PasswordSecretName) {
        proto.SetPasswordSecretName(PasswordSecretName);
    }
}

void TReplicationSettings::TIamCredentials::Serialize(NKikimrReplication::TIamCredentials& proto) const {
    InitialToken.Serialize(*proto.MutableInitialToken());
    if (ServiceAccountId) {
        proto.SetServiceAccountId(ServiceAccountId);
    }
    if (ResourceId) {
        proto.SetResourceId(ResourceId);
    }
}

void TReplicationSettings::TGlobalConsistency::Serialize(NKikimrReplication::TConsistencySettings_TGlobalConsistency& proto) const {
    if (CommitInterval) {
        proto.SetCommitIntervalMilliSeconds(CommitInterval.MilliSeconds());
    }
}

TFuture<IKikimrGateway::TGenericResult> IKikimrGateway::CreatePath(const TString& path, TCreateDirFunc createDir) {
    auto partsHolder = std::make_shared<TVector<TString>>(NKikimr::SplitPath(path));
    auto& parts = *partsHolder;

    if (parts.size() < 2) {
        TGenericResult result;
        result.SetSuccess();
        return MakeFuture<TGenericResult>(result);
    }

    auto pathPromise = NewPromise<TGenericResult>();
    CreateDirs(partsHolder, 1, pathPromise, createDir);

    return pathPromise.GetFuture();
}


namespace {

bool ParseTtlTier(const NNodes::TCoNameValueTupleList& node, TTtlSettings::TTier& tier, TString& error) {
    using namespace NNodes;

    std::optional<i64> fromMicros;
    std::optional<i64> toMicros;
    bool hasDelay = false;
    for (const auto& field : node) {
        const auto name = field.Name().Value();
        std::optional<TString>* target = nullptr;
        if (name == "storageName") {
            target = &tier.StorageName;
        } else if (name == "objectKeyPrefix") {
            target = &tier.ObjectKeyPrefix;
        } else if (name == "tierName") {
            target = &tier.TierName;
        } else if (name == "fromMicros" || name == "toMicros") {
            YQL_ENSURE(field.Value().Maybe<TCoInt64>());
            auto& bound = name == "fromMicros" ? fromMicros : toMicros;
            bound = FromString<i64>(field.Value().Cast<TCoInt64>().Literal().Value());
            continue;
        } else if (name == "evictionDelay") {
            YQL_ENSURE(field.Value().Maybe<TCoInterval>());
            const auto value = FromString<i64>(field.Value().Cast<TCoInterval>().Literal().Value());
            if (value < 0) {
                error = "Interval value cannot be negative";
                return false;
            }
            tier.ApplyAfter = TDuration::FromValue(value);
            hasDelay = true;
            continue;
        } else {
            error = TStringBuilder() << "Unknown field: " << name;
            return false;
        }
        YQL_ENSURE(field.Value().Maybe<TCoAtom>());
        *target = field.Value().Cast<TCoAtom>().StringValue();
    }

    if (fromMicros || toMicros) {
        if (!fromMicros || !toMicros || *fromMicros >= *toMicros) {
            error = "RANGE requires both bounds and its lower bound must be less than its upper bound";
            return false;
        }
        if (hasDelay || !tier.TierName) {
            error = "RANGE is supported only for a named tier and cannot be combined with an Interval";
            return false;
        }
        tier.AbsoluteRange = std::make_pair(*fromMicros, *toMicros);
    } else if (!hasDelay) {
        error = "Missing TTL interval or RANGE";
        return false;
    } else if (tier.TierName && tier.ApplyAfter.MicroSecondsOfSecond() != 0) {
        error = "The cooling interval for a named tier must be a whole number of seconds";
        return false;
    }
    if (tier.TierName && tier.TierName->empty()) {
        error = "Missing tier name";
        return false;
    }
    if (tier.TierName && (tier.StorageName || tier.ObjectKeyPrefix)) {
        error = "A TTL action cannot target both a named tier and an external data source";
        return false;
    }
    if (tier.ObjectKeyPrefix && !tier.StorageName) {
        error = "An object key prefix requires an external data source";
        return false;
    }
    return true;
}

} // namespace

bool TTtlSettings::TryParse(const NNodes::TCoNameValueTupleList& node, TTtlSettings& settings, TString& error) {
    using namespace NNodes;

    for (const auto& field : node) {
        auto name = field.Name().Value();
        if (name == "columnName") {
            YQL_ENSURE(field.Value().Maybe<TCoAtom>());
            settings.ColumnName = field.Value().Cast<TCoAtom>().StringValue();
        } else if (name == "tiers") {
            YQL_ENSURE(field.Value().Maybe<TExprList>());
            auto listNode = field.Value().Cast<TExprList>();

            for (size_t i = 0; i < listNode.Size(); ++i) {
                auto tierNode = listNode.Item(i);
                YQL_ENSURE(tierNode.Maybe<TCoNameValueTupleList>());
                TTier tier;
                if (!ParseTtlTier(tierNode.Cast<TCoNameValueTupleList>(), tier, error)) {
                    return false;
                }
                settings.Tiers.push_back(std::move(tier));
            }
        } else if (name == "columnUnit") {
            YQL_ENSURE(field.Value().Maybe<TCoAtom>());
            auto value = field.Value().Cast<TCoAtom>().StringValue();
            if (value == "seconds") {
                settings.ColumnUnit = EUnit::Seconds;
            } else if (value == "milliseconds") {
                settings.ColumnUnit = EUnit::Milliseconds;
            } else if (value == "microseconds") {
                settings.ColumnUnit = EUnit::Microseconds;
            } else if (value == "nanoseconds") {
                settings.ColumnUnit = EUnit::Nanoseconds;
            } else {
                error = TStringBuilder() << "Invalid unit: " << value;
                return false;
            }
        } else {
            error = TStringBuilder() << "Unknown field: " << name;
            return false;
        }
    }

    std::optional<bool> absolute;
    for (const auto& tier : settings.Tiers) {
        if (tier.TierName) {
            const bool isAbsolute = tier.AbsoluteRange.has_value();
            if (absolute && *absolute != isAbsolute) {
                error = "Relative and absolute tiering bounds cannot be mixed in one policy";
                return false;
            }
            absolute = isAbsolute;
        }
    }
    return true;
}

bool TTableSettings::IsSet() const {
    return CompactionPolicy || PartitionBy || AutoPartitioningBySize || UniformPartitions || PartitionAtKeys
        || PartitionSizeMb || AutoPartitioningByLoad || MinPartitions || MaxPartitions || KeyBloomFilter
        || ReadReplicasSettings || TtlSettings || DataSourcePath || Location || ExternalSourceParameters
        || StoreExternalBlobs || ExternalDataChannelsCount || MetricsLevel;
}

EYqlIssueCode YqlStatusFromYdbStatus(ui32 ydbStatus) {
    switch (ydbStatus) {
        case Ydb::StatusIds::SUCCESS:
            return TIssuesIds::SUCCESS;
        case Ydb::StatusIds::BAD_REQUEST:
            return TIssuesIds::KIKIMR_BAD_REQUEST;
        case Ydb::StatusIds::UNAUTHORIZED:
            return TIssuesIds::KIKIMR_ACCESS_DENIED;
        case Ydb::StatusIds::INTERNAL_ERROR:
            return TIssuesIds::DEFAULT_ERROR;
        case Ydb::StatusIds::ABORTED:
            return TIssuesIds::KIKIMR_OPERATION_ABORTED;
        case Ydb::StatusIds::UNAVAILABLE:
            return TIssuesIds::KIKIMR_TEMPORARILY_UNAVAILABLE;
        case Ydb::StatusIds::OVERLOADED:
            return TIssuesIds::KIKIMR_OVERLOADED;
        case Ydb::StatusIds::SCHEME_ERROR:
            return TIssuesIds::KIKIMR_SCHEME_ERROR;
        case Ydb::StatusIds::GENERIC_ERROR:
            return TIssuesIds::DEFAULT_ERROR;
        case Ydb::StatusIds::TIMEOUT:
            return TIssuesIds::KIKIMR_TIMEOUT;
        case Ydb::StatusIds::BAD_SESSION:
            return TIssuesIds::KIKIMR_TOO_MANY_TRANSACTIONS;
        case Ydb::StatusIds::PRECONDITION_FAILED:
            return TIssuesIds::KIKIMR_CONSTRAINT_VIOLATION;
        case Ydb::StatusIds::CANCELLED:
            return TIssuesIds::KIKIMR_OPERATION_CANCELLED;
        case Ydb::StatusIds::UNSUPPORTED:
            return TIssuesIds::KIKIMR_UNSUPPORTED;
        default:
            return TIssuesIds::DEFAULT_ERROR;
    }
}

bool SetColumnType(const TTypeAnnotationNode* typeNode, bool notNull, Ydb::Type& protoType, TString& error) {
    switch (typeNode->GetKind()) {
    case ETypeAnnotationKind::Pg: {
        const auto* pgTypeNode = typeNode->Cast<TPgExprType>();
        const auto& typeId = pgTypeNode->GetId();
        const auto typeDesc = NKikimr::NPg::TypeDescFromPgTypeId(typeId);
        if (typeDesc) {
            Y_ABORT_UNLESS(!notNull, "It is not allowed to create NOT NULL pg columns");
            auto* pg = protoType.mutable_pg_type();
            pg->set_type_name(NKikimr::NPg::PgTypeNameFromTypeDesc(typeDesc));
            pg->set_oid(NKikimr::NPg::PgTypeIdFromTypeDesc(typeDesc));
            pg->set_typlen(0);
            pg->set_typmod(0);
            return true;
        } else {
            error = TStringBuilder() << "Unknown pg type: " << FormatType(pgTypeNode);
            return false;
        }
    }
    case ETypeAnnotationKind::Data: {
        const auto dataTypeNode = typeNode->Cast<TDataExprType>();
        const TStringBuf typeName = dataTypeNode->GetName();
        NUdf::EDataSlot dataSlot = NUdf::GetDataSlot(typeName);
        if (dataSlot == NUdf::EDataSlot::Decimal) {
            auto dataExprTypeNode = typeNode->Cast<TDataExprParamsType>();
            ui32 precision = FromString(dataExprTypeNode->GetParamOne());
            ui32 scale = FromString(dataExprTypeNode->GetParamTwo());
            if (!NKikimr::NScheme::TDecimalType::Validate(precision, scale, error)) {
                return false;
            }
            auto decimal = notNull ? protoType.mutable_decimal_type() :
                protoType.mutable_optional_type()->mutable_item()->mutable_decimal_type();
            decimal->set_precision(precision);
            decimal->set_scale(scale);
        } else {
            auto& primitive = notNull ? protoType : *protoType.mutable_optional_type()->mutable_item();
            auto id = NUdf::GetDataTypeInfo(dataSlot).TypeId;
            primitive.set_type_id(static_cast<Ydb::Type::PrimitiveTypeId>(id));
        }
        return true;
    }
    default: {
        error = TStringBuilder() << "Unexpected node kind: " << typeNode->GetKind();
        return false;
    }
    }
}

bool SetColumnType(const TTypeAnnotationNode* typeNode, bool notNull,
    NKikimrKqp::TKqpColumnMetadataProto& column, TString& error)
{
    Ydb::Type type;
    if (!SetColumnType(typeNode, notNull, type, error)) {
        return false;
    }
    const auto& itemType = type.has_optional_type() ? type.optional_type().item() : type;
    NKikimr::NScheme::TTypeInfoMod typeInfoMod;
    if (!NKikimr::NScheme::TypeInfoFromProto(itemType, typeInfoMod, error)) {
        return false;
    }
    column.SetType(NKikimr::NScheme::TypeName(typeInfoMod.TypeInfo, typeInfoMod.TypeMod));
    const auto columnType = NKikimr::NScheme::ProtoColumnTypeFromTypeInfoMod(typeInfoMod.TypeInfo, typeInfoMod.TypeMod);
    column.SetTypeId(columnType.TypeId);
    if (columnType.TypeInfo) {
        column.MutableTypeInfo()->CopyFrom(*columnType.TypeInfo);
    }
    column.SetNotNull(notNull);
    return true;
}

bool ConvertReadReplicasSettingsToProto(const TString settings, Ydb::Table::ReadReplicasSettings& proto,
    Ydb::StatusIds::StatusCode& code, TString& error)
{
    TVector<TString> azs = StringSplitter(to_lower(settings)).Split(',').SkipEmpty();
    bool wrongFormat = false;
    if (azs) {
        for (const auto& az : azs) {
            TVector<TString> azSettings = StringSplitter(az).Split(':').SkipEmpty();
            if (azSettings.size() != 2) {
                wrongFormat = true;
                break;
            }
            TVector<TString> valueString = StringSplitter(azSettings[1]).Split(' ').SkipEmpty();
            TVector<TString> nameString = StringSplitter(azSettings[0]).Split(' ').SkipEmpty();
            ui64 value;
            if (valueString.size() != 1 || !TryFromString<ui64>(valueString[0], value) || nameString.size() != 1) {
                wrongFormat = true;
                break;
            }
            if ("per_az" == nameString[0]) {
                if (azs.size() != 1) {
                    wrongFormat = true;
                    break;
                }
                proto.set_per_az_read_replicas_count(value);
            } else if ("any_az" == nameString[0]) {
                if (azs.size() != 1) {
                    wrongFormat = true;
                    break;
                }
                proto.set_any_az_read_replicas_count(value);
            } else {
                code = Ydb::StatusIds::UNSUPPORTED;
                error = "Specifying read replicas count for each AZ in cluster is not supported yet";
                return false;
                //auto& clusterReplicasSettings = *proto.mutable_cluster_replicas_settings();
                //auto& azDesc = *clusterReplicasSettings.add_az_read_replicas_settings();
                //azDesc.set_name(nameString[0]);
                //azDesc.set_read_replicas_count(value);
            }
        }
    } else {
        wrongFormat = true;
    }
    if (wrongFormat) {
        code = Ydb::StatusIds::BAD_REQUEST;
        error = TStringBuilder() << "Wrong format for read replicas settings '" << settings
            << "'. It should be one of: "
            << "1) 'PER_AZ:<read_replicas_count>' to set equal read replicas count for every AZ; "
            << "2) 'ANY_AZ:<read_replicas_count>' to set total read replicas count between all AZs; "
//          << "3) '<az1_name>:<read_replicas_count1>, <az2_name>:<read_replicas_count2>, ...' "
            << "to specify read replicas count for each AZ in cluster.";
        return false;
    }
    return true;
}

void ConvertTtlSettingsToProto(const NYql::TTtlSettings& settings, Ydb::Table::TtlSettings& proto) {
    for (const auto& tier : settings.Tiers) {
        auto* outTier = proto.mutable_tiered_ttl()->add_tiers();
        if (tier.AbsoluteRange) {
            auto* expression = outTier->mutable_absolute_time_ranges();
            expression->set_column_name(settings.ColumnName);
            if (settings.ColumnUnit) {
                expression->set_column_unit(static_cast<Ydb::Table::ValueSinceUnixEpochModeSettings::Unit>(*settings.ColumnUnit));
            }
            auto* range = expression->add_ranges();
            range->set_from_micros(tier.AbsoluteRange->first);
            range->set_to_micros(tier.AbsoluteRange->second);
        } else if (!settings.ColumnUnit) {
            auto& expr = *outTier->mutable_date_type_column();
            expr.set_column_name(settings.ColumnName);
            expr.set_expire_after_seconds(tier.ApplyAfter.Seconds());
        } else {
            auto& expr = *outTier->mutable_value_since_unix_epoch();
            expr.set_column_name(settings.ColumnName);
            expr.set_column_unit(static_cast<Ydb::Table::ValueSinceUnixEpochModeSettings::Unit>(*settings.ColumnUnit));
            expr.set_expire_after_seconds(tier.ApplyAfter.Seconds());
        }
        if (tier.TierName) {
            outTier->mutable_move_to_tier()->set_tier_name(*tier.TierName);
        } else if (tier.StorageName) {
            outTier->mutable_evict_to_external_storage()->set_storage(*tier.StorageName);
            if (tier.ObjectKeyPrefix) {
                outTier->mutable_evict_to_external_storage()->set_object_key_prefix(*tier.ObjectKeyPrefix);
            }
        } else {
            outTier->mutable_delete_();
        }
    }
}

bool ParseTablesMetricsLevel(TStringBuf raw, Ydb::Table::MetricsSettings::MetricsLevel& out, TString& error) {
    static constexpr Ydb::Table::MetricsSettings::MetricsLevel numericLevels[] = {
        Ydb::Table::MetricsSettings::METRICS_LEVEL_DATABASE,
        Ydb::Table::MetricsSettings::METRICS_LEVEL_TABLE,
        Ydb::Table::MetricsSettings::METRICS_LEVEL_PARTITION,
    };

    const TString value = to_lower(TString(raw));
    ui64 numericVal = 0;
    if (TryFromString<ui64>(value, numericVal) && numericVal >= 1 && numericVal <= std::size(numericLevels)) {
        out = numericLevels[numericVal - 1];
    } else if (value == "database") {
        out = Ydb::Table::MetricsSettings::METRICS_LEVEL_DATABASE;
    } else if (value == "table") {
        out = Ydb::Table::MetricsSettings::METRICS_LEVEL_TABLE;
    } else if (value == "partition") {
        out = Ydb::Table::MetricsSettings::METRICS_LEVEL_PARTITION;
    } else {
        error = TStringBuilder() << "METRICS_LEVEL is invalid: " << raw;
        return false;
    }

    return true;
}

bool ParseDatabaseTablesMetricsLevel(TStringBuf raw,
    NKikimrSchemeOp::TTableDetailedMetricsSettings::EMetricsLevel& out, TString& error)
{
    Ydb::Table::MetricsSettings::MetricsLevel level;
    if (ParseTablesMetricsLevel(raw, level, error)) {
        switch (level) {
        case Ydb::Table::MetricsSettings::METRICS_LEVEL_DATABASE:
            out = NKikimrSchemeOp::TTableDetailedMetricsSettings::MetricsLevelDisabled;
            return true;
        case Ydb::Table::MetricsSettings::METRICS_LEVEL_TABLE:
            out = NKikimrSchemeOp::TTableDetailedMetricsSettings::MetricsLevelTable;
            return true;
        case Ydb::Table::MetricsSettings::METRICS_LEVEL_PARTITION:
            out = NKikimrSchemeOp::TTableDetailedMetricsSettings::MetricsLevelPartition;
            return true;
        default:
            break;
        }
    }

    error = TStringBuilder() << "TABLES_METRICS_LEVEL is invalid: " << raw;
    return false;
}

Ydb::FeatureFlag::Status GetFlagValue(const TMaybe<bool>& value) {
    if (!value) {
        return Ydb::FeatureFlag::STATUS_UNSPECIFIED;
    }

    return *value
        ? Ydb::FeatureFlag::ENABLED
        : Ydb::FeatureFlag::DISABLED;
}

ETableType GetTableTypeFromString(const TStringBuf& tableType) {
    if (tableType == "table") {
        return ETableType::Table;
    }
    if (tableType == "tableStore") {
        return ETableType::TableStore;
    }
    if (tableType == "externalTable") {
        return ETableType::ExternalTable;
    }
    return ETableType::Unknown;
}


template<typename TEnumType>
static THashMap<TString, TEnumType> MakeEnumMapping(
        const google::protobuf::EnumDescriptor* descriptor, const TString& prefix
) {
    auto result = THashMap<TString, TEnumType>();
    for (auto i = 0; i < descriptor->value_count(); i++) {
        TString name = to_lower(descriptor->value(i)->name());
        TStringBuf nameBuf(name);
        if (!prefix.empty()) {
            nameBuf.SkipPrefix(prefix);
            result.insert(std::make_pair(
                    TString(nameBuf),
                    static_cast<TEnumType>(descriptor->value(i)->number())
            ));
        }
        result.insert(std::make_pair(
                name, static_cast<TEnumType>(descriptor->value(i)->number())
        ));
    }
    return result;
}

static const THashMap<TString, Ydb::Topic::Codec>& GetCodecsMapping() {
    static const THashMap<TString, Ydb::Topic::Codec> codecsMapping = MakeEnumMapping<Ydb::Topic::Codec>(Ydb::Topic::Codec_descriptor(), "codec_");
    return codecsMapping;
}

static const THashMap<TString, Ydb::Topic::AutoPartitioningStrategy>& GetAutoPartitioningStrategiesMapping() {
    static const THashMap<TString, Ydb::Topic::AutoPartitioningStrategy> strategiesMapping = []() {
        auto strategiesMapping = MakeEnumMapping<Ydb::Topic::AutoPartitioningStrategy>(
            Ydb::Topic::AutoPartitioningStrategy_descriptor(), "auto_partitioning_strategy_");

        const TString prefix = "scale_";
        for (const auto& [key, value] : strategiesMapping) {
            if (key.StartsWith(prefix)) {
                TString newKey = key;
                newKey.erase(0, prefix.length());

                Y_ABORT_UNLESS(!strategiesMapping.contains(newKey));
                strategiesMapping[newKey] = value;
            }
        }
        return strategiesMapping;
    }();
    return strategiesMapping;
}

static const THashMap<TString, Ydb::Topic::MeteringMode>& GetMeteringModesMapping() {
    static const THashMap<TString, Ydb::Topic::MeteringMode> metModesMapping = MakeEnumMapping<Ydb::Topic::MeteringMode>(
        Ydb::Topic::MeteringMode_descriptor(), "metering_mode_");

    return metModesMapping;
}

bool GetTopicMeteringModeFromString(const TString& meteringMode, Ydb::Topic::MeteringMode& result) {
    const auto& mapping = GetMeteringModesMapping();
    auto normMode = to_lower(meteringMode);
    auto iter = mapping.find(normMode);
    if (iter.IsEnd()) {
        return false;
    } else {
        result = iter->second;
        return true;
    }
}

bool GetTopicAutoPartitioningStrategyFromString(const TString& strategy, Ydb::Topic::AutoPartitioningStrategy& result) {
    const auto& mapping = GetAutoPartitioningStrategiesMapping();
    auto normStrategy = to_lower(strategy);
    auto iter = mapping.find(normStrategy);
    if (iter.IsEnd()) {
        return false;
    } else {
        result = iter->second;
        return true;
    }
}

TVector<Ydb::Topic::Codec> GetTopicCodecsFromString(const TStringBuf& codecsStr) {
    const TVector<TString> codecsList = StringSplitter(codecsStr).Split(',').SkipEmpty();
    TVector<Ydb::Topic::Codec> result;
    const auto& mapping = GetCodecsMapping();
    for (const auto& codec : codecsList) {
        auto normCodec = to_lower(Strip(codec));
        auto iter = mapping.find(normCodec);
        if (iter.IsEnd()) {
            return {};
        } else {
            result.push_back(iter->second);
        }
    }
    return result;
}

void FillLocalBloomFilterSetting(TIndexDescription::TLocalBloomFilterDescription& desc,
    const TString& name, const TString& value, TString& error) {
    if (name == "false_positive_probability") {
        double fpp = 0.0;
        if (!TryFromString<double>(value, fpp)) {
            error = TStringBuilder() << "Invalid false_positive_probability value: " << value;
            return;
        }

        desc.FalsePositiveProbability.emplace(fpp);
        return;
    }

    error = TStringBuilder() << "Unknown index setting: " << name;
    return;
}

void FillLocalBloomNgramFilterSetting(TIndexDescription::TLocalBloomNgramFilterDescription& desc,
    const TString& name, const TString& value, TString& error) {
    if (name == "ngram_size") {
        ui32 uiValue = 0;
        if (!TryFromString<ui32>(value, uiValue)) {
            error = TStringBuilder() << "Invalid ngram_size value: " << value;
            return;
        }

        desc.NgramSize.emplace(uiValue);
        return;
    }

    if (name == "false_positive_probability") {
        double fpValue = 0;
        if (!TryFromString<double>(value, fpValue)) {
            error = TStringBuilder() << "Invalid false_positive_probability value: " << value;
            return;
        }

        desc.FalsePositiveProbability.emplace(fpValue);
        return;
    }

    if (name == "case_sensitive") {
        bool boolValue = true;
        if (!TryFromString<bool>(value, boolValue)) {
            error = TStringBuilder() << "Invalid case_sensitive value: " << value;
            return;
        }

        desc.CaseSensitive.emplace(boolValue);
        return;
    }

    error = TStringBuilder() << "Unknown index setting: " << name;
    return;
}

} // namespace NYql
