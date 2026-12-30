#include "connection.h"

#include <library/cpp/json/json_reader.h>
#include <library/cpp/json/json_writer.h>

namespace NKikimr::NKqp {
TString SerializeWasmServiceConnection(const NYql::TKikimrTableMetadata& metadata) {
    const auto settings = NExternalSource::ParseServiceConnection(metadata.GetResolvedExternalDataSource().GetConnectionDescription());
    NJson::TJsonValue value(NJson::JSON_MAP);
    value["protocol"] = settings.Protocol;
    value["endpoint"] = settings.Endpoint;
    value["tls"] = settings.UseTls;
    value["ca"] = settings.CaCertificate;
    value["secret_reference"] = settings.SecretReference;
    value["schema_owner"] = metadata.PathId.OwnerId();
    value["schema_id"] = metadata.PathId.TableId();
    value["schema_version"] = metadata.SchemaVersion;
    return NJson::WriteJson(value, false, true);
}

NExternalSource::TServiceConnectionSettings DeserializeWasmServiceConnection(const TString& serialized) {
    NJson::TJsonValue value;
    Y_ENSURE(NJson::ReadJsonTree(serialized, &value) && value.IsMap(), "Invalid external service connection snapshot");
    NExternalSource::TServiceConnectionSettings settings;
    settings.Protocol = value["protocol"].GetStringSafe();
    settings.Endpoint = value["endpoint"].GetStringSafe();
    settings.UseTls = value["tls"].GetBooleanSafe();
    settings.CaCertificate = value["ca"].GetStringSafe();
    settings.SecretReference = value["secret_reference"].GetStringSafe();
    settings.Validate();
    return settings;
}

void ValidateWasmServiceConnection(const TString& settings, const NYql::TKikimrTableMetadata& metadata) {
    Y_ENSURE(settings == SerializeWasmServiceConnection(metadata), "External service connection changed while preparing query; retry the query");
}
}   // namespace NKikimr::NKqp
