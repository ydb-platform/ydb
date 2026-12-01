#include "yaml_config_helpers.h"

#include <contrib/libs/libfyaml/include/libfyaml.h>
#include <library/cpp/json/json_reader.h>
#include <util/generic/hash.h>
#include <util/generic/strbuf.h>
#include <util/string/ascii.h>
#include <util/string/builder.h>
#include <util/string/strip.h>
#include <ydb/core/protos/config.pb.h>
#include <ydb/library/protobuf_printer/security_printer.h>
#include <ydb/library/yaml_json/yaml_to_json.h>

#include <cstdlib>

#define XXH_INLINE_ALL
#include <contrib/libs/xxhash/xxhash.h>

namespace NKikimr::NYaml {

namespace {

constexpr TStringBuf RedactedValue = "[REDACTED]";
constexpr TStringBuf RedactedDocument = R"("[REDACTED]")";
constexpr size_t MaxConfigDepth = 200;

enum class EConfigPath {
    Ordinary,
    SecretableCredential,
    SecretableCredentialValue,
    Credential,
};

TStringBuf GetYamlScalar(fy_node* node) {
    size_t size = 0;
    const char* text = fy_node_get_scalar(node, &size);
    return text ? TStringBuf(text, size) : TStringBuf();
}

TStringBuf GetAnchorLabel(fy_anchor* anchor) {
    size_t size = 0;
    const char* text = fy_anchor_get_text(anchor, &size);
    return text ? TStringBuf(text, size) : TStringBuf();
}

bool IsRedactedValue(fy_node* node) {
    return fy_node_is_scalar(node) && !fy_node_is_alias(node) &&
        GetYamlScalar(node) == RedactedValue && !fy_node_get_tag_token(node);
}

struct TDiagnosticDocument {
    fy_document* Document = nullptr;
    bool TrackScalarRanges = false;
    THashMap<TStringBuf, fy_node*> Anchors;
    TVector<std::pair<size_t, size_t>> ScalarRanges;
    bool Changed = false;

    void TrackScalar(fy_node* node) {
        if (TrackScalarRanges) {
            auto* token = fy_node_get_scalar_token(node);
            const auto* begin = fy_token_start_mark(token);
            const auto* end = fy_token_end_mark(token);
            if (begin && end && begin->input_pos < end->input_pos) {
                ScalarRanges.emplace_back(begin->input_pos, end->input_pos);
            }
        }
    }
};

EConfigPath GetChildConfigPath(EConfigPath path, TStringBuf key) {
    if (path == EConfigPath::Credential ||
            (path == EConfigPath::SecretableCredentialValue && AsciiEqualsIgnoreCase(key, "data")) ||
            AsciiEqualsIgnoreCase(key, "access_key") || AsciiEqualsIgnoreCase(key, "accessKey") ||
            AsciiEqualsIgnoreCase(key, "secret_key") || AsciiEqualsIgnoreCase(key, "secretKey")) {
        return EConfigPath::Credential;
    }
    if (AsciiEqualsIgnoreCase(key, "secretable_access_key") || AsciiEqualsIgnoreCase(key, "secretableAccessKey") ||
            AsciiEqualsIgnoreCase(key, "secretable_secret_key") || AsciiEqualsIgnoreCase(key, "secretableSecretKey")) {
        return EConfigPath::SecretableCredential;
    }
    if (path == EConfigPath::SecretableCredential && AsciiEqualsIgnoreCase(key, "value")) {
        return EConfigPath::SecretableCredentialValue;
    }
    return EConfigPath::Ordinary;
}

bool RedactYamlValue(TDiagnosticDocument& document, fy_node_pair* pair, fy_node* value) {
    if (IsRedactedValue(value) || fy_node_is_alias(value)) {
        return true;
    }
    TStringBuf label;
    auto target = document.Anchors.end();
    if (auto* anchor = fy_node_get_anchor(value)) {
        label = GetAnchorLabel(anchor);
        target = document.Anchors.find(label);
        const auto secret = GetYamlScalar(value);
        if (target == document.Anchors.end() || target->second != value || (secret && label.Contains(secret))) {
            return false;
        }
    }

    auto* replacement = fy_node_create_scalar_copy(document.Document, RedactedValue.data(), RedactedValue.size());
    if (!replacement) {
        return false;
    }
    fy_node_set_style(replacement, FYNS_DOUBLE_QUOTED);
    // Parsed anchor labels refer to the config buffer, which outlives the replacement.
    if ((label && fy_node_set_anchor(replacement, label.data(), label.size()) != 0) ||
            fy_node_pair_set_value(pair, replacement) != 0) {
        fy_node_free(replacement);
        return false;
    }
    if (target != document.Anchors.end()) {
        target->second = replacement;
    }
    document.Changed = true;
    return true;
}

bool SanitizeYamlNode(TDiagnosticDocument& document, fy_node* node, size_t depth, EConfigPath path, bool replaceValue = false) {
    const bool sensitive = path == EConfigPath::Credential;
    if (!depth || (sensitive && fy_node_get_anchor(node) && !(replaceValue && fy_node_is_scalar(node)))) {
        return false;
    }
    document.TrackScalar(node);
    // Keep references intact without expanding them. A credential referenced
    // through an alias can also appear outside the credential field.
    if (fy_node_is_alias(node)) {
        const auto target = document.Anchors.find(GetYamlScalar(node));
        return target != document.Anchors.end() &&
            (path == EConfigPath::Ordinary || (replaceValue && IsRedactedValue(target->second)));
    }

    void* iter = nullptr;
    if (fy_node_is_mapping(node)) {
        while (auto* pair = fy_node_mapping_iterate(node, &iter)) {
            auto* key = fy_node_pair_key(pair);
            if (!fy_node_is_scalar(key) || fy_node_is_alias(key) || (sensitive && fy_node_get_anchor(key))) {
                return false;
            }
            document.TrackScalar(key);
            const auto field = GetYamlScalar(key);
            if (path != EConfigPath::Ordinary && field == "<<") {
                return false;
            }
            const auto childPath = GetChildConfigPath(path, field);
            auto* value = fy_node_pair_value(pair);
            const bool redact = childPath == EConfigPath::Credential && !sensitive;
            if (!SanitizeYamlNode(document, value, depth - 1, childPath, redact) ||
                    (redact && !RedactYamlValue(document, pair, value))) {
                return false;
            }
        }
    } else if (fy_node_is_sequence(node)) {
        while (auto* item = fy_node_sequence_iterate(node, &iter)) {
            if (!SanitizeYamlNode(document, item, depth - 1, path)) {
                return false;
            }
        }
    }
    return true;
}

bool IsAliasSeparator(char ch) {
    return IsAsciiSpace(ch) || ch == ',' || ch == '[' || ch == ']' || ch == '{' || ch == '}';
}

bool HasUnredactedCommentedAlias(const TDiagnosticDocument& document, TStringBuf source, size_t offset) {
    if (!document.TrackScalarRanges) {
        return false;
    }
    // Both the tree traversal and the source scan follow presentation order.
    auto scalar = document.ScalarRanges.begin();
    for (size_t hash = source.find('#'); hash != TStringBuf::npos; hash = source.find('#', hash + 1)) {
        while (scalar != document.ScalarRanges.end() && scalar->second <= offset + hash) {
            ++scalar;
        }
        if (scalar != document.ScalarRanges.end() && scalar->first <= offset + hash) {
            continue;
        }
        const auto lineEnd = Min(source.size(), source.find_first_of("\r\n", hash + 1));
        const auto comment = source.SubStr(hash + 1, lineEnd - hash - 1);
        for (size_t star = comment.find('*'); star != TStringBuf::npos; star = comment.find('*', star + 1)) {
            if (star && comment[star - 1] != ':' && !IsAliasSeparator(comment[star - 1])) {
                continue;
            }
            size_t labelEnd = star + 1;
            while (labelEnd < comment.size() && !IsAliasSeparator(comment[labelEnd])) {
                ++labelEnd;
            }
            const auto label = comment.SubStr(star + 1, labelEnd - star - 1);
            if (auto anchor = document.Anchors.find(label); anchor != document.Anchors.end() && !IsRedactedValue(anchor->second)) {
                return true;
            }
        }
        hash = lineEnd - 1;
    }
    return false;
}

TString ConfigTextForDiagnostics(const TString& config, bool& onlyCommentsRemoved) {
    onlyCommentsRemoved = false;
    if (config.Contains('\0')) {
        return TString(RedactedDocument);
    }

    std::unique_ptr<fy_diag, decltype(&fy_diag_destroy)> diag(fy_diag_create(nullptr), &fy_diag_destroy);
    if (!diag) {
        return TString(RedactedDocument);
    }
    fy_diag_set_collect_errors(diag.get(), true);
    const fy_parse_cfg parseConfig{"", FYPCF_QUIET, nullptr, diag.get()};
    std::unique_ptr<fy_parser, decltype(&fy_parser_destroy)> parser(fy_parser_create(&parseConfig), &fy_parser_destroy);
    if (!parser || fy_parser_set_string(parser.get(), config.c_str(), config.size()) != 0) {
        return TString(RedactedDocument);
    }

    bool changed = false;
    const bool mayHaveComments = config.Contains('#');
    TVector<std::unique_ptr<fy_document, decltype(&fy_document_destroy)>> documents;
    while (auto* document = fy_parse_load_document(parser.get())) {
        documents.emplace_back(document, &fy_document_destroy);
    }
    if (fy_parser_get_stream_error(parser.get()) || fy_diag_got_error(diag.get())) {
        return TString(RedactedDocument);
    }

    size_t begin = 0;
    for (size_t idx = 0; idx < documents.size(); ++idx) {
        auto* document = documents[idx].get();
        TDiagnosticDocument diagnostic;
        diagnostic.Document = document;
        void* iter = nullptr;
        while (auto* anchor = fy_document_anchor_iterate(document, &iter)) {
            const auto label = GetAnchorLabel(anchor);
            if (!label) {
                return TString(RedactedDocument);
            }
            auto [entry, added] = diagnostic.Anchors.try_emplace(label, fy_anchor_node(anchor));
            if (!added) {
                entry->second = nullptr;
            }
        }
        size_t end = config.size();
        if (idx + 1 < documents.size()) {
            const auto* mark = fy_document_state_end_mark(fy_document_get_document_state(document));
            if (!mark || mark->input_pos < begin || mark->input_pos > end) {
                return TString(RedactedDocument);
            }
            end = mark->input_pos;
            if (fy_document_has_explicit_document_end(document)) {
                end = Min(config.size(), config.find_first_of("\r\n", end));
            }
        }
        const auto source = TStringBuf(config).SubStr(begin, end - begin);
        diagnostic.TrackScalarRanges = mayHaveComments && !diagnostic.Anchors.empty() && source.Contains('#') && source.Contains('*');
        if (!SanitizeYamlNode(diagnostic, fy_document_root(document), MaxConfigDepth, EConfigPath::Ordinary) ||
                HasUnredactedCommentedAlias(diagnostic, source, begin)) {
            return TString(RedactedDocument);
        }
        changed |= diagnostic.Changed;
        begin = end;
    }

    if (!changed && !mayHaveComments) {
        return config;
    }

    // Use JSON emission for resolved dispatcher configs to preserve JSON types.
    const auto input = StripString(TStringBuf(config));
    NJson::TJsonReaderConfig readerConfig;
    readerConfig.UseIterativeParser = true;
    const bool isJson = (input.StartsWith('{') || input.StartsWith('[')) && NJson::ValidateJson(input, readerConfig);
    if (isJson && !changed) {
        return config;
    }
    const auto flags = static_cast<fy_emitter_cfg_flags>(FYECF_DEFAULT | (isJson ? FYECF_MODE_JSON_TP : FYECF_MODE_ORIGINAL));
    TString result;
    for (const auto& document : documents) {
        std::unique_ptr<char, decltype(&std::free)> output(fy_emit_document_to_string(document.get(), flags), &std::free);
        if (!output) {
            return TString(RedactedDocument);
        }
        result += output.get();
    }
    onlyCommentsRemoved = !changed;
    return result;
}

} // anonymous

TString ConfigTextForDiagnostics(const TString& config) {
    bool onlyCommentsRemoved;
    return ConfigTextForDiagnostics(config, onlyCommentsRemoved);
}

bool CanReportConfigError(const TString& config, bool ignoreComments) {
    bool onlyCommentsRemoved;
    const auto diagnostic = ConfigTextForDiagnostics(config, onlyCommentsRemoved);
    return diagnostic == config || (ignoreComments && onlyCommentsRemoved);
}

TString ConfigParseErrorForDiagnostics(const TString& config, bool allowUnknownFields, TStringBuf prefix, TStringBuf error) {
    return ConfigParseErrorForDiagnostics(config, ConfigTextForDiagnostics(config), allowUnknownFields, prefix, error);
}

TString ConfigParseErrorForDiagnostics(const TString& config, const TString& diagnosticConfig,
        bool allowUnknownFields, TStringBuf prefix, TStringBuf error) {
    if (diagnosticConfig == config) {
        return TStringBuilder() << prefix << ": " << error;
    }
    if (diagnosticConfig == RedactedDocument) {
        return TString(prefix);
    }

    // The parser can quote invalid values, including aliases to credentials.
    try {
        NKikimrConfig::TAppConfig scratch;
        Parse(Yaml2Json(YAML::Load(diagnosticConfig), true), GetJsonToProtoConfig(allowUnknownFields), scratch, true);
    } catch (const std::exception& diagnosticError) {
        return TStringBuilder() << prefix << ": " << diagnosticError.what();
    }
    return TString(prefix);
}

TString ConsoleValidationErrorForDiagnostics(const TString& config, TStringBuf error) {
    if (CanReportConfigError(config, /*ignoreComments=*/false)) {
        return TString(error);
    }

    // Older Console versions can put YAML values in this free-text error.
    if (error == ForbiddenUnknownFields) {
        return TString(ForbiddenUnknownFields);
    }
    const bool hasUnknownFields = error.ChopSuffix(" and has forbidden unknown fields");
    TStringBuf detail = MainConfigValidationFailed;
    if (error == InvalidMainConfigMetadata) {
        detail = InvalidMainConfigMetadata;
    } else if (error == UnsupportedAllowedLabelType || error.Contains("Unsupported label type: ")) {
        detail = UnsupportedAllowedLabelType;
    } else if (error.Contains("ClusterName mismatch expected ")) {
        detail = "ClusterName mismatch";
    } else if (error.Contains("Version mismatch expected ")) {
        detail = "Version mismatch";
    }
    return hasUnknownFields ? TStringBuilder() << detail << " and " << ForbiddenUnknownFields : TString(detail);
}

TString ConfigBundleTextForDiagnostics(const TString& mainConfig, const TString& storageConfig) {
    if (!mainConfig || !storageConfig) {
        return ConfigTextForDiagnostics(mainConfig ? mainConfig : storageConfig);
    }
    TString result = ConfigTextForDiagnostics(mainConfig);
    const TString storage = ConfigTextForDiagnostics(storageConfig);
    if (!StripString(TStringBuf(result))) {
        return storage;
    }
    TStringBuf storageText(storage);
    storageText.SkipPrefix("\xef\xbb\xbf");
    const auto storageStart = StripStringLeft(storageText);
    if (storageStart) {
        const auto prefix = storageText.Head(storageText.size() - storageStart.size());
        const bool atLineStart = !prefix || prefix.EndsWith('\n') || prefix.EndsWith('\r');
        const bool hasDocumentStart = atLineStart && storageStart.StartsWith("---") &&
            (storageStart.size() == 3 || IsAsciiSpace(storageStart[3]));
        const bool startsOnNewLine = storageText.StartsWith('\n') || storageText.StartsWith('\r');
        if (!result.EndsWith('\n') && !result.EndsWith('\r') && !(hasDocumentStart && startsOnNewLine)) {
            result += '\n';
        }
        if (!hasDocumentStart) {
            // End the previous document before a directive for the next document.
            result += storageStart.StartsWith('%') ? "...\n" : "---\n";
        }
    }
    result += storageText;
    return result;
}

NKikimrConfig::TAppConfig AppConfigForDiagnostics(const NKikimrConfig::TAppConfig& appConfig) {
    auto config = appConfig;
    ClearSensitiveFields(config, /*discardUnknownFields=*/true);

    // Keep text YAML available with the credential values redacted.
    if (appConfig.HasClusterYamlConfig()) {
        config.SetClusterYamlConfig(ConfigTextForDiagnostics(appConfig.GetClusterYamlConfig()));
    }
    if (appConfig.HasStartupConfigYaml()) {
        config.SetStartupConfigYaml(ConfigTextForDiagnostics(appConfig.GetStartupConfigYaml()));
    }
    if (appConfig.HasStartupStorageYaml()) {
        config.SetStartupStorageYaml(ConfigTextForDiagnostics(appConfig.GetStartupStorageYaml()));
    }
    const auto& storedConfig = appConfig.GetStoredConfigYaml();
    if (storedConfig.HasMainConfig()) {
        config.MutableStoredConfigYaml()->SetMainConfig(ConfigTextForDiagnostics(storedConfig.GetMainConfig()));
    }
    if (storedConfig.HasStorageConfig()) {
        config.MutableStoredConfigYaml()->SetStorageConfig(ConfigTextForDiagnostics(storedConfig.GetStorageConfig()));
    }
    return config;
}

NJson::TJsonValue* Traverse(NJson::TJsonValue& json, const TVector<TString>& pathPieces) {
    NJson::TJsonValue* elem = &json;
    for (auto& piece : pathPieces) {
        if (elem == nullptr) { return elem; }

        ui32 id{};
        if (TryFromString(piece, id)) {
            if (!elem->GetValuePointer(id, const_cast<const NJson::TJsonValue**>(&elem))) {
                return nullptr;
            }
            continue;
        }

        if (!elem->GetValuePointer(piece, &elem)) {
            return nullptr;
        }
    }

    return elem;
}

NJson::TJsonValue* Traverse(NJson::TJsonValue& json, const TStringBuf& path, TString* lastName) {
    Y_ENSURE_BT(path.StartsWith('/'));
    Y_ENSURE_BT(!path.EndsWith('/'));
    TString pathCopy = TString(path);
    pathCopy.erase(0, 1);
    TVector<TString> pathPieces = StringSplitter(pathCopy).Split('/');
    Y_ENSURE_BT(pathPieces.size() > 0);
    if (lastName) {
        *lastName = pathPieces.back();
        pathPieces.resize(pathPieces.size() - 1);
    }
    return Traverse(json, pathPieces);
}

const NJson::TJsonValue* Traverse(const NJson::TJsonValue& json, const TVector<TString>& pathPieces) {
    const NJson::TJsonValue* elem = &json;
    for (auto& piece : pathPieces) {
        if (elem == nullptr) { return elem; }

        ui32 id{};
        if (TryFromString(piece, id)) {
            if (!elem->GetValuePointer(id, &elem)) {
                return nullptr;
            }
            continue;
        }

        if (!elem->GetValuePointer(piece, &elem)) {
            return nullptr;
        }
    }

    return elem;
}

const NJson::TJsonValue* Traverse(const NJson::TJsonValue& json, const TStringBuf& path, TString* lastName) {
    Y_ENSURE_BT(path.StartsWith('/'));
    Y_ENSURE_BT(!path.EndsWith('/'));
    TString pathCopy = TString(path);
    pathCopy.erase(0, 1);
    TVector<TString> pathPieces = StringSplitter(pathCopy).Split('/');
    Y_ENSURE_BT(pathPieces.size() > 0);
    if (lastName) {
        *lastName = pathPieces.back();
        pathPieces.resize(pathPieces.size() - 1);
    }
    return Traverse(json, pathPieces);
}

void Iterate(
    const NJson::TJsonValue& json,
    const std::span<TString>& pathPieces,
    std::function<void(const std::vector<ui32>&, const NJson::TJsonValue&)> onElem,
    std::vector<ui32>& offsets,
    size_t offsetId)
{
    const NJson::TJsonValue* elem = &json;
    for (ui32 i = 0; i < pathPieces.size(); ++i) {
        auto& piece = pathPieces[i];

        if (elem == nullptr) { return; }

        ui32 id{};
        if (TryFromString(piece, id)) {
            if (!elem->GetValuePointer(id, &elem)) {
                return;
            }
            continue;
        }

        if (piece == "*") {
            if (elem->IsArray()) {
                int j = 0;
                for (auto& item : elem->GetArraySafe()) {
                    if (offsets.size() < offsetId + 1) {
                        offsets.resize(offsetId + 1);
                    }
                    offsets[offsetId] = j;
                    if (i != pathPieces.size() - 1) {
                        Iterate(item, pathPieces.subspan(i + 1), onElem, offsets, offsetId + 1);
                    } else {
                        onElem(offsets, item);
                    }
                    ++j;
                }
            }
            break;
        } else if (i == pathPieces.size() - 1) {
            onElem(offsets, *elem);
        } else if (!elem->GetValuePointer(piece, &elem)) {
            return;
        }
    }
}

void Iterate(const NJson::TJsonValue& json, const TStringBuf& path, std::function<void(const std::vector<ui32>&, const NJson::TJsonValue&)> onElem) {
    Y_ENSURE_BT(path.StartsWith('/'));
    Y_ENSURE_BT(!path.EndsWith('/'));
    TString pathCopy = TString(path);
    pathCopy.erase(0, 1);
    TVector<TString> pathPieces = StringSplitter(pathCopy).Split('/');
    std::vector<ui32> offsets;
    Iterate(json, pathPieces, onElem, offsets);
    Y_ENSURE_BT(pathPieces.size() > 0);
}

void IterateMut(
    NJson::TJsonValue& json,
    const std::span<TString>& pathPieces,
    std::function<void(const std::vector<ui32>&, NJson::TJsonValue&)> onElem,
    std::vector<ui32>& offsets,
    size_t offsetId)
{
    NJson::TJsonValue* elem = &json;
    for (ui32 i = 0; i < pathPieces.size(); ++i) {
        auto& piece = pathPieces[i];

        if (elem == nullptr) { return; }

        ui32 id{};
        if (TryFromString(piece, id)) {
            if (!elem->GetValuePointer(id, const_cast<const NJson::TJsonValue**>(&elem))) {
                return;
            }
            continue;
        }

        if (piece == "*") {
            if (elem->IsArray()) {
                int j = 0;
                for (auto& item : elem->GetArraySafe()) {
                    if (offsets.size() < offsetId + 1) {
                        offsets.resize(offsetId + 1);
                    }
                    offsets[offsetId] = j;
                    if (i != pathPieces.size() - 1) {
                        IterateMut(item, pathPieces.subspan(i + 1), onElem, offsets, offsetId + 1);
                    } else {
                        onElem(offsets, item);
                    }
                }
            }
            break;
        } else if (i == pathPieces.size() - 1) {
            onElem(offsets, *elem);
        } else if (!elem->GetValuePointer(piece, &elem)) {
            return;
        }
    }
}

void IterateMut(NJson::TJsonValue& json, const TStringBuf& path, std::function<void(const std::vector<ui32>&, NJson::TJsonValue&)> onElem) {
    Y_ENSURE_BT(path.StartsWith('/'));
    Y_ENSURE_BT(!path.EndsWith('/'));
    TString pathCopy = TString(path);
    pathCopy.erase(0, 1);
    TVector<TString> pathPieces = StringSplitter(pathCopy).Split('/');
    Y_ENSURE_BT(pathPieces.size() > 0);
    std::vector<ui32> offsets;
    IterateMut(json, pathPieces, onElem, offsets);
}

ui64 GetConfigHash(const TString& config) {
    XXH3_state_t state;
    XXH3_64bits_reset(&state);
    XXH3_64bits_update(&state, config.data(), config.size());
    return XXH3_64bits_digest(&state);
}

} // namespace NKikimr::NYaml
