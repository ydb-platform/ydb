#include "yaml_config_helpers.h"

#include <contrib/libs/libfyaml/include/libfyaml.h>
#include <library/cpp/json/json_reader.h>
#include <util/generic/algorithm.h>
#include <util/generic/hash_set.h>
#include <util/generic/strbuf.h>
#include <util/string/ascii.h>
#include <util/string/builder.h>
#include <util/string/split.h>
#include <util/string/strip.h>
#include <ydb/core/protos/config.pb.h>
#include <ydb/library/protobuf_printer/security_printer.h>

#include <cstdlib>

#define XXH_INLINE_ALL
#include <contrib/libs/xxhash/xxhash.h>

namespace NKikimr::NYaml {

namespace {

constexpr TStringBuf RedactedValue = "[REDACTED]";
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

EConfigPath GetChildConfigPath(EConfigPath path, TStringBuf key) {
    if ((path == EConfigPath::SecretableCredentialValue && AsciiEqualsIgnoreCase(key, "data")) ||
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

// Aliases and duplicate scalar values can lift a credential out of its field when
// selectors are resolved. Omit an ambiguous snapshot, including its derived views.
struct TDiagnosticDocument {
    TVector<fy_node_pair*> Credentials;
    THashSet<TStringBuf> PublicScalars;
    bool HasAlias = false;
    bool HasCredentialAnchor = false;
    bool CheckComments = false;
    TVector<std::pair<size_t, size_t>> ScalarRanges;

    void NoteScalar(fy_node* node) {
        if (CheckComments && fy_node_is_scalar(node)) {
            auto* token = fy_node_get_scalar_token(node);
            if (const auto* begin = fy_token_start_mark(token)) {
                if (const auto* end = fy_token_end_mark(token)) {
                    ScalarRanges.emplace_back(begin->input_pos, end->input_pos);
                }
            }
        }
    }

    bool HasCommentedCredentialAlias(TStringBuf source, size_t offset) const {
        auto range = ScalarRanges.begin();
        for (size_t pos = source.find('#'); pos != TStringBuf::npos; pos = source.find('#', pos + 1)) {
            while (range != ScalarRanges.end() && range->second <= offset + pos) {
                ++range;
            }
            if (range != ScalarRanges.end() && range->first <= offset + pos) {
                continue;
            }
            const auto end = Min(source.size(), source.find_first_of("\r\n", pos));
            const auto comment = source.SubStr(pos + 1, end - pos - 1);
            const auto body = StripStringLeft(comment);
            // A standalone alias can be the value of a commented-out key on the preceding line.
            bool credential = body.StartsWith('*') || body.StartsWith("- ") || body.Contains('\\');
            bool alias = false;
            for (const auto& word : StringSplitter(body).SplitBySet(" \t,:{}[]\"'").SkipEmpty()) {
                const auto token = word.Token();
                credential |= GetChildConfigPath(EConfigPath::Ordinary, token) != EConfigPath::Ordinary
                    || AsciiEqualsIgnoreCase(token, "value") || AsciiEqualsIgnoreCase(token, "data");
                alias |= token.size() > 1 && token.StartsWith('*');
            }
            if (credential && alias) {
                return true;
            }
            pos = end - 1;
        }
        return false;
    }

    bool Inspect(fy_node* node, EConfigPath path, size_t depth) {
        if (!depth || !node) {
            return false;
        }
        NoteScalar(node);
        HasCredentialAnchor |= path != EConfigPath::Ordinary && fy_node_get_anchor(node);
        if (fy_node_is_alias(node)) {
            HasAlias = true;
            return path == EConfigPath::Ordinary;
        }
        void* iter = nullptr;
        if (fy_node_is_mapping(node)) {
            while (auto* pair = fy_node_mapping_iterate(node, &iter)) {
                auto* key = fy_node_pair_key(pair);
                if (!fy_node_is_scalar(key) || fy_node_is_alias(key)) {
                    return false;
                }
                NoteScalar(key);
                const auto name = GetYamlScalar(key);
                PublicScalars.insert(name);
                if (name == "<<" && path != EConfigPath::Ordinary) {
                    return false;
                }
                auto* value = fy_node_pair_value(pair);
                const auto child = GetChildConfigPath(path, name);
                if (child == EConfigPath::Credential) {
                    if (!fy_node_is_scalar(value) || fy_node_is_alias(value)) {
                        return false;
                    }
                    NoteScalar(value);
                    HasCredentialAnchor |= fy_node_get_anchor(value) != nullptr;
                    if (GetYamlScalar(value) != RedactedValue || fy_node_get_tag_token(value)) {
                        Credentials.push_back(pair);
                    }
                } else if (!Inspect(value, child, depth - 1)) {
                    return false;
                }
            }
        } else if (fy_node_is_sequence(node)) {
            while (auto* item = fy_node_sequence_iterate(node, &iter)) {
                if (!Inspect(item, path, depth - 1)) {
                    return false;
                }
            }
        } else {
            PublicScalars.insert(GetYamlScalar(node));
        }
        return true;
    }

    bool Redact(fy_document* doc, bool format) {
        if (HasAlias && HasCredentialAnchor && !Credentials.empty()) {
            return false;
        }
        for (auto* pair : Credentials) {
            const auto secret = GetYamlScalar(fy_node_pair_value(pair));
            if (secret && PublicScalars.contains(secret)) {
                return false;
            }
        }
        if (!format) {
            return true;
        }
        for (auto* pair : Credentials) {
            auto* marker = fy_node_create_scalar_copy(doc, RedactedValue.data(), RedactedValue.size());
            if (!marker) {
                return false;
            }
            fy_node_set_style(marker, FYNS_DOUBLE_QUOTED);
            if (fy_node_pair_set_value(pair, marker)) {
                fy_node_free(marker);
                return false;
            }
        }
        return true;
    }
};

enum class EVisibility { Original, WithoutComments, WithoutCredentials, Omit };

EVisibility InspectConfig(const TString& config, TString* formatted = nullptr) {
    if (config.Contains('\0')) {
        return EVisibility::Omit;
    }
    std::unique_ptr<fy_diag, decltype(&fy_diag_destroy)> diag(fy_diag_create(nullptr), &fy_diag_destroy);
    if (!diag) {
        return EVisibility::Omit;
    }
    fy_diag_set_collect_errors(diag.get(), true);
    const fy_parse_cfg parseConfig{"", FYPCF_QUIET, nullptr, diag.get()};
    std::unique_ptr<fy_parser, decltype(&fy_parser_destroy)> parser(fy_parser_create(&parseConfig), &fy_parser_destroy);
    if (!parser || fy_parser_set_string(parser.get(), config.c_str(), config.size())) {
        return EVisibility::Omit;
    }

    auto load = [&] {
        return std::unique_ptr<fy_document, decltype(&fy_document_destroy)>(fy_parse_load_document(parser.get()), &fy_document_destroy);
    };
    const bool mayHaveComments = config.Contains('#');
    const bool mayHaveCommentedAlias = mayHaveComments && config.Contains('*');
    const auto input = StripString(TStringBuf(config));
    NJson::TJsonReaderConfig reader;
    reader.UseIterativeParser = true;
    const bool isJson = (input.StartsWith('{') || input.StartsWith('[')) && NJson::ValidateJson(input, reader);
    const auto flags = static_cast<fy_emitter_cfg_flags>(FYECF_DEFAULT | (isJson ? FYECF_MODE_JSON_TP : FYECF_MODE_ORIGINAL));
    EVisibility visibility = mayHaveComments && !isJson ? EVisibility::WithoutComments : EVisibility::Original;
    size_t begin = 0;
    for (auto doc = load(); doc;) {
        auto next = load();
        size_t end = config.size();
        if (next) {
            end = fy_document_state_end_mark(fy_document_get_document_state(doc.get()))->input_pos;
            if (fy_document_has_explicit_document_end(doc.get())) {
                end = Min(config.size(), config.find_first_of("\r\n", end));
            }
        }
        TDiagnosticDocument state;
        void* iter = nullptr;
        state.CheckComments = mayHaveCommentedAlias && fy_document_anchor_iterate(doc.get(), &iter);
        if (!state.Inspect(fy_document_root(doc.get()), EConfigPath::Ordinary, MaxConfigDepth) ||
                (state.CheckComments && state.HasCommentedCredentialAlias(TStringBuf(config).SubStr(begin, end - begin), begin)) ||
                !state.Redact(doc.get(), formatted != nullptr)) {
            return EVisibility::Omit;
        }
        if (!state.Credentials.empty()) {
            visibility = EVisibility::WithoutCredentials;
        }
        if (formatted && (visibility != EVisibility::Original || next || begin)) {
            std::unique_ptr<char, decltype(&std::free)> output(fy_emit_document_to_string(doc.get(), flags), &std::free);
            if (!output) {
                return EVisibility::Omit;
            }
            *formatted += output.get();
        }
        begin = end;
        doc = std::move(next);
    }
    return fy_parser_get_stream_error(parser.get()) || fy_diag_got_error(diag.get()) ? EVisibility::Omit : visibility;
}

} // anonymous

TString ConfigTextForDiagnostics(const TString& config) {
    TString text;
    switch (InspectConfig(config, &text)) {
        case EVisibility::Original: return config;
        case EVisibility::WithoutComments:
        case EVisibility::WithoutCredentials: return text;
        case EVisibility::Omit: return TString(RedactedConfig);
    }
    Y_ABORT();
}

bool ConfigHasUnsafeReferences(const TString& config) {
    return config && InspectConfig(config) == EVisibility::Omit;
}

bool ConfigHasUnsafeReferences(const TString& main, const std::optional<TString>& database, const TMap<ui64, TString>& overlays) {
    return ConfigHasUnsafeReferences(main) || (database && ConfigHasUnsafeReferences(*database))
        || AnyOf(overlays, [](const auto& entry) { return ConfigHasUnsafeReferences(entry.second); });
}

bool CanReportConfigError(const TString& config, const std::exception* error) {
    // Only the YAML parser can quote source comments in an exception.
    const bool ignoreComments = error && !dynamic_cast<const NFyaml::TFyamlEx*>(error);
    const auto visibility = InspectConfig(config);
    return visibility == EVisibility::Original || (ignoreComments && visibility == EVisibility::WithoutComments);
}

TString ConfigErrorForDiagnostics(const TString& config, TStringBuf error, TStringBuf fallback) {
    return CanReportConfigError(config) ? TString(error) : TString(fallback);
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
    bool omit = false;
    auto redactYaml = [&](const TString& source) {
        TString text = ConfigTextForDiagnostics(source);
        omit |= text == RedactedConfig;
        return text;
    };
    if (appConfig.HasClusterYamlConfig()) {
        config.SetClusterYamlConfig(redactYaml(appConfig.GetClusterYamlConfig()));
    }
    if (appConfig.HasStartupConfigYaml()) {
        config.SetStartupConfigYaml(redactYaml(appConfig.GetStartupConfigYaml()));
    }
    if (appConfig.HasStartupStorageYaml()) {
        config.SetStartupStorageYaml(redactYaml(appConfig.GetStartupStorageYaml()));
    }
    const auto& storedConfig = appConfig.GetStoredConfigYaml();
    if (storedConfig.HasMainConfig()) {
        config.MutableStoredConfigYaml()->SetMainConfig(redactYaml(storedConfig.GetMainConfig()));
    }
    if (storedConfig.HasStorageConfig()) {
        config.MutableStoredConfigYaml()->SetStorageConfig(redactYaml(storedConfig.GetStorageConfig()));
    }
    if (omit) {
        return {};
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
