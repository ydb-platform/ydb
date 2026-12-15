#include "serialization.h"
#include <yql/essentials/public/issue/yql_issue_message.h>
#include <library/cpp/yson/node/node_io.h>

namespace NYql::NPureCalc::NAbi {

void EncodeIssue(const TIssue& issue, NIssue::NProto::IssueMessage& message) {
    IssueToMessage(issue, &message);
    // The shared issue converter omits end-position filenames.
    TVector<std::pair<const TIssue*, NIssue::NProto::IssueMessage*>> pending{{&issue, &message}};
    while (!pending.empty()) {
        const auto [source, target] = pending.back();
        pending.pop_back();
        target->mutable_end_position()->set_file(source->EndPosition.File);
        for (size_t index = 0; index < source->GetSubIssues().size(); ++index) {
            pending.emplace_back(source->GetSubIssues()[index].Get(), target->mutable_issues(index));
        }
    }
}

TIssue DecodeIssue(const NIssue::NProto::IssueMessage& message) {
    TIssue result = IssueFromMessage(message);
    TVector<std::pair<TIssue*, const NIssue::NProto::IssueMessage*>> pending{{&result, &message}};
    while (!pending.empty()) {
        const auto [target, source] = pending.back();
        pending.pop_back();
        target->EndPosition.File = source->end_position().file();
        for (size_t index = 0; index < target->GetSubIssues().size(); ++index) {
            pending.emplace_back(target->GetSubIssues()[index].Get(), &source->issues(index));
        }
    }
    return result;
}

namespace {

// Keep direct casts independent of accidental changes to public enum numbering.
static_assert(static_cast<ui32>(ETranslationModeV1::SQL) == static_cast<ui32>(ETranslationMode::SQL));
static_assert(static_cast<ui32>(ETranslationModeV1::SExpr) == static_cast<ui32>(ETranslationMode::SExpr));
static_assert(static_cast<ui32>(ETranslationModeV1::Mkql) == static_cast<ui32>(ETranslationMode::Mkql));
static_assert(static_cast<ui32>(ETranslationModeV1::PG) == static_cast<ui32>(ETranslationMode::PG));
static_assert(static_cast<ui32>(EUserDataTypeV1::Library) == static_cast<ui32>(NUserData::EType::LIBRARY));
static_assert(static_cast<ui32>(EUserDataTypeV1::File) == static_cast<ui32>(NUserData::EType::FILE));
static_assert(static_cast<ui32>(EUserDataTypeV1::Udf) == static_cast<ui32>(NUserData::EType::UDF));
static_assert(static_cast<ui32>(EUserDataDispositionV1::Inline) == static_cast<ui32>(NUserData::EDisposition::INLINE));
static_assert(static_cast<ui32>(EUserDataDispositionV1::Resource) == static_cast<ui32>(NUserData::EDisposition::RESOURCE));
static_assert(static_cast<ui32>(EUserDataDispositionV1::ResourceFile) == static_cast<ui32>(NUserData::EDisposition::RESOURCE_FILE));
static_assert(static_cast<ui32>(EUserDataDispositionV1::Url) == static_cast<ui32>(NUserData::EDisposition::URL));
static_assert(static_cast<ui32>(EUserDataDispositionV1::FileSystem) == static_cast<ui32>(NUserData::EDisposition::FILESYSTEM));
static_assert(static_cast<int32_t>(ELogPriorityV1::Emergency) == TLOG_EMERG);
static_assert(static_cast<int32_t>(ELogPriorityV1::Alert) == TLOG_ALERT);
static_assert(static_cast<int32_t>(ELogPriorityV1::Critical) == TLOG_CRIT);
static_assert(static_cast<int32_t>(ELogPriorityV1::Error) == TLOG_ERR);
static_assert(static_cast<int32_t>(ELogPriorityV1::Warning) == TLOG_WARNING);
static_assert(static_cast<int32_t>(ELogPriorityV1::Notice) == TLOG_NOTICE);
static_assert(static_cast<int32_t>(ELogPriorityV1::Info) == TLOG_INFO);
static_assert(static_cast<int32_t>(ELogPriorityV1::Debug) == TLOG_DEBUG);
static_assert(static_cast<int32_t>(ELogPriorityV1::Resources) == TLOG_RESOURCES);

void EncodeUserData(const TVector<NUserData::TUserData>& values, NProto::TOptions& message) {
    for (const auto& data : values) {
        auto* item = message.AddUserData();
        item->SetType(static_cast<ui32>(data.Type));
        item->SetDisposition(static_cast<ui32>(data.Disposition));
        item->SetName(data.Name);
        item->SetContent(data.Content);
    }
}

void DecodeInternalSettings(const NProto::TOptions& message, TInternalProgramSettings& settings) {
    if (message.HasNodesAllocationLimit()) {
        settings.NodesAllocationLimit = message.GetNodesAllocationLimit();
    }
    if (message.HasStringsAllocationLimit()) {
        settings.StringsAllocationLimit = message.GetStringsAllocationLimit();
    }
    if (message.HasRepeatTransformLimit()) {
        settings.RepeatTransformLimit = message.GetRepeatTransformLimit();
    }
}

void DecodeUserData(const NProto::TOptions& message, TVector<NUserData::TUserData>& values) {
    for (const auto& item : message.GetUserData()) {
        DecodeEnum<EUserDataTypeV1>(item.GetType());
        DecodeEnum<EUserDataDispositionV1>(item.GetDisposition());
        values.push_back({static_cast<NUserData::EType>(item.GetType()),
                          static_cast<NUserData::EDisposition>(item.GetDisposition()), item.GetName(), item.GetContent()});
    }
}

void DecodeExecutionOptions(const NProto::TOptions& message, TProgramFactoryOptions& value) {
    if (message.HasNativeYtTypeFlags()) {
        value.NativeYtTypeFlags = message.GetNativeYtTypeFlags();
    }
    if (message.HasDeterministicTimeProviderSeed()) {
        value.DeterministicTimeProviderSeed = message.GetDeterministicTimeProviderSeed();
    }
    if (message.HasUseSystemColumns()) {
        value.UseSystemColumns = message.GetUseSystemColumns();
    }
    if (message.HasUseWorkerPool()) {
        value.UseWorkerPool = message.GetUseWorkerPool();
    }
    if (message.HasLangVer()) {
        value.LangVer = message.GetLangVer();
    }
}

void EncodeInputs(const TInputSpecBase& input, NProto::TCompile& message) {
    const auto& schemas = input.GetSchemas();
    const auto& virtualColumns = input.GetAllVirtualColumns();
    Y_ENSURE(schemas.size() == virtualColumns.size(), "Expected one virtual column map per input schema: "
                                                          << schemas.size() << " schemas, " << virtualColumns.size() << " maps");
    for (size_t index = 0; index < schemas.size(); ++index) {
        auto* item = message.AddInputs();
        item->SetSchema(NYT::NodeToYsonString(schemas[index]));
        for (const auto& [name, schema] : virtualColumns[index]) {
            auto* column = item->AddVirtualColumns();
            column->SetName(name);
            column->SetSchema(NYT::NodeToYsonString(schema));
        }
    }
}

} // namespace

void Encode(const TProgramFactoryOptions& value, NProto::TOptions& message) {
    message.SetUdfsDir(value.UdfsDir);
    message.SetLLVMSettings(value.LLVMSettings);
    message.SetBlockEngineSettings(value.BlockEngineSettings);
    message.SetNativeYtTypeFlags(value.NativeYtTypeFlags);
    if (value.DeterministicTimeProviderSeed) {
        message.SetDeterministicTimeProviderSeed(*value.DeterministicTimeProviderSeed);
    }
    message.SetUseSystemColumns(value.UseSystemColumns);
    message.SetUseWorkerPool(value.UseWorkerPool);
    message.SetLangVer(value.LangVer);
    message.SetIssueReportTarget(value.IssueReportTarget);
    message.SetRemoveUnsupportedPragmas(value.RemoveUnsupportedPragmas);
    if (value.InternalSettings.NodesAllocationLimit) {
        message.SetNodesAllocationLimit(*value.InternalSettings.NodesAllocationLimit);
    }
    if (value.InternalSettings.StringsAllocationLimit) {
        message.SetStringsAllocationLimit(*value.InternalSettings.StringsAllocationLimit);
    }
    if (value.InternalSettings.RepeatTransformLimit) {
        message.SetRepeatTransformLimit(*value.InternalSettings.RepeatTransformLimit);
    }
    EncodeUserData(value.UserData, message);
}

TProgramFactoryOptions Decode(const NProto::TOptions& message) {
    TProgramFactoryOptions value;
    if (message.HasUdfsDir()) {
        value.UdfsDir = message.GetUdfsDir();
    }
    if (message.HasLLVMSettings()) {
        value.LLVMSettings = message.GetLLVMSettings();
    }
    if (message.HasBlockEngineSettings()) {
        value.BlockEngineSettings = message.GetBlockEngineSettings();
    }
    DecodeExecutionOptions(message, value);
    if (message.HasIssueReportTarget()) {
        value.IssueReportTarget = message.GetIssueReportTarget();
    }
    if (message.HasRemoveUnsupportedPragmas()) {
        value.RemoveUnsupportedPragmas = message.GetRemoveUnsupportedPragmas();
    }
    DecodeInternalSettings(message, value.InternalSettings);
    DecodeUserData(message, value.UserData);
    return value;
}

NProto::TCompile Encode(const TInputSpecBase& input, const TOutputSpecBase& output,
                        TStringBuf query, ETranslationMode mode, ui16 syntaxVersion, ui32 processorMode) {
    NProto::TCompile message;
    EncodeInputs(input, message);
    message.SetOutputSchema(NYT::NodeToYsonString(output.GetSchema()));
    message.SetProvidesBlocks(input.ProvidesBlocks());
    message.SetAcceptsBlocks(output.AcceptsBlocks());
    message.SetHasOutputColumnsFilter(output.GetOutputColumnsFilter().Defined());
    if (output.GetOutputColumnsFilter()) {
        for (const auto& column : *output.GetOutputColumnsFilter()) {
            message.AddOutputColumnsFilter(column);
        }
    }
    message.SetQuery(TString(query));
    message.SetTranslationMode(static_cast<ui32>(mode));
    message.SetSyntaxVersion(syntaxVersion);
    message.SetProcessorMode(processorMode);
    return message;
}

TInputSpec::TInputSpec(const NProto::TCompile& message)
    : ProvidesBlocks_(message.GetProvidesBlocks())
{
    for (const auto& item : message.GetInputs()) {
        Schemas_.push_back(NYT::NodeFromYsonString(item.GetSchema()));
        auto& columns = AllVirtualColumns_.emplace_back();
        for (const auto& column : item.GetVirtualColumns()) {
            columns.emplace(column.GetName(), NYT::NodeFromYsonString(column.GetSchema()));
        }
    }
}

const TVector<NYT::TNode>& TInputSpec::GetSchemas() const {
    return Schemas_;
}
bool TInputSpec::ProvidesBlocks() const {
    return ProvidesBlocks_;
}

TOutputSpec::TOutputSpec(const NProto::TCompile& message)
    : Schema_(NYT::NodeFromYsonString(message.GetOutputSchema()))
    , AcceptsBlocks_(message.GetAcceptsBlocks())
{
    if (message.GetHasOutputColumnsFilter()) {
        THashSet<TString> columns(message.GetOutputColumnsFilter().begin(), message.GetOutputColumnsFilter().end());
        SetOutputColumnsFilter(columns);
    }
}

const NYT::TNode& TOutputSpec::GetSchema() const {
    return Schema_;
}
bool TOutputSpec::AcceptsBlocks() const {
    return AcceptsBlocks_;
}

} // namespace NYql::NPureCalc::NAbi
