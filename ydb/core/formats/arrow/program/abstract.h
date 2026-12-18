#pragma once
#include <ydb/core/formats/arrow/accessor/abstract/accessor.h>

#include <ydb/library/accessor/accessor.h>
#include <ydb/library/conclusion/result.h>
#include <ydb/library/conclusion/status.h>

#include <util/generic/string.h>

<<<<<<< HEAD
=======
#include <optional>
#include <ydb/library/conclusion/verify/verify.h>

>>>>>>> a940084a2c6 (Arrow: propagate verification failures through TConclusion (#63493))
namespace NKikimr::NArrow::NAccessor {
class TAccessorsCollection;
}

namespace NKikimr::NArrow::NSSA {

class IDataSource;

class IMemoryCalculationPolicy {
public:
    enum class EStage {
        Accessors = 0 /* "ACCESSORS" */,
        Filter = 1 /* "FILTER" */,
        Fetching = 2 /* "FETCHING" */,
        Merge = 3 /* "MERGE" */
    };

    virtual ~IMemoryCalculationPolicy() = default;

    virtual EStage GetStage() const = 0;
    virtual ui64 GetReserveMemorySize(
        const ui64 blobsSize, const ui64 rawSize, const std::optional<ui32> limit, const ui32 recordsCount) const = 0;
};

class TFilterCalculationPolicy: public IMemoryCalculationPolicy {
public:
    virtual EStage GetStage() const override {
        return EStage::Filter;
    }
    virtual ui64 GetReserveMemorySize(
        const ui64 blobsSize, const ui64 /*rawSize*/, const std::optional<ui32> /*limit*/, const ui32 /*recordsCount*/) const override {
        return blobsSize;
    }
};

class TFetchingCalculationPolicy: public IMemoryCalculationPolicy {
public:
    virtual EStage GetStage() const override {
        return EStage::Fetching;
    }
    virtual ui64 GetReserveMemorySize(
        const ui64 blobsSize, const ui64 rawSize, const std::optional<ui32> limit, const ui32 recordsCount) const override {
        if (limit && *limit < recordsCount) {
            return std::max<ui64>(blobsSize, rawSize * (1.0 * *limit) / recordsCount);
        } else {
            return std::max<ui64>(blobsSize, rawSize);
        }
    }
};

class TIndexCheckOperation {
public:
    enum class EOperation: ui32 {
        Equals,
        StartsWith,
        EndsWith,
        Contains,
        Less,
        Greater,
        LessOrEqual,
        GreaterOrEqual,
    };

private:
    const EOperation Operation;
    YDB_READONLY(bool, CaseSensitive, true);

public:
    TString GetSignalId() const {
        return TStringBuilder() << Operation << "::" << (CaseSensitive ? 1 : 0);
    }

    TString DebugString() const {
        return TStringBuilder() << "{" << Operation << "," << CaseSensitive << "}";
    }

    EOperation GetOperation() const {
        return Operation;
    }

    TIndexCheckOperation(const EOperation op, const bool caseSensitive)
        : Operation(op)
        , CaseSensitive(caseSensitive)
    {
    }

    explicit operator size_t() const {
        return (size_t)Operation;
    }

    bool operator==(const TIndexCheckOperation& op) const = default;
};

using IChunkedArray = NAccessor::IChunkedArray;
using TAccessorsCollection = NAccessor::TAccessorsCollection;

class TExecutionNodeContext {
private:
    YDB_ACCESSOR_DEF(THashSet<ui32>, RemoveResourceIds);

public:
};

class TColumnInfo {
private:
    bool GeneratedFlag = false;
    YDB_READONLY_DEF(std::string, ColumnName);
    YDB_READONLY(ui32, ColumnId, 0);
    explicit TColumnInfo(const ui32 columnId, const std::string& columnName, const bool generated)
        : GeneratedFlag(generated)
        , ColumnName(columnName)
        , ColumnId(columnId)
    {
    }

public:
    TString DebugString() const {
        return TStringBuilder() << (GeneratedFlag ? "G:" : "") << ColumnName;
    }

    static TColumnInfo Generated(const ui32 columnId, const std::string& columnName) {
        return TColumnInfo(columnId, columnName, true);
    }

    static TColumnInfo Original(const ui32 columnId, const std::string& columnName) {
        return TColumnInfo(columnId, columnName, false);
    }

    bool IsGenerated() const {
        return GeneratedFlag;
    }
};

class IColumnResolver {
public:
    virtual ~IColumnResolver() = default;
    virtual TString GetColumnName(ui32 id, bool required = true) const = 0;
    virtual std::optional<ui32> GetColumnIdOptional(const TString& name) const = 0;
    virtual bool IsColumnNotNull(ui32 id) const = 0;
    bool HasColumn(const ui32 id) const {
        return !!GetColumnName(id, false);
    }

    ui32 GetColumnIdVerified(const char* name) const {
        auto result = GetColumnIdOptional(name);
<<<<<<< HEAD
        AFL_VERIFY(!!result);
=======
        YDB_LOG_VERIFY_OR_THROW(!!result);
>>>>>>> a940084a2c6 (Arrow: propagate verification failures through TConclusion (#63493))
        return *result;
    }

    ui32 GetColumnIdVerified(const TString& name) const {
        auto result = GetColumnIdOptional(name);
<<<<<<< HEAD
        AFL_VERIFY(!!result);
=======
        YDB_LOG_VERIFY_OR_THROW(!!result);
>>>>>>> a940084a2c6 (Arrow: propagate verification failures through TConclusion (#63493))
        return *result;
    }

    ui32 GetColumnIdVerified(const std::string& name) const {
        auto result = GetColumnIdOptional(TString(name.data(), name.size()));
<<<<<<< HEAD
        AFL_VERIFY(!!result);
=======
        YDB_LOG_VERIFY_OR_THROW(!!result);
>>>>>>> a940084a2c6 (Arrow: propagate verification failures through TConclusion (#63493))
        return *result;
    }

    std::set<ui32> GetColumnIdsSetVerified(const std::set<TString>& columnNames) const {
        std::set<ui32> result;
        for (auto&& i : columnNames) {
<<<<<<< HEAD
            AFL_VERIFY(result.emplace(GetColumnIdVerified(i)).second);
=======
            YDB_LOG_VERIFY_OR_THROW(result.emplace(GetColumnIdVerified(i)).second);
>>>>>>> a940084a2c6 (Arrow: propagate verification failures through TConclusion (#63493))
        }
        return result;
    }
    virtual TColumnInfo GetDefaultColumn() const = 0;
};

class TSchemaColumnResolver: public IColumnResolver {
private:
    std::shared_ptr<arrow::Schema> Schema;

public:
    virtual TString GetColumnName(ui32 id, bool required = true) const override {
<<<<<<< HEAD
        AFL_VERIFY(id);
=======
        YDB_LOG_VERIFY_OR_THROW(id);
>>>>>>> a940084a2c6 (Arrow: propagate verification failures through TConclusion (#63493))
        if (id < (ui32)Schema->num_fields() + 1) {
            const std::string& name = Schema->field(id - 1)->name();
            return TString(name.data(), name.size());
        } else {
<<<<<<< HEAD
            AFL_VERIFY(!required);
=======
            YDB_LOG_VERIFY_OR_THROW(!required);
>>>>>>> a940084a2c6 (Arrow: propagate verification failures through TConclusion (#63493))
            return "";
        }
    }
    virtual std::optional<ui32> GetColumnIdOptional(const TString& name) const override {
        const int index = Schema->GetFieldIndex(name);
        if (index == -1) {
            return std::nullopt;
        } else {
            return index + 1;
        }
    }
    bool IsColumnNotNull(ui32 id) const override {
        return id && id <= (ui32)Schema->num_fields() && !Schema->field(id - 1)->nullable();
    }
    virtual TColumnInfo GetDefaultColumn() const override {
<<<<<<< HEAD
        AFL_VERIFY(false);
=======
        YDB_LOG_VERIFY_OR_THROW(false);
>>>>>>> a940084a2c6 (Arrow: propagate verification failures through TConclusion (#63493))
        return TColumnInfo::Generated(0, "");
    }
    TSchemaColumnResolver(const std::shared_ptr<arrow::Schema>& schema)
        : Schema(schema)
    {
    }
};

class TColumnChainInfo {
private:
    YDB_READONLY(ui32, ColumnId, 0);

public:
    TString DebugString() const {
        return ::ToString(ColumnId);
    }

    template <class TContainer>
    static std::vector<ui32> ExtractColumnIds(const TContainer& container) {
        std::vector<ui32> result;
        for (auto&& i : container) {
            result.emplace_back(i.GetColumnId());
        }
        return result;
    }

    template <class TContainer>
    static std::vector<TColumnChainInfo> BuildVector(const TContainer& container) {
        std::vector<TColumnChainInfo> result;
        for (auto&& i : container) {
            result.emplace_back(i);
        }
        return result;
    }

    static std::vector<TColumnChainInfo> BuildVector(const std::initializer_list<ui32> container) {
        std::vector<TColumnChainInfo> result;
        for (auto&& i : container) {
            result.emplace_back(i);
        }
        return result;
    }

    TColumnChainInfo(const ui32 columnId)
        : ColumnId(columnId)
    {
    }

    bool operator==(const TColumnChainInfo& item) const {
        return ColumnId == item.ColumnId;
    }
};

enum class EProcessorType {
    Unknown = 0,
    Const,
    Calculation,
    Projection,
    Filter,
    Aggregation,
    FetchOriginalData,
    AssembleOriginalData,
    CheckIndexData,
    CheckHeaderData,
    StreamLogic,
    ReserveMemory,
    // Stateless DISTINCT marker (see distinct_marker.h). Must not be treated as a real Filter:
    // TGraph::Collapse() AND-merges all Filter nodes, and the marker input is the (non-bool) key column.
    DistinctMarker
};

class TFetchingInfo {
private:
    YDB_READONLY(bool, RemoveCurrent, false);
    YDB_READONLY(bool, FullRestore, true);
    YDB_READONLY_DEF(std::vector<TString>, SubColumns);

public:
    static TFetchingInfo BuildFullRestore(const bool replace) {
        TFetchingInfo result;
        result.RemoveCurrent = replace;
        return result;
    }
    static TFetchingInfo BuildSubColumnsRestore(const std::vector<TString>& subColumns) {
        TFetchingInfo result;
        result.FullRestore = false;
        result.SubColumns = subColumns;
        return result;
    }
};

class TProcessorContext;

class IResourcesAggregator {
private:
    virtual TConclusionStatus DoExecute(
        const std::vector<std::unique_ptr<TAccessorsCollection>>& sources, TAccessorsCollection& collectionResult) const = 0;

public:
    virtual ~IResourcesAggregator() = default;

    [[nodiscard]] TConclusionStatus Execute(
        const std::vector<std::unique_ptr<TAccessorsCollection>>& sources, TAccessorsCollection& collectionResult) const {
        return DoExecute(sources, collectionResult);
    }
};

class TCompositeResourcesAggregator: public IResourcesAggregator {
private:
    std::vector<std::shared_ptr<IResourcesAggregator>> Aggregators;
    virtual TConclusionStatus DoExecute(
        const std::vector<std::unique_ptr<TAccessorsCollection>>& sources, TAccessorsCollection& collectionResult) const override {
        for (auto&& i : Aggregators) {
            auto conclusion = i->Execute(sources, collectionResult);
            if (conclusion.IsFail()) {
                return conclusion;
            }
        }
        return TConclusionStatus::Success();
    }

public:
    TCompositeResourcesAggregator(const std::vector<std::shared_ptr<IResourcesAggregator>>& aggregators)
        : Aggregators(aggregators)
    {
<<<<<<< HEAD
        AFL_VERIFY(Aggregators.size());
=======
        YDB_LOG_VERIFY_OR_THROW(Aggregators.size());
>>>>>>> a940084a2c6 (Arrow: propagate verification failures through TConclusion (#63493))
    }
};

class IAsyncJob {
public:
    virtual ~IAsyncJob() = default;
};

class TExecutionResult {
private:
    std::shared_ptr<IAsyncJob> AsyncJob;

    TExecutionResult() = default;

public:
    static TExecutionResult Done() {
        return TExecutionResult();
    }

    static TExecutionResult Pending(std::shared_ptr<IAsyncJob>&& job) {
<<<<<<< HEAD
        AFL_VERIFY(job);
=======
        YDB_LOG_VERIFY_OR_THROW(job);
>>>>>>> a940084a2c6 (Arrow: propagate verification failures through TConclusion (#63493))
        TExecutionResult result;
        result.AsyncJob = std::move(job);
        return result;
    }

    bool IsPending() const {
        return !!AsyncJob;
    }

    std::shared_ptr<IAsyncJob> ExtractPendingJob() {
<<<<<<< HEAD
        AFL_VERIFY(AsyncJob);
=======
        YDB_LOG_VERIFY_OR_THROW(AsyncJob);
>>>>>>> a940084a2c6 (Arrow: propagate verification failures through TConclusion (#63493))
        return std::move(AsyncJob);
    }

    TString DebugString() const {
        return AsyncJob ? "Pending" : "Done";
    }
};

class IResourceProcessor {
private:
    YDB_READONLY_DEF(std::vector<TColumnChainInfo>, Input);
    YDB_READONLY_DEF(std::vector<TColumnChainInfo>, Output);
    YDB_READONLY(EProcessorType, ProcessorType, EProcessorType::Unknown);

    virtual TConclusion<TExecutionResult> DoExecute(const TProcessorContext& context, const TExecutionNodeContext& nodeContext) const = 0;

    virtual NJson::TJsonValue DoDebugJson() const {
        return NJson::JSON_MAP;
    }
    virtual ui64 DoGetWeight() const {
        return 0;
    }
    virtual TString DoGetSignalCategoryName() const {
        return ::ToString(ProcessorType);
    }

public:
    virtual std::shared_ptr<IResourcesAggregator> BuildResultsAggregator() const {
        return nullptr;
    }

    TString GetSignalCategoryName() const {
        return DoGetSignalCategoryName();
    }

    virtual bool HasSubColumns() const {
        return false;
    }

    ui64 GetWeight() const {
        return DoGetWeight();
    }

    virtual bool IsAggregation() const = 0;

    virtual ~IResourceProcessor() = default;

    NJson::TJsonValue DebugJson() const;

    void ExchangeInput(const ui32 resourceIdFrom, const ui32 resourceIdTo) {
        bool found = false;
        for (auto&& i : Input) {
<<<<<<< HEAD
            AFL_VERIFY(i.GetColumnId() != resourceIdTo);
            if (i.GetColumnId() == resourceIdFrom) {
                AFL_VERIFY(!found);
=======
            YDB_LOG_VERIFY_OR_THROW(i.GetColumnId() != resourceIdTo);
            if (i.GetColumnId() == resourceIdFrom) {
                YDB_LOG_VERIFY_OR_THROW(!found);
>>>>>>> a940084a2c6 (Arrow: propagate verification failures through TConclusion (#63493))
                found = true;
                i = TColumnChainInfo(resourceIdTo);
            }
        }
<<<<<<< HEAD
        AFL_VERIFY(found);
=======
        YDB_LOG_VERIFY_OR_THROW(found);
>>>>>>> a940084a2c6 (Arrow: propagate verification failures through TConclusion (#63493))
    }

    void AddInput(const ui32 resourceId) {
        for (auto&& i : Input) {
<<<<<<< HEAD
            AFL_VERIFY(i.GetColumnId() != resourceId);
=======
            YDB_LOG_VERIFY_OR_THROW(i.GetColumnId() != resourceId);
>>>>>>> a940084a2c6 (Arrow: propagate verification failures through TConclusion (#63493))
        }
        Input.emplace_back(TColumnChainInfo(resourceId));
    }

    void AddOutput(const ui32 resourceId) {
        for (auto&& i : Output) {
<<<<<<< HEAD
            AFL_VERIFY(i.GetColumnId() != resourceId);
=======
            YDB_LOG_VERIFY_OR_THROW(i.GetColumnId() != resourceId);
>>>>>>> a940084a2c6 (Arrow: propagate verification failures through TConclusion (#63493))
        }
        Output.emplace_back(TColumnChainInfo(resourceId));
    }

    void RemoveInput(const ui32 resourceId) {
        for (ui32 idx = 0; idx < Input.size(); ++idx) {
            if (Input[idx].GetColumnId() == resourceId) {
                std::swap(Input[idx], Input.back());
                Input.pop_back();
                return;
            }
        }
<<<<<<< HEAD
        AFL_VERIFY(false);
=======
        YDB_LOG_VERIFY_OR_THROW(false);
>>>>>>> a940084a2c6 (Arrow: propagate verification failures through TConclusion (#63493))
    }

    bool HasInput(const ui32 resourceId) {
        for (ui32 idx = 0; idx < Input.size(); ++idx) {
            if (Input[idx].GetColumnId() == resourceId) {
                return true;
            }
        }
        return false;
    }

    void SetOutputResourceIdOnce(const ui32 resourceId) {
<<<<<<< HEAD
        AFL_VERIFY(Output.size() == 1)("size", Output.size());
=======
        YDB_LOG_VERIFY_OR_THROW(Output.size() == 1,
            {"size", Output.size()});
>>>>>>> a940084a2c6 (Arrow: propagate verification failures through TConclusion (#63493))
        Output.front() = TColumnChainInfo(resourceId);
    }

    ui32 GetOutputColumnIdOnce() const {
<<<<<<< HEAD
        AFL_VERIFY(Output.size() == 1)("size", Output.size());
=======
        YDB_LOG_VERIFY_OR_THROW(Output.size() == 1,
            {"size", Output.size()});
>>>>>>> a940084a2c6 (Arrow: propagate verification failures through TConclusion (#63493))
        return Output.front().GetColumnId();
    }

    ui32 GetInputColumnIdOnce() const {
<<<<<<< HEAD
        AFL_VERIFY(Input.size() == 1)("size", Input.size());
=======
        YDB_LOG_VERIFY_OR_THROW(Input.size() == 1,
            {"size", Input.size()});
>>>>>>> a940084a2c6 (Arrow: propagate verification failures through TConclusion (#63493))
        return Input.front().GetColumnId();
    }

    IResourceProcessor(std::vector<TColumnChainInfo>&& input, std::vector<TColumnChainInfo>&& output, const EProcessorType type)
        : Input(std::move(input))
        , Output(std::move(output))
        , ProcessorType(type)
    {
    }

    [[nodiscard]] TConclusion<TExecutionResult> Execute(const TProcessorContext& context, const TExecutionNodeContext& nodeContext) const;
};

class TResourceProcessorStep {
private:
    using TBase = TProcessorContext;
    std::vector<TColumnChainInfo> ColumnsToFetch;
    std::vector<TColumnChainInfo> OriginalColumnsToUse;
    std::vector<TColumnChainInfo> ColumnsToDrop;
    YDB_READONLY_DEF(std::shared_ptr<IResourceProcessor>, Processor);

public:
    const std::vector<TColumnChainInfo>& GetColumnsToFetch() const {
        return ColumnsToFetch;
    }
    const std::vector<TColumnChainInfo>& GetOriginalColumnsToUse() const {
        return OriginalColumnsToUse;
    }
    const std::vector<TColumnChainInfo>& GetColumnsToDrop() const {
        return ColumnsToDrop;
    }

    NJson::TJsonValue DebugJson() const;

    TResourceProcessorStep(std::vector<TColumnChainInfo>&& toFetch, std::vector<TColumnChainInfo>&& originalToUse,
        std::shared_ptr<IResourceProcessor>&& processor, std::vector<TColumnChainInfo>&& toDrop)
        : ColumnsToFetch(std::move(toFetch))
        , OriginalColumnsToUse(std::move(originalToUse))
        , ColumnsToDrop(std::move(toDrop))
        , Processor(std::move(processor))
    {
<<<<<<< HEAD
        AFL_VERIFY(Processor);
=======
        YDB_LOG_VERIFY_OR_THROW(Processor);
>>>>>>> a940084a2c6 (Arrow: propagate verification failures through TConclusion (#63493))
    }

    const IResourceProcessor* operator->() const {
        return Processor.get();
    }

    const IResourceProcessor& operator*() const {
        return *Processor;
    }
};

}   // namespace NKikimr::NArrow::NSSA
