#pragma once
#include "collection.h"
#include "graph_execute.h"

#include <ydb/core/formats/arrow/accessor/abstract/accessor.h>
#include <ydb/core/formats/arrow/accessor/common/chunk_data.h>
#include <ydb/core/formats/arrow/accessor/sub_columns/sub_column_name.h>

#include <util/digest/fnv.h>
#include <util/digest/numeric.h>

#include <ranges>
#include <ydb/library/conclusion/verify/verify.h>

namespace NKikimr::NArrow::NSSA {

class TProcessorContext;

class IFetchLogic {
private:
    YDB_READONLY(ui32, EntityId, 0);

public:
    IFetchLogic(const ui32 id)
        : EntityId(id) {
    }
};

class IDataSource {
public:
    class TDataAddress {
    private:
        YDB_READONLY(ui32, ColumnId, 0);
        YDB_READONLY_DEF(TString, ColumnName);
        std::optional<bool> IsFullColumn;
        THashSet<NAccessor::NSubColumns::TCanonicalSubColumnName> SubColumnNames;
        bool UseDictionaryOnly = false;

    public:
        bool GetUseDictionaryOnly() const {
            return UseDictionaryOnly;
        }

        void SetUseDictionaryOnly(const bool value) {
            UseDictionaryOnly = value;
        }

        TDataAddress SelectSubColumns(const THashSet<NAccessor::NSubColumns::TCanonicalSubColumnName>& selected) const {
<<<<<<< HEAD
            AFL_VERIFY(selected.size());
            TDataAddress result(ColumnId, ColumnName, std::nullopt);
            for (auto&& i : selected) {
                if (!i) {
                    AFL_VERIFY(selected.size() == 1);
                    continue;
                }
                AFL_VERIFY(SubColumnNames.contains(i));
=======
            YDB_LOG_VERIFY_OR_THROW(selected.size());
            TDataAddress result(ColumnId, ColumnName, std::nullopt);
            for (auto&& i : selected) {
                if (!i) {
                    YDB_LOG_VERIFY_OR_THROW(selected.size() == 1);
                    continue;
                }
                YDB_LOG_VERIFY_OR_THROW(SubColumnNames.contains(i));
>>>>>>> a940084a2c6 (Arrow: propagate verification failures through TConclusion (#63493))
                result.AddSubColumnName(i);
            }
            if (UseDictionaryOnly) {
                result.SetUseDictionaryOnly(true);
            }
            return result;
        }

        bool HasSubColumns() const {
            return SubColumnNames.size();
        }

        const THashSet<NAccessor::NSubColumns::TCanonicalSubColumnName>& GetSubColumnNames(const bool withEmptyKey) const {
            if (SubColumnNames.size() || !withEmptyKey) {
                return SubColumnNames;
            } else {
                static THashSet<NAccessor::NSubColumns::TCanonicalSubColumnName> subColumns = { {} };
                return subColumns;
            }
        }

        explicit TDataAddress(
            const ui32 columnId, const TString& columnName, const std::optional<NAccessor::NSubColumns::TCanonicalSubColumnName>& subColumnName)
            : ColumnId(columnId)
            , ColumnName(columnName) {
<<<<<<< HEAD
            AFL_VERIFY(!!ColumnName);
=======
            YDB_LOG_VERIFY_OR_THROW(!!ColumnName);
>>>>>>> a940084a2c6 (Arrow: propagate verification failures through TConclusion (#63493))
            if (subColumnName) {
                AddSubColumnName(*subColumnName);
            }
        }

        void MergeFrom(const TDataAddress& addr) {
<<<<<<< HEAD
            AFL_VERIFY(ColumnId == addr.ColumnId);
            AFL_VERIFY(ColumnName == addr.ColumnName);
=======
            YDB_LOG_VERIFY_OR_THROW(ColumnId == addr.ColumnId);
            YDB_LOG_VERIFY_OR_THROW(ColumnName == addr.ColumnName);
>>>>>>> a940084a2c6 (Arrow: propagate verification failures through TConclusion (#63493))
            if (addr.UseDictionaryOnly) {
                UseDictionaryOnly = true;
            }
            if (IsFullColumn) {
<<<<<<< HEAD
                AFL_VERIFY(!!addr.IsFullColumn);
=======
                YDB_LOG_VERIFY_OR_THROW(!!addr.IsFullColumn);
>>>>>>> a940084a2c6 (Arrow: propagate verification failures through TConclusion (#63493))
                if (IsFullColumn == addr.IsFullColumn && !*IsFullColumn) {
                    SubColumnNames.insert(addr.SubColumnNames.begin(), addr.SubColumnNames.end());
                } else {
                    IsFullColumn = true;
                    SubColumnNames.clear();
                }
            } else {
                IsFullColumn = addr.IsFullColumn;
                SubColumnNames = addr.SubColumnNames;
            }
        }

        void AddSubColumnName(const NAccessor::NSubColumns::TCanonicalSubColumnName& scName) {
            if (!IsFullColumn) {
                IsFullColumn = !scName;
            } else {
<<<<<<< HEAD
                AFL_VERIFY(*IsFullColumn == !scName);
            }
            if (!!scName) {
                AFL_VERIFY(SubColumnNames.emplace(scName).second);
=======
                YDB_LOG_VERIFY_OR_THROW(*IsFullColumn == !scName);
            }
            if (!!scName) {
                YDB_LOG_VERIFY_OR_THROW(SubColumnNames.emplace(scName).second);
>>>>>>> a940084a2c6 (Arrow: propagate verification failures through TConclusion (#63493))
            }
        }

        NJson::TJsonValue DebugJson() const {
            NJson::TJsonValue result = NJson::JSON_MAP;
            result.InsertValue("id", ColumnId);
            result.InsertValue("name", ColumnName);
            if (SubColumnNames.size()) {
                result.InsertValue("sub", JoinSeq(",", SubColumnNames | std::views::transform([](const auto& name) -> const TString& {
                    return name.GetValue();
                })));
            }
            if (UseDictionaryOnly) {
                result.InsertValue("dict_only", true);
            }
            return result;
        }

        ui64 GetWeight() const {
            return SubColumnNames.size() ? 1 : 2;
        }
    };

    class TFetchHeaderContext {
    private:
        YDB_READONLY(ui32, ColumnId, 0);
        YDB_READONLY_DEF(THashSet<NAccessor::NSubColumns::TCanonicalSubColumnName>, SubColumnNames);

    public:
        NJson::TJsonValue DebugJson() const {
            NJson::TJsonValue result = NJson::JSON_MAP;
            result.InsertValue("cid", ColumnId);
            if (SubColumnNames.size()) {
                result.InsertValue("sc", JoinSeq(",", SubColumnNames | std::views::transform([](const auto& name) -> const TString& {
                    return name.GetValue();
                })));
            }
            return result;
        }

        ui64 GetWeight() const {
            return 1;
        }

        TFetchHeaderContext(const ui32 columnId, const THashSet<NAccessor::NSubColumns::TCanonicalSubColumnName>& subColumnNames)
            : ColumnId(columnId)
            , SubColumnNames(subColumnNames) {
        }

        void AddSubColumn(const NAccessor::NSubColumns::TCanonicalSubColumnName& subColumnName) {
            AFL_VERIFY(SubColumnNames.emplace(subColumnName).second);
        }

        void MergeFrom(const TFetchHeaderContext& ctx) {
            AFL_VERIFY(ColumnId == ctx.GetColumnId());
            SubColumnNames.insert(ctx.SubColumnNames.begin(), ctx.SubColumnNames.end());
        }
    };

    class TFetchIndexContext {
    public:
        using TOperation = TIndexCheckOperation;

        class TOperationsBySubColumn {
        private:
            std::optional<bool> FullColumnOperations;
            THashMap<NAccessor::NSubColumns::TCanonicalSubColumnName, THashSet<TOperation>> Data;

        public:
            const THashMap<NAccessor::NSubColumns::TCanonicalSubColumnName, THashSet<TOperation>>& GetData() const {
                return Data;
            }

            bool HasSubColumns() const {
<<<<<<< HEAD
                AFL_VERIFY(FullColumnOperations);
=======
                YDB_LOG_VERIFY_OR_THROW(FullColumnOperations);
>>>>>>> a940084a2c6 (Arrow: propagate verification failures through TConclusion (#63493))
                return !*FullColumnOperations;
            }

            TOperationsBySubColumn& Add(
                const NAccessor::NSubColumns::TCanonicalSubColumnName& subColumn, const TOperation operation, const bool strict = true) {
                if (FullColumnOperations) {
<<<<<<< HEAD
                    AFL_VERIFY(*FullColumnOperations == !subColumn);
=======
                    YDB_LOG_VERIFY_OR_THROW(*FullColumnOperations == !subColumn);
>>>>>>> a940084a2c6 (Arrow: propagate verification failures through TConclusion (#63493))
                } else {
                    FullColumnOperations = !subColumn;
                }
                if (strict) {
<<<<<<< HEAD
                    AFL_VERIFY(Data[subColumn].emplace(operation).second);
=======
                    YDB_LOG_VERIFY_OR_THROW(Data[subColumn].emplace(operation).second);
>>>>>>> a940084a2c6 (Arrow: propagate verification failures through TConclusion (#63493))
                } else {
                    Data[subColumn].emplace(operation);
                }
                return *this;
            }
        };

    private:
        YDB_READONLY(ui32, ColumnId, 0);
        YDB_READONLY_DEF(TOperationsBySubColumn, OperationsBySubColumn);

    public:
        NJson::TJsonValue DebugJson() const {
            NJson::TJsonValue result = NJson::JSON_MAP;
            result.InsertValue("cid", ColumnId);
            for (auto&& i : OperationsBySubColumn.GetData()) {
                auto& subColumnJson = result.InsertValue(i.first.GetValue(), NJson::JSON_ARRAY);
                for (auto&& op : i.second) {
                    subColumnJson.AppendValue(op.DebugString());
                }
            }
            return result;
        }

        ui64 GetWeight() const {
            ui64 w = 0;
            for (auto&& i : OperationsBySubColumn.GetData()) {
                w += i.second.size() * (i.first ? 1 : 2);
            }
            return w;
        }

        void MergeFrom(const TFetchIndexContext& ctx) {
<<<<<<< HEAD
            AFL_VERIFY(ColumnId == ctx.GetColumnId());
            AFL_VERIFY(ctx.OperationsBySubColumn.GetData().size());
=======
            YDB_LOG_VERIFY_OR_THROW(ColumnId == ctx.GetColumnId());
            YDB_LOG_VERIFY_OR_THROW(ctx.OperationsBySubColumn.GetData().size());
>>>>>>> a940084a2c6 (Arrow: propagate verification failures through TConclusion (#63493))
            for (auto&& [subColumnName, operators] : ctx.OperationsBySubColumn.GetData()) {
                for (auto&& op : operators) {
                    OperationsBySubColumn.Add(subColumnName, op, false);
                }
            }
        }

        TFetchIndexContext(const ui32 columnId, const TOperationsBySubColumn& operationsBySubColumn)
            : ColumnId(columnId)
            , OperationsBySubColumn(operationsBySubColumn) {
<<<<<<< HEAD
            AFL_VERIFY(OperationsBySubColumn.GetData().size());
=======
            YDB_LOG_VERIFY_OR_THROW(OperationsBySubColumn.GetData().size());
>>>>>>> a940084a2c6 (Arrow: propagate verification failures through TConclusion (#63493))
        }
    };

    class TCheckIndexContext {
    private:
        YDB_READONLY(ui32, ColumnId, 0);
        NAccessor::NSubColumns::TCanonicalSubColumnName SubColumnName;
        TIndexCheckOperation Operation;
        YDB_READONLY_DEF(TString, ColumnName);

    public:
        const NAccessor::NSubColumns::TCanonicalSubColumnName& GetSubColumnName() const {
            return SubColumnName;
        }

        TCheckIndexContext(const ui32 columnId, const NAccessor::NSubColumns::TCanonicalSubColumnName& subColumnName,
            const TIndexCheckOperation& operation, const TString& columnName = {})
            : ColumnId(columnId)
            , SubColumnName(subColumnName)
            , Operation(operation)
            , ColumnName(columnName) {
        }

        const TIndexCheckOperation& GetOperation() const {
            return Operation;
        }

        bool operator==(const TCheckIndexContext& item) const {
            return std::tie(ColumnId, SubColumnName, Operation) == std::tie(item.ColumnId, item.SubColumnName, item.Operation);
        }

        operator size_t() const {
            return CombineHashes<ui64>((ui64)Operation, CombineHashes<ui64>(ColumnId, SubColumnName.GetHash()));
        }
    };

    class TCheckHeaderContext {
    private:
        YDB_READONLY(ui32, ColumnId, 0);
        YDB_READONLY_DEF(NAccessor::NSubColumns::TCanonicalSubColumnName, SubColumnName);

    public:
        TCheckHeaderContext(const ui32 columnId, const NAccessor::NSubColumns::TCanonicalSubColumnName& subColumnName)
            : ColumnId(columnId)
            , SubColumnName(subColumnName) {
        }
    };

private:
    virtual TConclusion<std::shared_ptr<NArrow::NSSA::IFetchLogic>> DoStartFetchData(
        const TProcessorContext& context, const TDataAddress& addr) = 0;
    virtual TConclusionStatus DoAssembleAccessor(const TProcessorContext& context, const ui32 columnId, const TString& subColumnName) = 0;

    virtual TConclusion<std::vector<std::shared_ptr<NArrow::NSSA::IFetchLogic>>> DoStartFetchIndex(
        const TProcessorContext& context, const TFetchIndexContext& fetchContext) = 0;
    virtual TConclusion<NArrow::TColumnFilter> DoCheckIndex(
        const TProcessorContext& context, const TCheckIndexContext& fetchContext, const std::shared_ptr<arrow::Scalar>& value) = 0;

    virtual TConclusion<std::shared_ptr<NArrow::NSSA::IFetchLogic>> DoStartFetchHeader(
        const TProcessorContext& context, const TFetchHeaderContext& fetchContext) = 0;
    virtual TConclusion<NArrow::TColumnFilter> DoCheckHeader(const TProcessorContext& context, const TCheckHeaderContext& fetchContext) = 0;

    virtual TConclusion<TExecutionResult> DoStartFetch(
        const NArrow::NSSA::TProcessorContext& context, const std::vector<std::shared_ptr<NArrow::NSSA::IFetchLogic>>& fetchers) = 0;

    // A previous fetch of this entity can still sit in the scan stage after an AND/OR short-circuit skipped its
    // assembler. Default is a no-op: in-memory sources have no such leftover.
    virtual TConclusionStatus DoApplyPendingFetcher(const TProcessorContext& /*context*/, const ui32 /*entityId*/) {
        return TConclusionStatus::Success();
    }

    virtual TConclusion<TExecutionResult> DoStartReserveMemory(const NArrow::NSSA::TProcessorContext& /*context*/,
        const THashMap<ui32, IDataSource::TDataAddress>& /*columns*/, const THashMap<ui32, IDataSource::TFetchIndexContext>& /*indexes*/,
        const THashMap<ui32, IDataSource::TFetchHeaderContext>& /*headers*/,
        const std::shared_ptr<NArrow::NSSA::IMemoryCalculationPolicy>& /*policy*/) {
        return TExecutionResult::Done();
    }

public:
    virtual ~IDataSource() = default;

    TConclusion<TExecutionResult> StartReserveMemory(const NArrow::NSSA::TProcessorContext& context,
        const THashMap<ui32, IDataSource::TDataAddress>& columns, const THashMap<ui32, IDataSource::TFetchIndexContext>& indexes,
<<<<<<< HEAD
        const THashMap<ui32, IDataSource::TFetchHeaderContext>& headers, const std::shared_ptr<NArrow::NSSA::IMemoryCalculationPolicy>& policy) {
        AFL_VERIFY(policy);
        return DoStartReserveMemory(context, columns, indexes, headers, policy);
=======
        const std::shared_ptr<NArrow::NSSA::IMemoryCalculationPolicy>& policy) {
        YDB_LOG_VERIFY_OR_THROW(policy);
        return DoStartReserveMemory(context, columns, indexes, policy);
>>>>>>> a940084a2c6 (Arrow: propagate verification failures through TConclusion (#63493))
    }

    TConclusion<TExecutionResult> StartFetch(
        const NArrow::NSSA::TProcessorContext& context, const std::vector<std::shared_ptr<NArrow::NSSA::IFetchLogic>>& fetchers) {
        return DoStartFetch(context, fetchers);
    }

    [[nodiscard]] TConclusion<std::shared_ptr<NArrow::NSSA::IFetchLogic>> StartFetchHeader(
        const TProcessorContext& context, const TFetchHeaderContext& fetchContext);

    TConclusion<NArrow::TColumnFilter> CheckHeader(const TProcessorContext& context, const TCheckHeaderContext& fetchContext) {
        return DoCheckHeader(context, fetchContext);
    }

    [[nodiscard]] TConclusion<std::vector<std::shared_ptr<NArrow::NSSA::IFetchLogic>>> StartFetchIndex(
        const TProcessorContext& context, const TFetchIndexContext& fetchContext) {
        return DoStartFetchIndex(context, fetchContext);
    }

    TConclusion<NArrow::TColumnFilter> CheckIndex(
        const TProcessorContext& context, const TCheckIndexContext& fetchContext, const std::shared_ptr<arrow::Scalar>& value) {
        return DoCheckIndex(context, fetchContext, value);
    }

    // Fetches only the part of addr that is not in the resources yet. An empty result means nothing is left to fetch.
    [[nodiscard]] TConclusion<std::shared_ptr<NArrow::NSSA::IFetchLogic>> StartFetchData(
        const TProcessorContext& context, const TDataAddress& addr);

    TConclusionStatus AssembleAccessor(const TProcessorContext& context, const ui32 columnId, const TString& subColumnName) {
        return DoAssembleAccessor(context, columnId, subColumnName);
    }
};

class TProcessorContext {
private:
    std::unique_ptr<NAccessor::TAccessorsCollection> Resources;
    IDataSource& DataSource;
    YDB_READONLY_DEF(std::optional<ui32>, Limit);
    YDB_READONLY(bool, Reverse, false);
    bool Extracted = false;

public:
    bool HasResources() const {
        return !Extracted && !!Resources;
    }

    const NAccessor::TAccessorsCollection* GetResourcesOptional() const {
        return HasResources() ? Resources.get() : nullptr;
    }

    const NAccessor::TAccessorsCollection& GetResources() const {
<<<<<<< HEAD
        AFL_VERIFY(HasResources());
=======
        YDB_LOG_VERIFY_OR_THROW(HasResources());
>>>>>>> a940084a2c6 (Arrow: propagate verification failures through TConclusion (#63493))
        return *Resources;
    }

    NAccessor::TAccessorsCollection& MutableResources() const {
<<<<<<< HEAD
        AFL_VERIFY(HasResources());
=======
        YDB_LOG_VERIFY_OR_THROW(HasResources());
>>>>>>> a940084a2c6 (Arrow: propagate verification failures through TConclusion (#63493))
        return *Resources;
    }

    std::unique_ptr<NAccessor::TAccessorsCollection> ExtractResources() {
<<<<<<< HEAD
        AFL_VERIFY(HasResources());
=======
        YDB_LOG_VERIFY_OR_THROW(HasResources());
>>>>>>> a940084a2c6 (Arrow: propagate verification failures through TConclusion (#63493))
        Extracted = true;
        return std::move(Resources);
    }

    IDataSource& GetDataSource() const {
        return DataSource;
    }

    template <class T>
    T& GetDataSourceVerifiedAs() const {
        auto* result = dynamic_cast<T*>(&DataSource);
<<<<<<< HEAD
        AFL_VERIFY(result);
=======
        YDB_LOG_VERIFY_OR_THROW(result);
>>>>>>> a940084a2c6 (Arrow: propagate verification failures through TConclusion (#63493))
        return *result;
    }

    TProcessorContext(IDataSource& dataSource, std::unique_ptr<NAccessor::TAccessorsCollection>&& resources, const std::optional<ui32> limit,
        const bool reverse)
        : Resources(std::move(resources))
        , DataSource(dataSource)
        , Limit(limit)
        , Reverse(reverse) {
<<<<<<< HEAD
        AFL_VERIFY(!!Resources);
=======
        YDB_LOG_VERIFY_OR_THROW(!!Resources);
>>>>>>> a940084a2c6 (Arrow: propagate verification failures through TConclusion (#63493))
    }
};

class TFailDataSource: public IDataSource {
private:
    virtual TConclusion<TExecutionResult> DoStartFetch(const NArrow::NSSA::TProcessorContext& /*context*/,
        const std::vector<std::shared_ptr<NArrow::NSSA::IFetchLogic>>& /*fetchers*/) override {
<<<<<<< HEAD
        AFL_VERIFY(false);
=======
        YDB_LOG_VERIFY_OR_THROW(false);
>>>>>>> a940084a2c6 (Arrow: propagate verification failures through TConclusion (#63493))
        return TExecutionResult::Done();
    }
    virtual TConclusion<std::shared_ptr<NArrow::NSSA::IFetchLogic>> DoStartFetchHeader(
        const TProcessorContext& /*context*/, const TFetchHeaderContext& /*fetchContext*/) override {
        AFL_VERIFY(false);
        return std::shared_ptr<NArrow::NSSA::IFetchLogic>();
    }
    virtual TConclusion<NArrow::TColumnFilter> DoCheckHeader(
        const TProcessorContext& /*context*/, const TCheckHeaderContext& /*fetchContext*/) override {
        AFL_VERIFY(false);
        return TColumnFilter::BuildAllowFilter();
    }
    virtual TConclusion<std::shared_ptr<NArrow::NSSA::IFetchLogic>> DoStartFetchData(
        const TProcessorContext& /*context*/, const TDataAddress& /*addr*/) override {
<<<<<<< HEAD
        AFL_VERIFY(false);
=======
        YDB_LOG_VERIFY_OR_THROW(false);
>>>>>>> a940084a2c6 (Arrow: propagate verification failures through TConclusion (#63493))
        return std::shared_ptr<NArrow::NSSA::IFetchLogic>();
    }
    virtual TConclusionStatus DoAssembleAccessor(
        const TProcessorContext& /*context*/, const ui32 /*columnId*/, const TString& /*subColumnName*/) override {
<<<<<<< HEAD
        AFL_VERIFY(false);
=======
        YDB_LOG_VERIFY_OR_THROW(false);
>>>>>>> a940084a2c6 (Arrow: propagate verification failures through TConclusion (#63493))
        return TConclusionStatus::Fail("unreachable");
    }
    virtual TConclusion<std::vector<std::shared_ptr<NArrow::NSSA::IFetchLogic>>> DoStartFetchIndex(
        const TProcessorContext& /*context*/, const TFetchIndexContext& /*fetchContext*/) override {
<<<<<<< HEAD
        AFL_VERIFY(false);
=======
        YDB_LOG_VERIFY_OR_THROW(false);
>>>>>>> a940084a2c6 (Arrow: propagate verification failures through TConclusion (#63493))
        return std::vector<std::shared_ptr<NArrow::NSSA::IFetchLogic>>();
    }
    virtual TConclusion<NArrow::TColumnFilter> DoCheckIndex(const TProcessorContext& /*context*/, const TCheckIndexContext& /*fetchContext*/,
        const std::shared_ptr<arrow::Scalar>& /*value*/) override {
<<<<<<< HEAD
        AFL_VERIFY(false);
=======
        YDB_LOG_VERIFY_OR_THROW(false);
>>>>>>> a940084a2c6 (Arrow: propagate verification failures through TConclusion (#63493))
        return NArrow::TColumnFilter::BuildAllowFilter();
    }
};

class TFakeDataSource: public IDataSource {
private:
    virtual TConclusion<TExecutionResult> DoStartFetch(const NArrow::NSSA::TProcessorContext& /*context*/,
        const std::vector<std::shared_ptr<NArrow::NSSA::IFetchLogic>>& /*fetchers*/) override {
        return TExecutionResult::Done();
    }
    virtual TConclusion<std::shared_ptr<NArrow::NSSA::IFetchLogic>> DoStartFetchHeader(
        const TProcessorContext& /*context*/, const TFetchHeaderContext& /*fetchContext*/) override {
        return std::shared_ptr<NArrow::NSSA::IFetchLogic>();
    }
    virtual TConclusion<NArrow::TColumnFilter> DoCheckHeader(
        const TProcessorContext& /*context*/, const TCheckHeaderContext& /*fetchContext*/) override {
        return TColumnFilter::BuildAllowFilter();
    }
    virtual TConclusion<std::shared_ptr<NArrow::NSSA::IFetchLogic>> DoStartFetchData(
        const TProcessorContext& /*context*/, const TDataAddress& /*addr*/) override {
        return std::shared_ptr<NArrow::NSSA::IFetchLogic>();
    }
    virtual TConclusionStatus DoAssembleAccessor(
        const TProcessorContext& /*context*/, const ui32 /*columnId*/, const TString& /*subColumnName*/) override {
        return TConclusionStatus::Success();
    }
    virtual TConclusion<std::vector<std::shared_ptr<NArrow::NSSA::IFetchLogic>>> DoStartFetchIndex(
        const TProcessorContext& /*context*/, const TFetchIndexContext& /*fetchContext*/) override {
        return std::vector<std::shared_ptr<NArrow::NSSA::IFetchLogic>>();
    }
    virtual TConclusion<NArrow::TColumnFilter> DoCheckIndex(const TProcessorContext& /*context*/, const TCheckIndexContext& /*fetchContext*/,
        const std::shared_ptr<arrow::Scalar>& /*value*/) override {
        return NArrow::TColumnFilter::BuildAllowFilter();
    }
};

class TSimpleDataSource: public IDataSource {
private:
    class TBlobAddress {
    private:
        YDB_READONLY(ui32, ColumnId, 0);
        YDB_READONLY_DEF(TString, SubColumnName);

    public:
        explicit TBlobAddress(const ui32 columnId)
            : ColumnId(columnId) {
        }
        explicit TBlobAddress(const ui32 columnId, const TString& subColumnName)
            : ColumnId(columnId)
            , SubColumnName(subColumnName) {
        }

        bool operator==(const TBlobAddress& addr) const {
            return std::tie(ColumnId, SubColumnName) == std::tie(addr.ColumnId, addr.SubColumnName);
        }

        explicit operator size_t() const {
            return ColumnId ^ (SubColumnName.size() << 10);
        }
    };

    mutable THashMap<TBlobAddress, TString> Blobs;
    mutable THashMap<ui32, NAccessor::TChunkConstructionData> Info;
    std::unique_ptr<NAccessor::TAccessorsCollection> Resources;

    virtual TConclusion<std::shared_ptr<NArrow::NSSA::IFetchLogic>> DoStartFetchData(
        const TProcessorContext& /*context*/, const TDataAddress& addr) override {
        for (auto&& i : addr.GetSubColumnNames(true)) {
<<<<<<< HEAD
            AFL_VERIFY(Blobs.contains(TBlobAddress(addr.GetColumnId(), i.GetValue())));
=======
            YDB_LOG_VERIFY_OR_THROW(Blobs.contains(TBlobAddress(addr.GetColumnId(), i.GetValue())));
>>>>>>> a940084a2c6 (Arrow: propagate verification failures through TConclusion (#63493))
        }
        return std::shared_ptr<NArrow::NSSA::IFetchLogic>();
    }
    virtual TConclusionStatus DoAssembleAccessor(const TProcessorContext& context, const ui32 columnId, const TString& subColumnName) override;

    virtual TConclusion<std::shared_ptr<NArrow::NSSA::IFetchLogic>> DoStartFetchHeader(
        const TProcessorContext& /*context*/, const TFetchHeaderContext& /*fetchContext*/) override {
        AFL_VERIFY(false);
        return std::shared_ptr<NArrow::NSSA::IFetchLogic>();
    }
    virtual TConclusion<NArrow::TColumnFilter> DoCheckHeader(
        const TProcessorContext& /*context*/, const TCheckHeaderContext& /*fetchContext*/) override {
        AFL_VERIFY(false);
        return TColumnFilter::BuildAllowFilter();
    }
    virtual TConclusion<std::vector<std::shared_ptr<NArrow::NSSA::IFetchLogic>>> DoStartFetchIndex(
        const TProcessorContext& /*context*/, const TFetchIndexContext& /*fetchContext*/) override {
<<<<<<< HEAD
        AFL_VERIFY(false);
=======
        YDB_LOG_VERIFY_OR_THROW(false);
>>>>>>> a940084a2c6 (Arrow: propagate verification failures through TConclusion (#63493))
        return std::vector<std::shared_ptr<NArrow::NSSA::IFetchLogic>>();
    }
    virtual TConclusion<NArrow::TColumnFilter> DoCheckIndex(const TProcessorContext& /*context*/, const TCheckIndexContext& /*fetchContext*/,
        const std::shared_ptr<arrow::Scalar>& /*value*/) override {
<<<<<<< HEAD
        AFL_VERIFY(false);
=======
        YDB_LOG_VERIFY_OR_THROW(false);
>>>>>>> a940084a2c6 (Arrow: propagate verification failures through TConclusion (#63493))
        return NArrow::TColumnFilter::BuildAllowFilter();
    }
    virtual TConclusion<TExecutionResult> DoStartFetch(const NArrow::NSSA::TProcessorContext& /*context*/,
        const std::vector<std::shared_ptr<NArrow::NSSA::IFetchLogic>>& /*fetchers*/) override {
        return TExecutionResult::Done();
    }

public:
    const NAccessor::TAccessorsCollection& GetResources() const {
<<<<<<< HEAD
        AFL_VERIFY(!!Resources);
=======
        YDB_LOG_VERIFY_OR_THROW(!!Resources);
>>>>>>> a940084a2c6 (Arrow: propagate verification failures through TConclusion (#63493))
        return *Resources;
    }

    NAccessor::TAccessorsCollection& MutableResources() const {
<<<<<<< HEAD
        AFL_VERIFY(!!Resources);
=======
        YDB_LOG_VERIFY_OR_THROW(!!Resources);
>>>>>>> a940084a2c6 (Arrow: propagate verification failures through TConclusion (#63493))
        return *Resources;
    }

    std::unique_ptr<NAccessor::TAccessorsCollection> ExtractResources() {
<<<<<<< HEAD
        AFL_VERIFY(!!Resources);
=======
        YDB_LOG_VERIFY_OR_THROW(!!Resources);
>>>>>>> a940084a2c6 (Arrow: propagate verification failures through TConclusion (#63493))
        return std::move(Resources);
    }

    void ReturnResources(std::unique_ptr<NAccessor::TAccessorsCollection>&& res) {
<<<<<<< HEAD
        AFL_VERIFY(!Resources);
        AFL_VERIFY(!!res);
=======
        YDB_LOG_VERIFY_OR_THROW(!Resources);
        YDB_LOG_VERIFY_OR_THROW(!!res);
>>>>>>> a940084a2c6 (Arrow: propagate verification failures through TConclusion (#63493))
        Resources = std::move(res);
    }

    TSimpleDataSource() {
        Resources = std::make_unique<NAccessor::TAccessorsCollection>();
    }

    void AddBlob(const ui32 columnId, const TString& subColumnName, const std::shared_ptr<arrow::Array>& data);
};

}   // namespace NKikimr::NArrow::NSSA
