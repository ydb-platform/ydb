#include <ydb/core/grpc_services/base/base.h>

#include "rpc_common/rpc_common.h"
#include "rpc_load_rows.h"
#include "service_table.h"
#include "audit_dml_operations.h"

#include <ydb/core/tx/tx_proxy/upload_rows_common_impl.h>
#include <ydb/core/ydb_convert/ydb_convert.h>

#include <ydb/library/aclib/user_context.h>
#include <ydb/library/mkql_proto/mkql_proto.h>

#include <yql/essentials/public/udf/udf_types.h>
#include <yql/essentials/minikql/dom/yson.h>
#include <yql/essentials/minikql/dom/json.h>
#include <yql/essentials/parser/pg_wrapper/postgresql/src/include/catalog/pg_type_d.h>
#include <yql/essentials/utils/utf8.h>
#include <yql/essentials/public/decimal/yql_decimal.h>

#include <yql/essentials/types/binary_json/write.h>
#include <yql/essentials/types/dynumber/dynumber.h>

#include <util/string/vector.h>
#include <util/generic/size_literals.h>
#include <algorithm>
#include <cstring>

namespace NKikimr {
namespace NGRpcService {

using namespace NActors;
using namespace Ydb;

namespace {

// TODO: no mapping for DATE, DATETIME, TZ_*, YSON, JSON, UUID, JSON_DOCUMENT, DYNUMBER
bool ConvertArrowToYdbPrimitive(const arrow::DataType& type, Ydb::Type& toType, const NScheme::TTypeInfo* tableColumnType = nullptr) {
    switch (type.id()) {
        case arrow::Type::UINT8:
            toType.set_type_id(Ydb::Type::UINT8);
            return true;
        case arrow::Type::INT8:
            toType.set_type_id(Ydb::Type::INT8);
            return true;
        case arrow::Type::UINT16:
            toType.set_type_id(Ydb::Type::UINT16);
            return true;
        case arrow::Type::INT16:
            toType.set_type_id(Ydb::Type::INT16);
            return true;
        case arrow::Type::UINT32:
            toType.set_type_id(Ydb::Type::UINT32);
            return true;
        case arrow::Type::INT32:
            toType.set_type_id(Ydb::Type::INT32);
            return true;
        case arrow::Type::UINT64:
            toType.set_type_id(Ydb::Type::UINT64);
            return true;
        case arrow::Type::INT64:
            toType.set_type_id(Ydb::Type::INT64);
            return true;
        case arrow::Type::FLOAT:
            toType.set_type_id(Ydb::Type::FLOAT);
            return true;
        case arrow::Type::DOUBLE:
            toType.set_type_id(Ydb::Type::DOUBLE);
            return true;
        case arrow::Type::STRING:
            toType.set_type_id(Ydb::Type::UTF8);
            return true;
        case arrow::Type::BINARY:
            toType.set_type_id(Ydb::Type::STRING);
            return true;
        case arrow::Type::TIMESTAMP:
            toType.set_type_id(Ydb::Type::TIMESTAMP);
            return true;
        case arrow::Type::DURATION:
            toType.set_type_id(Ydb::Type::INTERVAL);
            return true;
        case arrow::Type::FIXED_SIZE_BINARY: {
            if (!tableColumnType || dynamic_cast<const arrow::FixedSizeBinaryType&>(type).byte_width() != NScheme::FSB_SIZE) {
                break;
            }

            switch (tableColumnType->GetTypeId()) {
                case NScheme::NTypeIds::Decimal: {
                    Ydb::DecimalType* decimalType = toType.mutable_decimal_type();
                    decimalType->set_precision(tableColumnType->GetDecimalType().GetPrecision());
                    decimalType->set_scale(tableColumnType->GetDecimalType().GetScale());
                    return true;
                }

                case NScheme::NTypeIds::Uuid: {
                    toType.set_type_id(Ydb::Type::UUID);
                    return true;
                }
            }
            break;
        }
        case arrow::Type::BOOL:
        case arrow::Type::NA:
        case arrow::Type::HALF_FLOAT:
        case arrow::Type::DATE32:
        case arrow::Type::DATE64:
        case arrow::Type::TIME32:
        case arrow::Type::TIME64:
        case arrow::Type::INTERVAL_MONTHS:
        case arrow::Type::LARGE_STRING:
        case arrow::Type::LARGE_BINARY:
        case arrow::Type::DECIMAL:
        case arrow::Type::DECIMAL256:
        case arrow::Type::DENSE_UNION:
        case arrow::Type::DICTIONARY:
        case arrow::Type::EXTENSION:
        case arrow::Type::FIXED_SIZE_LIST:
        case arrow::Type::INTERVAL_DAY_TIME:
        case arrow::Type::LARGE_LIST:
        case arrow::Type::LIST:
        case arrow::Type::MAP:
        case arrow::Type::MAX_ID:
        case arrow::Type::SPARSE_UNION:
        case arrow::Type::STRUCT:
            break;
    }
    return false;
}

bool CheckAccess(const TString& table, const TString& token, const NSchemeCache::TSchemeCacheNavigate* resolveResult, TString& errorMessage) {
    if (token.empty())
        return true;

    NACLib::TUserToken userToken(token);
    const ui32 access = NACLib::EAccessRights::UpdateRow;
    if (!resolveResult) {
        TStringStream explanation;
        explanation << "Access denied for " << userToken.GetUserSID()
                    << " table '" << table
                    << "' has not been resolved yet";

        errorMessage = explanation.Str();
        return false;
    }
    for (const NSchemeCache::TSchemeCacheNavigate::TEntry& entry : resolveResult->ResultSet) {
        if (entry.Status == NSchemeCache::TSchemeCacheNavigate::EStatus::Ok
            && entry.SecurityObject != nullptr
            && !entry.SecurityObject->CheckAccess(access, userToken))
        {
            TStringStream explanation;
            explanation << "Access denied for " << userToken.GetUserSID()
                        << " with access " << NACLib::AccessRightsToString(access)
                        << " to table '" << table << "'";

            errorMessage = explanation.Str();
            return false;
        }
    }
    return true;
}

}

std::shared_ptr<arrow::RecordBatch> RowsToBatch(
    const TVector<std::pair<TSerializedCellVec, TString>>& rows,
    const TVector<std::pair<TString, NScheme::TTypeInfo>>& ydbSchema,
    const std::set<std::string>& notNullColumns,
    bool enableValidation,
    TString& errorMessage)
{
    NArrow::TArrowBatchBuilder batchBuilder(arrow::Compression::UNCOMPRESSED, notNullColumns);
    batchBuilder.Reserve(rows.size()); // TODO: ReserveData()
    const auto startStatus = batchBuilder.Start(ydbSchema);
    if (!startStatus.ok()) {
        errorMessage = "Cannot make Arrow batch from rows: " + startStatus.ToString();
        return {};
    }

    for (size_t rowIdx = 0; rowIdx < rows.size(); ++rowIdx) {
        const auto& key = rows[rowIdx].first;
        const auto& valueSerialized = rows[rowIdx].second;

        TSerializedCellVec value;
        if (!TSerializedCellVec::TryParse(valueSerialized, value)) {
            errorMessage = "Cannot parse serialized cell vec for value";
            return {};
        }

        const auto keyCells = key.GetCells();
        const auto valueCells = value.GetCells();

        if (enableValidation) {
            if (keyCells.size() + valueCells.size() != ydbSchema.size()) {
                errorMessage = TStringBuilder()
                    << "Row " << rowIdx << " has unexpected cells count " << (keyCells.size() + valueCells.size())
                    << " (expected " << ydbSchema.size() << ")";
                return {};
            }

            for (size_t i = 0; i < keyCells.size(); ++i) {
                const TString sizeErr = NScheme::HasUnexpectedValueSize(keyCells[i], ydbSchema[i].second);
                if (!sizeErr.empty()) {
                    errorMessage = TStringBuilder() << "Row " << rowIdx << ", column '" << ydbSchema[i].first << "': " << sizeErr;
                    return {};
                }
            }
            for (size_t i = 0; i < valueCells.size(); ++i) {
                const size_t col = keyCells.size() + i;
                const TString sizeErr = NScheme::HasUnexpectedValueSize(valueCells[i], ydbSchema[col].second);
                if (!sizeErr.empty()) {
                    errorMessage = TStringBuilder() << "Row " << rowIdx << ", column '" << ydbSchema[col].first << "': " << sizeErr;
                    return {};
                }
            }
        }

        batchBuilder.AddRow(keyCells, valueCells);
    }

    return batchBuilder.FlushBatch(false);
}

using TEvBulkUpsertRequest = TGrpcRequestOperationCall<Ydb::Table::BulkUpsertRequest,
    Ydb::Table::BulkUpsertResponse>;

const Ydb::Table::BulkUpsertRequest* GetProtoRequest(IRequestOpCtx* req) {
    return TEvBulkUpsertRequest::GetProtoRequest(req);
}

static NWorkloadManager::TBulkUpsertContext MakeBulkUpsertContext(IRequestOpCtx* request, const TString& tablePath) {
    return {
        .PoolId = GetProtoRequest(request)->pool_id(),
        .AppName = request->GetPeerMetaValues(NYdb::YDB_APPLICATION_NAME).GetOrElse(""),
        .UserToken = request->GetInternalToken(),
        .TablePath = tablePath,
    };
}

static TString GetUserSID(const IRequestOpCtx* request) {
    if (request == nullptr ) {
        return BUILTIN_ACL_NO_USER_SID;
    }
    return (request->GetInternalToken() != nullptr) ? request->GetInternalToken()->GetUserSID() : BUILTIN_ACL_NO_USER_SID;
}

class TUploadRowsRPCPublic : public NTxProxy::TUploadRowsBase<NKikimrServices::TActivity::GRPC_REQ> {
    using TBase = NTxProxy::TUploadRowsBase<NKikimrServices::TActivity::GRPC_REQ>;
public:
    explicit TUploadRowsRPCPublic(IRequestOpCtx* request, const char* name)
        : TBase(std::make_shared<TVector<std::pair<TSerializedCellVec,TString>>>(),
            NACLib::TUserContextBuilder()
                .WithUserSID(GetUserSID(request))
                .WithUserTraceId(request->GetWilsonTraceId())
                .Build(),
            GetDuration(GetProtoRequest(request)->operation_params().operation_timeout()),
            request->GetDiskQuotaExceeded(), request->GetStorageSpaceExhausted(),
            NWilson::TSpan(TWilsonKqp::BulkUpsertActor, request->GetWilsonTraceId(), name))
        , Request(request)
        , Database(Request->GetDatabaseName().GetOrElse(""))
        , TablePath(Request->NormalizePath(GetProtoRequest(Request.get())->table()))
    {
    }

private:
    void OnBeforeStart(const TActorContext& ctx) override {
        Request->SetFinishAction([selfId = ctx.SelfID, as = ctx.ActorSystem()]() {
            as->Send(selfId, new TEvents::TEvPoison);
        });
    }

    void OnBeforePoison(const TActorContext&) override {
        // Client is gone, but we need to "reply" anyway?
        Request->ReplyWithYdbStatus(Ydb::StatusIds::CANCELLED);
    }

    std::optional<NWorkloadManager::TBulkUpsertContext> GetBulkUpsertContext() const override {
        return MakeBulkUpsertContext(Request.get(), GetTable());
    }

    bool ReportCostInfoEnabled() const {
        return GetProtoRequest(Request.get())->operation_params().report_cost_info() == Ydb::FeatureFlag::ENABLED;
    }

    void AuditContextStart() override {
        NKikimr::NGRpcService::AuditContextAppend(Request.get(), *GetProtoRequest(Request.get()));
    }

    const TString& GetDatabase() const override {
        return Database;
    }

    const TString& GetTable() const override {
        return TablePath;
    }

    void RaiseIssue(const NYql::TIssue& issue) override {
        return Request->RaiseIssue(issue);
    }

    void SendResult(const NActors::TActorContext&, const StatusIds::StatusCode& status) override {
        const Ydb::Table::BulkUpsertResult result;
        if (status == StatusIds::SUCCESS) {
            ui64 cost = std::ceil(RuCost);
            Request->SetRuHeader(cost);
            if (ReportCostInfoEnabled()) {
                Request->SetCostInfo(cost);
            }
        }
        return Request->SendResult(result, status);
    }

    bool CheckAccess(TString& errorMessage) override {
        return ::NKikimr::NGRpcService::CheckAccess(GetTable(), Request->GetSerializedToken(), GetResolveNameResult(), errorMessage);
    }

    TConclusion<TVector<std::pair<TString, Ydb::Type>>> GetRequestColumns() const override {
        const auto& type = GetProtoRequest(Request.get())->Getrows().Gettype();
        const auto& rowType = type.Getlist_type();
        const auto& rowFields = rowType.Getitem().Getstruct_type().Getmembers();

        TVector<std::pair<TString, Ydb::Type>> result;

        for (i32 pos = 0; pos < rowFields.size(); ++pos) {
            const auto& name = rowFields[pos].Getname();
            const auto& typeInProto = rowFields[pos].type().has_optional_type() ?
                        rowFields[pos].type().optional_type().item() : rowFields[pos].type();

            result.emplace_back(name, typeInProto);
        }
        return result;
    }

    bool ExtractRows(TString& errorMessage) override {
        // Parse type field
        // Check that it is a list of stuct
        // List all memebers and check their names and types
        // Save indexes of key column members and no-key members

        TVector<TCell> keyCells;
        TVector<TCell> valueCells;
        float cost = 0.0f;
        TVector<std::pair<TSerializedCellVec, TString>> rows;

        // TODO: check that value is a list of structs

        // For each row in values
        TMemoryPool valueDataPool(256);
        for (const auto& r : GetProtoRequest(Request.get())->Getrows().Getvalue().Getitems()) {
            valueDataPool.Clear();

            ui64 sz = 0;
            // Take members corresponding to key columns
            if (!FillCellsFromProto(keyCells, KeyColumnPositions, r, errorMessage, valueDataPool)) {
                return false;
            }

            // Fill rest of cells with non-key column members
            if (!FillCellsFromProto(valueCells, ValueColumnPositions, r, errorMessage, valueDataPool, IsInfinityInJsonAllowed())) {
                return false;
            }

            for (const auto& cell : keyCells) {
                sz += cell.Size();
            }

            for (const auto& cell : valueCells) {
                sz += cell.Size();
            }

            cost += TUpsertCost::OneRowCost(sz);

            // Save serialized key and value
            TSerializedCellVec serializedKey(keyCells);
            TString serializedValue = TSerializedCellVec::Serialize(valueCells);
            rows.emplace_back(std::move(serializedKey), std::move(serializedValue));
        }

        Rows = std::make_shared<TVector<std::pair<TSerializedCellVec, TString>>>(std::move(rows));
        RuCost = TUpsertCost::CostToRu(cost);
        return true;
    }

    bool ExtractBatch(TString& errorMessage) override {
        Batch = NGRpcService::RowsToBatch(*Rows, YdbSchema, NotNullColumns, IsBulkUpsertValidationEnabled(), errorMessage);
        return Batch.get();
    }

private:
    std::unique_ptr<IRequestOpCtx> Request;
    const TString Database;
    const TString TablePath;
};

namespace {

bool NeedsCellValidation(NScheme::TTypeInfo type) {
    // UTF-8, temporal and Decimal columns have dedicated batch checks.
    switch (type.GetTypeId()) {
        case NScheme::NTypeIds::Bool:
        case NScheme::NTypeIds::Json:
        case NScheme::NTypeIds::Yson:
            return true;
        default:
            return false;
    }
}

class TRowWriter final : public NArrow::IRowWriter {
public:
    TRowWriter(const TVector<std::pair<TString, NScheme::TTypeInfo>>& schema,
               TVector<std::pair<TSerializedCellVec, TString>>* rows = nullptr, ui32 keySize = 0)
        : Schema(schema)
        , Rows(rows)
        , KeySize(keySize)
    {}

    bool Process(const arrow::RecordBatch& batch, TString& errorMessage, bool allowInfDouble = false) {
        NArrow::TArrowToYdbConverter converter(Schema, *this, allowInfDouble, /*withConversion=*/Rows != nullptr);
        const bool ok = converter.Process(batch, errorMessage);
        if (Error) {
            errorMessage = std::move(Error);
            return false;
        }
        return ok;
    }

    void AddRow(const TConstArrayRef<TCell>& cells) override {
        if (Error) {
            return;
        }

        ui64 size = 0;
        for (size_t i = 0; i < cells.size(); ++i) {
            const auto& cell = cells[i];
            const auto& [name, type] = Schema[i];
            if (!cell.IsNull() && NeedsCellValidation(type) && !CheckValueData(type, cell, Error)) {
                Error = TStringBuilder() << "Invalid value for column '" << name << "' at row " << Row << ": " << Error;
                return;
            }
            size += cell.Size();
        }
        ++Row;

        if (Rows) {
            RowCost += TUpsertCost::OneRowCost(size);
            Rows->emplace_back(TSerializedCellVec(cells.first(KeySize)), TSerializedCellVec::Serialize(cells.subspan(KeySize)));
        }
    }

    float GetRuCost() const {
        return TUpsertCost::CostToRu(RowCost);
    }

private:
    const TVector<std::pair<TString, NScheme::TTypeInfo>>& Schema;
    TVector<std::pair<TSerializedCellVec, TString>>* Rows;
    ui32 KeySize;
    size_t Row = 0;
    float RowCost = 0;
    TString Error;
};

}

class TUploadColumnsRPCPublic : public NTxProxy::TUploadRowsBase<NKikimrServices::TActivity::GRPC_REQ> {
    using TBase = NTxProxy::TUploadRowsBase<NKikimrServices::TActivity::GRPC_REQ>;
public:
    explicit TUploadColumnsRPCPublic(IRequestOpCtx* request)
        : TBase(std::make_shared<TVector<std::pair<TSerializedCellVec,TString>>>(),
            NACLib::TUserContextBuilder()
                .WithUserSID(GetUserSID(request))
                .WithUserTraceId(request->GetWilsonTraceId())
                .Build(),
            GetDuration(GetProtoRequest(request)->operation_params().operation_timeout()),
            request->GetDiskQuotaExceeded(), request->GetStorageSpaceExhausted())
        , Request(request)
        , Database(Request->GetDatabaseName().GetOrElse(""))
        , TablePath(Request->NormalizePath(GetProtoRequest(Request.get())->table()))
    {
    }

private:
    void OnBeforeStart(const TActorContext& ctx) override {
        Request->SetFinishAction([selfId = ctx.SelfID, as = ctx.ActorSystem()]() {
            as->Send(selfId, new TEvents::TEvPoison);
        });
    }

    void OnBeforePoison(const TActorContext&) override {
        // Client is gone, but we need to "reply" anyway?
        Request->ReplyWithYdbStatus(Ydb::StatusIds::CANCELLED);
    }

    std::optional<NWorkloadManager::TBulkUpsertContext> GetBulkUpsertContext() const override {
        return MakeBulkUpsertContext(Request.get(), GetTable());
    }

    bool ReportCostInfoEnabled() const {
        return GetProtoRequest(Request.get())->operation_params().report_cost_info() == Ydb::FeatureFlag::ENABLED;
    }

    EUploadSource GetSourceType() const override {
        auto* req = GetProtoRequest(Request.get());
        if (req->has_arrow_batch_settings()) {
            return EUploadSource::ArrowBatch;
        }
        if (req->has_csv_settings()) {
            return EUploadSource::CSV;
        }
        Y_ABORT_UNLESS(false, "unexpected format");
    }

    void AuditContextStart() override {
        NKikimr::NGRpcService::AuditContextAppend(Request.get(), *GetProtoRequest(Request.get()));
    }

    const TString& GetDatabase() const override {
        return Database;
    }

    const TString& GetTable() const override {
        return TablePath;
    }

    const TString& GetSourceData() const override {
        return GetProtoRequest(Request.get())->data();
    }

    const TString& GetSourceSchema() const override {
        static const TString none;
        if (GetProtoRequest(Request.get())->has_arrow_batch_settings()) {
            return GetProtoRequest(Request.get())->arrow_batch_settings().schema();
        }
        return none;
    }

    void RaiseIssue(const NYql::TIssue& issue) override {
        return Request->RaiseIssue(issue);
    }

    void SendResult(const NActors::TActorContext&, const StatusIds::StatusCode& status) override {
        const Ydb::Table::BulkUpsertResult result;
        if (status == StatusIds::SUCCESS) {
            ui64 cost = std::ceil(RuCost);
            Request->SetRuHeader(cost);
            if (ReportCostInfoEnabled()) {
                Request->SetCostInfo(cost);
            }
        }
        return Request->SendResult(result, status);
    }

    bool CheckAccess(TString& errorMessage) override {
        return ::NKikimr::NGRpcService::CheckAccess(GetTable(), Request->GetSerializedToken(), GetResolveNameResult(), errorMessage);
    }

    TConclusion<TVector<std::pair<TString, Ydb::Type>>> GetRequestColumns() const override {
        TVector<std::pair<TString, Ydb::Type>> out;
        if (GetSourceType() == EUploadSource::CSV) {
            // TODO: for CSV with header we have to extract columns from data (from first batch in file stream)
            return out;
        }

        auto schema = NArrow::DeserializeSchema(GetSourceSchema());
        if (!schema) {
            return TConclusionStatus::Fail("Wrong schema in bulk upsert data");
        }

        out.reserve(schema->num_fields());

        const NSchemeCache::TSchemeCacheNavigate* resolveResult = GetResolveNameResult();
        THashMap<TString, NScheme::TTypeInfo> tableColumnTypes;
        if (!resolveResult || resolveResult->ResultSet.size() != 1) {
            return TConclusionStatus::Fail(TStringBuilder() <<
                "Wrong table resolve result: expected exactly one entry, got " <<
                (resolveResult ? std::to_string(resolveResult->ResultSet.size()) : "none"));
        }

        const auto& entry = resolveResult->ResultSet.front();
        for (auto&& [_, colInfo] : entry.Columns) {
            tableColumnTypes[colInfo.Name] = colInfo.PType;
        }

        for (auto& field : schema->fields()) {
            auto& name = field->name();
            auto& type = field->type();

            Ydb::Type ydbType;
            const NScheme::TTypeInfo* tableColumnType = nullptr;
            auto tableTypeIt = tableColumnTypes.find(name);
            if (tableTypeIt != tableColumnTypes.end()) {
                tableColumnType = &tableTypeIt->second;
            }

            if (!ConvertArrowToYdbPrimitive(*type, ydbType, tableColumnType)) {
                return TConclusionStatus::Fail("Cannot convert arrow type to ydb one: " + type->ToString());
            }

            out.emplace_back(name, std::move(ydbType));
        }

        return out;
    }

    bool ExtractRows(TString& errorMessage) override {
        Y_ABORT_UNLESS(Batch);
        auto rows = std::make_shared<TVector<std::pair<TSerializedCellVec, TString>>>();
        rows->reserve(Batch->num_rows());
        TRowWriter writer(YdbSchema, rows.get(), KeyColumnPositions.size());
        if (!writer.Process(*Batch, errorMessage, IsInfinityInJsonAllowed())) {
            return false;
        }
        Rows = std::move(rows);
        RuCost = writer.GetRuCost();
        return true;
    }

    bool ExtractBatch(TString& errorMessage) override {
        switch (GetSourceType()) {
            case EUploadSource::ProtoValues:
            {
                errorMessage = "Unexpected data format in column upsert";
                return false;
            }
            case EUploadSource::ArrowBatch:
            {
                auto schema = NArrow::DeserializeSchema(GetSourceSchema());
                if (!schema) {
                    errorMessage = "Bad schema in bulk upsert data";
                    return false;
                }

                auto& data = GetSourceData();
                Batch = NArrow::DeserializeBatch(data, schema);
                if (!Batch) {
                    errorMessage = "Cannot deserialize arrow batch with specified schema";
                    return false;
                }
                if (GetTableKind() == NSchemeCache::TSchemeCacheNavigate::KindColumnTable && IsBulkUpsertValidationEnabled()) {
                    // Validate offsets before reading variable-length values.
                    const auto status = Batch->ValidateFull();
                    if (!status.ok()) {
                        errorMessage = TStringBuilder() << "Invalid Arrow batch: " << status.ToString();
                        return false;
                    }
                }

                break;
            }
            case EUploadSource::CSV:
            {
                auto& data = GetSourceData();
                auto& csvSettings = GetCsvSettings();
                auto reader = NFormats::TArrowCSVScheme::Create(SrcColumns, csvSettings.header(), NotNullColumns);
                if (!reader.ok()) {
                    errorMessage = reader.status().ToString();
                    return false;
                }
                Batch = reader->ReadSingleBatch(data, csvSettings, errorMessage);
                if (!Batch) {
                    return false;
                }

                if (!Batch->num_rows()) {
                    errorMessage = "No rows in CSV";
                    return false;
                }

                for (const auto& [name, type] : YdbSchema) {
                    if (type.GetTypeId() == NScheme::NTypeIds::Pg
                        && NPg::PgTypeIdFromTypeDesc(type.GetPgTypeDesc()) != BYTEAOID
                        && Batch->schema()->GetFieldIndex(name) >= 0) {
                        errorMessage = Sprintf("BulkUpsert Arrow and CSV inputs do not support PostgreSQL column %s", name.c_str());
                        return false;
                    }
                }

                break;
            }
        }

        return ValidateInputBatch(errorMessage);
    }

    bool ValidateInputBatch(TString& errorMessage) {
        if (!ValidateNotNullColumns(errorMessage) || !ValidateUtf8(errorMessage) ||
            (IsBulkUpsertValidationEnabled() && (!ValidateTemporalColumns(errorMessage) || !ValidateDecimal(errorMessage)))) {
            return false;
        }

        if (GetTableKind() != NSchemeCache::TSchemeCacheNavigate::KindColumnTable) {
            return true;
        }
        TVector<std::pair<TString, NScheme::TTypeInfo>> columns;
        for (const auto& column : YdbSchema) {
            if (NeedsCellValidation(column.second)) {
                if (GetSourceType() == EUploadSource::CSV && GetCsvSettings().header() && !Batch->GetColumnByName(column.first)) {
                    continue;
                }
                columns.push_back(column);
            }
        }
        return columns.empty() || TRowWriter(columns).Process(*Batch, errorMessage);
    }

    template <typename TYdb, typename TArray>
    bool ValidateTemporalColumn(const TString& columnName, TString& errorMessage) {
        const auto column = Batch->GetColumnByName(columnName);
        if (!column) {
            // With a CSV header YdbSchema can include columns absent from the batch.
            if (GetSourceType() == EUploadSource::CSV && GetCsvSettings().header()) {
                return true;
            }
            errorMessage = "Missing temporal column: " + columnName;
            return false;
        }

        const auto validate = [&](const auto& array) {
            for (int64_t row = 0; row < column->length(); ++row) {
                if (array.IsValid(row) && !NUdf::IsValidLayoutValue<TYdb>(array.Value(row))) {
                    errorMessage = TStringBuilder() << "Invalid " << NUdf::GetDataTypeInfo(NUdf::TDataType<TYdb>::Slot).Name
                        << " value in column " << columnName << " at row " << row;
                    return false;
                }
            }
            return true;
        };
        if (column->type_id() == TArray::TypeClass::type_id) {
            return validate(static_cast<const TArray&>(*column));
        }
        if constexpr (std::is_same_v<TYdb, NUdf::TInterval>) {
            if (column->type_id() == arrow::Type::DURATION) {
                if (static_cast<const arrow::DurationType&>(*column->type()).unit() != arrow::TimeUnit::MICRO) {
                    errorMessage = TStringBuilder() << "Expected duration[us] for Interval column " << columnName
                        << ", got " << column->type()->ToString();
                    return false;
                }
                return validate(static_cast<const arrow::DurationArray&>(*column));
            }
        }
        // InplaceConvertColumns reuses the signed integer buffers after validation.
        if constexpr (std::is_same_v<TYdb, NUdf::TDatetime>) {
            if (column->type_id() == arrow::Type::INT32) {
                return validate(static_cast<const arrow::Int32Array&>(*column));
            }
        }
        if constexpr (std::is_same_v<TYdb, NUdf::TTimestamp>) {
            if (column->type_id() == arrow::Type::INT64) {
                return validate(static_cast<const arrow::Int64Array&>(*column));
            }
            if (column->type_id() == arrow::Type::TIMESTAMP) {
                if (static_cast<const arrow::TimestampType&>(*column->type()).unit() != arrow::TimeUnit::MICRO) {
                    errorMessage = TStringBuilder() << "Expected timestamp[us] for Timestamp column " << columnName
                        << ", got " << column->type()->ToString();
                    return false;
                }
                return validate(static_cast<const arrow::TimestampArray&>(*column));
            }
        }
        errorMessage = TStringBuilder() << "Unexpected Arrow type " << column->type()->ToString()
            << " for " << NUdf::GetDataTypeInfo(NUdf::TDataType<TYdb>::Slot).Name << " column " << columnName;
        return false;
    }

    bool ValidateTemporalColumns(TString& errorMessage) {
        for (const auto& [name, type] : YdbSchema) {
            bool valid;
            switch (type.GetTypeId()) {
                case NScheme::NTypeIds::Date:
                    valid = ValidateTemporalColumn<NUdf::TDate, arrow::UInt16Array>(name, errorMessage);
                    break;
                case NScheme::NTypeIds::Datetime:
                    valid = ValidateTemporalColumn<NUdf::TDatetime, arrow::UInt32Array>(name, errorMessage);
                    break;
                case NScheme::NTypeIds::Timestamp:
                    valid = ValidateTemporalColumn<NUdf::TTimestamp, arrow::UInt64Array>(name, errorMessage);
                    break;
                case NScheme::NTypeIds::Interval:
                    valid = ValidateTemporalColumn<NUdf::TInterval, arrow::Int64Array>(name, errorMessage);
                    break;
                case NScheme::NTypeIds::Date32:
                    valid = ValidateTemporalColumn<NUdf::TDate32, arrow::Int32Array>(name, errorMessage);
                    break;
                case NScheme::NTypeIds::Datetime64:
                    valid = ValidateTemporalColumn<NUdf::TDatetime64, arrow::Int64Array>(name, errorMessage);
                    break;
                case NScheme::NTypeIds::Timestamp64:
                    valid = ValidateTemporalColumn<NUdf::TTimestamp64, arrow::Int64Array>(name, errorMessage);
                    break;
                case NScheme::NTypeIds::Interval64:
                    valid = ValidateTemporalColumn<NUdf::TInterval64, arrow::Int64Array>(name, errorMessage);
                    break;
                default:
                    continue;
            }
            if (!valid) {
                return false;
            }
        }
        return true;
    }

    bool ValidateDecimal(TString& errorMessage) {
        if (!Batch) {
            return true;
        }

        for (const auto& [columnName, columnType] : YdbSchema) {
            if (columnType.GetTypeId() != NScheme::NTypeIds::Decimal) {
                continue;
            }

            const auto column = Batch->GetColumnByName(columnName);
            if (!column) {
                if (GetSourceType() == EUploadSource::CSV && GetCsvSettings().header()) {
                    continue;
                }
                errorMessage = "Missing Decimal column: " + columnName;
                return false;
            }

            if (column->type_id() != arrow::Type::FIXED_SIZE_BINARY ||
                static_cast<const arrow::FixedSizeBinaryType&>(*column->type()).byte_width() != sizeof(NYql::NDecimal::TInt128)) {
                errorMessage = Sprintf("Unexpected Arrow type %s for Decimal column '%s'",
                    column->type()->ToString().c_str(), columnName.c_str());
                return false;
            }

            const auto& values = static_cast<const arrow::FixedSizeBinaryArray&>(*column);
            const auto& decimalType = columnType.GetDecimalType();
            for (i64 row = 0; row < values.length(); ++row) {
                if (values.IsNull(row)) {
                    continue;
                }

                NYql::NDecimal::TInt128 value;
                std::memcpy(&value, values.GetValue(row), sizeof(value));
                if (!NMiniKQL::IsValidDecimal(decimalType.GetPrecision(), value)) {
                    errorMessage = TStringBuilder() << "Decimal value out of range in column " << columnName << " at row " << row;
                    return false;
                }
            }
        }

        return true;
    }

    bool ValidateNotNullColumns(TString& errorMessage) {
        if (!Batch || NotNullColumns.empty()) {
            return true;
        }

        for (const std::string& columnName : NotNullColumns) {
            auto column = Batch->GetColumnByName(columnName);
            if (!column) {
                errorMessage = "Missing not null column: " + TString(columnName);
                return false;
            }

            if (column->null_count() > 0) {
                errorMessage = "Received NULL value for not null column: " + TString(columnName);
                return false;
            }
        }

        return true;
    }

    bool ValidateUtf8(TString& errorMessage) {
        if (!Batch) {
            return true;
        }

        for (const auto& [columnName, columnType] : YdbSchema) {
            if (columnType.GetTypeId() != NScheme::NTypeIds::Utf8) {
                continue;
            }

            auto column = Batch->GetColumnByName(columnName);
            if (!column) {
                errorMessage = "Missing Utf8 column: " + columnName;
                return false;
            }

            if (column->type_id() != arrow::Type::STRING) {
                errorMessage = Sprintf("Unexpected Arrow type %s for Utf8 column '%s'",
                    column->type()->ToString().c_str(), columnName.c_str());
                return false;
            }

            const auto& typedColumn = static_cast<const arrow::StringArray&>(*column);
            arrow::Status validationStatus = typedColumn.ValidateUTF8();
            if (!validationStatus.ok()) {
                errorMessage = TStringBuilder() << "Invalid UTF-8 data in column " << columnName << ": " << validationStatus.message();
                return false;
            }
        }

        return true;
    }

private:
    std::unique_ptr<IRequestOpCtx> Request;
    const TString Database;
    const TString TablePath;

    const Ydb::Formats::CsvSettings& GetCsvSettings() const {
        return GetProtoRequest(Request.get())->csv_settings();
    }
};

// Both gRPC and local RPC enter here; internal upload actors remain unrestricted.
class TBulkUpsertRPC : public TActorBootstrapped<TBulkUpsertRPC> {
public:
    explicit TBulkUpsertRPC(IRequestOpCtx* request)
        : Request(request)
    {}

    void Bootstrap() {
        if (!AppData()->FeatureFlags.GetEnableClientModifications()) {
            Request->RaiseIssue(NYql::TIssue("Client data writes are disabled"));
            Request->ReplyWithYdbStatus(StatusIds::PRECONDITION_FAILED);
            PassAway();
            return;
        }

        const auto* proto = GetProtoRequest(Request.get());
        if (proto->has_arrow_batch_settings() || proto->has_csv_settings()) {
            Register(new TUploadColumnsRPCPublic(Request.release()));
        } else {
            Register(new TUploadRowsRPCPublic(Request.release(), "BulkRowsUpsertActor"));
        }
        PassAway();
    }

private:
    std::unique_ptr<IRequestOpCtx> Request;
};

void DoBulkUpsertRequest(std::unique_ptr<IRequestOpCtx> p, const IFacilityProvider& f) {
    f.RegisterActor(new TBulkUpsertRPC(p.release()));
}

template<>
IActor* TEvBulkUpsertRequest::CreateRpcActor(NKikimr::NGRpcService::IRequestOpCtx* msg) {
    return new TBulkUpsertRPC(msg);
}


} // namespace NKikimr
} // namespace NGRpcService
