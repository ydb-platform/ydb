#include <ydb/public/sdk/cpp/include/ydb-cpp-sdk/client/result/result.h>

#include <ydb/public/sdk/cpp/include/ydb-cpp-sdk/client/types/fatal_error_handlers/handlers.h>

#include <ydb/public/api/protos/ydb_common.pb.h>
#include <ydb/public/api/protos/ydb_value.pb.h>

#include <util/string/builder.h>

#include <util/generic/mapfindptr.h>

#include <google/protobuf/text_format.h>

namespace NYdb::inline Dev {

std::string TColumn::ToString() const {
    TString result;
    TStringOutput out(result);
    Out(out);
    return result;
}

void TColumn::Out(IOutputStream& o) const {
    o << "{ name: \"" << Name << "\""
      << ", type: " << Type
      << " }";
}

bool operator==(const TColumn& col1, const TColumn& col2) {
    return col1.Name == col2.Name && TypesEqual(col1.Type, col2.Type);
}

bool operator!=(const TColumn& col1, const TColumn& col2) {
    return !(col1 == col2);
}

class TResultSet::TImpl {
public:
    TImpl(const Ydb::ResultSet& proto)
        : OwnedProto_(proto) {
        Init(true);
    }

    TImpl(Ydb::ResultSet&& proto)
        : OwnedProto_(std::move(proto)) {
        Init(true);
    }

    TImpl(const Ydb::ResultSet& proto, const std::string& arrowSchema, const std::vector<std::string>& bytesData)
        : OwnedProto_(proto)
        , ArrowSchema_(arrowSchema)
        , BytesData_(bytesData) {
        Init(false);
    }

    TImpl(Ydb::ResultSet&& proto, std::string&& arrowSchema, std::vector<std::string>&& bytesData)
        : OwnedProto_(std::move(proto))
        , ArrowSchema_(std::move(arrowSchema))
        , BytesData_(std::move(bytesData)) {
        Init(false);
    }

    TImpl(Ydb::ResultSet& proto, std::shared_ptr<google::protobuf::Arena> arena)
        : Arena_(std::move(arena))
        , ProtoResultSet_(proto) {
        Y_ASSERT(Arena_ && Arena_.get() == proto.GetArena());
        Init(false);
    }

    void Init(bool extractArrowResult) {
        ColumnsMeta_.reserve(ProtoResultSet_.columns_size());
        for (auto& meta : ProtoResultSet_.columns()) {
            ColumnsMeta_.push_back(TColumn(meta.name(), TType(meta.type())));
        }

        auto format = static_cast<EFormat>(ProtoResultSet_.format());
        if (format == EFormat::Arrow && extractArrowResult) {
            if (ProtoResultSet_.has_arrow_format_meta() && ArrowSchema_.empty()) {
                ArrowSchema_ = std::move(*ProtoResultSet_.mutable_arrow_format_meta()->mutable_schema());
            }

            if (auto* data = ProtoResultSet_.mutable_data(); data && !data->empty()) {
                BytesData_.push_back(std::move(*data));
            }
        }
    }

public:
    Ydb::ResultSet OwnedProto_;
    std::shared_ptr<google::protobuf::Arena> Arena_;
    Ydb::ResultSet& ProtoResultSet_ = OwnedProto_;
    std::vector<TColumn> ColumnsMeta_;

    std::string ArrowSchema_;
    std::vector<std::string> BytesData_;
};

////////////////////////////////////////////////////////////////////////////////

TResultSet::TResultSet(const Ydb::ResultSet& proto)
    : Impl_(new TResultSet::TImpl(proto)) {}

TResultSet::TResultSet(Ydb::ResultSet&& proto)
    : Impl_(new TResultSet::TImpl(std::move(proto))) {}

TResultSet::TResultSet(const Ydb::ResultSet& proto, const std::string& arrowSchema, const std::vector<std::string>& bytesData)
    : Impl_(new TResultSet::TImpl(proto, arrowSchema, bytesData)) {}

TResultSet::TResultSet(Ydb::ResultSet&& proto, std::string&& arrowSchema, std::vector<std::string>&& bytesData)
    : Impl_(new TResultSet::TImpl(std::move(proto), std::move(arrowSchema), std::move(bytesData))) {}

TResultSet::TResultSet(Ydb::ResultSet& proto, std::shared_ptr<google::protobuf::Arena> arena)
    : Impl_(std::make_shared<TImpl>(proto, std::move(arena))) {
}

size_t TResultSet::ColumnsCount() const {
    return Impl_->ColumnsMeta_.size();
}

size_t TResultSet::RowsCount() const {
    return Impl_->ProtoResultSet_.rows_size();
}

bool TResultSet::Truncated() const {
    return Impl_->ProtoResultSet_.truncated();
}

const std::vector<TColumn>& TResultSet::GetColumnsMeta() const {
    return Impl_->ColumnsMeta_;
}

const Ydb::ResultSet& TResultSet::GetProto() const {
    return Impl_->ProtoResultSet_;
}

Ydb::ResultSet& TResultSet::MutableProto() {
    return Impl_->ProtoResultSet_;
}

TResultSet::EFormat TResultSet::Format() const {
    return static_cast<EFormat>(Impl_->ProtoResultSet_.format());
}

const std::string& TResultSet::GetArrowSchema() const {
    return Impl_->ArrowSchema_;
}

const std::vector<std::string>& TResultSet::GetBytesData() const {
    return Impl_->BytesData_;
}

void TResultSet::AppendArrowDataTo(std::string& schema, std::vector<std::string>& batches) && {
    if (schema.empty()) {
        schema = std::move(Impl_->ArrowSchema_);
    }

    if (batches.empty()) {
        batches = std::move(Impl_->BytesData_);
    } else {
        for (auto& batch : Impl_->BytesData_) {
            batches.emplace_back(std::move(batch));
        }
    }
}

////////////////////////////////////////////////////////////////////////////////

class TResultSetParser::TImpl {
public:
    TImpl(const TResultSet& resultSet)
        : ResultSet_(resultSet)
    {
        ColumnParsers.reserve(resultSet.ColumnsCount());

        auto& columnsMeta = resultSet.GetColumnsMeta();
        for (size_t i = 0; i < columnsMeta.size(); ++i) {
            auto& column = columnsMeta[i];
            ColumnIndexMap[column.Name] = i;
            ColumnParsers.emplace_back<TValueParser>(column.Type);
        }
    }

    size_t ColumnsCount() const {
        return ResultSet_.ColumnsCount();
    }

    size_t RowsCount() const {
        return ResultSet_.RowsCount();
    }

    bool TryNextRow() {
        if (RowIndex_ == ResultSet_.RowsCount()) {
            return false;
        }

        auto& row = ResultSet_.GetProto().rows()[RowIndex_];

        if (static_cast<size_t>(row.items_size()) != ColumnsCount()) {
            FatalError(TStringBuilder() << "Corrupted data: row " << RowIndex_ << " contains " << row.items_size() << " column(s), but metadata contains " << ColumnsCount() << " column(s)");
        }

        for (size_t i = 0; i < ColumnsCount(); ++i) {
            ColumnParsers[i].Reset(row.items(i));
        }

        RowIndex_++;
        return true;
    }

    ssize_t ColumnIndex(const std::string& columnName) {
        auto idx = MapFindPtr(ColumnIndexMap, columnName);
        return idx ? static_cast<ssize_t>(*idx) : -1;
    }

    TValueParser& ColumnParser(size_t columnIndex) {
        if (columnIndex >= ColumnParsers.size()) {
            FatalError(TStringBuilder() << "Column index out of bounds: " << columnIndex);
        }

        return ColumnParsers[columnIndex];
    }

    TValueParser& ColumnParser(const std::string& columnName) {
        auto idx = MapFindPtr(ColumnIndexMap, columnName);
        if (!idx) {
            FatalError(TStringBuilder() << "Unknown column: " << columnName);
        }

        return ColumnParser(*idx);
    }

    TValue GetValue(size_t columnIndex) const {
        if (columnIndex >= ColumnParsers.size()) {
            FatalError(TStringBuilder() << "Column index out of bounds: " << columnIndex);
        }

        if (RowIndex_ == 0) {
            FatalError(TStringBuilder() << "Row position is undefined");
        }

        const auto& row = ResultSet_.GetProto().rows()[RowIndex_ - 1];
        const auto& valueType = ResultSet_.GetColumnsMeta()[columnIndex].Type;

        return TValue(valueType, row.items(columnIndex));
    }

    TValue GetValue(const std::string& columnName) const {
        auto idx = MapFindPtr(ColumnIndexMap, columnName);
        if (!idx) {
            FatalError(TStringBuilder() << "Unknown column: " << columnName);
        }

        return GetValue(*idx);
    }

private:
    void FatalError(const std::string& msg) const {
        ThrowFatalError(TStringBuilder() << "TResultSetParser: " << msg);
    }

private:
    TResultSet ResultSet_;

    std::map<std::string, size_t> ColumnIndexMap;
    std::vector<TValueParser> ColumnParsers;

    size_t RowIndex_ = 0;
};

////////////////////////////////////////////////////////////////////////////////

TResultSetParser::TResultSetParser(TResultSetParser&&) = default;
TResultSetParser::~TResultSetParser() = default;

TResultSetParser::TResultSetParser(const TResultSet& resultSet)
    : Impl_(new TImpl(resultSet)) {}

size_t TResultSetParser::ColumnsCount() const {
    return Impl_->ColumnsCount();
}

size_t TResultSetParser::RowsCount() const {
    return Impl_->RowsCount();
}

bool TResultSetParser::TryNextRow() {
    return Impl_->TryNextRow();
}

ssize_t TResultSetParser::ColumnIndex(const std::string& columnName) {
    return Impl_->ColumnIndex(columnName);
}

TValueParser& TResultSetParser::ColumnParser(size_t columnIndex) {
    return Impl_->ColumnParser(columnIndex);
}

TValueParser& TResultSetParser::ColumnParser(const std::string& columnName) {
    return Impl_->ColumnParser(columnName);
}

TValue TResultSetParser::GetValue(size_t columnIndex) const {
    return Impl_->GetValue(columnIndex);
}

TValue TResultSetParser::GetValue(const std::string& columnName) const {
    return Impl_->GetValue(columnName);
}

} // namespace NYdb
