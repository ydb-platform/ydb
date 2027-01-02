#pragma once

#include "fwd.h"

#include <ydb/public/sdk/cpp/include/ydb-cpp-sdk/client/value/value.h>

#include <google/protobuf/arena.h>

#include <memory>
#include <string>

namespace Ydb {
    class ResultSet;
}

namespace NYdb::inline Dev {

namespace NQuery {
    struct TExecuteQueryBuffer;
    struct TValueResultBuffer;
}

class TProtoAccessor;
class TArrowAccessor;

struct TColumn {
    std::string Name;
    TType Type;

    TColumn(const std::string& name, const TType& type)
        : Name(name)
        , Type(type) {}

    std::string ToString() const;
    void Out(IOutputStream& o) const;
};

bool operator==(const TColumn& col1, const TColumn& col2);
bool operator!=(const TColumn& col1, const TColumn& col2);

//! Collection of rows, represents result of query or part of the result in case of stream operations
class TResultSet {
    friend class TResultSetParser;
    friend class NYdb::TProtoAccessor;
    friend class NYdb::TArrowAccessor;
    friend struct NQuery::TExecuteQueryBuffer;
    friend struct NQuery::TValueResultBuffer;

public:
    enum class EFormat {
        Unspecified = 0,
        Value = 1,
        Arrow = 2,
    };

public:
    TResultSet(const Ydb::ResultSet& proto);
    TResultSet(Ydb::ResultSet&& proto);

    TResultSet(const Ydb::ResultSet& proto, const std::string& arrowSchema, const std::vector<std::string>& bytesData);
    TResultSet(Ydb::ResultSet&& proto, std::string&& arrowSchema, std::vector<std::string>&& bytesData);

    //! Returns number of columns
    size_t ColumnsCount() const;

    //! Returns number of rows in result set (which is partial in case of stream operations)
    size_t RowsCount() const;

    //! Returns true if result set was truncated
    bool Truncated() const;

    //! Returns meta information (name, type) for columns
    const std::vector<TColumn>& GetColumnsMeta() const;

private:
    TResultSet(Ydb::ResultSet& proto, std::shared_ptr<google::protobuf::Arena> arena);

    const Ydb::ResultSet& GetProto() const;

    //! Mutable proto is used to move bytes without copying
    Ydb::ResultSet& MutableProto();

    //! Returns format of the result set
    EFormat Format() const;

    //! Returns serialized schema of arrow record batches
    const std::string& GetArrowSchema() const;

    //! Returns bytes for binary data formats (arrow, etc.)
    const std::vector<std::string>& GetBytesData() const;

    //! Move this part's Arrow batches and keep the first non-empty schema.
    void AppendArrowDataTo(std::string& schema, std::vector<std::string>& batches) &&;

private:
    class TImpl;
    std::shared_ptr<TImpl> Impl_;
};

//! Note: TResultSetParser - mutable object, iteration thougth it changes internal state
class TResultSetParser : public TMoveOnly {
public:
    TResultSetParser(TResultSetParser&&);
    TResultSetParser(const TResultSet& resultSet);

    ~TResultSetParser();

    //! Returns number of columns
    size_t ColumnsCount() const;

    //! Returns number of rows
    size_t RowsCount() const;

    //! Set iterator to the next result row.
    //! On success TryNextRow will reset all column parsers to the values in next row.
    //! Column parsers are invalid before the first TryNextRow call.
    bool TryNextRow();

    //! Returns index for column with specified name.
    //! If there is no column with such name, then -1 is returned.
    ssize_t ColumnIndex(const std::string& columnName);

    //! Returns column value parser for column with specified index.
    //! State of the parser is preserved until next TryNextRow call.
    TValueParser& ColumnParser(size_t columnIndex);

    //! Returns column value parser for column with specified name.
    //! State of the parser is preserved until next TryNextRow call.
    TValueParser& ColumnParser(const std::string& columnName);

    //! Returns TValue for column with specified index.
    //! TValue will have copy of coresponding data so this method
    //! is less effective compare with
    //! direct TValueParser constructed by ColumnParser call
    TValue GetValue(size_t columnIndex) const;

    //! Returns TValue for column with specified name.
    //! TValue will have copy of coresponding data so this method
    //! is less effective compare with
    //! direct TValueParser constructed by ColumnParser call
    TValue GetValue(const std::string& columnName) const;

private:
    class TImpl;
    std::unique_ptr<TImpl> Impl_;
};

using TResultSets = std::vector<TResultSet>;

} // namespace NYdb
