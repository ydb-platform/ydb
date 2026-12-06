#include <ydb/core/ydb_convert/table_description.h>

#include <ydb/core/kqp/provider/yql_kikimr_gateway.h>
#include <ydb/core/protos/kqp.pb.h>
#include <ydb/library/testlib/helpers.h>

#include <library/cpp/testing/unittest/registar.h>

#include <contrib/libs/zstd/include/zstd.h>

#include <util/generic/ylimits.h>
#include <util/string/cast.h>

#include <optional>
#include <utility>

namespace NKikimr {
namespace {

NKikimrKqp::TKqpAlterTableRequest MakeRequest(bool addColumn, std::optional<i64> level, const TString& algorithm = "zstd") {
    NKikimrKqp::TKqpAlterTableRequest request;
    request.set_path("/Root/Table");
    auto& column = *(addColumn ? request.add_add_columns() : request.add_alter_columns());
    column.SetName("value");
    if (addColumn) {
        column.SetType("Utf8");
        column.SetTypeId(NScheme::NTypeIds::Utf8);
    }
    column.MutableCompression()->SetAlgorithm(algorithm);
    if (level) {
        column.MutableCompression()->SetLevel(*level);
    }
    return request;
}

const NKikimrSchemeOp::TOlapColumn::TSerializer& GetSerializer(
    const NKikimrSchemeOp::TModifyScheme& result, bool addColumn)
{
    const auto& schema = result.GetAlterColumnTable().GetAlterSchema();
    return addColumn
        ? schema.GetAddColumns(0).GetSerializer()
        : schema.GetAlterColumns(0).GetSerializer();
}

const NKikimrSchemeOp::TCompressionOptions& GetCompression(
    const NKikimrSchemeOp::TModifyScheme& result, bool addColumn,
    NKikimrSchemeOp::EColumnCodec codec = NKikimrSchemeOp::ColumnCodecZSTD)
{
    const auto& serializer = GetSerializer(result, addColumn);
    UNIT_ASSERT_VALUES_EQUAL(serializer.GetClassName(), "ARROW_SERIALIZER");
    const auto& compression = serializer.GetArrowCompression();
    UNIT_ASSERT(compression.GetCodec() == codec);
    return compression;
}

} // namespace

Y_UNIT_TEST_SUITE(ColumnCompressionConversion) {
    Y_UNIT_TEST_TWIN(RejectsOverflowingLevel, AddColumn) {
        const i64 levels[] = {
            4294967299LL, // Would silently become level 3 after narrowing to int32.
            4294967303LL, // Would become level 7.
            -4294967293LL, // Would become level 3.
            static_cast<i64>(Max<i32>()) + 1,
            static_cast<i64>(Min<i32>()) - 1,
            Max<i64>(),
            Min<i64>(),
        };
        for (const i64 level : levels) {
            const auto request = MakeRequest(AddColumn, level);
            const auto& column = AddColumn ? request.add_columns(0) : request.alter_columns(0);
            UNIT_ASSERT_VALUES_EQUAL(column.GetCompression().GetLevel(), level);
            NKikimrSchemeOp::TModifyScheme result;
            auto status = Ydb::StatusIds::SUCCESS;
            TString error;
            UNIT_ASSERT_C(!BuildAlterColumnTableModifyScheme(&request, &result, {}, status, error),
                "Accepted out-of-range compression level " << level);
            UNIT_ASSERT_VALUES_EQUAL(status, Ydb::StatusIds::BAD_REQUEST);
            UNIT_ASSERT_STRING_CONTAINS(error, "Compression level");
            UNIT_ASSERT_STRING_CONTAINS(error, "out of range");
            UNIT_ASSERT_STRING_CONTAINS(error, ToString(level));
        }
    }

    Y_UNIT_TEST_TWIN(RejectsLevelOutsideCodecRange, AddColumn) {
        const i64 levels[] = {
            static_cast<i64>(ZSTD_minCLevel()) - 1,
            static_cast<i64>(ZSTD_maxCLevel()) + 1,
            Min<i32>(),
            Max<i32>(),
        };
        for (const i64 level : levels) {
            const auto request = MakeRequest(AddColumn, level);
            NKikimrSchemeOp::TModifyScheme result;
            auto status = Ydb::StatusIds::SUCCESS;
            TString error;
            UNIT_ASSERT_C(!BuildAlterColumnTableModifyScheme(&request, &result, {}, status, error),
                "Accepted out-of-range compression level " << level);
            UNIT_ASSERT_VALUES_EQUAL(status, Ydb::StatusIds::BAD_REQUEST);
            UNIT_ASSERT_STRING_CONTAINS(error, "zstd");
            UNIT_ASSERT_STRING_CONTAINS(error, ToString(level));
            UNIT_ASSERT_STRING_CONTAINS(error, ToString(ZSTD_minCLevel()));
            UNIT_ASSERT_STRING_CONTAINS(error, ToString(ZSTD_maxCLevel()));
        }
    }

    Y_UNIT_TEST_TWIN(PreservesValidLevel, AddColumn) {
        for (const i64 level : {ZSTD_minCLevel(), -5, -1, 0, 3, 7, ZSTD_maxCLevel()}) {
            const auto request = MakeRequest(AddColumn, level);
            NKikimrSchemeOp::TModifyScheme result;
            auto status = Ydb::StatusIds::SUCCESS;
            TString error;
            UNIT_ASSERT_C(BuildAlterColumnTableModifyScheme(&request, &result, {}, status, error), error);
            UNIT_ASSERT_VALUES_EQUAL(status, Ydb::StatusIds::SUCCESS);
            const auto& compression = GetCompression(result, AddColumn);
            UNIT_ASSERT(compression.HasLevel());
            UNIT_ASSERT_VALUES_EQUAL(compression.GetLevel(), level);
        }
    }

    Y_UNIT_TEST_TWIN(PreservesOmittedLevel, AddColumn) {
        for (const auto& [algorithm, codec] : {
            std::pair{"off", NKikimrSchemeOp::ColumnCodecPlain},
            std::pair{"lz4", NKikimrSchemeOp::ColumnCodecLZ4},
            std::pair{"zstd", NKikimrSchemeOp::ColumnCodecZSTD},
        }) {
            const auto request = MakeRequest(AddColumn, std::nullopt, algorithm);
            NKikimrSchemeOp::TModifyScheme result;
            auto status = Ydb::StatusIds::SUCCESS;
            TString error;
            UNIT_ASSERT_C(BuildAlterColumnTableModifyScheme(&request, &result, {}, status, error), error);
            UNIT_ASSERT_VALUES_EQUAL(status, Ydb::StatusIds::SUCCESS);
            UNIT_ASSERT(!GetCompression(result, AddColumn, codec).HasLevel());
        }
    }

    Y_UNIT_TEST_TWIN(RejectsLevelForOtherAlgorithms, AddColumn) {
        for (const auto* algorithm : {"off", "lz4"}) {
            for (const i64 level : {Min<i32>(), -1, 0, 1, ZSTD_maxCLevel()}) {
                const auto request = MakeRequest(AddColumn, level, algorithm);
                NKikimrSchemeOp::TModifyScheme result;
                auto status = Ydb::StatusIds::SUCCESS;
                TString error;
                UNIT_ASSERT_C(!BuildAlterColumnTableModifyScheme(&request, &result, {}, status, error),
                    "Accepted compression level " << level << " for " << algorithm);
                UNIT_ASSERT_VALUES_EQUAL(status, Ydb::StatusIds::BAD_REQUEST);
                UNIT_ASSERT_STRING_CONTAINS(error, "Compression level is only supported for zstd");
            }
        }
    }

    Y_UNIT_TEST_TWIN(RejectsLevelWithoutAlgorithm, AddColumn) {
        auto request = MakeRequest(AddColumn, 0);
        auto& column = *(AddColumn ? request.mutable_add_columns(0) : request.mutable_alter_columns(0));
        column.MutableCompression()->ClearAlgorithm();
        NKikimrSchemeOp::TModifyScheme result;
        auto status = Ydb::StatusIds::SUCCESS;
        TString error;
        UNIT_ASSERT(!BuildAlterColumnTableModifyScheme(&request, &result, {}, status, error));
        UNIT_ASSERT_VALUES_EQUAL(status, Ydb::StatusIds::BAD_REQUEST);
        UNIT_ASSERT_VALUES_EQUAL(error, "Compression level specified without an algorithm");
    }

    Y_UNIT_TEST_TWIN(AllowsResetCompression, AddColumn) {
        auto request = MakeRequest(AddColumn, std::nullopt);
        auto& column = *(AddColumn ? request.mutable_add_columns(0) : request.mutable_alter_columns(0));
        column.MutableCompression()->ClearAlgorithm();
        NKikimrSchemeOp::TModifyScheme result;
        auto status = Ydb::StatusIds::SUCCESS;
        TString error;
        UNIT_ASSERT_C(BuildAlterColumnTableModifyScheme(&request, &result, {}, status, error), error);
        UNIT_ASSERT_VALUES_EQUAL(status, Ydb::StatusIds::SUCCESS);
        const auto& serializer = GetSerializer(result, AddColumn);
        UNIT_ASSERT(!serializer.HasClassName());
        UNIT_ASSERT(!serializer.HasArrowCompression());
    }

    Y_UNIT_TEST_TWIN(SqlCreateAndAlterUseSameCompressionRules, AddColumn) {
        struct TAlgorithmCase {
            const char* Name;
            std::optional<NKikimrSchemeOp::EColumnCodec> Codec;
        };
        const TAlgorithmCase algorithms[] = {
            {nullptr, std::nullopt},
            {"off", NKikimrSchemeOp::ColumnCodecPlain},
            {"OFF", NKikimrSchemeOp::ColumnCodecPlain},
            {"lz4", NKikimrSchemeOp::ColumnCodecLZ4},
            {"Lz4", NKikimrSchemeOp::ColumnCodecLZ4},
            {"zstd", NKikimrSchemeOp::ColumnCodecZSTD},
            {"ZSTD", NKikimrSchemeOp::ColumnCodecZSTD},
            {"rar", std::nullopt},
            {"", std::nullopt},
        };
        const std::optional<i64> levels[] = {
            std::nullopt,
            static_cast<i64>(ZSTD_minCLevel()) - 1,
            ZSTD_minCLevel(),
            -1, 0, 3,
            ZSTD_maxCLevel(),
            static_cast<i64>(ZSTD_maxCLevel()) + 1,
            4294967299LL,
            Min<i64>(), Max<i64>(),
        };
        for (const auto& algorithm : algorithms) {
            for (const auto level : levels) {
                TString expectedError;
                if (algorithm.Name && !algorithm.Codec) {
                    expectedError = "Unknown compression algorithm";
                } else if (level && !algorithm.Name) {
                    expectedError = "Compression level specified without an algorithm";
                } else if (level && algorithm.Codec != NKikimrSchemeOp::ColumnCodecZSTD) {
                    expectedError = "Compression level is only supported for zstd";
                } else if (level && (*level < ZSTD_minCLevel() || *level > ZSTD_maxCLevel())) {
                    expectedError = "out of range";
                }

                NYql::TColumnCompression createCompression;
                if (algorithm.Name) {
                    createCompression.Algorithm = TString(algorithm.Name);
                }
                if (level) {
                    createCompression.Level = *level;
                }
                NKikimrSchemeOp::TOlapColumnDescription createColumn;
                auto createStatus = Ydb::StatusIds::SUCCESS;
                TString createError;
                // This is the same entry point as SQL CREATE TABLE in the KQP gateway.
                const bool valid = FillColumnCompression(createCompression, createColumn, createStatus, createError);
                const auto& createSerializer = createColumn.GetSerializer();
                UNIT_ASSERT_VALUES_EQUAL_C(valid, expectedError.empty(), createError);
                UNIT_ASSERT_VALUES_EQUAL(createStatus, valid ? Ydb::StatusIds::SUCCESS : Ydb::StatusIds::BAD_REQUEST);
                if (!valid) {
                    UNIT_ASSERT_STRING_CONTAINS(createError, expectedError);
                } else if (algorithm.Codec) {
                    UNIT_ASSERT_VALUES_EQUAL(createSerializer.GetClassName(), "ARROW_SERIALIZER");
                    const auto& compression = createSerializer.GetArrowCompression();
                    UNIT_ASSERT(compression.GetCodec() == *algorithm.Codec);
                    UNIT_ASSERT_VALUES_EQUAL(compression.HasLevel(), level.has_value());
                    if (level) {
                        UNIT_ASSERT_VALUES_EQUAL(compression.GetLevel(), *level);
                    }
                } else {
                    UNIT_ASSERT(!createSerializer.HasClassName());
                    UNIT_ASSERT(!createSerializer.HasArrowCompression());
                }

                auto request = MakeRequest(AddColumn, level, algorithm.Name ? algorithm.Name : "");
                if (!algorithm.Name) {
                    auto* column = AddColumn ? request.mutable_add_columns(0) : request.mutable_alter_columns(0);
                    column->MutableCompression()->ClearAlgorithm();
                }
                NKikimrSchemeOp::TModifyScheme result;
                auto status = Ydb::StatusIds::SUCCESS;
                TString error;
                UNIT_ASSERT_VALUES_EQUAL_C(BuildAlterColumnTableModifyScheme(&request, &result, {}, status, error), valid, error);
                UNIT_ASSERT_VALUES_EQUAL(status, createStatus);
                UNIT_ASSERT_VALUES_EQUAL(error, createError);
                if (valid) {
                    UNIT_ASSERT_VALUES_EQUAL(GetSerializer(result, AddColumn).SerializeAsString(), createSerializer.SerializeAsString());
                }
            }
        }
    }

    Y_UNIT_TEST_TWIN(PublicCreateAndAlterValidateCompressionLevel, AddColumn) {
        using TCompression = Ydb::Table::ColumnCompression;
        auto check = [&](TCompression::Algorithm algorithm, std::optional<i32> level, bool valid) {
            Ydb::Table::AlterTableRequest request;
            request.set_path("/Root/Table");
            auto* column = AddColumn ? request.add_add_columns() : request.add_alter_columns();
            column->set_name("value");
            if (AddColumn) {
                column->mutable_type()->mutable_optional_type()->mutable_item()->set_type_id(Ydb::Type::UTF8);
            }
            column->mutable_compression()->set_algorithm(algorithm);
            if (level) {
                column->mutable_compression()->set_compression_level(*level);
            }
            Ydb::Table::CreateTableRequest createRequest;
            auto* createColumn = createRequest.add_columns();
            *createColumn = *column;
            createColumn->mutable_type()->mutable_optional_type()->mutable_item()->set_type_id(Ydb::Type::UTF8);
            NKikimrSchemeOp::TColumnTableDescription createResult;
            auto createStatus = Ydb::StatusIds::SUCCESS;
            TString createError;
            UNIT_ASSERT_VALUES_EQUAL_C(FillColumnDescription(createResult, createRequest.columns(), createStatus, createError), valid, createError);

            NKikimrSchemeOp::TModifyScheme result;
            auto status = Ydb::StatusIds::SUCCESS;
            TString error;
            UNIT_ASSERT_VALUES_EQUAL_C(BuildAlterColumnTableModifyScheme(&request, &result, {}, status, error), valid, error);
            UNIT_ASSERT_VALUES_EQUAL(status, valid ? Ydb::StatusIds::SUCCESS : Ydb::StatusIds::BAD_REQUEST);
            UNIT_ASSERT_VALUES_EQUAL(status, createStatus);
            UNIT_ASSERT_VALUES_EQUAL(error, createError);
            if (valid) {
                UNIT_ASSERT_VALUES_EQUAL(GetSerializer(result, AddColumn).SerializeAsString(),
                    createResult.GetSchema().GetColumns(0).GetSerializer().SerializeAsString());
                const auto& compression = GetSerializer(result, AddColumn).GetArrowCompression();
                UNIT_ASSERT_VALUES_EQUAL(compression.HasLevel(), level.has_value());
                if (level) {
                    UNIT_ASSERT_VALUES_EQUAL(compression.GetLevel(), *level);
                }
            } else {
                UNIT_ASSERT_STRING_CONTAINS(error, "Compression level");
            }
        };
        check(TCompression::ALGORITHM_ZSTD, ZSTD_minCLevel() - 1, false);
        check(TCompression::ALGORITHM_ZSTD, ZSTD_maxCLevel() + 1, false);
        for (const i32 level : {ZSTD_minCLevel(), -1, 0, 3, ZSTD_maxCLevel()}) {
            check(TCompression::ALGORITHM_ZSTD, level, true);
        }
        for (const auto algorithm : {TCompression::ALGORITHM_OFF, TCompression::ALGORITHM_LZ4, TCompression::ALGORITHM_ZSTD}) {
            check(algorithm, std::nullopt, true);
            if (algorithm != TCompression::ALGORITHM_ZSTD) {
                check(algorithm, 0, false);
            }
        }
    }
}

} // namespace NKikimr
