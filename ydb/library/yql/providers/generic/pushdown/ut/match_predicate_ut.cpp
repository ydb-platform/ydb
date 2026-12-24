#include <ydb/library/yql/providers/generic/pushdown/yql_generic_match_predicate.h>

#include <library/cpp/testing/unittest/registar.h>

#include <google/protobuf/text_format.h>

namespace {

    NYql::NConnector::NApi::TPredicate BuildPredicate(const TString& text) {
        NYql::NConnector::NApi::TPredicate predicate;
        UNIT_ASSERT(google::protobuf::TextFormat::ParseFromString(text, &predicate));
        return predicate;
    }

    NYql::NGenericPushDown::TColumnStatistics BuildTimestampStats(const TInstant& from, const TInstant& to) {
        NYql::NGenericPushDown::TColumnStatistics statistics;
        statistics.ColumnType.set_type_id(::Ydb::Type::TIMESTAMP);
        statistics.Timestamp.ConstructInPlace();
        statistics.Timestamp->lowValue = from;
        statistics.Timestamp->highValue = to;
        return statistics;
    }

    using TComparison = NYql::NConnector::NApi::TPredicate::TComparison;

    NYql::NConnector::NApi::TPredicate TimestampComparison(const TString& column, TComparison::EOperation operation, i64 value) {
        NYql::NConnector::NApi::TPredicate predicate;
        auto* comparison = predicate.mutable_comparison();
        comparison->set_operation(operation);
        comparison->mutable_left_value()->set_column(column);
        auto* constant = comparison->mutable_right_value()->mutable_typed_value();
        constant->mutable_type()->set_type_id(Ydb::Type::TIMESTAMP);
        constant->mutable_value()->set_int64_value(value);
        return predicate;
    }

} // namespace

Y_UNIT_TEST_SUITE(MatchPredicate) {
    Y_UNIT_TEST(EmptyMatch) {
        UNIT_ASSERT(MatchPredicate(TMap<TString, NYql::NGenericPushDown::TColumnStatistics>{}, NYql::NConnector::NApi::TPredicate{}));
    }

    Y_UNIT_TEST(EmptyWhere) {
        UNIT_ASSERT(MatchPredicate(TMap<TString, NYql::NGenericPushDown::TColumnStatistics>{{{"col1", NYql::NGenericPushDown::TColumnStatistics{}},
                                                                                             {"col2", NYql::NGenericPushDown::TColumnStatistics{}}}},
                                   NYql::NConnector::NApi::TPredicate{}));
    }

    Y_UNIT_TEST(Between) {
        UNIT_ASSERT(MatchPredicate(TMap<TString, NYql::NGenericPushDown::TColumnStatistics>{{{"col1", BuildTimestampStats(TInstant::ParseIso8601("2024-03-01T00:00:00Z"), TInstant::ParseIso8601("2024-03-01T23:59:59Z"))}}},
                                   BuildPredicate(
                                       R"proto(
                                between {
                                    value {
                                        column: "col1"
                                    }
                                    least {
                                        typed_value {
                                            type {
                                                type_id: TIMESTAMP
                                            }
                                            value {
                                                int64_value: 1709290801000000 # 2024-03-01T11:00:01.000Z
                                            }
                                        }
                                    }
                                    greatest {
                                        typed_value {
                                            type {
                                                type_id: TIMESTAMP
                                            }
                                            value {
                                                int64_value: 1709294401000000 # 2024-03-01T12:00:01.000Z
                                            }
                                        }
                                    }
                                }
                            )proto")));
    }

    Y_UNIT_TEST(Less) {
        UNIT_ASSERT(MatchPredicate(TMap<TString, NYql::NGenericPushDown::TColumnStatistics>{{{"col1", BuildTimestampStats(TInstant::ParseIso8601("2024-03-01T00:00:00Z"), TInstant::ParseIso8601("2024-03-01T23:59:59Z"))}}},
                                   BuildPredicate(
                                       R"proto(
                                comparison {
                                    operation: L
                                    left_value {
                                        column: "col1"
                                    }
                                    right_value {
                                        typed_value {
                                            type {
                                                type_id: TIMESTAMP
                                            }
                                            value {
                                                int64_value: 1709290801000000 # 2024-03-01T11:00:01.000Z
                                            }
                                        }
                                    }
                                }
                            )proto")));
    }

    Y_UNIT_TEST(NotLess) {
        UNIT_ASSERT(!MatchPredicate(TMap<TString, NYql::NGenericPushDown::TColumnStatistics>{{{"col1", BuildTimestampStats(TInstant::ParseIso8601("2024-03-02T00:00:00Z"), TInstant::ParseIso8601("2024-03-02T23:59:59Z"))}}},
                                    BuildPredicate(
                                        R"proto(
                                    comparison {
                                        operation: L
                                        left_value {
                                            column: "col1"
                                        }
                                        right_value {
                                            typed_value {
                                                type {
                                                    type_id: TIMESTAMP
                                                }
                                                value {
                                                    int64_value: 1709290801000000 # 2024-03-01T11:00:01.000Z
                                                }
                                            }
                                        }
                                    }
                                )proto")));
    }

    Y_UNIT_TEST(RightColumn) {
        UNIT_ASSERT(MatchPredicate(TMap<TString, NYql::NGenericPushDown::TColumnStatistics>{{{"col1", BuildTimestampStats(TInstant::ParseIso8601("2024-03-01T00:00:00Z"), TInstant::ParseIso8601("2024-03-01T23:59:59Z"))}}},
                                   BuildPredicate(
                                       R"proto(
                                comparison {
                                    operation: G
                                    left_value {
                                        typed_value {
                                            type {
                                                type_id: TIMESTAMP
                                            }
                                            value {
                                                int64_value: 1709290801000000 # 2024-03-01T11:00:01.000Z
                                            }
                                        }
                                    }
                                    right_value {
                                        column: "col1"
                                    }
                                }
                            )proto")));
    }

    Y_UNIT_TEST(TimestampNotEqual) {
        const auto value = TInstant::MicroSeconds(2);
        const auto before = TInstant::MicroSeconds(1);
        const auto after = TInstant::MicroSeconds(3);
        auto predicate = TimestampComparison("ts", TComparison::NE, /* value */ 2);
        auto matches = [&](TInstant lo, TInstant hi) {
            return MatchPredicate(TMap<TString, NYql::NGenericPushDown::TColumnStatistics>{ { "ts", BuildTimestampStats(lo, hi) } }, predicate);
        };

        for (bool reversed : { false, true }) {
            if (reversed) {
                auto* comparison = predicate.mutable_comparison();
                comparison->mutable_left_value()->Swap(comparison->mutable_right_value());
            }

            UNIT_ASSERT(matches(value, after));
            UNIT_ASSERT(matches(before, value));
            UNIT_ASSERT(matches(before, after));
            UNIT_ASSERT(matches(after, after));
            UNIT_ASSERT(!matches(value, value));
        }
    }

    Y_UNIT_TEST(NegatedComparisonKeepsMixedRange) {
        const TMap<TString, NYql::NGenericPushDown::TColumnStatistics> columns{ { "ts",
            BuildTimestampStats(TInstant::MicroSeconds(1), TInstant::MicroSeconds(3)) } };

        for (const auto operation : { TComparison::EQ, TComparison::NE, TComparison::L, TComparison::LE, TComparison::G, TComparison::GE }) {
            NYql::NConnector::NApi::TPredicate predicate;
            *predicate.mutable_negation()->mutable_operand() = TimestampComparison("ts", operation, /* value */ 2);
            UNIT_ASSERT_C(MatchPredicate(columns, predicate), static_cast<int>(operation));
        }
    }

    Y_UNIT_TEST(NegatedConjunction) {
        NYql::NConnector::NApi::TPredicate predicate;
        auto* conjunction = predicate.mutable_negation()->mutable_operand()->mutable_conjunction();
        *conjunction->add_operands() = TimestampComparison("started", TComparison::EQ, /* value */ 1);
        *conjunction->add_operands() = TimestampComparison("finished", TComparison::EQ, /* value */ 2);

        const auto a = TInstant::MicroSeconds(1);
        const auto b = TInstant::MicroSeconds(2);
        TMap<TString, NYql::NGenericPushDown::TColumnStatistics> columns;
        columns["started"] = BuildTimestampStats(a, a);
        UNIT_ASSERT(MatchPredicate(columns, predicate));
        columns["finished"] = BuildTimestampStats(a, b);
        UNIT_ASSERT(MatchPredicate(columns, predicate));
        columns["finished"] = BuildTimestampStats(b, b);
        UNIT_ASSERT(!MatchPredicate(columns, predicate));
    }

    Y_UNIT_TEST(NegatedBetween) {
        const auto predicate = BuildPredicate(R"pb(
            negation {
              operand {
                between {
                  value { column: "ts" }
                  least {
                    typed_value {
                      type { type_id: TIMESTAMP }
                      value { int64_value: 1 }
                    }
                  }
                  greatest {
                    typed_value {
                      type { type_id: TIMESTAMP }
                      value { int64_value: 2 }
                    }
                  }
                }
              }
            }
        )pb");
        TMap<TString, NYql::NGenericPushDown::TColumnStatistics> columns;
        columns["ts"] = BuildTimestampStats(TInstant::MicroSeconds(1), TInstant::MicroSeconds(3));
        UNIT_ASSERT(MatchPredicate(columns, predicate));
        columns["ts"] = BuildTimestampStats(TInstant::MicroSeconds(1), TInstant::MicroSeconds(2));
        UNIT_ASSERT(!MatchPredicate(columns, predicate));
    }
} // Y_UNIT_TEST_SUITE(MatchPredicate)
