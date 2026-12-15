#include "kqp_tx.h"

#include <contrib/libs/protobuf/src/google/protobuf/util/message_differencer.h>

namespace NKikimr {
namespace NKqp {

using namespace NYql;

namespace {

template <typename TFunc>
void ForEachWrittenTable(const TKqpPhyTxHolder& tx, TFunc&& visit) {
    auto visitSink = [&](const NKqpProto::TKqpInternalSink& sink) {
        const auto& sinkSettings = sink.GetSettings();
        if (sinkSettings.Is<NKikimrKqp::TKqpTableSinkSettings>()) {
            NKikimrKqp::TKqpTableSinkSettings settings;
            AFL_ENSURE(sinkSettings.UnpackTo(&settings));
            const auto& table = settings.GetTable();
            visit(TPathId(table.GetOwnerId(), table.GetTableId()));
            for (const auto& index : settings.GetIndexes()) {
                visit(TPathId(index.GetTable().GetOwnerId(), index.GetTable().GetTableId()));
            }
        }
    };
    for (const auto& stage : tx.GetStages()) {
        for (const auto& sink : stage.GetSinks()) {
            visitSink(sink.GetInternalSink());
        }
        for (const auto& transform : stage.GetOutputTransforms()) {
            visitSink(transform.GetInternalSink());
        }
    }
}

} // namespace

void TDeferredEffects::AddWrittenTables(const TKqpPhyTxHolder& tx) {
    ForEachWrittenTable(tx, [&](const TPathId& table) { WrittenTables.insert(table); });
}

bool TDeferredEffects::HasWriteConflict(const TKqpPhyTxHolder& tx) const {
    if (WrittenTables.empty()) {
        return false;
    }
    bool conflict = false;
    ForEachWrittenTable(tx, [&](const TPathId& table) { conflict = conflict || WrittenTables.contains(table); });
    return conflict;
}

TKqpTransactionInfo TKqpTransactionContext::GetInfo() const {
    TKqpTransactionInfo txInfo;

    // Status
    if (Invalidated) {
        txInfo.Status = TKqpTransactionInfo::EStatus::Aborted;
    } else if (Closed) {
        txInfo.Status = TKqpTransactionInfo::EStatus::Committed;
    } else {
        txInfo.Status = TKqpTransactionInfo::EStatus::Active;
    }

    // Kind
    bool hasReads = false;
    bool hasWrites = false;
    for (auto& pair : TableOperations) {
        hasReads = hasReads || (pair.second & KikimrReadOps());
        hasWrites = hasWrites || (pair.second & KikimrModifyOps());
    }

    if (hasReads) {
        txInfo.Kind = hasWrites
            ? TKqpTransactionInfo::EKind::ReadWrite
            : TKqpTransactionInfo::EKind::ReadOnly;
    } else {
        txInfo.Kind = hasWrites
            ? TKqpTransactionInfo::EKind::WriteOnly
            : TKqpTransactionInfo::EKind::Pure;
    }

    txInfo.TotalDuration = FinishTime - CreationTime;
    txInfo.ServerDuration = QueriesDuration;
    txInfo.QueriesCount = QueriesCount;

    return txInfo;
}

bool GuaranteesRepeatableReads(NKqpProto::EIsolationLevel isolationLevel) {
    switch (isolationLevel) {
        case NKqpProto::ISOLATION_LEVEL_SERIALIZABLE:
        case NKqpProto::ISOLATION_LEVEL_STRICT_SERIALIZABLE:
        case NKqpProto::ISOLATION_LEVEL_SNAPSHOT_RO:
        case NKqpProto::ISOLATION_LEVEL_SNAPSHOT_RW:
            // These run on a single snapshot reused by every statement of the transaction.
            return true;

        case NKqpProto::ISOLATION_LEVEL_READ_COMMITTED_RW:
            // Every statement is meant to see the latest committed data.
            return false;

        case NKqpProto::ISOLATION_LEVEL_ONLINE_RO:
        case NKqpProto::ISOLATION_LEVEL_INCONSISTENT_ONLINE_RO:
        case NKqpProto::ISOLATION_LEVEL_READ_STALE:
            // No snapshot at all, and consistency between statements is not promised.
            return false;

        case NKqpProto::ISOLATION_LEVEL_UNDEFINED:
            // A query without transaction control: every statement is its own transaction.
            return false;

        case NKqpProto::EIsolationLevel_INT_MIN_SENTINEL_DO_NOT_USE_:
        case NKqpProto::EIsolationLevel_INT_MAX_SENTINEL_DO_NOT_USE_:
            break;
    }

    Y_UNREACHABLE();
}

bool NeedSnapshot(const TKqpTransactionContext& txCtx, const NYql::TKikimrConfiguration& config, bool rollbackTx,
    bool commitTx, const NKqpProto::TKqpPhyQuery& physicalQuery)
{
    Y_UNUSED(config);

    if (*txCtx.EffectiveIsolationLevel != NKqpProto::ISOLATION_LEVEL_SERIALIZABLE &&
        *txCtx.EffectiveIsolationLevel != NKqpProto::ISOLATION_LEVEL_STRICT_SERIALIZABLE &&
        *txCtx.EffectiveIsolationLevel != NKqpProto::ISOLATION_LEVEL_SNAPSHOT_RO &&
        *txCtx.EffectiveIsolationLevel != NKqpProto::ISOLATION_LEVEL_SNAPSHOT_RW &&
        *txCtx.EffectiveIsolationLevel != NKqpProto::ISOLATION_LEVEL_READ_COMMITTED_RW)
        return false;

    if (*txCtx.EffectiveIsolationLevel == NKqpProto::ISOLATION_LEVEL_READ_COMMITTED_RW) {
        // In Read Committed mode, each query should see the latest committed data,
        // so we need a fresh snapshot for each query, not a cached one.
        return true;
    }

    if (txCtx.GetSnapshot().IsValid())
        return false;

    if (rollbackTx)
        return false;
    if (!commitTx)
        return true;

    size_t readPhases = 0;
    bool hasEffects = false;
    bool hasInsert = false;

    for (const auto &tx : physicalQuery.GetTransactions()) {
        if (tx.GetHasEffects()) {
            hasEffects = true;
        }

        for (const auto &stage : tx.GetStages()) {
            readPhases += stage.SourcesSize();

            auto processTableSink = [&](const NKqpProto::TKqpInternalSink& intSink) {
                if (!intSink.GetSettings().Is<NKikimrKqp::TKqpTableSinkSettings>()) {
                    return;
                }
                NKikimrKqp::TKqpTableSinkSettings sinkSettings;
                AFL_ENSURE(intSink.GetSettings().UnpackTo(&sinkSettings));


                AFL_ENSURE(tx.GetHasEffects() || sinkSettings.GetInconsistentTx());
                if (sinkSettings.GetType() == NKikimrKqp::TKqpTableSinkSettings::MODE_INSERT) {
                    hasInsert = true;
                    ++readPhases;
                }
                if (!sinkSettings.GetLookupColumns().empty()) {
                    ++readPhases;
                }
                for (const auto& index : sinkSettings.GetIndexes()) {
                    if (index.GetIsUniq()) {
                        ++readPhases;
                    }
                }
            };

            for (const auto &sink : stage.GetSinks()) {
                if (sink.GetTypeCase() == NKqpProto::TKqpSink::kInternalSink) {
                    processTableSink(sink.GetInternalSink());
                }
            }

            for (const auto &transform : stage.GetOutputTransforms()) {
                if (transform.GetTypeCase() == NKqpProto::TKqpOutputTransform::kInternalSink) {
                    processTableSink(transform.GetInternalSink());
                }
            }

            for (const auto &input : stage.GetInputs()) {
                if (input.GetTypeCase() == NKqpProto::TKqpPhyConnection::kStreamLookup
                        || input.GetTypeCase() == NKqpProto::TKqpPhyConnection::kVectorResolve) {
                    // We need snapshot for stream lookup, besause it's used for dependent reads
                    return true;
                }
            }

            for (const auto &tableOp : stage.GetTableOps()) {
                if (tableOp.GetTypeCase() == NKqpProto::TKqpPhyTableOperation::kReadOlapRange) {
                    // always need snapshot for OLAP reads
                    return true;
                }
            }
        }
    }

    if (txCtx.NeedUncommittedChangesFlush || AppData()->FeatureFlags.GetEnableForceImmediateEffectsExecution()) {
        return true;
    }

    if (*txCtx.EffectiveIsolationLevel == NKqpProto::ISOLATION_LEVEL_STRICT_SERIALIZABLE) {
        // In Strict Serializable mode, all read-only transactions must acquire snapshot
        return hasEffects ? readPhases > 1 : readPhases > 0;
    }

    if (*txCtx.EffectiveIsolationLevel == NKqpProto::ISOLATION_LEVEL_SNAPSHOT_RW && hasEffects) {
        // Avoid acquiring snapshot for WriteOnly transactions.
        // If there are more than one INSERT, we have to acquiring snapshot,
        // because INSERT has output (error or no error).
        return hasInsert ? readPhases > 1 : readPhases > 0;
    }

    // We need snapshot when there are multiple table read phases, most
    // likely it involves multiple tables and we would have to use a
    // distributed commit otherwise. Taking snapshot helps as avoid TLI
    // for read-only transactions, and costs less than a final distributed
    // commit.
    // NOTE: In case of read from single shard, we won't take snapshot.
    return readPhases > 1;
}

bool HasOlapTableReadInTx(const NKqpProto::TKqpPhyQuery& physicalQuery) {
    for (const auto &tx : physicalQuery.GetTransactions()) {
        for (const auto &stage : tx.GetStages()) {
            for (const auto &tableOp : stage.GetTableOps()) {
                if (tableOp.GetTypeCase() == NKqpProto::TKqpPhyTableOperation::kReadOlapRange) {
                    return true;
                }
            }
        }
    }
    return false;
}

bool HasOlapTableWriteInStage(const NKqpProto::TKqpPhyStage& stage) {
    for (const auto& sink : stage.GetSinks()) {
        if (sink.GetTypeCase() == NKqpProto::TKqpSink::kInternalSink && sink.GetInternalSink().GetSettings().Is<NKikimrKqp::TKqpTableSinkSettings>()) {
            NKikimrKqp::TKqpTableSinkSettings settings;
            YQL_ENSURE(sink.GetInternalSink().GetSettings().UnpackTo(&settings), "Failed to unpack settings");
            return settings.GetIsOlap();
        }
    }
    for (const auto& transform : stage.GetOutputTransforms()) {
        if (transform.GetTypeCase() == NKqpProto::TKqpOutputTransform::kInternalSink && transform.GetInternalSink().GetSettings().Is<NKikimrKqp::TKqpTableSinkSettings>()) {
            NKikimrKqp::TKqpTableSinkSettings settings;
            YQL_ENSURE(transform.GetInternalSink().GetSettings().UnpackTo(&settings), "Failed to unpack settings");
            return settings.GetIsOlap();
        }
    }
    return false;
}

bool HasOlapTableWriteInTx(const NKqpProto::TKqpPhyQuery& physicalQuery) {
    for (const auto &tx : physicalQuery.GetTransactions()) {
        for (const auto &stage : tx.GetStages()) {
            if (HasOlapTableWriteInStage(stage)) {
                return true;
            }
        }
    }
    return false;
}

bool HasOltpTableReadInTx(const NKqpProto::TKqpPhyQuery& physicalQuery) {
    for (const auto &tx : physicalQuery.GetTransactions()) {
        for (const auto &stage : tx.GetStages()) {
            for (const auto &source : stage.GetSources()) {
                if (source.GetTypeCase() == NKqpProto::TKqpSource::kReadRangesSource){
                    return true;
                }

                if (source.GetTypeCase() == NKqpProto::TKqpSource::kFullTextSource) {
                    return true;
                }
            }
            for (const auto &tableOp : stage.GetTableOps()) {
                switch (tableOp.GetTypeCase()) {
                    case NKqpProto::TKqpPhyTableOperation::kReadRange:
                    case NKqpProto::TKqpPhyTableOperation::kReadRanges:
                        return true;
                    case NKqpProto::TKqpPhyTableOperation::kReadOlapRange:
                        break;
                    case NKqpProto::TKqpPhyTableOperation::kUpsertRows:
                    case NKqpProto::TKqpPhyTableOperation::kDeleteRows:
                    default:
                        YQL_ENSURE(false, "unexpected type");
                }
            }
        }
    }
    return false;
}

bool HasOltpTableWriteInTx(const NKqpProto::TKqpPhyQuery& physicalQuery) {
    for (const auto &tx : physicalQuery.GetTransactions()) {
        for (const auto &stage : tx.GetStages()) {
            for (const auto &tableOp : stage.GetTableOps()) {
                if (tableOp.GetTypeCase() == NKqpProto::TKqpPhyTableOperation::kUpsertRows
                    || tableOp.GetTypeCase() == NKqpProto::TKqpPhyTableOperation::kDeleteRows) {
                    AFL_ENSURE(false);
                }
            }

            for (const auto& sink : stage.GetSinks()) {
                if (sink.GetTypeCase() == NKqpProto::TKqpSink::kInternalSink && sink.GetInternalSink().GetSettings().Is<NKikimrKqp::TKqpTableSinkSettings>()) {
                    NKikimrKqp::TKqpTableSinkSettings settings;
                    YQL_ENSURE(sink.GetInternalSink().GetSettings().UnpackTo(&settings), "Failed to unpack settings");
                    return !settings.GetIsOlap();
                }
            }

            for (const auto& transform : stage.GetOutputTransforms()) {
                if (transform.GetTypeCase() == NKqpProto::TKqpOutputTransform::kInternalSink && transform.GetInternalSink().GetSettings().Is<NKikimrKqp::TKqpTableSinkSettings>()) {
                    NKikimrKqp::TKqpTableSinkSettings settings;
                    YQL_ENSURE(transform.GetInternalSink().GetSettings().UnpackTo(&settings), "Failed to unpack settings");
                    return !settings.GetIsOlap();
                }
            }
        }
    }
    return false;
}

bool HasUncommittedChangesRead(THashSet<NKikimr::TTableId>& modifiedTables, const NKqpProto::TKqpPhyQuery& physicalQuery, const bool commit) {
    auto getTable = [](const NKqpProto::TKqpPhyTableId& table) {
        return NKikimr::TTableId(table.GetOwnerId(), table.GetTableId());
    };

    for (size_t index = 0; index < physicalQuery.TransactionsSize(); ++index) {
        const auto &tx = physicalQuery.GetTransactions()[index];
        for (const auto &stage : tx.GetStages()) {
            for (const auto &tableOp : stage.GetTableOps()) {
                switch (tableOp.GetTypeCase()) {
                    case NKqpProto::TKqpPhyTableOperation::kReadRange:
                    case NKqpProto::TKqpPhyTableOperation::kReadRanges: {
                        if (modifiedTables.contains(getTable(tableOp.GetTable()))) {
                            return true;
                        }
                        break;
                    }
                    case NKqpProto::TKqpPhyTableOperation::kReadOlapRange:
                        modifiedTables.insert(getTable(tableOp.GetTable()));
                        break;
                    case NKqpProto::TKqpPhyTableOperation::kUpsertRows:
                    case NKqpProto::TKqpPhyTableOperation::kDeleteRows:
                    default:
                        YQL_ENSURE(false, "unexpected type");
                }
            }

            for (const auto& input : stage.GetInputs()) {
                switch (input.GetTypeCase()) {
                case NKqpProto::TKqpPhyConnection::kStreamLookup:
                    if (modifiedTables.contains(getTable(input.GetStreamLookup().GetTable()))) {
                        return true;
                    }
                    break;
                case NKqpProto::TKqpPhyConnection::kSequencer:
                    return true;
                case NKqpProto::TKqpPhyConnection::kVectorSearch: {
                    // The actor reads the index impl tables and (unless the index covers every
                    // output column) the main table inside the connection, so there is no
                    // separate read operation in the plan to catch here.
                    const auto& vectorSearch = input.GetVectorSearch();
                    if (modifiedTables.contains(getTable(vectorSearch.GetTable()))
                        || modifiedTables.contains(getTable(vectorSearch.GetLevelTable()))
                        || modifiedTables.contains(getTable(vectorSearch.GetPostingTable())))
                    {
                        return true;
                    }
                    break;
                }
                case NKqpProto::TKqpPhyConnection::kVectorResolve: // FIXME: Maybe, when prefix tables are enabled
                case NKqpProto::TKqpPhyConnection::kUnionAll:
                case NKqpProto::TKqpPhyConnection::kParallelUnionAll:
                case NKqpProto::TKqpPhyConnection::kMap:
                case NKqpProto::TKqpPhyConnection::kHashShuffle:
                case NKqpProto::TKqpPhyConnection::kBroadcast:
                case NKqpProto::TKqpPhyConnection::kMapShard:
                case NKqpProto::TKqpPhyConnection::kShuffleShard:
                case NKqpProto::TKqpPhyConnection::kResult:
                case NKqpProto::TKqpPhyConnection::kValue:
                case NKqpProto::TKqpPhyConnection::kMerge:
                case NKqpProto::TKqpPhyConnection::kDqSourceStreamLookup:
                case NKqpProto::TKqpPhyConnection::TYPE_NOT_SET:
                    break;
                }
            }

            for (const auto& source : stage.GetSources()) {
                if (source.GetTypeCase() == NKqpProto::TKqpSource::kReadRangesSource) {
                    if (modifiedTables.contains(getTable(source.GetReadRangesSource().GetTable()))) {
                        return true;
                    }
                } else if (source.GetTypeCase() == NKqpProto::TKqpSource::kFullTextSource) {
                    if (modifiedTables.contains(getTable(source.GetFullTextSource().GetTable()))) {
                        return true;
                    }
                } else {
                    return true;
                }
            }

            auto processSinkSettings = [&](NKikimrKqp::TKqpTableSinkSettings& settings) {
                const bool tableModifiedBefore = modifiedTables.contains(getTable(settings.GetTable()));
                modifiedTables.insert(getTable(settings.GetTable()));
                for (const auto& index : settings.GetIndexes()) {
                    modifiedTables.insert(getTable(index.GetTable()));
                }

                if (settings.GetNeedLookup() && tableModifiedBefore) {
                    AFL_ENSURE(settings.GetType() != NKikimrKqp::TKqpTableSinkSettings::MODE_INSERT);
                    return true;
                }

                // For plans compatibility with old indexes. Don't need it for new.
                for (const auto& index : settings.GetIndexes()) {
                    if (index.GetIsUniq() && tableModifiedBefore) {
                        return true;
                    }
                }

                if (settings.GetType() == NKikimrKqp::TKqpTableSinkSettings::MODE_INSERT && !commit) {
                    // INSERT with sink should be executed immediately, because it returns an error in case of duplicate rows.
                    return true;
                }

                return false;
            };

            for (const auto& sink : stage.GetSinks()) {
                if (sink.GetTypeCase() == NKqpProto::TKqpSink::kInternalSink) {
                    YQL_ENSURE(sink.GetInternalSink().GetSettings().Is<NKikimrKqp::TKqpTableSinkSettings>());
                    NKikimrKqp::TKqpTableSinkSettings settings;
                    YQL_ENSURE(sink.GetInternalSink().GetSettings().UnpackTo(&settings), "Failed to unpack settings");

                    if (processSinkSettings(settings)) {
                        return true;
                    }
                } else {
                    return true;
                }
            }

            for (const auto& transform : stage.GetOutputTransforms()) {
                AFL_ENSURE(transform.GetTypeCase() == NKqpProto::TKqpOutputTransform::kInternalSink);
                AFL_ENSURE(transform.GetInternalSink().GetSettings().Is<NKikimrKqp::TKqpTableSinkSettings>());
                NKikimrKqp::TKqpTableSinkSettings settings;
                YQL_ENSURE(transform.GetInternalSink().GetSettings().UnpackTo(&settings), "Failed to unpack settings");

                if (processSinkSettings(settings)) {
                    return true;
                }
            }
        }
    }
    return false;
}

} // namespace NKqp
} // namespace NKikimr
