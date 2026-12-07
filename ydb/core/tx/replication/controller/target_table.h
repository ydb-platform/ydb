#pragma once

#include "target_with_stream.h"

#include <ydb/public/sdk/cpp/include/ydb-cpp-sdk/client/table/table.h>

namespace NKikimr::NReplication::NController {

TVector<TReplication::ITarget::IConfig::TPtr> GetReplicatedIndexTargets(const NYdb::NTable::TIndexDescription& index,
    const TString& srcTable, const TString& dstTable, bool compactFulltext);

class TTargetTable: public TTargetWithStream {
public:
    struct TTableConfig: public TConfigBase {
        using TPtr = std::shared_ptr<TTableConfig>;

        TTableConfig(const TString& srcPath, const TString& dstPath, bool replicaLocalFulltext = false)
            : TConfigBase(ETargetKind::Table, srcPath, dstPath)
            , ReplicaLocalFulltext(replicaLocalFulltext)
        {}

        bool IsReplicaLocalFulltext() const override {
            return ReplicaLocalFulltext;
        }

    private:
        const bool ReplicaLocalFulltext;
    };

    explicit TTargetTable(TReplication* replication,
        ui64 id, const IConfig::TPtr& config);

protected:
    TString BuildStreamPath() const override;
};

class TTargetIndexTable: public TTargetWithStream {
public:
    struct TIndexTableConfig: public TConfigBase {
        using TPtr = std::shared_ptr<TIndexTableConfig>;

        TIndexTableConfig(const TString& srcPath, const TString& dstPath, bool srcIsImpl, bool rowIdIndex = false, bool fulltextOrJsonIndex = false)
            : TConfigBase(ETargetKind::IndexTable, srcPath, dstPath)
            , SrcIsImpl(srcIsImpl)
            , RowIdIndex(rowIdIndex)
            , FulltextOrJsonIndex(fulltextOrJsonIndex)
        {}

        bool GetSrcIsImpl() const override {
            return SrcIsImpl;
        }

        bool IsRowIdIndex() const override { return RowIdIndex; }
        bool IsFulltextOrJsonIndex() const override { return FulltextOrJsonIndex; }

    private:
        const bool SrcIsImpl;
        const bool RowIdIndex;
        const bool FulltextOrJsonIndex;
    };

    explicit TTargetIndexTable(TReplication* replication,
        ui64 id, const IConfig::TPtr& config);

    TString GetSrcIndexPath() const override;

protected:
    TString BuildStreamPath() const override;

    bool SrcIsImpl = false;
};

}
