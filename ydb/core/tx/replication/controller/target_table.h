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

        TTableConfig(const TString& srcPath, const TString& dstPath)
            : TConfigBase(ETargetKind::Table, srcPath, dstPath)
        {}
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

        TIndexTableConfig(const TString& srcPath, const TString& dstPath, bool srcIsImpl,
                TReplication::EIndexTableType indexType = TReplication::EIndexTableType::Ordinary)
            : TConfigBase(ETargetKind::IndexTable, srcPath, dstPath)
            , SrcIsImpl(srcIsImpl)
            , IndexType(indexType)
        {}

        bool GetSrcIsImpl() const override {
            return SrcIsImpl;
        }

        TReplication::EIndexTableType GetIndexTableType() const override { return IndexType; }

    private:
        const bool SrcIsImpl;
        const TReplication::EIndexTableType IndexType;
    };

    explicit TTargetIndexTable(TReplication* replication,
        ui64 id, const IConfig::TPtr& config);

    TString GetSrcIndexPath() const override;
    void SetIndexTableType(TReplication::EIndexTableType type);

protected:
    TString BuildStreamPath() const override;

    bool SrcIsImpl = false;
};

}
