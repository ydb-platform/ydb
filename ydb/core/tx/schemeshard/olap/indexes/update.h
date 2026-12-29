#pragma once
#include <ydb/services/bg_tasks/abstract/interface.h>
#include <ydb/core/protos/flat_scheme_op.pb.h>
#include <ydb/core/tx/schemeshard/olap/common/common.h>
#include <ydb/library/accessor/accessor.h>
#include <ydb/core/tx/columnshard/engines/scheme/indexes/abstract/constructor.h>

namespace NKikimr::NSchemeShard {

    class TOlapMoveIndex {
    private:
        YDB_READONLY_DEF(TString, SourceName);
        YDB_READONLY_DEF(TString, DestinationName);
        YDB_READONLY(bool, ReplaceDestination, false);

    public:
        TOlapMoveIndex() = default;

        TOlapMoveIndex(TString sourceName, TString destinationName, const bool replaceDestination)
            : SourceName(std::move(sourceName))
            , DestinationName(std::move(destinationName))
            , ReplaceDestination(replaceDestination)
        {
        }
    };

    class TOlapIndexUpsert {
    private:
        YDB_READONLY_DEF(TString, Name);
        YDB_READONLY_DEF(TString, TypeName);
        YDB_READONLY_DEF(std::optional<TString>, StorageId);
        YDB_READONLY_DEF(std::optional<bool>, InheritPortionStorage);
    protected:
        NBackgroundTasks::TInterfaceProtoContainer<NOlap::NIndexes::IIndexMetaConstructor> IndexConstructor;
    public:
        TOlapIndexUpsert() = default;

        const NBackgroundTasks::TInterfaceProtoContainer<NOlap::NIndexes::IIndexMetaConstructor>& GetIndexConstructor() const {
            return IndexConstructor;
        }

        [[nodiscard]] TConclusionStatus DeserializeFromProto(const NKikimrSchemeOp::TOlapIndexRequested& requestedProto);
        void SerializeToProto(NKikimrSchemeOp::TOlapIndexRequested& requestedProto) const;
    };

    class TOlapIndexesUpdate {
    private:
        YDB_READONLY_DEF(TVector<TOlapIndexUpsert>, UpsertIndexes);
        YDB_READONLY_DEF(TSet<TString>, DropIndexes);
        YDB_READONLY_DEF(TVector<TOlapMoveIndex>, MoveIndexes);
    public:
        [[nodiscard]] bool Parse(const NKikimrSchemeOp::TAlterColumnTableSchema& alterRequest, IErrorCollector& errors);
    };
}
