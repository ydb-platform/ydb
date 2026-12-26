#pragma once
#include <ydb/core/tablet_flat/tablet_flat_executor.h>
#include <ydb/core/tx/columnshard/bg_tasks/abstract/adapter.h>
#include <ydb/core/tx/columnshard/bg_tasks/abstract/control.h>
#include <ydb/core/tx/columnshard/bg_tasks/abstract/session.h>
#include <ydb/core/tx/columnshard/bg_tasks/abstract/task.h>
#include <ydb/core/tx/columnshard/bg_tasks/session/session.h>
#include <ydb/core/tx/columnshard/bg_tasks/session/storage.h>

namespace NKikimrTxBackgroundProto {
class TTaskContainer;
class TSessionControlContainer;
}   // namespace NKikimrTxBackgroundProto

namespace NKikimr::NOlap::NBackground {

class TSessionsManager {
private:
    bool Started = false;
    bool Finished = false;
    std::shared_ptr<TSessionsStorage> Storage;
    std::shared_ptr<ITabletAdapter> Adapter;

public:
    TSessionsManager(const std::shared_ptr<ITabletAdapter>& adapter)
        : Adapter(adapter)
    {
        Storage = std::make_shared<TSessionsStorage>();
    }

    std::vector<TSessionInfoReport> GetSessionsInfoForReport() const {
        return Storage->GetSessionsInfoForReport();
    }

    bool LoadIdempotency(NTabletFlatExecutor::TTransactionContext& txc);

    [[nodiscard]] std::unique_ptr<NTabletFlatExecutor::ITransaction> TxAddTask(const TTask& task);
    [[nodiscard]] std::unique_ptr<NTabletFlatExecutor::ITransaction> TxAddTaskFromProto(
        const NKikimrTxBackgroundProto::TTaskContainer& taskProto);
    [[nodiscard]] std::unique_ptr<NTabletFlatExecutor::ITransaction> TxRemove(const TString& className, const TString& identifier);
    [[nodiscard]] std::unique_ptr<NTabletFlatExecutor::ITransaction> TxApplyControlFromProto(
        const NKikimrTxBackgroundProto::TSessionControlContainer& controlProto);
    [[nodiscard]] std::unique_ptr<NTabletFlatExecutor::ITransaction> TxApplyControl(const TSessionControlContainer& control);
    [[nodiscard]] ISessionLogic::TStatus GetStatus(const TString& className, const TString& identifier) const;
    [[nodiscard]] bool IsSessionComplete(const TString& className, const TString& identifier) const;
    // Whether Start() runs an actor for the session.
    [[nodiscard]] bool IsSessionReadyForStart(const TString& className, const TString& identifier) const;

    bool HasTask(const TTask& task) const;

    void Start() {
        YDB_LOG_VERIFY(!Finished);
        YDB_LOG_VERIFY(!Started);
        Storage->Start(Adapter);
        Started = true;
    }

    void Stop() {
        if (Started) {
            YDB_LOG_VERIFY(Started);
            Storage->Finish();
            Started = false;
        }
        Finished = true;
    }
};

}   // namespace NKikimr::NOlap::NBackground
