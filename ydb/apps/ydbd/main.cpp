#include "export/export.h"
#include <ydb/core/driver_lib/columnshard/init/initializers.h>
#include <ydb/core/driver_lib/federated_query/grpc/grpc_factory.h>
#include <ydb/core/driver_lib/federated_query/init/initializers.h>
#include <ydb/core/driver_lib/http_proxy/init/initializers.h>
#include <ydb/core/driver_lib/kqp/init/initializers.h>
#include <ydb/core/driver_lib/load_test/init/initializers.h>
#include <ydb/core/driver_lib/long_tx_service/init/initializers.h>
#include <ydb/core/driver_lib/persqueue/init/initializers.h>
#include <ydb/core/driver_lib/run/main.h>
#include <ydb/core/driver_lib/udf_store/init/initializers.h>
#include <ydb/core/driver_lib/workload_manager/init/initializers.h>
#include <ydb/core/http_proxy/auth_factory.h>
#include <ydb/core/security/ticket_parser.h>
#include <ydb/core/security/token_manager/token_manager.h>
#include <ydb/core/sys_view/factory.h>
#include <ydb/core/transfer/transfer_writer.h>
#include <ydb/core/tx/schemeshard/schemeshard_operation_factory.h>
#include <ydb/core/tx/schemeshard/sql_backup/impl/factory.h>
#include <ydb/core/ymq/actor/auth_multi_factory.h>
#include <ydb/core/ymq/base/events_writer.h>
#include <ydb/library/folder_service/folder_service.h>
#include <ydb/library/pdisk_io/aio.h>
#include <yql/essentials/parser/pg_wrapper/interface/comp_factory.h>
#include <ydb/library/yaml_config/yaml_config.h>

int main(int argc, char **argv) {
    SetupTerminateHandler();

    auto factories = std::make_shared<NKikimr::TModuleFactories>();
    factories->DataShardExportFactory = std::make_shared<TDataShardExportFactory>();
    factories->CreateTicketParser = NKikimr::CreateTicketParser;
    factories->CreateTokenManager = NKikimr::CreateTokenManager;
    factories->FolderServiceFactory = NKikimr::NFolderService::CreateFolderServiceActor;
    factories->IoContextFactory = std::make_shared<NKikimr::NPDisk::TIoContextFactoryOSS>();
    factories->DataStreamsAuthFactory = std::make_shared<NKikimr::NHttpProxy::TIamAuthFactory>();
    factories->AdditionalComputationNodeFactories = { NYql::GetPgFactory() };
    factories->SqsAuthFactory = std::make_shared<NKikimr::NSQS::TMultiAuthFactory>();
    factories->SqsEventsWriterFactory = std::make_shared<TSqsEventsWriterFactory>();
    factories->SchemeOperationFactory.reset(NKikimr::NSchemeShard::DefaultOperationFactory());
    factories->SqlBackupProvider.reset(NKikimr::NSchemeShard::NSqlBackup::CreateProvider());
    factories->SystemViewScanFactory.reset(NKikimr::NSysView::CreateSystemViewScanFactory());
    factories->FederatedQueryGrpcServicesFactory.reset(NKikimr::CreateFederatedQueryGrpcServicesFactory());
    factories->ConfigSwissKnife = NKikimr::NYamlConfig::CreateDefaultConfigSwissKnife();
    factories->CreateTransferWriterFactory = [] {
        return std::make_shared<NKikimr::NReplication::NTransfer::TTransferWriterFactory>();
    };

    NKikimr::RegisterUdfGrpcService(factories->GrpcServiceFactory);

    factories->AppDataInitializerFactories = {
        NKikimr::CreateKqpAppDataInitializer,
        NKikimr::CreatePersQueueAppDataInitializer,
    };
    factories->ServiceInitializerFactories = {
        NKikimr::CreateWorkloadManagerServiceInitializer,
        NKikimr::CreateFederatedQueryServiceInitializerFactory({
            .PqCmConnections = factories->PqCmConnections,
            .FolderServiceFactory = factories->FolderServiceFactory,
            .AdditionalComputationNodeFactories = factories->AdditionalComputationNodeFactories,
        }),
        NKikimr::CreateKqpServiceInitializer,
        NKikimr::CreateHttpProxyServiceInitializer,
        NKikimr::CreateLoadTestServiceInitializer,
        NKikimr::CreateLongTxServiceInitializer,
        NKikimr::CreateColumnShardServiceInitializer,
        NKikimr::CreateUdfStoreServiceInitializer,
        NKikimr::CreatePersQueueServiceInitializer,
    };

    return ParameterizedMain(argc, argv, std::move(factories));
}
