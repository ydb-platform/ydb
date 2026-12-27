#include "cli.h"
#include "cli_cmds.h"

namespace NKikimr {
namespace NDriverClient {

TClientCommandBlobStorage::TClientCommandBlobStorage()
    : TClientCommandTree("blobstorage", { "bs" }, "Blob Storage management")
{
    AddCommand(CreateClientCommandDisk());
    AddCommand(CreateClientCommandGenConfig());
    AddCommand(CreateClientCommandBsConfig());
}

}
}
