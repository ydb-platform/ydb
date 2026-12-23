#include <ydb/apps/ydb/experimental/ydb/commands/ydb_root.h>

int main(int argc, char **argv) {
    try {
        return NYdb::NConsoleClient::NewInternalClient(argc, argv);
    }
    catch (const NYdb::NConsoleClient::TMisuseException& e) {
        Cerr << e.what() << Endl;
        Cerr << "Try \"--help\" option for more info." << Endl;
        return EXIT_FAILURE;
    }
    catch (const NYdb::NStatusHelpers::TYdbErrorException& e) {
        Cerr << e;
        return EXIT_FAILURE;
    }
    catch (const yexception& e) {
        Cerr << e.what() << Endl;
        return EXIT_FAILURE;
    }
}
