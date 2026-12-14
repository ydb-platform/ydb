#include <ydb/apps/ydb/commands/ydb_root.h>

int main(int argc, char **argv) {
    try {
        return NYdb::NConsoleClient::NewYdbClient(argc, argv);
    } catch (const NYdb::NStatusHelpers::TYdbErrorException& e) {
        Cerr << e;
        return EXIT_FAILURE;
    } catch (const std::exception& e) {
        Cerr << e.what() << Endl;
        return EXIT_FAILURE;
    }
}
