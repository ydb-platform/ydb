```cmake
find_package(ydb-cpp-sdk REQUIRED COMPONENTS Driver Table)
target_link_libraries(myapp PRIVATE YDB-CPP-SDK::Driver YDB-CPP-SDK::Table)
```
