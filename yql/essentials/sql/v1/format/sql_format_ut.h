// NOLINTBEGIN(misc-definitions-in-headers)
#pragma once

Y_UNIT_TEST(KeywordSpellings) {
    const auto keywords = NSQLFormat::GetKeywords();
    UNIT_ASSERT(keywords.contains("SELECT"));
    UNIT_ASSERT(keywords.contains("SKIP"));
    UNIT_ASSERT(!keywords.contains("TSKIP"));
    UNIT_ASSERT(!keywords.contains("ID_PLAIN"));
}

Y_UNIT_TEST(Syntax) {
    TCases cases = {
        {"--!syntax_v0\nselect 1", "--!syntax_v0\nselect 1"},
        {"--!syntax_v1\nselect 1", "--!syntax_v1\nSELECT\n\t1\n;\n"},
    };

    TSetup setup;
    setup.Run(cases);
}

Y_UNIT_TEST(Pragma) {
    TCases cases = {
        {"pragma user = user;", "PRAGMA user = user;\n"},
        {"pragma user = default;", "PRAGMA user = default;\n"},
        {"pragma user.user = user;", "PRAGMA user.user = user;\n"},
        {"pragma user.user(user);", "PRAGMA user.user(user);\n"},
        {"pragma user.user(user, user);", "PRAGMA user.user(user, user);\n"},
    };

    TSetup setup;
    setup.Run(cases);
}

Y_UNIT_TEST(DotAfterDigits) {
    TCases cases = {
        {"select a.1 .b from plato.foo;", "SELECT\n\ta.1 .b\nFROM\n\tplato.foo\n;\n"},
    };

    TSetup setup;
    setup.Run(cases);
}

Y_UNIT_TEST(AlterDatabase) {
    TCases cases{
        {"use plato;alter database `/Root/test` owner to user1;", "USE plato;\n\nALTER DATABASE `/Root/test` OWNER TO user1;\n"},
        {"use plato;alter database `/Root/test` set (key1 = 1);", "USE plato;\n\nALTER DATABASE `/Root/test` SET (key1 = 1);\n"},
        {"use plato;alter database `/Root/test` set (\n\tkey1 = 1,\n\tkey2 = \"2\"\n);", "USE plato;\n\nALTER DATABASE `/Root/test` SET (key1 = 1, key2 = '2');\n"}};

    TSetup setup;
    setup.Run(cases);
}

Y_UNIT_TEST(TruncateTable) {
    TCases cases{
        {"use plato;truncate table `/Root/test/table`;",
         "USE plato;\n\nTRUNCATE TABLE `/Root/test/table`;\n"},

        {"use plato;truncate table `/Root/test/table` with();",
         "USE plato;\n\nTRUNCATE TABLE `/Root/test/table` WITH ();\n"},

        {"use plato;truncate table `/Root/test/table` with(unsafe = true);",
         "USE plato;\n\nTRUNCATE TABLE `/Root/test/table` WITH (unsafe = TRUE);\n"},

        {"use plato;truncate table `/Root/test/table` with(unsafe = true,other = false);",
         "USE plato;\n\nTRUNCATE TABLE `/Root/test/table` WITH (unsafe = TRUE, other = FALSE);\n"},
    };

    TSetup setup;
    setup.Run(cases);
}

Y_UNIT_TEST(Materialize) {
    TCases cases{
        {"use plato;materialize Input into $result;",
         "USE plato;\n\nMATERIALIZE Input INTO $result;\n"},

        {"materialize plato.Input into $result on plato;",
         "MATERIALIZE plato.Input INTO $result ON plato;\n"},

        {"use plato;materialize Input into $result;select * from $result;",
         "USE plato;\n\nMATERIALIZE Input INTO $result;\n\nSELECT\n\t*\nFROM\n\t$result\n;\n"},

        {"materialize (select * from plato.Input) into $result on plato;",
         "MATERIALIZE (\n\tSELECT\n\t\t*\n\tFROM\n\t\tplato.Input\n) INTO $result ON plato;\n"},
    };

    TSetup setup;
    setup.Run(cases);
}

Y_UNIT_TEST(GrantPermissions) {
    TCases cases{
        {"use plato;grant connect, modify tables, list on `/Root` to user;", "USE plato;\n\nGRANT CONNECT, MODIFY TABLES, LIST ON `/Root` TO user;\n"},
        {"use plato;grant select , select tables, select attributes on `/Root` to user;", "USE plato;\n\nGRANT SELECT, SELECT TABLES, SELECT ATTRIBUTES ON `/Root` TO user;\n"},
        {"use plato;grant insert, modify attributes on `/Root` to user;", "USE plato;\n\nGRANT INSERT, MODIFY ATTRIBUTES ON `/Root` TO user;\n"},
        {"use plato;grant use legacy, use on `/Root` to user1, user2;", "USE plato;\n\nGRANT USE LEGACY, USE ON `/Root` TO user1, user2;\n"},
        {"use plato;grant manage, full legacy, full, create on `/Root` to user;", "USE plato;\n\nGRANT MANAGE, FULL LEGACY, FULL, CREATE ON `/Root` TO user;\n"},
        {"use plato;grant drop, grant, select row, update row on `/Root` to user;", "USE plato;\n\nGRANT DROP, GRANT, SELECT ROW, UPDATE ROW ON `/Root` TO user;\n"},
        {"use plato;grant erase row, create directory on `/Root` to user;", "USE plato;\n\nGRANT ERASE ROW, CREATE DIRECTORY ON `/Root` TO user;\n"},
        {"use plato;grant create table, create queue, remove schema on `/Root` to user;", "USE plato;\n\nGRANT CREATE TABLE, CREATE QUEUE, REMOVE SCHEMA ON `/Root` TO user;\n"},
        {"use plato;grant describe schema, alter schema on `/Root` to user;", "USE plato;\n\nGRANT DESCRIBE SCHEMA, ALTER SCHEMA ON `/Root` TO user;\n"},
        {"use plato;grant select, on `/Root` to user, with grant option;", "USE plato;\n\nGRANT SELECT, ON `/Root` TO user, WITH GRANT OPTION;\n"},
        {"use plato;grant all privileges on `/Root` to user;", "USE plato;\n\nGRANT ALL PRIVILEGES ON `/Root` TO user;\n"},
        {"use plato;grant list on `/Root/db1`, `/Root/db2` to user;", "USE plato;\n\nGRANT LIST ON `/Root/db1`, `/Root/db2` TO user;\n"}};

    TSetup setup;
    setup.Run(cases);
}

Y_UNIT_TEST(RevokePermissions) {
    TCases cases{
        {"use plato;revoke connect, modify tables, list on `/Root` from user;", "USE plato;\n\nREVOKE CONNECT, MODIFY TABLES, LIST ON `/Root` FROM user;\n"},
        {"use plato;revoke select , select tables, select attributes on `/Root` from user;", "USE plato;\n\nREVOKE SELECT, SELECT TABLES, SELECT ATTRIBUTES ON `/Root` FROM user;\n"},
        {"use plato;revoke insert, modify attributes on `/Root` from user;", "USE plato;\n\nREVOKE INSERT, MODIFY ATTRIBUTES ON `/Root` FROM user;\n"},
        {"use plato;revoke use legacy, use on `/Root` from user1, user2;", "USE plato;\n\nREVOKE USE LEGACY, USE ON `/Root` FROM user1, user2;\n"},
        {"use plato;revoke manage, full legacy, full, create on `/Root` from user;", "USE plato;\n\nREVOKE MANAGE, FULL LEGACY, FULL, CREATE ON `/Root` FROM user;\n"},
        {"use plato;revoke drop, grant, select row, update row on `/Root` from user;", "USE plato;\n\nREVOKE DROP, GRANT, SELECT ROW, UPDATE ROW ON `/Root` FROM user;\n"},
        {"use plato;revoke erase row, create directory on `/Root` from user;", "USE plato;\n\nREVOKE ERASE ROW, CREATE DIRECTORY ON `/Root` FROM user;\n"},
        {"use plato;revoke create table, create queue, remove schema on `/Root` from user;", "USE plato;\n\nREVOKE CREATE TABLE, CREATE QUEUE, REMOVE SCHEMA ON `/Root` FROM user;\n"},
        {"use plato;revoke describe schema, alter schema on `/Root` from user;", "USE plato;\n\nREVOKE DESCRIBE SCHEMA, ALTER SCHEMA ON `/Root` FROM user;\n"},
        {"use plato;revoke grant option for insert, on `/Root` from user;", "USE plato;\n\nREVOKE GRANT OPTION FOR INSERT, ON `/Root` FROM user;\n"},
        {"use plato;revoke all privileges on `/Root` from user;", "USE plato;\n\nREVOKE ALL PRIVILEGES ON `/Root` FROM user;\n"},
        {"use plato;revoke list on `/Root/db1`, `/Root/db2` from user;", "USE plato;\n\nREVOKE LIST ON `/Root/db1`, `/Root/db2` FROM user;\n"}};

    TSetup setup;
    setup.Run(cases);
}

Y_UNIT_TEST(DropRole) {
    TCases cases = {
        {"use plato;drop user user,user,user;", "USE plato;\n\nDROP USER user, user, user;\n"},
        {"use plato;drop group if exists user;", "USE plato;\n\nDROP GROUP IF EXISTS user;\n"},
        {"use plato;drop group user,;", "USE plato;\n\nDROP GROUP user,;\n"},
    };

    TSetup setup;
    setup.Run(cases);
}

Y_UNIT_TEST(CreateUser) {
    TCases cases = {
        {"use plato;create user user;", "USE plato;\n\nCREATE USER user;\n"},
        {"use plato;create user user encrypted password 'foo';", "USE plato;\n\nCREATE USER user ENCRYPTED PASSWORD 'foo';\n"},
        {"use plato;CREATE USER user1;", "USE plato;\n\nCREATE USER user1;\n"},
        {"use plato;create user user1 encrypted password '123' login;", "USE plato;\n\nCREATE USER user1 ENCRYPTED PASSWORD '123' LOGIN;\n"},
        {"use plato;cREATE USER user1 PASSWORD '123' NOLOGIN;", "USE plato;\n\nCREATE USER user1 PASSWORD '123' NOLOGIN;\n"},
        {"use plato;CREATE USER user1 LOGIN;", "USE plato;\n\nCREATE USER user1 LOGIN;\n"},
        {"use plato;CREATE USER user1 NOLOGIN;", "USE plato;\n\nCREATE USER user1 NOLOGIN;\n"},
        {R"(use plato;CReATE UseR user1 HasH '{"hash": "p4ffeMugohqyBwyckYCK1TjJfz3LIHbKiGL+t+oEhzw=","salt": "U+tzBtgo06EBQCjlARA6Jg==","type": "argon2id"}')",
         "USE plato;\n\nCREATE USER user1 HASH '{\"hash\": \"p4ffeMugohqyBwyckYCK1TjJfz3LIHbKiGL+t+oEhzw=\",\"salt\": \"U+tzBtgo06EBQCjlARA6Jg==\",\"type\": \"argon2id\"}';\n"},
    };

    TSetup setup;
    setup.Run(cases);
}

Y_UNIT_TEST(CreateGroup) {
    TCases cases = {
        {"use plato;create group user;", "USE plato;\n\nCREATE GROUP user;\n"},
        {"use plato;create group user with user user;", "USE plato;\n\nCREATE GROUP user WITH USER user;\n"},
        {"use plato;create group user with user user, user,;", "USE plato;\n\nCREATE GROUP user WITH USER user, user,;\n"},
    };

    TSetup setup;
    setup.Run(cases);
}

Y_UNIT_TEST(AlterUser) {
    TCases cases = {
        {"use plato;alter user user rename to user;", "USE plato;\n\nALTER USER user RENAME TO user;\n"},
        {"use plato;alter user user encrypted password 'foo';", "USE plato;\n\nALTER USER user ENCRYPTED PASSWORD 'foo';\n"},
        {"use plato;alter user user with encrypted password 'foo';", "USE plato;\n\nALTER USER user WITH ENCRYPTED PASSWORD 'foo';\n"},
        {"use plato;ALTER USER user1 NOLOGIN;", "USE plato;\n\nALTER USER user1 NOLOGIN;\n"},
        {R"(use plato;alter UseR user1 HasH '{"hash": "p4ffeMugohqyBwyckYCK1TjJfz3LIHbKiGL+t+oEhzw=","salt": "U+tzBtgo06EBQCjlARA6Jg==","type": "argon2id"}')",
         "USE plato;\n\nALTER USER user1 HASH '{\"hash\": \"p4ffeMugohqyBwyckYCK1TjJfz3LIHbKiGL+t+oEhzw=\",\"salt\": \"U+tzBtgo06EBQCjlARA6Jg==\",\"type\": \"argon2id\"}';\n"},
    };

    TSetup setup;
    setup.Run(cases);
}

Y_UNIT_TEST(AlterGroup) {
    TCases cases = {
        {"use plato;alter group user add user user;", "USE plato;\n\nALTER GROUP user ADD USER user;\n"},
        {"use plato;alter group user drop user user;", "USE plato;\n\nALTER GROUP user DROP USER user;\n"},
        {"use plato;alter group user add user user, user,;", "USE plato;\n\nALTER GROUP user ADD USER user, user,;\n"},
        {"use plato;alter group user rename to user;", "USE plato;\n\nALTER GROUP user RENAME TO user;\n"},
    };

    TSetup setup;
    setup.Run(cases);
}

Y_UNIT_TEST(AlterSequence) {
    TCases cases = {
        {"use plato;alter sequence sequence start with 10 increment 2 restart with 5;", "USE plato;\n\nALTER SEQUENCE sequence START WITH 10 INCREMENT 2 RESTART WITH 5;\n"},
        {"use plato;alter sequence if exists sequence increment 1000 start 100 restart;", "USE plato;\n\nALTER SEQUENCE IF EXISTS sequence INCREMENT 1000 START 100 RESTART;\n"},
    };

    TSetup setup;
    setup.Run(cases);
}

Y_UNIT_TEST(ShowCreateTable) {
    TCases cases = {
        {"use plato;show create table user;", "USE plato;\n\nSHOW CREATE TABLE user;\n"},
    };

    TSetup setup;
    setup.Run(cases);
}

Y_UNIT_TEST(SecretOperations) {
    TCases cases = {
        {// create with one setting
         "use plato; create secret `secret-name` with (value=\"secret_value\");\n",
         "USE plato;\n\nCREATE SECRET `secret-name` WITH (value = 'secret_value');\n"},
        {// create with more than one setting
         "use plato; create secret `secret-name` with (value=\"secret_value\",inherit_permissions=fALSe);\n",
         "USE plato;\n\nCREATE SECRET `secret-name` WITH (value = 'secret_value', inherit_permissions = FALSE);\n"},
        {// create if not exists
         "use plato; create secret if not exists `secret-name` with (value=\"secret_value\");\n",
         "USE plato;\n\nCREATE SECRET IF NOT EXISTS `secret-name` WITH (value = 'secret_value');\n"},
        {// create or replace
         "use plato; create or replace secret `secret-name` with (value=\"secret_value\");\n",
         "USE plato;\n\nCREATE OR REPLACE SECRET `secret-name` WITH (value = 'secret_value');\n"},
        {// alter
         "use plato; alter secret `secret-name` with (value=\"secret_value\");\n",
         "USE plato;\n\nALTER SECRET `secret-name` WITH (value = 'secret_value');\n"},
        {// alter if exists
         "use plato; alter secret if exists `secret-name` with (value=\"secret_value\");\n",
         "USE plato;\n\nALTER SECRET IF EXISTS `secret-name` WITH (value = 'secret_value');\n"},
        {// drop
         "use plato; drop secret `secret-name`;\n",
         "USE plato;\n\nDROP SECRET `secret-name`;\n"},
        {// drop if exists
         "use plato; drop secret if exists `secret-name`;\n",
         "USE plato;\n\nDROP SECRET IF EXISTS `secret-name`;\n"},
    };

    TSetup setup;
    setup.Run(cases);
}

Y_UNIT_TEST(ShowCreateView) {
    TCases cases = {
        {"use plato;show create view user;", "USE plato;\n\nSHOW CREATE VIEW user;\n"},
    };

    TSetup setup;
    setup.Run(cases);
}

Y_UNIT_TEST(ShowCreateExternalDataSource) {
    TCases cases = {
        {"use plato;show create external data source source;", "USE plato;\n\nSHOW CREATE EXTERNAL DATA SOURCE source;\n"},
    };

    TSetup setup;
    setup.Run(cases);
}

Y_UNIT_TEST(ShowCreateExternalTable) {
    TCases cases = {
        {"use plato;show create external table mytable;", "USE plato;\n\nSHOW CREATE EXTERNAL TABLE mytable;\n"},
    };

    TSetup setup;
    setup.Run(cases);
}

Y_UNIT_TEST(ShowCreateStreamingQuery) {
    TCases cases = {
        {"show create streaming query my_query;", "SHOW CREATE STREAMING QUERY my_query;\n"},
        {"use ydb;show create streaming query `/Root/MyFolder/MyQuery`;",
         "USE ydb;\n\nSHOW CREATE STREAMING QUERY `/Root/MyFolder/MyQuery`;\n"},
    };

    TSetup setup;
    setup.Run(cases);
}

Y_UNIT_TEST(Use) {
    TCases cases = {
        {"use user;", "USE user;\n"},
        {"use user:user;", "USE user: user;\n"},
        {"use user:*;", "USE user: *;\n"},
    };

    TSetup setup;
    setup.Run(cases);
}

Y_UNIT_TEST(Commit) {
    TCases cases = {
        {"commit;", "COMMIT;\n"},
    };

    TSetup setup;
    setup.Run(cases);
}

Y_UNIT_TEST(Rollback) {
    TCases cases = {
        {"rollback;", "ROLLBACK;\n"},
    };

    TSetup setup;
    setup.Run(cases);
}

Y_UNIT_TEST(Export) {
    TCases cases = {
        {"export $foo;", "EXPORT\n\t$foo\n;\n"},
        {"export $foo, $bar;", "EXPORT\n\t$foo,\n\t$bar\n;\n"},
    };

    TSetup setup;
    setup.Run(cases);
}

Y_UNIT_TEST(Import) {
    TCases cases = {
        {"import user symbols $foo;", "IMPORT user SYMBOLS $foo;\n"},
        {"import user symbols $foo,$bar;", "IMPORT user SYMBOLS $foo, $bar;\n"},
    };

    TSetup setup;
    setup.Run(cases);
}

Y_UNIT_TEST(Values) {
    TCases cases = {
        {"values (1);", "VALUES\n\t(1)\n;\n"},
        {"values (1,2),(3,4);", "VALUES\n\t(1, 2),\n\t(3, 4)\n;\n"},
        {"values (1,2),(3,4),;", "VALUES\n\t(1, 2),\n\t(3, 4),\n;\n"},
        {"values ('a\nb');", "VALUES\n\t('a\nb')\n;\n"},
    };

    TSetup setup;
    setup.Run(cases);
}

Y_UNIT_TEST(Declare) {
    TCases cases = {
        {"declare $foo as int32;", "DECLARE $foo AS int32;\n"},
        {"declare $foo as bool ?", "DECLARE $foo AS bool?;\n"},
        {"declare $foo as bool ? ?", "DECLARE $foo AS bool??;\n"},
    };

    TSetup setup;
    setup.Run(cases);
}

Y_UNIT_TEST(NamedNode) {
    TCases cases = {
        {"$x=1",
         "$x = 1;\n"},
        {"$x,$y=(2,3)",
         "$x, $y = (2, 3);\n"},
        {"$a = select 1 union all select 2",
         "$a = (\n\tSELECT\n\t\t1\n\tUNION ALL\n\tSELECT\n\t\t2\n);\n"},
        {"$a = select 1 from $as;",
         "$a = (\n\tSELECT\n\t\t1\n\tFROM\n\t\t$as\n);\n"},
        {"$a = select * from $t -- comment",
         "$a = (\n\tSELECT\n\t\t*\n\tFROM\n\t\t$t -- comment\n);\n"},
        {"-- comment\r\r\r$a=1;",
         "-- comment\r\n$a = 1;\n"},
        {"$a=1;-- comment\n$b=2;/* comment */ /* comment */\n$c = 3;/* comment */ -- comment",
         "$a = 1; -- comment\n$b = 2; /* comment */ /* comment */\n$c = 3; /* comment */ -- comment\n"},
        {"$a=1;\n\n\n$b=2;", "$a = 1;\n\n$b = 2;\n"},
        {"$a=1;\r\n\r\n\r\n$b=2;", "$a = 1;\n\n$b = 2;\n"},
        {"$a=1;\n\n$b=2;", "$a = 1;\n\n$b = 2;\n"},
        {"$a=1;\n\n\n-- comment\n$b=2;", "$a = 1;\n\n-- comment\n$b = 2;\n"},
        {"-- a\n$a = 1;", "-- a\n$a = 1;\n"},
        {"$a = 1; -- a", "$a = 1; -- a\n"},
        {"$a = 1;\n-- a", "$a = 1;\n-- a\n"},
        {"/* a */\n$a = 1;", "/* a */\n$a = 1;\n"},
        {"/* \n  a \n*/\n$a = 1;", "/* \n  a \n*/\n$a = 1;\n"},
        {"$a /* a */ = 1;", "$a /* a */ = 1;\n"},
        {"/* a */ $a = 1;", "/* a */ $a = 1;\n"},
        {"$a = 1; /*\na */", "$a = 1; /*\na */\n"},
        {"$a = 1; \n/* a */", "$a = 1;\n/* a */\n"},
    };

    TSetup setup;
    setup.Run(cases);
}

Y_UNIT_TEST(DropTable) {
    TCases cases = {
        {"drop table user", "DROP TABLE user;\n"},
        {"drop table if exists user", "DROP TABLE IF EXISTS user;\n"},
    };

    TSetup setup;
    setup.Run(cases);
}

Y_UNIT_TEST(TtlTieringObjectKeyPrefix) {
    TSetup setup;
    setup.Run({{"alter table t set ttl interval('P1D') to external data source `eds`.`archive/data` on ts",
                "ALTER TABLE t\n\tSET ttl interval('P1D') TO EXTERNAL DATA SOURCE `eds`.`archive/data` ON ts\n;\n"}});
}

Y_UNIT_TEST(SymlinkOperations) {
    TCases cases = {
        {"create symlink plato.link to target", "CREATE SYMLINK plato.link TO target;\n"},
        {"create symlink if not exists link to target", "CREATE SYMLINK IF NOT EXISTS link TO target;\n"},
        {"drop symlink link", "DROP SYMLINK link;\n"},
        {"drop symlink if exists plato.link", "DROP SYMLINK IF EXISTS plato.link;\n"},
    };

    TSetup setup;
    setup.Run(cases);
}

Y_UNIT_TEST(CreateTable) {
    TCases cases = {
        {"create table user(user int32)", "CREATE TABLE user (\n\tuser int32\n);\n"},
        {"create table user(user int32,user bool ?)", "CREATE TABLE user (\n\tuser int32,\n\tuser bool?\n);\n"},
        {"create table user(user int32) with (user=user)", "CREATE TABLE user (\n\tuser int32\n)\nWITH (user = user);\n"},
        {"create table user(primary key (user))", "CREATE TABLE user (\n\tPRIMARY KEY (user)\n);\n"},
        {"create table user(primary key (user,user))", "CREATE TABLE user (\n\tPRIMARY KEY (user, user)\n);\n"},
        {"create table user(partition by (user))", "CREATE TABLE user (\n\tPARTITION BY (user)\n);\n"},
        {"create table user(partition by (user,user))", "CREATE TABLE user (\n\tPARTITION BY (user, user)\n);\n"},
        {"create table user(order by (user asc))", "CREATE TABLE user (\n\tORDER BY (user ASC)\n);\n"},
        {"create table user(order by (user desc,user))", "CREATE TABLE user (\n\tORDER BY (user DESC, user)\n);\n"},
        {"create table user(user int32) with (ttl=interval('P1D') on user as seconds)",
         "CREATE TABLE user (\n\tuser int32\n)\nWITH (ttl = interval('P1D') ON user AS SECONDS);\n"},
        {"create table user(user int32) with (ttl=interval('P1D') on user as MilliSeconds)",
         "CREATE TABLE user (\n\tuser int32\n)\nWITH (ttl = interval('P1D') ON user AS MILLISECONDS);\n"},
        {"create table user(user int32) with (ttl=interval('P1D') on user as microSeconds)",
         "CREATE TABLE user (\n\tuser int32\n)\nWITH (ttl = interval('P1D') ON user AS MICROSECONDS);\n"},
        {"create table user(user int32) with (ttl=interval('P1D') on user as nAnOsEcOnDs)",
         "CREATE TABLE user (\n\tuser int32\n)\nWITH (ttl = interval('P1D') ON user AS NANOSECONDS);\n"},
        {"create table user(user int32) with (ttl=interval('P1D') delete on user as nAnOsEcOnDs)",
         "CREATE TABLE user (\n\tuser int32\n)\nWITH (ttl = interval('P1D') DELETE ON user AS NANOSECONDS);\n"},
        {"create table user(user int32) with (ttl=interval('P1D')to external data source tier1 ,interval('P10D')delete on user as seconds)",
         "CREATE TABLE user (\n"
         "\tuser int32\n"
         ")\n"
         "WITH (ttl =\n"
         "\tinterval('P1D') TO EXTERNAL DATA SOURCE tier1,\n"
         "\tinterval('P10D') DELETE\n"
         "ON user AS SECONDS);\n"},
        {"create table user(index user global unique sync on (user,user) with (user=user,user=user))",
         "CREATE TABLE user (\n\tINDEX user GLOBAL UNIQUE SYNC ON (user, user) WITH (user = user, user = user)\n);\n"},
        {"create table user(index user global async on (user) with (user=user,))",
         "CREATE TABLE user (\n\tINDEX user GLOBAL ASYNC ON (user) WITH (user = user,)\n);\n"},
        {"create table user(index user local on (user) cover (user))",
         "CREATE TABLE user (\n\tINDEX user LOCAL ON (user) COVER (user)\n);\n"},
        {"create table user(index user local on (user) cover (user,user))",
         "CREATE TABLE user (\n\tINDEX user LOCAL ON (user) COVER (user, user)\n);\n"},
        {"create table user(index idx global using subtype on (col) cover (col) with (setting = foo, another_setting = bar));",
         "CREATE TABLE user (\n\tINDEX idx GLOBAL USING subtype ON (col) COVER (col) WITH (setting = foo, another_setting = bar)\n);\n"},
        {"create table user(family user (user='foo'))",
         "CREATE TABLE user (\n\tFAMILY user (user = 'foo')\n);\n"},
        {"create table user(family user (user='foo',user='bar'))",
         "CREATE TABLE user (\n\tFAMILY user (user = 'foo', user = 'bar')\n);\n"},
        {"create table user(changefeed user with (user='foo'))",
         "CREATE TABLE user (\n\tCHANGEFEED user WITH (user = 'foo')\n);\n"},
        {"create table user(changefeed user with (user='foo',user='bar'))",
         "CREATE TABLE user (\n\tCHANGEFEED user WITH (user = 'foo', user = 'bar')\n);\n"},
        {"create table user(statistics user on (user) with (count_min_sketch))",
         "CREATE TABLE user (\n\tSTATISTICS user ON (user) WITH (count_min_sketch)\n);\n"},
        {"create table user(statistics user on (user,user) with (count_min_sketch,histogram))",
         "CREATE TABLE user (\n\tSTATISTICS user ON (user, user) WITH (count_min_sketch, histogram)\n);\n"},
        {"create table user(user) AS SELECT 1", "CREATE TABLE user (\n\tuser\n)\nAS\nSELECT\n\t1\n;\n"},
        {"create table user(user) AS VALUES (1), (2)", "CREATE TABLE user (\n\tuser\n)\nAS\nVALUES\n\t(1),\n\t(2)\n;\n"},
        {"create table user(foo int32, bar bool ?) inherits (s3:$cluster.xxx) partition by hash(a,b,hash) with (inherits=interval('PT1D') ON logical_time) tablestore tablestore",
         "CREATE TABLE user (\n"
         "\tfoo int32,\n"
         "\tbar bool?\n"
         ")\n"
         "INHERITS (s3: $cluster.xxx)\n"
         "PARTITION BY HASH (a, b, hash)\n"
         "WITH (inherits = interval('PT1D') ON logical_time)\n"
         "TABLESTORE tablestore;\n"},
        {"create table user(foo int32, bar bool ?) partition by hash(a,b,hash) with (tiering='some')",
         "CREATE TABLE user (\n"
         "\tfoo int32,\n"
         "\tbar bool?\n"
         ")\n"
         "PARTITION BY HASH (a, b, hash)\n"
         "WITH (tiering = 'some');\n"},
        {"create table if not  exists user(user int32)", "CREATE TABLE IF NOT EXISTS user (\n\tuser int32\n);\n"},
        {"create temp   table    user(user int32)", "CREATE TEMP TABLE user (\n\tuser int32\n);\n"},
        {"create   temporary   table    user(user int32)", "CREATE TEMPORARY TABLE user (\n\tuser int32\n);\n"},
        {"create table user(user int32 (default 0, not null))", "CREATE TABLE user (\n\tuser int32 (DEFAULT 0, NOT NULL)\n);\n"},
        {"create table user(user int32 (default 0, not null, family f))", "CREATE TABLE user (\n\tuser int32 (DEFAULT 0, NOT NULL, FAMILY f)\n);\n"},
        {"create table user(user int32 (default 0, family f, not null))", "CREATE TABLE user (\n\tuser int32 (DEFAULT 0, FAMILY f, NOT NULL)\n);\n"},
        {"create  table\tuser(key int32, val int64 compression(algorithm=lz4))", "CREATE TABLE user (\n\tkey int32,\n\tval int64 COMPRESSION (algorithm = lz4)\n);\n"},
        {"create  table\tuser(key int32, val String encoding(dict))", "CREATE TABLE user (\n\tkey int32,\n\tval String ENCODING (dict)\n);\n"},
        {"create  table\tuser(key int32, val String encoding(off))", "CREATE TABLE user (\n\tkey int32,\n\tval String ENCODING (off)\n);\n"},
        {"create  table\tuser(key int32, val String encoding())", "CREATE TABLE user (\n\tkey int32,\n\tval String ENCODING ()\n);\n"},
        {"create table user(key int32, val String encoding(dict(max_size=100)))", "CREATE TABLE user (\n\tkey int32,\n\tval String ENCODING (dict (max_size = 100))\n);\n"},
        {"create table user(key int32, val int64 generated always as (key+1) stored)",
         "CREATE TABLE user (\n\tkey int32,\n\tval int64 GENERATED ALWAYS AS (key + 1) STORED\n);\n"},
        {"create table user(key int32, val int64 generated always as (key+1) virtual)",
         "CREATE TABLE user (\n\tkey int32,\n\tval int64 GENERATED ALWAYS AS (key + 1) VIRTUAL\n);\n"},
        {"create table user(key int32, val int64 generated always as (key+1))",
         "CREATE TABLE user (\n\tkey int32,\n\tval int64 GENERATED ALWAYS AS (key + 1)\n);\n"},
        {"create table user(key int32, val int64 as (key+1) stored)",
         "CREATE TABLE user (\n\tkey int32,\n\tval int64 AS (key + 1) STORED\n);\n"},
        {"create table user(key int32, val int64 as (key+1))",
         "CREATE TABLE user (\n\tkey int32,\n\tval int64 AS (key + 1)\n);\n"},
        {"create table user(key int32, val int64 GeNeRaTeD AlWaYs As (key+1) StOrEd)",
         "CREATE TABLE user (\n\tkey int32,\n\tval int64 GENERATED ALWAYS AS (key + 1) STORED\n);\n"},
        {"create table user(key int32, val int64 (not null, generated always as (key+1) stored))",
         "CREATE TABLE user (\n\tkey int32,\n\tval int64 (NOT NULL, GENERATED ALWAYS AS (key + 1) STORED)\n);\n"},
    };

    TSetup setup;
    setup.Run(cases);
}

Y_UNIT_TEST(KillSession) {
    TCases cases = {
        {"kill session `ydb://session/3?node_id=1&id=test`",
         "KILL SESSION `ydb://session/3?node_id=1&id=test`;\n"},
        {"KiLl SeSsIoN $session_id", "KILL SESSION $session_id;\n"},
    };

    TSetup setup;
    setup.Run(cases);
}

Y_UNIT_TEST(ModuleOperations) {
    TCases cases = {
        {"create module `/Root/app/udfs/geo` from `module_storage`.`geo/v3/geo.tar` with(TYPE='wasm')",
         "CREATE MODULE `/Root/app/udfs/geo` FROM `module_storage`.`geo/v3/geo.tar` WITH (TYPE = 'wasm');\n"},
        {"create module geo from `/Root/app/geo_package` with(type='wasm')",
         "CREATE MODULE geo FROM `/Root/app/geo_package` WITH (type = 'wasm');\n"},
        {"create module mOdUlE from MoDuLe.moDule with(TyPe='wasm',mOdUlE='value')",
         "CREATE MODULE mOdUlE FROM MoDuLe.moDule WITH (\n\tTyPe = 'wasm',\n\tmOdUlE = 'value'\n);\n"},
        {"create module geo from mOdUlE with(TYPE='wasm')",
         "CREATE MODULE geo FROM mOdUlE WITH (TYPE = 'wasm');\n"},
        {"create module geo from List with(TYPE='wasm')",
         "CREATE MODULE geo FROM List WITH (TYPE = 'wasm');\n"},
        {"create module geo from List.file with(TYPE='wasm')",
         "CREATE MODULE geo FROM List.file WITH (TYPE = 'wasm');\n"},
        {"create module geo from storage.List with(TYPE='wasm')",
         "CREATE MODULE geo FROM storage.List WITH (TYPE = 'wasm');\n"},
        {"drop module mOdUlE", "DROP MODULE mOdUlE;\n"},
        {"drop module `/Root/app/udfs/geo`", "DROP MODULE `/Root/app/udfs/geo`;\n"},
    };

    TSetup setup;
    setup.Run(cases);
}

Y_UNIT_TEST(ObjectOperations) {
    TCases cases = {
        {"alter oBject usEr (TYpe abcde) Set (a = b)",
         "ALTER OBJECT usEr (TYPE abcde) SET (a = b);\n"},
        {"creAte oBject usEr (tYpe abcde) With (a = b)",
         "CREATE OBJECT usEr (TYPE abcde) WITH (a = b);\n"},
        {"creAte oBject if not exIstS usEr (tYpe abcde) With (a = b)",
         "CREATE OBJECT IF NOT EXISTS usEr (TYPE abcde) WITH (a = b);\n"},
        {"creAte oBject usEr (tYpe abcde) With a = b",
         "CREATE OBJECT usEr (TYPE abcde) WITH a = b;\n"},
        {"dRop oBject usEr (tYpe abcde) With (aeEE)",
         "DROP OBJECT usEr (TYPE abcde) WITH (aeEE);\n"},
        {"dRop oBject If ExistS usEr (tYpe abcde) With (aeEE)",
         "DROP OBJECT IF EXISTS usEr (TYPE abcde) WITH (aeEE);\n"},
        {"dRop oBject usEr (tYpe abcde) With aeEE",
         "DROP OBJECT usEr (TYPE abcde) WITH aeEE;\n"}};

    TSetup setup;
    setup.Run(cases);
}

Y_UNIT_TEST(TableStoreOperations) {
    TCases cases = {
        {"alter tableStore uSer aDd column usEr int32",
         "ALTER TABLESTORE uSer ADD COLUMN usEr int32;\n"},
        {"alter tableStore uSer drOp column usEr",
         "ALTER TABLESTORE uSer DROP COLUMN usEr;\n"}};

    TSetup setup;
    setup.Run(cases);
}

Y_UNIT_TEST(ExternalDataSourceOperations) {
    TCases cases = {
        {"creAte exTernAl daTa SouRce usEr With (a = \"b\")",
         "CREATE EXTERNAL DATA SOURCE usEr WITH (a = 'b');\n"},
        {"creAte exTernAl daTa SouRce if not exists usEr With (a = \"b\")",
         "CREATE EXTERNAL DATA SOURCE IF NOT EXISTS usEr WITH (a = 'b');\n"},
        {"creAte oR rePlaCe exTernAl daTa SouRce usEr With (a = \"b\")",
         "CREATE OR REPLACE EXTERNAL DATA SOURCE usEr WITH (a = 'b');\n"},
        {R"(create external data source eds with (a="a",b="b",c = true))",
         "CREATE EXTERNAL DATA SOURCE eds WITH (\n\ta = 'a',\n\tb = 'b',\n\tc = TRUE\n);\n"},
        {"alter external data source eds set a true, reset (b, c), set (x=y, z=false)",
         "ALTER EXTERNAL DATA SOURCE eds\n\tSET a TRUE,\n\tRESET (b, c),\n\tSET (x = y, z = FALSE)\n;\n"},
        {"alter external data source eds reset (a), set (x=y)",
         "ALTER EXTERNAL DATA SOURCE eds\n\tRESET (a),\n\tSET (x = y)\n;\n"},
        {"dRop exTerNal Data SouRce usEr",
         "DROP EXTERNAL DATA SOURCE usEr;\n"},
        {"dRop exTerNal Data SouRce if exists usEr",
         "DROP EXTERNAL DATA SOURCE IF EXISTS usEr;\n"},
    };

    TSetup setup;
    setup.Run(cases);
}

Y_UNIT_TEST(AsyncReplication) {
    TCases cases = {
        {"create async replication user for table1 AS table2 with (user='foo')",
         "CREATE ASYNC REPLICATION user FOR table1 AS table2 WITH (user = 'foo');\n"},
        {"alter async replication user set (user='foo')",
         "ALTER ASYNC REPLICATION user SET (user = 'foo');\n"},
        {"drop async replication user",
         "DROP ASYNC REPLICATION user;\n"},
        {"drop async replication user cascade",
         "DROP ASYNC REPLICATION user CASCADE;\n"},
        {"drop async replication user force",
         "DROP ASYNC REPLICATION user FORCE;\n"},
        {"drop async replication user cascade force",
         "DROP ASYNC REPLICATION user CASCADE FORCE;\n"},
    };

    TSetup setup;
    setup.Run(cases);
}

Y_UNIT_TEST(ForceIdentifier) {
    TCases cases = {
        {"drop async replication fOrCe",
         "DROP ASYNC REPLICATION fOrCe;\n"},
        {"drop async replication fOrCe force",
         "DROP ASYNC REPLICATION fOrCe FORCE;\n"},
        {"drop async replication fOrCe cascade force",
         "DROP ASYNC REPLICATION fOrCe CASCADE FORCE;\n"},
        {"create topic fOrCe (consumer fOrCe)",
         "CREATE TOPIC fOrCe (\n\tCONSUMER fOrCe\n);\n"},
    };

    TSetup setup;
    setup.Run(cases);
}

Y_UNIT_TEST(Transfer) {
    TCases cases = {
        {"alter transfer user set (user='foo')",
         "ALTER TRANSFER user SET (user = 'foo');\n"},
        {"drop transfer user",
         "DROP TRANSFER user;\n"},
        {"drop transfer user cascade",
         "DROP TRANSFER user CASCADE;\n"},
        {"create transfer user from topic1 to table1 using ($x) -> { $y = cast($x as String); return $y ; }",
         "CREATE TRANSFER user FROM topic1 TO table1 USING ($x) -> {\n    $y = CAST($x AS String);\n    RETURN $y;\n};\n"},
        {"create transfer user from topic1 to table1 using ($x) -> { $y = cast($x as String); return $y ; } with (user='foo')",
         "CREATE TRANSFER user FROM topic1 TO table1 USING ($x) -> {\n    $y = CAST($x AS String);\n    RETURN $y;\n} WITH (user = 'foo');\n"},
        {"create transfer user from topic1 to table1 using $xxx with (user='foo')",
         "CREATE TRANSFER user FROM topic1 TO table1 USING $xxx WITH (user = 'foo');\n"},
    };

    TSetup setup;
    setup.Run(cases);
}

Y_UNIT_TEST(ExternalTableOperations) {
    TCases cases = {
        {"creAte exTernAl TabLe usEr (a int) With (a = \"b\")",
         "CREATE EXTERNAL TABLE usEr (\n\ta int\n)\nWITH (a = 'b');\n"},
        {"creAte oR rePlaCe exTernAl TabLe usEr (a int) With (a = \"b\")",
         "CREATE OR REPLACE EXTERNAL TABLE usEr (\n\ta int\n)\nWITH (a = 'b');\n"},
        {"creAte exTernAl TabLe iF NOt Exists usEr (a int) With (a = \"b\")",
         "CREATE EXTERNAL TABLE IF NOT EXISTS usEr (\n\ta int\n)\nWITH (a = 'b');\n"},
        {R"(create external table user (a int) with (a="b",c="d"))",
         "CREATE EXTERNAL TABLE user (\n\ta int\n)\nWITH (\n\ta = 'b',\n\tc = 'd'\n);\n"},
        {"alter  external table user add column col1 int32, drop column col2, reset(prop), set (prop2 = 42, x=y), set a true",
         "ALTER EXTERNAL TABLE user\n\tADD COLUMN col1 int32,\n\tDROP COLUMN col2,\n\tRESET (prop),\n\tSET (prop2 = 42, x = y),\n\tSET a TRUE\n;\n"},
        {"dRop exTerNal taBlE usEr",
         "DROP EXTERNAL TABLE usEr;\n"},
        {"dRop exTerNal taBlE iF eXiStS usEr",
         "DROP EXTERNAL TABLE IF EXISTS usEr;\n"},
    };

    TSetup setup;
    setup.Run(cases);
}

Y_UNIT_TEST(TypeSelection) {
    TCases cases = {
        {"Select tYpe.* frOm Table tYpe",
         "SELECT\n\ttYpe.*\nFROM\n\tTable tYpe\n;\n"}};

    TSetup setup;
    setup.Run(cases);
}

Y_UNIT_TEST(NullAsType) {
    TCases cases = {
        {"select cast(x as null)",
         "SELECT\n\tCAST(x AS null)\n;\n"},
        {"select cast(x as NULL)",
         "SELECT\n\tCAST(x AS NULL)\n;\n"},
        {"select cast(x as null?)",
         "SELECT\n\tCAST(x AS null?)\n;\n"},
        {"select list<null>",
         "SELECT\n\tlist<null>\n;\n"},
        {"select Optional<NULL>",
         "SELECT\n\tOptional<NULL>\n;\n"},
        {"select NULL",
         "SELECT\n\tNULL\n;\n"},
        {"select null",
         "SELECT\n\tNULL\n;\n"},
    };

    TSetup setup;
    setup.Run(cases);
}

Y_UNIT_TEST(AlterTable) {
    TCases cases = {
        {"alter table user add user int32",
         "ALTER TABLE user\n\tADD user int32\n;\n"},
        {"alter table user add user int32, add user bool ?",
         "ALTER TABLE user\n\tADD user int32,\n\tADD user bool?\n;\n"},
        {"alter table user add column user int32",
         "ALTER TABLE user\n\tADD COLUMN user int32\n;\n"},
        {"alter table user drop user",
         "ALTER TABLE user\n\tDROP user\n;\n"},
        {"alter table user drop column user",
         "ALTER TABLE user\n\tDROP COLUMN user\n;\n"},
        {"alter table user alter column user set family user",
         "ALTER TABLE user\n\tALTER COLUMN user SET FAMILY user\n;\n"},
        {"alter table t alter column c drop not null",
         "ALTER TABLE t\n\tALTER COLUMN c DROP NOT NULL\n;\n"},
        {"alter table t alter column c set not null",
         "ALTER TABLE t\n\tALTER COLUMN c SET NOT NULL\n;\n"},
        {"alter table user add family user(user='foo')",
         "ALTER TABLE user\n\tADD FAMILY user (user = 'foo')\n;\n"},
        {"alter table user alter family user set user 'foo'",
         "ALTER TABLE user\n\tALTER FAMILY user SET user 'foo'\n;\n"},
        {"alter table user set user user",
         "ALTER TABLE user\n\tSET user user\n;\n"},
        {"alter table user set (user=user)",
         "ALTER TABLE user\n\tSET (user = user)\n;\n"},
        {"alter table user set (user=user,user=user)",
         "ALTER TABLE user\n\tSET (user = user, user = user)\n;\n"},
        {"alter table user reset(user)",
         "ALTER TABLE user\n\tRESET (user)\n;\n"},
        {"alter table user reset(user, user)",
         "ALTER TABLE user\n\tRESET (user, user)\n;\n"},
        {"alter table user add index user local on (user)",
         "ALTER TABLE user\n\tADD INDEX user LOCAL ON (user)\n;\n"},
        {"alter table user alter index idx set setting 'foo'",
         "ALTER TABLE user\n\tALTER INDEX idx SET setting 'foo'\n;\n"},
        {"alter table user alter index idx set (setting = 'foo', another_setting = 'bar')",
         "ALTER TABLE user\n\tALTER INDEX idx SET (setting = 'foo', another_setting = 'bar')\n;\n"},
        {"alter table user alter index idx reset (setting, another_setting)",
         "ALTER TABLE user\n\tALTER INDEX idx RESET (setting, another_setting)\n;\n"},
        {"alter table user add index idx global using subtype on (col) cover (col) with (setting = foo, another_setting = 'bar');",
         "ALTER TABLE user\n\tADD INDEX idx GLOBAL USING subtype ON (col) COVER (col) WITH (setting = foo, another_setting = 'bar')\n;\n"},
        {"alter table user drop index user",
         "ALTER TABLE user\n\tDROP INDEX user\n;\n"},
        {"alter table user add statistics user on (user) with (count_min_sketch)",
         "ALTER TABLE user\n\tADD STATISTICS user ON (user) WITH (count_min_sketch)\n;\n"},
        {"alter table user add statistics s on (a,b) with (count_min_sketch), drop statistics t",
         "ALTER TABLE user\n\tADD STATISTICS s ON (a, b) WITH (count_min_sketch),\n\tDROP STATISTICS t\n;\n"},
        {"alter table user drop statistics user",
         "ALTER TABLE user\n\tDROP STATISTICS user\n;\n"},
        {"alter table user rename to user",
         "ALTER TABLE user\n\tRENAME TO user\n;\n"},
        {"alter table user add changefeed user with (user = 'foo')",
         "ALTER TABLE user\n\tADD CHANGEFEED user WITH (user = 'foo')\n;\n"},
        {"alter table user alter changefeed user disable",
         "ALTER TABLE user\n\tALTER CHANGEFEED user DISABLE\n;\n"},
        {"alter table user alter changefeed user set(user='foo')",
         "ALTER TABLE user\n\tALTER CHANGEFEED user SET (user = 'foo')\n;\n"},
        {"alter table user drop changefeed user",
         "ALTER TABLE user\n\tDROP CHANGEFEED user\n;\n"},
        {"alter table user add changefeed user with (initial_scan = tRUe)",
         "ALTER TABLE user\n\tADD CHANGEFEED user WITH (initial_scan = TRUE)\n;\n"},
        {"alter table user add changefeed user with (initial_scan = FaLsE)",
         "ALTER TABLE user\n\tADD CHANGEFEED user WITH (initial_scan = FALSE)\n;\n"},
        {"alter table user add changefeed user with (user_sids = tRUe)",
         "ALTER TABLE user\n\tADD CHANGEFEED user WITH (user_sids = TRUE)\n;\n"},
        {"alter table user add changefeed user with (user_sids = FaLsE)",
         "ALTER TABLE user\n\tADD CHANGEFEED user WITH (user_sids = FALSE)\n;\n"},
        {"alter table user add changefeed user with (trace_ids = tRUe)",
         "ALTER TABLE user\n\tADD CHANGEFEED user WITH (trace_ids = TRUE)\n;\n"},
        {"alter table user add changefeed user with (trace_ids = FaLsE)",
         "ALTER TABLE user\n\tADD CHANGEFEED user WITH (trace_ids = FALSE)\n;\n"},
        {"alter table user add changefeed user with (retention_period = Interval(\"P1D\"))",
         "ALTER TABLE user\n\tADD CHANGEFEED user WITH (retention_period = Interval('P1D'))\n;\n"},
        {"alter table user add changefeed user with (virtual_timestamps = TruE)",
         "ALTER TABLE user\n\tADD CHANGEFEED user WITH (virtual_timestamps = TRUE)\n;\n"},
        {"alter table user add changefeed user with (virtual_timestamps = fAlSe)",
         "ALTER TABLE user\n\tADD CHANGEFEED user WITH (virtual_timestamps = FALSE)\n;\n"},
        {"alter table user add changefeed user with (barriers_interval = Interval(\"PT1S\"))",
         "ALTER TABLE user\n\tADD CHANGEFEED user WITH (barriers_interval = Interval('PT1S'))\n;\n"},
        {"alter table user add changefeed user with (schema_changes = TruE)",
         "ALTER TABLE user\n\tADD CHANGEFEED user WITH (schema_changes = TRUE)\n;\n"},
        {"alter table user add changefeed user with (schema_changes = fAlSe)",
         "ALTER TABLE user\n\tADD CHANGEFEED user WITH (schema_changes = FALSE)\n;\n"},
        {"alter table user add changefeed user with (topic_min_active_partitions = 1)",
         "ALTER TABLE user\n\tADD CHANGEFEED user WITH (topic_min_active_partitions = 1)\n;\n"},
        {"alter table user add changefeed user with (topic_auto_partitioning = 'ENABLED', topic_min_active_partitions = 1, topic_max_active_partitions = 7)",
         "ALTER TABLE user\n\tADD CHANGEFEED user WITH (topic_auto_partitioning = 'ENABLED', topic_min_active_partitions = 1, topic_max_active_partitions = 7)\n;\n"},
        {"alter table user alter column val set compression(algorithm=zstd, level=2)",
         "ALTER TABLE user\n\tALTER COLUMN val SET COMPRESSION (algorithm = zstd, level = 2)\n;\n"},
        {"alter table user compact",
         "ALTER TABLE user\n\tCOMPACT\n;\n"},
        {"alter table user compact with(cascade=FaLsE)",
         "ALTER TABLE user\n\tCOMPACT WITH (cascade = FALSE)\n;\n"},
        {"alter table user compact with(cascade=TruE,parallel=3)",
         "ALTER TABLE user\n\tCOMPACT WITH (cascade = TRUE, parallel = 3)\n;\n"},
        {"alter table t alter column c set default 42",
         "ALTER TABLE t\n\tALTER COLUMN c SET DEFAULT 42\n;\n"},
        {"alter table t alter column c drop default",
         "ALTER TABLE t\n\tALTER COLUMN c DROP DEFAULT\n;\n"},
        {"alter table t alter column c set encoding(dict)",
         "ALTER TABLE t\n\tALTER COLUMN c SET ENCODING (dict)\n;\n"},
        {"alter table t alter column c set encoding(off)",
         "ALTER TABLE t\n\tALTER COLUMN c SET ENCODING (off)\n;\n"},
        {"alter table t alter column c set encoding()",
         "ALTER TABLE t\n\tALTER COLUMN c SET ENCODING ()\n;\n"},
        {"alter table t alter column c set encoding(dict(max_size=100))",
         "ALTER TABLE t\n\tALTER COLUMN c SET ENCODING (dict (max_size = 100))\n;\n"},
        {"alter table user add column val int64 generated always as (key+1) stored",
         "ALTER TABLE user\n\tADD COLUMN val int64 GENERATED ALWAYS AS (key + 1) STORED\n;\n"},
        {"alter table user add column val int64 generated always as (key+1) virtual",
         "ALTER TABLE user\n\tADD COLUMN val int64 GENERATED ALWAYS AS (key + 1) VIRTUAL\n;\n"},
        {"alter table user add column val int64 generated always as (key+1)",
         "ALTER TABLE user\n\tADD COLUMN val int64 GENERATED ALWAYS AS (key + 1)\n;\n"},
        {"alter table user add column val int64 as (key+1) stored",
         "ALTER TABLE user\n\tADD COLUMN val int64 AS (key + 1) STORED\n;\n"},
        {"alter table user add val int64 GeNeRaTeD AlWaYs As (key+1) StOrEd",
         "ALTER TABLE user\n\tADD val int64 GENERATED ALWAYS AS (key + 1) STORED\n;\n"},
        {"alter table user add column val int64 (not null, generated always as (key+1) stored)",
         "ALTER TABLE user\n\tADD COLUMN val int64 (NOT NULL, GENERATED ALWAYS AS (key + 1) STORED)\n;\n"},
    };

    TSetup setup;
    setup.Run(cases);
}

Y_UNIT_TEST(CreateTopic) {
    TCases cases = {
        {"create topic topic1",
         "CREATE TOPIC topic1;\n"},
        {"create topic topic1 (consumer c1)",
         "CREATE TOPIC topic1 (\n\tCONSUMER c1\n);\n"},
        {"create topic topic1 (consumer c1, consumer c2 with (important = True))",
         "CREATE TOPIC topic1 (\n\tCONSUMER c1,\n\tCONSUMER c2 WITH (important = TRUE)\n);\n"},
        {"create topic topic1 (consumer c1) with (partition_count_limit = 5)",
         "CREATE TOPIC topic1 (\n\tCONSUMER c1\n) WITH (\n\tpartition_count_limit = 5\n);\n"},
        {"create topic topic1 (consumer c1) with (availability_period=Interval('PT9H'))",
         "CREATE TOPIC topic1 (\n\tCONSUMER c1\n) WITH (\n\tavailability_period = Interval('PT9H')\n);\n"},
    };

    TSetup setup;
    setup.Run(cases);
}

Y_UNIT_TEST(AlterTopic) {
    TCases cases = {
        {"alter topic topic1 alter consumer c1 set (important = false)",
         "ALTER TOPIC topic1\n\tALTER CONSUMER c1 SET (important = FALSE)\n;\n"},
        {"alter topic topic1 alter consumer c1 set (important = false), alter consumer c2 reset (read_from)",
         "ALTER TOPIC topic1\n\tALTER CONSUMER c1 SET (important = FALSE),\n\tALTER CONSUMER c2 RESET (read_from)\n;\n"},
        {"alter topic topic1 add consumer c1, drop consumer c2",
         "ALTER TOPIC topic1\n\tADD CONSUMER c1,\n\tDROP CONSUMER c2\n;\n"},
        {"alter topic topic1 set (supported_codecs = 'RAW'), RESET (retention_period)",
         "ALTER TOPIC topic1\n\tSET (supported_codecs = 'RAW'),\n\tRESET (retention_period)\n;\n"},
        {"alter topic topic1 alter consumer c1 set (availability_period=Interval('PT9H')), alter consumer c2 reset (availability_period)",
         "ALTER TOPIC topic1\n\tALTER CONSUMER c1 SET (availability_period = Interval('PT9H')),\n\tALTER CONSUMER c2 RESET (availability_period)\n;\n"},
    };

    TSetup setup;
    setup.Run(cases);
}

Y_UNIT_TEST(DropTopic) {
    TCases cases = {
        {"drop topic topic1",
         "DROP TOPIC topic1;\n"},
    };

    TSetup setup;
    setup.Run(cases);
}

Y_UNIT_TEST(TopicExistsStatement) {
    TCases cases = {
        {"drop topic if exists topic1",
         "DROP TOPIC IF EXISTS topic1;\n"},
        {"create topic if not exists topic1 with (partition_count_limit = 5)",
         "CREATE TOPIC IF NOT EXISTS topic1 WITH (\n\tpartition_count_limit = 5\n);\n"},
        {"alter topic if exists topic1 alter consumer c1 set (important = false)",
         "ALTER TOPIC IF EXISTS topic1\n\tALTER CONSUMER c1 SET (important = FALSE)\n;\n"},
    };

    TSetup setup;
    setup.Run(cases);
}

Y_UNIT_TEST(Do) {
    TCases cases = {
        {"do $a(1,2,3)",
         "DO\n\t$a(1, 2, 3)\n;\n"},
        {"do begin values(1); end do;",
         "DO BEGIN\n\tVALUES\n\t\t(1)\n\t;\nEND DO;\n"},
    };

    TSetup setup;
    setup.Run(cases);
}

Y_UNIT_TEST(DefineActionOrSubquery) {
    TCases cases = {
        {"define action $a() as "
         "define action $b() as "
         "values(1); "
         "end define; "
         "define subquery $c() as "
         "select 1; "
         "end define; "
         "do $b(); "
         "process $c(); "
         "end define",
         "DEFINE ACTION $a() AS\n\tDEFINE ACTION $b() AS\n\t\t"
         "VALUES\n\t\t\t(1)\n\t\t;\n\tEND DEFINE;\n\n\t"
         "DEFINE SUBQUERY $c() AS\n\t\tSELECT\n\t\t\t1\n\t\t;\n\t"
         "END DEFINE;\n\tDO\n\t\t$b()\n\t;\n\n\tPROCESS $c();\nEND DEFINE;\n"},
        {"define action $foo($bar) as;"
         "$a = 10;; "
         "$b = 20;;; "
         "$c = $a + $b "
         "end define",
         "DEFINE ACTION $foo($bar) AS\n\t"
         "$a = 10;\n\t"
         "$b = 20;\n\t"
         "$c = $a + $b;\n"
         "END DEFINE;\n"},
        {"define subquery $s() as;"
         "select * from $t1 "
         "union all select * from $t2 "
         "end define",
         "DEFINE SUBQUERY $s() AS\n\t"
         "SELECT\n\t\t*\n\tFROM\n\t\t$t1\n\t"
         "UNION ALL\n\t"
         "SELECT\n\t\t*\n\tFROM\n\t\t$t2\n\t;\n"
         "END DEFINE;\n"},
        {"define subquery $s() as $t = select * from $a end define",
         "DEFINE SUBQUERY $s() AS\n\t"
         "$t = (\n\t\tSELECT\n\t\t\t*\n\t\tFROM\n\t\t\t$a\n\t);\n"
         "END DEFINE;\n"},
        {"define subquery $s() as; $t = select * from $a; end define",
         "DEFINE SUBQUERY $s() AS\n\t"
         "$t = (\n\t\tSELECT\n\t\t\t*\n\t\tFROM\n\t\t\t$a\n\t);\n"
         "END DEFINE;\n"},
        {"define action $x() as; $a = 10;\n\n\n$b = 20; end define",
         "DEFINE ACTION $x() AS\n\t$a = 10;\n\n\t$b = 20;\nEND DEFINE;\n"},
        {"define action $x() as; $a = 10;\n\n$b = 20; end define",
         "DEFINE ACTION $x() AS\n\t$a = 10;\n\n\t$b = 20;\nEND DEFINE;\n"},
        {"define action $a() as do $aaa(); do $bbb(); end define;",
         "DEFINE ACTION $a() AS\n\tDO\n\t\t$aaa()\n\t;\n\tDO\n\t\t$bbb()\n\t;\nEND DEFINE;\n"}};

    TSetup setup;
    setup.Run(cases);
}

Y_UNIT_TEST(If) {
    TCases cases = {
        {"evaluate if 1=1 do $a()",
         "EVALUATE IF 1 == 1 DO\n\t$a()\n;\n"},
        {"evaluate if 1=1 do $a() else do $b()",
         "EVALUATE IF 1 == 1 DO\n\t$a()\nELSE DO\n\t$b()\n;\n"},
        {"evaluate if 1=1 do begin select 1; end do",
         "EVALUATE IF 1 == 1 DO BEGIN\n\tSELECT\n\t\t1\n\t;\nEND DO;\n"},
        {"evaluate if 1=1 do begin select 1; end do else do begin select 2; end do",
         "EVALUATE IF 1 == 1 DO BEGIN\n\tSELECT\n\t\t1\n\t;\nEND DO "
         "ELSE DO BEGIN\n\tSELECT\n\t\t2\n\t;\nEND DO;\n"},
        {"evaluate if 1=1 do begin; select 1 end do else do begin select 2;; select 3 end do",
         "EVALUATE IF 1 == 1 DO BEGIN\n\tSELECT\n\t\t1\n\t;\nEND DO ELSE DO BEGIN\n\t"
         "SELECT\n\t\t2\n\t;\n\n\tSELECT\n\t\t3\n\t;\nEND DO;\n"},
        {"evaluate if 1=1 do begin (select 1) end do",
         "EVALUATE IF 1 == 1 DO BEGIN\n\t(\n\t\tSELECT\n\t\t\t1\n\t);\nEND DO;\n"},
        {"evaluate if 1=1 do begin $a = select * from $begin; $end = 1; end do",
         "EVALUATE IF 1 == 1 DO BEGIN\n\t$a = (\n\t\tSELECT\n\t\t\t*\n\t\tFROM\n\t\t\t$begin\n\t);\n\t$end = 1;\nEND DO;\n"},
    };

    TSetup setup;
    setup.Run(cases);
}

Y_UNIT_TEST(For) {
    TCases cases = {
        {"evaluate for $x in [] do $a($x)",
         "EVALUATE FOR $x IN [] DO\n\t$a($x)\n;\n"},
        {"evaluate for $x in [] do $a($x) else do $b()",
         "EVALUATE FOR $x IN [] DO\n\t$a($x)\nELSE DO\n\t$b()\n;\n"},
        {"evaluate for $x in [] do begin select $x; end do",
         "EVALUATE FOR $x IN [] DO BEGIN\n\tSELECT\n\t\t$x\n\t;\nEND DO;\n"},
        {"evaluate for $x in [] do begin select $x; end do else do begin select 2; end do",
         "EVALUATE FOR $x IN [] DO BEGIN\n\tSELECT\n\t\t$x\n\t;\nEND DO ELSE DO BEGIN\n\tSELECT\n\t\t2\n\t;\nEND DO;\n"},
        {"evaluate parallel for $x in [] do $a($x)",
         "EVALUATE PARALLEL FOR $x IN [] DO\n\t$a($x)\n;\n"},
        {"evaluate for $x in [] do begin; select $x;; select $y end do",
         "EVALUATE FOR $x IN [] DO BEGIN\n\tSELECT\n\t\t$x\n\t;\n\n\tSELECT\n\t\t$y\n\t;\nEND DO;\n"},
        {"evaluate for $x in [] do begin (select 1) end do",
         "EVALUATE FOR $x IN [] DO BEGIN\n\t(\n\t\tSELECT\n\t\t\t1\n\t);\nEND DO;\n"},
        {"evaluate for $x in [] do begin $a = select * from $begin; $end = 1; end do",
         "EVALUATE FOR $x IN [] DO BEGIN\n\t$a = (\n\t\tSELECT\n\t\t\t*\n\t\tFROM\n\t\t\t$begin\n\t);\n\t$end = 1;\nEND DO;\n"},
    };

    TSetup setup;
    setup.Run(cases);
}

Y_UNIT_TEST(Update) {
    TCases cases = {
        {"update user on default values",
         "UPDATE user\nON DEFAULT VALUES;\n"},
        {"update user on values (1),(2)",
         "UPDATE user\nON\nVALUES\n\t(1),\n\t(2)\n;\n"},
        {"update user on select 1 as x, 2 as y",
         "UPDATE user\nON\nSELECT\n\t1 AS x,\n\t2 AS y\n;\n"},
        {"update user on (x) values (1),(2),(3)",
         "UPDATE user\nON (\n\tx\n)\nVALUES\n\t(1),\n\t(2),\n\t(3)\n;\n"},
        {"update user on (x,y) values (1,2),(2,3),(3,4)",
         "UPDATE user\nON (\n\tx,\n\ty\n)\nVALUES\n\t(1, 2),\n\t(2, 3),\n\t(3, 4)\n;\n"},
        {"update user on (x) select 1",
         "UPDATE user\nON (\n\tx\n)\nSELECT\n\t1\n;\n"},
        {"update user on (x,y) select 1,2",
         "UPDATE user\nON (\n\tx,\n\ty\n)\nSELECT\n\t1,\n\t2\n;\n"},
        {"update user set x=1",
         "UPDATE user\nSET\n\tx = 1\n;\n"},
        {"update user set (x)=(1)",
         "UPDATE user\nSET\n(\n\tx\n) = (\n\t1\n);\n"},
        {"update user set (x,y)=(1,2)",
         "UPDATE user\nSET\n(\n\tx,\n\ty\n) = (\n\t1,\n\t2\n);\n"},
        {"update user set (x,y)=(select 1,2)",
         "UPDATE user\nSET\n(\n\tx,\n\ty\n) = (\n\tSELECT\n\t\t1,\n\t\t2\n);\n"},
        {"update user set x=1,y=2 where z=3",
         "UPDATE user\nSET\n\tx = 1,\n\ty = 2\nWHERE z == 3;\n"},
    };

    TSetup setup;
    setup.Run(cases);
}

Y_UNIT_TEST(Delete) {
    TCases cases = {
        {"delete from user",
         "DELETE FROM user;\n"},
        {"delete from user where 1=1",
         "DELETE FROM user\nWHERE 1 == 1;\n"},
        {"delete from user on select 1 as x, 2 as y",
         "DELETE FROM user\nON\nSELECT\n\t1 AS x,\n\t2 AS y\n;\n"},
        {"delete from user on (x) values (1)",
         "DELETE FROM user\nON (\n\tx\n)\nVALUES\n\t(1)\n;\n"},
        {"delete from user on (x,y) values (1,2), (3,4)",
         "DELETE FROM user\nON (\n\tx,\n\ty\n)\nVALUES\n\t(1, 2),\n\t(3, 4)\n;\n"},
    };

    TSetup setup;
    setup.Run(cases);
}

Y_UNIT_TEST(Into) {
    TCases cases = {
        {"insert into user select 1 as x",
         "INSERT INTO user\nSELECT\n\t1 AS x\n;\n"},
        {"insert or abort into user select 1 as x",
         "INSERT OR ABORT INTO user\nSELECT\n\t1 AS x\n;\n"},
        {"insert or revert into user select 1 as x",
         "INSERT OR REVERT INTO user\nSELECT\n\t1 AS x\n;\n"},
        {"insert or ignore into user select 1 as x",
         "INSERT OR IGNORE INTO user\nSELECT\n\t1 AS x\n;\n"},
        {"upsert into user select 1 as x",
         "UPSERT INTO user\nSELECT\n\t1 AS x\n;\n"},
        {"replace into user select 1 as x",
         "REPLACE INTO user\nSELECT\n\t1 AS x\n;\n"},
        {"insert into user(x) values (1)",
         "INSERT INTO user (\n\tx\n)\nVALUES\n\t(1)\n;\n"},
        {"insert into user(x,y) values (1,2)",
         "INSERT INTO user (\n\tx,\n\ty\n)\nVALUES\n\t(1, 2)\n;\n"},
        {"insert into plato.user select 1 as x",
         "INSERT INTO plato.user\nSELECT\n\t1 AS x\n;\n"},
        {"insert into @user select 1 as x",
         "INSERT INTO @user\nSELECT\n\t1 AS x\n;\n"},
        {"insert into $user select 1 as x",
         "INSERT INTO $user\nSELECT\n\t1 AS x\n;\n"},
        {"insert into @$user select 1 as x",
         "INSERT INTO @$user\nSELECT\n\t1 AS x\n;\n"},
        {"upsert into user erase by (x,y) values (1)",
         "UPSERT INTO user\n\tERASE BY (\n\t\tx,\n\t\ty\n\t)\nVALUES\n\t(1)\n;\n"},
        {"insert into user with truncate select 1 as x",
         "INSERT INTO user WITH truncate\nSELECT\n\t1 AS x\n;\n"},
        {"insert into user with (truncate,inferscheme='1') select 1 as x",
         "INSERT INTO user WITH (\n\ttruncate,\n\tinferscheme = '1'\n)\nSELECT\n\t1 AS x\n;\n"},
        {"insert into user with schema Struct<user:int32> select 1 as user",
         "INSERT INTO user WITH SCHEMA Struct<user: int32>\nSELECT\n\t1 AS user\n;\n"},
        {"insert into user with schema (int32 as user) select 1 as user",
         "INSERT INTO user WITH SCHEMA (int32 AS user)\nSELECT\n\t1 AS user\n;\n"},
    };

    TSetup setup;
    setup.Run(cases);
}

Y_UNIT_TEST(Process) {
    TCases cases = {
        {"process user",
         "PROCESS user;\n"},
        {"process user using $f() as user",
         "PROCESS user\nUSING $f() AS user;\n"},
        {"process user,user using $f()",
         "PROCESS user, user\nUSING $f();\n"},
        {"process user using $f() where 1=1 having 1=1 assume order by user",
         "PROCESS user\nUSING $f()\nWHERE\n\t1 == 1\nHAVING\n\t1 == 1\nASSUME ORDER BY\n\tuser\n;\n"},
        {"process user using $f() union all process user using $f()",
         "PROCESS user\nUSING $f()\nUNION ALL\nPROCESS user\nUSING $f();\n"},
        {"process user using $f() with foo=bar",
         "PROCESS user\nUSING $f()\nWITH foo = bar;\n"},
        {"discard process user using $f()",
         "DISCARD PROCESS user\nUSING $f();\n"},
        {"process user using $f() into result user",
         "PROCESS user\nUSING $f()\nINTO RESULT user;\n"},
    };

    TSetup setup;
    setup.Run(cases);
}

Y_UNIT_TEST(Reduce) {
    TCases cases = {
        {"reduce user on user using $f()",
         "REDUCE user\nON\n\tuser\nUSING $f();\n"},
        {"reduce user on user, using $f()",
         "REDUCE user\nON\n\tuser,\nUSING $f();\n"},
        {"discard reduce user on user using $f();",
         "DISCARD REDUCE user\nON\n\tuser\nUSING $f();\n"},
        {"reduce user on user using $f() into result user",
         "REDUCE user\nON\n\tuser\nUSING $f()\nINTO RESULT user;\n"},
        {"reduce user on user using all $f()",
         "REDUCE user\nON\n\tuser\nUSING ALL $f();\n"},
        {"reduce user on user using $f() as user",
         "REDUCE user\nON\n\tuser\nUSING $f() AS user;\n"},
        {"reduce user,user on user using $f()",
         "REDUCE user, user\nON\n\tuser\nUSING $f();\n"},
        {"reduce user on user,user using $f()",
         "REDUCE user\nON\n\tuser,\n\tuser\nUSING $f();\n"},
        {"reduce user on user using $f() where 1=1 having 1=1 assume order by user",
         "REDUCE user\nON\n\tuser\nUSING $f()\nWHERE\n\t1 == 1\nHAVING\n\t1 == 1\nASSUME ORDER BY\n\tuser\n;\n"},
        {"reduce user presort user,user on user using $f();",
         "REDUCE user\nPRESORT\n\tuser,\n\tuser\nON\n\tuser\nUSING $f();\n"},
    };

    TSetup setup;
    setup.Run(cases);
}

Y_UNIT_TEST(Combine) {
    TCases cases = {
        {"combine leftInput with rightInput "
         "on leftInput.key=rightInput.key using $f((value),(value))",
         "COMBINE leftInput\nWITH rightInput\n"
         "ON\n\tleftInput.key == rightInput.key\nUSING $f((value), (value));\n"},
        {"combine leftInput presort key with rightInput presort key "
         "on leftInput.key=rightInput.key using $f((value),(value))",
         "COMBINE leftInput\n\tPRESORT\n\t\tkey\nWITH rightInput\n\tPRESORT\n\t\tkey\n"
         "ON\n\tleftInput.key == rightInput.key\nUSING $f((value), (value));\n"},
        {"combine leftInput presort key,subkey with rightInput presort key,subkey "
         "on leftInput.key=rightInput.key AND leftInput.subkey=rightInput.subkey "
         "using $f((value,extra),(value,extra))",
         "COMBINE leftInput\n\tPRESORT\n\t\tkey,\n\t\tsubkey\n"
         "WITH rightInput\n\tPRESORT\n\t\tkey,\n\t\tsubkey\n"
         "ON\n\tleftInput.key == rightInput.key AND leftInput.subkey == rightInput.subkey\n"
         "USING $f((value, extra), (value, extra));\n"},
        {"combine leftInput as L presort key,subkey with rightInput as R presort key,subkey "
         "on L.key=R.key AND L.subkey=R.subkey "
         "using $f((value,extra),(value,extra))",
         "COMBINE leftInput AS L\n\tPRESORT\n\t\tkey,\n\t\tsubkey\n"
         "WITH rightInput AS R\n\tPRESORT\n\t\tkey,\n\t\tsubkey\n"
         "ON\n\tL.key == R.key AND L.subkey == R.subkey\n"
         "USING $f((value, extra), (value, extra));\n"},
    };

    TSetup setup;
    setup.Run(cases);
}

Y_UNIT_TEST(Select) {
    TCases cases = {
        {"select 1",
         "SELECT\n\t1\n;\n"},
        {"select 1,",
         "SELECT\n\t1,\n;\n"},
        {"select 1 as x",
         "SELECT\n\t1 AS x\n;\n"},
        {"select *",
         "SELECT\n\t*\n;\n"},
        {"select a.*",
         "SELECT\n\ta.*\n;\n"},
        {"select * without a",
         "SELECT\n\t*\nWITHOUT\n\ta\n;\n"},
        {"select * without a,b",
         "SELECT\n\t*\nWITHOUT\n\ta,\n\tb\n;\n"},
        {"select * without a,",
         "SELECT\n\t*\nWITHOUT\n\ta,\n;\n"},
        {"select * without if exists a",
         "SELECT\n\t*\nWITHOUT IF EXISTS\n\ta\n;\n"},
        {"select 1 from user",
         "SELECT\n\t1\nFROM\n\tuser\n;\n"},
        {"select 1 from plato.user",
         "SELECT\n\t1\nFROM\n\tplato.user\n;\n"},
        {"select 1 from $user",
         "SELECT\n\t1\nFROM\n\t$user\n;\n"},
        {"select 1 from @user",
         "SELECT\n\t1\nFROM\n\t@user\n;\n"},
        {"select 1 from @$user",
         "SELECT\n\t1\nFROM\n\t@$user\n;\n"},
        {"select 1 from user view user",
         "SELECT\n\t1\nFROM\n\tuser VIEW user\n;\n"},
        {"select 1 from user as user",
         "SELECT\n\t1\nFROM\n\tuser AS user\n;\n"},
        {"select 1 from user as user(user)",
         "SELECT\n\t1\nFROM\n\tuser AS user (\n\t\tuser\n\t)\n;\n"},
        {"select 1 from user as user(user, user)",
         "SELECT\n\t1\nFROM\n\tuser AS user (\n\t\tuser,\n\t\tuser\n\t)\n;\n"},
        {"select 1 from user as user(user, user,)",
         "SELECT\n\t1\nFROM\n\tuser AS user (\n\t\tuser,\n\t\tuser,\n\t)\n;\n"},
        {"select 1 from user with user=user",
         "SELECT\n\t1\nFROM\n\tuser WITH user = user\n;\n"},
        {"select 1 from user with (user=user, user=user)",
         "SELECT\n\t1\nFROM\n\tuser WITH (\n\t\tuser = user,\n\t\tuser = user\n\t)\n;\n"},
        {"select 1 from user sample 0.1",
         "SELECT\n\t1\nFROM\n\tuser\n\tSAMPLE 0.1\n;\n"},
        {"select 1 from user tablesample system(0.1)",
         "SELECT\n\t1\nFROM\n\tuser\n\tTABLESAMPLE SYSTEM (0.1)\n;\n"},
        {"select 1 from user tablesample bernoulli(0.1) repeatable(10)",
         "SELECT\n\t1\nFROM\n\tuser\n\tTABLESAMPLE BERNOULLI (0.1) REPEATABLE (10)\n;\n"},
        {"select 1 from user flatten columns",
         "SELECT\n\t1\nFROM\n\tuser\n\tFLATTEN COLUMNS\n;\n"},
        {"select 1 from user flatten list by user",
         "SELECT\n\t1\nFROM\n\tuser\n\tFLATTEN LIST BY user\n;\n"},
        {"select 1 from user flatten list by (user,user)",
         "SELECT\n\t1\nFROM\n\tuser\n\tFLATTEN LIST BY (\n\t\tuser,\n\t\tuser\n\t)\n;\n"},
        {"select 1 from $user(1,2)",
         "SELECT\n\t1\nFROM\n\t$user(1, 2)\n;\n"},
        {"select 1 from $user(1,2) view user",
         "SELECT\n\t1\nFROM\n\t$user(1, 2) VIEW user\n;\n"},
        {"select 1 from range('a','b')",
         "SELECT\n\t1\nFROM\n\trange('a', 'b')\n;\n"},
        {"from user select 1",
         "FROM\n\tuser\nSELECT\n\t1\n;\n"},
        {"select * from user as a join user as b on a.x=b.y",
         "SELECT\n\t*\nFROM\n\tuser AS a\nJOIN\n\tuser AS b\nON\n\ta.x == b.y\n;\n"},
        {"select * from user as a join user as b using(x)",
         "SELECT\n\t*\nFROM\n\tuser AS a\nJOIN\n\tuser AS b\nUSING (x);\n"},
        {"select * from any user as a full join user as b on a.x=b.y",
         "SELECT\n\t*\nFROM ANY\n\tuser AS a\nFULL JOIN\n\tuser AS b\nON\n\ta.x == b.y\n;\n"},
        {"select * from user as a left join any user as b on a.x=b.y",
         "SELECT\n\t*\nFROM\n\tuser AS a\nLEFT JOIN ANY\n\tuser AS b\nON\n\ta.x == b.y\n;\n"},
        {"select * from any user as a right join any user as b on a.x=b.y",
         "SELECT\n\t*\nFROM ANY\n\tuser AS a\nRIGHT JOIN ANY\n\tuser AS b\nON\n\ta.x == b.y\n;\n"},
        {"select * from user as a cross join user as b",
         "SELECT\n\t*\nFROM\n\tuser AS a\nCROSS JOIN\n\tuser AS b\n;\n"},
        {"select 1 from user where key = 1",
         "SELECT\n\t1\nFROM\n\tuser\nWHERE\n\tkey == 1\n;\n"},
        {"select 1 from user having count(*) = 1",
         "SELECT\n\t1\nFROM\n\tuser\nHAVING\n\tcount(*) == 1\n;\n"},
        {"select 1 from user group by key",
         "SELECT\n\t1\nFROM\n\tuser\nGROUP BY\n\tkey\n;\n"},
        {"select 1 from user group compact by key, value as v",
         "SELECT\n\t1\nFROM\n\tuser\nGROUP COMPACT BY\n\tkey,\n\tvalue AS v\n;\n"},
        {"select 1 from user group by key with combine",
         "SELECT\n\t1\nFROM\n\tuser\nGROUP BY\n\tkey\n\tWITH combine\n;\n"},
        {R"sql(select 1 from user group by grouping sets ((a, b), (b), ()))sql",
         TrimIndent(R"sql(
            SELECT
                1
            FROM
                user
            GROUP BY
                GROUPING SETS (
                    (a, b),
                    (b),
                    ()
                )
            ;

         )sql")},
        {R"sql(select 1 from user group by grouping sets ((a, b), (b), (),))sql",
         TrimIndent(R"sql(
            SELECT
                1
            FROM
                user
            GROUP BY
                GROUPING SETS (
                    (a, b),
                    (b),
                    (),
                )
            ;

         )sql")},
        {R"sql(select 1 from user group by grouping sets ((a, b), (b), (),), c)sql",
         TrimIndent(R"sql(
            SELECT
                1
            FROM
                user
            GROUP BY
                GROUPING SETS (
                    (a, b),
                    (b),
                    (),
                ),
                c
            ;

        )sql")},
        {"select 1 from user order by key asc",
         "SELECT\n\t1\nFROM\n\tuser\nORDER BY\n\tkey ASC\n;\n"},
        {"select 1 from user order by key, value desc",
         "SELECT\n\t1\nFROM\n\tuser\nORDER BY\n\tkey,\n\tvalue DESC\n;\n"},
        {"select 1 from user assume order by key",
         "SELECT\n\t1\nFROM\n\tuser\nASSUME ORDER BY\n\tkey\n;\n"},
        {"select 1 from user window w1 as (), w2 as ()",
         "SELECT\n\t1\nFROM\n\tuser\nWINDOW\n\tw1 AS (),\n\tw2 AS ()\n;\n"},
        {"select 1 from user window w1 as (user)",
         "SELECT\n\t1\nFROM\n\tuser\nWINDOW\n\tw1 AS (\n\t\tuser\n\t)\n;\n"},
        {"select 1 from user window w1 as (partition by user)",
         "SELECT\n\t1\nFROM\n\tuser\nWINDOW\n\tw1 AS (\n\t\tPARTITION BY\n\t\t\tuser\n\t)\n;\n"},
        {"select 1 from user window w1 as (partition by user, user)",
         "SELECT\n\t1\nFROM\n\tuser\nWINDOW\n\tw1 AS (\n\t\tPARTITION BY\n\t\t\tuser,\n\t\t\tuser\n\t)\n;\n"},
        {"select 1 from user window w1 as (order by user asc)",
         "SELECT\n\t1\nFROM\n\tuser\nWINDOW\n\tw1 AS (\n\t\tORDER BY\n\t\t\tuser ASC\n\t)\n;\n"},
        {"select 1 from user window w1 as (order by user, user desc)",
         "SELECT\n\t1\nFROM\n\tuser\nWINDOW\n\tw1 AS (\n\t\tORDER BY\n\t\t\tuser,\n\t\t\tuser DESC\n\t)\n;\n"},
        {"select 1 from user window w1 as (rows between 1 preceding and 1 following)",
         "SELECT\n\t1\nFROM\n\tuser\nWINDOW\n\tw1 AS (\n\t\tROWS BETWEEN 1 PRECEDING AND 1 FOLLOWING\n\t)\n;\n"},
        {"select 1 limit 10",
         "SELECT\n\t1\nLIMIT 10;\n"},
        {"select 1 limit 10 offset 5",
         "SELECT\n\t1\nLIMIT 10 OFFSET 5;\n"},
        {"select 1 union all select 2",
         "SELECT\n\t1\nUNION ALL\nSELECT\n\t2\n;\n"},
        {"select * from $user where key == 1 -- comment",
         "SELECT\n\t*\nFROM\n\t$user\nWHERE\n\tkey == 1 -- comment\n;\n"},
    };

    TSetup setup;
    setup.Run(cases);
}

Y_UNIT_TEST(GroupingElementLists) {
    TCases cases = {
        {R"sql(select 1 from user group by cube (a, b))sql",
         TrimIndent(R"sql(
            SELECT
                1
            FROM
                user
            GROUP BY
                CUBE (
                    a,
                    b
                )
            ;

         )sql")},
        {R"sql(select 1 from user group by rollup (a, b))sql",
         TrimIndent(R"sql(
            SELECT
                1
            FROM
                user
            GROUP BY
                ROLLUP (
                    a,
                    b
                )
            ;

         )sql")},
        {R"sql(select 1 from user group by grouping sets (cube (a, b), rollup (c, d), e))sql",
         TrimIndent(R"sql(
            SELECT
                1
            FROM
                user
            GROUP BY
                GROUPING SETS (
                    CUBE (
                        a,
                        b
                    ),
                    ROLLUP (
                        c,
                        d
                    ),
                    e
                )
            ;

         )sql")},
    };

    TSetup setup;
    setup.Run(cases);
}

Y_UNIT_TEST(CompositeTypesAndQuestions) {
    TCases cases = {
        {"declare $_x AS list<int32>??;declare $_y AS int32 ? ? ;select 1<>2, 1??2,"
         "formattype(list<int32>), formattype(resource<user>),formattype(tuple<>), formattype(tuple<  >), formattype(int32 ? ? )",
         "DECLARE $_x AS list<int32>??;\nDECLARE $_y AS int32??;\n\nSELECT\n\t1 != 2,\n\t1 ?? 2,\n\tformattype(list<int32>),"
         "\n\tformattype(resource<user>),\n\tformattype(tuple<>),\n\tformattype(tuple< >),\n\tformattype(int32??"
         ")\n;\n"},
    };

    TSetup setup;
    setup.Run(cases);
}

Y_UNIT_TEST(Lambda) {
    TCases cases = {
        {"$f=($a,$b)->{$x=$a+$b;return $a*$x};$g=($a,$b?)->($a+$b??0);select $f(10,4),$g(1,2);",
         "$f = ($a, $b) -> {\n\t$x = $a + $b;\n\tRETURN $a * $x;\n};\n\n"
         "$g = ($a, $b?) -> ($a + $b ?? 0);\n\n"
         "SELECT\n\t$f(10, 4),\n\t$g(1, 2)\n;\n"},
        {"$f=($arg)->{;$a=10;;$b=20;;;RETURN $a+$b}",
         "$f = ($arg) -> {\n\t$a = 10;\n\t$b = 20;\n\tRETURN $a + $b;\n};\n"},
        {"$f=($arg)->{;$a=10;;\n\n\n$b=20;;;RETURN $a+$b}",
         "$f = ($arg) -> {\n\t$a = 10;\n\n\t$b = 20;\n\tRETURN $a + $b;\n};\n"},
        {"$f=($arg)->{;$a=10;;\n\n$b=20;;;RETURN $a+$b}",
         "$f = ($arg) -> {\n\t$a = 10;\n\n\t$b = 20;\n\tRETURN $a + $b;\n};\n"},
        {"$f=($arg)->{;$a=10;;\n$b=20;;;RETURN $a+$b}",
         "$f = ($arg) -> {\n\t$a = 10;\n\t$b = 20;\n\tRETURN $a + $b;\n};\n"},
        {"$f=($arg)->{;$a=10;;\n\n\n-- comment\n$b=20;;;RETURN $a+$b}",
         "$f = ($arg) -> {\n\t$a = 10;\n\n\t-- comment\n\t$b = 20;\n\tRETURN $a + $b;\n};\n"},
        {"$f=($arg)->{;$a=10;;$b=select 20;;;RETURN $a+$b}",
         "$f = ($arg) -> {\n\t$a = 10;\n\n\t$b = (\n\t\tSELECT\n\t\t\t20\n\t);\n\tRETURN $a + $b;\n};\n"},
    };

    TSetup setup;
    setup.Run(cases);
}

Y_UNIT_TEST(NestedSelect) {
    TCases cases = {
        {"$x=select 1",
         "$x = (\n\tSELECT\n\t\t1\n);\n"},
        {"$x=(select 1)",
         "$x = (\n\tSELECT\n\t\t1\n);\n"},
        {"$x=((select 1))",
         "$x = (\n\t(\n\t\tSELECT\n\t\t\t1\n\t)\n);\n"},
        {"select 1 in (select 1)",
         "SELECT\n\t1 IN (\n\t\tSELECT\n\t\t\t1\n\t)\n;\n"},
        {"select 1 in ((select 1))",
         "SELECT\n\t1 IN (\n\t\t(\n\t\t\tSELECT\n\t\t\t\t1\n\t\t)\n\t)\n;\n"},
        {"select 1 in (\nselect 1)",
         "SELECT\n\t1 IN (\n\t\tSELECT\n\t\t\t1\n\t)\n;\n"},
    };

    TSetup setup;
    setup.Run(cases);
}

Y_UNIT_TEST(Cast) {
    TCases cases = {
        {"select cast(1 as string)", "SELECT\n\tCAST(1 AS string)\n;\n"},
        {"select bitcast(1 as int32)", "SELECT\n\tBITCAST(1 AS int32)\n;\n"},
    };

    TSetup setup;
    setup.Run(cases);
}

Y_UNIT_TEST(StructLiteral) {
    TCases cases = {
        {"select <||>", "SELECT\n\t<||>\n;\n"},
        {"select <|a:1|>", "SELECT\n\t<|a: 1|>\n;\n"},
        {"select <|a:1,b:2|>", "SELECT\n\t<|a: 1, b: 2|>\n;\n"},
    };

    TSetup setup;
    setup.Run(cases);
}

Y_UNIT_TEST(TableHints) {
    TCases cases = {
        {"select * from plato.T with schema(foo int32, bar list<string>) where key is not null",
         "SELECT\n\t*\nFROM\n\tplato.T WITH SCHEMA (foo int32, bar list<string>)\nWHERE\n\tkey IS NOT NULL\n;\n"},
        {"select * from plato.T with schema struct<foo:integer, Bar:list<string?>> where key<0",
         "SELECT\n\t*\nFROM\n\tplato.T WITH SCHEMA struct<foo: integer, Bar: list<string?>>\nWHERE\n\tkey < 0\n;\n"},
        {"select * from plato.T with (foo=bar, x=$y, a=(a, b, c), u='aaa', schema (foo int32, bar list<string>))",
         "SELECT\n\t*\nFROM\n\tplato.T WITH (\n\t\tfoo = bar,\n\t\tx = $y,\n\t\ta = (a, b, c),\n\t\tu = 'aaa',\n\t\tSCHEMA (foo int32, bar list<string>)\n\t)\n;\n"},
        {"select * from plato.T with schema struct<\nfoo:int32,\nbar:double\n> as a",
         "SELECT\n\t*\nFROM\n\tplato.T WITH SCHEMA struct<\n\t\tfoo: int32,\n\t\tbar: double\n\t> AS a\n;\n"},
        {R"sql($input=select * from plato.T; select * from $input with watermark=ts-Interval("PT1S"))sql",
         TrimIndent(R"sql(
            $input = (
                SELECT
                    *
                FROM
                    plato.T
            );

            SELECT
                *
            FROM
                $input WITH WATERMARK = ts - Interval('PT1S')
            ;

        )sql")},
        {R"sql(select * from (select * from plato.T) with watermark=ts-Interval("PT1S"))sql",
         TrimIndent(R"sql(
            SELECT
                *
            FROM (
                SELECT
                    *
                FROM
                    plato.T
            ) WITH WATERMARK = ts - Interval('PT1S');

        )sql")},
        {R"sql(select * from (values(1)) with watermark=ts-Interval("PT1S"))sql",
         TrimIndent(R"sql(
            SELECT
                *
            FROM (
                VALUES
                    (1)
            ) WITH WATERMARK = ts - Interval('PT1S');

        )sql")},
    };

    TSetup setup;
    setup.Run(cases);
}

Y_UNIT_TEST(BoolAsVariableName) {
    TCases cases = {
        {"$ False = True; select $ False;",
         "$False = TRUE;\n\nSELECT\n\t$False\n;\n"},
    };

    TSetup setup;
    setup.Run(cases);
}

Y_UNIT_TEST(WithSchemaEquals) {
    TCases cases = {
        {"select * from plato.T with (format= csv_with_names, schema=(year int32 Null, month String, day String not   null, a Utf8, b Uint16));",
         "SELECT\n\t*\nFROM\n\tplato.T WITH (\n\t\tformat = csv_with_names,\n\t\tSCHEMA = (year int32 NULL, month String, day String NOT NULL, a Utf8, b Uint16)\n\t)\n;\n"},
    };

    TSetup setup;
    setup.Run(cases);
}

Y_UNIT_TEST(SquareBrackets) {
    TCases cases = {
        {"select a[0]",
         "SELECT\n\ta[0]\n;\n"},
    };

    TSetup setup;
    setup.Run(cases);
}

Y_UNIT_TEST(MultiLineList) {
    TCases cases = {
        {"select [\n]",
         "SELECT\n\t[\n\t]\n;\n"},
        {"select [1\n]",
         "SELECT\n\t[\n\t\t1\n\t]\n;\n"},
        {"select [\n1]",
         "SELECT\n\t[\n\t\t1\n\t]\n;\n"},
        {"select [1,\n]",
         "SELECT\n\t[\n\t\t1,\n\t]\n;\n"},
        {"select [1\n,]",
         "SELECT\n\t[\n\t\t1,\n\t]\n;\n"},
        {"select [\n1,]",
         "SELECT\n\t[\n\t\t1,\n\t]\n;\n"},
        {"select [1,2,\n3,4]",
         "SELECT\n\t[\n\t\t1, 2,\n\t\t3, 4\n\t]\n;\n"},
        {"select [1,2,\n3,4,]",
         "SELECT\n\t[\n\t\t1, 2,\n\t\t3, 4,\n\t]\n;\n"},
        {"select [1,2\n,3,\n4\n,5]",
         "SELECT\n\t[\n\t\t1, 2,\n\t\t3,\n\t\t4,\n\t\t5\n\t]\n;\n"},
    };

    TSetup setup;
    setup.Run(cases);
}

Y_UNIT_TEST(MultiLineTuple) {
    TCases cases = {
        {"select (\n)",
         "SELECT\n\t(\n\t)\n;\n"},
        {"select (1,\n)",
         "SELECT\n\t(\n\t\t1,\n\t)\n;\n"},
        {"select (1\n,)",
         "SELECT\n\t(\n\t\t1,\n\t)\n;\n"},
        {"select (\n1,)",
         "SELECT\n\t(\n\t\t1,\n\t)\n;\n"},
        {"select (1,2,\n3,4)",
         "SELECT\n\t(\n\t\t1, 2,\n\t\t3, 4\n\t)\n;\n"},
        {"select (1,2,\n3,4,)",
         "SELECT\n\t(\n\t\t1, 2,\n\t\t3, 4,\n\t)\n;\n"},
    };

    TSetup setup;
    setup.Run(cases);
}

Y_UNIT_TEST(MultiLineSet) {
    TCases cases = {
        {"select {\n}",
         "SELECT\n\t{\n\t}\n;\n"},
        {"select {1\n}",
         "SELECT\n\t{\n\t\t1\n\t}\n;\n"},
        {"select {\n1}",
         "SELECT\n\t{\n\t\t1\n\t}\n;\n"},
        {"select {1,\n}",
         "SELECT\n\t{\n\t\t1,\n\t}\n;\n"},
        {"select {1\n,}",
         "SELECT\n\t{\n\t\t1,\n\t}\n;\n"},
        {"select {\n1,}",
         "SELECT\n\t{\n\t\t1,\n\t}\n;\n"},
        {"select {1,2,\n3,4}",
         "SELECT\n\t{\n\t\t1, 2,\n\t\t3, 4\n\t}\n;\n"},
        {"select {1,2,\n3,4,}",
         "SELECT\n\t{\n\t\t1, 2,\n\t\t3, 4,\n\t}\n;\n"},
    };

    TSetup setup;
    setup.Run(cases);
}

Y_UNIT_TEST(MultiLineDict) {
    TCases cases = {
        {"select {0:1\n}",
         "SELECT\n\t{\n\t\t0: 1\n\t}\n;\n"},
        {"select {\n0:1}",
         "SELECT\n\t{\n\t\t0: 1\n\t}\n;\n"},
        {"select {0:1,\n}",
         "SELECT\n\t{\n\t\t0: 1,\n\t}\n;\n"},
        {"select {0:1\n,}",
         "SELECT\n\t{\n\t\t0: 1,\n\t}\n;\n"},
        {"select {\n0:1,}",
         "SELECT\n\t{\n\t\t0: 1,\n\t}\n;\n"},
        {"select {10:1,20:2,\n30:3,40:4}",
         "SELECT\n\t{\n\t\t10: 1, 20: 2,\n\t\t30: 3, 40: 4\n\t}\n;\n"},
        {"select {10:1,20:2,\n30:3,40:4,}",
         "SELECT\n\t{\n\t\t10: 1, 20: 2,\n\t\t30: 3, 40: 4,\n\t}\n;\n"},
    };

    TSetup setup;
    setup.Run(cases);
}

Y_UNIT_TEST(MultiLineFuncCall) {
    TCases cases = {
        {"select f(\n)",
         "SELECT\n\tf(\n\t)\n;\n"},
        {"select f(1\n)",
         "SELECT\n\tf(\n\t\t1\n\t)\n;\n"},
        {"select f(\n1)",
         "SELECT\n\tf(\n\t\t1\n\t)\n;\n"},
        {"select f(1,\n)",
         "SELECT\n\tf(\n\t\t1,\n\t)\n;\n"},
        {"select f(1\n,)",
         "SELECT\n\tf(\n\t\t1,\n\t)\n;\n"},
        {"select f(\n1,)",
         "SELECT\n\tf(\n\t\t1,\n\t)\n;\n"},
        {"select f(1,2,\n3,4)",
         "SELECT\n\tf(\n\t\t1, 2,\n\t\t3, 4\n\t)\n;\n"},
        {"select f(1,2,\n3,4,)",
         "SELECT\n\tf(\n\t\t1, 2,\n\t\t3, 4,\n\t)\n;\n"},
    };

    TSetup setup;
    setup.Run(cases);
}

Y_UNIT_TEST(MultiLineStruct) {
    TCases cases = {
        {"select <|\n|>",
         "SELECT\n\t<|\n\t|>\n;\n"},
        {"select <|a:1\n|>",
         "SELECT\n\t<|\n\t\ta: 1\n\t|>\n;\n"},
        {"select <|\na:1|>",
         "SELECT\n\t<|\n\t\ta: 1\n\t|>\n;\n"},
        {"select <|a:1,\n|>",
         "SELECT\n\t<|\n\t\ta: 1,\n\t|>\n;\n"},
        {"select <|a:1\n,|>",
         "SELECT\n\t<|\n\t\ta: 1,\n\t|>\n;\n"},
        {"select <|\na:1,|>",
         "SELECT\n\t<|\n\t\ta: 1,\n\t|>\n;\n"},
        {"select <|a:1,b:2,\nc:3,d:4|>",
         "SELECT\n\t<|\n\t\ta: 1, b: 2,\n\t\tc: 3, d: 4\n\t|>\n;\n"},
        {"select <|a:1,b:2,\nc:3,d:4,|>",
         "SELECT\n\t<|\n\t\ta: 1, b: 2,\n\t\tc: 3, d: 4,\n\t|>\n;\n"},
    };

    TSetup setup;
    setup.Run(cases);
}

Y_UNIT_TEST(MultiLineListType) {
    TCases cases = {
        {"select list<int32\n>",
         "SELECT\n\tlist<\n\t\tint32\n\t>\n;\n"},
        {"select list<\nint32>",
         "SELECT\n\tlist<\n\t\tint32\n\t>\n;\n"},
    };

    TSetup setup;
    setup.Run(cases);
}

Y_UNIT_TEST(MultiLineOptionalType) {
    TCases cases = {
        {"select optional<int32\n>",
         "SELECT\n\toptional<\n\t\tint32\n\t>\n;\n"},
        {"select optional<\nint32>",
         "SELECT\n\toptional<\n\t\tint32\n\t>\n;\n"},
    };

    TSetup setup;
    setup.Run(cases);
}

Y_UNIT_TEST(MultiLineStreamType) {
    TCases cases = {
        {"select stream<int32\n>",
         "SELECT\n\tstream<\n\t\tint32\n\t>\n;\n"},
        {"select stream<\nint32>",
         "SELECT\n\tstream<\n\t\tint32\n\t>\n;\n"},
    };

    TSetup setup;
    setup.Run(cases);
}

Y_UNIT_TEST(MultiLineFlowType) {
    TCases cases = {
        {"select flow<int32\n>",
         "SELECT\n\tflow<\n\t\tint32\n\t>\n;\n"},
        {"select flow<\nint32>",
         "SELECT\n\tflow<\n\t\tint32\n\t>\n;\n"},
    };

    TSetup setup;
    setup.Run(cases);
}

Y_UNIT_TEST(MultiLineSetType) {
    TCases cases = {
        {"select set<int32\n>",
         "SELECT\n\tset<\n\t\tint32\n\t>\n;\n"},
        {"select set<\nint32>",
         "SELECT\n\tset<\n\t\tint32\n\t>\n;\n"},
    };

    TSetup setup;
    setup.Run(cases);
}

Y_UNIT_TEST(MultiLineTupleType) {
    TCases cases = {
        {"select tuple<\n>",
         "SELECT\n\ttuple<\n\t\t \n\t>\n;\n"},
        {"select tuple<int32\n>",
         "SELECT\n\ttuple<\n\t\tint32\n\t>\n;\n"},
        {"select tuple<\nint32>",
         "SELECT\n\ttuple<\n\t\tint32\n\t>\n;\n"},
        {"select tuple<int32,\n>",
         "SELECT\n\ttuple<\n\t\tint32,\n\t>\n;\n"},
        {"select tuple<int32\n,>",
         "SELECT\n\ttuple<\n\t\tint32,\n\t>\n;\n"},
        {"select tuple<\nint32,>",
         "SELECT\n\ttuple<\n\t\tint32,\n\t>\n;\n"},
        {"select tuple<\nint32,string,\ndouble,bool>",
         "SELECT\n\ttuple<\n\t\tint32, string,\n\t\tdouble, bool\n\t>\n;\n"},
        {"select tuple<\nint32,string,\ndouble,bool,>",
         "SELECT\n\ttuple<\n\t\tint32, string,\n\t\tdouble, bool,\n\t>\n;\n"},
    };

    TSetup setup;
    setup.Run(cases);
}

Y_UNIT_TEST(MultiLineStructType) {
    TCases cases = {
        {"select struct<\n>",
         "SELECT\n\tstruct<\n\t\t \n\t>\n;\n"},
        {"select struct<a:int32\n>",
         "SELECT\n\tstruct<\n\t\ta: int32\n\t>\n;\n"},
        {"select struct<\na:int32>",
         "SELECT\n\tstruct<\n\t\ta: int32\n\t>\n;\n"},
        {"select struct<a:int32,\n>",
         "SELECT\n\tstruct<\n\t\ta: int32,\n\t>\n;\n"},
        {"select struct<a:int32\n,>",
         "SELECT\n\tstruct<\n\t\ta: int32,\n\t>\n;\n"},
        {"select struct<\na:int32,>",
         "SELECT\n\tstruct<\n\t\ta: int32,\n\t>\n;\n"},
        {"select struct<\na:int32,b:string,\nc:double,d:bool>",
         "SELECT\n\tstruct<\n\t\ta: int32, b: string,\n\t\tc: double, d: bool\n\t>\n;\n"},
        {"select struct<\na:int32,b:string,\nc:double,d:bool,>",
         "SELECT\n\tstruct<\n\t\ta: int32, b: string,\n\t\tc: double, d: bool,\n\t>\n;\n"},
    };

    TSetup setup;
    setup.Run(cases);
}

Y_UNIT_TEST(MultiLineVariantOverTupleType) {
    TCases cases = {
        {"select variant<int32\n>",
         "SELECT\n\tvariant<\n\t\tint32\n\t>\n;\n"},
        {"select variant<\nint32>",
         "SELECT\n\tvariant<\n\t\tint32\n\t>\n;\n"},
        {"select variant<int32,\n>",
         "SELECT\n\tvariant<\n\t\tint32,\n\t>\n;\n"},
        {"select variant<int32\n,>",
         "SELECT\n\tvariant<\n\t\tint32,\n\t>\n;\n"},
        {"select variant<\nint32,>",
         "SELECT\n\tvariant<\n\t\tint32,\n\t>\n;\n"},
        {"select variant<\nint32,string,\ndouble,bool>",
         "SELECT\n\tvariant<\n\t\tint32, string,\n\t\tdouble, bool\n\t>\n;\n"},
        {"select variant<\nint32,string,\ndouble,bool,>",
         "SELECT\n\tvariant<\n\t\tint32, string,\n\t\tdouble, bool,\n\t>\n;\n"},
    };

    TSetup setup;
    setup.Run(cases);
}

Y_UNIT_TEST(MultiLineVariantOverStructType) {
    TCases cases = {
        {"select variant<a:int32\n>",
         "SELECT\n\tvariant<\n\t\ta: int32\n\t>\n;\n"},
        {"select variant<\na:int32>",
         "SELECT\n\tvariant<\n\t\ta: int32\n\t>\n;\n"},
        {"select variant<a:int32,\n>",
         "SELECT\n\tvariant<\n\t\ta: int32,\n\t>\n;\n"},
        {"select variant<a:int32\n,>",
         "SELECT\n\tvariant<\n\t\ta: int32,\n\t>\n;\n"},
        {"select variant<\na:int32,>",
         "SELECT\n\tvariant<\n\t\ta: int32,\n\t>\n;\n"},
        {"select variant<\na:int32,b:string,\nc:double,d:bool>",
         "SELECT\n\tvariant<\n\t\ta: int32, b: string,\n\t\tc: double, d: bool\n\t>\n;\n"},
        {"select variant<\na:int32,b:string,\nc:double,d:bool,>",
         "SELECT\n\tvariant<\n\t\ta: int32, b: string,\n\t\tc: double, d: bool,\n\t>\n;\n"},
    };

    TSetup setup;
    setup.Run(cases);
}

Y_UNIT_TEST(MultiLineEnum) {
    TCases cases = {
        {"select enum<a\n>",
         "SELECT\n\tenum<\n\t\ta\n\t>\n;\n"},
        {"select enum<\na>",
         "SELECT\n\tenum<\n\t\ta\n\t>\n;\n"},
        {"select enum<a,\n>",
         "SELECT\n\tenum<\n\t\ta,\n\t>\n;\n"},
        {"select enum<a\n,>",
         "SELECT\n\tenum<\n\t\ta,\n\t>\n;\n"},
        {"select enum<\na,>",
         "SELECT\n\tenum<\n\t\ta,\n\t>\n;\n"},
        {"select enum<\na,b,\nc,d>",
         "SELECT\n\tenum<\n\t\ta, b,\n\t\tc, d\n\t>\n;\n"},
        {"select enum<\na,b,\nc,d,>",
         "SELECT\n\tenum<\n\t\ta, b,\n\t\tc, d,\n\t>\n;\n"},
    };

    TSetup setup;
    setup.Run(cases);
}

Y_UNIT_TEST(MultiLineResourceType) {
    TCases cases = {
        {"select resource<foo\n>",
         "SELECT\n\tresource<\n\t\tfoo\n\t>\n;\n"},
        {"select resource<\nfoo>",
         "SELECT\n\tresource<\n\t\tfoo\n\t>\n;\n"},
    };

    TSetup setup;
    setup.Run(cases);
}

Y_UNIT_TEST(MultiLineTaggedType) {
    TCases cases = {
        {"select tagged<int32,foo\n>",
         "SELECT\n\ttagged<\n\t\tint32, foo\n\t>\n;\n"},
        {"select tagged<int32,\nfoo>",
         "SELECT\n\ttagged<\n\t\tint32,\n\t\tfoo\n\t>\n;\n"},
        {"select tagged<int32\n,foo>",
         "SELECT\n\ttagged<\n\t\tint32,\n\t\tfoo\n\t>\n;\n"},
        {"select tagged<\nint32,foo>",
         "SELECT\n\ttagged<\n\t\tint32, foo\n\t>\n;\n"},
    };

    TSetup setup;
    setup.Run(cases);
}

Y_UNIT_TEST(MultiLineDictType) {
    TCases cases = {
        {"select dict<int32,string\n>",
         "SELECT\n\tdict<\n\t\tint32, string\n\t>\n;\n"},
        {"select dict<int32,\nstring>",
         "SELECT\n\tdict<\n\t\tint32,\n\t\tstring\n\t>\n;\n"},
        {"select dict<int32\n,string>",
         "SELECT\n\tdict<\n\t\tint32,\n\t\tstring\n\t>\n;\n"},
        {"select dict<\nint32,string>",
         "SELECT\n\tdict<\n\t\tint32, string\n\t>\n;\n"},
    };

    TSetup setup;
    setup.Run(cases);
}

Y_UNIT_TEST(MultiLineCallableType) {
    TCases cases = {
        {"select callable<()->int32\n>",
         "SELECT\n\tcallable<\n\t\t() -> int32\n\t>\n;\n"},
        {"select callable<\n()->int32>",
         "SELECT\n\tcallable<\n\t\t() -> int32\n\t>\n;\n"},
        {"select callable<\n(int32)->int32>",
         "SELECT\n\tcallable<\n\t\t(int32) -> int32\n\t>\n;\n"},
        {"select callable<\n(int32,\ndouble)->int32>",
         "SELECT\n\tcallable<\n\t\t(\n\t\t\tint32,\n\t\t\tdouble\n\t\t) -> int32\n\t>\n;\n"},
        {"select callable<\n(int32\n,double)->int32>",
         "SELECT\n\tcallable<\n\t\t(\n\t\t\tint32,\n\t\t\tdouble\n\t\t) -> int32\n\t>\n;\n"},
    };

    TSetup setup;
    setup.Run(cases);
}

Y_UNIT_TEST(UnaryOp) {
    TCases cases = {
        {"select -x,+x,~x,-1,-1.0,+1,+1.0,~1u",
         "SELECT\n\t-x,\n\t+x,\n\t~x,\n\t-1,\n\t-1.0,\n\t+1,\n\t+1.0,\n\t~1u\n;\n"},
    };

    TSetup setup;
    setup.Run(cases);
}

Y_UNIT_TEST(MatchRecognize) {
    TCases cases = {
        {TrimIndent(R"sql(
                USE plato;
                SELECT
                    *
                FROM Input MATCH_RECOGNIZE(
                    PARTITION BY a, b, c
                    ORDER BY ts
                    MEASURES LAST(B1.ts) AS b1, LAST(B3.ts) AS b3
                    ONE ROW PER MATCH AFTER MATCH SKIP TO NEXT ROW INITIAL
                    PATTERN ( A B2 + B3 )
                    SUBSET U = (C, D), W = (Q, P)
                    DEFINE A as A, B as B
                );
        )sql"),
         TrimIndent(R"sql(
                USE plato;

                SELECT
                    *
                FROM
                    Input MATCH_RECOGNIZE (
                        PARTITION BY
                            a,
                            b,
                            c
                        ORDER BY
                            ts
                        MEASURES
                            LAST(B1.ts) AS b1,
                            LAST(B3.ts) AS b3
                        ONE ROW PER MATCH
                        AFTER MATCH SKIP TO NEXT ROW
                        INITIAL PATTERN (A B2 + B3)
                        SUBSET
                            U = (C, D),
                            W = (Q, P)
                        DEFINE
                            A AS A,
                            B AS B
                    )
                ;

        )sql")},
    };
    TSetup setup;
    setup.Run(cases);
}

Y_UNIT_TEST(MatchRecognizeSkipKeywordCase) {
    const TString expected = TrimIndent(R"sql(
        SELECT
            *
        FROM
            plato.Input MATCH_RECOGNIZE (
                AFTER MATCH SKIP TO NEXT ROW
                PATTERN (a)
                DEFINE
                    a AS TRUE
            )
        ;

    )sql");
    TCases cases;
    for (const TString& keyword : {"skip", "sKiP", "SKIP"}) {
        TString query = "SELECT * FROM plato.Input MATCH_RECOGNIZE (AFTER MATCH {skip} TO NEXT ROW PATTERN (a) DEFINE a AS TRUE);";
        SubstGlobal(query, "{skip}", keyword);
        cases.emplace_back(query, expected);
    }
    cases.emplace_back(
        "SELECT * FROM plato.Input MATCH_RECOGNIZE (AFTER MATCH SKIP TO aCtIoN PATTERN (aCtIoN fIrSt) DEFINE fIrSt AS TRUE);",
        TrimIndent(R"sql(
            SELECT
                *
            FROM
                plato.Input MATCH_RECOGNIZE (
                    AFTER MATCH SKIP TO aCtIoN
                    PATTERN (aCtIoN fIrSt)
                    DEFINE
                        fIrSt AS TRUE
                )
            ;

        )sql"));
    for (bool ansiLexer : {false, true}) {
        TSetup setup(ansiLexer);
        setup.Run(cases);
    }
}

Y_UNIT_TEST(CreateTableTrailingComma) {
    TCases cases = {
        {"CREATE TABLE tableName (Key Uint32, PRIMARY KEY (Key),);",
         "CREATE TABLE tableName (\n\tKey Uint32,\n\tPRIMARY KEY (Key),\n);\n"},
        {"CREATE TABLE tableName (Key Uint32,);",
         "CREATE TABLE tableName (\n\tKey Uint32,\n);\n"},
        {"CREATE TABLE tableName (Key Uint32) WITH (STORE = COLUMN,);",
         "CREATE TABLE tableName (\n\tKey Uint32\n)\nWITH (STORE = COLUMN,\n);\n"},
    };
    TSetup setup;
    setup.Run(cases);
}

Y_UNIT_TEST(Union) {
    TCases cases = {
        {"select 1 union all select 2 union select 3 union all select 4 union select 5",
         "SELECT\n\t1\nUNION ALL\nSELECT\n\t2\nUNION\nSELECT\n\t3\nUNION ALL\nSELECT\n\t4\nUNION\nSELECT\n\t5\n;\n"},
        {"select 1 union all (select 2)",
         "SELECT\n\t1\nUNION ALL\n(\n\tSELECT\n\t\t2\n);\n"},
        {"select 1 union distinct select 2 union select 3 union distinct select 4 union select 5",
         "SELECT\n\t1\nUNION DISTINCT\nSELECT\n\t2\nUNION\nSELECT\n\t3\nUNION DISTINCT\nSELECT\n\t4\nUNION\nSELECT\n\t5\n;\n"},
    };

    TSetup setup;
    setup.Run(cases);
}

Y_UNIT_TEST(Intersect) {
    TCases cases = {
        {"select 1 intersect all select 2 intersect select 3 intersect all select 4 intersect select 5",
         "SELECT\n\t1\nINTERSECT ALL\nSELECT\n\t2\nINTERSECT\nSELECT\n\t3\nINTERSECT ALL\nSELECT\n\t4\nINTERSECT\nSELECT\n\t5\n;\n"},
        {"select 1 intersect all (select 2)",
         "SELECT\n\t1\nINTERSECT ALL\n(\n\tSELECT\n\t\t2\n);\n"},
        {"select 1 intersect distinct select 2 intersect select 3 intersect distinct select 4 intersect select 5",
         "SELECT\n\t1\nINTERSECT DISTINCT\nSELECT\n\t2\nINTERSECT\nSELECT\n\t3\nINTERSECT DISTINCT\nSELECT\n\t4\nINTERSECT\nSELECT\n\t5\n;\n"},
    };

    TSetup setup;
    setup.Run(cases);
}

Y_UNIT_TEST(Except) {
    TCases cases = {
        {"select 1 except all select 2 except select 3 except all select 4 except select 5",
         "SELECT\n\t1\nEXCEPT ALL\nSELECT\n\t2\nEXCEPT\nSELECT\n\t3\nEXCEPT ALL\nSELECT\n\t4\nEXCEPT\nSELECT\n\t5\n;\n"},
        {"select 1 except all (select 2)",
         "SELECT\n\t1\nEXCEPT ALL\n(\n\tSELECT\n\t\t2\n);\n"},
        {"select 1 except distinct select 2 except select 3 except distinct select 4 except select 5",
         "SELECT\n\t1\nEXCEPT DISTINCT\nSELECT\n\t2\nEXCEPT\nSELECT\n\t3\nEXCEPT DISTINCT\nSELECT\n\t4\nEXCEPT\nSELECT\n\t5\n;\n"},
    };

    TSetup setup;
    setup.Run(cases);
}

Y_UNIT_TEST(UnionIntersectExcept) {
    TCases cases = {
        {"select 1 union select 2 intersect select 3 except select 4",
         "SELECT\n\t1\nUNION\nSELECT\n\t2\nINTERSECT\nSELECT\n\t3\nEXCEPT\nSELECT\n\t4\n;\n"},
        {"select 1 intersect select 2 union select 3 except select 4",
         "SELECT\n\t1\nINTERSECT\nSELECT\n\t2\nUNION\nSELECT\n\t3\nEXCEPT\nSELECT\n\t4\n;\n"},
    };

    TSetup setup;
    setup.Run(cases);
}

Y_UNIT_TEST(Comment) {
    TCases cases = {
        {"/*\nmulti\nline\ncomment\n*/\npragma foo = \"true\";\npragma bar = \"1\"",
         "/*\nmulti\nline\ncomment\n*/\nPRAGMA foo = 'true';\nPRAGMA bar = '1';\n"},
    };

    TSetup setup;
    setup.Run(cases);
}

Y_UNIT_TEST(CommentAfterListItem) {
    TSetup().Run(TCases{
        {
            TrimIndent(R"sql(
                SELECT
                    AsList(
                        1
                        /*a*/
                        /*b*/
                        /*c*/
                    )
                ;

            )sql"),
            TrimIndent(R"sql(
                SELECT
                    AsList(
                        1 /*a*/
                        /*b*/
                        /*c*/
                    )
                ;

            )sql"),
        },
    });
}

Y_UNIT_TEST(CommentAfterLastSelect) {
    TCases cases = {
        {"SELECT 1--comment\n",
         "SELECT\n\t1 --comment\n;\n"},
        {"SELECT 1\n\n--comment\n",
         "SELECT\n\t1\n\n--comment\n;\n"},
        {"SELECT 1\n\n--comment",
         "SELECT\n\t1\n\n--comment\n;\n"},
        {"SELECT * FROM Input /* comment */\n\n\n",
         "SELECT\n\t*\nFROM\n\tInput /* comment */\n;\n"},
        {"SELECT * FROM Input\n\n\n\n/* comment */\n\n\n",
         "SELECT\n\t*\nFROM\n\tInput\n\n/* comment */;\n"},
    };

    TSetup setup;
    setup.Run(cases);
}

Y_UNIT_TEST(CommentAfterLastStatement) {
    TCases cases = {
        {
            TrimIndent(R"sql(
                SELECT
                    1
                ;

                -- x

                -- y
            )sql"),
            TrimIndent(R"sql(
                SELECT
                    1
                ;
                -- x

                -- y

            )sql"),
        },
    };

    TSetup setup;
    setup.Run(cases);
}

Y_UNIT_TEST(WindowFunctionInsideExpr) {
    TCases cases = {
        {"SELECT CAST(ROW_NUMBER() OVER () AS String) AS x,\nFROM Input;",
         "SELECT\n\tCAST(ROW_NUMBER() OVER () AS String) AS x,\nFROM\n\tInput\n;\n"},
        {"SELECT CAST(ROW_NUMBER() OVER (PARTITION BY key) AS String) AS x,\nFROM Input;",
         "SELECT\n\tCAST(\n\t\tROW_NUMBER() OVER (\n\t\t\tPARTITION BY\n\t\t\t\tkey\n\t\t) AS String\n\t) AS x,\nFROM\n\tInput\n;\n"},
        {"SELECT CAST(ROW_NUMBER() OVER (users) AS String) AS x,\nFROM Input;",
         "SELECT\n\tCAST(\n\t\tROW_NUMBER() OVER (\n\t\t\tusers\n\t\t) AS String\n\t) AS x,\nFROM\n\tInput\n;\n"},
    };

    TSetup setup;
    setup.Run(cases);
}

Y_UNIT_TEST(ExistsExpr) {
    TCases cases = {
        {"SELECT EXISTS (SELECT 1);",
         "SELECT\n\tEXISTS (\n\t\tSELECT\n\t\t\t1\n\t)\n;\n"},
        {"SELECT CAST(EXISTS(SELECT 1) AS Int) AS x,\nFROM Input;",
         "SELECT\n\tCAST(\n\t\tEXISTS (\n\t\t\tSELECT\n\t\t\t\t1\n\t\t) AS Int\n\t) AS x,\nFROM\n\tInput\n;\n"},
    };

    TSetup setup;
    setup.Run(cases);
}

Y_UNIT_TEST(LambdaInsideExpr) {
    TCases cases = {
        {"SELECT ListMap(AsList(1,2),($x)->{return $x+1});",
         "SELECT\n\tListMap(\n\t\tAsList(1, 2), ($x) -> {\n\t\t\tRETURN $x + 1;\n\t\t}\n\t)\n;\n"},
    };

    TSetup setup;
    setup.Run(cases);
}

Y_UNIT_TEST(CaseExpr) {
    TCases cases = {
        {"SELECT CASE WHEN 1 == 2 THEN 3 WHEN 4 == 5 THEN 6 WHEN 7 == 8 THEN 9 ELSE 10 END;",
         "SELECT\n\tCASE\n\t\tWHEN 1 == 2 THEN 3\n\t\tWHEN 4 == 5 THEN 6\n\t\tWHEN 7 == 8 THEN 9\n\t\tELSE 10\n\tEND\n;\n"},
        {"SELECT CAST(CASE WHEN 1 == 2 THEN 3 WHEN 4 == 5 THEN 6 ELSE 10 END AS String);",
         "SELECT\n\tCAST(\n\t\tCASE\n\t\t\tWHEN 1 == 2 THEN 3\n\t\t\tWHEN 4 == 5 THEN 6\n\t\t\tELSE 10\n\t\tEND AS String\n\t)\n;\n"},
        {"SELECT CASE x WHEN 1 THEN 2 WHEN 3 THEN 4 WHEN 5 THEN 6 ELSE 10 END;",
         "SELECT\n\tCASE x\n\t\tWHEN 1 THEN 2\n\t\tWHEN 3 THEN 4\n\t\tWHEN 5 THEN 6\n\t\tELSE 10\n\tEND\n;\n"},
    };

    TSetup setup;
    setup.Run(cases);
}

Y_UNIT_TEST(MultiTokenOperations) {
    TCases cases = {
        {"$x = 1 >>| 2;",
         "$x = 1 >>| 2;\n"},
        {"$x = 1 >> 2;",
         "$x = 1 >> 2;\n"},
        {"$x = 1 ?? 2;",
         "$x = 1 ?? 2;\n"},
        {"$x = 1 >  /*comment*/  >  /*comment*/  | 2;",
         "$x = 1 > /*comment*/> /*comment*/| 2;\n"},
    };

    TSetup setup;
    setup.Run(cases);
}

Y_UNIT_TEST(OperatorNewlines) {
    TCases cases = {
        {"$x = TRUE\nOR\nFALSE;",
         "$x = TRUE\n\tOR\n\tFALSE;\n"},
        {"$x = TRUE OR\nFALSE;",
         "$x = TRUE\n\tOR FALSE;\n"},
        {"$x = TRUE\nOR FALSE;",
         "$x = TRUE\n\tOR FALSE;\n"},
        {"$x = 1+\n2*\n3;",
         "$x = 1\n\t+ 2\n\t* 3;\n"},
        {"$x = 1\n+\n2\n*3\n*5\n+\n4;",
         "$x = 1\n\t+\n\t2\n\t* 3\n\t* 5\n\t+\n\t4;\n"},
        {"$x = 1\n+2+3+4\n+5+6+7+\n\n8+9+10;",
         "$x = 1\n\t+ 2 + 3 + 4\n\t+ 5 + 6 + 7\n\t+ 8 + 9 + 10;\n"},
        {"$x = TRUE\nAND\nTRUE OR\nFALSE\nAND TRUE\nOR FALSE\nAND TRUE\nOR FALSE;",
         "$x = TRUE\n\tAND\n\tTRUE\n\tOR FALSE\n\tAND TRUE\n\tOR FALSE\n\tAND TRUE\n\tOR FALSE;\n"},
        {"$x = 1 -- comment\n+ 2;",
         "$x = 1 -- comment\n\t+ 2;\n"},
        {"$x = 1 -- comment\n+ -- comment\n2;",
         "$x = 1 -- comment\n\t+ -- comment\n\t2;\n"},
        {"$x = 1 + -- comment\n2;",
         "$x = 1\n\t+ -- comment\n\t2;\n"},
        {"$x = 1\n>\n>\n|\n2;",
         "$x = 1\n\t>>|\n\t2;\n"},
        {"$x = 1\n?? 2 ??\n3\n??\n4 +\n5\n*\n6 +\n7 ??\n8;",
         "$x = 1 ??\n\t2 ??\n\t3\n\t??\n\t4\n\t+ 5\n\t*\n\t6\n\t+ 7 ??\n\t8;\n"},
        {"select 1 ??\n2 ?? 3,\n4;",
         "SELECT\n\t1 ??\n\t\t2 ?? 3,\n\t4\n;\n"},
        {"select 1\n?? 2 ?? 3,\n4;",
         "SELECT\n\t1 ??\n\t\t2 ?? 3,\n\t4\n;\n"},
        {"select 1\n?? 2 ??\n3 ?? 4,\n5;",
         "SELECT\n\t1 ??\n\t\t2 ??\n\t\t3 ?? 4,\n\t5\n;\n"},
        {"select 1\n?? 2 ?? 3 ??\n4 ?? 5,\n6;",
         "SELECT\n\t1 ??\n\t\t2 ?? 3 ??\n\t\t4 ?? 5,\n\t6\n;\n"},
    };

    TSetup setup;
    setup.Run(cases);
}

Y_UNIT_TEST(ObfuscateSelect) {
    TCases cases = {
        {"select 1;",
         "SELECT\n\t0\n;\n"},
        {"select true;",
         "SELECT\n\tFALSE\n;\n"},
        {"select 'foo';",
         "SELECT\n\t'str'\n;\n"},
        {"select 3.0;",
         "SELECT\n\t0.0\n;\n"},
        {"select col;",
         "SELECT\n\tid\n;\n"},
        {"select * from tab;",
         "SELECT\n\t*\nFROM\n\tid\n;\n"},
        {"select cast(col as int32);",
         "SELECT\n\tCAST(id AS int32)\n;\n"},
        {"select func(col);",
         "SELECT\n\tfunc(id)\n;\n"},
        {"select mod::func(col);",
         "SELECT\n\tmod::func(id)\n;\n"},
        {"declare $a as int32;",
         "DECLARE $id AS int32;\n"},
        {"select * from `logs/of/bob` where pwd='foo';",
         "SELECT\n\t*\nFROM\n\tid\nWHERE\n\tid == 'str'\n;\n"},
        {"select $f();",
         "SELECT\n\t$id()\n;\n"},
    };

    TSetup setup;
    setup.Run(cases, NSQLFormat::EFormatMode::Obfuscate);
}

Y_UNIT_TEST(ObfuscatePragma) {
    TCases cases = {
        {"pragma a=1",
         "PRAGMA id = 0;\n"},
        {"pragma a='foo';",
         "PRAGMA id = 'str';\n"},
        {"pragma a=true;",
         "PRAGMA id = FALSE;\n"},
        {"pragma a=$foo;",
         "PRAGMA id = $id;\n"},
        {"pragma a=foo;",
         "PRAGMA id = id;\n"},
    };

    TSetup setup;
    setup.Run(cases, NSQLFormat::EFormatMode::Obfuscate);
}

Y_UNIT_TEST(CreateView) {
    TCases cases = {{"creAte vIEw TheView As SELect 1",
                     "CREATE VIEW TheView AS\nSELECT\n\t1\n;\n"},
                    {"creAte vIEw If Not ExIsTs TheView As SELect 1",
                     "CREATE VIEW IF NOT EXISTS TheView AS\nSELECT\n\t1\n;\n"},
                    {"creAte vIEw TheView wiTh (option = tRuE) As SELect 1",
                     "CREATE VIEW TheView WITH (option = TRUE) AS\nSELECT\n\t1\n;\n"}};

    TSetup setup;
    setup.Run(cases);
}

Y_UNIT_TEST(DropView) {
    TCases cases = {{"dRop viEW theVIEW",
                     "DROP VIEW theVIEW;\n"},
                    {"dRop viEW iF EXistS theVIEW",
                     "DROP VIEW IF EXISTS theVIEW;\n"}};

    TSetup setup;
    setup.Run(cases);
}

Y_UNIT_TEST(ResourcePoolOperations) {
    TCases cases = {
        {"creAte reSourCe poOl naMe With (a = \"b\")",
         "CREATE RESOURCE POOL naMe WITH (a = 'b');\n"},
        {R"(create resource pool eds with (a="a",b="b",c = true))",
         "CREATE RESOURCE POOL eds WITH (\n\ta = 'a',\n\tb = 'b',\n\tc = TRUE\n);\n"},
        {"alTer reSOurcE poOl naMe resEt (b, c), seT (x=y, z=false)",
         "ALTER RESOURCE POOL naMe\n\tRESET (b, c),\n\tSET (x = y, z = FALSE)\n;\n"},
        {"alter resource pool eds reset (a), set (x=y)",
         "ALTER RESOURCE POOL eds\n\tRESET (a),\n\tSET (x = y)\n;\n"},
        {"dRop reSourCe poOl naMe",
         "DROP RESOURCE POOL naMe;\n"},
    };

    TSetup setup;
    setup.Run(cases);
}

Y_UNIT_TEST(BackupCollectionOperations) {
    TCases cases = {
        {"creAte  BackuP colLection `-naMe` wIth (a = \"b\")",
         "CREATE BACKUP COLLECTION `-naMe` WITH (a = 'b');\n"},
        {"creAte  BackuP colLection `-naMe`     DATabase wIth (a = 'b')",
         "CREATE BACKUP COLLECTION `-naMe` DATABASE WITH (a = 'b');\n"},
        {"creAte  BackuP colLection    `-naMe`   (   tabLe      `tbl1`      , TablE `tbl2`) wIth (a = \"b\")",
         "CREATE BACKUP COLLECTION `-naMe` (TABLE `tbl1`, TABLE `tbl2`) WITH (a = 'b');\n"},
        {"alTer bACKuP coLLECTION naMe resEt (b, c), seT (x=y, z=false)",
         "ALTER BACKUP COLLECTION naMe\n\tRESET (b, c),\n\tSET (x = y, z = FALSE)\n;\n"},
        {"alTer bACKuP coLLECTION naMe aDD         DATAbase",
         "ALTER BACKUP COLLECTION naMe\n\tADD DATABASE\n;\n"},
        {"alTer bACKuP coLLECTION naMe DRoP    \n\n    DaTAbase",
         "ALTER BACKUP COLLECTION naMe\n\tDROP DATABASE\n;\n"},
        {"alTer bACKuP coLLECTION naMe add    \n\n    tablE\n\tsometable,drOp TABle `other`",
         "ALTER BACKUP COLLECTION naMe\n\tADD TABLE sometable,\n\tDROP TABLE `other`\n;\n"},
        {"DROP backup collectiOn       `/some/path`",
         "DROP BACKUP COLLECTION `/some/path`;\n"},
    };

    TSetup setup;
    setup.Run(cases);
}

Y_UNIT_TEST(Analyze) {
    TCases cases = {
        {"analyze table (col1, col2, col3)",
         "ANALYZE table (col1, col2, col3);\n"},
        {"analyze table",
         "ANALYZE table;\n"},
        {"analyze table (col1,col2) sample 0.05",
         "ANALYZE table (col1, col2) SAMPLE 0.05;\n"},
        {"analyze table sample 1",
         "ANALYZE table SAMPLE 1;\n"},
        {"analyze table sample (0.1/2)",
         "ANALYZE table SAMPLE (0.1 / 2);\n"},
        {"analyze table sample $rate",
         "ANALYZE table SAMPLE $rate;\n"}};

    TSetup setup;
    setup.Run(cases);
}

Y_UNIT_TEST(ChecksumTable) {
    TCases cases = {
        {"checkSUM table my_table", "CHECKSUM TABLE my_table;\n"},
        {"checksum table plato.`some/path` with(ALGORITHM=\"Sha256\")",
         "CHECKSUM TABLE plato.`some/path` WITH (ALGORITHM = 'Sha256');\n"},
        {"checksum table $table with (algorithm='CityHash128',)",
         "CHECKSUM TABLE $table WITH (algorithm = 'CityHash128',\n);\n"},
    };

    TSetup setup;
    setup.Run(cases);
}

Y_UNIT_TEST(ResourcePoolClassifierOperations) {
    TCases cases = {
        {"creAte reSourCe poOl ClaSsiFIer naMe With (a = \"b\")",
         "CREATE RESOURCE POOL CLASSIFIER naMe WITH (a = 'b');\n"},
        {R"(create resource pool classifier eds with (a="a",b="b",c = true))",
         "CREATE RESOURCE POOL CLASSIFIER eds WITH (\n\ta = 'a',\n\tb = 'b',\n\tc = TRUE\n);\n"},
        {"alTer reSOurcE poOl ClaSsiFIer naMe resEt (b, c), seT (x=y, z=false)",
         "ALTER RESOURCE POOL CLASSIFIER naMe\n\tRESET (b, c),\n\tSET (x = y, z = FALSE)\n;\n"},
        {"alter resource pool classifier eds reset (a), set (x=y)",
         "ALTER RESOURCE POOL CLASSIFIER eds\n\tRESET (a),\n\tSET (x = y)\n;\n"},
        {"dRop reSourCe poOl ClaSsiFIer naMe",
         "DROP RESOURCE POOL CLASSIFIER naMe;\n"},
    };

    TSetup setup;
    setup.Run(cases);
}

Y_UNIT_TEST(Backup) {
    TCases cases = {
        {"\tBaCKup\n\n TestCollection      incremENTAl",
         "BACKUP TestCollection INCREMENTAL;\n"},
    };

    TSetup setup;
    setup.Run(cases);
}

Y_UNIT_TEST(Restore) {
    TCases cases = {
        {"resToRe\n\n\n TestCollection       aT\n  \t \n     '2024-06-16_20-14-02'",
         "RESTORE TestCollection AT '2024-06-16_20-14-02';\n"},
    };

    TSetup setup;
    setup.Run(cases);
}

Y_UNIT_TEST(AnsiLexer) {
    TCases cases = {
        {R"(select 'a', "a" from (select 1 as "a"))",
         "SELECT\n\t'a',\n\t\"a\"\nFROM (\n\tSELECT\n\t\t1 AS \"a\"\n);\n"},
    };

    TSetup setup(/* ansiLexer = */ true);
    setup.Run(cases);
}

Y_UNIT_TEST(ValueConstructor) {
    TCases cases = {
        {"select Enum('a', Enum<'a','b'>)",
         "SELECT\n\tEnum('a', Enum<'a', 'b'>)\n;\n"},
        {"select Variant(true, '0', Variant<bool>)",
         "SELECT\n\tVariant(TRUE, '0', Variant<bool>)\n;\n"},
        {"select Callable(Callable<(Int32)->Int32>,($x)->($x))(0)",
         "SELECT\n\tCallable(Callable<(Int32) -> Int32>, ($x) -> ($x))(0)\n;\n"},
    };

    TSetup setup;
    setup.Run(cases);
}

Y_UNIT_TEST(CreateStreamingQuery) {
    TCases cases = {{"creAte sTReaMing qUErY TheQuery As dO BeGin ;;\n\nInSeRT iNTo TheTable SELect 1;; eNd Do",
                     "CREATE STREAMING QUERY TheQuery AS DO BEGIN\nINSERT INTO TheTable\nSELECT\n\t1\n;\nEND DO;\n"},
                    {"creAte sTReaMing qUErY If Not ExIsTs TheQuery As dO BeGin ;;\n\nInSeRT iNTo TheTable SELect 1;; eNd Do",
                     "CREATE STREAMING QUERY IF NOT EXISTS TheQuery AS DO BEGIN\nINSERT INTO TheTable\nSELECT\n\t1\n;\nEND DO;\n"},
                    {"creAte oR ReplAce sTReaMing qUErY TheQuery As dO BeGin ;;\n\nInSeRT iNTo TheTable SELect 1;; eNd Do",
                     "CREATE OR REPLACE STREAMING QUERY TheQuery AS DO BEGIN\nINSERT INTO TheTable\nSELECT\n\t1\n;\nEND DO;\n"}};

    TSetup setup;
    setup.Run(cases);
}

Y_UNIT_TEST(CreateStreamingQuerySettingExpressions) {
    TCases cases = {
        {TrimIndent(R"sql(
            use plato;
            $pool="my_"||"pool";
            create streaming query MyQuery with (RUN=not true,RESOURCE_POOL=$pool,READ_FROM=CurrentUtcTimestamp( ))
            as do begin
                use plato;
                insert into Output select * from Input;
            end do;
        )sql"),
         TrimIndent(R"sql(
            USE plato;

            $pool = 'my_' || 'pool';

            CREATE STREAMING QUERY MyQuery WITH (
                RUN = NOT TRUE,
                RESOURCE_POOL = $pool,
                READ_FROM = CurrentUtcTimestamp()
            ) AS DO BEGIN
            USE plato;

            INSERT INTO Output
            SELECT
                *
            FROM
                Input
            ;
            END DO;

        )sql")},
    };

    TSetup setup;
    setup.Run(cases);
}

Y_UNIT_TEST(AlterStreamingQuery) {
    TCases cases = {{"aLTer sTReaMing qUErY TheQuery As dO BeGin ;;\n\nInSeRT iNTo TheTable SELect 1;; eNd Do",
                     "ALTER STREAMING QUERY TheQuery AS DO BEGIN\nINSERT INTO TheTable\nSELECT\n\t1\n;\nEND DO;\n"},
                    {"aLTer sTReaMing qUErY If ExIsTs TheQuery As dO BeGin ;;\n\nInSeRT iNTo TheTable SELect 1;; eNd Do",
                     "ALTER STREAMING QUERY IF EXISTS TheQuery AS DO BEGIN\nINSERT INTO TheTable\nSELECT\n\t1\n;\nEND DO;\n"}};

    TSetup setup;
    setup.Run(cases);
}

Y_UNIT_TEST(AlterStreamingQuerySettingExpressions) {
    TCases cases = {
        {TrimIndent(R"sql(
            alter streaming query MyQuery set (
                RUN=not true,RESOURCE_POOL="my_"||"pool",
                READ_FROM=Unwrap(CurrentUtcTimestamp( )+Interval("PT1S"))
            );
        )sql"),
         TrimIndent(R"sql(
            ALTER STREAMING QUERY MyQuery SET (
                RUN = NOT TRUE,
                RESOURCE_POOL = 'my_' || 'pool',
                READ_FROM = Unwrap(CurrentUtcTimestamp() + Interval('PT1S'))
            );

        )sql")},
        {TrimIndent(R"sql(
            use plato;
            $pool="my_"||"pool";
            alter streaming query MyQuery set (RUN=not true,RESOURCE_POOL=$pool,READ_FROM=CurrentUtcTimestamp( ))
            as do begin
                use plato;
                insert into Output select * from Input;
            end do;
        )sql"),
         TrimIndent(R"sql(
            USE plato;

            $pool = 'my_' || 'pool';

            ALTER STREAMING QUERY MyQuery SET (
                RUN = NOT TRUE,
                RESOURCE_POOL = $pool,
                READ_FROM = CurrentUtcTimestamp()
            ) AS DO BEGIN
            USE plato;

            INSERT INTO Output
            SELECT
                *
            FROM
                Input
            ;
            END DO;

        )sql")},
    };

    TSetup setup;
    setup.Run(cases);
}

Y_UNIT_TEST(DropStreamingQuery) {
    TCases cases = {{"dRop sTReaMing qUErY TheQuery",
                     "DROP STREAMING QUERY TheQuery;\n"},
                    {"dRop sTReaMing qUErY If ExIsTs TheQuery",
                     "DROP STREAMING QUERY IF EXISTS TheQuery;\n"}};

    TSetup setup;
    setup.Run(cases);
}

Y_UNIT_TEST(NamedNodeNewLine) {
    TCases cases = {
        {
            TrimIndent(R"sql(
                DEFINE SUBQUERY $x() AS
                    $a = SELECT 1;
                    $b = SELECT $a;
                    SELECT $b;
                END DEFINE;
            )sql"),
            TrimIndent(R"sql(
                DEFINE SUBQUERY $x() AS
                    $a = (
                        SELECT
                            1
                    );

                    $b = (
                        SELECT
                            $a
                    );

                    SELECT
                        $b
                    ;
                END DEFINE;

            )sql"),
        },
    };

    TSetup setup;
    setup.Run(cases);
}

Y_UNIT_TEST(NamedNodeCommentAndBraces) {
    TSetup().Run(TCases{
        {
            TrimIndent(R"sql(
                $x = -- a
                    SELECT 1;
            )sql"),
            TrimIndent(R"sql(
                $x = -- a
                (
                    SELECT
                        1
                );

            )sql"),
        },
        {
            TrimIndent(R"sql(
                $x=-- a
                (SELECT 1);
            )sql"),
            TrimIndent(R"sql(
                $x = -- a
                (
                    SELECT
                        1
                );

            )sql"),
        },
        {
            TrimIndent(R"sql(
                $x = /*a*/ (
                    SELECT
                        1
                );
            )sql"),
            TrimIndent(R"sql(
                $x = /*a*/ (
                    SELECT
                        1
                );

            )sql"),
        },
        {
            TrimIndent(R"sql(
                $x=/*a
                */(SELECT 1);
            )sql"),
            TrimIndent(R"sql(
                $x = /*a
                */
                (
                    SELECT
                        1
                );

            )sql"),
        },
        {
            TrimIndent(R"sql(
                $x=(-- a
                SELECT 1);
            )sql"),
            TrimIndent(R"sql(
                $x = ( -- a
                    SELECT
                        1
                );

            )sql"),
        },
    });
}

Y_UNIT_TEST(InlineSubquery) {
    TString input = TrimIndent(R"sql(
        SELECT (SELECT 1);
        SELECT (SELECT * FROM t WHERE p);
        SELECT * FROM t WHERE x > (SELECT 1);
    )sql");

    TString expected = TrimIndent(R"sql(
        SELECT
            (
                SELECT
                    1
            )
        ;

        SELECT
            (
                SELECT
                    *
                FROM
                    t
                WHERE
                    p
            )
        ;

        SELECT
            *
        FROM
            t
        WHERE
            x > (
                SELECT
                    1
            )
        ;

    )sql");

    TCases cases = {
        {input, expected},
    };

    TSetup setup;
    setup.Run(cases);
}

Y_UNIT_TEST(PgSyntax) {
    TCases cases = {
        {
            TrimIndent(R"sql(
                --!syntax_pg
                SELECT
                    convert_from(a, 'UTF8')
                FROM
                    plato.x
                WHERE
                    convert_from(b, 'UTF8') !~ '^[0-9]+$';
            )sql"),
            TrimIndent(R"sql(
                --!syntax_pg
                SELECT
                    convert_from(a, 'UTF8')
                FROM
                    plato.x
                WHERE
                    convert_from(b, 'UTF8') !~ '^[0-9]+$';
            )sql"),
        },
    };

    TSetup setup;
    setup.Run(cases);
}

Y_UNIT_TEST(WithCTE) {
    TCases cases = {
        {
            TrimIndent(R"sql(
                WITH x AS (SELECT 1) SELECT 1;
            )sql"),
            TrimIndent(R"sql(
                WITH x AS (
                    SELECT
                        1
                )
                SELECT
                    1
                ;

            )sql"),
        },
        {
            TrimIndent(R"sql(
                WITH x (a) AS (VALUES (1)) SELECT 1;
            )sql"),
            TrimIndent(R"sql(
                WITH x (a) AS (
                    VALUES
                        (1)
                )
                SELECT
                    1
                ;

            )sql"),
        },
        {
            TrimIndent(R"sql(
                WITH x AS (SELECT 1), y AS (SELECT 1) SELECT 1;
            )sql"),
            TrimIndent(R"sql(
                WITH
                    x AS (
                        SELECT
                            1
                    ),
                    y AS (
                        SELECT
                            1
                    )
                SELECT
                    1
                ;

            )sql"),
        },
        {
            TrimIndent(R"sql(
                WITH x(a, b) AS (SELECT 1), SELECT 1;
            )sql"),
            TrimIndent(R"sql(
                WITH x (a, b) AS (
                    SELECT
                        1
                ),
                SELECT
                    1
                ;

            )sql"),
        },
        {
            TrimIndent(R"sql(
                WITH RECURSIVE x(a, b) AS (SELECT 1), y(a, b) AS (SELECT 1), SELECT 1;
            )sql"),
            TrimIndent(R"sql(
                WITH
                    RECURSIVE x (a, b) AS (
                        SELECT
                            1
                    ),
                    y (a, b) AS (
                        SELECT
                            1
                    ),
                SELECT
                    1
                ;

            )sql"),
        },
        {
            TrimIndent(R"sql(
                $x = (WITH x AS (SELECT 1) SELECT 1);
            )sql"),
            TrimIndent(R"sql(
                $x = (
                    WITH x AS (
                        SELECT
                            1
                    )
                    SELECT
                        1
                );

            )sql"),
        },
        {
            TrimIndent(R"sql(
                SELECT (WITH x AS (SELECT 1) SELECT 1);
            )sql"),
            TrimIndent(R"sql(
                SELECT
                    (
                        WITH x AS (
                            SELECT
                                1
                        )
                        SELECT
                            1
                    )
                ;

            )sql"),
        },
        {
            TrimIndent(R"sql(
                INSERT INTO x
                WITH a AS (SELECT 1 AS b)
                SELECT * FROM a;
            )sql"),
            TrimIndent(R"sql(
                INSERT INTO x
                WITH a AS (
                    SELECT
                        1 AS b
                )
                SELECT
                    *
                FROM
                    a
                ;

            )sql"),
        },
    };

    TSetup setup;
    setup.Run(cases);
}

// NOLINTEND(misc-definitions-in-headers)
