import os

from ydb.tests.oss.ydb_sdk_import import ydb


def test_recipe_starts_without_arguments():
    with ydb.Driver(endpoint=os.environ["KQPRUN_ENDPOINT"], database="/Root") as driver:
        driver.wait(timeout=5, fail_fast=True)
        with ydb.QuerySessionPool(driver) as pool:
            result = pool.execute_with_retries("SELECT 42 AS answer")
            assert [row.answer for row in result[0].rows] == [42]
