import os
import sys
from pathlib import Path
from unittest import mock

import pytest

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))


@pytest.fixture(autouse=True, scope="session")
def script_environment():
    if not getattr(sys, "is_standalone_binary", False):
        yield
        return

    import yatest.common

    node_dir = yatest.common.global_resources()["NODEJS_24_22_1_RESOURCE_GLOBAL"]
    # Scripts invoked via sys.executable should run as Python, not restart pytest.
    with mock.patch.dict(os.environ, Y_PYTHON_ENTRY_POINT=":main", PATH=node_dir + os.pathsep + os.environ["PATH"]):
        yield
