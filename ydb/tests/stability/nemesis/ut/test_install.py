from pathlib import Path

import pytest

from ydb.tests.stability.nemesis.internal.config import Settings
from ydb.tests.stability.nemesis.internal.orchestrator import install


@pytest.mark.parametrize("fail_upload", [False, True])
def test_upload_bundled_ui(tmp_path, monkeypatch, fail_upload):
    (tmp_path / "nemesis").touch()
    (tmp_path / "nemesis-agent.service.host").touch()
    uploaded = []

    def run(argv, *, log_line, host):
        if log_line == "upload static/":
            directory = Path(argv[-2])
            uploaded.append(directory)
            assert (directory / "index.html").is_file()
            assert (directory / "HostStatusItem.js").is_file()
            if fail_upload:
                raise RuntimeError("rsync failed")

    monkeypatch.setattr(install, "_run_external", run)

    def upload():
        install.upload_binary("host", Settings(static_location="static"), is_orchestrator=True, app_dir=str(tmp_path))

    if fail_upload:
        with pytest.raises(RuntimeError, match="rsync failed"):
            upload()
    else:
        upload()
    assert len(uploaded) == 1
    assert not uploaded[0].exists()


@pytest.mark.parametrize("location", ["static", "custom", "absolute"])
def test_local_ui_takes_precedence(tmp_path, location):
    directory = tmp_path / location
    directory.mkdir()
    path = str(directory) if location == "absolute" else location
    with install._static_directory(str(tmp_path), path) as resolved:
        assert Path(resolved) == directory
    assert directory.exists()


def test_missing_custom_ui_is_an_error(tmp_path):
    with pytest.raises(FileNotFoundError, match="custom"):
        with install._static_directory(str(tmp_path), "custom"):
            pytest.fail("unexpected fallback to bundled UI")
