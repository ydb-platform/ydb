import pytest
import json

from build.plugins.lib.nots.package_manager.lockfile import Lockfile, PnpmLockfileHelper
from build.plugins.lib.nots.package_manager import lockfile as lockfile_module
from build.plugins.lib.nots.package_manager.package_manager import PackageManager


@pytest.mark.parametrize(
    "lockfile_section",
    [
        {"importers": {".": {"dependencies": {"pkg": {"specifier": "link:../pkg"}}}}},
        {"importers": {".": {"dependencies": {"pkg": {"specifier": "workspace:../pkg", "version": "link:../pkg"}}}}},
        {"snapshots": {"pkg@1.2.3": {"optionalDependencies": {"peer": "link:../peer"}}}},
        {"snapshots": {"pkg@1.2.3(peer@link:../peer)": {}}},
        {"packages": {"@scope/pkg@link:../pkg": {}}},
    ],
)
def test_lockfile_rejects_link_dependencies(tmp_path, lockfile_section):
    path = tmp_path / "pnpm-lock.yaml"
    path.write_text(json.dumps({"lockfileVersion": "9.0", **lockfile_section}))

    with pytest.raises(ValueError, match="unsupported protocol in '.*link:") as error:
        Lockfile.load(str(path))
    assert "`ya tool nots install --lockfile-only`" in str(error.value)


def test_lockfile_accepts_workspace_dependency_resolved_to_file(tmp_path):
    path = tmp_path / "pnpm-lock.yaml"
    importer = {"dependencies": {"pkg": {"specifier": "workspace:../pkg", "version": "file:../pkg"}}}
    path.write_text(json.dumps({"lockfileVersion": "9.0", "importers": {".": importer}}))

    assert Lockfile.load(str(path)).get_importers() == {".": importer}


def test_local_peers_include_transitive_and_overridden_directories(tmp_path):
    project = tmp_path / "app"
    project.mkdir()
    (project / "package.json").write_text('{"dependencies": {"direct": "workspace:../direct"}}')
    (project / "pnpm-lock.yaml").write_text(
        """lockfileVersion: '9.0'
overrides: {indirect: 'file:../replacement'}
importers:
  .:
    dependencies:
      direct: {specifier: 'workspace:../direct', version: 'file:../direct'}
packages:
  direct@file:../direct: {resolution: {type: directory, directory: ../direct}}
  indirect@file:../replacement: {resolution: {type: directory, directory: ../replacement}}
  other@1.0.0: {resolution: {integrity: sha512-test}}
snapshots:
  direct@file:../direct:
    dependencies: {indirect: 'file:../replacement'}
"""
    )

    assert PackageManager(str(project), module_path="app").get_local_peers() == ["direct", "replacement"]


@pytest.mark.parametrize(("has_deps", "local_cli"), [(False, False), (True, True)])
def test_prepare_deps_validates_existing_lockfile_without_fetching_tarballs(tmp_path, has_deps, local_cli):
    sources = tmp_path / "project"
    sources.mkdir()
    (sources / "pnpm-lock.yaml").write_text(
        'lockfileVersion: "9.0"\noverrides:\n  dep: link:../dep\n'
    )
    pm = PackageManager(str(sources), module_path="project")

    with pytest.raises(ValueError, match="pnpm-lock.yaml: overrides.dep .*link:") as error:
        pm.calc_prepare_deps_inouts_and_resources("__tarballs__", has_deps, local_cli)
    if not has_deps:
        assert (
            "If the project has no dependencies or overrides, remove the stale pnpm-lock.yaml." in str(error.value)
        )


@pytest.mark.parametrize("version", ["9.0", 9.0])
def test_lockfile_read_v9(tmp_path, version):
    path = tmp_path / "pnpm-lock.yaml"
    data = {"lockfileVersion": version, "importers": {".": {}}}
    path.write_text(json.dumps(data))
    lf = Lockfile.load(str(path))
    assert lf.data == {"lockfileVersion": "9.0", "importers": {".": {}}}


@pytest.mark.parametrize("version", ["6.0", "8.0", "9.1", "10.0", 0, None])
def test_lockfile_rejects_unsupported_version(tmp_path, version):
    path = tmp_path / "pnpm-lock.yaml"
    path.write_text(json.dumps({"lockfileVersion": version}))
    with pytest.raises(ValueError) as exc:
        Lockfile.load(str(path))
    assert str(path) in str(exc.value)
    assert f"lockfileVersion: {version}" in str(exc.value)
    assert "Only lockfileVersion 9.0 is supported" in str(exc.value)
    assert "ya tool nots --clean update-lockfile" in str(exc.value)


@pytest.mark.parametrize("data", [[], {"packages": {}}, "some text"])
def test_lockfile_rejects_missing_version(tmp_path, data):
    path = tmp_path / "pnpm-lock.yaml"
    path.write_text(json.dumps(data))
    with pytest.raises(ValueError, match="lockfileVersion: <no-version>"):
        Lockfile.load(str(path))


@pytest.mark.parametrize(
    "snapshot, package_id",
    [
        ("pkg@1.2.3", "pkg@1.2.3"),
        ("@scope/pkg@1.2.3", "@scope/pkg@1.2.3"),
        ("pkg@1.2.3(peer@4.5.6)", "pkg@1.2.3"),
        ("@scope/pkg@1.2.3(@peer/a@2.0.0)(b@3.0.0(@peer/nested@4.0.0))", "@scope/pkg@1.2.3"),
    ],
)
def test_v9_package_ids_keep_peer_contexts_separate(snapshot, package_id):
    assert PnpmLockfileHelper.package_id_from_snapshot_id(snapshot) == package_id


def test_get_importers_does_not_convert_legacy_root_dependencies():
    lf = Lockfile("/pnpm-lock.yaml")
    lf.data = {"lockfileVersion": "9.0", "dependencies": {"pkg": "1.0.0"}, "specifiers": {"pkg": "^1"}}
    assert lf.get_importers() == {}


def test_lockfile_get_packages_meta_ok():
    lf = Lockfile(path="/pnpm-lock.yaml")
    lf.data = {
        "packages": {
            "@babel/cli@7.6.2": {
                "resolution": {
                    "integrity": "sha512-JDZ+T/br9pPfT2lmAMJypJDTTTHM9ePD/ED10TRjRzJVdEVy+JB3iRlhzYmTt5YkNgHvxWGlUVnLtdv6ruiDrQ==",
                    "tarball": "@babel%2fcli/-/cli-7.6.2.tgz?rbtorrent=cb1849da3e4947e56a8f6bde6a1ec42703ddd187",
                },
            },
        },
    }

    packages = list(lf.get_packages_meta())
    pkg = packages[0]

    assert len(packages) == 1
    assert pkg.tarball_url == "https://npm.yandex-team.ru/@babel%2fcli/-/cli-7.6.2.tgz"
    assert pkg.tarball_path == "@babel/cli/-/cli-7.6.2.tgz"
    assert pkg.integrity == "JDZ+T/br9pPfT2lmAMJypJDTTTHM9ePD/ED10TRjRzJVdEVy+JB3iRlhzYmTt5YkNgHvxWGlUVnLtdv6ruiDrQ=="
    assert pkg.integrity_algorithm == "sha512"


def test_lockfile_get_packages_meta_scoped_tarball_with_literal_slash():
    lf = Lockfile(path="/pnpm-lock.yaml")
    lf.data = {
        "packages": {
            "@types/semver@7.7.1": {
                "resolution": {
                    "integrity": "sha512-FmgJfu+MOcQ370SD0ev7EI8TlCAfKYU+B4m5T3yXc1CiRN94g/SZPtsCkk506aUDtlMnFZvasDwHHUcZUEaYuA==",
                    "tarball": "https://npm.yandex-team.ru/@types/semver/-/semver-7.7.1.tgz",
                },
            },
        },
    }

    packages = list(lf.get_packages_meta())

    assert len(packages) == 1
    assert packages[0].tarball_path == "@types/semver/-/semver-7.7.1.tgz"


def test_lockfile_get_packages_meta_scoped_tarball_with_scope_in_filename():
    lf = Lockfile(path="/pnpm-lock.yaml")
    lf.data = {
        "packages": {
            "@yandex-lego/storybook-deploy@0.2.1": {
                "resolution": {
                    "integrity": "sha512-Z21GgVKGvxWmuBSo5d6OOMqYsYJaw5AMI63uPHJDmpxxrCmRy3VDWuA7Oi3IObaPofVVWZ/BO1op5m4qjRAEgw==",
                    "tarball": "https://npm.yandex-team.ru/@yandex-lego/storybook-deploy/-/@yandex-lego/storybook-deploy-0.2.1.tgz",
                },
            },
        },
    }

    packages = list(lf.get_packages_meta())

    assert len(packages) == 1
    assert packages[0].tarball_path == "@yandex-lego/storybook-deploy/-/storybook-deploy-0.2.1.tgz"
    assert packages[0].to_uri() == (
        "https://npm.yandex-team.ru/@yandex-lego%2fstorybook-deploy/-/storybook-deploy-0.2.1.tgz"
        "#integrity=sha512-Z21GgVKGvxWmuBSo5d6OOMqYsYJaw5AMI63uPHJDmpxxrCmRy3VDWuA7Oi3IObaPofVVWZ/BO1op5m4qjRAEgw=="
    )


def test_lockfile_get_packages_skip_directory():
    lf = Lockfile(path="/pnpm-lock.yaml")
    lf.data = {
        "packages": {
            "@plus-int/auth@file:../../packages/platform/auth": {
                "resolution": {"directory": "../../packages/platform/auth", "type": "directory"}
            }
        },
    }

    assert len(list(lf.get_packages_meta())) == 0


def test_lockfile_get_packages_empty():
    lf = Lockfile(path="/pnpm-lock.yaml")
    lf.data = {}

    assert len(list(lf.get_packages_meta())) == 0


def test_package_meta_invalid_key():
    lf = Lockfile(path="/pnpm-lock.yaml")
    lf.data = {
        "packages": {
            "in/valid": {},
        },
    }

    with pytest.raises(TypeError) as e:
        list(lf.get_packages_meta())

    assert str(e.value) == "Invalid package meta for 'in/valid', missing 'resolution' key"


def test_package_meta_missing_resolution():
    lf = Lockfile(path="/pnpm-lock.yaml")
    lf.data = {
        "packages": {
            "valid@1.2.3": {},
        },
    }

    with pytest.raises(TypeError) as e:
        list(lf.get_packages_meta())

    assert str(e.value) == "Invalid package meta for 'valid@1.2.3', missing 'resolution' key"


def test_package_meta_missing_integrity_without_tarball():
    lf = Lockfile(path="/pnpm-lock.yaml")
    lf.data = {
        "packages": {
            "valid@1.2.3": {
                "resolution": {},
            },
        },
    }

    with pytest.raises(TypeError) as e:
        list(lf.get_packages_meta())

    assert str(e.value) == "Invalid package meta for 'valid@1.2.3', missing 'integrity' key"


@pytest.mark.parametrize(
    "key, path",
    [
        ("@emnapi/runtime@1.11.2", "@emnapi%2fruntime/-/runtime-1.11.2.tgz"),
        ("lodash@4.17.21", "lodash/-/lodash-4.17.21.tgz"),
        ("@scope.name/Foo_bar-baz@1.2.3", "@scope.name%2fFoo_bar-baz/-/Foo_bar-baz-1.2.3.tgz"),
        ("@scope~name/pkg!name@1.2.3", "@scope~name%2fpkg!name/-/pkg!name-1.2.3.tgz"),
        ("pkg@1.2.3-rc.1+build.2", "pkg/-/pkg-1.2.3-rc.1+build.2.tgz"),
        ("pkg@1.2.3(@scope/peer@4.5.6)", "pkg/-/pkg-1.2.3.tgz"),
    ],
)
def test_lockfile_infers_missing_tarball(key, path):
    lf = Lockfile(path="/pnpm-lock.yaml")
    lf.data = {"packages": {key: {"resolution": {"integrity": "sha512-aGFzaA=="}}}}

    (pkg,) = lf.get_packages_meta()

    assert pkg.tarball_url == "https://npm.yandex-team.ru/" + path
    assert pkg.tarball_path == path.replace("%2f", "/")
    assert pkg.to_uri() == "https://npm.yandex-team.ru/" + path + "#integrity=sha512-aGFzaA=="
    assert "tarball" not in lf.data["packages"][key]["resolution"]


@pytest.mark.parametrize(
    "explicit_tarball",
    [
        "@scope%2fother/-/archive.tgz?rbtorrent=deprecated",
        "/legacy/archive.tgz",
        "http://npm.yandex-team.ru/legacy/archive.tgz",
        "https://example.org/pkg.tgz",
        "file:./pkg.tgz",
        None,
    ],
)
def test_tarball_is_derived_from_registry_key(explicit_tarball):
    lf = Lockfile(path="/pnpm-lock.yaml")
    key = "@scope/pkg@1.2.3-rc.1+build.2"
    resolution = {"tarball": explicit_tarball, "integrity": "sha512-aGFzaA=="}
    lf.data = {"packages": {key: {"resolution": resolution}}}

    (pkg,) = lf.get_packages_meta()

    assert pkg.tarball_path == "@scope/pkg/-/pkg-1.2.3-rc.1+build.2.tgz"
    assert (
        pkg.to_uri() == "https://npm.yandex-team.ru/@scope%2fpkg/-/pkg-1.2.3-rc.1+build.2.tgz#integrity=sha512-aGFzaA=="
    )
    assert resolution["tarball"] == explicit_tarball


def test_rejects_non_registry_key_with_explicit_tarball():
    lf = Lockfile(path="/pnpm-lock.yaml")
    lf.data = {
        "packages": {
            "pkg@https://example.org/pkg.tgz": {
                "resolution": {"tarball": "legacy/pkg.tgz", "integrity": "sha512-aGFzaA=="}
            }
        }
    }

    with pytest.raises(TypeError, match="cannot infer tarball URL"):
        list(lf.get_packages_meta())


@pytest.mark.parametrize(
    "key",
    [
        "invalid",
        "pkg@file:../pkg",
        "pkg@https://example.org/pkg.tgz",
        "pkg@^1.2.3",
        ".@1.2.3",
        "..@1.2.3",
        "@scope/..@1.2.3",
    ],
)
def test_lockfile_does_not_infer_tarball_for_non_registry_keys(key):
    lf = Lockfile(path="/pnpm-lock.yaml")
    lf.data = {"packages": {key: {"resolution": {"integrity": "sha512-aGFzaA=="}}}}

    with pytest.raises(TypeError, match="cannot infer tarball URL"):
        list(lf.get_packages_meta())


@pytest.mark.parametrize("name", ["foo{}bar", "@scope/foo{}bar", "@scope{}name/foo"])
@pytest.mark.parametrize("character", ["?", "#", "%", " ", "\\", "\t", "\n", "é"])
def test_lockfile_rejects_unsafe_package_names(name, character):
    key = name.format(character) + "@1.2.3"
    lf = Lockfile(path="/pnpm-lock.yaml")
    lf.data = {"packages": {key: {"resolution": {"integrity": "sha512-aGFzaA=="}}}}

    with pytest.raises(TypeError, match="cannot infer tarball URL"):
        list(lf.get_packages_meta())
    assert "tarball" not in lf.data["packages"][key]["resolution"]


@pytest.mark.parametrize(
    "version",
    [
        "01.2.3",
        "1.02.3",
        "1.2.03",
        "1.2.3-..",
        "1.2.3-alpha..1",
        "1.2.3-.alpha",
        "1.2.3-alpha.",
        "1.2.3-01",
        "1.2.3-alpha.01",
        "1.2.3-",
        "1.2.3+",
        "1.2.3+build..2",
        "1.2.3+.build",
        "1.2.3+build.",
    ],
)
def test_lockfile_rejects_invalid_fixed_semver(version):
    key = "pkg@" + version
    lf = Lockfile(path="/pnpm-lock.yaml")
    lf.data = {"packages": {key: {"resolution": {"integrity": "sha512-aGFzaA=="}}}}

    with pytest.raises(TypeError, match="cannot infer tarball URL"):
        list(lf.get_packages_meta())
    assert "tarball" not in lf.data["packages"][key]["resolution"]


@pytest.mark.parametrize(
    "version",
    ["0.0.0", "1.2.3-0", "1.2.3-alpha.0", "1.2.3-01a", "1.2.3-x-y-z.--", "1.2.3+build.001", "1.2.3-0.alpha+001.sha-2"],
)
def test_lockfile_infers_tarball_for_valid_fixed_semver(version):
    key = "pkg@" + version
    lf = Lockfile(path="/pnpm-lock.yaml")
    lf.data = {"packages": {key: {"resolution": {"integrity": "sha512-aGFzaA=="}}}}

    (pkg,) = lf.get_packages_meta()

    assert pkg.tarball_url == "https://npm.yandex-team.ru/pkg/-/pkg-" + version + ".tgz"
    assert pkg.tarball_path == "pkg/-/pkg-" + version + ".tgz"


@pytest.mark.parametrize("content", [None, "", " \n\t\n", "# no dependencies\n", "{}\n", "null\n"])
def test_lockfile_accepts_missing_or_empty_file(tmp_path, content):
    path = tmp_path / "pnpm-lock.yaml"
    if content is not None:
        path.write_text(content)

    lockfile = Lockfile.load(str(path))

    assert lockfile.data == {"lockfileVersion": "9.0"}
    assert lockfile.get_importers() == {}
    assert list(lockfile.get_packages_meta()) == []
    if content is None:
        assert not path.exists()
    else:
        assert path.read_text() == content


def test_lockfile_read_with_file_only_yaml_loader(tmp_path, monkeypatch):
    # The ymake YAML backend treats bytes/strings as filenames, unlike PyYAML.
    path = tmp_path / "pnpm-lock.yaml"
    path.write_text("lockfileVersion: '9.0'\nimporters:\n  .: {}\n")
    original_load = lockfile_module.yaml.load

    def load_file(stream, **kwargs):
        assert hasattr(stream, "read")
        assert stream.tell() == 0
        return original_load(stream, **kwargs)

    monkeypatch.setattr(lockfile_module.yaml, "load", load_file)

    assert Lockfile.load(str(path)).data == {"lockfileVersion": "9.0", "importers": {".": {}}}
