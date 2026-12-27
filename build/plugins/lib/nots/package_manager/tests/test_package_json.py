import json

import pytest

from build.plugins.lib.nots.package_manager import PackageJson


@pytest.mark.parametrize(
    "section", ["dependencies", "devDependencies", "optionalDependencies", "peerDependencies", "pnpm"]
)
def test_package_json_rejects_link_dependencies(tmp_path, section):
    path = tmp_path / "package.json"
    dependencies = {"pkg": "link:../pkg"}
    manifest = {section: {"overrides": dependencies} if section == "pnpm" else dependencies}
    path.write_text(json.dumps(manifest))

    with pytest.raises(ValueError, match="package.json: dependency 'pkg'.*link:"):
        PackageJson.load(str(path))


@pytest.mark.parametrize("section", ["dependencies", "devDependencies", "optionalDependencies", "peerDependencies"])
def test_package_json_rejects_link_in_package_extensions(tmp_path, section):
    path = tmp_path / "package.json"
    manifest = {"pnpm": {"packageExtensions": {"parent@1": {section: {"pkg": "link:../pkg"}}}}}
    path.write_text(json.dumps(manifest))

    with pytest.raises(ValueError, match="unsupported protocol in 'link:../pkg'") as error:
        PackageJson.load(str(path))
    assert f"pnpm.packageExtensions[parent@1].{section}.pkg" in str(error.value)


def test_get_name_exist():
    pj = PackageJson("/packages/foo/package.json")
    pj.data = {
        "name": "package-name",
    }

    name = pj.get_name()

    assert name == "package-name"


def test_get_name_none():
    pj = PackageJson("/packages/foo/package.json")
    pj.data = {}

    name = pj.get_name()

    assert name == "packages-foo"


def test_get_dep_specifier():
    pj = PackageJson("/packages/foo/package.json")
    pj.data = {
        "dependencies": {
            "jestify": "0.0.1",
            "eslint": ">= 7.27.0",
        },
        "devDependencies": {
            "jest": "27.1.0",
            "eslinting": "0.0.2",
        },
    }

    jest_spec = pj.get_dep_specifier("jest")
    assert jest_spec == "27.1.0", "Got unexpected jest specifier: {}".format(jest_spec)

    eslint_spec = pj.get_dep_specifier("eslint")
    assert eslint_spec == ">= 7.27.0", "Got unexpected eslint specifier: {}".format(eslint_spec)


@pytest.mark.parametrize("indent", ["  ", "    ", "\t"])
def test_write_preserves_indent(tmp_path, indent):
    source = tmp_path / "package.json"
    data = {"name": "example", "engines": {"pnpm": "10"}}
    original = json.dumps(data, indent=indent) + "\n"
    source.write_text(original)
    package_json = PackageJson.load(str(source))
    package_json.data["engines"]["pnpm"] = "11.27.0"
    output = tmp_path / "generated.json"
    package_json.write(str(output))
    assert output.read_text() == original.replace('"10"', '"11.27.0"')
    assert source.read_text() == original


def test_read_redetects_indent(tmp_path):
    source = tmp_path / "package.json"
    package_json = PackageJson(str(source))
    for indent in ("\t", "    ", None):
        source.write_text(json.dumps({"name": "example"}, indent=indent))
        package_json.read()
        package_json.write()
        assert source.read_text() == json.dumps({"name": "example"}, indent=indent or "  ") + "\n"


@pytest.mark.parametrize(
    "flags, local, common, missing",
    [
        ({"native@1.0.0": True}, {"native@1.0.0": "npm:@fat/native@1.0.0"}, {}, []),
        ({"native@1.0.0": True}, {}, {"native@1.0.0": "npm:@fat/native@1.0.0"}, []),
        ({"native@1.0.0": False}, {}, {}, []),
        ({"native@1.0.0": True, "other@2.0.0": False}, {}, {}, ["native@1.0.0"]),
    ],
)
def test_prebuilder_requires_overrides_for_enabled_prebuilds(flags, local, common, missing):
    pj = PackageJson("/package.json")
    pj.data = {"@yatool/prebuilder": {"usePrebuild": flags}, "pnpm": {"overrides": local}}
    before = dict(common)
    valid, messages = pj.validate_prebuilds(common)
    assert valid == (not missing)
    assert messages == (
        ["These packages have addons but overrides are not set:"] + ["  - " + key for key in missing] if missing else []
    )
    assert common == before
