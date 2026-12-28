import os

from .constants import PACKAGE_JSON_FILENAME, PNPM_LOCKFILE_FILENAME
from .lockfile import Lockfile
from .package_json import PackageJson
from .timeit import timeit


class PackageManagerError(RuntimeError):
    pass


class PackageManager(object):
    def __init__(self, sources_path, module_path, sources_root=None):
        self.module_path = module_path
        self.sources_path = sources_path
        self.sources_root = sources_path[: -len(self.module_path) - 1] if sources_root is None else sources_root

    @classmethod
    def load_package_json(cls, path):
        """
        :param path: path to package.json
        :type path: str
        :rtype: PackageJson
        """
        return PackageJson.load(path)

    @classmethod
    def load_package_json_from_dir(cls, dir_path, empty_if_missing=False):
        """
        :param dir_path: path to directory with package.json
        :type dir_path: str
        :rtype: PackageJson
        """
        pj_path = os.path.join(dir_path, PACKAGE_JSON_FILENAME)
        if empty_if_missing and not os.path.exists(pj_path):
            pj = PackageJson(pj_path)
            pj.data = {}
            return pj
        return cls.load_package_json(pj_path)

    @classmethod
    def load_lockfile(cls, path):
        """
        :param path: path to lockfile
        :type path: str
        :rtype: Lockfile
        """
        return Lockfile.load(path)

    @classmethod
    def load_lockfile_from_dir(cls, dir_path):
        """
        :param dir_path: path to directory with lockfile
        :type dir_path: str
        :rtype: Lockfile
        """
        return cls.load_lockfile(os.path.join(dir_path, PNPM_LOCKFILE_FILENAME))

    def get_local_peers(self, pj=None, settings=None):
        """Return source-root-relative paths of workspace packages from the project lockfile."""
        if pj is None:
            pj = self.load_package_json_from_dir(self.sources_path)
        if not pj.has_dependencies():
            if settings is None:
                from .common_config import load_effective_pnpm_config

                _, _, settings = load_effective_pnpm_config(pj, self.sources_root)
            if not settings.get("overrides"):
                return []
        lockfile = self.load_lockfile_from_dir(self.sources_path)
        directories = {
            resolution["directory"]
            for package in lockfile.data.get("packages", {}).values()
            if (resolution := package.get("resolution", {})).get("type") == "directory"
        }
        return sorted({os.path.normpath(os.path.join(self.module_path, directory)) for directory in directories})

    @timeit
    def calc_prepare_deps_inouts_and_resources(
        self,
        store_path: str,
        has_deps: bool,
        local_cli: bool,
        platform=None,
        supported_architectures=None,
    ) -> tuple[list[str], list[str], list[str]]:
        ins = [os.path.join("$S", self.module_path, PACKAGE_JSON_FILENAME)]
        lockfile_path = os.path.join(self.sources_path, PNPM_LOCKFILE_FILENAME)
        has_lockfile = has_deps or os.path.exists(lockfile_path)
        if has_lockfile:
            ins.append(os.path.join("$S", self.module_path, PNPM_LOCKFILE_FILENAME))
        outs = []
        resources = []

        if has_deps and not local_cli:
            for pkg in self.extract_packages_meta_from_lockfiles(
                [lockfile_path],
                platform=platform,
                supported_architectures=supported_architectures,
            ):
                resources.append(pkg.to_uri())
                outs.append(os.path.join("$B", self.module_path, store_path, pkg.tarball_path))
        elif has_lockfile:
            self.load_lockfile(lockfile_path)

        return ins, outs, resources

    @timeit
    def extract_packages_meta_from_lockfiles(self, lf_paths, platform=None, supported_architectures=None):
        """
        :type lf_paths: iterable of paths or already loaded Lockfile objects
        :rtype: iterable of LockfilePackageMeta
        """
        tarballs = set()
        errors = []

        for lf_path in lf_paths:
            try:
                lockfile = lf_path if isinstance(lf_path, Lockfile) else self.load_lockfile(lf_path)
                for pkg in lockfile.get_packages_meta(platform, supported_architectures):
                    if pkg.tarball_path not in tarballs:
                        tarballs.add(pkg.tarball_path)
                        yield pkg
            except Exception as e:
                errors.append("{}: {}".format(lf_path, e))

        if errors:
            raise PackageManagerError("Unable to process some lockfiles:\n{}".format("\n".join(errors)))
