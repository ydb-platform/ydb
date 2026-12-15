import os

from .lockfile import Lockfile
from .package_json import PackageJson
from .timeit import timeit
from .utils import (
    b_rooted,
    build_lockfile_path,
    build_pj_path,
    build_ws_config_path,
    s_rooted,
)


class PackageManagerError(RuntimeError):
    pass


class PackageManager(object):
    def __init__(
        self,
        build_root,
        build_path,
        sources_path,
        module_path=None,
        sources_root=None,
    ):
        self.module_path = build_path[len(build_root) + 1 :] if module_path is None else module_path
        self.build_path = build_path
        self.sources_path = sources_path
        self.build_root = build_root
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
        pj_path = build_pj_path(dir_path)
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
        return cls.load_lockfile(build_lockfile_path(dir_path))

    def get_local_peers_from_package_json(self, pj=None, settings=None):
        """
        Returns paths of direct workspace dependencies (source root related).
        :rtype: list of str
        """
        from .common_config import load_effective_pnpm_config, workspace_settings_paths

        if pj is None:
            pj = self.load_package_json_from_dir(self.sources_path)
        if settings is None:
            _, _, settings = load_effective_pnpm_config(pj, self.sources_root, self.sources_path)
        peers = pj.get_workspace_dep_paths(base_path=self.module_path)
        candidates = workspace_settings_paths(settings)
        candidates.extend(spec[len("file:") :] for _, spec in pj.dependencies_iter() if spec.startswith("file:"))
        for relative in candidates:
            if os.path.isabs(relative):
                continue
            source_peer = os.path.normpath(os.path.join(self.sources_path, relative))
            build_peer = os.path.normpath(os.path.join(self.build_path, relative))
            if os.path.isfile(os.path.join(source_peer, "ya.make")) or os.path.isfile(build_ws_config_path(build_peer)):
                peers.append(os.path.normpath(os.path.join(self.module_path, relative)))
        return sorted(set(peers))

    def get_workspace_package_paths(self, pj=None, settings=None):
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
        # Linked workspace packages have an importer entry but no package snapshot.
        importer = lockfile.get_importers().get(".", {})
        for section in ("dependencies", "devDependencies", "optionalDependencies", "peerDependencies"):
            for dependency in importer.get(section, {}).values():
                if not isinstance(dependency, dict):
                    continue
                specifier = dependency.get("specifier")
                version = dependency.get("version")
                if (
                    isinstance(specifier, str)
                    and specifier.startswith("workspace:")
                    and isinstance(version, str)
                    and version.startswith("link:")
                ):
                    directories.add(version.removeprefix("link:"))
        return sorted({os.path.normpath(os.path.join(self.module_path, directory)) for directory in directories})

    def _tarballs_store_path(self, pkg, store_path):
        return os.path.join(self.module_path, store_path, pkg.tarball_path)

    @timeit
    def calc_prepare_deps_inouts_and_resources(
        self,
        store_path: str,
        has_deps: bool,
        local_cli: bool,
        platform=None,
        supported_architectures=None,
    ) -> tuple[list[str], list[str], list[str]]:
        ins = [s_rooted(build_pj_path(self.module_path))]
        lockfile_path = build_lockfile_path(self.sources_path)
        has_lockfile = has_deps or os.path.exists(lockfile_path)
        if has_lockfile:
            ins.append(s_rooted(build_lockfile_path(self.module_path)))
        outs = []
        resources = []

        if has_deps and not local_cli:
            for pkg in self.extract_packages_meta_from_lockfiles(
                [lockfile_path],
                platform=platform,
                supported_architectures=supported_architectures,
            ):
                resources.append(pkg.to_uri())
                outs.append(b_rooted(self._tarballs_store_path(pkg, store_path)))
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
