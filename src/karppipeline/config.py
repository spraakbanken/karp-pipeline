import copy
from dataclasses import dataclass, field
import functools
import logging
import os
from pathlib import Path
from typing import Any, Iterator, cast

from pydantic import ValidationError
from yaml import MarkedYAMLError, YAMLError
from karppipeline.common import PipelineException, Map
from karppipeline.models import PipelineConfig
from karppipeline.util import yaml

logger = logging.getLogger(__name__)

__all__ = ["ConfigHandle", "load_config", "find_configs"]


@dataclass
class ConfigHandle:
    workdir: Path
    config_dict: Map
    plugin_files: list[Path]
    parents: list[str] = field(default_factory=list)
    warnings: list[str] = field(default_factory=list)


def load_config(config_handle: ConfigHandle, ignore_validation=False) -> PipelineConfig:
    config_dict = config_handle.config_dict
    config_dict["plugin_files"] = config_handle.plugin_files
    config_dict["workdir"] = config_handle.workdir

    if ignore_validation:
        return PipelineConfig.model_construct(**config_dict)
    else:
        try:
            return PipelineConfig.model_validate(config_dict)
        except ValidationError as e:
            logger.error(str(e))
            raise PipelineException("Invalid YAML configuration file") from e


def find_configs(cli_config_path) -> list[ConfigHandle]:
    return list(_find_configs(cli_config_path))


def _read_yaml(config_path: Path | str) -> Map:
    with open(config_path) as fp:
        logger.debug(f"Reading {config_path}")
        try:
            return yaml.load(fp)
        except MarkedYAMLError as e:
            raise PipelineException(f"Could not parse YAML: {e.problem}{e.problem_mark}")
        except YAMLError:
            raise PipelineException(f"Could not parse YAML, check file: {config_path}")


def _get_main_config(cli_path: Path | None) -> Map:
    """
    Looks for the main config with these alternatives:
    1. Use --main-config <path_to_config> as a CLI option
    2. Add the environemnt variable MAIN_CONFIG pointing to this file.
    3. Create the file at or link to the file from `/etc/karp/pipeline/config.yaml`
    This precedence is the order listed here.
    The main configuration does not support the parent-key.
    """
    if not cli_path:
        env_path = os.environ.get("MAIN_CONFIG", None)
        if not env_path:
            # fall back to file path. use XDG_CONFIG_HOME if available
            base = os.environ.get("XDG_CONFIG_HOME") or os.environ.get("HOME")
            if base is not None:
                etc_path = Path(base) / ".config/karp-pipeline" / "config.yaml"
                if etc_path.exists():
                    config_path = etc_path
                else:
                    config_path = None
            else:
                config_path = None
        else:
            config_path = env_path
    else:
        config_path = cli_path

    logger.debug(f"Using main config: {config_path}")

    if config_path:
        return _read_yaml(config_path)
    return {}


def _find_configs(cli_config_path) -> Iterator[ConfigHandle]:
    """
    Find all available resource configs in $CWD or below in the hierarchy.
    Resolves parent resources by looking for the parent-setting or looking
    one level above for another config.yaml (recursively). If a config.yaml
    has root: true, the recursion stops with that configuration.

    When the final parent is resolved, all resulting configs are merged with
    the "main config". Described more in _get_main_config.
    The main configuration is optional, but useful for setups where developers or
    environments share field settings, but have different instance settings, such
    as main installation targets or paths to invoke other systems.

    In the same directory as the parents configs there may be another directory
    called "plugins". All Python files from these directories will be collected
    and loaded.

    TODO:
    - use parent_config_paths for more than debugging, which will make sure
      that the paths printed by karp-pipeline print-config-tree will be the
      ones that are used. Collect the paths and merge based on those paths later.
    """

    @functools.lru_cache
    def read_config(dir_path: Path) -> tuple[Map | None, set[Path]]:
        config_path = dir_path / "config.yaml"
        if config_path.exists():
            if (dir_path / "plugins").exists():
                plugin_paths: set[Path] = set((dir_path / "plugins/field_converter").glob("*.py"))
            else:
                plugin_paths = set()

            obj = _read_yaml(config_path)
            return obj, plugin_paths
        return None, set()

    warnings = []
    start_path = Path(os.getcwd())
    config, tmp_plugin_paths = read_config(start_path)

    plugin_paths: list[set[Path]] = []
    plugin_paths.append(tmp_plugin_paths)

    if not config:
        raise PipelineException(f"config: could not find a config in {start_path}")

    parent_configs = []
    # useful for debugging
    parent_config_paths: list[Path] = []
    path = start_path
    while config and not config.pop("root", False):
        parent_config_paths.append(path)
        parent_configs.append(config)
        plugin_paths.append(tmp_plugin_paths)
        # recusively find all parents until there is no config.yaml OR it contains root: true OR it contains parent: <path>
        if config and "parent" in config:
            # if parent is set on config, just use it and stop iterating
            path = Path(cast(str, config["parent"]))
            # set config to parent_config
            config, tmp_plugin_paths = read_config(Path(cast(str, path)).parent)
            if not config:
                raise PipelineException(f"config: could not find parent ({path})")
            plugin_paths.append(tmp_plugin_paths)
            if "parent" in config:
                warnings.append("A parent config contains `parent`-key which is not supported and will be ignored.")
            break
        path = path / ".."
        config, tmp_plugin_paths = read_config(path)
    if config:
        parent_config_paths.append(path)
        parent_configs.append(config)

    # reverse parents to make the order from parent -> child
    parent_configs = list(reversed(parent_configs))
    parent_config_paths = list(reversed(parent_config_paths))

    # the actual resource config
    target_config = parent_configs[-1]

    # again reversed to start merging with the nearest ancestor
    for parent_config in reversed(parent_configs[:-1]):
        target_config = _merge_configs(parent_config, target_config)

    # now all parents of the current dir configs, current_dir_config can still be None
    current_dir_config = target_config

    def find_children(
        path: Path, parent: Map | None, parent_config_paths, child_plugin_paths
    ) -> list[tuple[dict[str, Any], list[Path], list[str], list[set[Path]]]]:
        children = []
        warnings = []
        for dir in path.iterdir():
            if dir.is_dir():
                dir_plugin_paths = list(child_plugin_paths)
                config, tmp_plugin_paths = read_config(dir)
                if config:
                    dir_plugin_paths.append(tmp_plugin_paths)
                    if "parent" in config:
                        parent_path = Path(cast(str, config["parent"])).parent
                        if not parent_path.is_absolute():
                            parent_path = dir / parent_path
                        parent_config_paths = [parent_path]
                        other_parent, tmp_plugin_paths = read_config(parent_path)
                        if not other_parent:
                            raise PipelineException(f"config: could not find parent ({path})")
                        dir_plugin_paths.append(tmp_plugin_paths)
                        if "parent" in other_parent:
                            warnings.append(
                                "A parent config contains `parent`-key which is not supported and will be ignored."
                            )
                        new_config = _merge_configs(other_parent, config)
                    else:
                        new_config = _merge_configs(parent, config)
                    new_children = find_children(dir, new_config, parent_config_paths + [dir], dir_plugin_paths)
                    if new_children:
                        for child in new_children:
                            child[2].extend(warnings)
                            children.append(child)
                    else:
                        # insert workdir so we can find the correct place later
                        new_config["workdir"] = dir
                        children.append((new_config, parent_config_paths + [dir], warnings, dir_plugin_paths))
        return children

    children = find_children(start_path, current_dir_config, parent_config_paths, list(plugin_paths))

    if not children and current_dir_config:
        # if there were no child configs found, add the current dir as the config
        current_dir_config["workdir"] = start_path
        children.append((current_dir_config, parent_config_paths, warnings, plugin_paths))

    main_config: dict = _get_main_config(cli_config_path)

    for child, parent_config_paths, warnings, child_plugin_paths in children:
        child = _merge_configs(main_config, child)

        child.pop("parent", None)
        plugin_files = list({path for ls in child_plugin_paths for path in ls})
        yield ConfigHandle(
            workdir=child["workdir"],
            plugin_files=plugin_files,
            config_dict=child,
            parents=[str(path.absolute().resolve()) for path in parent_config_paths],
            warnings=warnings,
        )


def _merge_configs(orig_parent_config: Map | None, child_config: Map, top_level: bool = True) -> Map:
    """
    Overwrites main_config with values from resource_config
    """
    if not orig_parent_config:
        return child_config

    parent_config = copy.deepcopy(orig_parent_config)
    for key, value in child_config.items():
        main_val = parent_config.get(key)
        if top_level and key == "fields":
            # load the defined fields
            fields = {}
            for field in orig_parent_config.get("fields", ()):
                fields[field["name"]] = field

            for field in cast(list, value):
                if field["name"] in fields and field != fields[field["name"]]:
                    # overrides
                    logger.warning(f"field {field['name']} is redefined in child config")
                fields[field["name"]] = field
            parent_config["fields"] = list(fields.values())
        elif value is None:
            continue
        elif main_val and isinstance(main_val, dict) and isinstance(value, dict):
            tmp = _merge_configs(main_val, value, top_level=False)
            parent_config[key] = tmp
        else:
            parent_config[key] = value
    return parent_config
