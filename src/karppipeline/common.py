from pathlib import Path
from typing import Any, Sequence


type Map = dict[str, Any]


class PipelineException(Exception):
    pass


def create_output_dir(path: Path) -> Path:
    return _create_dir(path / "output")


def get_output_dir(path: Path) -> Path:
    return Path(path / "output")


def get_log_dir(path: Path) -> Path:
    return Path(path / "log")


def create_log_dir(path: Path) -> Path:
    return _create_dir(path / "log")


def _create_dir(path: Path) -> Path:
    path.mkdir(exist_ok=True)
    return path


def add_to_export_dir(workdir: Path, prefix: str, paths: Sequence[str]) -> None:
    """
    Create a directory "export" in output dir if it does not exist. Add the given
    paths to this directory. Only add files that can be exposed outside the system.
    """
    output_dir = get_output_dir(workdir)
    export_dir = output_dir / "export"
    export_dir.mkdir(exist_ok=True)

    prefix_path = Path(prefix)
    (output_dir / "export" / prefix_path).mkdir(exist_ok=True)
    for path in paths:
        for filename in (output_dir / prefix_path).glob(path):
            target = export_dir / prefix_path / filename.name
            if not target.exists():
                target.hardlink_to(Path(filename))
