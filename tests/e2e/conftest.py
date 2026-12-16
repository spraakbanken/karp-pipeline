from dataclasses import dataclass
from functools import cached_property
from pathlib import Path
import shutil
import subprocess
from tempfile import mkdtemp

from pytest import fixture


@dataclass
class TestResource:
    __test__ = False
    resource_id: str
    protected_metadata: bool = False
    custom_datatransform: bool = False

    @cached_property
    def resource_path(self) -> Path:
        dir = Path(mkdtemp())
        if self.protected_metadata:
            shutil.copytree(f"tests/e2e/resources/{self.resource_id}_mink", dir, dirs_exist_ok=True)
        else:
            shutil.copytree(f"tests/e2e/resources/{self.resource_id}", dir, dirs_exist_ok=True)
        if self.custom_datatransform:
            shutil.copytree("tests/e2e/plugins", dir / "plugins")
        return dir

    @property
    def output_path(self) -> Path:
        return self.resource_path / "output"

    @property
    def data_path(self) -> Path:
        return self.output_path / f"{self.resource_id}.jsonl"

    def run(self):
        return subprocess.run(
            ["karp-pipeline", "run"],
            cwd=self.resource_path,
            capture_output=True,
        )


@fixture(scope="function")
def resource(request):
    params = getattr(request, "param", None) or {}
    resource = TestResource(resource_id="abc123", **params)
    yield resource

    # clean up after test
    shutil.rmtree(resource.output_path, ignore_errors=True)
