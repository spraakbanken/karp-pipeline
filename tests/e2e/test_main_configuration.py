import os
from pathlib import Path
import subprocess
from tempfile import mkdtemp

import pytest

from karppipeline.util import json
from tests.e2e.conftest import TestResource


@pytest.mark.parametrize("type", [None, "flag", "env_var", "location"])
def test_main_configuration(type, resource: TestResource):
    args = []
    env = {**os.environ}
    if type == "flag":
        args.append("--main-config")
        args.append("flagpath")
        expected_path = "flagpath"
    elif type == "env_var":
        env["MAIN_CONFIG"] = "envpath"
        expected_path = "envpath"
    elif type == "location":
        dir = Path(mkdtemp())
        env["XDG_CONFIG_HOME"] = str(dir)
        config_path = dir / ".config/karp-pipeline"
        config_path.mkdir(parents=True)
        expected_path = config_path / "config.yaml"
        expected_path.touch()
        expected_path = str(expected_path)
    else:
        expected_path = "None"

    p = subprocess.run(
        ["karp-pipeline", "clean", "--json-output", "--log-level", "DEBUG", *args],
        cwd=resource.resource_path,
        capture_output=True,
        check=False,  # actually expected to crash since main configs are not found
        env=env,
    )

    for line in p.stdout.decode().split("\n"):
        log = json.loads(line)
        res = log["message"].split("Using main config: ")
        if len(res) == 2:
            assert res[1] == expected_path
            break
