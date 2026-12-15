import logging
from karppipeline.execution.dependency import Dependency
from karppipeline.models import Entry, PipelineConfig

from karppipeline.common import add_to_export_dir, create_output_dir
from karppipeline.util import json

__all__ = ["export", "dependencies"]
logger = logging.getLogger(__name__)

dependencies = [Dependency("schema")]


def export(config: PipelineConfig, _, **_kwargs):
    """
    Writes each entry to file
    """
    target = f"{config.resource_id}.jsonl"
    fp = open(create_output_dir(config.workdir) / target, "wb")

    def task(entry: Entry | None, /) -> Entry | None:
        if not entry:
            fp.close()
            return None
        logger.debug("jsonl entry task")
        json.dump_with_newline(entry, fp)
        return entry

    add_to_export_dir(config.workdir, ".", (target,))

    return task
