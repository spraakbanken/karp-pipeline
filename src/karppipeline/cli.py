import argparse
import os
from pathlib import Path
from typing import TYPE_CHECKING

from karppipeline.util.logging import log_latest_commit_id
from karppipeline.util.terminal import bold, green_box, red_box


if TYPE_CHECKING:
    from karppipeline.config import ConfigHandle


def clean(configs: list["ConfigHandle"]) -> None:
    import shutil
    import os
    from karppipeline.common import get_log_dir, get_output_dir
    import logging

    logger = logging.getLogger(__name__)

    """
    remove log and output directories for the given resources
    """
    for resource in configs:
        clean_paths = get_log_dir(resource.workdir), get_output_dir(resource.workdir)
        for path in clean_paths:
            logger.info(f"Remove {path.relative_to(path.cwd())}")
            if os.path.exists(path):
                shutil.rmtree(path)


def print_config_tree(configs: list["ConfigHandle"]) -> None:
    """
    print the config hierarchy with paths
    """
    for resource in configs:
        print(
            f"{resource.config_dict['resource_id']}: {' -> '.join([os.path.relpath(Path(parent) / 'config.yaml', start=Path.cwd()) for parent in resource.parents])}"
        )


def print_config(configs: list["ConfigHandle"], resource_id: str | None = None) -> None:
    """
    for each resource print the resolved configuration
    """
    from karppipeline.util import json

    config = None
    if resource_id:
        for resource in configs:
            if resource_id == resource.config_dict["resource_id"]:
                config = resource
                break
        else:
            print(f'{{"error": "could not find {resource_id}"}}')
    else:
        if len(configs) == 1:
            config = configs[0]
        else:
            print('{"error": "many configs found, give resource id"}')
    if config:
        config.config_dict["workdir"] = str(config.config_dict["workdir"])
        print(json.dumps(config.config_dict, pretty=True))


def print_user_config_json_schema() -> None:
    from karppipeline.util import json
    from karppipeline.models import UserPipelineConfig

    schema = UserPipelineConfig.create_merged_model_for_schema().model_json_schema()
    print(json.dumps(schema))


def parse_args() -> argparse.Namespace:
    """
    Defines the pipeline CLI input, writes any requested help text and parses the input.
    Exits if --help was invoked.
    """
    parser = argparse.ArgumentParser(
        prog="karp-pipeline",
        # TODO I haven't figured out a way to make Argparse both respect newlines AND not do breaks inside words
        # without writing extra code, use bold * to make some separation between paragraphs.
        description=f"""{bold("*")} Automatically picks up a config.yaml in current directory,
        checks for parents and children and runs the command on all
        resources this level and below.

        {bold("*")} By default, if a command is invoked on multiple resources, the output
        will be one row per resource and the verbose output will be redirected
        to <resource_dir>/log/run.log. If a command is invoked on a single resource,
        the output will be written to stdout. To override this
        behavior use --no-compact or --compact. In addition,to switch from
        human-readable output to JSON, use --json-output. The format of the output
        does not affect verbosity or compactness.""",
    )

    subparsers = parser.add_subparsers(dest="command", required=True, metavar="")
    subparsers.metavar = "COMMAND"

    subparsers.add_parser(
        "print-config-tree",
        help="helper to see the configuration hierarchy (using inheritance via structure and root-param or parent-param)",
    )

    # TODO reimplement as module
    p_print_config = subparsers.add_parser(
        "print-config",
        help="helper to see the (concrete) configuration. Note: will print out any secrets from a parent configuration!",
    )
    p_print_config.add_argument("resource_id", nargs="?")

    subparsers.add_parser(
        "print-user-config-json-schema",
        help=f"""
prints the JSON schema for the pipeline {bold("user")} configuration.

This is not the complete schema available for installers of the pipeline, but rather a schema that can be used to validate
external users configurations.

The schema is currently *not* enforced for any configurations, so if users can input their own schema, they can change
 settings that are in the main pipeline configuration.
        """,
    )

    def add_output_params(p: argparse.ArgumentParser):
        group = p.add_mutually_exclusive_group()
        group.add_argument(
            "--no-compact",
            help="Write all output to console. This is the default when running a single resource.",
            action="store_const",
            const="no_compact",
            dest="compact_output",
        )
        group.add_argument(
            "--compact",
            help="Write one line per resource to console. This is the default when running a multiple resources.",
            action="store_const",
            const="compact",
            dest="compact_output",
        )
        p.set_defaults(compact_output="default")
        p.add_argument(
            "--json-output",
            help="Write output as one line of json per logging event.",
            action="store_true",
            default=False,
        )
        p.add_argument(
            "--log-level",
            default="INFO",
            choices=["DEBUG", "INFO", "WARNING", "ERROR"],
            type=str.upper,
            help="Use DEBUG,INFO,WARNING or ERROR (default: INFO)",
        )
        p.add_argument(
            "--main-config",
            help="Path to the main configuration file, merged with all resource configurations.",
            default=None,
        )

    def add_modules(p: argparse.ArgumentParser):
        p.add_argument(
            "modules",
            nargs="*",
            help="Modules to invoke (default is to run modules resource config export.default/install)",
        )

    def add_dry_run_param(p: argparse.ArgumentParser):
        p.add_argument(
            "-n",
            "--dry-run",
            help="Call install, but skip modyfing calls. See each module for more information.",
            action="store_true",
            default=False,
        )

    p_clean = subparsers.add_parser("clean", help="remove genereated files")
    add_output_params(p_clean)

    p_run = subparsers.add_parser(
        "run",
        description=f"Prepares the material from /source and places the resulting artifacts in {bold('/output')}. Does not have any side effects except creating files.",
        help="prepares the material",
    )
    add_modules(p_run)
    add_output_params(p_run)

    p_install = subparsers.add_parser(
        "install",
        description="Using the generated artifacts in /output, adds the materials to the requested system. Does not modify /output.",
        help="adds the material to the requested system",
    )
    add_modules(p_install)
    add_output_params(p_install)
    add_dry_run_param(p_install)

    p_uninstall = subparsers.add_parser(
        "uninstall",
        description="Tries to uninstall resource from the requested systems.",
        help="removes the material to the requested system",
    )
    add_modules(p_uninstall)
    add_output_params(p_uninstall)
    add_dry_run_param(p_uninstall)

    return parser.parse_args()


def cli():
    args = parse_args()

    # This command does not depend on an actual configuration being available
    if args.command == "print-user-config-json-schema":
        print_user_config_json_schema()
        return 0

    # If help was invoked, parse_args will exit. Imports go after parse_args so that help is generated as fast as possible
    import logging
    from karppipeline.config import find_configs, load_config
    from karppipeline.execution.install import install, uninstall
    from karppipeline.execution.run import run
    import karppipeline.logging as karps_logging
    from karppipeline.common import PipelineException

    # again, to this after parse_args to to avoid latency in --help
    logger = logging.getLogger(__name__)
    cli_config_path = args.main_config

    # setup tmp logging for config discovery
    karps_logging.setup_resource_logging(Path("."), args.log_level, compact_output=False, json_output=args.json_output)
    try:
        configs = find_configs(cli_config_path)
    except PipelineException as e:
        logger.error(f"Exception for resource: {e.args[0]}")
        return 1

    if args.command == "clean":
        clean(configs)
        return 0

    if args.command == "print-config-tree":
        print_config_tree(configs)
        return 0

    if args.command == "print-config":
        print_config(configs, args.resource_id)
        return 0

    do_run = args.command == "run"
    do_install = args.command == "install"
    do_uninstall = args.command == "uninstall"

    kwargs = {}
    if len(args.modules) > 0:
        kwargs["subcommand"] = args.modules
    if do_install or do_uninstall:
        kwargs["dry_run"] = args.dry_run

    compact_output = False
    if args.compact_output == "default":
        if len(configs) > 1:
            compact_output = True
    else:
        compact_output = args.compact_output == "compact"
    for config_handle in configs:
        karps_logging.setup_resource_logging(
            config_handle.workdir, args.log_level, compact_output=compact_output, json_output=args.json_output
        )
        resource_logger = logging.getLogger("karppipeline")
        for warning in config_handle.warnings:
            resource_logger.warning(warning)

        try:
            config = load_config(config_handle)
            # run calls importers and exporters
            if not compact_output:
                if do_run:
                    task_output = "Running "
                elif do_install:
                    task_output = "Installing "
                elif do_uninstall:
                    task_output = "Uninstalling "
                else:
                    task_output = "Unknown action "

                log_latest_commit_id(logger)

                logger.info(task_output + config.resource_id)
            if do_install:
                install(config, **kwargs)
            if do_uninstall:
                uninstall(config, **kwargs)
            elif do_run:
                run(config, **kwargs)
            if compact_output:
                # TODO inform user if there was warnings
                print(f"{green_box()} {config.resource_id}\t success")
        except Exception as e:
            import pydantic_core

            if isinstance(e, PipelineException):
                logger.error(f"{e.args[0]}")
            elif isinstance(e, pydantic_core.ValidationError):
                logger.error(e)
            else:
                logger.error("Unknown error", exc_info=True)
            if compact_output:
                print(f"{red_box()} {config_handle.workdir}\t fail")
            else:
                return 1

    return 0
