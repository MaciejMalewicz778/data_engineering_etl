from __future__ import annotations

import logging
from typing import Optional

import click

from .config.loader import load_pipeline_config
from .orchestration.runner import run_pipeline


logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s [%(levelname)s] %(name)s - %(message)s",
)


@click.group()
def cli() -> None:
    """Command-line interface for running ETL pipelines."""


@cli.command("run-pipeline")
@click.argument("pipeline_name", type=str)
@click.option(
    "--base-path",
    type=click.Path(path_type=str),
    default="config/pipelines",
    show_default=True,
    help="Base path to pipeline configuration files.",
)
def run_pipeline_cmd(pipeline_name: str, base_path: Optional[str]) -> None:
    """Run a full pipeline defined in JSON configuration."""
    pipeline_config = load_pipeline_config(pipeline_name, base_path=base_path)
    run_pipeline(pipeline_config)


def main() -> None:
    cli()


if __name__ == "__main__":
    main()

