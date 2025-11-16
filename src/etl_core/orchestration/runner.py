from __future__ import annotations

import importlib
import logging
from typing import Dict, List, Set, Type

from etl_core.config.loader import load_pipeline_config
from etl_core.config.models import JobConfig, PipelineConfig
from etl_core.models.data_processor import BaseDataProcessor, BaseDataProcessorConfig
from etl_core.spark import get_spark_session


logger = logging.getLogger(__name__)


def _topological_sort(jobs: List[JobConfig]) -> List[JobConfig]:
    """Simple topological sort based on job dependencies."""
    job_map: Dict[str, JobConfig] = {job.name: job for job in jobs}
    visited: Set[str] = set()
    temp_mark: Set[str] = set()
    result: List[JobConfig] = []

    def visit(name: str) -> None:
        if name in visited:
            return
        if name in temp_mark:
            raise ValueError(f"Cyclic dependency detected at job '{name}'.")
        temp_mark.add(name)
        job = job_map[name]
        for dep in job.depends_on:
            if dep not in job_map:
                raise KeyError(f"Dependency '{dep}' not found for job '{name}'.")
            visit(dep)
        temp_mark.remove(name)
        visited.add(name)
        result.append(job)

    for job in jobs:
        visit(job.name)
    return result


def _load_config_class(config_path: str) -> Type[BaseDataProcessorConfig]:
    """Dynamically load a DataProcessorConfig class from a Python import path."""
    module_path, class_name = config_path.rsplit(".", 1)
    module = importlib.import_module(module_path)
    config_cls = getattr(module, class_name)
    if not issubclass(config_cls, BaseDataProcessorConfig):
        raise TypeError(
            f"Config class '{config_path}' is not a subclass of BaseDataProcessorConfig."
        )
    return config_cls


def _create_processor(config_path: str) -> BaseDataProcessor:
    """Instantiate a DataProcessor from its config class path."""
    config_cls = _load_config_class(config_path)
    config = config_cls()  # type: ignore[call-arg]
    processor = config.create_processor()
    return processor


def run_pipeline(pipeline_config: PipelineConfig) -> None:
    """Run all jobs in a pipeline sequentially in dependency order."""
    ordered_jobs = _topological_sort(pipeline_config.jobs)
    spark = get_spark_session(app_name=pipeline_config.id)
    logger.info("Running pipeline '%s' with %d jobs.", pipeline_config.id, len(ordered_jobs))

    for job_config in ordered_jobs:
        run_single_job(pipeline_config, job_config, spark)


def run_job(pipeline_name: str, job_name: str) -> None:
    """Entry point used by Airflow tasks to run a single job."""
    pipeline_config = load_pipeline_config(pipeline_name)
    job_config = pipeline_config.get_job(job_name)
    spark = get_spark_session(app_name=f"{pipeline_config.id}-{job_config.name}")
    run_single_job(pipeline_config, job_config, spark)


def run_single_job(
    pipeline_config: PipelineConfig, job_config: JobConfig, spark
) -> None:
    """Instantiate and run a single DataProcessor."""
    logger.info(
        "Running job '%s' in pipeline '%s' using config '%s'",
        job_config.name,
        pipeline_config.id,
        job_config.config_path,
    )
    processor = _create_processor(job_config.config_path)
    processor.process(spark)
