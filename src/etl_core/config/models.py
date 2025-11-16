from __future__ import annotations

from typing import Any, Dict, List, Optional

from pydantic import BaseModel, Field


class JobConfig(BaseModel):
    """Configuration for a single processing step within a pipeline."""

    name: str = Field(..., description="Unique job name within the pipeline.")
    config_path: str = Field(
        ...,
        description=(
            "Python import path to the DataProcessor config class "
            "(e.g. 'etl_core.data_processors.products.raw_base_products.RawBaseProductsDataConfig')."
        ),
    )
    depends_on: List[str] = Field(
        default_factory=list,
        description="Names of jobs that must complete before this job runs.",
    )
    options: Dict[str, Any] = Field(
        default_factory=dict,
        description="Optional job-specific options to pass at runtime.",
    )


class PipelineConfig(BaseModel):
    """Configuration for a full pipeline composed of multiple jobs."""

    id: str = Field(..., description="Pipeline identifier.")
    description: Optional[str] = Field(
        default=None, description="Human-readable description of the pipeline."
    )
    jobs: List[JobConfig] = Field(
        default_factory=list,
        description="List of jobs that form this pipeline.",
    )

    def get_job(self, name: str) -> JobConfig:
        for job in self.jobs:
            if job.name == name:
                return job
        raise KeyError(f"Job '{name}' not found in pipeline '{self.id}'.")
