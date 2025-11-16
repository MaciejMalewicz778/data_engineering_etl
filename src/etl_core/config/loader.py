from __future__ import annotations

import json
from pathlib import Path
from typing import Optional

from .models import PipelineConfig


def load_pipeline_config(
    pipeline_name: str, base_path: Optional[str] = None
) -> PipelineConfig:
    """Load and validate a pipeline configuration from JSON."""
    if base_path is None:
        base_dir = Path("config") / "pipelines"
    else:
        base_dir = Path(base_path)

    config_path = base_dir / f"{pipeline_name}.json"
    if not config_path.is_file():
        raise FileNotFoundError(f"Pipeline config not found: {config_path}")

    with config_path.open("r", encoding="utf-8") as f:
        raw = json.load(f)
    return PipelineConfig.model_validate(raw)

