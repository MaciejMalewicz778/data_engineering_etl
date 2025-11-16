from __future__ import annotations

from dataclasses import dataclass
from typing import List, Sequence

from pyspark.sql import DataFrame, SparkSession

from etl_core.models.data_processor import (
    BaseDataProcessor,
    BaseDataProcessorConfig,
    BaseDataProcessorService,
)


@dataclass
class DummyConfig(BaseDataProcessorConfig):
    NAME: str = "dummy"
    PRIMARY_KEYS: List[str] = None  # type: ignore[assignment]

    def __post_init__(self) -> None:
        if self.PRIMARY_KEYS is None:
            self.PRIMARY_KEYS = []

    def create_processor(self) -> "DummyProcessor":
        return DummyProcessor(config=self)


class DummyService(BaseDataProcessorService):
    def read_input_data(self, spark: SparkSession) -> Sequence[DataFrame]:  # type: ignore[override]
        return []

    def execute_transformations(self, *inputs: DataFrame) -> DataFrame:  # type: ignore[override]
        raise NotImplementedError


class DummyProcessor(BaseDataProcessor):
    def __init__(self, config: DummyConfig) -> None:
        self.config = config
        self.service = DummyService(config=config)

    def process(self, spark: SparkSession) -> None:  # type: ignore[override]
        # No-op for testing.
        return


def test_base_data_processor_config_output_path():
    cfg = DummyConfig()
    assert cfg.output_path().endswith("/dummy")
