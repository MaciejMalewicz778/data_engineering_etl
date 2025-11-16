from __future__ import annotations

from abc import ABC, abstractmethod
from dataclasses import dataclass, field
from typing import List, Sequence

from pyspark.sql import DataFrame, SparkSession


@dataclass
class BaseDataProcessorConfig:
    """Base configuration for a DataProcessor.

    Each concrete processor should subclass this and define:
    - NAME: logical name of the processor
    - PRIMARY_KEYS: list of primary key column names
    - OUTPUT_PATH_PATTERN: pattern used to build output path (e.g. 'data/silver/{name}')
    """

    NAME: str
    PRIMARY_KEYS: List[str] = field(default_factory=list)
    OUTPUT_PATH_PATTERN: str = "data/silver/{name}"

    def output_path(self) -> str:
        """Resolve the concrete output path from the pattern."""
        return self.OUTPUT_PATH_PATTERN.format(name=self.NAME)

    @abstractmethod
    def create_processor(self) -> "BaseDataProcessor":
        """Factory to create the associated DataProcessor."""


class BaseDataProcessorService(ABC):
    """Base service providing IO and transformation logic for a DataProcessor."""

    def __init__(self, config: BaseDataProcessorConfig) -> None:
        self.config = config

    @abstractmethod
    def read_input_data(self, spark: SparkSession) -> Sequence[DataFrame]:
        """Read one or more input DataFrames needed for processing."""

    @abstractmethod
    def execute_transformations(self, *inputs: DataFrame) -> DataFrame:
        """Apply transformations and return the final DataFrame."""


class BaseDataProcessor(ABC):
    """Base class for all data processors."""

    config: BaseDataProcessorConfig
    service: BaseDataProcessorService

    @abstractmethod
    def process(self, spark: SparkSession) -> None:
        """Run the full processing: read -> transform -> write."""

