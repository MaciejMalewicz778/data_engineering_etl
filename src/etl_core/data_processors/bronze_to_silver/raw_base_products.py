from __future__ import annotations

from dataclasses import dataclass, field
from typing import List, Sequence

from pyspark.sql import DataFrame, SparkSession

from etl_core.models.data_processor import (
    BaseDataProcessor,
    BaseDataProcessorConfig,
    BaseDataProcessorService,
)


@dataclass
class RawBaseProductsDataConfig(BaseDataProcessorConfig):
    """Configuration for the RawBaseProductsData processor."""

    NAME: str = "raw_base_products"
    PRIMARY_KEYS: List[str] = field(default_factory=lambda: ["product_id"])
    OUTPUT_PATH_PATTERN: str = "data/silver/{name}"

    def create_processor(self) -> "RawBaseProductsData":
        return RawBaseProductsData(config=self)


class RawBaseProductsDataService(BaseDataProcessorService):
    """Service for reading and transforming raw product data."""

    def read_input_data(self, spark: SparkSession) -> Sequence[DataFrame]:  # type: ignore[override]
        # In a real setup this could read from multiple sources.
        # For now we assume a single Parquet file in the bronze/raw area.
        source_path = "data/bronze/products_raw.parquet"
        df = spark.read.parquet(source_path)
        return [df]

    def execute_transformations(self, *inputs: DataFrame) -> DataFrame:  # type: ignore[override]
        # Placeholder transformation: drop duplicates on PRIMARY_KEYS if present.
        df = inputs[0]
        primary_keys = self.config.PRIMARY_KEYS
        if primary_keys:
            df = df.dropDuplicates(primary_keys)
        else:
            df = df.dropDuplicates()
        return df


class RawBaseProductsData(BaseDataProcessor):
    """Processor that reads raw product data and writes it as a silver Delta table."""

    def __init__(self, config: RawBaseProductsDataConfig) -> None:
        self.config = config
        self.service = RawBaseProductsDataService(config=config)

    def process(self, spark: SparkSession) -> None:  # type: ignore[override]
        inputs = self.service.read_input_data(spark)
        processed = self.service.execute_transformations(*inputs)

        output_path = self.config.output_path()
        (
            processed.write.format("delta")
            .mode("overwrite")
            .option("overwriteSchema", "true")
            .save(output_path)
        )

