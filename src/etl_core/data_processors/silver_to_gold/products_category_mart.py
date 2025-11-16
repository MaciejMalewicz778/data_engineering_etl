from __future__ import annotations

from dataclasses import dataclass, field
from typing import List, Sequence

from pyspark.sql import DataFrame, SparkSession, functions as F

from etl_core.models.data_processor import (
    BaseDataProcessor,
    BaseDataProcessorConfig,
    BaseDataProcessorService,
)


@dataclass
class ProductsCategoryMartDataConfig(BaseDataProcessorConfig):
    """Configuration for the ProductsCategoryMartData processor."""

    NAME: str = "products_category_mart"
    PRIMARY_KEYS: List[str] = field(default_factory=lambda: ["category"])
    OUTPUT_PATH_PATTERN: str = "data/gold/{name}"

    def create_processor(self) -> "ProductsCategoryMartData":
        return ProductsCategoryMartData(config=self)


class ProductsCategoryMartDataService(BaseDataProcessorService):
    """Service for building a simple category-level mart from silver products."""

    def read_input_data(self, spark: SparkSession) -> Sequence[DataFrame]:  # type: ignore[override]
        # Read silver-level products created by RawBaseProductsData.
        source_path = "data/silver/raw_base_products"
        df = spark.read.format("delta").load(source_path)
        return [df]

    def execute_transformations(self, *inputs: DataFrame) -> DataFrame:  # type: ignore[override]
        df = inputs[0]
        if "category" in df.columns:
            mart_df = df.groupBy("category").agg(F.count("*").alias("product_count"))
        else:
            mart_df = df
        return mart_df


class ProductsCategoryMartData(BaseDataProcessor):
    """Processor that builds a category-level products mart in the gold layer."""

    def __init__(self, config: ProductsCategoryMartDataConfig) -> None:
        self.config = config
        self.service = ProductsCategoryMartDataService(config=config)

    def process(self, spark: SparkSession) -> None:  # type: ignore[override]
        inputs = self.service.read_input_data(spark)
        mart_df = self.service.execute_transformations(*inputs)

        output_path = self.config.output_path()
        (
            mart_df.write.format("delta")
            .mode("overwrite")
            .option("overwriteSchema", "true")
            .save(output_path)
        )

