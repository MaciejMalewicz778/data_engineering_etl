from __future__ import annotations

import pytest


@pytest.mark.skip(reason="Integration test placeholder; requires Spark and sample data.")
def test_products_pipeline_end_to_end():
    # This is a placeholder for a future integration test that will:
    # 1. Create small sample product data in data/bronze.
    # 2. Run the 'products_bronze_silver_gold' pipeline.
    # 3. Assert that silver/gold outputs exist and are queryable.
    assert True

