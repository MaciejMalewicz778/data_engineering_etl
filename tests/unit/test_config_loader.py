from __future__ import annotations

from etl_core.config.loader import load_pipeline_config


def test_load_pipeline_config_roundtrip(tmp_path):
    # Copy example config into a temp directory and load it.
    source = "config/pipelines/products_bronze_silver_gold.json"
    target_dir = tmp_path / "pipelines"
    target_dir.mkdir(parents=True, exist_ok=True)

    target = target_dir / "products_bronze_silver_gold.json"
    with open(source, "r", encoding="utf-8") as src, target.open("w", encoding="utf-8") as dst:
        dst.write(src.read())

    cfg = load_pipeline_config("products_bronze_silver_gold", base_path=str(target_dir))

    assert cfg.id == "products_silver_gold"
    assert len(cfg.jobs) == 2
    assert cfg.jobs[0].name == "raw_base_products"
