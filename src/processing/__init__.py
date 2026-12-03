"""Processing layer (Spark batch): MongoDB -> data quality checks -> curated Parquet tables.

* `sources`  – read the MongoDB collections into Spark with fixed schemas
* `quality`  – data quality checks, each returning a small pandas table for the notebook
* `curate`   – the batch job `python -m src.processing.curate` that writes `data/curated/`
"""
