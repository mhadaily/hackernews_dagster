import dagster as dg
from dagster_duckdb_pandas import DuckDBPandasIOManager

import hackernews_dagster.defs.assets as assets_module

defs = dg.Definitions(
    assets=dg.load_assets_from_modules([assets_module]),
    resources={
        "io_manager": DuckDBPandasIOManager(
            database="pipeline.duckdb", schema="main"
        ),
    },
)
