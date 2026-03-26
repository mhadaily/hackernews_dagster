import dagster as dg

hn_job = dg.define_asset_job(
    name="hacker_news_job",
)
