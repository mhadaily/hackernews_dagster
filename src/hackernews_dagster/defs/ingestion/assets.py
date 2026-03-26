import dagster as dg

from ..resources import HNResource


@dg.asset
def hackernews_top_stories(hn: HNResource) -> list[dict]:
    """Fetch top stories from Hacker News via the configured resource."""
    stories = hn.fetch_top_stories()
    dg.get_dagster_logger().info(
        f"Loaded {len(stories)} stories "
        f"(source: {'live API' if hn.use_live_fetch else 'snapshot'})"
    )
    return stories
