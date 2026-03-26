import json
from pathlib import Path

import pandas as pd
import dagster as dg


@dg.asset
def hackernews_top_stories() -> pd.DataFrame:
    """Fetch top stories from Hacker News (offline snapshot)."""
    snapshot_path = Path(__file__).resolve().parents[3] / "data" / "stories.json"
    with open(snapshot_path) as f:
        stories = json.load(f)

    dg.get_dagster_logger().info(f"Loaded {len(stories)} stories from snapshot")
    return pd.DataFrame(stories)

@dg.asset
def top_stories_dataframe(hackernews_top_stories: pd.DataFrame) -> pd.DataFrame:
    """Transform raw story data into a structured DataFrame."""
    df = hackernews_top_stories

    # Keep only the columns we care about
    columns = ["id", "title", "by", "score", "time", "url"]
    df = df[[c for c in columns if c in df.columns]]

    # Sort by score descending
    df = df.sort_values("score", ascending=False).reset_index(drop=True)

    dg.get_dagster_logger().info(f"Created DataFrame with {len(df)} rows")
    return df


@dg.asset
def top_stories_summary(top_stories_dataframe: pd.DataFrame,) -> dg.MaterializeResult:
    """Produce a summary with story count and top-scoring entries."""
    story_count = len(top_stories_dataframe)
    top_score = int(top_stories_dataframe["score"].max())
    top_title = top_stories_dataframe.loc[
        top_stories_dataframe["score"].idxmax(), "title"
    ]
    avg_score = round(float(top_stories_dataframe["score"].mean()), 1)

    dg.get_dagster_logger().info(
        f"Summary: {story_count} stories, avg score: {avg_score}"
    )

    return dg.MaterializeResult(
        metadata={
            "story_count": story_count,
            "top_score": top_score,
            "top_title": top_title,
            "avg_score": avg_score,
        }
    )

