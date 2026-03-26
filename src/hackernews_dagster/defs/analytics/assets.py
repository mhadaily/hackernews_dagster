from datetime import datetime, timezone

import pandas as pd
import dagster as dg


@dg.asset
def top_stories_dataframe(hackernews_top_stories: list[dict]) -> pd.DataFrame:
    """Transform raw story data into a structured DataFrame."""
    df = pd.DataFrame(hackernews_top_stories)

    # Keep only the columns we care about
    columns = ["id", "title", "by", "score", "time", "url"]
    df = df[[c for c in columns if c in df.columns]]

    # Convert Unix timestamp to human-readable date
    if "time" in df.columns:
        df["date"] = df["time"].apply(
            lambda t: datetime.fromtimestamp(t, tz=timezone.utc).strftime("%Y-%m-%d")
        )

    # Sort by score descending
    df = df.sort_values("score", ascending=False).reset_index(drop=True)

    dg.get_dagster_logger().info(f"Created DataFrame with {len(df)} rows")
    return df


@dg.asset
def top_stories_summary(
    top_stories_dataframe: pd.DataFrame,
) -> dg.MaterializeResult:
    """Produce a summary with story count, scores, and top entries."""
    story_count = len(top_stories_dataframe)
    top_score = int(top_stories_dataframe["score"].max())
    avg_score = round(float(top_stories_dataframe["score"].mean()), 1)
    top_title = top_stories_dataframe.loc[
        top_stories_dataframe["score"].idxmax(), "title"
    ]

    dg.get_dagster_logger().info(
        f"Summary: {story_count} stories, "
        f"top score: {top_score}, avg: {avg_score}"
    )

    return dg.MaterializeResult(
        metadata={
            "story_count": story_count,
            "top_score": top_score,
            "avg_score": avg_score,
            "top_title": top_title,
        }
    )
