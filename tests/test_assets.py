import pandas as pd

from hackernews_dagster.defs.ingestion.assets import hackernews_top_stories
from hackernews_dagster.defs.analytics.assets import (
    top_stories_dataframe,
    top_stories_summary,
)
from hackernews_dagster.defs.resources import HNResource




# ─────────────────────────────────────────────────────────
# Pattern 1: Direct invocation with sample data
# ─────────────────────────────────────────────────────────


def test_top_stories_dataframe():
    """Test the DataFrame transformation with sample input."""
    sample_stories = [
        {"id": 1, "title": "Story A", "by": "alice", "score": 100, "time": 1700000000, "url": "https://a.com"},
        {"id": 2, "title": "Story B", "by": "bob", "score": 250, "time": 1700001000, "url": "https://b.com"},
        {"id": 3, "title": "Story C", "by": "carol", "score": 50, "time": 1700002000, "url": "https://c.com"},
    ]

    result = top_stories_dataframe(sample_stories)

    assert isinstance(result, pd.DataFrame)
    assert len(result) == 3
    # Should be sorted by score descending
    assert result.iloc[0]["title"] == "Story B"
    assert result.iloc[0]["score"] == 250


def test_top_stories_summary():
    """Test the summary asset produces correct metadata."""
    sample_df = pd.DataFrame([
        {"id": 1, "title": "Story A", "by": "alice", "score": 100, "time": 1700000000, "url": "https://a.com"},
        {"id": 2, "title": "Story B", "by": "bob", "score": 200, "time": 1700001000, "url": "https://b.com"},
    ])

    result = top_stories_summary(sample_df)

    assert result.metadata["story_count"] == 2
    assert result.metadata["top_score"] == 200
    assert result.metadata["avg_score"] == 150.0
    assert result.metadata["top_title"] == "Story B"


# ─────────────────────────────────────────────────────────
# Pattern 2: Resource injection with test configuration
# ─────────────────────────────────────────────────────────


def test_hackernews_top_stories_with_resource(tmp_path):
    """Test the source asset with a test-configured resource.

    We construct an HNResource pointing to a test fixture,
    then pass it directly — same as Dagster's injection.
    """
    # Create a small test fixture
    import json

    fixture_data = [
        {"id": 99, "title": "Test Story", "by": "tester", "score": 42, "time": 1700000000, "url": "https://test.com"},
    ]
    fixture_path = tmp_path / "test_stories.json"
    fixture_path.write_text(json.dumps(fixture_data))

    # Construct a test-configured resource
    test_hn = HNResource(
        snapshot_path=str(fixture_path),
        use_live_fetch=False,
    )

    # Call the asset directly with the test resource
    result = hackernews_top_stories(hn=test_hn)

    assert len(result) == 1
    assert result[0]["title"] == "Test Story"
    assert result[0]["score"] == 42









