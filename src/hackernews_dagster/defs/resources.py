import json
import urllib.request
from pathlib import Path

import dagster as dg

_DEFAULT_SNAPSHOT_PATH = str(Path(__file__).resolve().parents[3] / "data" / "stories.json")


class HNResource(dg.ConfigurableResource):
    """Hacker News data source — offline snapshot or live API."""

    snapshot_path: str = _DEFAULT_SNAPSHOT_PATH
    use_live_fetch: bool = False
    api_base_url: str = "https://hacker-news.firebaseio.com/v0"

    def fetch_top_stories(self) -> list[dict]:
        """Fetch top stories — from snapshot or live API."""
        if self.use_live_fetch:
            return self._fetch_live()
        return self._fetch_snapshot()

    def _fetch_snapshot(self) -> list[dict]:
        """Read stories from the local JSON snapshot."""
        path = Path(self.snapshot_path)
        if not path.exists():
            raise FileNotFoundError(
                f"Snapshot not found: {self.snapshot_path}. "
                "Check the snapshot_path in your resource configuration."
            )
        with open(path) as f:
            stories = json.load(f)
        return stories

    def _fetch_live(self) -> list[dict]:
        """Fetch top 20 stories from the live Hacker News API."""
        top_url = f"{self.api_base_url}/topstories.json"
        ids = json.loads(urllib.request.urlopen(top_url).read())[:20]

        stories = []
        for story_id in ids:
            item_url = f"{self.api_base_url}/item/{story_id}.json"
            data = json.loads(urllib.request.urlopen(item_url).read())
            if data:
                stories.append(data)
        return stories


defs = dg.Definitions(resources={"hn": HNResource()})
