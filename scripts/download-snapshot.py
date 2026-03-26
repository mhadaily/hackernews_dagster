"""
Download a fresh Hacker News snapshot for the demo.

Run this BEFORE recording to ensure data/stories.json is up to date.
Usage: python scripts/download-snapshot.py
"""

import json
import urllib.request
from pathlib import Path

API_BASE = "https://hacker-news.firebaseio.com/v0"
NUM_STORIES = 20
OUTPUT_PATH = Path(__file__).resolve().parents[1] / "data" / "stories.json"


def fetch_top_stories(num: int = NUM_STORIES) -> list[dict]:
    """Fetch top N stories from Hacker News API."""
    url = f"{API_BASE}/topstories.json"
    print(f"Fetching top story IDs from {url}...")
    ids = json.loads(urllib.request.urlopen(url).read())[:num]

    stories = []
    for i, story_id in enumerate(ids, 1):
        item_url = f"{API_BASE}/item/{story_id}.json"
        print(f"  [{i}/{num}] Fetching story {story_id}...")
        data = json.loads(urllib.request.urlopen(item_url).read())
        if data:
            stories.append(data)

    return stories


def main():
    stories = fetch_top_stories()

    OUTPUT_PATH.parent.mkdir(parents=True, exist_ok=True)
    with open(OUTPUT_PATH, "w") as f:
        json.dump(stories, f, indent=2)

    print(f"\nSaved {len(stories)} stories to {OUTPUT_PATH}")
    print(f"Top story: \"{stories[0].get('title', 'N/A')}\" (score: {stories[0].get('score', 'N/A')})")


if __name__ == "__main__":
    main()
