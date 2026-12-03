"""Per-build statistics for the frontend's Time Machine page: {group}/stats.json.

    {"builds": [{"binaries": n, "keys": n,
                 "added": [key, ...], "removed": [key, ...],
                 "topics": [[topic, count], ...]}, ...]}

Builds are in list.json order (index = ordinal). ``added``/``removed`` are
the keys new or gone since the previous build (both empty for the first).

A *topic* is a namespace segment of a key: its dot-separated parts except
the last (the last names the permission, e.g. ``allow``, ``read-write``),
case-folded, without segments nearly every key has (``com``, ``apple``,
``private``) or that name no subsystem (``operation``, ``client``...). A
topic's count is the number of the build's keys containing it; each build
lists its TOPICS_PER_BUILD largest. Topics are shown in their most common
spelling across the group (``MobileAsset``, not ``mobileasset``).
"""

from collections import Counter, defaultdict

TOPICS_PER_BUILD = 80

# In (nearly) every key, or generic words rather than subsystems.
STOP_TOPICS = frozenset(
    {
        "com",
        "apple",
        "private",
        "operation",
        "exception",
        "temporary-exception",
        "client",
        "service",
        "manager",
        "files",
        "mobile",
        "internal",
        "system",
        "assertions",
        "driver",
        "recordaccess-com",
        "restrict-post",
        "darwin-notification",
    }
)


def key_topics(key: str) -> set[str]:
    """The topics of one key, in their original spelling."""
    parts = [p for p in key.split(".") if p][:-1]
    return {p for p in parts if p.lower() not in STOP_TOPICS}


class StatsCollector:
    def __init__(self) -> None:
        self.builds: list[dict] = []
        self.spellings: dict[str, Counter] = defaultdict(Counter)
        self.previous: set[str] | None = None

    def add(self, binaries: int, keys: set[str]) -> None:
        topics: Counter = Counter()
        for key in keys:
            seen: set[str] = set()
            for part in key_topics(key):
                folded = part.lower()
                self.spellings[folded][part] += 1
                if folded not in seen:
                    seen.add(folded)
                    topics[folded] += 1
        previous = self.previous
        self.builds.append(
            {
                "binaries": binaries,
                "keys": len(keys),
                "added": sorted(keys - previous) if previous is not None else [],
                "removed": sorted(previous - keys) if previous is not None else [],
                "topics": topics.most_common(TOPICS_PER_BUILD),
            }
        )
        self.previous = keys

    def result(self) -> dict:
        display = {
            folded: spellings.most_common(1)[0][0]
            for folded, spellings in self.spellings.items()
        }
        return {
            "builds": [
                {**b, "topics": [[display[t], n] for t, n in b["topics"]]}
                for b in self.builds
            ]
        }
