from pathlib import Path
from collections import Counter
from typing import Iterable


def analyze_snapshots(snapshot_paths: Iterable[Path]) -> dict:
    """
    Reads multiple snapshot .txt files and computes:
      - unique topics (set union)
      - appearance count per topic
    """

    topic_counter = Counter()

    for path in snapshot_paths:
        if not path.exists():
            raise FileNotFoundError(f"Snapshot not found: {path}")

        with open(path, "r", encoding="utf-8") as f:
            for line in f:
                line = line.strip()

                # Skip headers / empty lines
                if (
                    not line
                    or line.startswith("SNAPSHOT")
                    or line.startswith("START:")
                    or line.startswith("END:")
                    or line.startswith("ACTIVE_TOPICS:")
                ):
                    continue

                topic_counter[line] += 1

    return {
        "unique_topics": set(topic_counter.keys()),
        "unique_count": len(topic_counter),
        "frequency": topic_counter,
    }


# ======================================================
# Example usage
# ======================================================

if __name__ == "__main__":
    snapshots = [
        Path("snapshots_txt\snapshot_02.txt"),
        Path("snapshots_txt\snapshot_03.txt"),
        Path("snapshots_txt\snapshot_04.txt"),
        Path("snapshots_txt\snapshot_05.txt"),
        Path("snapshots_txt\snapshot_06.txt"),
        Path("snapshots_txt\snapshot_07.txt"),
        Path("snapshots_txt\snapshot_08.txt"),
        Path("snapshots_txt\snapshot_09.txt"),
        Path("snapshots_txt\snapshot_10.txt"),
        Path("snapshots_txt\snapshot_11.txt"),
        Path("snapshots_txt\snapshot_12.txt"),

       
        # ... n snapshots
    ]

    result = analyze_snapshots(snapshots)

    print(f"\nTópicos únicos: {result['unique_count']}\n")

    print("Ejemplo (primeros 20):")
    for topic, count in list(result["frequency"].items())[:20]:
        print(f"{topic} → {count} snapshots")
