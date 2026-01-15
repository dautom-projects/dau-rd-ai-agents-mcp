import json
from pathlib import Path
from collections import Counter, defaultdict
import time

CACHE_FILE = Path("day1\mqtt_server\src\mqtt_cache.json")  # ajusta si hace falta


def load_cache(path: Path) -> dict:
    with path.open("r", encoding="utf-8") as f:
        return json.load(f)


def is_props(topic: str) -> bool:
    return topic.endswith(".props")


def base_tag(topic: str) -> str:
    return topic[:-6] if topic.endswith(".props") else topic


def analyze_cache(cache: dict):
    total_topics = len(cache)

    props_topics = [t for t in cache if is_props(t)]
    value_topics = [t for t in cache if not is_props(t)]

    base_tags = {base_tag(t) for t in cache}

    print("=== RESUMEN GENERAL ===")
    print(f"Total tópicos:           {total_topics}")
    print(f"Tópicos de valor:        {len(value_topics)}")
    print(f"Tópicos .props:          {len(props_topics)}")
    print(f"Tags únicos (base):      {len(base_tags)}")
    print(f"Ratio tópicos/tag:       {total_topics / max(len(base_tags),1):.2f}")
    print()

    # ---------- Parseo de payload ----------
    datatype_counter = Counter()
    quality_counter = Counter()
    null_values = []
    bad_payloads = 0
    age_seconds = []

    now = time.time()

    for topic, entry in cache.items():
        raw_payload = entry.get("value")
        recv_ts = entry.get("timestamp")

        if not raw_payload:
            bad_payloads += 1
            continue

        try:
            payload = json.loads(raw_payload)
        except Exception:
            bad_payloads += 1
            continue

        if is_props(topic):
            continue  # los props no tienen value real

        datatype = payload.get("dataType")
        quality = payload.get("qualityCode")
        value = payload.get("value")
        ignition_ts = payload.get("timestamp")

        if datatype:
            datatype_counter[datatype] += 1
        if quality is not None:
            quality_counter[quality] += 1
        if value is None:
            null_values.append(topic)

        if recv_ts:
            age_seconds.append(now - recv_ts)

    print("=== DATA TYPES ===")
    for k, v in datatype_counter.most_common():
        print(f"{k:10s}: {v}")
    print()

    print("=== QUALITY CODES ===")
    for k, v in quality_counter.most_common():
        print(f"{k:10}: {v}")
    print()

    print("=== VALORES NULOS ===")
    print(f"Tags con value = null: {len(null_values)}")
    if null_values[:5]:
        print("Ejemplos:")
        for t in null_values[:5]:
            print(f"  - {t}")
    print()

    print("=== EDAD DEL CACHÉ ===")
    if age_seconds:
        print(f"Más reciente: {min(age_seconds):.1f} s")
        print(f"Más viejo:    {max(age_seconds):.1f} s")
        print(f"Promedio:     {sum(age_seconds)/len(age_seconds):.1f} s")
    print()

    print("=== PROBLEMAS ===")
    print(f"Payloads no parseables: {bad_payloads}")


if __name__ == "__main__":
    cache = load_cache(CACHE_FILE)
    analyze_cache(cache)
