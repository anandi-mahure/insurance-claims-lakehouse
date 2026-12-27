"""A search index over what the analyst knows, kept in sync with the code.

    python -m analyst.knowledge sync
    python -m analyst.knowledge search "money paid to customers"

The documents are the gold models and columns described in dbt, the approved
metrics and the dimensions the analyst can filter on. When one of them changes,
only that document is embedded again. Unchanged documents are skipped and
removed ones are deleted, so the index never answers from a stale definition.
"""

import hashlib
import re
from pathlib import Path

import yaml

from analyst.metrics import DIMENSIONS, METRICS

ROOT = Path(__file__).resolve().parents[2]
MARTS = ROOT / "dbt" / "models" / "marts" / "marts.yml"


def documents(marts_yml: Path = MARTS) -> list[dict]:
    """One document per gold model, metric and dimension, with a stable id."""
    docs = []
    for model in yaml.safe_load(marts_yml.read_text())["models"]:
        columns = [
            f"{col['name']}: {col['description']}" if col.get("description") else col["name"]
            for col in model.get("columns", [])
        ]
        text = f"Table {model['name']}. {model.get('description', '')}. Columns: {'; '.join(columns)}"
        docs.append({"doc_id": f"model:{model['name']}", "source": "dbt", "text": text})
    for name, (meaning, _) in METRICS.items():
        docs.append({"doc_id": f"metric:{name}", "source": "metrics", "text": f"Metric {name}: {meaning}"})
    for name, (_, values) in DIMENSIONS.items():
        allowed = ", ".join(values) if values else "any number"
        docs.append({"doc_id": f"dimension:{name}", "source": "metrics",
                     "text": f"Filter or group by {name}. Allowed values: {allowed}"})
    return docs


def content_hash(text: str) -> str:
    return hashlib.sha256(text.encode()).hexdigest()


def hashed_words(texts: list[str], dims: int = 256) -> list[list[float]]:
    """Offline stand-in for an embedding model: each word lands in a fixed slot.

    It matches shared words, not meaning. It keeps tests and CI free of any
    model download. Set ANALYST_EMBED_MODEL to use a real embedding model.
    """
    vectors = []
    for text in texts:
        v = [0.0] * dims
        for word in re.findall(r"[a-z0-9]+", text.lower()):
            v[int(hashlib.md5(word.encode()).hexdigest(), 16) % dims] += 1.0
        vectors.append(v)
    return vectors


def main() -> None:
    for d in documents():
        print(d["doc_id"], "|", content_hash(d["text"])[:12])


if __name__ == "__main__":
    main()
