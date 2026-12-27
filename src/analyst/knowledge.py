"""A search index over what the analyst knows, kept in sync with the code.

    python -m analyst.knowledge sync
    python -m analyst.knowledge search "money paid to customers"

The documents are the gold models and columns described in dbt, the approved
metrics and the dimensions the analyst can filter on. When one of them changes,
only that document is embedded again. Unchanged documents are skipped and
removed ones are deleted, so the index never answers from a stale definition.
"""

import argparse
import hashlib
import re
from datetime import datetime, timezone
from pathlib import Path

import duckdb
import yaml

from analyst.metrics import DIMENSIONS, METRICS

ROOT = Path(__file__).resolve().parents[2]
MARTS = ROOT / "dbt" / "models" / "marts" / "marts.yml"
DEFAULT_DB = ROOT / "data" / "knowledge.duckdb"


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


def _prepare(con: duckdb.DuckDBPyConnection) -> None:
    con.execute("""create table if not exists doc_index (
        doc_id varchar primary key, source varchar, text varchar,
        content_hash varchar, embedding double[], embedded_at timestamp)""")


def sync(con: duckdb.DuckDBPyConnection, docs: list[dict], embed) -> dict:
    """Bring the index in line with docs. Embeds only new and changed documents."""
    _prepare(con)
    stored = dict(con.execute("select doc_id, content_hash from doc_index").fetchall())
    current = {d["doc_id"]: d for d in docs}

    new = [d for i, d in current.items() if i not in stored]
    changed = [d for i, d in current.items() if i in stored and stored[i] != content_hash(d["text"])]
    removed = [i for i in stored if i not in current]

    to_embed = new + changed
    if to_embed:
        vectors = embed([d["text"] for d in to_embed])
        now = datetime.now(timezone.utc).replace(tzinfo=None)
        con.executemany(
            "insert or replace into doc_index values (?, ?, ?, ?, ?, ?)",
            [(d["doc_id"], d["source"], d["text"], content_hash(d["text"]), v, now)
             for d, v in zip(to_embed, vectors)],
        )
    if removed:
        con.executemany("delete from doc_index where doc_id = ?", [(i,) for i in removed])

    return {"documents": len(current), "new": len(new), "changed": len(changed),
            "removed": len(removed), "unchanged": len(current) - len(to_embed),
            "embedded": len(to_embed)}


def main() -> None:
    ap = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    ap.add_argument("command", choices=["sync", "search"])
    ap.add_argument("query", nargs="?")
    ap.add_argument("--db", default=str(DEFAULT_DB))
    args = ap.parse_args()

    Path(args.db).parent.mkdir(parents=True, exist_ok=True)
    con = duckdb.connect(args.db)
    if args.command == "search":
        raise SystemExit("search comes next")
    print(sync(con, documents(), hashed_words))


if __name__ == "__main__":
    main()
