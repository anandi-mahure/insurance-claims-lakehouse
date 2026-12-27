import duckdb
import pytest

from analyst import knowledge


class CountingEmbed:
    """Records how many texts were sent to be embedded."""

    def __init__(self):
        self.calls = []

    def __call__(self, texts):
        self.calls.append(list(texts))
        return knowledge.hashed_words(texts)

    @property
    def embedded(self):
        return sum(len(c) for c in self.calls)


@pytest.fixture()
def con():
    return duckdb.connect()


def doc(doc_id, text):
    return {"doc_id": doc_id, "source": "test", "text": text}


DOCS = [doc("a", "Number of claims"), doc("b", "Total paid out"), doc("c", "Average claim")]


def test_first_sync_embeds_everything(con):
    embed = CountingEmbed()
    result = knowledge.sync(con, DOCS, embed)
    assert result["new"] == 3 and embed.embedded == 3
    assert con.execute("select count(*) from doc_index").fetchone()[0] == 3


def test_rerun_embeds_nothing(con):
    knowledge.sync(con, DOCS, CountingEmbed())
    embed = CountingEmbed()
    result = knowledge.sync(con, DOCS, embed)
    assert result["unchanged"] == 3
    assert embed.calls == []  # not even an empty call to the model


def test_only_the_changed_document_is_embedded_again(con):
    knowledge.sync(con, DOCS, CountingEmbed())
    edited = [DOCS[0], doc("b", "Total paid out to customers, in pounds"), DOCS[2]]
    embed = CountingEmbed()
    result = knowledge.sync(con, edited, embed)
    assert (result["changed"], result["embedded"]) == (1, 1)
    assert embed.calls == [["Total paid out to customers, in pounds"]]
    stored = con.execute("select text from doc_index where doc_id = 'b'").fetchone()[0]
    assert stored == "Total paid out to customers, in pounds"


def test_removed_document_leaves_the_index(con):
    knowledge.sync(con, DOCS, CountingEmbed())
    result = knowledge.sync(con, DOCS[:2], CountingEmbed())
    assert result["removed"] == 1
    ids = [r[0] for r in con.execute("select doc_id from doc_index order by doc_id").fetchall()]
    assert ids == ["a", "b"]


def test_search_returns_the_closest_document(con):
    knowledge.sync(con, DOCS, knowledge.hashed_words)
    assert knowledge.search(con, "how much was paid out", knowledge.hashed_words, k=1)[0][0] == "b"


def test_documents_cover_every_gold_model_metric_and_dimension():
    ids = {d["doc_id"] for d in knowledge.documents()}
    for name in ["fct_claims", "dim_policies", "dim_customers", "dim_dates", "claims_quarantine"]:
        assert f"model:{name}" in ids
    assert {f"metric:{m}" for m in knowledge.METRICS} <= ids
    assert {f"dimension:{d}" for d in knowledge.DIMENSIONS} <= ids
    assert len(ids) == len(knowledge.documents())  # ids are unique
