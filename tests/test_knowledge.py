from analyst import knowledge


def test_documents_cover_every_gold_model_metric_and_dimension():
    ids = {d["doc_id"] for d in knowledge.documents()}
    for name in ["fct_claims", "dim_policies", "dim_customers", "dim_dates", "claims_quarantine"]:
        assert f"model:{name}" in ids
    assert {f"metric:{m}" for m in knowledge.METRICS} <= ids
    assert {f"dimension:{d}" for d in knowledge.DIMENSIONS} <= ids
    assert len(ids) == len(knowledge.documents())  # ids are unique
