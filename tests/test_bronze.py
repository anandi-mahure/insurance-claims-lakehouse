"""Week 1 tests. They fail until you implement bronze.py and schemas.py."""

from lakehouse import bronze, schemas


def test_all_schemas_defined():
    for name in ["CUSTOMERS_SCHEMA", "POLICIES_SCHEMA", "CLAIMS_SCHEMA", "PAYMENTS_SCHEMA"]:
        assert getattr(schemas, name) is not None, f"{name} is still None"


def test_claims_schema_columns():
    expected = ["claim_id", "policy_id", "claim_date", "reported_date",
                "claim_type", "claim_amount", "status", "updated_at"]
    assert schemas.CLAIMS_SCHEMA.fieldNames() == expected


def test_policies_schema_columns():
    expected = ["policy_id", "customer_id", "product", "start_date", "end_date",
                "annual_premium", "status", "updated_at"]
    assert schemas.POLICIES_SCHEMA.fieldNames() == expected


def test_bronze_keeps_bad_dates_as_strings():
    # Bronze must not lose "31/02/2026". If claim_date were a DateType it would.
    field = schemas.CLAIMS_SCHEMA["claim_date"]
    assert field.dataType.typeName() == "string"


def test_read_raw_csv_uses_schema(spark, tmp_path):
    f = tmp_path / "customers.csv"
    f.write_text(
        "customer_id,first_name,last_name,date_of_birth,email,region,created_at\n"
        "C000001,Asha,Patel,1990-01-01,asha@example.com,North,2024-01-01 10:00:00\n"
    )
    df = bronze.read_raw(spark, str(f), "csv", schemas.CUSTOMERS_SCHEMA)
    assert df.columns == schemas.CUSTOMERS_SCHEMA.fieldNames()
    assert df.count() == 1


def test_read_raw_json(spark, tmp_path):
    f = tmp_path / "claims.json"
    f.write_text(
        '{"claim_id": "CL1", "policy_id": "P1", "claim_date": "not a date", '
        '"reported_date": "2026-01-02", "claim_type": "Fire", "claim_amount": null, '
        '"status": "  paid ", "updated_at": "2026-01-02 10:00:00"}\n'
    )
    df = bronze.read_raw(spark, str(f), "json", schemas.CLAIMS_SCHEMA)
    row = df.collect()[0]
    assert row["claim_date"] == "not a date"      # kept exactly as received
    assert row["status"] == "  paid "             # not cleaned in bronze
    assert row["claim_amount"] is None


def test_add_load_metadata(spark, tmp_path):
    f = tmp_path / "customers_full.csv"
    f.write_text(
        "customer_id,first_name,last_name,date_of_birth,email,region,created_at\n"
        "C000001,Asha,Patel,1990-01-01,asha@example.com,North,2024-01-01 10:00:00\n"
    )
    raw = bronze.read_raw(spark, str(f), "csv", schemas.CUSTOMERS_SCHEMA)
    df = bronze.add_load_metadata(raw)
    assert "_ingested_at" in df.columns
    assert "_source_file" in df.columns
    row = df.collect()[0]
    assert row["_ingested_at"] is not None
    assert row["_source_file"].endswith("customers_full.csv")
