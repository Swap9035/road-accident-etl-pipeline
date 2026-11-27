import pandas as pd
from pipeline import clean_chunk


def test_clean_chunk_separates_valid_and_invalid_rows():
    df = pd.DataFrame([
        {"accident_id": "X1", "accident_date": "2025-01-01", "location": "Nagpur",
         "severity": "serious", "casualties": "2", "vehicles_involved": "1"},
        {"accident_id": "X2", "accident_date": "bad-date", "location": "Pune",
         "severity": "slight", "casualties": "1", "vehicles_involved": "1"},
        {"accident_id": "X1", "accident_date": "2025-01-01", "location": "Nagpur",
         "severity": "serious", "casualties": "2", "vehicles_involved": "1"},
    ])
    valid, rejected = clean_chunk(df)
    assert len(valid) == 1
    assert len(rejected) == 2
    assert valid.iloc[0]["severity"] == "Serious"


def test_negative_casualties_are_rejected():
    df = pd.DataFrame([
        {"accident_id": "X3", "accident_date": "2025-01-01", "location": "Nagpur",
         "severity": "serious", "casualties": "-1", "vehicles_involved": "1"}
    ])
    valid, rejected = clean_chunk(df)
    assert valid.empty
    assert rejected.iloc[0]["reject_reason"] == "invalid casualties"
