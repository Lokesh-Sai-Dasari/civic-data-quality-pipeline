from pipeline.transform import clean_str, normalize_zip, parse_ts, transform_record


def test_clean_str_collapses_whitespace_and_null_tokens():
    assert clean_str("  NEW   YORK ") == "NEW YORK"
    assert clean_str("Unspecified") is None
    assert clean_str("N/A") is None
    assert clean_str("") is None
    assert clean_str(None) is None


def test_parse_ts_drops_millis_and_rejects_garbage():
    assert parse_ts("2026-11-20T00:00:11.000") == "2026-11-20T00:00:11"
    assert parse_ts("not a date") is None
    assert parse_ts(None) is None


def test_zip_plus_four_is_truncated():
    assert normalize_zip("10001-1234") == "10001"
    assert normalize_zip("11201") == "11201"
    assert normalize_zip("N/A") is None


def test_transform_record_types_and_derived_fields(raw_records):
    row = transform_record(raw_records[0])
    assert row["unique_key"] == 90000001
    assert row["latitude"] == 40.693 and row["longitude"] == -73.99
    assert row["resolution_hours"] == 2.5
    row2 = transform_record(raw_records[1])
    assert row2["agency"] == "HPD"
    assert row2["borough"] == "MANHATTAN"
    assert row2["city"] == "NEW YORK"
    assert row2["open_data_channel_type"] == "PHONE"
    assert row2["resolution_hours"] is None


def test_zero_zero_coordinates_become_null(raw_records):
    row = transform_record(raw_records[2])
    assert row["latitude"] is None and row["longitude"] is None


def test_all_caps_labels_are_folded_to_title_case():
    from pipeline.transform import canonical_label
    assert canonical_label("HEAT/HOT WATER") == "Heat/Hot Water"
    assert canonical_label("Heat/Hot Water") == "Heat/Hot Water"
    assert canonical_label("DOF Property - Reduction Issue") == "DOF Property - Reduction Issue"
