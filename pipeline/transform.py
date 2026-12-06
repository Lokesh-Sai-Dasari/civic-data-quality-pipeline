"""Transform: normalize raw Socrata records into typed, tidy rows."""
from datetime import datetime

COLUMNS = [
    "unique_key", "created_date", "closed_date", "agency", "agency_name",
    "complaint_type", "descriptor", "location_type", "incident_zip",
    "incident_address", "city", "borough", "status", "community_board",
    "open_data_channel_type", "latitude", "longitude", "resolution_hours",
]

NULL_TOKENS = {"", "N/A", "NA", "UNSPECIFIED", "NULL", "NONE"}


def clean_str(value):
    if value is None:
        return None
    value = " ".join(str(value).split())  # collapse internal whitespace
    return None if value.upper() in NULL_TOKENS else value


def parse_ts(value):
    """Socrata floating timestamps look like 2026-11-20T00:00:11.000 -> ISO seconds."""
    value = clean_str(value)
    if value is None:
        return None
    try:
        return datetime.fromisoformat(value.replace("Z", "")).replace(microsecond=0).isoformat()
    except ValueError:
        return None


def parse_float(value):
    value = clean_str(value)
    if value is None:
        return None
    try:
        return float(value)
    except ValueError:
        return None


def parse_int(value):
    value = clean_str(value)
    try:
        return int(value) if value is not None else None
    except ValueError:
        return None


def normalize_zip(value):
    value = clean_str(value)
    if value is None:
        return None
    return value.split("-")[0].strip()  # ZIP+4 -> ZIP5; format is validated by a rule


def canonical_label(value):
    """Some agencies send labels in ALL CAPS ("HEAT/HOT WATER") and others in title
    case ("Heat/Hot Water") for the same category; fold the all-caps ones."""
    value = clean_str(value)
    return value.title() if value and value.isupper() else value


def upper(value):
    value = clean_str(value)
    return value.upper() if value else None


def transform_record(raw: dict) -> dict:
    created = parse_ts(raw.get("created_date"))
    closed = parse_ts(raw.get("closed_date"))
    hours = None
    if created and closed:
        delta = datetime.fromisoformat(closed) - datetime.fromisoformat(created)
        hours = round(delta.total_seconds() / 3600, 3)
    lat, lon = parse_float(raw.get("latitude")), parse_float(raw.get("longitude"))
    if lat == 0.0 and lon == 0.0:  # (0, 0) is a placeholder, not a location
        lat = lon = None
    return {
        "unique_key": parse_int(raw.get("unique_key")),
        "created_date": created,
        "closed_date": closed,
        "agency": upper(raw.get("agency")),
        "agency_name": clean_str(raw.get("agency_name")),
        "complaint_type": canonical_label(raw.get("complaint_type")),
        "descriptor": canonical_label(raw.get("descriptor")),
        "location_type": clean_str(raw.get("location_type")),
        "incident_zip": normalize_zip(raw.get("incident_zip")),
        "incident_address": clean_str(raw.get("incident_address")),
        "city": upper(raw.get("city")),
        "borough": upper(raw.get("borough")),
        "status": clean_str(raw.get("status")),
        "community_board": clean_str(raw.get("community_board")),
        "open_data_channel_type": upper(raw.get("open_data_channel_type")),
        "latitude": lat,
        "longitude": lon,
        "resolution_hours": hours,
    }
