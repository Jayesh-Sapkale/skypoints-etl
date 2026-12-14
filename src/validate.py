"""
Data validation, normalization, and derived-column logic for SkyPoints member records.
"""

from datetime import date, datetime
from typing import Any

from src.logger import get_logger

logger = get_logger(__name__)

# Normalize inconsistent source country codes (e.g., AU, PHIL) to standard ISO-3
COUNTRY_MAP = {
    "USA": "USA",
    "US": "USA",
    "IND": "IND",
    "IN": "IND",
    "AUS": "AUS",
    "AU": "AUS",
    "CAN": "CAN",
    "CA": "CAN",
    "PHIL": "PHL",
    "PHL": "PHL",
}

VALID_TIERS = {"SLV", "GLD", "PLT"}


def clean_str(val: Any) -> str | None:
    """Trim whitespace and convert empty strings or literal 'NULL' to None."""
    if val is None:
        return None
    s = str(val).strip()
    if s == "" or s.upper() == "NULL":
        return None
    return s


def normalize_country(raw_country: str | None) -> str | None:
    """Map raw country code to standardized ISO-3 code, or None if unrecognized."""
    cleaned = clean_str(raw_country)
    if not cleaned:
        return None
    return COUNTRY_MAP.get(cleaned.upper())


def parse_date_flexible(raw_val: str | None, formats: list[str]) -> date | None:
    """
    Attempt to parse a date string using a prioritized list of strptime formats.
    Left-pads 7-digit numeric dates (e.g., '6152022' -> '06152022') seen in USA feeds.
    """
    cleaned = clean_str(raw_val)
    if not cleaned:
        return None

    # Preserve leading zero dropped when source exports dates as integers
    if cleaned.isdigit() and len(cleaned) == 7:
        cleaned = "0" + cleaned

    for fmt in formats:
        try:
            return datetime.strptime(cleaned, fmt).date()
        except ValueError:
            continue
    return None


def compute_age(dob: date | None, as_of: date | None = None) -> int | None:
    """Compute exact age in full years from DOB as of the reference date."""
    if dob is None:
        return None
    ref = as_of or date.today()
    return ref.year - dob.year - ((ref.month, ref.day) < (dob.month, dob.day))


def is_stale_member(
    last_flight_date: date | None,
    as_of: date | None = None,
    threshold_days: int = 90,
) -> bool:
    """
    Return True if the member has not flown in more than `threshold_days` (default 90),
    or if no flight date is recorded.
    """
    if last_flight_date is None:
        return True
    ref = as_of or date.today()
    return (ref - last_flight_date).days > threshold_days


def validate_and_transform_record(
    record: dict[str, Any],
    date_formats: dict[str, list[str]],
    as_of: date | None = None,
) -> tuple[dict[str, Any] | None, str | None]:
    """
    Validate a raw member record and compute derived staging fields.

    Args:
        record: Raw dictionary parsed from flat file or regional CSV.
        date_formats: Mapping of {'enrollment', 'flight', 'dob'} -> list of date formats.
        as_of: Reference date for Age and Stale_Member calculations (defaults to today).

    Returns:
        Tuple of (cleaned_record, None) if valid, or (None, rejection_reason) if invalid.
    """
    errors: list[str] = []

    member_id = clean_str(record.get("member_id"))
    member_name = clean_str(record.get("member_name"))
    country_code = normalize_country(record.get("country"))

    # 1. Mandatory field checks
    if not member_id:
        errors.append("Missing mandatory field: member_id")
    if not member_name:
        errors.append("Missing mandatory field: member_name")
    if not country_code:
        errors.append(f"Invalid or missing country: {record.get('country')}")

    # 2. Date parsing and validity checks
    raw_enroll = clean_str(record.get("enrollment_date"))
    enrollment_date = parse_date_flexible(raw_enroll, date_formats["enrollment"])
    if not raw_enroll:
        errors.append("Missing mandatory field: enrollment_date")
    elif enrollment_date is None:
        errors.append(f"Invalid enrollment_date: {raw_enroll}")

    raw_flight = clean_str(record.get("last_flight_date"))
    last_flight_date = parse_date_flexible(raw_flight, date_formats["flight"])
    if raw_flight and last_flight_date is None:
        errors.append(f"Invalid last_flight_date: {raw_flight}")

    raw_dob = clean_str(record.get("dob"))
    dob = parse_date_flexible(raw_dob, date_formats["dob"])
    if raw_dob and dob is None:
        errors.append(f"Invalid dob: {raw_dob}")

    # 3. Domain & cross-field consistency checks
    tier_code = clean_str(record.get("tier_code"))
    if tier_code and tier_code.upper() not in VALID_TIERS:
        errors.append(f"Invalid tier_code: {tier_code}")

    if enrollment_date and last_flight_date and last_flight_date < enrollment_date:
        errors.append(
            f"last_flight_date ({last_flight_date}) precedes enrollment_date ({enrollment_date})"
        )

    if errors:
        reason = "; ".join(errors)
        logger.warning(
            "Quarantining record | member_id=%s | source=%s | reason=%s",
            member_id,
            record.get("source_file"),
            reason,
        )
        return None, reason

    # 4. Build cleaned staging payload with derived columns
    cleaned = {
        "member_id": member_id,
        "member_name": member_name,
        "enrollment_date": enrollment_date,
        "last_flight_date": last_flight_date,
        "tier_code": tier_code.upper() if tier_code else None,
        "agent_name": clean_str(record.get("agent_name")),
        "state": clean_str(record.get("state")),
        "country_code": country_code,
        "post_code": clean_str(record.get("post_code")),
        "dob": dob,
        "is_active": (clean_str(record.get("is_active")) or "A").upper(),
        "age": compute_age(dob, as_of=as_of),
        "stale_member": is_stale_member(last_flight_date, as_of=as_of),
        "source_file": record.get("source_file"),
        "load_timestamp": record.get("load_timestamp"),
    }
    return cleaned, None