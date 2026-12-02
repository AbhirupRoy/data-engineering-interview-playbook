# Python Time, Time Zones, and Incremental Logic — Detailed Answers

<a id="q-py-time-001"></a>

## Q-PY-TIME-001 — Handle Time, Time Zones, and Watermarks Correctly in Incremental Python Pipelines

[Back to question](../questions/04-python-time-and-incremental-logic.md#q-py-time-001)

### 1. What this tests

Time bugs rarely fail loudly. They silently skip a day, duplicate an hour, or pass on a laptop and fail in a container. The question separates candidates who have chased such a defect from those who recite "use UTC". Listen for the difference between an *instant* and a *wall-clock time*, a declared source zone, and a clock that can be injected.

### 2. Diagnosis of the scenario

| Symptom | Likely cause |
|---|---|
| Works on laptop (IST), differs in container (UTC) | Naive timestamps interpreted in the machine's local zone |
| A day missing after DST | A local-time window that does not exist, or repeats, on the transition day |
| Mixed `NTZ` and `LTZ` values disagree by hours | Conversion between types uses the session time zone |
| Test fails around midnight | Test reads the real clock |
| Watermark string cannot be compared safely | No zone, no fixed format |

The first three are partly **data-contract problems**: the source must declare what its timestamps mean. The rest are Python design problems.

### 3. Naive versus aware

A naive `datetime` has no zone; an aware one does. Python refuses to order or subtract the two mixed (`TypeError`), but `==` quietly returns `False`, which hides bugs in membership tests and dictionary keys. `datetime.utcnow()` returns a *naive* value that merely looks like UTC and has been deprecated since Python 3.12; `datetime.now(timezone.utc)` returns an aware one.

Rule: aware UTC inside the pipeline; convert at the edges; reject naive values at boundaries rather than guessing.

### 4. Instants versus wall-clock time

An instant is a point on the timeline. A local wall-clock time is a label that needs a zone and a rule to become an instant. In `America/New_York` in 2026:

- `2026-03-08 02:30` **does not exist** (clocks jump from 02:00 to 03:00).
- `2026-11-01 01:30` **occurs twice** (once in EDT, once in EST), one hour apart.
- `Asia/Kolkata` has no DST, so neither problem occurs there.

Source naive timestamps therefore need a declared zone, and ambiguous or nonexistent values must follow an explicit policy (reject, quarantine, or a documented rule such as earlier occurrence), not an accident of library defaults.

### 5. Reference implementation

The original implementation was tested with `pytest` (11 tests, including the DST cases above). This revision adds invalid-policy and canonical-format checks; the expanded suite has not yet been rerun:

~~~python
from __future__ import annotations

from dataclasses import dataclass
from datetime import date, datetime, timedelta, timezone
from typing import Protocol
from zoneinfo import ZoneInfo

UTC = timezone.utc
_WM_FORMAT = "%Y-%m-%dT%H:%M:%S.%fZ"


class Clock(Protocol):
    def now(self) -> datetime: ...


class SystemClock:
    def now(self) -> datetime:
        return datetime.now(UTC)  # aware; never datetime.utcnow()


@dataclass
class FixedClock:
    """Deterministic clock for tests; advance it explicitly."""

    instant: datetime

    def __post_init__(self) -> None:
        require_aware(self.instant)

    def now(self) -> datetime:
        return self.instant

    def advance(self, **delta: float) -> None:
        self.instant += timedelta(**delta)


def require_aware(value: datetime) -> datetime:
    if value.tzinfo is None or value.tzinfo.utcoffset(value) is None:
        raise ValueError(f"naive datetime is not allowed here: {value!r}")
    return value


def to_utc(value: datetime) -> datetime:
    return require_aware(value).astimezone(UTC)


def classify_local(naive: datetime, zone: str) -> str:
    """Return 'ok', 'ambiguous' (clock repeats) or 'nonexistent' (clock skips)."""
    if naive.tzinfo is not None:
        raise ValueError("expected a naive wall-clock value")
    tz = ZoneInfo(zone)
    first = naive.replace(tzinfo=tz, fold=0)
    second = naive.replace(tzinfo=tz, fold=1)
    if first.utcoffset() != second.utcoffset():
        # Same wall time maps to two offsets: either it repeats (fall back)
        # or it does not exist (spring forward). A round trip tells them apart.
        round_trip = first.astimezone(UTC).astimezone(tz).replace(tzinfo=None)
        return "ambiguous" if round_trip == naive else "nonexistent"
    return "ok"


def wall_clock_to_utc(naive: datetime, zone: str, *, on_ambiguous: str = "reject") -> datetime:
    """Interpret a naive source timestamp in a *declared* zone, rejecting DST traps."""
    if on_ambiguous not in {"reject", "earlier", "later"}:
        raise ValueError("on_ambiguous must be 'reject', 'earlier', or 'later'")
    kind = classify_local(naive, zone)
    if kind == "nonexistent":
        raise ValueError(f"{naive} does not exist in {zone}")
    if kind == "ambiguous" and on_ambiguous == "reject":
        raise ValueError(f"{naive} is ambiguous in {zone}; source must carry an offset")
    fold = 1 if kind == "ambiguous" and on_ambiguous == "later" else 0
    return naive.replace(tzinfo=ZoneInfo(zone), fold=fold).astimezone(UTC)


def business_date(instant: datetime, zone: str) -> date:
    return to_utc(instant).astimezone(ZoneInfo(zone)).date()


def format_watermark(value: datetime) -> str:
    return to_utc(value).strftime(_WM_FORMAT)


def parse_watermark(text: str) -> datetime:
    if not text.endswith("Z"):
        raise ValueError(f"watermark must be UTC and end with 'Z': {text!r}")
    parsed = datetime.strptime(text, _WM_FORMAT).replace(tzinfo=UTC)
    if format_watermark(parsed) != text:
        raise ValueError(f"watermark is not in canonical UTC format: {text!r}")
    return parsed


def extraction_window(
    last_watermark: datetime,
    clock: Clock,
    *,
    lookback: timedelta,
    safety_lag: timedelta,
) -> tuple[datetime, datetime] | None:
    """Half-open window [lower, upper). Upper is captured once, before reading."""
    if lookback < timedelta(0) or safety_lag < timedelta(0):
        raise ValueError("lookback and safety_lag must be non-negative")
    upper = to_utc(clock.now()) - safety_lag
    lower = to_utc(last_watermark) - lookback
    return None if lower >= upper else (lower, upper)
~~~

Design points:
- `require_aware` and `to_utc` reject naive input at the boundary.
- `classify_local` detects ambiguous and nonexistent wall-clock times so conversion can reject or follow a stated rule.
- `Clock` is a tiny protocol. Production uses `SystemClock`; tests use `FixedClock`, which is advanced explicitly.
- The watermark is serialized as fixed-format UTC ISO 8601 with a trailing `Z` and parsed strictly, so a string without a zone fails loudly instead of being interpreted locally.
- `extraction_window` captures the upper bound once from the injected clock, subtracts a safety lag so recent late-committing rows are not skipped, and returns a half-open interval `[lower, upper)` with an overlap lookback. De-duplication downstream makes the overlap harmless (see [Q-ING-API-002](../../06-data-ingestion/questions/01-api-ingestion-reliability-and-framework-design.md#q-ing-api-002)).

### 6. Tests

~~~python
from datetime import datetime, timedelta, timezone

import pytest

from timeutil import (
    FixedClock, business_date, classify_local, extraction_window,
    format_watermark, parse_watermark, to_utc, wall_clock_to_utc,
)

UTC = timezone.utc


def test_naive_and_aware_do_not_compare():
    naive = datetime(2026, 11, 28, 10, 0)
    aware = datetime(2026, 11, 28, 10, 0, tzinfo=UTC)
    with pytest.raises(TypeError):
        _ = naive < aware
    assert naive != aware  # equality quietly returns False instead of raising


def test_to_utc_rejects_naive():
    with pytest.raises(ValueError):
        to_utc(datetime(2026, 11, 28, 10, 0))


@pytest.mark.parametrize(
    "naive, zone, expected",
    [
        (datetime(2026, 3, 8, 2, 30), "America/New_York", "nonexistent"),   # spring forward
        (datetime(2026, 11, 1, 1, 30), "America/New_York", "ambiguous"),    # fall back
        (datetime(2026, 11, 1, 3, 0), "America/New_York", "ok"),
        (datetime(2026, 11, 1, 1, 30), "Asia/Kolkata", "ok"),               # no DST
    ],
)
def test_classify_local(naive, zone, expected):
    assert classify_local(naive, zone) == expected


def test_wall_clock_conversion_rejects_traps_and_accepts_normal_times():
    with pytest.raises(ValueError):
        wall_clock_to_utc(datetime(2026, 3, 8, 2, 30), "America/New_York")
    with pytest.raises(ValueError):
        wall_clock_to_utc(datetime(2026, 11, 1, 1, 30), "America/New_York")
    with pytest.raises(ValueError):
        wall_clock_to_utc(datetime(2026, 11, 1, 1, 30), "America/New_York", on_ambiguous="guess")
    # 01:30 EDT and 01:30 EST are one hour apart when the caller picks a rule explicitly
    first = wall_clock_to_utc(datetime(2026, 11, 1, 1, 30), "America/New_York", on_ambiguous="earlier")
    later = wall_clock_to_utc(datetime(2026, 11, 1, 1, 30), "America/New_York", on_ambiguous="later")
    assert later - first == timedelta(hours=1)
    assert first == datetime(2026, 11, 1, 5, 30, tzinfo=UTC)
    assert wall_clock_to_utc(datetime(2026, 11, 1, 3, 0), "America/New_York") == datetime(2026, 11, 1, 8, 0, tzinfo=UTC)


def test_business_date_differs_from_utc_date():
    instant = datetime(2026, 3, 9, 3, 30, tzinfo=UTC)
    assert instant.date().isoformat() == "2026-03-09"
    assert business_date(instant, "America/New_York").isoformat() == "2026-03-08"


def test_watermark_round_trip_and_strictness():
    wm = datetime(2026, 11, 28, 10, 15, 30, 123456, tzinfo=UTC)
    text = format_watermark(wm)
    assert text == "2026-11-28T10:15:30.123456Z"
    assert parse_watermark(text) == wm
    with pytest.raises(ValueError):
        parse_watermark("2026-11-28 10:15:30")  # no zone: reject instead of guessing
    with pytest.raises(ValueError):
        parse_watermark("2026-11-28T10:15:30.1Z")  # non-canonical fractional precision


def test_extraction_window_is_deterministic_with_fixed_clock():
    clock = FixedClock(datetime(2026, 11, 28, 12, 0, tzinfo=UTC))
    last = datetime(2026, 11, 28, 11, 0, tzinfo=UTC)
    window = extraction_window(last, clock, lookback=timedelta(minutes=10), safety_lag=timedelta(minutes=5))
    assert window == (datetime(2026, 11, 28, 10, 50, tzinfo=UTC), datetime(2026, 11, 28, 11, 55, tzinfo=UTC))
    clock.advance(minutes=30)
    assert extraction_window(last, clock, lookback=timedelta(minutes=10), safety_lag=timedelta(minutes=5))[1] == datetime(2026, 11, 28, 12, 25, tzinfo=UTC)


def test_no_window_when_clock_has_not_moved_past_the_lag():
    clock = FixedClock(datetime(2026, 11, 28, 11, 3, tzinfo=UTC))
    last = datetime(2026, 11, 28, 11, 0, tzinfo=UTC)
    assert extraction_window(last, clock, lookback=timedelta(0), safety_lag=timedelta(minutes=5)) is None
~~~

Covered: naive/aware comparison behavior, DST classification (nonexistent, ambiguous, normal, no-DST zone), conversion policies, business date versus UTC date, watermark round trip and strictness, a deterministic window, and the no-window case.

Injected clock versus a clock-patching library: patching can be convenient for legacy code, but a global freeze can hide code that reads the clock in several places or mixes frozen and real time. An injected clock makes the dependency visible in the signature and lets one test advance time deliberately.

### 7. Snowflake timestamp types

| Type | Meaning | Time zone effect |
|---|---|---|
| `TIMESTAMP_NTZ` | Wall-clock value with no zone | None; the value is stored as written |
| `TIMESTAMP_LTZ` | An instant, interpreted and displayed in the session time zone | The session `TIMEZONE` parameter changes what you see and how conversions happen |
| `TIMESTAMP_TZ` | An instant plus a stored offset | The offset travels with the value |

Converting `NTZ` to `LTZ` interprets the wall-clock value in the session zone, so the same stored value can mean different instants for sessions with different zones. In a pipeline, choose one representation for event time (often UTC instants), set the session time zone explicitly, and document the choice. The connector's `timezone` connection setting and the Snowflake `TIMEZONE` parameter both matter; verify the combination with a round-trip test in a real session. Check current behavior in the [Snowflake date and time documentation](https://docs.snowflake.com/en/sql-reference/data-types-datetime).

### 8. Business date versus UTC date

"Yesterday" depends on a zone. The instant `2026-03-09 03:30Z` is `2026-03-09` in UTC but `2026-03-08 23:30` in New York, so a daily report keyed by UTC date and one keyed by New York date disagree for that instant. Decide the business zone, store it in metadata, and compute business dates from instants with `business_date` rather than slicing a string.

### 9. Equal timestamps and watermarks

If two rows share `updated_at` and the watermark is "greater than the maximum seen", the second row can be skipped when the first batch ends between them. Mitigations: an overlap window with de-duplication by key and version, a strictly increasing tiebreaker (a sequence or ID), and advancing the watermark only after the extracted interval is durably published. A time-only watermark is a weak ordering unless the source guarantees it.

### Follow-up answers

1. A naive datetime has no time-zone information; an aware datetime has a usable `tzinfo` and offset. Ordering/subtraction between naive and aware values raises `TypeError`; equality returns false. `datetime.utcnow()` returns a naive value, so prefer `datetime.now(timezone.utc)`.
2. An instant identifies one point on the timeline; a wall-clock value needs a zone to identify an instant. During a fall-back transition a local time can occur twice; during spring-forward a local time can be nonexistent. The New York examples are in section 4.
3. Establish the source's IANA time-zone identifier and semantics first. Reject or quarantine nonexistent values; require an offset or apply a documented earlier/later policy to ambiguous values. Never infer the zone from the machine.
4. `TIMESTAMP_NTZ` stores wall-clock fields without a zone; `TIMESTAMP_LTZ` stores an instant and displays/converts using the session time zone; `TIMESTAMP_TZ` stores an instant with an offset. Mixed types can create inconsistent interpretations, especially when NTZ is converted using different session zones. See section 7.
5. Store a canonical aware UTC watermark, for example ISO 8601 with `Z`. Use a half-open interval `[lower, upper)`, capture upper once, subtract a safety lag, and overlap the lower bound for late commits; deduplicate the overlap. See section 5.
6. "Yesterday" is defined in the business zone, not necessarily UTC. Convert the instant into the declared business zone before extracting its date. See section 8.
7. Inject a clock interface and use a fixed clock in tests so the dependency is explicit and time can be advanced deterministically. Global clock patching can be useful for legacy code but should not hide code that reads time through other paths.
8. Test both DST transitions (ambiguous and nonexistent local times), ordinary dates, UTC/business-zone midnight boundaries, leap day, equal timestamps, empty/reversed windows, and watermark serialization round trips.

### Challenge prompt answers

1. A time-only watermark can split equal-timestamp rows across batches and skip one. Use an overlap window plus deterministic deduplication and a stable tiebreaker (such as source sequence/ID); advance the watermark only after the interval is durably published.
2. A global freeze can hide code that reads the clock outside the patched path, mixes frozen and real time, or depends on elapsed-time behavior. Inject a clock into the logic under test and test explicit advancement.
3. No. "Local time" must name the source time zone and define DST ambiguity/nonexistence handling, precision, and whether offsets are supplied. Without that contract the same string can represent different instants.

### 11. Evaluation signals

- **Weak:** "Use UTC everywhere" with no mechanism; uses `datetime.now()` in logic; stores naive strings.
- **Competent:** Uses aware UTC datetimes and ISO strings; knows `utcnow()` is naive.
- **Strong:** Declares source zones, handles DST traps, injects a clock, and tests transition dates.
- **Exceptional:** Treats time representation as a data contract, aligns Snowflake types and session zone, and designs the watermark for equal timestamps and late commits.

**Red flags:** interpreting naive values in the machine zone; comparing watermarks as strings of unknown format; fixing flaky time tests by sleeping.

### 12. Interviewer calibration

Accept `pytz` or `zoneinfo` and any clock-injection style. Require that the candidate can produce a nonexistent or ambiguous time and say what the pipeline does with it. DST rules vary by region and year; the 2026 dates here are for `America/New_York` and were checked in the tests.

The code above was executed with `pytest` on Python 3.12. Snowflake timestamp behavior is from documentation, not executed against an account.
