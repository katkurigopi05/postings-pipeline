"""Synthetic job-posting event schema and deterministic seeded generator.

All data is fabricated from small built-in lists so the pipeline never scrapes
external sites or handles real personal data.
"""

from __future__ import annotations

import json
import random
import uuid
from dataclasses import asdict, dataclass
from datetime import datetime, timedelta, timezone

INGESTED_SOURCE = "synthetic_generator_v1"

# Fixed default anchor keeps generate_events(n, seed=...) byte-for-byte
# deterministic across wall-clock times while spanning multiple days for
# daily aggregation and 7-day moving-average analytics.
DEFAULT_REFERENCE_TIME = datetime(2026, 12, 1, 12, 0, 0, tzinfo=timezone.utc)
DEFAULT_SPREAD_DAYS = 14

ROLES: tuple[str, ...] = (
    "data_engineer",
    "analytics_engineer",
    "backend_engineer",
    "ml_engineer",
    "platform_engineer",
)

WORK_MODES: tuple[str, ...] = ("remote", "hybrid", "onsite")

ROLE_TITLES: dict[str, tuple[str, ...]] = {
    "data_engineer": (
        "Data Engineer",
        "Senior Data Engineer",
        "Streaming Data Engineer",
    ),
    "analytics_engineer": (
        "Analytics Engineer",
        "Senior Analytics Engineer",
        "BI & Analytics Engineer",
    ),
    "backend_engineer": (
        "Backend Software Engineer",
        "Senior Backend Engineer",
        "Distributed Systems Engineer",
    ),
    "ml_engineer": (
        "Machine Learning Engineer",
        "Senior ML Engineer",
        "Applied ML Engineer",
    ),
    "platform_engineer": (
        "Data Platform Engineer",
        "Senior Platform Engineer",
        "Infrastructure Engineer",
    ),
}

# Skills are scoped by role (with shared overlap like Python and SQL) so
# downstream mart queries show realistic skill rankings per role.
ROLE_SKILLS: dict[str, tuple[str, ...]] = {
    "data_engineer": (
        "Python",
        "SQL",
        "Kafka",
        "Airflow",
        "dbt",
        "Spark",
        "PostgreSQL",
        "Docker",
        "Databricks",
    ),
    "analytics_engineer": (
        "SQL",
        "dbt",
        "Python",
        "PostgreSQL",
        "Airflow",
        "Spark",
        "Databricks",
        "Git",
    ),
    "backend_engineer": (
        "Python",
        "Go",
        "SQL",
        "PostgreSQL",
        "Kafka",
        "Docker",
        "Kubernetes",
        "Redis",
    ),
    "ml_engineer": (
        "Python",
        "PyTorch",
        "SQL",
        "Spark",
        "Docker",
        "Kubernetes",
        "Airflow",
        "Databricks",
    ),
    "platform_engineer": (
        "Kubernetes",
        "Docker",
        "Terraform",
        "Python",
        "Go",
        "Kafka",
        "PostgreSQL",
        "Linux",
    ),
}

COMPANIES: tuple[str, ...] = (
    "Northwind Analytics",
    "Cedar Creek Data",
    "Redwood Systems",
    "Harborline Labs",
    "Cascade Cloud",
    "Summit Metrics",
    "Boreal Tech",
    "Granite Commerce",
    "Alder Health Systems",
    "Pacific Grid Co",
    "Linden Financial",
    "Juniper Logistics",
)

CITIES: tuple[str, ...] = (
    "Seattle, WA",
    "San Francisco, CA",
    "New York, NY",
    "Austin, TX",
    "Chicago, IL",
    "Boston, MA",
    "Denver, CO",
    "Atlanta, GA",
    "Toronto, ON",
    "Remote",
)


@dataclass(frozen=True)
class JobPostingEvent:
    """Single synthetic job-posting event published to Kafka topic postings.raw."""

    event_id: str
    role: str
    title: str
    company: str
    city: str
    work_mode: str
    skills: list[str]
    salary_min_usd: int
    salary_max_usd: int
    posted_at: str
    ingested_source: str = INGESTED_SOURCE

    def to_dict(self) -> dict[str, object]:
        return asdict(self)

    def to_json(self) -> str:
        return json.dumps(self.to_dict(), sort_keys=True)

    def validate(self) -> None:
        """Raise ValueError if any field violates the event contract."""
        try:
            uuid.UUID(self.event_id)
        except ValueError as exc:
            raise ValueError(f"Invalid event_id UUID: {self.event_id!r}") from exc

        if self.role not in ROLES:
            raise ValueError(f"Unknown role: {self.role!r}")
        if self.work_mode not in WORK_MODES:
            raise ValueError(f"Unknown work_mode: {self.work_mode!r}")
        if not self.title.strip():
            raise ValueError("title must be non-empty")
        if not self.company.strip():
            raise ValueError("company must be non-empty")
        if not self.city.strip():
            raise ValueError("city must be non-empty")
        if not self.skills or len(self.skills) != len(set(self.skills)):
            raise ValueError(f"skills must be non-empty and unique: {self.skills!r}")
        if any(not skill.strip() for skill in self.skills):
            raise ValueError("skills cannot contain blank entries")
        if self.salary_min_usd <= 0:
            raise ValueError(f"salary_min_usd must be positive: {self.salary_min_usd}")
        if self.salary_max_usd < self.salary_min_usd:
            raise ValueError(
                f"salary_max_usd ({self.salary_max_usd}) < salary_min_usd ({self.salary_min_usd})"
            )
        parsed_ts = datetime.fromisoformat(self.posted_at)
        if parsed_ts.tzinfo is None:
            raise ValueError(f"posted_at must include timezone info: {self.posted_at!r}")


def _deterministic_uuid4(rng: random.Random) -> str:
    """Build an RFC 4122 UUIDv4 from the seeded RNG instead of os.urandom."""
    return str(uuid.UUID(int=rng.getrandbits(128), version=4))


def generate_event(
    rng: random.Random,
    *,
    reference_time: datetime = DEFAULT_REFERENCE_TIME,
    spread_days: int = DEFAULT_SPREAD_DAYS,
) -> JobPostingEvent:
    """Generate one valid synthetic JobPostingEvent using the provided RNG."""
    if spread_days < 1:
        raise ValueError("spread_days must be >= 1")

    role = rng.choice(ROLES)
    title = rng.choice(ROLE_TITLES[role])
    company = rng.choice(COMPANIES)
    work_mode = rng.choice(WORK_MODES)
    city = "Remote" if work_mode == "remote" else rng.choice(
        [c for c in CITIES if c != "Remote"]
    )

    skill_pool = ROLE_SKILLS[role]
    skill_count = rng.randint(2, min(5, len(skill_pool)))
    skills = sorted(rng.sample(skill_pool, k=skill_count))

    salary_min = rng.randrange(95_000, 180_000, 5_000)
    salary_max = salary_min + rng.choice((20_000, 25_000, 30_000, 35_000, 40_000))

    # Spread postings uniformly across [reference_time - spread_days, reference_time].
    max_offset_seconds = spread_days * 24 * 60 * 60 - 1
    offset_seconds = rng.randint(0, max_offset_seconds)
    posted_dt = (reference_time - timedelta(seconds=offset_seconds)).astimezone(
        timezone.utc
    )

    event = JobPostingEvent(
        event_id=_deterministic_uuid4(rng),
        role=role,
        title=title,
        company=company,
        city=city,
        work_mode=work_mode,
        skills=skills,
        salary_min_usd=salary_min,
        salary_max_usd=salary_max,
        posted_at=posted_dt.isoformat(),
    )
    event.validate()
    return event


def generate_events(
    count: int,
    *,
    seed: int = 42,
    reference_time: datetime = DEFAULT_REFERENCE_TIME,
    spread_days: int = DEFAULT_SPREAD_DAYS,
) -> list[JobPostingEvent]:
    """Generate `count` deterministic synthetic job postings for a given seed."""
    if count < 0:
        raise ValueError("count must be >= 0")

    # Use a private Random instance so we never mutate Python's global RNG state.
    rng = random.Random(seed)
    return [
        generate_event(rng, reference_time=reference_time, spread_days=spread_days)
        for _ in range(count)
    ]
