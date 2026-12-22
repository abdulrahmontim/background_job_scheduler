from pydantic import BaseModel, Field, field_validator
from typing import Optional

from app.models.job import JobStatus
from datetime import datetime
from uuid import UUID

# The largest value the integer column can hold.
MAX_INTERVAL_SECONDS = 2**31 - 1


class JobCreate(BaseModel):
    type: str = Field(min_length=1, max_length=50)
    payload: dict
    priority: int = Field(default=3, ge=1, le=3)
    scheduled_at: datetime
    interval: Optional[int] = Field(default=None, ge=1, le=MAX_INTERVAL_SECONDS)
    dependencies: list[str] = []

    model_config = {"extra": "forbid"}

    @field_validator("dependencies")
    @classmethod
    def must_be_uuids(cls, value: list[str]) -> list[str]:
        # Stored as JSON, so keep them as strings in one standard form.
        return [str(UUID(item)) for item in value]

class JobResponse(BaseModel):
    id: UUID
    type: str
    status: JobStatus
    payload: dict
    priority: int
    effective_priority: int
    scheduled_at: datetime
    created_at: datetime
    retry_count: int
    interval: Optional[int] = None
    dependencies: list[str] = Field(default_factory=list)

    model_config = {"from_attributes": True}