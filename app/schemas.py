from datetime import date, datetime
from typing import Any, List, Optional
from uuid import UUID
from pydantic import BaseModel, ConfigDict, Field

class DispensaryBase(BaseModel):
    patient_code: str
    accounting_group: str
    registration_date: date
    periodicity_months: int = Field(..., ge=1, le=24)
    last_examination_date: date

class DispensaryCreate(DispensaryBase):
    pass

class DispensaryOut(DispensaryBase):
    id: UUID

    class Config:
        from_attributes = True

class DispensaryListOut(BaseModel):
    items: List[DispensaryOut]
    total: int

class TaskOut(BaseModel):
    model_config = ConfigDict(from_attributes=True)

    id: int
    record_id: UUID
    status: str
    seed: int
    attempts: int
    max_attempts: int
    token: int
    lease_until: Optional[datetime] = None
    worker_id: Optional[str] = None
    created_at: datetime
    started_at: Optional[datetime] = None
    finished_at: Optional[datetime] = None
    result: Optional[dict[str, Any]] = None

class TaskListOut(BaseModel):
    items: List[TaskOut]
    total: int