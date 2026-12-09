import uuid
from sqlalchemy import Column, String, Integer, Date
from sqlalchemy.dialects.postgresql import UUID
from app.database import Base
import uuid
from sqlalchemy import (Column, String, Integer, Date, BigInteger, Text, DateTime, ForeignKey, Index, CheckConstraint, func)
from sqlalchemy.dialects.postgresql import UUID, JSONB
from app.database import Base

class DispensaryRecord(Base):
    __tablename__ = "dispensary"

    id = Column(UUID(as_uuid=True), primary_key=True, default=uuid.uuid4)
    patient_code = Column(String, nullable=False)
    accounting_group = Column(String, nullable=False, index=True)
    registration_date = Column(Date, nullable=False)
    periodicity_months = Column(Integer, nullable=False)
    last_examination_date = Column(Date, nullable=False)

class Task(Base):
    __tablename__ = "tasks"
    __table_args__ = (
        CheckConstraint("status IN ('queued','running','done','failed')",
                        name="ck_tasks_status"),
        Index("idx_tasks_status_created", "status", "created_at"),
    )

    id = Column(BigInteger, primary_key=True, autoincrement=True)
    record_id = Column(UUID(as_uuid=True),
                       ForeignKey("dispensary.id", ondelete="CASCADE"),
                       nullable=False)
    status = Column(Text, nullable=False, server_default="queued")
    seed = Column(Integer, nullable=False)
    attempts = Column(Integer, nullable=False, server_default="0")
    max_attempts = Column(Integer, nullable=False, server_default="3")
    token = Column(BigInteger, nullable=False, server_default="0")
    lease_until = Column(DateTime(timezone=True))
    worker_id = Column(Text)
    created_at = Column(DateTime(timezone=True), nullable=False,
                        server_default=func.now())
    started_at = Column(DateTime(timezone=True))
    finished_at = Column(DateTime(timezone=True))


class TaskResult(Base):
    __tablename__ = "task_results"

    task_id = Column(BigInteger, ForeignKey("tasks.id", ondelete="CASCADE"),
                     primary_key=True)
    token = Column(BigInteger, nullable=False)
    worker_id = Column(Text)
    result = Column(JSONB, nullable=False)
    created_at = Column(DateTime(timezone=True), nullable=False,
                        server_default=func.now())