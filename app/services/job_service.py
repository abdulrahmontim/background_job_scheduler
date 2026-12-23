from sqlalchemy.ext.asyncio import AsyncSession
from app.database import get_db

from typing import Optional
from datetime import datetime, timezone, timedelta
from uuid import UUID

from app.repositories.job_repository import JobQuery
from app.models.job import Job, JobStatus
from app.schemas.job import JobCreate
# from app.repositories.dlq_repository import DLQQuery


class JobService:
    def __init__(self, query: JobQuery):
        self.query = query

    async def create_job(
        self, data: JobCreate
    ):
        missing = await self.query.find_missing_ids([UUID(d) for d in data.dependencies])
        if missing:
            raise ValueError(f"Unknown dependencies: {', '.join(str(m) for m in missing)}")

        job = Job(
            type=data.type,
            payload=data.payload,
            scheduled_at=data.scheduled_at,
            interval=data.interval,
            priority=data.priority,
            effective_priority=data.priority,
            dependencies=data.dependencies or [],
        )
        
        created_job = await self.query.create_job(job)
        return created_job
    

    async def list_jobs(self, status: JobStatus | None = None, limit: int = 50, offset: int = 0):
        response = await self.query.list_jobs(status=status, limit=limit, offset=offset)
        return response
    
    
    async def get_job_by_id(self, job_id: UUID):
        response = await self.query.get_job_by_id(job_id)
        return response
    
    
    async def cancel_job(self, job_id: UUID):
        
        job = await self.query.get_job_for_update(job_id)
        
        if not job:
            return None
        
        if job.status == JobStatus.COMPLETED:
            raise ValueError("Cannot cancel a completed job.")
        
        return await self.query.cancel_job(job_id)

        

    async def get_pending_due_jobs(self):
        return await self.query.get_pending_due_jobs()


