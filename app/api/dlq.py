from uuid import UUID

from fastapi import APIRouter, Depends, HTTPException

from app.dependencies import get_dlq_service
from app.schemas.dlq import DLQResponse
from app.services.dlq_service import DLQService

router = APIRouter()

@router.get("", response_model=list[DLQResponse])
async def get_dead_letters(service: DLQService = Depends(get_dlq_service)):
    return await service.list_entries()

@router.post("/{dlq_id}/retry")
async def retry_dead_letter(dlq_id: UUID, service: DLQService = Depends(get_dlq_service)):
    job = await service.retry(dlq_id)
    if not job:
        raise HTTPException(status_code=404, detail="DLQ entry not found")

    return {"message": f"Job resurrected from DLQ. Job ID: {job.id}"}
