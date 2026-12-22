import os
import logging
from fastapi import FastAPI
from fastapi.staticfiles import StaticFiles

from app.auth import PasswordMiddleware
from app.api.router import router as api_router
from app.logging_config import configure_logging

configure_logging()
logging.getLogger("sqlalchemy.engine").setLevel(logging.WARNING)

app = FastAPI(
    title="Distributed Background Job Scheduler",
    description="API and Telemetry Dashboard"
)

# The dashboard is served from this same address, so no other site needs access.
# Do not add CORS for "*": the browser remembers the password, and other sites
# could then use the API in the name of whoever is logged in.
app.add_middleware(PasswordMiddleware)

# 1. Mount the API Routes
app.include_router(api_router, prefix="/api")

# 2. Mount the Frontend Dashboard
frontend_dir = os.path.join(os.path.dirname(os.path.dirname(__file__)), "frontend")

if os.path.exists(frontend_dir):
    app.mount("/", StaticFiles(directory=frontend_dir, html=True), name="frontend")
else:
    print(f"Warning: Frontend directory not found at {frontend_dir}")