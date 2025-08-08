from fastapi import FastAPI
from api.routes import router as api_router
from container import Container
from event_handlers import register_event_subscribers

container = Container()
container.wire(packages=["api", "event_handlers"])

app = FastAPI(title="Orchestration Service API")

# Optionally, store the container in app state for access in routes/middleware
app.container = container

# Register event bus subscribers on startup
register_event_subscribers()

# Include API routes
app.include_router(api_router, prefix="/api")

# Optionally, add a root endpoint
@app.get("/")
async def root():
    return {"message": "Welcome to the Orchestration Service API"}
