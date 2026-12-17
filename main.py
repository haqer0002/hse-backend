from contextlib import asynccontextmanager

from fastapi import FastAPI, Request, Response, status
from fastapi.exceptions import RequestValidationError
from fastapi.openapi.utils import get_openapi
from fastapi.responses import JSONResponse
from prometheus_client import CONTENT_TYPE_LATEST, generate_latest

import database
from cache import prediction_cache
from observability.middleware import observe_request
from observability.tracing import configure_logging
from routers.health import router as health_router
from routers.moderation import router as moderation_router
from routers.users import router as user_router
from services.prediction import ModelBusy, ModelError, ModelTimeout


@asynccontextmanager
async def lifespan(app: FastAPI):
    configure_logging("api")
    async with database.connection_pool(), prediction_cache.client:
        yield


app = FastAPI(lifespan=lifespan)
app.middleware("http")(observe_request)
app.include_router(health_router)
app.include_router(user_router)
app.include_router(moderation_router)


@app.get("/")
async def root():
    return {"message": "Hello World"}


@app.exception_handler(RequestValidationError)
async def validation_error_handler(
    request: Request, exc: RequestValidationError
) -> JSONResponse:
    errors = [
        {"loc": error["loc"], "msg": error["msg"], "type": error["type"]}
        for error in exc.errors()
    ]
    return JSONResponse(
        status_code=status.HTTP_400_BAD_REQUEST,
        content={"detail": errors},
    )


@app.get("/metrics", include_in_schema=False)
async def metrics():
    return Response(generate_latest(), media_type=CONTENT_TYPE_LATEST)


@app.exception_handler(database.DatabaseUnavailable)
async def database_unavailable(request: Request, exc: database.DatabaseUnavailable):
    return JSONResponse({"detail": str(exc)}, status_code=503)


@app.exception_handler(ModelTimeout)
@app.exception_handler(ModelError)
async def model_unavailable(request: Request, exc: Exception):
    return JSONResponse(
        {"detail": f"{exc}. Try /async_predict"}, status_code=503
    )


@app.exception_handler(ModelBusy)
async def model_busy(request: Request, exc: ModelBusy):
    return JSONResponse(
        {"detail": "Model busy"}, status_code=503, headers={"Retry-After": "1"}
    )


def custom_openapi() -> dict:
    if app.openapi_schema is None:
        app.openapi_schema = get_openapi(
            title=app.title, version=app.version, routes=app.routes
        )
        # Валидация возвращает 400 вместо 422
        for path in app.openapi_schema["paths"].values():
            for operation in path.values():
                operation["responses"].pop("422", None)
    return app.openapi_schema


app.openapi = custom_openapi
