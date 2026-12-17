from time import perf_counter

from fastapi import Request
from fastapi.responses import JSONResponse
from starlette.routing import Match, Route

from observability import metrics
from observability.tracing import logger, trace


def route_path(request: Request) -> str:
    route = request.scope.get("route")
    if route is not None:
        return route.path
    for route in request.app.routes:
        if isinstance(route, Route) and route.matches(request.scope)[0] == Match.FULL:
            return route.path
    return "unmatched"


async def observe_request(request: Request, call_next):
    measure = request.url.path not in {"/metrics", "/health/live", "/health/ready"}
    with trace(request.headers.get("X-Request-ID")) as request_id:
        if measure:
            metrics.http_in_flight.inc()
        started = perf_counter()
        status = 500
        try:
            response = await call_next(request)
            status = response.status_code
        except Exception:
            logger.exception("Unhandled application error")
            response = JSONResponse({"detail": "Internal Server Error"}, status_code=500)
        finally:
            if measure:
                metrics.http_in_flight.dec()
                path = route_path(request)
                metrics.http_requests.labels(request.method, path, str(status)).inc()
                duration = perf_counter() - started
                metrics.http_duration.labels(request.method, path).observe(duration)
                logger.info("%s %s %s", request.method, path, status)
        response.headers["X-Request-ID"] = request_id
        return response
