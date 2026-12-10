from __future__ import annotations

import threading
import time
import uvicorn
from collections.abc import Callable
from typing import Any

from fastapi import Depends, FastAPI, Header, HTTPException, Request, Response
from starlette.concurrency import run_in_threadpool
from valkey.exceptions import ValkeyError

from distributed_rate_limiter import RateLimiterService


def resolve_client_id(
    request: Request,
    x_api_key: str | None = Header(default=None, alias="X-API-Key"),
) -> str:
    if x_api_key and x_api_key.strip():
        return f"apikey:{x_api_key.strip()}"

    client_ip = request.client.host if request.client is not None else "unknown"
    return f"ip:{client_ip}"


def create_app(limiter_service: RateLimiterService | None = None) -> FastAPI:
    app = FastAPI(title="Valkey Rate Limiter API")
    limiter_service = limiter_service or RateLimiterService()

    def get_limiter() -> RateLimiterService:
        return limiter_service

    async def execute_service_call(
        operation: Callable[..., Any],
        client_id: str,
        response: Response,
        endpoint: str,
        service: RateLimiterService,
    ) -> dict[str, Any]:
        try:
            return await run_in_threadpool(operation, client_id)
        except HTTPException:
            raise
        except (ValkeyError, OSError, ConnectionError) as exc:
            service.logger.error(
                "Valkey operation failed.",
                extra={
                    "event": "VALKEY_UNAVAILABLE",
                    "endpoint": endpoint,
                    "failure_mode": service.settings.failure_mode,
                    "client_id": service._client_log_reference(client_id),
                },
            )
            service.logger.debug(
                "Valkey failure detail.",
                exc_info=exc,
                extra={"event": "VALKEY_FAILURE_DETAIL"},
            )
            if service.settings.failure_mode == "closed":
                raise HTTPException(
                    status_code=503,
                    detail="Rate limiting service is temporarily unavailable.",
                ) from exc

            response.headers["X-RateLimit-Degraded"] = "fail-open"
            return {
                "message": "Request allowed in fail-open mode.",
                "client_id": client_id,
                "requests_numb": -1,
                "ttl_remaining": -1,
            }

    @app.post("/increment")
    async def increment_identified_client(
        response: Response,
        client_id: str = Depends(resolve_client_id),
        service: RateLimiterService = Depends(get_limiter),
    ):
        return await execute_service_call(
            service.increment_client, client_id, response, "increment", service
        )

    @app.post("/increment/fixed-window")
    async def increment_identified_fixed_window_client(
        response: Response,
        client_id: str = Depends(resolve_client_id),
        service: RateLimiterService = Depends(get_limiter),
    ):
        return await execute_service_call(
            service.increment_fixed_window_client,
            client_id,
            response,
            "increment/fixed-window",
            service,
        )

    @app.post("/increment/naive")
    async def increment_identified_naive_client(
        response: Response,
        client_id: str = Depends(resolve_client_id),
        service: RateLimiterService = Depends(get_limiter),
    ):
        return await execute_service_call(
            service.increment_naive_client,
            client_id,
            response,
            "increment/naive",
            service,
        )

    @app.get("/status")
    async def get_identified_client_status(
        response: Response,
        client_id: str = Depends(resolve_client_id),
        service: RateLimiterService = Depends(get_limiter),
    ):
        return await execute_service_call(
            service.get_client_status, client_id, response, "status", service
        )

    @app.post("/reset")
    async def reset_identified_client(
        response: Response,
        client_id: str = Depends(resolve_client_id),
        service: RateLimiterService = Depends(get_limiter),
    ):
        return await execute_service_call(
            service.reset_client, client_id, response, "reset", service
        )

    @app.post("/client/{client_id}")
    async def reset_client(
        response: Response,
        client_id: str,
        service: RateLimiterService = Depends(get_limiter),
    ):
        return await execute_service_call(
            service.reset_client, client_id, response, "client/reset", service
        )

    @app.post("/client/{client_id}/increment")
    async def increment_client(
        response: Response,
        client_id: str,
        service: RateLimiterService = Depends(get_limiter),
    ):
        return await execute_service_call(
            service.increment_client,
            client_id,
            response,
            "client/increment",
            service,
        )

    @app.post("/client/{client_id}/increment/fixed-window")
    async def increment_fixed_window_client(
        response: Response,
        client_id: str,
        service: RateLimiterService = Depends(get_limiter),
    ):
        return await execute_service_call(
            service.increment_fixed_window_client,
            client_id,
            response,
            "client/increment/fixed-window",
            service,
        )

    @app.post("/client/{client_id}/increment/naive")
    async def increment_naive_client(
        response: Response,
        client_id: str,
        service: RateLimiterService = Depends(get_limiter),
    ):
        return await execute_service_call(
            service.increment_naive_client,
            client_id,
            response,
            "client/increment/naive",
            service,
        )

    @app.get("/client/{client_id}")
    async def get_client(
        response: Response,
        client_id: str,
        service: RateLimiterService = Depends(get_limiter),
    ):
        return await execute_service_call(
            service.get_client_status, client_id, response, "client/status", service
        )

    return app


class UvicornServerThread(threading.Thread):
    def __init__(self, host: str, port: int):
        super().__init__(daemon=True)
        self.host = host
        self.port = port
        self.server: uvicorn.Server | None = None

    def run(self) -> None:
        app = create_app()
        config = uvicorn.Config(app, host=self.host, port=self.port, log_level="warning")
        self.server = uvicorn.Server(config)
        self.server.run()

    def wait_until_started(self, timeout: float = 10.0) -> bool:
        deadline = time.time() + timeout
        while time.time() < deadline:
            if self.server and self.server.started:
                return True
            time.sleep(0.05)
        return False

    def stop(self) -> None:
        if self.server is not None:
            self.server.should_exit = True


def run_server(host: str = "0.0.0.0", port: int = 8000) -> None:
    uvicorn.run(create_app(), host=host, port=port)


app = create_app()


if __name__ == "__main__":
    run_server()
