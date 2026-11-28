import argparse
import os
from typing import Optional

import uvicorn
from fastapi import FastAPI, HTTPException, Query
from fastapi.middleware.cors import CORSMiddleware
from fastapi.responses import JSONResponse

from common import config
from common.schemas import (
    AcknowledgeResponse,
    ChaosConfigRequest,
    HealthResponse,
    PrepareRequest,
    PrepareResponse,
    StateResponse,
    TransactionRequest,
    WALResponse,
)
from resource_managers.rm_engine import ProtocolError, ResourceManager


def create_app(
    name: str,
    storage_dir: Optional[str] = None,
    coord_url: Optional[str] = None,
    recovery_poll_interval: Optional[float] = None,
    start_recovery: bool = True,
    defer_recovery: bool = False,
) -> FastAPI:
    engine = ResourceManager(
        name=name,
        storage_dir=storage_dir,
        coord_url=coord_url,
        recovery_poll_interval=recovery_poll_interval,
        start_recovery=start_recovery,
        defer_recovery=defer_recovery,
    )
    app = FastAPI(title="{} Resource Manager".format(name.upper()))
    app.state.engine = engine
    app.add_middleware(
        CORSMiddleware,
        allow_origins=["*"],
        allow_methods=["GET", "POST"],
        allow_headers=["*"],
    )

    @app.exception_handler(ProtocolError)
    def protocol_error_handler(_, exc: ProtocolError):
        return JSONResponse(status_code=exc.status_code, content={"detail": exc.detail})

    @app.get("/health", response_model=HealthResponse)
    def health():
        return engine.health()

    @app.post("/prepare", response_model=PrepareResponse)
    def prepare(request: PrepareRequest):
        result = engine.prepare_transaction(request.tx_id, request.resource_id, request.quantity)
        if engine.take_drop_response():
            raise HTTPException(status_code=504, detail="Injected response loss")
        engine.schedule_vote_reply_crash()
        return result

    @app.post("/commit", response_model=AcknowledgeResponse)
    def commit(request: TransactionRequest):
        result = engine.commit_transaction(request.tx_id)
        if engine.take_drop_response():
            raise HTTPException(status_code=504, detail="Injected response loss")
        return result

    @app.post("/abort", response_model=AcknowledgeResponse)
    def abort(request: TransactionRequest):
        result = engine.abort_transaction(request.tx_id)
        if engine.take_drop_response():
            raise HTTPException(status_code=504, detail="Injected response loss")
        return result

    @app.post("/chaos/config")
    def chaos_config(request: ChaosConfigRequest):
        config_values = request.model_dump(exclude_unset=True)
        if not config_values:
            raise HTTPException(status_code=400, detail="At least one chaos option is required")
        updated = engine.configure_chaos(config_values)
        return {"status": "UPDATED", "config": updated}

    @app.get("/state", response_model=StateResponse)
    def state():
        return engine.snapshot()

    @app.get("/wal", response_model=WALResponse)
    def wal(limit: int = Query(default=30, ge=1)):
        return engine.read_wal(limit)

    if defer_recovery:
        engine.start_background_recovery()
    return app


def main() -> None:
    parser = argparse.ArgumentParser(description="Standalone 2PC resource manager")
    parser.add_argument("--name", default=os.getenv("RM_NAME", "AIRLINE"))
    parser.add_argument("--port", type=int, default=os.getenv("RM_PORT"))
    parser.add_argument("--host", default=config.BIND_HOST)
    args = parser.parse_args()
    default_port = config.HOTEL_PORT if args.name.upper() == "HOTEL" else config.AIRLINE_PORT
    port = args.port if args.port is not None else default_port
    app = create_app(args.name, defer_recovery=True)
    print("[{}] Listening on {}:{}".format(args.name.upper(), args.host, port), flush=True)
    uvicorn.run(app, host=args.host, port=port, log_level="info")


if __name__ == "__main__":
    main()
