import argparse
import os
import threading
from datetime import datetime, timezone
from typing import Dict, Literal, Optional

import uvicorn
from fastapi import FastAPI, HTTPException, Request
from fastapi.middleware.cors import CORSMiddleware
from pydantic import BaseModel, Field

from common import config


class DecisionUpdate(BaseModel):
    tx_id: str = Field(..., min_length=1)
    decision: Literal["GLOBAL_COMMIT", "GLOBAL_ABORT", "WAITING"]


def create_app(default_decision: str = "GLOBAL_ABORT") -> FastAPI:
    if default_decision not in ("GLOBAL_COMMIT", "GLOBAL_ABORT", "WAITING"):
        raise ValueError("Invalid default decision")
    app = FastAPI(title="Standalone Mock Coordinator")
    app.add_middleware(
        CORSMiddleware,
        allow_origins=["*"],
        allow_methods=["GET", "POST"],
        allow_headers=["*"],
    )
    app.state.default_decision = default_decision
    app.state.decisions = {}
    app.state.queries = []
    app.state.lock = threading.RLock()

    @app.get("/transaction_status/{tx_id}")
    def transaction_status(tx_id: str, request: Request):
        with app.state.lock:
            decision = app.state.decisions.get(tx_id, app.state.default_decision)
            app.state.queries.append(
                {
                    "tx_id": tx_id,
                    "decision": decision,
                    "client": request.client.host if request.client else None,
                    "ts": datetime.now(timezone.utc).isoformat(),
                }
            )
        return {"tx_id": tx_id, "decision": decision}

    @app.post("/mock/decision")
    def update_decision(request: DecisionUpdate):
        with app.state.lock:
            app.state.decisions[request.tx_id] = request.decision
        return {"status": "UPDATED", "tx_id": request.tx_id, "decision": request.decision}

    @app.get("/mock/queries")
    def queries():
        with app.state.lock:
            return {"queries": list(app.state.queries)}

    @app.get("/mock/state")
    def state():
        with app.state.lock:
            return {
                "default_decision": app.state.default_decision,
                "decisions": dict(app.state.decisions),
                "queries": list(app.state.queries[-50:]),
            }

    @app.post("/mock/reset")
    def reset():
        with app.state.lock:
            app.state.decisions.clear()
            app.state.queries.clear()
            app.state.default_decision = default_decision
        return {"status": "RESET", "default_decision": app.state.default_decision}

    @app.post("/mock/default")
    def update_default(payload: Dict[str, str]):
        decision = payload.get("decision")
        if decision not in ("GLOBAL_COMMIT", "GLOBAL_ABORT", "WAITING"):
            raise HTTPException(status_code=400, detail="Invalid default decision")
        with app.state.lock:
            app.state.default_decision = decision
        return {"status": "UPDATED", "decision": decision}

    return app


def main() -> None:
    parser = argparse.ArgumentParser(description="Controllable mock 2PC Coordinator")
    parser.add_argument("--host", default=config.BIND_HOST)
    parser.add_argument("--port", type=int, default=int(os.getenv("MOCK_COORD_PORT", str(config.COORD_PORT))))
    parser.add_argument(
        "--default-decision",
        default=os.getenv("MOCK_COORD_DECISION", "GLOBAL_ABORT"),
        choices=["GLOBAL_COMMIT", "GLOBAL_ABORT", "WAITING"],
    )
    args = parser.parse_args()
    uvicorn.run(create_app(args.default_decision), host=args.host, port=args.port, log_level="warning")


if __name__ == "__main__":
    main()
