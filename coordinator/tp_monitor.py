import asyncio
import logging
import os
from contextlib import asynccontextmanager
from uuid import uuid4
from weakref import WeakValueDictionary

import httpx
import uvicorn
from fastapi import FastAPI, HTTPException, Query
from fastapi.middleware.cors import CORSMiddleware
from pydantic import BaseModel, ConfigDict, Field

from common import config
from common.schemas import HealthResponse, PrepareResponse, TransactionRequest
from coordinator.coord_recovery import ABORT, COMMIT, Registry, trace
from coordinator.coord_wal import CoordinatorWAL


RM_SERVERS = {"flight": "AIRLINE", "hotel": "HOTEL"}


class Booking(BaseModel):
    model_config = ConfigDict(extra="forbid", str_strip_whitespace=True)
    idempotency_token: str = Field(min_length=1)
    flight_id: str = Field(min_length=1)
    flight_qty: int = Field(ge=1, strict=True)
    hotel_id: str = Field(min_length=1)
    hotel_qty: int = Field(ge=1, strict=True)


class Chaos(BaseModel):
    model_config = ConfigDict(extra="forbid")
    crash_after_votes_collected: bool = False
    crash_after_decision_log: bool = False
    delay_ms: int = Field(default=0, ge=0, lt=config.COORDINATOR_TIMEOUT * 1000)


class Monitor(Registry):
    """One event loop owns all state. No await between checking and logging a transition."""

    def __init__(self, wal, client):
        self.urls = {"flight": config.AIRLINE_URL, "hotel": config.HOTEL_URL}
        if not self.valid_participants():
            raise ValueError("Airline and Hotel require distinct, non-empty RM URLs")
        super().__init__(wal)
        self.client = client
        self.chaos = Chaos()
        self.tasks = set()
        self.resource_locks = WeakValueDictionary()
        self.retry_transport = os.getenv("COORD_RETRY_TRANSPORT", "0") == "1"

    def valid_participants(self):
        return (self.urls.keys() == RM_SERVERS.keys()
                and all(self.urls.values())
                and len({httpx.URL(url) for url in self.urls.values()}) == len(RM_SERVERS))

    def spawn(self, coroutine):
        task = asyncio.create_task(coroutine)
        self.tasks.add(task)
        task.add_done_callback(self.tasks.discard)
        return task

    def begin_transaction(self, request):
        data = request.model_dump()
        existing = self.tokens.get(request.idempotency_token)
        if existing:
            if existing.booking != data:
                raise HTTPException(409, "Token belongs to another booking")
            return existing, False
        key = "Tx_" + uuid4().hex
        self.wal.append("START_2PC", key, idempotency_token=request.idempotency_token,
                        booking=data)
        tx = self.register(key, data)
        trace(f"{key} Started -> Log START_2PC")
        return tx, True

    async def rpc(self, name, path, payload):
        # Student 2 identifies the RM on /health, not on votes or ACKs.
        url = self.urls[name]
        health = await self.client.get(url + "/health")
        if health.status_code != 200:
            health.raise_for_status()
            raise ValueError("Unexpected health response")
        info = HealthResponse.model_validate(health.json())
        if info.server != RM_SERVERS[name]:
            raise ValueError(f"Expected {RM_SERVERS[name]}, reached {info.server}")
        if info.status != "READY":
            return None
        response = await self.client.post(url + path, json=payload)
        if response.status_code == 200:
            body = response.json()
            if not isinstance(body, dict) or body.get("server", info.server) != info.server:
                raise ValueError("Wrong resource manager")
        return response

    async def vote(self, tx, name):
        """Return the RM's vote, or None and a reason when no valid vote arrived."""
        payload = dict(tx_id=tx.tx_id, resource_id=tx.booking[name + "_id"],
                       quantity=tx.booking[name + "_qty"])
        backoff = 0.05
        while True:
            try:
                response = await self.rpc(name, "/prepare", payload)
                status = response.status_code if response is not None else 503
                if status == 200:
                    vote = PrepareResponse.model_validate(response.json())
                    if vote.tx_id != tx.tx_id:
                        return None, "Wrong transaction ID"
                    return vote.vote, vote.reason
                if status != 503 and not (self.retry_transport and status == 504):
                    return None, f"HTTP {response.status_code}"
            except httpx.HTTPError as exc:
                if not self.retry_transport:
                    return None, type(exc).__name__
            except ValueError as exc:
                logging.error("Invalid %s vote: %s", name, exc)
                return None, "Invalid vote or RM identity"
            await asyncio.sleep(backoff)
            backoff = min(0.5, backoff * 2)

    async def acknowledge(self, tx, name):
        if not self.urls.get(name):
            return None
        path = "/commit" if tx.decision == COMMIT else "/abort"
        try:
            response = await self.rpc(name, path, {"tx_id": tx.tx_id})
            if response is None:
                return None
            if response.status_code == 200:
                data = response.json()
                if (isinstance(data, dict) and data.get("tx_id") == tx.tx_id
                        and data.get("status") == "ACK"):
                    trace(f"Recv ACK from {RM_SERVERS[name]} ({tx.tx_id})")
                    return name
            logging.error("[COORD] %s %s %s invalid ACK HTTP %s", tx.tx_id, name,
                          path, response.status_code)
        except (httpx.HTTPError, ValueError) as exc:
            logging.warning("[COORD] %s %s retry: %s", tx.tx_id, name, exc)
        return None

    async def deliver(self, tx, pending, retry=False):
        if not retry:
            trace(f"Multicast {tx.decision} ({tx.tx_id})")
        while pending:
            if retry:
                await asyncio.sleep(config.DECISION_RETRY_INTERVAL)
            replies = await asyncio.gather(*(self.acknowledge(tx, name) for name in pending))
            pending.difference_update(replies)
            if pending and not retry:
                self.spawn(self.deliver(tx, pending, retry=True))
                return
        self.wal.append("TX_COMPLETE", tx.tx_id)
        tx.complete = True
        trace(f"Recv ACK from all -> Log TX_COMPLETE ({tx.tx_id})")
        outcome = "Committed" if tx.decision == COMMIT else "Aborted"
        trace(f"{tx.tx_id} {outcome} Cleanly.", source="SYSTEM")

    async def finalize(self, tx, decision, message, cause):
        self.decide(tx, decision, message, cause)
        if self.chaos.crash_after_decision_log:
            trace(f"Chaos crash_after_decision_log -> exit ({tx.tx_id})")
            os._exit(1)
        delivery = self.spawn(self.deliver(tx, set(RM_SERVERS)))
        # Keep the normal synchronous ACK path, but bound client wait on a down RM.
        await asyncio.wait({delivery}, timeout=min(0.5, config.COORDINATOR_TIMEOUT))
        if delivery.done():
            delivery.result()
        return tx.result()

    async def abort_transaction(self, tx, reason="Explicit abort",
                                cause="Recv ABORT_TRANSACTION"):
        if tx.decision == COMMIT:
            raise HTTPException(409, "Commit is irreversible")
        if tx.decision == ABORT:
            return tx.result()
        return await self.finalize(tx, ABORT, reason, cause)

    async def end_transaction(self, tx):
        if tx.running or tx.decision != "WAITING":
            return tx.result()
        tx.running = True
        # Acquire in the same order for every booking. Unrelated trips can overlap.
        flight = self.resource_locks.setdefault(("flight", tx.booking["flight_id"]), asyncio.Lock())
        hotel = self.resource_locks.setdefault(("hotel", tx.booking["hotel_id"]), asyncio.Lock())
        async with flight, hotel:
            if tx.decision != "WAITING":  # cancelled while queued
                return tx.result()
            return await self.collect_votes(tx)

    async def collect_votes(self, tx):
        if not self.valid_participants():
            return await self.abort_transaction(tx, "Invalid Airline/Hotel configuration",
                                                "Invalid configuration")
        self.wal.append("WAIT", tx.tx_id)
        trace(f"Multicast VOTE_REQUEST ({tx.tx_id})")
        tasks = {asyncio.create_task(self.vote(tx, name)): name for name in RM_SERVERS}
        pending = set(tasks)
        approvals = set()
        deadline = asyncio.get_running_loop().time() + config.COORDINATOR_TIMEOUT
        failure = cause = None
        try:
            while pending and not failure:
                done, pending = await asyncio.wait(
                    pending, timeout=max(0, deadline - asyncio.get_running_loop().time()),
                    return_when=asyncio.FIRST_COMPLETED)
                if not done or asyncio.get_running_loop().time() >= deadline:
                    failure = cause = "Vote timeout"
                    break
                for task in done:
                    vote, reason = task.result()
                    received = f"Recv {vote}" if vote else "No valid vote"
                    trace(f"{received} from {RM_SERVERS[tasks[task]]}: {reason} ({tx.tx_id})")
                    if vote != "VOTE_COMMIT":
                        failure, cause = f"{tasks[task]}: {reason}", received
                        break
                    approvals.add(tasks[task])
        finally:
            for task in pending:
                task.cancel()
            await asyncio.gather(*tasks, return_exceptions=True)
        if tx.decision != "WAITING":
            return tx.result()
        if failure:
            return await self.abort_transaction(tx, failure, cause)
        if approvals != RM_SERVERS.keys():
            return await self.abort_transaction(tx, "Missing participant vote", "Missing vote")
        if self.chaos.crash_after_votes_collected:
            trace(f"Chaos crash_after_votes_collected -> exit ({tx.tx_id})")
            os._exit(1)
        return await self.finalize(tx, COMMIT, "Both participants voted commit",
                                   "Recv VOTE_COMMIT from all")


@asynccontextmanager
async def lifespan(app):
    # Uvicorn closes idle connections after 5 s. Drop them earlier, because reusing one
    # as it closes looks like a failed RM and would abort a valid booking.
    async with httpx.AsyncClient(timeout=config.COORDINATOR_TIMEOUT, trust_env=False,
                                 limits=httpx.Limits(keepalive_expiry=2)) as client:
        monitor = Monitor(CoordinatorWAL(config.STORAGE_DIR), client)
        app.state.monitor = monitor
        for tx in monitor.transactions.values():
            if not tx.complete:
                monitor.spawn(monitor.deliver(tx, set(RM_SERVERS)))
        try:
            yield
        finally:
            for task in monitor.tasks:
                task.cancel()
            await asyncio.gather(*monitor.tasks, return_exceptions=True)


app = FastAPI(title="Travel TP Monitor", lifespan=lifespan)
app.add_middleware(CORSMiddleware, allow_origins=["null"],
                   allow_origin_regex=r"https?://(localhost|127[.]0[.]0[.]1)(:[0-9]+)?",
                   allow_methods=["GET", "POST"],
                   allow_headers=["Content-Type"])


@app.get("/health")
async def health():
    return {"status": "READY", "server": "COORD"}


@app.post("/book")
async def book(request: Booking):
    monitor = app.state.monitor
    await asyncio.sleep(monitor.chaos.delay_ms / 1000)
    tx, fresh = monitor.begin_transaction(request)
    if fresh:
        return await asyncio.shield(monitor.spawn(monitor.end_transaction(tx)))
    return tx.result()


@app.post("/begin_transaction")
async def begin_transaction(request: Booking):
    tx, _ = app.state.monitor.begin_transaction(request)
    return tx.result()


def lookup(request):
    tx = app.state.monitor.transactions.get(request.tx_id)
    if not tx or not tx.booking:
        raise HTTPException(404, "Unknown transaction")
    return tx


@app.post("/end_transaction")
async def end_transaction(request: TransactionRequest):
    monitor = app.state.monitor
    return await asyncio.shield(monitor.spawn(monitor.end_transaction(lookup(request))))


@app.post("/abort_transaction")
async def abort_transaction(request: TransactionRequest):
    monitor = app.state.monitor
    return await asyncio.shield(monitor.spawn(monitor.abort_transaction(lookup(request))))


@app.get("/transactions/{tx_id}")
async def client_status(tx_id: str):
    return lookup(TransactionRequest(tx_id=tx_id)).result()


@app.get("/transaction_status/{tx_id}")
async def transaction_status(tx_id: str):
    return app.state.monitor.transaction_status(tx_id)


@app.post("/chaos/config")
async def chaos_config(request: Chaos):
    monitor = app.state.monitor
    monitor.chaos = monitor.chaos.model_copy(update=request.model_dump(exclude_unset=True))
    return {"status": "UPDATED", "config": monitor.chaos}


@app.get("/wal")
async def wal(limit: int = Query(30, ge=1, le=1000)):
    return {"server": "COORD", "lines": app.state.monitor.wal.lines[-limit:]}


if __name__ == "__main__":
    uvicorn.run(app, host=config.BIND_HOST, port=config.COORD_PORT)
