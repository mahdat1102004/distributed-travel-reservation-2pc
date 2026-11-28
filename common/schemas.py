from typing import Any, Dict, Literal, Optional

from pydantic import BaseModel, ConfigDict, Field


class APIModel(BaseModel):
    model_config = ConfigDict(extra="ignore")


class PrepareRequest(APIModel):
    tx_id: str = Field(..., min_length=1)
    resource_id: str = Field(..., min_length=1)
    quantity: int = Field(..., ge=1)


class TransactionRequest(APIModel):
    tx_id: str = Field(..., min_length=1)


class PrepareResponse(APIModel):
    tx_id: str
    vote: Literal["VOTE_COMMIT", "VOTE_ABORT"]
    reason: str


class AcknowledgeResponse(APIModel):
    tx_id: str
    status: Literal["ACK"] = "ACK"
    note: str


class HealthResponse(APIModel):
    status: Literal["READY", "RECOVERING"]
    server: str


class ChaosConfigRequest(APIModel):
    crash_before_vote: Optional[bool] = None
    crash_after_vote_log: Optional[bool] = None
    crash_after_vote_reply: Optional[bool] = None
    crash_after_commit_log: Optional[bool] = None
    delay_ms: Optional[int] = Field(default=None, ge=0)
    drop_response: Optional[bool] = None


class ErrorResponse(APIModel):
    detail: str


class StateResponse(APIModel):
    server: str
    status: str
    resources: Dict[str, Any]
    locks: Dict[str, str]
    tentative: Dict[str, Any]
    chaos: Dict[str, Any]
    tx_history: Dict[str, Any] = Field(default_factory=dict)
    applied_lsn: int = 0


class WALResponse(APIModel):
    server: str
    lines: list[Dict[str, Any]]
