"""API HTTP (FastAPI): ramo síncrono do Pix + consultas e revisão de alertas."""

from __future__ import annotations

import uuid
from contextlib import asynccontextmanager
from pathlib import Path
from typing import Literal

from fastapi import FastAPI, Header, Query, Request, Response
from fastapi.exceptions import RequestValidationError
from fastapi.responses import FileResponse, JSONResponse
from pydantic import BaseModel, Field

from . import __version__
from . import telemetry as tel
from .ai import evaluation
from .ai.model import RiskModel
from .config import Settings
from .domain import ApiProblem, PixRequest, money
from .errors import IdempotencyConflict
from .repo_base import build_repo
from .service import PixService

PROBLEM = "application/problem+json"


def _problem(status: int, title: str, detail: str, request: Request) -> JSONResponse:
    return JSONResponse(
        {"type": "about:blank", "title": title, "status": status, "detail": detail,
         "instance": request.url.path},
        status_code=status, media_type=PROBLEM,
    )


class ResolveBody(BaseModel):
    decision: Literal["CONFIRMED_FRAUD", "FALSE_POSITIVE"]
    analyst: str = Field(min_length=2, max_length=80)


def create_app(repo=None, settings: Settings | None = None, clock=None) -> FastAPI:
    settings = settings or Settings.from_env()
    repo = repo or build_repo(settings)
    service = PixService(repo, settings, clock) if clock else PixService(repo, settings)

    @asynccontextmanager
    async def lifespan(_app: FastAPI):
        yield
        repo.close()

    app = FastAPI(title="Serviço Pix (simulação)", version=__version__, lifespan=lifespan)
    tel.instrument_fastapi(app)
    model_holder: dict[str, RiskModel] = {}  # o modelo só é treinado se /model/evaluation for chamado

    @app.exception_handler(ApiProblem)
    async def _api_problem(request: Request, exc: ApiProblem):
        return _problem(exc.status, exc.title, exc.detail, request)

    @app.exception_handler(IdempotencyConflict)
    async def _conflict(request: Request, _exc: IdempotencyConflict):
        return _problem(422, "Idempotency-Key reutilizada com outro corpo",
                        "Use uma nova chave para um pagamento diferente.", request)

    @app.exception_handler(RequestValidationError)
    async def _validation(request: Request, exc: RequestValidationError):
        detail = "; ".join(f"{'.'.join(map(str, e['loc']))}: {e['msg']}" for e in exc.errors())
        return _problem(422, "Requisição inválida", detail, request)

    @app.get("/health")
    def health():
        return {"status": "ok", "version": __version__, "backend": settings.backend,
                "ai_enabled": settings.ai_enabled}

    @app.post("/pix", status_code=201)
    def create_pix(
        body: PixRequest,
        response: Response,
        idempotency_key: str | None = Header(default=None, alias="Idempotency-Key"),
        correlation_id: str | None = Header(default=None, alias="X-Correlation-Id"),
    ):
        corr = (correlation_id or str(uuid.uuid4()))[:64]
        payment = service.pay(body, idempotency_key, corr)
        response.headers["X-Correlation-Id"] = corr
        if payment.replayed:
            response.status_code = 200
            response.headers["Idempotent-Replayed"] = "true"
        return {
            "end_to_end_id": payment.end_to_end_id,
            "status": payment.status,
            "reason": payment.reason,
            "amount": format(money(payment.amount), "f"),
            "payee_key": payment.payee_key,
            "created_at": payment.created_at.isoformat(),
        }

    @app.get("/pix/{end_to_end_id}")
    def get_pix(end_to_end_id: str, request: Request):
        p = repo.get_payment(end_to_end_id)
        if p is None:
            raise ApiProblem(404, "Pagamento não encontrado", end_to_end_id)
        return {"end_to_end_id": p.end_to_end_id, "status": p.status, "reason": p.reason,
                "amount": format(money(p.amount), "f"), "created_at": p.created_at.isoformat()}

    @app.get("/payments")
    def payments(limit: int = Query(30, ge=1, le=200)):
        return repo.list_payments(limit)

    @app.get("/alerts")
    def alerts(limit: int = Query(30, ge=1, le=200), all_decisions: bool = False):
        return repo.list_decisions(limit, only_alerts=not all_decisions)

    @app.post("/alerts/{alert_id}/resolve")
    def resolve(alert_id: int, body: ResolveBody):
        if not repo.resolve_alert(alert_id, body.decision, body.analyst):
            raise ApiProblem(404, "Alerta não encontrado ou já resolvido", str(alert_id))
        tel.ai_alerts_resolved.add(1, {"decision": body.decision})
        return {"id": alert_id, "review_status": body.decision, "reviewed_by": body.analyst}

    @app.get("/model/evaluation")
    def model_evaluation(window_hours: float = Query(24, gt=0, le=24 * 30),
                         label_days: float = Query(7, gt=0, le=90),
                         baseline: Literal["synthetic", "previous"] = "synthetic"):
        """Avaliação do modelo na hora (drift, precisão pelos alertas revisados, fila de revisão)."""
        model = model_holder.get("m") or model_holder.setdefault("m", RiskModel())
        report = evaluation.run(repo, model, window_hours, label_days, baseline)
        evaluation.publish_metrics(report)
        return report.to_dict()

    @app.get("/stats")
    def stats():
        return repo.stats()

    @app.get("/", include_in_schema=False)
    def dashboard():
        return FileResponse(Path(__file__).parent / "static" / "index.html")

    return app


def app_factory() -> FastAPI:  # uvicorn --factory pix.api:app_factory
    tel.configure("pix-api")
    return create_app()
