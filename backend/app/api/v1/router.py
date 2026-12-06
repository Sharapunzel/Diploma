from fastapi import APIRouter

from .endpoints.administration import router as administration_router
from .endpoints.agent_control import router as agent_control_router
from .endpoints.agents import router as agents_router
from .endpoints.aggregates import router as aggregates_router
from .endpoints.auth import router as auth_router
from .endpoints.connections import router as connections_router
from .endpoints.detectors import router as detectors_router
from .endpoints.diagnostics import router as diagnostics_router
from .endpoints.ecs import router as ecs_router
from .endpoints.events import router as events_router
from .endpoints.external import router as external_router
from .endpoints.findings import router as findings_router
from .endpoints.health import router as health_router
from .endpoints.home import router as home_router
from .endpoints.ingest_telemetry import router as ingest_telemetry_router
from .endpoints.managed_agents import router as managed_agents_router
from .endpoints.oidc_administration import router as oidc_administration_router
from .endpoints.parsed_logs import router as parsed_logs_router

router = APIRouter(prefix="/api/v1")
router.include_router(health_router)
router.include_router(home_router)
router.include_router(auth_router)
router.include_router(administration_router)
router.include_router(oidc_administration_router)
router.include_router(agents_router)
router.include_router(managed_agents_router)
router.include_router(ingest_telemetry_router)
router.include_router(agent_control_router)
router.include_router(connections_router)
router.include_router(external_router)
router.include_router(ecs_router)
router.include_router(events_router)
router.include_router(parsed_logs_router)
router.include_router(diagnostics_router)
router.include_router(aggregates_router)
router.include_router(detectors_router)
router.include_router(findings_router)
