"""User templates persist only validated rule content and obey normalizer rights."""

from datetime import UTC, datetime
from types import SimpleNamespace
from uuid import uuid4

from sqlalchemy import select
from sqlalchemy.exc import IntegrityError
from fastapi import FastAPI
from fastapi.responses import JSONResponse
from fastapi.testclient import TestClient

from app.api.v1.endpoints.administration import router
from app.core.errors import DomainError
from app.models import NormalizerTemplate
from app.dependencies import get_normalizer_admin, get_principal
from app.normalization.schema import RULE_EXAMPLE
from app.schemas.administration import NormalizerTemplateCreate
from app.services.implementations.administration import NormalizerAdministration


def test_template_service_saves_only_validated_rule():
    saved = []
    commits = []
    repository = SimpleNamespace(add_template=lambda item: saved.append(item))
    uow = SimpleNamespace(commit=lambda: commits.append(True), rollback=lambda: None)
    engine = SimpleNamespace(compile=lambda rule: None)
    service = NormalizerAdministration(repository, uow, engine)
    data = NormalizerTemplateCreate(name="  sample  ", description="example", rule=RULE_EXAMPLE)
    result = service.create_template(data, uuid4())
    assert commits == [True]
    assert result is saved[0]
    assert result.name == "sample"
    assert result.rule["format_version"] == 1
    assert set(result.__dict__) & {"source_id", "position", "secret", "telemetry"} == set()


def test_template_routes_require_read_and_write_separately():
    at = datetime.now(UTC)
    item = SimpleNamespace(id=uuid4(), name="saved", description=None,
                           rule=RULE_EXAMPLE, created_by_user_id=None,
                           created_at=at, updated_at=at)

    class Service:
        def list_templates(self, limit, offset):
            return [item], 1

        def get_template(self, _id):
            return item

        def create_template(self, _data, _actor):
            return item

        def delete_template(self, _id):
            pass

    rights = set()
    app = FastAPI()
    app.include_router(router)
    @app.exception_handler(DomainError)
    async def domain_error(_request, exc):
        return JSONResponse({"code": exc.code}, status_code=exc.status_code)
    app.dependency_overrides[get_principal] = lambda: (
        None, SimpleNamespace(id=uuid4()), SimpleNamespace(permissions=rights))
    app.dependency_overrides[get_normalizer_admin] = Service
    with TestClient(app) as client:
        assert client.get("/normalizer-templates").status_code == 403
        assert client.get(f"/normalizer-templates/{item.id}").status_code == 403
        rights.add("normalizers.read")
        assert client.get("/normalizer-templates").json()["items"][0]["name"] == "saved"
        assert client.get(f"/normalizer-templates/{item.id}").json()["id"] == str(item.id)
        assert client.post("/normalizer-templates", json={"name": "x", "rule": RULE_EXAMPLE}).status_code == 403
        rights.add("normalizers.write")
        assert client.post("/normalizer-templates", json={"name": "x", "rule": RULE_EXAMPLE}).status_code == 201
        assert client.post("/normalizer-templates", json={"name": "x", "rule": RULE_EXAMPLE,
                                                          "secret": "NO"}).status_code == 422
        assert client.delete(f"/normalizer-templates/{item.id}").status_code == 204


def test_template_database_roundtrip_and_unique_name(isolated_migration_database):
    _, database = isolated_migration_database
    with database.session_factory() as session:
        first = NormalizerTemplate(name="saved", description="synthetic", rule=RULE_EXAMPLE)
        session.add(first)
        session.commit()
        identity = first.id
        session.expire_all()
        loaded = session.scalar(select(NormalizerTemplate).where(NormalizerTemplate.id == identity))
        assert loaded is not None
        assert loaded.rule == RULE_EXAMPLE
        session.add(NormalizerTemplate(name="saved", description=None, rule=RULE_EXAMPLE))
        try:
            session.commit()
        except IntegrityError:
            session.rollback()
        else:
            raise AssertionError("template names must be unique")
        session.delete(session.get(NormalizerTemplate, identity))
        session.commit()
        assert session.get(NormalizerTemplate, identity) is None
