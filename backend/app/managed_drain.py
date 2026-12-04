"""Background entry point for managed source drain reconciliation."""

from .db import Database
from .repositories.sqlalchemy.managed_drain import SqlAlchemyManagedDrainStore
from .services.implementations.managed_drain import ManagedDrainService


class ManagedDrainSupervisor(ManagedDrainService):
    def __init__(self, database: Database, metadata, security, timeout: int = 5):
        super().__init__(SqlAlchemyManagedDrainStore(database), metadata, security, timeout)
