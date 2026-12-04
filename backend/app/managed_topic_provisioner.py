"""Background entry point for managed Kafka topic provisioning."""

from .db import Database
from .repositories.sqlalchemy.managed_topics import SqlAlchemyManagedTopicStore
from .services.implementations.managed_topics import ManagedTopicService


class ManagedTopicProvisioner(ManagedTopicService):
    def __init__(self, database: Database, admin, metadata, password_file, timeout: int = 10):
        super().__init__(SqlAlchemyManagedTopicStore(database), admin, metadata,
                         password_file, timeout)
