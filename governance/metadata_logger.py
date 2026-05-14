import logging
from datetime import datetime
from typing import Dict, Optional

from database.db_client import DBClient

logger = logging.getLogger(__name__)


class MetadataLogger:
    def __init__(self, created_by: str = "airflow"):
        self.db = DBClient()
        self.created_by = created_by

    def log_pipeline_start(
        self,
        pipeline_name: str,
        pipeline_id: str,
        source_layer: str,
        target_layer: str,
        dag_id: Optional[str] = None,
        task_id: Optional[str] = None,
        run_id: Optional[str] = None,
    ) -> None:
        now = datetime.utcnow()
        self.db.insert_pipeline_log(
            {
                "pipeline_name": pipeline_name,
                "dag_id": dag_id,
                "task_id": task_id,
                "run_id": run_id or pipeline_id,
                "status": "running",
                "records_in": 0,
                "records_out": 0,
                "records_rejected": 0,
                "source_layer": source_layer,
                "target_layer": target_layer,
                "error_message": None,
                "started_at": now,
                "finished_at": None,
                "duration_seconds": None,
            }
        )

    def log_pipeline_end(
        self,
        pipeline_name: str,
        pipeline_id: str,
        records_in: int,
        records_out: int,
        records_rejected: int,
        duration_seconds: float,
        status: str = "success",
        error_message: Optional[str] = None,
        dag_id: Optional[str] = None,
        task_id: Optional[str] = None,
        run_id: Optional[str] = None,
    ) -> None:
        now = datetime.utcnow()
        self.db.insert_pipeline_log(
            {
                "pipeline_name": pipeline_name,
                "dag_id": dag_id,
                "task_id": task_id,
                "run_id": run_id or pipeline_id,
                "status": status,
                "records_in": records_in,
                "records_out": records_out,
                "records_rejected": records_rejected,
                "source_layer": None,
                "target_layer": None,
                "error_message": error_message,
                "started_at": now,
                "finished_at": now,
                "duration_seconds": duration_seconds,
            }
        )

    def log_lineage(
        self,
        entity_type: str,
        entity_name: str,
        layer: str,
        source_path: Optional[str],
        target_path: Optional[str],
        transformation: Optional[str],
        record_count: Optional[int] = None,
        tags: Optional[list] = None,
    ) -> None:
        self.db.insert_pipeline_metadata(
            {
                "entity_type": entity_type,
                "entity_name": entity_name,
                "layer": layer,
                "source_path": source_path,
                "target_path": target_path,
                "transformation": transformation,
                "record_count": record_count,
                "tags": tags or [],
                "created_by": self.created_by,
            }
        )
