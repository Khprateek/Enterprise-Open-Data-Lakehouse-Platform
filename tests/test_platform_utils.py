"""Unit and portability tests for configuration utilities, maintenance GC, and runner scripts."""

import importlib.util
import io
import json
import os
import unittest
from datetime import datetime, timezone
from pathlib import Path
from unittest.mock import MagicMock, patch

from pyspark_jobs.utils import spark_session
from pyspark_jobs.utils.logging_utils import configure_logging, get_logger
from pyspark_jobs.utils.pyspark_env_config import get_lakehouse_config, load_project_env

PROJECT_ROOT = Path(__file__).resolve().parent.parent


def _load_module(rel_path: str, mod_name: str):
    spec = importlib.util.spec_from_file_location(mod_name, PROJECT_ROOT / rel_path)
    module = importlib.util.module_from_spec(spec)
    assert spec is not None and spec.loader is not None
    spec.loader.exec_module(module)
    return module


class RunnerScriptsTests(unittest.TestCase):
    """Tests for cross-platform Spark runner scripts."""

    def test_shell_runners_exist_and_guard_tty(self):
        stems = [
            "run_iceberg_stream",
            "run_iceberg_transform",
            "run_iceberg_batch_transform",
            "run_iceberg_maintenance",
        ]
        for stem in stems:
            cmd_path = PROJECT_ROOT / "scripts" / f"{stem}.cmd"
            sh_path = PROJECT_ROOT / "scripts" / f"{stem}.sh"
            self.assertTrue(cmd_path.is_file(), f"Missing {cmd_path}")
            self.assertTrue(sh_path.is_file(), f"Missing {sh_path}")
            sh_text = sh_path.read_text(encoding="utf-8")
            self.assertNotIn("docker exec -it", sh_text)

        # Verify Airflow DAG uses Apache Kafka KRaft and includes S3A JARs for checkpoints
        dag_src = (
            PROJECT_ROOT / "orchestration" / "airflow" / "dags" / "dag_supply_chain_lakehouse.py"
        ).read_text(encoding="utf-8")
        self.assertIn("org.apache.hadoop:hadoop-aws:3.3.4", dag_src)
        self.assertIn("Apache Kafka (KRaft)", dag_src)
        self.assertNotIn("localstack", dag_src.lower())

        # Verify Compose topology uses Apache Kafka KRaft + one-shot topic init cleanly
        compose_src = (PROJECT_ROOT / "docker-compose.yml").read_text(encoding="utf-8")
        self.assertIn("apache/kafka:3.9.1", compose_src)
        self.assertIn("KAFKA_PROCESS_ROLES", compose_src)
        self.assertIn("kafka-init:", compose_src)
        self.assertNotIn("zookeeper", compose_src.lower())

    def test_load_project_env_respects_existing_env_vars(self):
        with patch.dict(os.environ, {"S3_ENDPOINT": "https://override.example.com"}, clear=True):
            fake_env = PROJECT_ROOT / ".env.example"
            self.assertTrue(load_project_env(fake_env))
            self.assertEqual(os.environ["S3_ENDPOINT"], "https://override.example.com")
            self.assertEqual(os.environ["KAFKA_SALES_TOPIC"], "sales_events")

    def test_streaming_and_maintenance_jobs_use_shared_factory_and_s3fileio(self):
        for rel in (
            "pyspark_jobs/streaming/04_iceberg_stream.py",
            "pyspark_jobs/streaming/06_iceberg_transform.py",
            "pyspark_jobs/streaming/06_iceberg_maintenance.py",
        ):
            src = (PROJECT_ROOT / rel).read_text(encoding="utf-8")
            self.assertIn("get_spark_session", src)
            self.assertNotIn("SparkSession.builder", src)
            self.assertNotIn("ResolvingFileIO", src)

        for rel in (
            "pyspark_jobs/streaming/04_iceberg_stream.py",
            "pyspark_jobs/streaming/06_iceberg_transform.py",
        ):
            src = (PROJECT_ROOT / rel).read_text(encoding="utf-8")
            self.assertIn("complex_transforms.schemas", src)
            self.assertIn("complex_transforms.normalization", src)


class UtilsTests(unittest.TestCase):
    """Tests for shared PySpark environment configuration and logging helpers."""

    def test_get_lakehouse_config_respects_env_overrides(self):
        env_vars = {
            "SPARK_ENV": "cluster",
            "NESSIE_URI": "http://nessie:19120/api/v1",
            "S3_ENDPOINT": "http://s3:8333",
            "TRINO_PORT": "18080",
            "SPARK_SHUFFLE_PARTITIONS": "16",
        }
        with patch.dict(os.environ, env_vars, clear=False):
            cfg = get_lakehouse_config()

        self.assertEqual(cfg.env, "cluster")
        self.assertEqual(cfg.nessie_uri, "http://nessie:19120/api/v1")
        self.assertEqual(cfg.s3_endpoint, "http://s3:8333")
        self.assertEqual(cfg.trino_port, 18080)
        self.assertEqual(cfg.spark_shuffle_partitions, 16)

    def test_configure_logging_sets_logger_without_error(self):
        configure_logging("INFO")
        log = get_logger("test.lakehouse")
        self.assertEqual(log.name, "test.lakehouse")

    def test_get_spark_session_preserves_spark_submit_master_and_partitions_in_cluster(self):
        mock_conf = MagicMock()
        mock_conf.contains.side_effect = lambda key: key in {
            "spark.master",
            "spark.sql.shuffle.partitions",
        }
        mock_builder = MagicMock()
        mock_builder.config.return_value = mock_builder

        clean_env = {
            k: v
            for k, v in os.environ.items()
            if k not in {"SPARK_MASTER_URL", "SPARK_SHUFFLE_PARTITIONS", "NESSIE_URI", "S3_ENDPOINT"}
        }
        with (
            patch.dict(os.environ, clean_env, clear=True),
            patch("pyspark_jobs.utils.spark_session.SparkConf", return_value=mock_conf),
            patch("pyspark_jobs.utils.spark_session.SparkSession.builder", mock_builder),
        ):
            spark_session.get_spark_session(env="cluster", app_name="TestCluster")

        mock_conf.setMaster.assert_not_called()
        set_calls = dict(call.args for call in mock_conf.set.call_args_list)
        self.assertNotIn("spark.sql.shuffle.partitions", set_calls)
        self.assertEqual(set_calls["spark.sql.catalog.nessie.uri"], "http://nessie:19120/api/v1")
        self.assertEqual(set_calls["spark.sql.catalog.nessie.s3.endpoint"], "http://s3:8333")
        self.assertEqual(set_calls["spark.hadoop.fs.s3a.connection.ssl.enabled"], "false")
        self.assertEqual(
            set_calls["spark.sql.catalog.nessie.io-impl"], "org.apache.iceberg.aws.s3.S3FileIO"
        )

    def test_get_spark_session_enables_tls_and_auto_region_for_cloudflare_r2(self):
        mock_conf = MagicMock()
        mock_conf.contains.return_value = False
        mock_builder = MagicMock()
        mock_builder.config.return_value = mock_builder

        r2_env = {
            "S3_ENDPOINT": "https://abc123.r2.cloudflarestorage.com",
            "AWS_REGION": "auto",
            "AWS_ACCESS_KEY_ID": "r2-key",
            "AWS_SECRET_ACCESS_KEY": "r2-secret",
        }
        with (
            patch.dict(os.environ, r2_env, clear=True),
            patch("pyspark_jobs.utils.spark_session.SparkConf", return_value=mock_conf),
            patch("pyspark_jobs.utils.spark_session.SparkSession.builder", mock_builder),
        ):
            spark_session.get_spark_session(env="cluster", app_name="TestR2")

        set_calls = dict(call.args for call in mock_conf.set.call_args_list)
        self.assertEqual(
            set_calls["spark.sql.catalog.nessie.s3.endpoint"],
            "https://abc123.r2.cloudflarestorage.com",
        )
        self.assertEqual(set_calls["spark.sql.catalog.nessie.s3.region"], "auto")
        self.assertEqual(set_calls["spark.hadoop.fs.s3a.endpoint.region"], "auto")
        self.assertEqual(set_calls["spark.hadoop.fs.s3a.connection.ssl.enabled"], "true")
        self.assertEqual(set_calls["spark.sql.catalog.nessie.s3.path-style-access"], "true")

    def test_get_spark_session_defaults_local_master_when_unset(self):
        mock_conf = MagicMock()
        mock_conf.contains.return_value = False
        mock_builder = MagicMock()
        mock_builder.config.return_value = mock_builder

        clean_env = {k: v for k, v in os.environ.items() if k != "SPARK_MASTER_URL"}
        with (
            patch.dict(os.environ, clean_env, clear=True),
            patch("pyspark_jobs.utils.spark_session.SparkConf", return_value=mock_conf),
            patch("pyspark_jobs.utils.spark_session.SparkSession.builder", mock_builder),
        ):
            spark_session.get_spark_session(env="local", app_name="TestLocal")

        mock_conf.setMaster.assert_called_once_with("local[*]")

    def test_get_spark_session_honors_spark_master_url_and_rejects_invalid_env(self):
        mock_conf = MagicMock()
        mock_conf.contains.return_value = False
        mock_builder = MagicMock()
        mock_builder.config.return_value = mock_builder

        with (
            patch.dict(os.environ, {"SPARK_MASTER_URL": "spark://spark-master:7077"}, clear=False),
            patch("pyspark_jobs.utils.spark_session.SparkConf", return_value=mock_conf),
            patch("pyspark_jobs.utils.spark_session.SparkSession.builder", mock_builder),
        ):
            spark_session.get_spark_session(env="cluster", app_name="TestOverride")

        mock_conf.setMaster.assert_called_once_with("spark://spark-master:7077")

        with self.assertRaises(ValueError):
            spark_session.get_spark_session(env="staging")


class IcebergMaintenanceTests(unittest.TestCase):
    """Tests for guarded Nessie GC, 3-day orphan buffer, and safe maintenance order."""

    @classmethod
    def setUpClass(cls):
        cls.maint = _load_module(
            "pyspark_jobs/streaming/06_iceberg_maintenance.py", "iceberg_maintenance_mod"
        )

    def test_maintenance_config_defaults_and_safety_floor(self):
        with patch.dict(os.environ, {}, clear=True):
            cfg = self.maint.MaintenanceConfig.from_env()
        self.assertEqual(cfg.snapshot_retention_hours, 24)
        self.assertEqual(cfg.snapshot_retain_last, 10)
        self.assertEqual(cfg.orphan_retention_hours, 72)

        with (
            patch.dict(os.environ, {"ORPHAN_RETENTION_HOURS": "6"}, clear=True),
            self.assertRaises(ValueError),
        ):
            self.maint.MaintenanceConfig.from_env()

    def test_build_maintenance_statements_safe_order_and_3day_buffer(self):
        now = datetime(2026, 12, 26, 12, 0, 0, tzinfo=timezone.utc)
        cfg = self.maint.MaintenanceConfig()
        stmts = self.maint.build_maintenance_statements(
            "nessie.sales.raw_events", cfg=cfg, now_utc=now, run_gc=True
        )
        names = [name for name, _ in stmts]
        self.assertEqual(
            names,
            ["expire_snapshots", "remove_orphan_files", "rewrite_data_files", "rewrite_manifests"],
        )
        self.assertIn("2026-12-25 12:00:00.000000", stmts[0][1])
        self.assertIn("retain_last => 10", stmts[0][1])
        self.assertIn("2026-12-23 12:00:00.000000", stmts[1][1])
        self.assertIn("dry_run => false", stmts[1][1])

    def test_nessie_branch_guard_blocks_gc_when_extra_refs_exist(self):
        multi_ref_payload = json.dumps(
            {"references": [{"name": "main", "type": "BRANCH"}, {"name": "wap_stage", "type": "BRANCH"}]}
        ).encode("utf-8")

        class _FakeResp(io.BytesIO):
            def __enter__(self):
                return self

            def __exit__(self, *args):
                return False

        with patch("urllib.request.urlopen", return_value=_FakeResp(multi_ref_payload)):
            safe, refs, _ = self.maint.check_nessie_single_branch_safe("http://nessie:19120/api/v1")
        self.assertFalse(safe)
        self.assertEqual(refs, ["main", "wap_stage"])

        spark = MagicMock()
        spark.catalog.tableExists.return_value = True
        with patch.object(
            self.maint,
            "check_nessie_single_branch_safe",
            return_value=(False, ["main", "wap_stage"], "multi-branch"),
        ):
            failed = self.maint.run_maintenance(
                spark=spark,
                cfg=self.maint.MaintenanceConfig(),
                nessie_uri="http://nessie:19120/api/v1",
                tables=["nessie.sales.raw_events"],
            )
        self.assertEqual(failed, [])
        executed = [c.args[0] for c in spark.sql.call_args_list]
        self.assertFalse(any("expire_snapshots" in s or "remove_orphan_files" in s for s in executed))
        self.assertTrue(any("rewrite_data_files" in s for s in executed))
        self.assertTrue(any("rewrite_manifests" in s for s in executed))

    def test_run_maintenance_enables_gc_and_runs_all_steps_on_single_branch(self):
        spark = MagicMock()
        spark.catalog.tableExists.return_value = True

        def fake_sql(query: str):
            result = MagicMock()
            if query.startswith("SHOW TBLPROPERTIES"):
                result.collect.return_value = [{"key": "gc.enabled", "value": "false"}]
            return result

        spark.sql.side_effect = fake_sql

        with patch.object(
            self.maint,
            "check_nessie_single_branch_safe",
            return_value=(True, ["main"], "single branch"),
        ):
            failed = self.maint.run_maintenance(
                spark=spark,
                cfg=self.maint.MaintenanceConfig(),
                nessie_uri="http://nessie:19120/api/v1",
                tables=["nessie.sales.raw_events"],
                now_utc=datetime(2026, 12, 26, 12, 0, 0, tzinfo=timezone.utc),
            )

        self.assertEqual(failed, [])
        executed = [c.args[0] for c in spark.sql.call_args_list]
        self.assertTrue(any("ALTER TABLE nessie.sales.raw_events SET TBLPROPERTIES" in s for s in executed))
        proc_calls = [s for s in executed if s.startswith("CALL nessie.system.")]
        self.assertEqual(len(proc_calls), 4)
        self.assertIn("expire_snapshots", proc_calls[0])
        self.assertIn("remove_orphan_files", proc_calls[1])
        self.assertIn("rewrite_data_files", proc_calls[2])
        self.assertIn("rewrite_manifests", proc_calls[3])


if __name__ == "__main__":
    unittest.main()
