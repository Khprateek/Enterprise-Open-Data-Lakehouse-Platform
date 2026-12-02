"""Unit and portability tests for dashboard API, configuration utilities, and runner scripts."""

import json
import os
import sys
import tempfile
import unittest
from pathlib import Path
from unittest.mock import MagicMock, patch

from fastapi import HTTPException

from dashboard import main as dashboard_main
from dashboard import metrics as dashboard_metrics
from pyspark_jobs.utils import spark_session
from pyspark_jobs.utils.logging_utils import configure_logging, get_logger
from pyspark_jobs.utils.pyspark_env_config import get_lakehouse_config

PROJECT_ROOT = Path(__file__).resolve().parent.parent


class DashboardMainTests(unittest.TestCase):
    """Tests for cross-platform launcher helpers and Control Tower routes."""

    def test_runner_command_switches_by_os(self):
        with patch.object(dashboard_main.os, "name", "nt"):
            win_cmd = dashboard_main._runner_command("run_iceberg_stream")
            self.assertEqual(len(win_cmd), 1)
            self.assertTrue(win_cmd[0].endswith("run_iceberg_stream.cmd"))

        with patch.object(dashboard_main.os, "name", "posix"):
            posix_cmd = dashboard_main._runner_command("run_iceberg_stream")
            self.assertEqual(posix_cmd[0], "bash")
            self.assertTrue(posix_cmd[1].endswith("run_iceberg_stream.sh"))

    def test_resolve_python_executable_fallback_to_sys_executable(self):
        with patch.object(dashboard_main.os.path, "isfile", return_value=False):
            self.assertEqual(dashboard_main._resolve_python_executable(), sys.executable)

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

    def test_manage_process_rejects_unknown_process(self):
        with self.assertRaises(HTTPException) as ctx:
            dashboard_main.manage_process("nonexistent_proc", "start")
        self.assertEqual(ctx.exception.status_code, 404)

    def test_manage_process_start_and_stop_lifecycle(self):
        mock_proc = MagicMock()
        mock_proc.pid = 42424
        mock_proc.poll.side_effect = [None, 0]

        with (
            patch.dict(dashboard_main.processes, {}, clear=True),
            patch("dashboard.main.subprocess.Popen", return_value=mock_proc) as popen_mock,
            patch("dashboard.main.subprocess.run") as run_mock,
        ):
            start_res = dashboard_main.manage_process("generator", "start")
            self.assertEqual(start_res["status"], "started")
            self.assertEqual(start_res["pid"], 42424)
            popen_mock.assert_called_once()

            stop_res = dashboard_main.manage_process("generator", "stop")
            self.assertEqual(stop_res["status"], "stopped")
            if os.name == "nt":
                run_mock.assert_called()

    def test_get_status_returns_all_configured_commands(self):
        with patch.dict(dashboard_main.processes, {}, clear=True):
            status = dashboard_main.get_status()
        self.assertEqual(set(status.keys()), set(dashboard_main.COMMANDS.keys()))
        for entry in status.values():
            self.assertEqual(entry["state"], "stopped")

    def test_get_logs_rejects_unknown_process(self):
        with self.assertRaises(HTTPException) as ctx:
            dashboard_main.get_logs("unknown_id")
        self.assertEqual(ctx.exception.status_code, 404)

    def test_health_check_handles_unreachable_services(self):
        with (
            patch("dashboard.main.AdminClient", side_effect=RuntimeError("kafka down")),
            patch("dashboard.main.requests.get", side_effect=RuntimeError("http down")),
        ):
            health = dashboard_main.health_check()
        self.assertEqual(set(health.keys()), {"kafka", "nessie", "trino", "spark"})
        for item in health.values():
            self.assertEqual(item["status"], "error")


class DashboardMetricsTests(unittest.TestCase):
    """Tests for dashboard telemetry endpoints and error resilience."""

    def test_get_dlq_metrics_merges_and_sorts_domains(self):
        mock_cursor = MagicMock()
        mock_cursor.fetchone.side_effect = [(3,), (2,)]
        mock_cursor.fetchall.side_effect = [
            [
                ("2026-12-02 10:00:00", "sales_events", 0, 10, "INVALID_REVENUE", "{bad_sales}"),
            ],
            [
                ("2026-12-02 12:00:00", "inventory_events", 0, 20, "MISSING_WAREHOUSE_ID", "{bad_inv}"),
            ],
        ]
        mock_conn = MagicMock()
        mock_conn.cursor.return_value = mock_cursor

        with patch("dashboard.metrics.trino.dbapi.connect", return_value=mock_conn):
            res = dashboard_metrics.get_dlq_metrics()

        self.assertEqual(res["sales_dlq_count"], 3)
        self.assertEqual(res["inventory_dlq_count"], 2)
        self.assertEqual(res["total_quarantined"], 5)
        self.assertEqual(len(res["recent_events"]), 2)
        self.assertEqual(res["recent_events"][0]["domain"], "inventory")
        self.assertEqual(res["recent_events"][1]["domain"], "sales")
        mock_cursor.close.assert_called_once()
        mock_conn.close.assert_called_once()

    def test_get_dlq_metrics_logs_warning_and_returns_error_on_connect_failure(self):
        with (
            patch("dashboard.metrics.trino.dbapi.connect", side_effect=RuntimeError("trino offline")),
            self.assertLogs("dashboard.metrics", level="WARNING") as logs,
        ):
            res = dashboard_metrics.get_dlq_metrics()

        self.assertIn("error", res)
        self.assertEqual(res["total_quarantined"], 0)
        self.assertTrue(any("trino offline" in msg for msg in logs.output))

    def test_get_spark_metrics_reads_valid_json_and_handles_corrupt_json(self):
        with tempfile.TemporaryDirectory() as tmp:
            metrics_dir = Path(tmp) / "pyspark_jobs"
            metrics_dir.mkdir()
            metrics_file = metrics_dir / "metrics_iceberg.json"
            metrics_file.write_text(json.dumps({"inputRate": 125.5}), encoding="utf-8")

            with patch.object(dashboard_metrics, "PROJECT_ROOT", tmp):
                ok_res = dashboard_metrics.get_spark_metrics()
            self.assertEqual(ok_res["iceberg"]["inputRate"], 125.5)

            metrics_file.write_text("{corrupt", encoding="utf-8")
            with (
                patch.object(dashboard_metrics, "PROJECT_ROOT", tmp),
                self.assertLogs("dashboard.metrics", level="WARNING") as logs,
            ):
                bad_res = dashboard_metrics.get_spark_metrics()
            self.assertIsNone(bad_res["iceberg"])
            self.assertTrue(any("metrics_iceberg.json" in msg for msg in logs.output))


class UtilsTests(unittest.TestCase):
    """Tests for shared PySpark environment configuration and logging helpers."""

    def test_get_lakehouse_config_respects_env_overrides(self):
        env_vars = {
            "SPARK_ENV": "cluster",
            "NESSIE_URI": "http://nessie:19120/api/v1",
            "S3_ENDPOINT": "http://s3:4566",
            "TRINO_PORT": "18080",
            "SPARK_SHUFFLE_PARTITIONS": "16",
        }
        with patch.dict(os.environ, env_vars, clear=False):
            cfg = get_lakehouse_config()

        self.assertEqual(cfg.env, "cluster")
        self.assertEqual(cfg.nessie_uri, "http://nessie:19120/api/v1")
        self.assertEqual(cfg.s3_endpoint, "http://s3:4566")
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
        self.assertEqual(set_calls["spark.sql.catalog.nessie.s3.endpoint"], "http://s3:4566")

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


if __name__ == "__main__":
    unittest.main()
