"""Unit and portability tests for configuration utilities and pipeline runner scripts."""

import os
import unittest
from pathlib import Path
from unittest.mock import MagicMock, patch

from pyspark_jobs.utils import spark_session
from pyspark_jobs.utils.logging_utils import configure_logging, get_logger
from pyspark_jobs.utils.pyspark_env_config import get_lakehouse_config

PROJECT_ROOT = Path(__file__).resolve().parent.parent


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
