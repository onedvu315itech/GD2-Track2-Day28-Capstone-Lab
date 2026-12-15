import json
import re
import subprocess
import unittest
from pathlib import Path

ROOT = Path(__file__).resolve().parent.parent


class TestCheckpoint1Infra(unittest.TestCase):
    def test_01_postgres_init_sh_lf_and_subshell(self) -> None:
        init_sh = ROOT / "infra" / "postgres" / "01-init.sh"
        self.assertTrue(init_sh.is_file(), "infra/postgres/01-init.sh must exist")

        raw = init_sh.read_bytes()
        self.assertNotIn(b"\r\n", raw, "01-init.sh must use LF line endings, not CRLF")
        self.assertNotIn(b"\r", raw, "01-init.sh must not contain CR bytes")

        text = raw.decode("utf-8")
        self.assertIn("set -euo pipefail", text)
        self.assertRegex(text, r"(?s)\(\s*set -euo pipefail.*psql\b.*\)\s*$")
        self.assertIsNone(
            re.search(r"^\s*exit\b", text, flags=re.MULTILINE),
            "01-init.sh must not use top-level exit (unsafe when sourced)",
        )
        for var_flag in (
            "cdc_password=",
            "ingest_password=",
            "app_password=",
            "airflow_password=",
            "litellm_password=",
            "langfuse_password=",
            "agent_password=",
        ):
            self.assertIn(var_flag, text)
        self.assertIn("-v ON_ERROR_STOP=1", text)
        self.assertIn("-f /etc/postgres-init/init.sql", text)

    def test_02_postgres_init_sql_roles_dbs_tables_and_grants(self) -> None:
        init_sql = ROOT / "infra" / "postgres" / "init.sql"
        self.assertTrue(init_sql.is_file(), "infra/postgres/init.sql must exist")
        text = init_sql.read_text(encoding="utf-8")

        # Must not place psql :'var' inside dollar-quoted $$ blocks.
        for block in re.findall(r"\$\$.*?\$\$", text, flags=re.DOTALL):
            self.assertNotRegex(
                block,
                r":'[A-Za-z0-9_]+'",
                "psql variables (:'var') must not appear inside $$ blocks",
            )

        roles = [
            ("cdc", "cdc_password"),
            ("ingest", "ingest_password"),
            ("agent_app", "app_password"),
            ("airflow", "airflow_password"),
            ("litellm", "litellm_password"),
            ("langfuse", "langfuse_password"),
            ("agent_state", "agent_password"),
        ]
        for role, pwd_var in roles:
            self.assertRegex(
                text,
                rf"CREATE ROLE {role}\b.*\bLOGIN\b.*PASSWORD :'{pwd_var}'",
                f"Missing top-level CREATE ROLE for {role}",
            )
        self.assertRegex(text, r"CREATE ROLE cdc WITH LOGIN REPLICATION\b")

        for db in ("capstone", "airflow", "litellm", "langfuse", "agent"):
            self.assertRegex(text, rf"CREATE DATABASE {db}\b")
            self.assertRegex(text, rf"REVOKE ALL ON DATABASE {db} FROM PUBLIC;")

        for db, owner in (
            ("airflow", "airflow"),
            ("litellm", "litellm"),
            ("langfuse", "langfuse"),
            ("agent", "agent_state"),
        ):
            self.assertRegex(text, rf"CREATE DATABASE {db} OWNER {owner};")

        self.assertIn("\\c capstone", text)
        self.assertIn("CREATE EXTENSION IF NOT EXISTS vector;", text)

        for schema in ("crm", "erp", "serving"):
            self.assertRegex(text, rf"CREATE SCHEMA IF NOT EXISTS {schema};")

        for table in (
            "crm.accounts",
            "erp.orders",
            "erp.credit_requests",
            "serving.account_features",
        ):
            self.assertRegex(text, rf"CREATE TABLE {re.escape(table)}\b")

        for src_table in ("crm.accounts", "erp.orders", "erp.credit_requests"):
            self.assertIn(f"ALTER TABLE {src_table} REPLICA IDENTITY FULL;", text)

        self.assertRegex(
            text,
            r"CREATE PUBLICATION day28_publication FOR TABLE\s+"
            r"crm\.accounts,\s*erp\.orders,\s*erp\.credit_requests;",
        )

        # Least-privilege grants
        self.assertIn("GRANT CONNECT ON DATABASE capstone TO cdc, ingest, agent_app;", text)
        self.assertIn("GRANT USAGE ON SCHEMA crm, erp TO cdc;", text)
        self.assertIn("GRANT SELECT ON ALL TABLES IN SCHEMA crm, erp TO cdc;", text)
        self.assertIn("GRANT USAGE, CREATE ON SCHEMA serving TO ingest;", text)
        self.assertIn("GRANT ALL PRIVILEGES ON ALL TABLES IN SCHEMA serving TO ingest;", text)
        self.assertIn("GRANT USAGE ON SCHEMA crm, erp, serving TO agent_app;", text)
        self.assertIn("GRANT SELECT ON ALL TABLES IN SCHEMA crm, erp, serving TO agent_app;", text)
        self.assertIn("GRANT INSERT ON erp.credit_requests TO agent_app;", text)

    def test_03_litellm_config_yaml(self) -> None:
        cfg_path = ROOT / "infra" / "litellm" / "config.yaml"
        self.assertTrue(cfg_path.is_file(), "infra/litellm/config.yaml must exist")
        text = cfg_path.read_text(encoding="utf-8")

        self.assertNotIn("custom_llm_provider", text)
        self.assertIn("model_name: llm", text)
        self.assertIn("model: os.environ/LLM_MODEL", text)
        self.assertIn("api_key: os.environ/LLM_API_KEY", text)
        self.assertIn("input_cost_per_token: 0.000001", text)
        self.assertIn("output_cost_per_token: 0.000002", text)
        self.assertIn("supports_function_calling: true", text)

        self.assertIn("model_name: embed", text)
        self.assertIn("model: openai/embed", text)
        self.assertIn("api_base: http://vllm-embedding:8000/v1", text)
        self.assertIn("mode: embedding", text)

        self.assertIn("litellm_settings:", text)
        self.assertIn('callbacks: ["prometheus"]', text)
        self.assertIn("drop_params: true", text)
        self.assertIn("general_settings:", text)
        self.assertIn("master_key: os.environ/LITELLM_MASTER_KEY", text)
        self.assertIn("database_url: os.environ/DATABASE_URL", text)

    def test_04_docker_compose_config_and_policies(self) -> None:
        compose_path = ROOT / "docker-compose.yml"
        self.assertTrue(compose_path.is_file(), "docker-compose.yml must exist")
        raw_text = compose_path.read_text(encoding="utf-8")

        self.assertNotIn("STORE_MODEL_IN_DB", raw_text)
        self.assertIn("mem_limit:", raw_text)

        # Validate using .env.example so secret values in .env/.llm.env are never read or printed.
        proc = subprocess.run(
            ["docker", "compose", "--env-file", ".env.example", "config", "--format", "json"],
            cwd=ROOT,
            capture_output=True,
            text=True,
            check=False,
        )
        self.assertEqual(
            proc.returncode,
            0,
            f"docker compose config failed: {proc.stderr}",
        )
        cfg = json.loads(proc.stdout)

        self.assertEqual(cfg.get("name"), "vin-day28")

        # Verify all 5 networks (including CP5-reserved sandbox-net) are declared in docker-compose.yml
        for net_name in ("core-net", "agents-net", "obs-net", "sandbox-net", "models"):
            self.assertRegex(
                raw_text,
                rf"(?m)^  {re.escape(net_name)}:",
                f"docker-compose.yml must declare network {net_name}",
            )
        self.assertRegex(raw_text, r"(?ms)^  sandbox-net:\s*\n\s+internal:\s*true\b")
        self.assertRegex(raw_text, r"(?ms)^  models:\s*\n\s+internal:\s*true\b")

        networks = cfg.get("networks", {})
        self.assertTrue(
            {"core-net", "agents-net", "obs-net", "models"}.issubset(set(networks.keys())),
            f"Missing active networks in compose config: {networks.keys()}",
        )
        self.assertTrue(networks["models"].get("internal"))
        for pub_net in ("core-net", "agents-net", "obs-net"):
            self.assertFalse(networks[pub_net].get("internal", False))

        volumes = cfg.get("volumes", {})
        self.assertTrue(
            {"pgdata", "minio_data", "qdrant_data"}.issubset(set(volumes.keys())),
            f"Missing CP1 volumes in compose config: {volumes.keys()}",
        )

        services = cfg.get("services", {})
        expected_services = {
            "postgres",
            "minio",
            "minio-init",
            "qdrant",
            "vllm-embedding",
            "litellm",
        }
        self.assertTrue(
            expected_services.issubset(set(services.keys())),
            f"Missing CP1 services in compose config: {services.keys()}",
        )

        for svc_name, svc in services.items():
            self.assertNotIn("profiles", svc, f"{svc_name} should not define profiles in CP1")
            mem = (
                svc.get("mem_limit")
                or svc.get("deploy", {}).get("resources", {}).get("limits", {}).get("memory")
            )
            self.assertIsNotNone(mem, f"{svc_name} must define mem_limit")
            for port in svc.get("ports", []):
                self.assertEqual(
                    port.get("host_ip"),
                    "127.0.0.1",
                    f"{svc_name} ports must bind 127.0.0.1 only",
                )

        # No host ports on postgres, minio-init, or vllm-embedding
        for no_port_svc in ("postgres", "minio-init", "vllm-embedding"):
            self.assertFalse(services[no_port_svc].get("ports"), f"{no_port_svc} must not publish ports")

        # Expected host ports
        expected_ports = {
            "minio": {"28103", "28104"},
            "qdrant": {"28107"},
            "litellm": {"28108"},
        }
        for svc_name, want_ports in expected_ports.items():
            got_ports = {str(p.get("published")) for p in services[svc_name].get("ports", [])}
            self.assertEqual(got_ports, want_ports, f"{svc_name} published ports mismatch")

        # vllm-embedding network & env checks
        vllm = services["vllm-embedding"]
        self.assertEqual(set(vllm.get("networks", {}).keys()), {"models"})
        vllm_env = vllm.get("environment", {})
        self.assertEqual(str(vllm_env.get("VLLM_CPU_KVCACHE_SPACE")), "1")
        self.assertEqual(str(vllm_env.get("HF_HUB_OFFLINE")), "1")
        self.assertEqual(str(vllm_env.get("TRANSFORMERS_OFFLINE")), "1")
        vllm_hc = " ".join(vllm.get("healthcheck", {}).get("test", []))
        self.assertIn("python3", vllm_hc)
        self.assertIn("urllib.request", vllm_hc)

        # qdrant must not use broken curl healthcheck inside container
        qdrant_hc = " ".join(services["qdrant"].get("healthcheck", {}).get("test", []))
        self.assertNotIn("curl", qdrant_hc)

        # minio-init bounded retry loop for Bitnami first-boot MinIO restart gap
        minio_init_cmd = " ".join(services["minio-init"].get("command", []))
        self.assertIn("while [", minio_init_cmd)
        self.assertIn("mc --config-dir /tmp/.mc alias set", minio_init_cmd)
        self.assertIn("mc --config-dir /tmp/.mc ls local", minio_init_cmd)
        self.assertIn("sleep 2", minio_init_cmd)
        self.assertIn("exit 1", minio_init_cmd)
        for bucket in ("local/lake", "local/artifacts", "local/langfuse"):
            self.assertIn(f"mc --config-dir /tmp/.mc mb --ignore-existing {bucket}", minio_init_cmd)

        # litellm depends_on & entrypoint checks
        litellm = services["litellm"]
        self.assertEqual(
            set(litellm.get("networks", {}).keys()),
            {"core-net", "agents-net", "models", "obs-net"},
        )
        deps = litellm.get("depends_on", {})
        self.assertEqual(deps.get("postgres", {}).get("condition"), "service_healthy")
        self.assertEqual(deps.get("vllm-embedding", {}).get("condition"), "service_healthy")
        litellm_hc = " ".join(litellm.get("healthcheck", {}).get("test", []))
        self.assertIn("python3", litellm_hc)
        self.assertIn("urllib.request", litellm_hc)
        self.assertEqual(litellm.get("entrypoint"), ["/bin/sh", "-c"])
        litellm_cmd = " ".join(litellm.get("command", []))
        self.assertIn("openai/", litellm_cmd)
        self.assertIn("litellm --config /app/config.yaml --port 4000", litellm_cmd)

    def test_05_makefile_targets(self) -> None:
        makefile = ROOT / "Makefile"
        self.assertTrue(makefile.is_file(), "Makefile must exist")
        text = makefile.read_text(encoding="utf-8")

        self.assertRegex(text, r"^PYTHON\s*\?=\s*python\b", "Makefile must define PYTHON ?= python")
        for target in ("models", "up", "stop", "status", "verify", "test"):
            self.assertRegex(
                text,
                rf"(?m)^{target}:\s*\n\t",
                f"Makefile must define target '{target}' with tab-indented recipe",
            )


if __name__ == "__main__":
    unittest.main()
