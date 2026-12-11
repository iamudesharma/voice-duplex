"""Run the Voice Duplex RelayDB contract against a disposable Compose deployment."""

from http.client import HTTPConnection
import json
import os
from pathlib import Path
import secrets
import subprocess
import sys
import tempfile


ROOT = Path(__file__).resolve().parents[1]
ADDRESS = "127.0.0.1:7400"


def verify(directory):
    project = f"voice-relaydb-test-{secrets.token_hex(5)}"
    api_key = secrets.token_hex(24)
    env = {
        name: value
        for name, value in os.environ.items()
        if not name.startswith(("COMPOSE_", "VOICE_DUPLEX_", "RELAYDB_"))
    }
    source = Path(os.environ.get("RELAYDB_SOURCE", ROOT.parent / "relay-db")).resolve()
    override = directory / "integration.yaml"
    override.write_text(
        """services:
  relaydb:
    restart: "no"
  voice-duplex:
    env_file: !reset []
    restart: "no"
    environment:
      VOICE_DUPLEX_ENV: development
      VOICE_DUPLEX_DEV_MODE: "true"
      VOICE_DUPLEX_MOCK_ENABLED: "true"
      VOICE_DUPLEX_API_KEY: ${VOICE_DUPLEX_API_KEY}
      VOICE_DUPLEX_TICKET_SECRET: ${VOICE_DUPLEX_TICKET_SECRET}
  integration:
    build:
      context: .
      target: integration
      additional_contexts:
        relaydb_source: ${RELAYDB_SOURCE}
    network_mode: service:relaydb
    profiles: [integration]
""",
        encoding="utf-8",
    )
    env_file = directory / "compose.env"
    env_file.touch(mode=0o600)
    env_file.write_text(
        f"RELAYDB_SOURCE={source}\n"
        "VOICE_DUPLEX_RELAYDB_TENANT=default\n"
        "VOICE_DUPLEX_BIND=127.0.0.1\n"
        "VOICE_DUPLEX_PORT=0\n"
        f"VOICE_DUPLEX_API_KEY={api_key}\n"
        f"VOICE_DUPLEX_TICKET_SECRET={secrets.token_hex(32)}\n",
        encoding="utf-8",
    )
    base = [
        "docker", "compose", "--ansi", "never", "--project-name", project,
        "--env-file", str(env_file), "--profile", "integration",
        "-f", str(ROOT / "compose.yaml"), "-f", str(override),
    ]

    def compose(*args, extra_env=None, capture=False, timeout=90):
        return subprocess.run(
            [*base, *args], env={**env, **(extra_env or {})}, cwd=ROOT,
            text=True, capture_output=capture, timeout=timeout, check=True,
        ).stdout

    def owner(*args):
        return json.loads(compose("run", "--rm", "--no-deps", "-T", "relaydb", *args, capture=True))

    def start():
        compose("up", "--detach", "--wait", "--wait-timeout", "45", "relaydb", "voice-duplex")

    def stop():
        compose("stop", "voice-duplex", "relaydb")

    def run_case(case, credential, tenant="test", *, websocket=False):
        variables = {
            "VOICE_DUPLEX_RELAYDB_TENANT": tenant,
            "VOICE_DUPLEX_RELAYDB_TOKEN": credential["api_key"],
            "VOICE_DUPLEX_TEST_RELAYDB_ADDR": ADDRESS,
            "VOICE_DUPLEX_TEST_DATABASE_URL": f"relaydb://{ADDRESS}",
        }
        binary = "duplex_e2e" if websocket else "store_contract"
        env_options = [arg for name in variables for arg in ("-e", name)]
        flags = [] if websocket else ["--ignored"]
        try:
            output = compose("run", "--rm", "--no-deps", "-T", *env_options,
                             "--entrypoint", f"/app/tests/{binary}", "integration", case,
                             "--exact", "--nocapture", *flags, extra_env=variables, capture=True)
        except subprocess.CalledProcessError as error:
            for message in (error.stdout, error.stderr):
                if message:
                    print(message.replace(credential["api_key"], "[redacted]"), end="", file=sys.stderr)
            raise
        print(output, end="", flush=True)
        if f"test {case} ... ok" not in output:
            raise RuntimeError(f"The integration harness did not pass {case}")

    compose("build", "relaydb", "voice-duplex", "integration", timeout=3600)
    try:
        start()
        binding = compose("port", "relaydb", "8080", capture=True).strip()
        host, port = binding.rsplit(":", 1)
        if host != "127.0.0.1" or int(port) <= 0:
            raise RuntimeError("Voice Duplex did not publish its disposable loopback port")
        relaydb_container = compose("ps", "-q", "relaydb", capture=True).strip()
        published = json.loads(subprocess.check_output(
            ["docker", "inspect", "--format", "{{json .NetworkSettings.Ports}}", relaydb_container],
            env=env, text=True, timeout=10,
        ))
        if {name for name, bindings in published.items() if bindings} != {"8080/tcp"}:
            raise RuntimeError("Only the Voice Duplex HTTP port should be published")
        connection = HTTPConnection(host, int(port), timeout=10)
        try:
            connection.request(
                "POST", "/v1/sessions", '{"provider":"mock","model":"default"}',
                {"Authorization": f"Bearer {api_key}", "Content-Type": "application/json"},
            )
            response = connection.getresponse()
            if response.status != 200:
                raise RuntimeError(f"The packaged Voice Duplex returned HTTP {response.status}")
            result = json.loads(response.read())
        finally:
            connection.close()
        if not result.get("session_id") or not result.get("websocket_url"):
            raise RuntimeError("The packaged Voice Duplex app did not create a mock voice session")
        print("Packaged Voice Duplex created a mock session through the SQLite RelayDB sidecar.", flush=True)
        stop()
        status = owner("status")
        if status["sqlite_durability"] != "strict" or status["shards"] != [1]:
            raise RuntimeError("Fresh Docker deployment did not initialize strict SQLite")
        owner("init", "--shards", "2")
        status = owner("status")
        if status["sqlite_durability"] != "strict" or status["shards"] != [1, 2]:
            raise RuntimeError("Docker fixture did not start with strict SQLite and two shards")
        primary = owner("tenant-create", "test")
        other = owner("tenant-create", "other")
        start()
        run_case("relaydb_store_satisfies_the_contract", primary)
        run_case("independent_tenant_cannot_read_primary_session", other, "other")
        run_case("mock_provider_streams_audio_and_supports_barge_in", primary, websocket=True)
        stop()
        start()
        run_case("relaydb_recovered_contract_state", primary)
        run_case("sessions_resume_with_a_signed_resume_token", primary, websocket=True)
        run_case("concurrent_mock_sessions_are_isolated", primary, websocket=True)
        stop()
        owner("credential-revoke", primary["credential_id"])
        start()
        run_case("relaydb_rejects_revoked_credential", primary)
        print("All 7 Voice Duplex integration checks passed against SQLite RelayDB in Docker.", flush=True)
    finally:
        compose("down", "--volumes", "--remove-orphans")


if __name__ == "__main__":
    with tempfile.TemporaryDirectory(prefix="voice-relaydb-compose-") as directory:
        verify(Path(directory))
