"""The spec's download source, against a local stand-in for MOVER's download server.

The server serves a synthetic `EPIC_EMR.tar.gz` (the tables of `conftest.py` in the archive's
`EPIC_EMR/EMR/` layout, plus a file outside that folder) to requests with the right HTTP Basic
credentials only, as `mover-download.ics.uci.edu` does. `MOVER_DOWNLOAD_URL` points the spec at it.
Nothing goes over the network.
"""

import base64
import functools
import http.server
import tarfile
import threading
from collections.abc import Iterator
from pathlib import Path

import polars as pl
import pytest
from conftest import N_SUBJECTS, RAW_VERSION, TABLES, write_synthetic_input
from sumeds.testing import dataset_metadata, run_cli

SPEC_REF = "pkg://MOVER_MEDS.event_configs.yaml"
#: A password with a colon: Basic auth splits at the first one only.
USER, PASSWORD = "user", "pa:ss"


def basic(user: str, password: str) -> str:
    return base64.b64encode(f"{user}:{password}".encode()).decode()


@pytest.fixture(scope="module")
def server(tmp_path_factory) -> Iterator[str]:
    """The URL of a local server that serves the synthetic archive behind Basic auth."""
    root = tmp_path_factory.mktemp("server")
    staging = tmp_path_factory.mktemp("staging")
    write_synthetic_input(staging / "EPIC_EMR" / "EMR")
    (staging / "EPIC_EMR" / "NOT_A_TABLE.txt").write_text("outside the EMR folder")
    with tarfile.open(root / "EPIC_EMR.tar.gz", "w:gz") as archive:
        archive.add(staging / "EPIC_EMR", arcname="EPIC_EMR")

    expected = f"Basic {basic(USER, PASSWORD)}"

    class Handler(http.server.SimpleHTTPRequestHandler):
        def _authorized(self) -> bool:
            if self.headers.get("Authorization") == expected:
                return True
            self.send_response(401)
            self.send_header("WWW-Authenticate", 'Basic realm="MOVER Downloads"')
            self.end_headers()
            return False

        def do_GET(self):
            if self._authorized():
                super().do_GET()

        def do_HEAD(self):
            if self._authorized():
                super().do_HEAD()

        def log_message(self, *args):
            pass

    httpd = http.server.ThreadingHTTPServer(("127.0.0.1", 0), functools.partial(Handler, directory=str(root)))
    thread = threading.Thread(target=httpd.serve_forever, daemon=True)
    thread.start()
    yield f"http://127.0.0.1:{httpd.server_address[1]}"
    httpd.shutdown()
    thread.join()


def download(server: str, dest: Path, auth: str, ok: bool = True):
    return run_cli(
        "meds-extract-download",
        f"spec={SPEC_REF}",
        f"output_dir={dest}",
        env={"MOVER_DOWNLOAD_URL": server, "MOVER_AUTH": auth},
        ok=ok,
    )


def test_the_download_stages_the_tables_of_the_emr_folder_only(server: str, tmp_path: Path):
    download(server, tmp_path, basic(USER, PASSWORD))
    staged = {fp.name for fp in tmp_path.iterdir() if not fp.name.startswith(".")}
    # The tables land at the top of the download folder, which is the ETL's input; the file outside
    # `EPIC_EMR/EMR` is not unpacked, and the archive is deleted.
    assert staged == {f"{name}.csv" for name in TABLES}


def test_wrong_credentials_fail_without_echoing_them(server: str, tmp_path: Path):
    wrong = basic(USER, "wrong")
    result = download(server, tmp_path, wrong, ok=False)
    assert "401" in result.stdout + result.stderr
    assert wrong not in result.stdout + result.stderr
    assert not any(tmp_path.glob("*.csv"))


def test_missing_credentials_name_the_variable(server: str, tmp_path: Path, monkeypatch):
    monkeypatch.delenv("MOVER_AUTH", raising=False)
    result = run_cli(
        "meds-extract-download",
        f"spec={SPEC_REF}",
        f"output_dir={tmp_path}",
        env={"MOVER_DOWNLOAD_URL": server},
        ok=False,
    )
    assert "MOVER_AUTH" in result.stdout + result.stderr


def test_the_etl_downloads_and_converts(server: str, tmp_path: Path):
    """`meds-extract-run spec=MOVER` without `input_dir` downloads the release and converts it."""
    output_dir = tmp_path / "MEDS_cohort"
    run_cli(
        "meds-extract-run",
        "spec=MOVER",
        f"output_dir={output_dir}",
        "skip_stages=[sumeds_enrich]",
        env={"MOVER_DOWNLOAD_URL": server, "MOVER_AUTH": basic(USER, PASSWORD)},
    )
    events = pl.concat([pl.read_parquet(fp) for fp in sorted((output_dir / "data").rglob("*.parquet"))])
    assert events["subject_id"].n_unique() == N_SUBJECTS
    assert dataset_metadata(output_dir)["dataset_version"].startswith(f"{RAW_VERSION}:")
