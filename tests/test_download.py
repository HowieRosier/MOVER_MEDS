"""The spec's download source, against a local stand-in for MOVER's download server.

The server serves a synthetic `EPIC_EMR.tar.gz` (the tables of `conftest.py` in the archive's
`EPIC_EMR/EMR/` layout, plus a file outside that folder) and a synthetic `Epic_flowsheets_cleaned.tar.gz`
(the flowsheets of `test_with_flowsheets.py`) to requests with the right HTTP Basic credentials only, as
`mover-download.ics.uci.edu` does. `MOVER_DOWNLOAD_URL` points the spec at it. The specs pin the SHA-256 of
the real archives, so the tests run copies of the specs that pin the synthetic archives' instead, and check
that the packaged spec rejects the synthetic one. Nothing goes over the network.
"""

import base64
import functools
import hashlib
import http.server
import tarfile
import threading
from collections.abc import Iterator
from dataclasses import dataclass, field
from pathlib import Path

import polars as pl
import pytest
from conftest import N_SUBJECTS, RAW_VERSION, TABLES, write_synthetic_input
from sumeds.testing import dataset_metadata, run_cli
from test_with_flowsheets import STAGE_OPTIONS, write_flowsheet_archive

from MOVER_MEDS import flowsheets as fs

SPEC_REF = "pkg://MOVER_MEDS.event_configs.yaml"
CONFIG_FP = Path(__file__).parents[1] / "src" / "MOVER_MEDS" / "event_configs.yaml"
#: The SHA-256 of the real archive, as the spec pins it.
RELEASE_SHA256 = "1d86816cfc923da42041fcea94dbd364745849d6ea10663a08719aa9b344bf83"
#: The SHA-256 of the real flowsheet archive, as the flowsheet specs pin it.
FLOWSHEETS_SHA256 = "0fb69399f81ce7e45ef244485fee3f596e1151c3a40541676543700db16d1e68"
#: A password with a colon: Basic auth splits at the first one only.
USER, PASSWORD = "user", "pa:ss"


def basic(user: str, password: str) -> str:
    return base64.b64encode(f"{user}:{password}".encode()).decode()


@dataclass
class Server:
    url: str
    sha256: str
    flowsheets_sha256: str
    #: Paths of the successful GET requests, in order.
    downloads: list[str] = field(default_factory=list)


@pytest.fixture(scope="module")
def server(tmp_path_factory) -> Iterator[Server]:
    """A local server that serves the synthetic archive behind Basic auth."""
    root = tmp_path_factory.mktemp("server")
    staging = tmp_path_factory.mktemp("staging")
    write_synthetic_input(staging / "EPIC_EMR" / "EMR")
    (staging / "EPIC_EMR" / "NOT_A_TABLE.txt").write_text("outside the EMR folder")
    archive = root / "EPIC_EMR.tar.gz"
    with tarfile.open(archive, "w:gz") as tar:
        tar.add(staging / "EPIC_EMR", arcname="EPIC_EMR")
    flowsheets = write_flowsheet_archive(root / fs.ARCHIVE_NAME)

    expected = f"Basic {basic(USER, PASSWORD)}"
    downloads: list[str] = []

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
                downloads.append(self.path)
                super().do_GET()

        def do_HEAD(self):
            if self._authorized():
                super().do_HEAD()

        def log_message(self, *args):
            pass

    httpd = http.server.ThreadingHTTPServer(("127.0.0.1", 0), functools.partial(Handler, directory=str(root)))
    thread = threading.Thread(target=httpd.serve_forever, daemon=True)
    thread.start()
    sha256 = hashlib.sha256(archive.read_bytes()).hexdigest()
    flowsheets_sha256 = hashlib.sha256(flowsheets.read_bytes()).hexdigest()
    yield Server(f"http://127.0.0.1:{httpd.server_address[1]}", sha256, flowsheets_sha256, downloads)
    httpd.shutdown()
    thread.join()


@pytest.fixture(scope="module")
def spec(server: Server, tmp_path_factory) -> Path:
    """A copy of the spec that pins the SHA-256 of the synthetic archive instead of the real one's."""
    text = CONFIG_FP.read_text()
    assert text.count(RELEASE_SHA256) == 1
    fp = tmp_path_factory.mktemp("spec") / "event_configs.yaml"
    fp.write_text(text.replace(RELEASE_SHA256, server.sha256))
    return fp


def download(spec: Path | str, server: Server, dest: Path, auth: str, ok: bool = True):
    return run_cli(
        "meds-extract-download",
        f"spec={spec}",
        f"output_dir={dest}",
        env={"MOVER_DOWNLOAD_URL": server.url, "MOVER_AUTH": auth},
        ok=ok,
    )


def staged(dest: Path) -> set[str]:
    return {fp.name for fp in dest.iterdir() if not fp.name.startswith(".")}


def test_the_download_stages_the_tables_of_the_emr_folder_only(spec: Path, server: Server, tmp_path: Path):
    download(spec, server, tmp_path, basic(USER, PASSWORD))
    # The tables land at the top of the download folder, which is the ETL's input; the file outside
    # `EPIC_EMR/EMR` is not unpacked, and the archive is deleted.
    assert staged(tmp_path) == {f"{name}.csv" for name in TABLES}


def test_a_second_download_fetches_nothing(spec: Path, server: Server, tmp_path: Path):
    download(spec, server, tmp_path, basic(USER, PASSWORD))
    n_downloads = len(server.downloads)
    download(spec, server, tmp_path, basic(USER, PASSWORD))
    assert len(server.downloads) == n_downloads
    assert staged(tmp_path) == {f"{name}.csv" for name in TABLES}


def test_the_packaged_spec_rejects_an_archive_that_is_not_the_release(server: Server, tmp_path: Path):
    result = download(SPEC_REF, server, tmp_path, basic(USER, PASSWORD), ok=False)
    assert "sha" in (result.stdout + result.stderr).lower()
    assert not staged(tmp_path)


def test_wrong_credentials_fail_without_echoing_them(spec: Path, server: Server, tmp_path: Path):
    wrong = basic(USER, "wrong")
    result = download(spec, server, tmp_path, wrong, ok=False)
    assert "401" in result.stdout + result.stderr
    assert wrong not in result.stdout + result.stderr
    assert not staged(tmp_path)


def test_missing_credentials_name_the_variable(spec: Path, server: Server, tmp_path: Path, monkeypatch):
    monkeypatch.delenv("MOVER_AUTH", raising=False)
    result = run_cli(
        "meds-extract-download",
        f"spec={spec}",
        f"output_dir={tmp_path}",
        env={"MOVER_DOWNLOAD_URL": server.url},
        ok=False,
    )
    assert "MOVER_AUTH" in result.stdout + result.stderr


def test_the_etl_downloads_and_converts(spec: Path, server: Server, tmp_path: Path):
    """`meds-extract-run` without `input_dir` downloads the release and converts it."""
    output_dir = tmp_path / "MEDS_cohort"
    run_cli(
        "meds-extract-run",
        f"spec={spec}",
        f"output_dir={output_dir}",
        "skip_stages=[sumeds_enrich]",
        env={"MOVER_DOWNLOAD_URL": server.url, "MOVER_AUTH": basic(USER, PASSWORD)},
    )
    events = pl.concat([pl.read_parquet(fp) for fp in sorted((output_dir / "data").rglob("*.parquet"))])
    assert events["subject_id"].n_unique() == N_SUBJECTS
    # Run by path rather than by its registered name, the spec stamps the release without this package's
    # version (`e2e_synthetic_test.py` checks the registered run).
    assert dataset_metadata(output_dir)["dataset_version"].split(":")[0] == RAW_VERSION


@pytest.fixture(scope="module")
def flowsheets_spec(server: Server, tmp_path_factory) -> Path:
    """A copy of the flowsheet spec that pins the synthetic archives, with thresholds for a few patients."""
    text = CONFIG_FP.with_name("event_configs_with_flowsheets.yaml").read_text()
    assert text.count(RELEASE_SHA256) == text.count(FLOWSHEETS_SHA256) == 1
    assert text.count("    - mover_flowsheets\n") == 1
    text = text.replace(RELEASE_SHA256, server.sha256).replace(FLOWSHEETS_SHA256, server.flowsheets_sha256)
    fp = tmp_path_factory.mktemp("flowsheets_spec") / "event_configs_with_flowsheets.yaml"
    fp.write_text(text.replace("    - mover_flowsheets\n", STAGE_OPTIONS))
    return fp


def test_the_flowsheet_spec_downloads_the_flowsheet_archive_too(
    flowsheets_spec: Path, server: Server, tmp_path: Path
):
    download(flowsheets_spec, server, tmp_path, basic(USER, PASSWORD))
    # The flowsheet archive stays packed, next to the tables, where the pre-stage looks for it.
    assert staged(tmp_path) == {f"{name}.csv" for name in TABLES} | {fs.ARCHIVE_NAME}
    assert fs.find_source(None, [tmp_path]) == tmp_path / fs.ARCHIVE_NAME
    n_downloads = len(server.downloads)
    download(flowsheets_spec, server, tmp_path, basic(USER, PASSWORD))
    assert len(server.downloads) == n_downloads


def test_the_flowsheet_etl_downloads_and_converts(flowsheets_spec: Path, server: Server, tmp_path: Path):
    """Without `input_dir` or `MOVER_FLOWSHEETS`, the pre-stage finds the archive the download staged."""
    output_dir = tmp_path / "MEDS_cohort"
    run_cli(
        "meds-extract-run",
        f"spec={flowsheets_spec}",
        f"output_dir={output_dir}",
        "skip_stages=[sumeds_enrich]",
        env={"MOVER_DOWNLOAD_URL": server.url, "MOVER_AUTH": basic(USER, PASSWORD), "MOVER_FLOWSHEETS": ""},
    )
    events = pl.concat([pl.read_parquet(fp) for fp in sorted((output_dir / "data").rglob("*.parquet"))])
    assert events["subject_id"].n_unique() == N_SUBJECTS
    assert events.filter(pl.col("code").str.starts_with("MEASUREMENT//")).height > 0
