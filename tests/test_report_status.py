"""Document status from test_results_report and individual runs."""

import tarfile
import zipfile

import pytest

from chronicler.processors.fio_processor import FioProcessor
from chronicler.processors.streams_processor import StreamsProcessor

pytestmark = pytest.mark.integration


def _archive(tmp_path, name, results):
    tar_path = tmp_path / f"results_{name}_.tar"
    with tarfile.open(tar_path, "w") as tar:
        tar.add(results, arcname=results.name)
    with zipfile.ZipFile(tmp_path / f"results_{name}.zip", "w") as archive:
        archive.write(tar_path, tar_path.name)


@pytest.mark.parametrize(
    "report, expected",
    [
        (None, "PASS"),
        (" \n\t", "PASS"),
        ("Ran\nRan\n", "PASS"),
        ("UNKNOWN", "UNKNOWN"),
        ("Ran\nUNKNOWN", "UNKNOWN"),
        ("PASS\nSKIPPED", "UNKNOWN"),
        ("Ran\nFAIL", "FAIL"),
    ],
)
def test_streams_report_with_passing_run(tmp_path, report, expected):
    results = tmp_path / "streams_2026.02.04-00.00.00"
    results.mkdir()
    (results / "results_streams.csv").write_text(
        "Array sizes,16384k,32768k,Start_Date,End_Date\n"
        "Copy,1.0,2.0,2026-02-04T00:00:00Z,2026-02-04T00:01:00Z\n"
    )
    if report is not None:
        (results / "test_results_report").write_text(report)
    _archive(tmp_path, "streams", results)

    document = StreamsProcessor(str(tmp_path)).process().to_dict()
    assert document["results"]["runs"]["run_0"]["status"] == "PASS"
    assert document["results"]["status"] == expected


def test_failed_fio_run_takes_precedence_over_unknown_report(tmp_path):
    results = tmp_path / "fio_2026.02.04-00.00.00"
    workload = results / "fio_ndisks_1" / "1-read-4KiB"
    workload.mkdir(parents=True)
    (workload / "fio-results.json").write_text('{"jobs": []}')
    (results / "test_results_report").write_text("UNKNOWN")
    _archive(tmp_path, "fio", results)

    document = FioProcessor(str(tmp_path)).process().to_dict()
    assert document["results"]["runs"]["run_0"]["status"] == "FAIL"
    assert document["results"]["status"] == "FAIL"
