"""Run every lecture example. Each example asserts the claims its lecture makes, so a failure here
means the text and the code disagree."""

from __future__ import annotations

import runpy
from pathlib import Path

import pytest

LECTURES = Path(__file__).resolve().parent.parent / "lectures"
EXAMPLES = sorted(LECTURES.glob("*/examples/*.py"))


def test_every_lecture_has_examples() -> None:
    lectures = sorted(p for p in LECTURES.iterdir() if p.is_dir())
    assert len(lectures) == 6
    for lecture in lectures:
        assert (lecture / "README.md").is_file(), lecture.name
        assert list((lecture / "examples").glob("*.py")), f"{lecture.name} has no examples"


@pytest.mark.parametrize("example", EXAMPLES, ids=lambda p: f"{p.parent.parent.name[:2]}-{p.stem}")
def test_example_runs_and_its_claims_hold(example: Path, capsys: pytest.CaptureFixture[str]) -> None:
    runpy.run_path(str(example), run_name="__main__")
    assert capsys.readouterr().out.strip(), "the example prints its results"
