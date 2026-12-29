import json
from pathlib import Path

import pytest

FIXTURES = Path(__file__).resolve().parent.parent / "fixtures" / "github"


@pytest.fixture
def gh_fixture():
    def load(path: str):
        return json.loads((FIXTURES / f"{path}.json").read_text())

    return load
