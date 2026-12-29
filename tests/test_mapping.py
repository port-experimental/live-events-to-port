import json

import fastavro
import pytest

from live_events_to_port import mapping
from live_events_to_port.mapping import KINDS, PULL_REQUEST, REPOSITORY, WORKFLOW_RUN, MappingError


def _valid(kind, record):
    schema = fastavro.parse_schema(json.loads(kind.schema()))
    return fastavro.validation.validate(record, schema, raise_errors=True)


def test_repository_record_and_entity(gh_fixture):
    rec = mapping.repository_record(gh_fixture("orgs/acme/repos")[0])
    assert _valid(REPOSITORY, rec)
    assert REPOSITORY.key(rec) == "acme/payments-api"
    entity = mapping.repository_entity(rec)
    assert entity["identifier"] == "acme/payments-api"
    assert entity["properties"]["defaultBranch"] == "main"
    assert entity["properties"]["lastPush"] == "2026-12-28T10:14:00Z"


def test_pull_request_status_merged_closed_open(gh_fixture):
    open_pr, merged_pr, _ = gh_fixture("repos/acme/payments-api/pulls")
    closed_pr = gh_fixture("repos/acme/web-portal/pulls")[0]
    statuses = []
    for raw in (open_pr, merged_pr, closed_pr):
        rec = mapping.pull_request_record(raw)
        assert _valid(PULL_REQUEST, rec)
        statuses.append(mapping.pull_request_entity(rec)["properties"]["status"])
    assert statuses == ["open", "merged", "closed"]
    entity = mapping.pull_request_entity(mapping.pull_request_record(open_pr))
    assert entity["identifier"] == "acme/payments-api/pull/42"
    assert entity["relations"] == {"repository": "acme/payments-api"}


def test_workflow_run_record_and_entity(gh_fixture):
    raw = gh_fixture("repos/acme/payments-api/actions/runs")["workflow_runs"][0]
    rec = mapping.workflow_run_record(raw)
    assert _valid(WORKFLOW_RUN, rec)
    entity = mapping.workflow_run_entity(rec)
    assert entity["identifier"] == "acme/payments-api/actions/runs/90001"
    assert entity["title"] == "CI #310"
    assert entity["properties"]["conclusion"] == "success"


def test_identifiers_are_deterministic_and_lowercase(gh_fixture):
    raw = dict(gh_fixture("orgs/acme/repos")[0], full_name="ACME/Payments-API")
    a = mapping.repository_record(raw)
    assert REPOSITORY.key(a) == REPOSITORY.key(dict(a)) == "acme/payments-api"


def test_invalid_identifier_rejected(gh_fixture):
    rec = mapping.repository_record(gh_fixture("orgs/acme/repos")[0])
    rec["full_name"] = "acme/bad name"
    with pytest.raises(MappingError):
        REPOSITORY.key(rec)


def test_missing_field_is_mapping_error(gh_fixture):
    raw = gh_fixture("repos/acme/payments-api/pulls")[0]
    del raw["head"]
    with pytest.raises(MappingError):
        mapping.pull_request_record(raw)


def test_unknown_pr_state_rejected(gh_fixture):
    raw = dict(gh_fixture("repos/acme/payments-api/pulls")[0], state="weird")
    with pytest.raises(MappingError):
        mapping.pull_request_record(raw)


def test_to_entity_routes_by_topic_and_honors_blueprint_override(gh_fixture, monkeypatch):
    rec = mapping.repository_record(gh_fixture("orgs/acme/repos")[0])
    assert mapping.to_entity("github.repository.v1", rec)[0] == "githubRepository"
    monkeypatch.setenv("PORT_BLUEPRINT_REPOSITORY", "service")
    assert mapping.to_entity("github.repository.v1", rec)[0] == "service"


def test_to_entity_rejects_unknown_topic_and_bad_record():
    with pytest.raises(MappingError):
        mapping.to_entity("other.topic", {})
    with pytest.raises(MappingError):
        mapping.to_entity("github.pull_request.v1", {"title": "x"})


def test_every_topic_has_a_schema():
    for kind in KINDS.values():
        assert json.loads(kind.schema())["type"] == "record"
