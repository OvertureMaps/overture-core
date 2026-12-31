import pytest

from overture_testkit.errors import ScenarioError
from overture_testkit.scenario import (
    Expectation,
    FixtureBinding,
    OutputBinding,
    StageBinding,
    find_scenarios,
    is_scenario_file,
    load_scenario,
    split_output_ref,
)

from .helpers import write_fixture, write_scenario

FULL = """
version: 1
name: merge-basic
description: Two chained stages.
storage: s3
goldens: goldens/basic
stages:
  - id: merge
    job: overture_places.places_merge:PlacesMergeJob
    params:
      matched_uri: fixture:fixtures/points
      single_file: fixture:fixtures/points/part-0.json
      merged_uri: output:merged
      run_id: "20261112T000000"
      limit: 3
      ratio: 0.5
      enabled: true
      nothing: null
      nested: {paths: [fixture:fixtures/points, plain], count: 1}
  - id: summarize
    job: jobs.summary:SummaryJob
    params:
      input_uri: stage:merge.merged_uri
      output_uri: output:summary
expect:
  merged:
    key: [id]
    ignore: ingest_time
    mask: [run_id]
    float_precision: 4
    geometry: [geom]
    wkt_precision: 5
    sort_arrays: [sources]
    format: json
    options: {multiLine: true, samplingRatio: 1}
    max_rows: 50
  summary:
"""


def load(tmp_path, text, fixture=True):
    if fixture:
        write_fixture(tmp_path)
    return load_scenario(write_scenario(tmp_path, text))


def error(tmp_path, text, fixture=True):
    with pytest.raises(ScenarioError) as info:
        load(tmp_path, text, fixture)
    return info.value


def test_full_scenario_parses(tmp_path):
    scenario = load(tmp_path, FULL)
    assert scenario.name == "merge-basic"
    assert scenario.storage == "s3"
    assert scenario.goldens_dir == tmp_path.resolve() / "goldens/basic"
    merge, summarize = scenario.stages
    assert merge.module == "overture_places.places_merge"
    assert merge.class_name == "PlacesMergeJob"
    assert merge.params["matched_uri"] == FixtureBinding("fixtures/points")
    assert merge.params["merged_uri"] == OutputBinding("merged")
    assert merge.params["limit"] == 3 and merge.params["nothing"] is None
    assert merge.params["nested"] == {
        "paths": [FixtureBinding("fixtures/points"), "plain"],
        "count": 1,
    }
    assert summarize.params["input_uri"] == StageBinding("merge", "merged_uri")
    assert scenario.outputs == ["merged", "summary"]
    assert scenario.fixtures == ["fixtures/points", "fixtures/points/part-0.json"]
    assert scenario.expect["merged"] == Expectation(
        output="merged",
        key=("id",),
        ignore=("ingest_time",),
        mask=("run_id",),
        float_precision=4,
        geometry=("geom",),
        wkt_precision=5,
        sort_arrays=("sources",),
        format="json",
        options={"multiLine": "true", "samplingRatio": "1"},
        max_rows=50,
    )
    assert scenario.expect["summary"] == Expectation(output="summary")


def test_defaults(tmp_path):
    scenario = load(
        tmp_path,
        """
        version: 1
        name: minimal
        stages:
          - id: only
            job: jobs:Job
        """,
        fixture=False,
    )
    assert scenario.storage == "local"
    assert scenario.goldens == "goldens"
    assert scenario.expect == {}
    assert scenario.stages[0].params == {}


@pytest.mark.parametrize(
    ("text", "field", "message"),
    [
        ("version: 2\nname: x\nstages: [{id: a, job: m:C}]", "version", "must be 1"),
        ("version: true\nname: x\nstages: [{id: a, job: m:C}]", "version", "must be 1"),
        ("name: x\nstages: [{id: a, job: m:C}]", "version", "is required"),
        (
            "version: 1\nname: x\nstages: [{id: a, job: m:C}]\nextra: 1",
            "extra",
            "unknown field",
        ),
        (
            "version: 1\nname: ''\nstages: [{id: a, job: m:C}]",
            "name",
            "non-empty string",
        ),
        ("version: 1\nname: x\nstages: []", "stages", "non-empty list"),
        (
            "version: 1\nname: x\nstages: [{id: a, job: m:C}]\nstorage: gcs",
            "storage",
            "must be one of",
        ),
        (
            "version: 1\nname: x\nstages: [{id: a, job: m:C}]\ndescription: [1]",
            "description",
            "string",
        ),
        (
            "version: 1\nname: x\nstages: [{id: a, job: m:C}]\ngoldens: ../out",
            "goldens",
            "inside",
        ),
        (
            "version: 1\nname: x\nstages: [{id: 1a, job: m:C}]",
            "stages[0].id",
            "must start",
        ),
        (
            "version: 1\nname: x\nstages: [{id: a, job: m.C}]",
            "stages[0].job",
            "package.module:ClassName",
        ),
        (
            "version: 1\nname: x\nstages: [{id: a, job: m:C}, {id: a, job: m:C}]",
            "stages[1].id",
            "duplicate",
        ),
        (
            "version: 1\nname: x\nstages: [{id: a, job: m:C, params: [1]}]",
            "stages[0].params",
            "mapping",
        ),
        (
            "version: 1\nname: x\nstages: [{id: a, job: m:C, params: {'bad name': 1}}]",
            "stages[0].params",
            "invalid parameter",
        ),
        (
            "version: 1\nname: x\nstages: [{id: a, job: m:C}]\n1: x",
            "",
            "keys must be strings",
        ),
        ("version: 1\nname: x\nstages: [a]", "stages[0]", "must be a mapping"),
    ],
)
def test_top_level_validation(tmp_path, text, field, message):
    exc = error(tmp_path, text, fixture=False)
    assert exc.field == field
    assert message in exc.detail
    assert str(tmp_path) in str(exc)


@pytest.mark.parametrize(
    ("value", "message"),
    [
        ('"fixture:/abs/path"', "must be relative"),
        ('"fixture:../outside"', "must be relative"),
        ('"fixture:"', "must be relative"),
        ('"fixture:fixtures/missing"', "does not exist"),
        ('"output:9bad"', "invalid output name"),
        ('"stage:merge"', "stage:<id>.<param>"),
        ('"stage:later.x"', "earlier stage"),
        ('"s3://real-bucket/data"', "literal remote URI"),
        ('"HTTPS://example.com/x"', "literal remote URI"),
        ("2026-01-01", "quote dates"),
    ],
)
def test_param_validation(tmp_path, value, message):
    text = f"""
    version: 1
    name: x
    stages:
      - id: a
        job: m:C
        params:
          p: {value}
    """
    exc = error(tmp_path, text)
    assert exc.field == "stages[0].params.p"
    assert message in exc.detail


def test_output_sub_paths(tmp_path):
    scenario = load(
        tmp_path,
        """
        version: 1
        name: bundle
        stages:
          - id: write
            job: m:C
            params:
              output_base_uri: output:bundle
              output_data_uri: output:bundle/data
              partition_uri: output:bundle/data/type=place_v2.1
          - id: read
            job: m:C
            params:
              input_uri: stage:write.output_data_uri
              out: output:other/nested/dir
        expect:
          bundle: {}
          bundle/data: {key: id}
          bundle/metadata: {format: json}
          other/nested/dir: {}
        """,
    )
    write, read = scenario.stages
    assert write.params["output_base_uri"] == OutputBinding("bundle")
    assert write.params["output_data_uri"] == OutputBinding("bundle", "data")
    assert write.params["output_data_uri"].ref == "bundle/data"
    assert read.params["out"] == OutputBinding("other", "nested/dir")
    assert scenario.outputs == [
        "bundle",
        "bundle/data",
        "bundle/data/type=place_v2.1",
        "other/nested/dir",
    ]
    assert list(scenario.expect) == [
        "bundle",
        "bundle/data",
        "bundle/metadata",
        "other/nested/dir",
    ]
    assert scenario.expect["bundle/data"].key == ("id",)
    assert split_output_ref("a/b_1/c-2/d=3/e.f") == ("a", "b_1/c-2/d=3/e.f")


@pytest.mark.parametrize(
    ("value", "message"),
    [
        ('"output:bundle/"', "empty segment"),
        ('"output:bundle//data"', "empty segment"),
        ('"output:/abs/data"', "must not be an absolute path"),
        ('"output:bundle/../escape"', "'.' or '..' segments"),
        ('"output:bundle/./data"', "'.' or '..' segments"),
        ('"output:bundle/.hidden"', "must start with a letter"),
        ('"output:bundle/a b"', "contain only letters"),
        ('"output:bundle/a\\\\b"', "contain only letters"),
        ('"output:9bad/data"', "invalid output name"),
    ],
)
def test_output_sub_path_validation(tmp_path, value, message):
    exc = error(
        tmp_path,
        f"""
        version: 1
        name: x
        stages:
          - id: a
            job: m:C
            params:
              p: {value}
        """,
    )
    assert exc.field == "stages[0].params.p"
    assert message in exc.detail


def test_output_sub_path_rules(tmp_path):
    base = """
    version: 1
    name: x
    stages:
      - id: a
        job: m:C
        params: {{one: "output:bundle/data", two: "{value}"}}
    expect:
      {expect}: {{}}
    """
    exc = error(tmp_path, base.format(value="output:bundle/data", expect="bundle"))
    assert "output 'bundle/data' is already bound" in exc.detail
    exc = error(tmp_path, base.format(value="plain", expect="elsewhere/data"))
    assert exc.field == "expect.elsewhere/data"
    assert "no stage binds output 'elsewhere' (outputs: bundle/data)" in exc.detail
    exc = error(tmp_path, base.format(value="plain", expect="bundle/../x"))
    assert exc.field == "expect.bundle/../x"
    assert "'..' segments" in exc.detail
    exc = error(tmp_path, base.format(value="plain", expect="1"))
    assert exc.field == "expect.1"
    assert "no stage binds output 1" in exc.detail
    ok = load(tmp_path, base.format(value="output:bundle", expect="bundle"))
    assert ok.outputs == ["bundle/data", "bundle"]


def test_stage_binding_rules(tmp_path):
    base = """
    version: 1
    name: x
    stages:
      - id: first
        job: m:C
        params: {{out: "output:o1"}}
      - id: second
        job: m:C
        params: {{p: "{value}"}}
    """
    exc = error(tmp_path, base.format(value="stage:first.missing"))
    assert "has no parameter 'missing'" in exc.detail
    exc = error(tmp_path, base.format(value="output:o1"))
    assert "already bound" in exc.detail
    exc = error(tmp_path, base.format(value="stage:second.p"))
    assert "earlier stage" in exc.detail
    ok = load(tmp_path, base.format(value="stage:first.out"))
    assert ok.stages[1].params["p"] == StageBinding("first", "out")


def test_nested_param_errors_name_the_path(tmp_path):
    exc = error(
        tmp_path,
        """
        version: 1
        name: x
        stages:
          - id: a
            job: m:C
            params:
              p: {inner: [ok, 2026-01-01]}
        """,
    )
    assert exc.field == "stages[0].params.p.inner[1]"
    exc = error(
        tmp_path,
        """
        version: 1
        name: x
        stages:
          - id: a
            job: m:C
            params:
              p: {1: x}
        """,
    )
    assert "keys must be strings" in exc.detail


@pytest.mark.parametrize(
    ("settings", "field", "message"),
    [
        ("{key: []}", "expect.out.key", "non-empty list"),
        ("{key: [id, id]}", "expect.out.key", "more than once"),
        ("{key: [1]}", "expect.out.key[0]", "non-empty string"),
        ("{key: id, ignore: id}", "expect.out.ignore", "cannot ignore key"),
        ("{key: id, mask: [id]}", "expect.out.mask", "cannot mask key"),
        ("{format: delta}", "expect.out.format", "must be one of"),
        ("{options: [1]}", "expect.out.options", "mapping"),
        ("{options: {a: [1]}}", "expect.out.options", "invalid reader option"),
        ("{float_precision: -1}", "expect.out.float_precision", "integer >= 0"),
        ("{wkt_precision: true}", "expect.out.wkt_precision", "integer >= 0"),
        ("{max_rows: 0}", "expect.out.max_rows", "integer >= 1"),
        ("{sort_arrays: 3}", "expect.out.sort_arrays", "column name"),
        ("{colour: red}", "expect.out.colour", "unknown field"),
        ("[1]", "expect.out", "must be a mapping"),
    ],
)
def test_expect_validation(tmp_path, settings, field, message):
    exc = error(
        tmp_path,
        f"""
        version: 1
        name: x
        stages:
          - id: a
            job: m:C
            params: {{o: "output:out"}}
        expect:
          out: {settings}
        """,
    )
    assert exc.field == field
    assert message in exc.detail


def test_expect_must_name_a_bound_output(tmp_path):
    exc = error(
        tmp_path,
        """
        version: 1
        name: x
        stages:
          - id: a
            job: m:C
            params: {o: "output:out"}
        expect:
          other: {}
        """,
    )
    assert exc.field == "expect.other"
    assert "outputs: out" in exc.detail
    exc = error(
        tmp_path,
        """
        version: 1
        name: x
        stages: [{id: a, job: m:C}]
        expect: [out]
        """,
    )
    assert exc.field == "expect"


def test_sort_arrays_true_and_null_expect(tmp_path):
    scenario = load(
        tmp_path,
        """
        version: 1
        name: x
        stages:
          - id: a
            job: m:C
            params: {o: "output:out"}
        expect:
          out: {sort_arrays: true, key: id}
        """,
    )
    assert scenario.expect["out"].sort_arrays is True
    scenario = load(
        tmp_path,
        """
        version: 1
        name: x
        stages: [{id: a, job: m:C, params: null}]
        expect: null
        """,
    )
    assert scenario.expect == {}


def test_yaml_problems(tmp_path):
    assert "file is empty" in str(error(tmp_path, "", fixture=False))
    assert "invalid YAML" in str(error(tmp_path, "version: [1", fixture=False))
    exc = error(tmp_path, "version: 1\nversion: 1\nname: x\nstages: []", fixture=False)
    assert "duplicate key 'version'" in str(exc)
    with pytest.raises(ScenarioError, match="cannot read file"):
        load_scenario(tmp_path / "missing.litmus.yaml")


def test_yaml_merge_keys_still_work(tmp_path):
    scenario = load(
        tmp_path,
        """
        version: 1
        name: x
        stages:
          - id: a
            job: m:C
            params:
              <<: {run_id: "1"}
              other: 2
        """,
        fixture=False,
    )
    assert scenario.stages[0].params == {"run_id": "1", "other": 2}


def test_find_scenarios(tmp_path):
    first = write_scenario(tmp_path / "a", "x", name="one.litmus.yaml")
    second = write_scenario(tmp_path / "b", "x", name="two.litmus.yaml")
    write_scenario(tmp_path / ".hidden", "x", name="three.litmus.yaml")
    write_scenario(tmp_path / "b", "x", name="notes.yaml")
    found = find_scenarios([tmp_path, first])
    assert found == [first.resolve(), second.resolve()]
    with pytest.raises(ScenarioError, match="must end with .litmus.yaml"):
        find_scenarios([tmp_path / "b" / "notes.yaml"])
    with pytest.raises(ScenarioError, match="no such file"):
        find_scenarios([tmp_path / "nope"])
    assert is_scenario_file(first)
    assert not is_scenario_file(tmp_path / ".litmus.yaml")
