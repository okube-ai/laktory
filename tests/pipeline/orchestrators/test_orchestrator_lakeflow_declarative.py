"""
Tests for LakeflowDeclarativePipelineOrchestrator (LDP) and comparative
behaviour against SparkDeclarativePipelineOrchestrator (SDP).

Feature matrix:
  - Orchestrator type flags (is_orchestrator_ldp / is_orchestrator_sdp)
  - Schema propagation from orchestrator to table sinks
  - sdp_table_or_view_kwargs per dataset type (batch, streaming, pipeline view)
  - is_streaming() on table sinks derived from source as_stream flag
  - LDP expectations: WARN/DROP/FAIL produce non-empty dicts on node and sink
  - LDP streaming context: incompatible expectation type raises TypeError
  - LDP configuration: requirements (JSON list including laktory), config_filepath
  - LDP guard: pipeline view nodes raise ValueError
"""

import json

import pytest
from pydantic import ValidationError

from laktory import models
from laktory.models.datasinks.pipelineviewdatasink import PipelineViewDataSink

_LDP_ORCH = {
    "type": "LAKEFLOW_DECLARATIVE_PIPELINE",
    "catalog": "dev",
    "schema": "sandbox",
}
_SDP_ORCH = {
    "type": "SPARK_DECLARATIVE_PIPELINE",
    "database": "default",
}

_ORCHESTRATORS = [
    pytest.param(_LDP_ORCH, id="ldp"),
    pytest.param(_SDP_ORCH, id="sdp"),
]


def _get_pl(orchestrator_dict, tmp_path=""):
    return models.Pipeline.model_validate(
        {
            "name": "pl-declarative",
            "orchestrator": orchestrator_dict,
            "nodes": [
                {
                    "name": "brz",
                    "sources": [{"format": "JSON", "path": f"{tmp_path}/brz_source/"}],
                    "sinks": [{"table_name": "brz"}],
                },
                {
                    "name": "slv",
                    "sources": [{"node_name": "brz"}],
                    "sinks": [{"table_name": "slv"}],
                    "expectations": [
                        {"name": "x1 positive", "expr": "x1 > 0", "action": "WARN"},
                        {
                            "name": "id not null",
                            "expr": "id IS NOT NULL",
                            "action": "DROP",
                        },
                        {
                            "name": "x1 not negative",
                            "expr": "x1 >= 0",
                            "action": "FAIL",
                        },
                    ],
                },
                {
                    "name": "slv_stream",
                    "sources": [{"node_name": "brz", "as_stream": True}],
                    "sinks": [{"table_name": "slv_stream"}],
                },
                {
                    "name": "gld_view",
                    "sources": [{"node_name": "slv"}],
                    "sinks": [{"pipeline_view_name": "gld_view"}],
                },
            ],
        }
    )


# --------------------------------------------------------------------------- #
# Orchestrator type flags                                                     #
# --------------------------------------------------------------------------- #


@pytest.mark.parametrize("orchestrator_dict", _ORCHESTRATORS)
def test_orchestrator_type(orchestrator_dict):
    pl = _get_pl(orchestrator_dict)
    is_ldp = orchestrator_dict["type"] == "LAKEFLOW_DECLARATIVE_PIPELINE"
    assert pl.is_orchestrator_ldp == is_ldp
    assert pl.is_orchestrator_sdp == (not is_ldp)


# --------------------------------------------------------------------------- #
# Schema propagation                                                          #
# --------------------------------------------------------------------------- #


@pytest.mark.parametrize("orchestrator_dict", _ORCHESTRATORS)
def test_schema_propagation(orchestrator_dict):
    pl = _get_pl(orchestrator_dict)
    is_ldp = orchestrator_dict["type"] == "LAKEFLOW_DECLARATIVE_PIPELINE"

    for node in pl.nodes:
        for sink in node.all_sinks:
            if isinstance(sink, PipelineViewDataSink):
                continue
            if is_ldp:
                assert sink.catalog_name == "dev", f"node={node.name}"
                assert sink.schema_name == "sandbox", f"node={node.name}"
            else:
                assert sink.catalog_name is None, f"node={node.name}"
                assert sink.schema_name == "default", f"node={node.name}"


# --------------------------------------------------------------------------- #
# sdp_table_or_view_kwargs                                                    #
# --------------------------------------------------------------------------- #


@pytest.mark.parametrize("orchestrator_dict", _ORCHESTRATORS)
def test_sdp_table_or_view_kwargs(orchestrator_dict):
    pl = _get_pl(orchestrator_dict)
    is_ldp = orchestrator_dict["type"] == "LAKEFLOW_DECLARATIVE_PIPELINE"
    nd = pl.nodes_dict

    # Batch table: LDP uses full UC name; SDP uses table name only (no catalog)
    brz_kwargs = nd["brz"].sinks[0].sdp_table_or_view_kwargs
    if is_ldp:
        assert brz_kwargs == {"name": "dev.sandbox.brz"}
    else:
        assert brz_kwargs == {"name": "brz"}

    # Streaming table: same name logic as batch
    stream_kwargs = nd["slv_stream"].sinks[0].sdp_table_or_view_kwargs
    if is_ldp:
        assert stream_kwargs == {"name": "dev.sandbox.slv_stream"}
    else:
        assert stream_kwargs == {"name": "slv_stream"}

    # Pipeline view: always keyed by view name regardless of orchestrator
    view_sink = nd["gld_view"].sinks[0]
    assert isinstance(view_sink, PipelineViewDataSink)
    assert view_sink.sdp_table_or_view_kwargs == {"name": "gld_view"}


# --------------------------------------------------------------------------- #
# is_streaming                                                                #
# --------------------------------------------------------------------------- #


@pytest.mark.parametrize("orchestrator_dict", _ORCHESTRATORS)
def test_is_streaming(orchestrator_dict):
    pl = _get_pl(orchestrator_dict)
    nd = pl.nodes_dict

    assert nd["brz"].sinks[0].is_streaming() is False
    assert nd["slv"].sinks[0].is_streaming() is False
    assert nd["slv_stream"].sinks[0].is_streaming() is True
    assert nd["gld_view"].sinks[0].is_streaming() is False


# --------------------------------------------------------------------------- #
# Expectations - LDP                                                          #
# --------------------------------------------------------------------------- #


def test_ldp_expectations():
    pl = _get_pl(_LDP_ORCH)
    slv = pl.nodes_dict["slv"]

    assert slv.ldp_warning_expectations == {"x1 positive": "x1 > 0"}
    assert slv.ldp_drop_expectations == {"id not null": "id IS NOT NULL"}
    assert slv.ldp_fail_expectations == {"x1 not negative": "x1 >= 0"}

    slv_sink = slv.sinks[0]
    assert slv_sink.ldp_warning_expectations == {"x1 positive": "x1 > 0"}
    assert slv_sink.ldp_drop_expectations == {"id not null": "id IS NOT NULL"}
    assert slv_sink.ldp_fail_expectations == {"x1 not negative": "x1 >= 0"}

    brz = pl.nodes_dict["brz"]
    assert brz.ldp_warning_expectations == {}
    assert brz.ldp_drop_expectations == {}
    assert brz.ldp_fail_expectations == {}


# --------------------------------------------------------------------------- #
# Expectations - SDP                                                          #
# --------------------------------------------------------------------------- #


def test_sdp_expectations_empty():
    pl = _get_pl(_SDP_ORCH)
    slv = pl.nodes_dict["slv"]

    assert slv.sdp_warning_expectations == {}
    assert slv.sdp_drop_expectations == {}
    assert slv.sdp_fail_expectations == {}

    slv_sink = slv.sinks[0]
    assert slv_sink.sdp_warning_expectations == {}
    assert slv_sink.sdp_drop_expectations == {}
    assert slv_sink.sdp_fail_expectations == {}


def test_sdp_execute_raises_for_expectations(monkeypatch):
    import laktory

    monkeypatch.setattr(laktory, "is_sdp_execute", lambda: True)

    pl = _get_pl(_SDP_ORCH)
    slv = pl.nodes_dict["slv"]
    slv._stage_df = True  # non-None; SDP guard runs before any df method calls

    with pytest.raises(TypeError, match="not natively supported by SDP"):
        slv.check_expectations()


# --------------------------------------------------------------------------- #
# Expectations - LDP streaming                                                #
# --------------------------------------------------------------------------- #


def test_ldp_streaming_incompatible_expectations_raise(monkeypatch, spark):
    import narwhals as nw

    import laktory
    from laktory.models import DataQualityExpectation

    monkeypatch.setattr(laktory, "is_ldp_execute", lambda: True)

    pl = _get_pl(_LDP_ORCH)
    slv = pl.nodes_dict["slv"]

    slv.expectations = [
        DataQualityExpectation(
            name="row count ok", expr="COUNT(*) > 0", type="AGGREGATE"
        )
    ]

    streaming_df = spark.readStream.format("rate").load().limit(5)
    slv._stage_df = nw.from_native(streaming_df)

    with pytest.raises(TypeError, match="not natively supported by Lakeflow"):
        slv.check_expectations()


# --------------------------------------------------------------------------- #
# LDP configuration: requirements and config_filepath                         #
# --------------------------------------------------------------------------- #


def test_ldp_configuration_executor_flag():
    """configuration['laktory.executor'] is set to 'LDP' so the runtime can detect LDP context."""
    pl = _get_pl(_LDP_ORCH)
    assert pl.orchestrator.configuration.get("laktory.executor") == "LDP"


def test_is_ldp_execute_flag_true(spark):
    """is_ldp_execute() returns True when laktory.executor=LDP is in Spark conf."""
    import laktory

    _spark = laktory.get_spark_session()
    _spark.conf.set("laktory.executor", "LDP")
    try:
        assert laktory.is_ldp_execute() is True
    finally:
        _spark.conf.unset("laktory.executor")


def test_is_ldp_execute_flag_false_by_default(spark):
    """is_ldp_execute() returns False when laktory.executor is not set."""
    import laktory

    _spark = laktory.get_spark_session()
    try:
        _spark.conf.unset("laktory.executor")
    except Exception:
        pass
    assert laktory.is_ldp_execute() is False


def test_ldp_configuration_requirements():
    """configuration['requirements'] is a JSON list that includes laktory."""
    pl = _get_pl(_LDP_ORCH)
    conf = pl.orchestrator.configuration

    assert "laktory.requirements" in conf
    reqs = json.loads(conf["laktory.requirements"])
    assert isinstance(reqs, list)
    assert any("laktory" in r for r in reqs)


def test_ldp_configuration_requirements_custom_dep():
    """Extra pipeline dependencies appear in configuration['requirements']."""
    pl = models.Pipeline.model_validate(
        {
            "name": "pl-declarative",
            "orchestrator": _LDP_ORCH,
            "dependencies": ["my-package==1.2.3"],
            "nodes": [
                {
                    "name": "brz",
                    "sources": [{"format": "JSON", "path": "/src/"}],
                    "sinks": [{"table_name": "brz"}],
                }
            ],
        }
    )
    reqs = json.loads(pl.orchestrator.configuration["laktory.requirements"])
    assert any("my-package" in r for r in reqs)
    assert any("laktory" in r for r in reqs)


def test_ldp_configuration_filepath():
    """configuration['config_filepath'] starts with /Workspace and encodes the pipeline name."""
    pl = _get_pl(_LDP_ORCH)
    conf = pl.orchestrator.configuration

    assert "laktory.config_filepath" in conf
    fp = conf["laktory.config_filepath"]
    assert fp.startswith("/Workspace")
    assert pl.name in fp
    assert fp.endswith(".json")


# --------------------------------------------------------------------------- #
# LDP guard: view nodes are rejected                                          #
# --------------------------------------------------------------------------- #


def test_ldp_view_node_raises():
    """A TableDataSink with table_type=VIEW (SQL view) must raise with LAKEFLOW_DECLARATIVE_PIPELINE."""
    with pytest.raises((ValueError, ValidationError), match="view"):
        models.Pipeline.model_validate(
            {
                "name": "pl-declarative",
                "orchestrator": _LDP_ORCH,
                "nodes": [
                    {
                        "name": "brz",
                        "sources": [{"format": "JSON", "path": "/src/"}],
                        "sinks": [{"table_name": "brz"}],
                    },
                    {
                        "name": "gld_view",
                        "sources": [{"node_name": "brz"}],
                        "sinks": [{"table_name": "gld_view", "table_type": "VIEW"}],
                    },
                ],
            }
        )


# --------------------------------------------------------------------------- #
# reset_mode incompatibility with LDP/SDP                                     #
# --------------------------------------------------------------------------- #


@pytest.mark.parametrize("orchestrator_dict", _ORCHESTRATORS)
@pytest.mark.parametrize(
    "sink_kwargs",
    [
        pytest.param({"reset_mode": "TRUNCATE"}, id="truncate"),
        pytest.param({"reset_mode": "REPLACE"}, id="replace"),
    ],
)
def test_reset_mode_non_drop_raises_under_declarative_orchestrator(
    orchestrator_dict, sink_kwargs
):
    with pytest.raises((ValueError, ValidationError), match="reset_mode"):
        models.Pipeline.model_validate(
            {
                "name": "pl-declarative",
                "orchestrator": orchestrator_dict,
                "nodes": [
                    {
                        "name": "brz",
                        "sources": [{"format": "JSON", "path": "/src/"}],
                        "sinks": [{"table_name": "brz", **sink_kwargs}],
                    },
                ],
            }
        )


@pytest.mark.parametrize("orchestrator_dict", _ORCHESTRATORS)
def test_reset_mode_default_drop_ok_under_declarative_orchestrator(
    orchestrator_dict,
):
    models.Pipeline.model_validate(
        {
            "name": "pl-declarative",
            "orchestrator": orchestrator_dict,
            "nodes": [
                {
                    "name": "brz",
                    "sources": [{"format": "JSON", "path": "/src/"}],
                    "sinks": [{"table_name": "brz"}],
                },
            ],
        }
    )


def test_reset_mode_non_drop_ok_under_lakeflow_job():
    models.Pipeline.model_validate(
        {
            "name": "pl-job",
            "orchestrator": {
                "type": "LAKEFLOW_JOB",
                "serverless_environment_version": "1",
            },
            "nodes": [
                {
                    "name": "brz",
                    "sources": [{"format": "JSON", "path": "/src/"}],
                    "sinks": [{"table_name": "brz", "reset_mode": "TRUNCATE"}],
                },
            ],
        }
    )


# --------------------------------------------------------------------------- #
# Shared sink targets under LDP/SDP (append flows)                            #
# --------------------------------------------------------------------------- #


@pytest.mark.parametrize("orchestrator_dict", _ORCHESTRATORS)
def test_duplicate_sink_target_raises_under_declarative_orchestrator(orchestrator_dict):
    """Batch sinks can't be written through append flows"""
    with pytest.raises((ValueError, ValidationError), match="not a streaming table"):
        models.Pipeline.model_validate(
            {
                "name": "pl-declarative",
                "orchestrator": orchestrator_dict,
                "nodes": [
                    {
                        "name": "n1",
                        "sources": [{"format": "JSON", "path": "/src1/"}],
                        "sinks": [{"table_name": "shared"}],
                    },
                    {
                        "name": "n2",
                        "sources": [{"format": "JSON", "path": "/src2/"}],
                        "sinks": [{"table_name": "shared"}],
                    },
                ],
            }
        )


@pytest.mark.parametrize("orchestrator_dict", _ORCHESTRATORS)
def test_distinct_sink_targets_ok_under_declarative_orchestrator(orchestrator_dict):
    models.Pipeline.model_validate(
        {
            "name": "pl-declarative",
            "orchestrator": orchestrator_dict,
            "nodes": [
                {
                    "name": "n1",
                    "sources": [{"format": "JSON", "path": "/src1/"}],
                    "sinks": [{"table_name": "t_a"}],
                },
                {
                    "name": "n2",
                    "sources": [{"format": "JSON", "path": "/src2/"}],
                    "sinks": [{"table_name": "t_b"}],
                },
            ],
        }
    )


def _get_shared_pl(orchestrator_dict, sinks=None, expectations=None, extra_nodes=None):
    """Two streaming nodes appending to `shared`, one batch node writing `other`"""
    sinks = sinks or {}
    expectations = expectations or {}
    nodes = []
    for name in ["n1", "n2"]:
        nodes += [
            {
                "name": name,
                "sources": [{"format": "JSON", "path": f"/{name}/", "as_stream": True}],
                "sinks": [{"table_name": "shared", **sinks.get(name, {})}],
                "expectations": expectations.get(name, []),
            }
        ]
    nodes += [
        {
            "name": "n3",
            "sources": [{"format": "JSON", "path": "/n3/"}],
            "sinks": [{"table_name": "other"}],
        }
    ]
    nodes += extra_nodes or []
    return models.Pipeline.model_validate(
        {"name": "pl-declarative", "orchestrator": orchestrator_dict, "nodes": nodes}
    )


@pytest.mark.parametrize("orchestrator_dict", _ORCHESTRATORS)
def test_shared_streaming_sink_under_declarative_orchestrator(
    orchestrator_dict, recwarn
):
    pl = _get_shared_pl(orchestrator_dict)

    name = pl.nodes_dict["n1"].sinks[0].sdp_table_or_view_name
    assert list(pl.sdp_append_flow_sinks) == [name]
    assert [s.sdp_append_flow_name for s in pl.sdp_append_flow_sinks[name]] == [
        "shared__n1",
        "shared__n2",
    ]
    assert pl.get_sdp_streaming_table_kwargs(name) == {"name": name}

    # Declarative pipelines reset shared tables once: no shared sink reset warnings
    assert not [w for w in recwarn if "write to" in str(w.message)]


@pytest.mark.parametrize("orchestrator_dict", _ORCHESTRATORS)
@pytest.mark.parametrize(
    "reader",
    [
        {"sources": [{"node_name": "n1", "as_stream": True}]},
        {
            "sources": [{"format": "JSON", "path": "/n4/"}],
            "transformer": {
                "nodes": [
                    {"expr": "SELECT * FROM {df} UNION ALL SELECT * FROM {nodes.n1}"}
                ]
            },
        },
    ],
    ids=["node_name", "transformer"],
)
def test_append_flow_writer_read_raises_under_declarative_orchestrator(
    orchestrator_dict, reader
):
    """Reading a writer of an append-flow table would return the rows of all its writers"""
    reader = {"name": "n4", "sinks": [{"table_name": "n4"}]} | reader
    with pytest.raises(
        (ValueError, ValidationError), match="Node 'n4' reads node 'n1'"
    ):
        _get_shared_pl(orchestrator_dict, extra_nodes=[reader])


@pytest.mark.parametrize("orchestrator_dict", _ORCHESTRATORS)
def test_append_flow_table_read_under_declarative_orchestrator(orchestrator_dict):
    """The table of an append flow can be read as a whole, and other nodes as usual"""
    readers = [
        {
            "name": "n4",
            "sources": [{"table_name": "shared", "as_stream": True}],
            "sinks": [{"table_name": "n4"}],
        },
        {
            "name": "n5",
            "sources": [{"node_name": "n3"}],
            "sinks": [{"table_name": "n5"}],
        },
    ]
    _get_shared_pl(orchestrator_dict, extra_nodes=readers)


@pytest.mark.parametrize("orchestrator_dict", _ORCHESTRATORS)
def test_shared_sink_cdc_raises_under_declarative_orchestrator(orchestrator_dict):
    cdc = {
        "mode": "MERGE",
        "merge_cdc_options": {"primary_keys": ["id"], "order_by": "id"},
    }
    with pytest.raises((ValueError, ValidationError), match="not a streaming table"):
        _get_shared_pl(orchestrator_dict, sinks={"n2": cdc})


@pytest.mark.parametrize("orchestrator_dict", _ORCHESTRATORS)
def test_shared_sink_inferred_under_declarative_orchestrator(orchestrator_dict):
    pl = _get_shared_pl(
        orchestrator_dict, sinks={"n1": {"shared": None}, "n2": {"shared": None}}
    )
    name = pl.nodes_dict["n1"].sinks[0].sdp_table_or_view_name
    assert list(pl.sdp_append_flow_sinks) == [name]


@pytest.mark.parametrize("orchestrator_dict", _ORCHESTRATORS)
@pytest.mark.parametrize(
    "shared",
    [True, {"where": "feed = 'a'"}],
)
def test_shared_sink_writer_column_under_declarative_orchestrator(
    orchestrator_dict, shared
):
    with pytest.raises((ValueError, ValidationError), match="not supported with"):
        _get_shared_pl(
            orchestrator_dict,
            sinks={"n1": {"shared": shared}, "n2": {"shared": shared}},
        )


@pytest.mark.parametrize("orchestrator_dict", _ORCHESTRATORS)
def test_shared_sink_table_properties(orchestrator_dict):
    # Declared on a single sink
    comment = {"metadata": {"comment": "pooled"}}
    pl = _get_shared_pl(orchestrator_dict, sinks={"n2": comment})
    name = pl.nodes_dict["n1"].sinks[0].sdp_table_or_view_name
    assert pl.get_sdp_streaming_table_kwargs(name)["comment"] == "pooled"

    # Conflicting
    with pytest.raises((ValueError, ValidationError), match="conflicting `comment`"):
        _get_shared_pl(
            orchestrator_dict,
            sinks={"n1": {"metadata": {"comment": "other"}}, "n2": comment},
        )

    # Different formats
    with pytest.raises((ValueError, ValidationError), match="different formats"):
        _get_shared_pl(orchestrator_dict, sinks={"n2": {"format": "PARQUET"}})


def test_shared_sink_ldp_expectations():
    e = [{"name": "positive", "expr": "x1 > 0", "action": "WARN"}]
    pl = _get_shared_pl(_LDP_ORCH, expectations={"n1": e, "n2": e})
    name = pl.nodes_dict["n1"].sinks[0].sdp_table_or_view_name
    assert pl.get_sdp_streaming_table_kwargs(name)["expect_all"] == {
        "positive": "x1 > 0"
    }

    with pytest.raises((ValueError, ValidationError), match="different expectations"):
        _get_shared_pl(_LDP_ORCH, expectations={"n1": e})


@pytest.mark.parametrize("orchestrator_dict", _ORCHESTRATORS)
def test_shared_sink_same_node_raises(orchestrator_dict):
    with pytest.raises((ValueError, ValidationError), match="more than once"):
        models.Pipeline.model_validate(
            {
                "name": "pl-declarative",
                "orchestrator": orchestrator_dict,
                "nodes": [
                    {
                        "name": "n1",
                        "sources": [
                            {"format": "JSON", "path": "/n1/", "as_stream": True}
                        ],
                        "sinks": [{"table_name": "shared"}, {"table_name": "shared"}],
                    }
                ],
            }
        )


def _run_script(script_name, pl, config, tmp_path, monkeypatch):
    """Run an LDP/SDP definition script against a mocked `pyspark.pipelines`"""
    import runpy
    import sys
    from pathlib import Path
    from unittest.mock import MagicMock

    import pyspark
    from pyspark.sql import SparkSession

    import laktory

    config_filepath = tmp_path / "config.json"
    config_filepath.write_text(json.dumps(config))
    conf = {
        "laktory.config_filepath": str(config_filepath),
        "laktory.requirements": "[]",
    }
    spark = MagicMock()
    spark.conf.get.side_effect = lambda key, *args: conf.get(
        key, args[0] if args else None
    )
    monkeypatch.setattr(SparkSession, "getActiveSession", lambda: spark)

    dp = MagicMock()
    monkeypatch.setitem(sys.modules, "pyspark.pipelines", dp)
    monkeypatch.setattr(pyspark, "pipelines", dp, raising=False)

    script = Path(laktory.__file__).parent / "resources" / "scripts" / script_name
    runpy.run_path(str(script), init_globals={"spark": spark})
    return dp


def test_ldp_script_shared_sink(tmp_path, monkeypatch):
    e = [{"name": "positive", "expr": "x1 > 0", "action": "WARN"}]
    pl = _get_shared_pl(_LDP_ORCH, expectations={"n1": e, "n2": e})
    dp = _run_script(
        "laktory_ldp.py",
        pl,
        pl.orchestrator.config_file.content_dict,
        tmp_path,
        monkeypatch,
    )

    dp.create_streaming_table.assert_called_once_with(
        name="dev.sandbox.shared", expect_all={"positive": "x1 > 0"}
    )
    assert [c.kwargs for c in dp.append_flow.call_args_list] == [
        {"target": "dev.sandbox.shared", "name": "shared__n1"},
        {"target": "dev.sandbox.shared", "name": "shared__n2"},
    ]
    dp.materialized_view.assert_called_once_with(name="dev.sandbox.other")
    dp.table.assert_not_called()


def test_sdp_script_shared_sink(tmp_path, monkeypatch):
    pl = _get_shared_pl(_SDP_ORCH)
    dp = _run_script(
        "laktory_sdp.py", pl, pl.orchestrator.config_dict, tmp_path, monkeypatch
    )

    dp.create_streaming_table.assert_called_once_with(name="shared")
    assert [c.kwargs for c in dp.append_flow.call_args_list] == [
        {"target": "shared", "name": "shared__n1"},
        {"target": "shared", "name": "shared__n2"},
    ]
    dp.materialized_view.assert_called_once_with(name="other")
    dp.table.assert_not_called()


def test_duplicate_sink_target_ok_under_lakeflow_job():
    """Two nodes can write to the same output table under LAKEFLOW_JOB, as shared sinks"""
    models.Pipeline.model_validate(
        {
            "name": "pl-job",
            "orchestrator": {
                "type": "LAKEFLOW_JOB",
                "serverless_environment_version": "1",
            },
            "nodes": [
                {
                    "name": "n1",
                    "sources": [{"format": "JSON", "path": "/src1/"}],
                    "sinks": [{"table_name": "shared", "shared": True}],
                },
                {
                    "name": "n2",
                    "sources": [{"format": "JSON", "path": "/src2/"}],
                    "sinks": [{"table_name": "shared", "shared": True}],
                },
            ],
        }
    )


# --------------------------------------------------------------------------- #
# LDP dependency inference: batch -> batch node chain                          #
# --------------------------------------------------------------------------- #


def _get_batch_chain_pl():
    """Pure-batch brz -> slv -> gld chain (no streaming source anywhere)."""
    return models.Pipeline.model_validate(
        {
            "name": "pl-batch-chain",
            "orchestrator": _LDP_ORCH,
            "nodes": [
                {
                    "name": "brz",
                    "sources": [{"format": "JSON", "path": "/src/"}],
                    "sinks": [{"table_name": "brz"}],
                },
                {
                    "name": "slv",
                    "sources": [{"node_name": "brz"}],
                    "sinks": [{"table_name": "slv"}],
                },
                {
                    "name": "gld",
                    "sources": [{"node_name": "slv"}],
                    "sinks": [{"table_name": "gld"}],
                },
            ],
        }
    )


def _spy_table_read(monkeypatch, sentinel):
    """Patch TableDataSource._read_spark to record the read target and return a sentinel."""
    from laktory.models.datasources.tabledatasource import TableDataSource

    names = []

    def fake_read_spark(self):
        names.append(self.full_name)
        return sentinel

    monkeypatch.setattr(TableDataSource, "_read_spark", fake_read_spark)
    return names


def test_ldp_batch_to_batch_reads_from_sink(monkeypatch):
    """
    Regression: under an LDP declarative runtime, a batch->batch node chain must
    read the upstream from its registered dataset (spark.read.table) so Lakeflow
    can infer the dependency edge, instead of reusing the cached in-memory
    output_df.
    """
    import laktory

    # Simulate execution inside the Lakeflow runtime
    monkeypatch.setattr(laktory, "is_ldp_execute", lambda: True)

    pl = _get_batch_chain_pl()
    slv = pl.nodes_dict["slv"]

    # Pure-batch chain: no streaming source, so the old code path would have
    # short-circuited to the cached output_df.
    assert slv.has_streaming_source is False

    # Simulate slv already executed in the same interpreter (cached output_df)
    sentinel_cached = object()
    slv._output_df = sentinel_cached

    # Spy on the table read (spark.read.table equivalent)
    sentinel_table = object()
    names = _spy_table_read(monkeypatch, sentinel_table)

    # gld reads slv as a batch pipeline-node source
    source = pl.nodes_dict["gld"].sources[0]
    df = source._read_spark()

    assert names == [slv.primary_sink.sdp_table_or_view_name]
    assert df is sentinel_table
    assert df is not sentinel_cached


def test_batch_to_batch_reuses_cached_output_when_not_declarative(monkeypatch):
    """
    Outside a declarative runtime (local execution), a batch->batch chain keeps
    the in-memory short-circuit: the cached output_df is returned and no table is
    read.
    """
    import laktory
    from laktory.models.datasources.tabledatasource import TableDataSource

    # Default local context: not executing inside a declarative runtime
    monkeypatch.setattr(laktory, "is_ldp_execute", lambda: False)
    monkeypatch.setattr(laktory, "is_sdp_execute", lambda: False)

    pl = _get_batch_chain_pl()
    slv = pl.nodes_dict["slv"]

    sentinel_cached = object()
    slv._output_df = sentinel_cached

    def fail_read_spark(self):
        raise AssertionError("table read must not happen for local runs")

    monkeypatch.setattr(TableDataSource, "_read_spark", fail_read_spark)

    source = pl.nodes_dict["gld"].sources[0]
    df = source._read_spark()

    assert df is sentinel_cached
