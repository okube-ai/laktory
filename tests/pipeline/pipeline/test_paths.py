"""Tests for Pipeline and PipelineNode path computation."""

from pathlib import Path

from laktory import models


def _sink(name):
    return {"format": "JSON", "mode": "OVERWRITE", "path": f"{name}.json"}


def _get_pl(tmp_path):
    return models.Pipeline(
        name="pl",
        root_path=str(tmp_path),
        nodes=[
            models.PipelineNode(name="brz", sinks=[_sink("brz")]),
            models.PipelineNode(
                name="slv", sources=[{"node_name": "brz"}], sinks=[_sink("slv")]
            ),
        ],
    )


def test_root_path_default():
    pl = models.Pipeline(name="pl", nodes=[])
    assert pl.root_path == Path(".laktory/pipelines/pl")


def test_root_path_override(tmp_path):
    pl = models.Pipeline(name="pl", root_path=str(tmp_path), nodes=[])
    assert pl.root_path == tmp_path


def test_root_path_roundtrip():
    pl = models.Pipeline(name="pl", nodes=[])
    dump = pl.model_dump(exclude_unset=True)
    pl2 = models.Pipeline.model_validate(dump)
    assert pl2.root_path == pl.root_path


def test_node_root_path_fallback(tmp_path):
    pl = _get_pl(tmp_path)
    for node in pl.nodes:
        assert node.root_path == tmp_path / node.name


def test_node_checkpoint_path(tmp_path):
    pl = _get_pl(tmp_path)
    for node in pl.nodes:
        assert node.expectations_checkpoint_path == (
            tmp_path
            / node.name
            / "checkpoints"
            / f"expectations-{node._expectations_uuid}"
        )
    # Stable across processes (sha1 of the sink targets)
    assert pl.nodes[0].expectations_checkpoint_path.name == (
        "expectations-7d0b3794-dcd7-1e69-eb10-09755fc19c2c"
    )


def _expectations_path(sinks=None, sources=None):
    pl = models.Pipeline(
        name="pl",
        root_path="/root",
        nodes=[
            models.PipelineNode(
                name="slv",
                sources=sources or [{"table_name": "cat.sch.brz"}],
                sinks=sinks or [],
            )
        ],
    )
    return pl.nodes[0].expectations_checkpoint_path.as_posix()


def test_node_checkpoint_path_scoped_by_sinks():
    """Environments (or stacks) running a pipeline of the same name in a
    workspace don't share the expectations checkpoint when they write
    different tables, as with sink checkpoints."""
    dev = _expectations_path(sinks=[{"table_name": "dev.sch.slv"}])
    prd = _expectations_path(sinks=[{"table_name": "prd.sch.slv"}])
    assert dev != prd
    assert dev.startswith("/root/slv/checkpoints/expectations-")

    # Same targets, in any order: same checkpoint
    a = {"table_name": "dev.sch.slv"}
    b = {"table_name": "dev.sch.slv_copy"}
    assert _expectations_path(sinks=[a, b]) == _expectations_path(sinks=[b, a])

    # Only the targets matter, not the sources
    assert _expectations_path(
        sinks=[a], sources=[{"table_name": "x.y.z"}]
    ) == _expectations_path(sinks=[a])


def test_node_checkpoint_path_scoped_by_sources():
    """A node without sinks is keyed on its sources."""
    dev = _expectations_path(sources=[{"table_name": "dev.sch.brz"}])
    prd = _expectations_path(sources=[{"table_name": "prd.sch.brz"}])
    assert dev != prd


def test_node_checkpoint_path_explicit():
    pl = models.Pipeline(
        name="pl",
        nodes=[
            models.PipelineNode(
                name="slv",
                expectations_checkpoint_path="/chk/slv",
                sinks=[{"table_name": "dev.sch.slv"}],
            )
        ],
    )
    assert pl.nodes[0].expectations_checkpoint_path.as_posix() == "/chk/slv"
    dump = pl.model_dump(mode="json")
    assert dump["nodes"][0]["expectations_checkpoint_path"] == "/chk/slv"


def test_sink_checkpoint_path(tmp_path):
    pl = _get_pl(tmp_path)
    for node in pl.nodes:
        for sink in node.all_sinks:
            assert sink.checkpoint_path == (
                tmp_path / node.name / "checkpoints" / f"sink-{sink._uuid}"
            )


def test_sink_checkpoint_path_after_inject_vars(tmp_path):
    # `Pipeline.inject_vars(inplace=False)` (the default) deep-copies the
    # tree. Sinks are two levels deep (pipeline -> node -> sink), which used
    # to leave `_parent` pointing at a stale, un-injected node after the
    # copy, so `checkpoint_path` silently kept the raw `${vars.env}` - see
    # issue #653.
    pl = models.Pipeline(
        name="pl",
        root_path=str(tmp_path) + "_${vars.env}",
        nodes=[models.PipelineNode(name="brz", sinks=[_sink("brz")])],
    )

    pl2 = pl.inject_vars(vars={"env": "labs"})
    node2 = pl2.nodes[0]
    sink2 = node2.sinks[0]

    assert "${vars.env}" not in str(sink2.checkpoint_path)
    assert sink2.checkpoint_path == (
        Path(f"{tmp_path}_labs") / "brz" / "checkpoints" / f"sink-{sink2._uuid}"
    )
