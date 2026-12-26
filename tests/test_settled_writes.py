"""settled(): a write's always_props are applied whatever path it takes."""
from neo4j_sink.writes import CypherWrite, settled


def _write(**over):
    fields = {"label": "Contract", "primary_key": {"contract_key": "k"},
              "set_props": {"title": "x"}, "always_props": {"is_current": True}}
    fields.update(over)
    return CypherWrite(**fields)


def test_an_unguarded_write_sets_its_always_props():
    write = settled(_write())
    assert write.set_props == {"title": "x", "is_current": True}
    assert write.always_props is None


def test_a_guarded_write_keeps_them_apart_for_the_guard():
    write = _write(guard_prop="canonical_publication_date")
    assert settled(write) is write


def test_a_write_without_always_props_is_unchanged():
    write = _write(always_props=None)
    assert settled(write) is write


def test_the_rendered_write_is_left_as_rendered():
    write = _write()
    settled(write)
    assert write.set_props == {"title": "x"}
    assert write.always_props == {"is_current": True}
