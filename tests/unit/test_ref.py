from __future__ import annotations

import pytest

from kurokoio import ActorRef


class TestActorRefCreation:
    def test_valid_uri(self) -> None:
        ref = ActorRef("kurokoio://node1/proc1/act1")
        assert ref.node_id == "node1"
        assert ref.process_id == "proc1"
        assert ref.actor_id == "act1"
        assert ref.uri == "kurokoio://node1/proc1/act1"
        assert str(ref) == "kurokoio://node1/proc1/act1"

    def test_equality(self) -> None:
        a = ActorRef("kurokoio://n1/p1/a1")
        b = ActorRef("kurokoio://n1/p1/a1")
        c = ActorRef("kurokoio://n1/p1/a2")
        assert a == b
        assert a != c
        assert hash(a) == hash(b)

    def test_eq_with_non_actorref_returns_notimplemented(self) -> None:
        ref = ActorRef("kurokoio://n1/p1/a1")
        assert ref != "not a ref"

    def test_repr(self) -> None:
        ref = ActorRef("kurokoio://node_a/proc_b/actor_c")
        assert repr(ref) == "ActorRef('kurokoio://node_a/proc_b/actor_c')"

    def test_used_as_dict_key(self) -> None:
        a = ActorRef("kurokoio://n1/p1/a1")
        b = ActorRef("kurokoio://n1/p1/a1")
        d = {a: "value"}
        assert d[b] == "value"


class TestActorRefValidation:
    def test_wrong_scheme_raises(self) -> None:
        with pytest.raises(ValueError, match="must start with"):
            ActorRef("http://n1/p1/a1")

    def test_too_few_parts_raises(self) -> None:
        with pytest.raises(ValueError, match="expected 3 path segments"):
            ActorRef("kurokoio://n1/p1")

    def test_too_many_parts_raises(self) -> None:
        with pytest.raises(ValueError, match="expected 3 path segments"):
            ActorRef("kurokoio://n1/p1/a1/extra")

    def test_empty_segment_raises(self) -> None:
        with pytest.raises(ValueError, match="must not be empty"):
            ActorRef("kurokoio://n1//a1")

    def test_empty_string_raises(self) -> None:
        with pytest.raises(ValueError):
            ActorRef("")

    def test_no_scheme_raises(self) -> None:
        with pytest.raises(ValueError):
            ActorRef("just-a-string")
