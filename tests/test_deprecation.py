import warnings

import pytest

from laktory._deprecation import deprecation_message
from laktory._deprecation import rename_deprecated_field
from laktory._deprecation import warn_deprecated
from laktory.exceptions import LaktoryDeprecationWarning


def test_message():
    assert deprecation_message("`purge()`", since="0.14.0") == (
        "`purge()` is deprecated since Laktory 0.14.0."
    )
    assert deprecation_message(
        "`purge()`",
        since="0.14.0",
        removed_in="0.15.0",
        replacement="`reset()`",
        details="See the docs.",
    ) == (
        "`purge()` is deprecated since Laktory 0.14.0 and will be removed in Laktory "
        "0.15.0. Use `reset()` instead. See the docs."
    )


def test_warning_shown_by_default():
    # A FutureWarning, shown by default (unlike DeprecationWarning outside __main__)
    assert issubclass(LaktoryDeprecationWarning, FutureWarning)
    with warnings.catch_warnings(record=True) as caught:
        warnings.resetwarnings()
        warn_deprecated("`x`", since="0.14.0")
    assert [w.category for w in caught] == [LaktoryDeprecationWarning]


def _deprecated_api():
    warn_deprecated("`x`", since="0.14.0")


def test_warning_points_to_caller():
    with pytest.warns(LaktoryDeprecationWarning) as caught:
        _deprecated_api()
    assert caught[0].filename == __file__


def test_rename_field():
    data = {"old": 1, "other": 2}
    with pytest.warns(
        LaktoryDeprecationWarning,
        match="Pipeline node field `old` is deprecated since Laktory 0.14.0 and will be "
        "removed in Laktory 0.15.0. Use `new` instead.",
    ):
        out = rename_deprecated_field(
            data,
            "old",
            "new",
            since="0.14.0",
            removed_in="0.15.0",
            model="Pipeline node",
        )
    assert out == {"new": 1, "other": 2}
    # Input not mutated
    assert data == {"old": 1, "other": 2}


@pytest.mark.parametrize("data", [{"new": 1}, {"old": 1, "new": 2}, None, "x"])
def test_rename_field_unchanged(data):
    with warnings.catch_warnings():
        warnings.simplefilter("error")
        assert rename_deprecated_field(data, "old", "new", since="0.14.0") == data
