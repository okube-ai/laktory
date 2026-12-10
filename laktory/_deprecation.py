"""
Deprecation warnings.

Policy: a deprecated feature keeps working for at least one minor release, with a
`LaktoryDeprecationWarning` and a CHANGELOG entry under `### Deprecated`, and is removed
in a later minor release (or the next major release once in 1.x). The removal is then
listed under `### Breaking changes`.
"""

import warnings
from typing import Any

from laktory.exceptions import LaktoryDeprecationWarning

__all__ = [
    "LaktoryDeprecationWarning",
    "deprecation_message",
    "rename_deprecated_field",
    "warn_deprecated",
]


def deprecation_message(
    name: str,
    since: str,
    removed_in: str | None = None,
    replacement: str | None = None,
    details: str | None = None,
) -> str:
    """
    Build the message of a deprecation warning.

    Parameters
    ----------
    name:
        Deprecated feature, formatted as it should appear (e.g. "`purge()`", "Field
        `options`").
    since:
        Laktory version deprecating the feature (e.g. "0.14.0").
    removed_in:
        Laktory version removing the feature. `None` if not planned yet.
    replacement:
        Feature to use instead (e.g. "`reset()`"), `None` if there is none.
    details:
        Additional sentence(s) appended to the message.

    Returns
    -------
    :
        Deprecation message.
    """
    msg = f"{name} is deprecated since Laktory {since}"
    if removed_in:
        msg += f" and will be removed in Laktory {removed_in}"
    msg += "."
    if replacement:
        msg += f" Use {replacement} instead."
    if details:
        msg += f" {details}"
    return msg


def warn_deprecated(
    name: str,
    since: str,
    removed_in: str | None = None,
    replacement: str | None = None,
    details: str | None = None,
    stacklevel: int = 2,
) -> None:
    """
    Emit a `LaktoryDeprecationWarning` with a consistent message.

    Parameters
    ----------
    name:
        Deprecated feature, formatted as it should appear (e.g. "`purge()`").
    since:
        Laktory version deprecating the feature.
    removed_in:
        Laktory version removing the feature. `None` if not planned yet.
    replacement:
        Feature to use instead, `None` if there is none.
    details:
        Additional sentence(s) appended to the message.
    stacklevel:
        Stack level of the warning, as for `warnings.warn` called from the function
        calling `warn_deprecated`: the default `2` points to the code calling that
        deprecated function.

    Examples
    --------
    ```py
    from laktory._deprecation import warn_deprecated


    def purge():
        # Warns: `purge()` is deprecated since Laktory 0.14.0 and will be removed in
        # Laktory 0.15.0. Use `reset()` instead.
        warn_deprecated(
            "`purge()`", since="0.14.0", removed_in="0.15.0", replacement="`reset()`"
        )
    ```
    """
    warnings.warn(
        deprecation_message(
            name=name,
            since=since,
            removed_in=removed_in,
            replacement=replacement,
            details=details,
        ),
        LaktoryDeprecationWarning,
        stacklevel=stacklevel + 1,
    )


def rename_deprecated_field(
    data: Any,
    old: str,
    new: str,
    since: str,
    removed_in: str | None = None,
    model: str | None = None,
) -> Any:
    """
    Move a renamed field to its new name in the raw data of a model, with a deprecation
    warning. Meant for `model_validator(mode="before")`. The data is returned unchanged
    when it is not a dict, doesn't use the old name, or also sets the new one (validation
    then reports the old name as an unknown field, for models forbidding extra fields).

    Parameters
    ----------
    data:
        Raw data of the model.
    old:
        Former field name.
    new:
        New field name.
    since:
        Laktory version renaming the field.
    removed_in:
        Laktory version removing the former name. `None` if not planned yet.
    model:
        Model name, used in the message (e.g. "Pipeline node").

    Returns
    -------
    :
        Data with the field renamed.
    """
    if not isinstance(data, dict) or old not in data or new in data:
        return data
    prefix = f"{model} field" if model else "Field"
    warn_deprecated(
        f"{prefix} `{old}`",
        since=since,
        removed_in=removed_in,
        replacement=f"`{new}`",
        stacklevel=3,
    )
    data = dict(data)
    data[new] = data.pop(old)
    return data
