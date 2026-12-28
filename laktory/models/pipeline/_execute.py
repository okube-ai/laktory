from laktory._deprecation import warn_deprecated
from laktory._logger import get_logger

logger = get_logger(__name__)


def check_legacy_full_refresh(full_refresh) -> None:
    """
    Fail on the `full_refresh` flag replaced by `refresh` in 0.13.0, still passed by jobs
    deployed before 0.13.0, runs triggered with the former parameters (UI, API, other jobs,
    Airflow `conf`) or `Pipeline.execute()` calls: ignoring it would silently run
    incrementally instead of fully refreshing.

    Parameters
    ----------
    full_refresh:
        Former `full_refresh` flag (`bool` or string), `None` if not set.
    """
    if full_refresh is None or full_refresh == "":
        return

    if isinstance(full_refresh, str):
        full_refresh = full_refresh.strip().lower() in ("yes", "true", "t", "1")

    if full_refresh:
        raise ValueError(
            "`full_refresh` was replaced by `refresh` in Laktory 0.13.0 and is not "
            "supported anymore: run with `refresh='FULL'` instead. For a job deployed "
            "before 0.13.0, redeploy it to get the `refresh` job parameter."
        )

    # `full_refresh=false` runs incrementally, as intended
    warn_deprecated(
        "`full_refresh`",
        since="0.13.0",
        removed_in="0.15.0",
        replacement="`refresh`",
        details="Redeploy jobs deployed before 0.13.0 and update the triggers passing it.",
        stacklevel=3,
    )


def normalize_refresh(refresh: str | None, label: str = "`refresh`") -> str:
    """
    Validate and normalize a `refresh` value: upper case, `INCREMENTAL` by default.
    `RESET`, renamed `RESET_ONLY` in 0.14.0, fails with a message naming its replacement.

    Parameters
    ----------
    refresh:
        `INCREMENTAL`, `FULL` or `RESET_ONLY` (case-insensitive)
    label:
        Name of the parameter, for error messages

    Returns
    -------
    :
        Normalized `refresh`
    """
    refresh = (refresh or "INCREMENTAL").upper()
    if refresh == "RESET":
        raise ValueError(
            f"{label} 'RESET' was renamed 'RESET_ONLY' in 0.14.0. Update the job "
            "triggers and Airflow `conf` passing it."
        )
    if refresh not in ["INCREMENTAL", "FULL", "RESET_ONLY"]:
        raise ValueError(
            f"{label} '{refresh}' is not supported. Use 'INCREMENTAL', 'FULL' or "
            "'RESET_ONLY'."
        )
    return refresh


def normalize_run_parameters(
    refresh: str | None, reset_mode: str | None
) -> tuple[str, str | None]:
    """
    Validate and normalize the run parameters of a pipeline or pipeline node execution,
    independently of the pipeline configuration.

    Parameters
    ----------
    refresh:
        `INCREMENTAL`, `FULL` or `RESET_ONLY` (case-insensitive). Defaults to `INCREMENTAL`.
    reset_mode:
        Optional `reset_mode` override (`DROP`, `TRUNCATE` or `REPLACE`,
        case-insensitive).

    Returns
    -------
    :
        Normalized `refresh` and `reset_mode`
    """
    refresh = normalize_refresh(refresh)

    if not reset_mode:
        return refresh, None

    reset_mode = reset_mode.upper()
    if reset_mode not in ["DROP", "TRUNCATE", "REPLACE"]:
        raise ValueError(
            f"`reset_mode` override '{reset_mode}' is not supported. Use 'DROP', "
            "'TRUNCATE' or 'REPLACE'."
        )
    if refresh == "INCREMENTAL":
        raise ValueError(
            f"`reset_mode` '{reset_mode}' requires `refresh` 'FULL' or 'RESET_ONLY'."
        )
    return refresh, reset_mode


def _execute():
    """Execute pipeline as a script"""
    # TODO: Refactor and integrate into dispatcher / executor / CLI

    import argparse

    import laktory as lk

    # Parse arguments
    parser = argparse.ArgumentParser(
        description="Read pipeline configuration file and execute"
    )
    parser.add_argument(
        "--filepath", type=str, help="Pipeline configuration filepath", required=True
    )
    parser.add_argument(
        "--selects",
        type=str,
        help="Nodes selection",
        default=None,
        required=False,
    )
    parser.add_argument(
        "--refresh",
        type=str,
        help=(
            "What the run does: incremental (no reset, sinks written according to their "
            "mode), full (reset, then reprocess all the data) or reset_only (reset only)"
        ),
        default="INCREMENTAL",
        required=False,
    )
    parser.add_argument(
        "--reset_mode",
        type=str,
        help="Override of sinks reset mode (DROP, TRUNCATE or REPLACE)",
        default=None,
        required=False,
    )
    parser.add_argument(
        "--full_refresh",
        type=str,
        help="Replaced by `--refresh` in 0.13.0: fails if `true`",
        default=None,
        required=False,
    )

    # Get arguments
    args, unknown = parser.parse_known_args()
    filepath = args.filepath
    selects = args.selects
    check_legacy_full_refresh(args.full_refresh)
    refresh = args.refresh or "INCREMENTAL"
    reset_mode = args.reset_mode or None
    selects_str = ""
    if selects:
        selects = selects.split(",")
        selects_str = f" nodes {selects} from"
    logger.info(
        f"Executing{selects_str} pipeline '{filepath}' with refresh '{refresh}'"
    )

    # Read
    with open(filepath, "r", encoding="utf-8-sig") as fp:
        if str(filepath).endswith(".yaml"):
            pl = lk.models.Pipeline.model_validate_yaml(fp)
        else:
            pl = lk.models.Pipeline.model_validate_json(fp.read())

    # Pipeline parameters, pushed down from the job parameters
    params = {}
    ignored = []
    unknown = iter(unknown)
    for arg in unknown:
        name = arg.lstrip("-")
        value = None
        if "=" in name:
            name, value = name.split("=", 1)
        if name not in pl.parameters:
            ignored += [arg]
            continue
        if value is None:
            value = next(unknown, "")
        params[name] = value
    if ignored:
        logger.warning(f"Ignoring unknown arguments {ignored}")

    # Execute
    pl.execute(
        selects=selects,
        refresh=refresh,
        reset_mode=reset_mode,
        params=params or None,
    )
