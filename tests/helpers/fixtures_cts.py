"""Shared CTS test constants and synthetic job-payload builders."""

from typing import Any, Final

from cdm_data_loaders.io.cts.models import INPUT_MOUNT, OUTPUT_MOUNT

TEST_CTS_BASE_URL: Final[str] = "https://cts.example.org/services/cts"
TEST_CTS_BEARER_VAL: Final[str] = "kbase-auth-value-xyz"


def build_cts_job_payload(
    job_id: str = "job-test",
    *,
    state: str = "complete",
    error: str | None = None,
    outputs: list[dict[str, Any]] | None = None,
    output_file_count: int | None = None,
    input_file_count: int | None = 2,
    num_containers: int = 1,
    output_dir: str | None = None,
    args: object = None,
    updated_at: str | None = None,
    transition_times: list[dict[str, Any]] | None = None,
    cluster: str = "perlmutter-jaws",
    include_mount_points: bool = True,
) -> dict[str, Any]:
    """Build a synthetic CTS ``Job`` or ``JobPreview`` JSON dictionary for unit tests.

    :param str job_id: CTS job identifier
    :param str state: CTS job lifecycle state
    :param str | None error: optional CTS error string
    :param list[dict[str, Any]] | None outputs: optional CTS output file descriptors
    :param int | None output_file_count: explicit ``output_file_count`` (defaults to ``len(outputs)`` when ``outputs`` is given)
    :param int | None input_file_count: optional ``input_file_count`` value
    :param int num_containers: number of job containers
    :param str | None output_dir: optional ``job_input.output_dir`` (supports ``{job_id}`` placeholder)
    :param object args: optional ``job_input.params['args']`` value
    :param str | None updated_at: optional timestamp used to synthesize one transition entry
    :param list[dict[str, Any]] | None transition_times: explicit ``transition_times`` entries overriding ``updated_at``
    :param str cluster: target CTS compute cluster
    :param bool include_mount_points: whether to include default mount points in ``job_input.params``
    :return dict[str, Any]: JSON-serializable CTS job payload dictionary
    """
    params: dict[str, Any] = {}
    if include_mount_points:
        params["input_mount_point"] = INPUT_MOUNT
        params["output_mount_point"] = OUTPUT_MOUNT
    if num_containers > 1:
        params["declobber"] = True
    if args is not None:
        params["args"] = args

    resolved_transitions = (
        list(transition_times)
        if transition_times is not None
        else ([{"state": state, "time": updated_at}] if updated_at is not None else [])
    )
    resolved_output_dir = (output_dir or f"cts/out/{job_id}/").format(job_id=job_id)

    payload: dict[str, Any] = {
        "id": job_id,
        "state": state,
        "user": "alice",
        "job_input": {
            "cluster": cluster,
            "num_containers": num_containers,
            "output_dir": resolved_output_dir,
            "params": params,
        },
        "transition_times": resolved_transitions,
    }
    if error is not None:
        payload["error"] = error
    if input_file_count is not None:
        payload["input_file_count"] = input_file_count
    if outputs is not None:
        payload["outputs"] = outputs
    if output_file_count is not None:
        payload["output_file_count"] = output_file_count
    elif outputs is not None:
        payload["output_file_count"] = len(outputs)
    return payload
