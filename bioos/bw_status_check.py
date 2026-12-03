import argparse
import json
import logging
import sys

from bioos.config import DEFAULT_ENDPOINT
from bioos.ops.auth import login_to_bioos, resolve_workspace
from bioos.resource.workflows import Run


def get_logger():
    """Setup logger"""
    logger = logging.getLogger('bw_status_check')
    if not logger.handlers:
        handler = logging.StreamHandler()
        formatter = logging.Formatter(
            '%(asctime)s - %(levelname)s - %(message)s')
        handler.setFormatter(formatter)
        logger.addHandler(handler)
        logger.setLevel(logging.INFO)
    return logger


def build_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(
        description='Bio-OS Workflow Run Status Check Tool',
        formatter_class=argparse.RawDescriptionHelpFormatter,
    )
    parser.add_argument('--ak', required=False, help='Access key for your Bio-OS instance platform account')
    parser.add_argument('--sk', required=False, help='Secret key for your Bio-OS instance platform account')
    parser.add_argument('--workspace_name', required=True, help='Target workspace name')
    parser.add_argument('--submission_id', required=True, help='ID of the submission to check')
    parser.add_argument('--endpoint', help='Bio-OS instance platform endpoint', default=DEFAULT_ENDPOINT)
    parser.add_argument('--page_size', type=int, default=0, help='Page size for listing runs (0 for all, default: 0)')
    return parser


def handle(args):
    login_to_bioos(access_key=args.ak, secret_key=args.sk, endpoint=args.endpoint)
    workspace_id, _ = resolve_workspace(args.workspace_name)
    run_ids = getattr(args, "run_id", None)
    response = Run.list_runs(
        workspace_id=workspace_id,
        submission_id=args.submission_id,
        page_size=args.page_size,
        page_number=getattr(args, "page_number", None),
        filter_={"IDs": run_ids} if run_ids else None,
    )
    runs = response.get("Items") or []
    if getattr(args, "output", "text") == "text":
        return render_status_table(args.submission_id, runs)
    return {**response, "Items": [normalize_run_outputs(run) for run in runs]}


def normalize_run_outputs(run):
    outputs = run.get("Outputs")
    if isinstance(outputs, str):
        try:
            decoded = json.loads(outputs)
        except json.JSONDecodeError:
            return run
        if isinstance(decoded, dict):
            return {**run, "Outputs": decoded}
    return run


def render_status_table(submission_id, runs):
    message_width = 60
    separator = "-" * 180
    lines = [
        f"Submission ID: {submission_id}",
        "Runs Status:",
        separator,
        f"{'Run ID':<40} {'Status':<12} {'Message':<{message_width}} Outputs",
        separator,
    ]

    for run in runs:
        run_id = run.get("ID", "N/A")
        status = run.get("Status", "Unknown")
        message = run.get("Message", "") or ""
        outputs = format_text_outputs(run) if status == "Succeeded" else ""
        if outputs and not message:
            message = "Succeeded"
        lines.append(f"{run_id:<40} {status:<12} {message:<{message_width}} {outputs}")

    if not runs:
        lines.append(f"No runs found for submission {submission_id}")
    lines.append(separator)
    return "\n".join(lines)


def format_text_outputs(run):
    raw_outputs = run.get("Outputs") or ""
    outputs = normalize_run_outputs(run).get("Outputs")
    if not isinstance(outputs, dict):
        return str(raw_outputs)
    files = []
    for value in outputs.values():
        if isinstance(value, str):
            files.append(value)
        elif isinstance(value, list):
            files.extend(str(path) for path in value)
    return ", ".join(files) if files else str(raw_outputs)


def bioos_workflow_status_check():
    """Command line entry point for checking workflow run status"""
    parser = build_parser()
    args = parser.parse_args()
    logger = get_logger()
    try:
        print(handle(args))
        sys.exit(0)
    except Exception as exc:
        logger.error(f"Error: {exc}")
        sys.exit(1)


if __name__ == '__main__':
    bioos_workflow_status_check()
