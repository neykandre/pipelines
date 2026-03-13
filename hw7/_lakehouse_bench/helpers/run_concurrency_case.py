from __future__ import annotations

import argparse
import json
import subprocess
import sys
import time
from pathlib import Path

from _common import load_source_meta, results_root, save_json


def parse_args() -> argparse.Namespace:
    parser = argparse.ArgumentParser()
    parser.add_argument("--format", required=True, choices=["delta", "iceberg", "hudi"])
    parser.add_argument("--fraction", type=float, required=True)
    parser.add_argument("--start-delay-sec", type=int, required=True)
    return parser.parse_args()


def run_subprocess(cmd: list[str]) -> tuple[int, str, str]:
    proc = subprocess.Popen(
        cmd,
        stdout=subprocess.PIPE,
        stderr=subprocess.PIPE,
        text=True,
    )
    stdout, stderr = proc.communicate()
    return proc.returncode, stdout, stderr


def main() -> int:
    args = parse_args()
    _ = load_source_meta()
    case_name = f"concurrency_{args.format}"

    result_dir = results_root() / "concurrency_raw"
    result_dir.mkdir(parents=True, exist_ok=True)

    writer_a_path = result_dir / f"{args.format}_writer_A.json"
    writer_b_path = result_dir / f"{args.format}_writer_B.json"
    validate_path = result_dir / f"{args.format}_validate.json"

    # 1) prepare base in separate process
    prep_cmd = [
        sys.executable,
        str(Path(__file__).with_name("prepare_concurrency_base.py")),
        "--format", args.format,
        "--case-name", case_name,
    ]
    prep_code, prep_stdout, prep_stderr = run_subprocess(prep_cmd)
    if prep_code != 0:
        payload = {
            "format": args.format,
            "fraction": args.fraction,
            "status": "failed_on_prepare",
            "prep_stdout": prep_stdout,
            "prep_stderr": prep_stderr,
        }
        out_path = results_root() / f"concurrency_{args.format}.json"
        save_json(out_path, payload)
        print(json.dumps(payload, ensure_ascii=False))
        return 1

    # 2) concurrent writers
    start_ts = time.time() + args.start_delay_sec
    common = [
        sys.executable,
        str(Path(__file__).with_name("concurrent_writer.py")),
        "--format", args.format,
        "--case-name", case_name,
        "--fraction", str(args.fraction),
        "--start-ts", str(start_ts),
    ]

    proc_a = subprocess.Popen(
        common + [
            "--writer-tag", "writer_A",
            "--ts-bump-days", "1",
            "--result-path", str(writer_a_path),
        ],
        stdout=subprocess.PIPE,
        stderr=subprocess.PIPE,
        text=True,
    )

    proc_b = subprocess.Popen(
        common + [
            "--writer-tag", "writer_B",
            "--ts-bump-days", "2",
            "--result-path", str(writer_b_path),
        ],
        stdout=subprocess.PIPE,
        stderr=subprocess.PIPE,
        text=True,
    )

    stdout_a, stderr_a = proc_a.communicate()
    stdout_b, stderr_b = proc_b.communicate()

    writer_a = json.loads(writer_a_path.read_text(encoding="utf-8"))
    writer_b = json.loads(writer_b_path.read_text(encoding="utf-8"))

    # 3) validation in separate process
    validate_cmd = [
        sys.executable,
        str(Path(__file__).with_name("validate_concurrency_case.py")),
        "--format", args.format,
        "--case-name", case_name,
        "--fraction", str(args.fraction),
        "--result-path", str(validate_path),
    ]
    val_code, val_stdout, val_stderr = run_subprocess(validate_cmd)

    validate_payload = None
    if validate_path.exists():
        validate_payload = json.loads(validate_path.read_text(encoding="utf-8"))

    payload = {
        "format": args.format,
        "fraction": args.fraction,
        "writer_results": [writer_a, writer_b],
        "successful_writers": sum(1 for x in [writer_a, writer_b] if x["status"] == "success"),
        "failed_writers": sum(1 for x in [writer_a, writer_b] if x["status"] == "failed"),
        "validation_status": val_code,
        "validation_payload": validate_payload,
        "stdout": {
            "prepare": prep_stdout,
            "writer_A": stdout_a,
            "writer_B": stdout_b,
            "validate": val_stdout,
        },
        "stderr": {
            "prepare": prep_stderr,
            "writer_A": stderr_a,
            "writer_B": stderr_b,
            "validate": val_stderr,
        },
    }

    out_path = results_root() / f"concurrency_{args.format}.json"
    save_json(out_path, payload)
    print(json.dumps(payload, ensure_ascii=False))
    return 0


if __name__ == "__main__":
    raise SystemExit(main())