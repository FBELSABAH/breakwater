"""Render a self-contained replay from a verified demo directory."""

import json
from html import escape
import sys
from pathlib import Path


def read_events(path):
    return [json.loads(line) for line in path.read_bytes().splitlines()]


def render(directory):
    summary = json.loads((directory / "summary.json").read_bytes())
    report = json.loads((directory / "trial-1-recovered.json").read_bytes())
    reference = json.loads((directory / "trial-1-duckdb.json").read_bytes())
    events = read_events(directory / "trial-1-recovered.jsonl")
    if not summary["correctness"]["all_groups_equal_to_duckdb"] or reference["groups"] != report["groups"]:
        raise ValueError("the recovered result must match the DuckDB reference")
    committed = {e["partition"] for e in events if e["event"] == "committed"}
    if events[-1]["event"] != "query_finished" or len(committed) != report["stats"]["partitions"]:
        raise ValueError("the replay requires the complete execution trace")
    if summary["fault_plan"] is not None:
        summary["fault_plan"]["seed"] = str(summary["fault_plan"]["seed"])
    # Keep exact 128-bit sums in browsers, including values above Number.MAX_SAFE_INTEGER.
    groups = [
        {k: str(v) if isinstance(v, int) else v for k, v in row.items()}
        for row in report["groups"]
    ]
    data = {"summary": summary, "groups": groups, "events": events}
    payload = json.dumps(data, ensure_ascii=True, separators=(",", ":")).replace("<", "\\u003c")
    template = Path(__file__).with_name("replay.html").read_text()
    output = directory / "replay.html"
    title = f"Breakwater | Replay a {summary['input']['rows']:,}-row Parquet query"
    output.write_text(template.replace("__BREAKWATER_TITLE__", escape(title)).replace("__BREAKWATER_RUN__", payload))
    return output


if __name__ == "__main__":
    print(render(Path(sys.argv[1])))
