#!/usr/bin/env python3
"""Summarize and plot loading-cache HIL reports and Node traces."""

from __future__ import annotations

import argparse
import json
import statistics
from pathlib import Path


def load_json(path: Path) -> dict:
    return json.loads(path.read_text(encoding="utf-8"))


def cached_trace_pairs(path: Path, input_bytes: int) -> list[dict[str, float]]:
    pairs = []
    last_dma = None
    for line in path.read_text(encoding="utf-8").splitlines():
        event = json.loads(line)
        if (
            event.get("component") == "node"
            and event.get("stage") == "dma_round"
            and event.get("dma_phase") == "Deploy"
        ):
            last_dma = event
            continue
        if not (
            event.get("stage") == "cached_deploy"
            and event.get("outcome") == "ok"
            and event.get("input_bytes") == input_bytes
        ):
            continue
        assert last_dma is not None, event
        total_ms = event["duration_us"] / 1000
        dma_ms = last_dma["duration_us"] / 1000
        pairs.append(
            {
                "total_ms": total_ms,
                "dma_ms": dma_ms,
                "pre_dma_cpu_ms": total_ms - dma_ms,
                "dma_bytes": last_dma["input_flits"] * 4,
            }
        )
        last_dma = None
    assert pairs and len(pairs) % 2 == 0, (path, len(pairs))
    return pairs


def mean(values: list[float]) -> float:
    return statistics.fmean(values)


def summarize_trace(path: Path, input_bytes: int) -> dict:
    pairs = cached_trace_pairs(path, input_bytes)
    waves = []
    for index in range(2):
        samples = pairs[index::2]
        waves.append(
            {
                "wave": index + 1,
                "samples": len(samples),
                "total_mean_ms": mean([sample["total_ms"] for sample in samples]),
                "dma_mean_ms": mean([sample["dma_ms"] for sample in samples]),
                "pre_dma_cpu_mean_ms": mean(
                    [sample["pre_dma_cpu_ms"] for sample in samples]
                ),
                "dma_bytes_per_wave": samples[0]["dma_bytes"],
            }
        )
    deployment_dma_bytes = sum(wave["dma_bytes_per_wave"] for wave in waves)
    deployment_dma_ms = sum(wave["dma_mean_ms"] for wave in waves)
    return {
        "cached_deployments": len(pairs) // 2,
        "waves": waves,
        "deployment_dma_bytes": deployment_dma_bytes,
        "deployment_dma_mean_ms": deployment_dma_ms,
        "aggregate_dma_mib_s": deployment_dma_bytes
        / (1024 * 1024)
        / (deployment_dma_ms / 1000),
    }


def plot(summary: dict, output: Path) -> None:
    import matplotlib.pyplot as plt

    reports = summary["end_to_end"]
    labels = ["Explicit", "Streamed", "v2 before", "v1 control", "v2 fixed"]
    values = [
        reports["fixed"]["explicit_mean_ms"],
        reports["fixed"]["streamed_mean_ms"],
        reports["v2_before"]["cached_mean_ms"],
        reports["v1_control"]["cached_mean_ms"],
        reports["fixed"]["cached_mean_ms"],
    ]
    colors = ["#4C78A8", "#F58518", "#E45756", "#72B7B2", "#54A24B"]

    fig, axes = plt.subplots(1, 2, figsize=(13, 5.2))
    bars = axes[0].bar(labels, values, color=colors, width=0.68)
    axes[0].set_title("Two-task deployment latency")
    axes[0].set_ylabel("Host end-to-end latency (ms)")
    axes[0].grid(axis="y", alpha=0.22)
    axes[0].bar_label(bars, labels=[f"{value:.0f}" for value in values], padding=4)
    axes[0].tick_params(axis="x", rotation=20)
    axes[0].set_ylim(0, max(values) * 1.14)

    trace_labels = ["Before W1", "Before W2", "Fixed W1", "Fixed W2"]
    before = summary["trace"]["v2_before"]["waves"]
    fixed = summary["trace"]["fixed"]["waves"]
    dma = [wave["dma_mean_ms"] for wave in before + fixed]
    cpu = [wave["pre_dma_cpu_mean_ms"] for wave in before + fixed]
    x = list(range(len(trace_labels)))
    axes[1].bar(x, dma, color="#4C78A8", label="Node->Darwin DMA")
    axes[1].bar(x, cpu, bottom=dma, color="#E45756", label="Pre-DMA CPU")
    totals = [dma_ms + cpu_ms for dma_ms, cpu_ms in zip(dma, cpu)]
    for index, total in enumerate(totals):
        axes[1].text(index, total + 12, f"{total:.0f}", ha="center", va="bottom")
    axes[1].set_xticks(x, trace_labels)
    axes[1].set_title("RustCachedDeploy v2 Node breakdown")
    axes[1].set_ylabel("Node duration per wave (ms)")
    axes[1].grid(axis="y", alpha=0.22)
    axes[1].legend(frameon=False)
    axes[1].set_ylim(0, max(totals) * 1.14)

    fig.suptitle("Darwin3 loading cache HIL, 2 x 97-core tasks, DMA2 + DMA3")
    fig.tight_layout()
    output.parent.mkdir(parents=True, exist_ok=True)
    fig.savefig(output, dpi=180, bbox_inches="tight")
    plt.close(fig)


def report_metrics(report: dict) -> dict:
    return {
        "explicit_mean_ms": report["explicit"]["mean_ms"],
        "streamed_mean_ms": report["streamed"]["mean_ms"],
        "cached_mean_ms": report["cached"]["mean_ms"],
        "cached_min_ms": report["cached"]["min_ms"],
        "cached_max_ms": report["cached"]["max_ms"],
        "cached_speedup_over_explicit": report["cached_speedup_over_explicit_mean"],
        "cached_host_bytes": report["wire_stats_per_deployment"]["cached"]["bytes"],
    }


def main() -> int:
    parser = argparse.ArgumentParser()
    parser.add_argument("--v2-before", type=Path, required=True)
    parser.add_argument("--v1-control", type=Path, required=True)
    parser.add_argument("--fixed", type=Path, required=True)
    parser.add_argument("--v2-before-trace", type=Path, required=True)
    parser.add_argument("--v1-control-trace", type=Path, required=True)
    parser.add_argument("--fixed-trace", type=Path, required=True)
    parser.add_argument("--historical-v1", type=Path)
    parser.add_argument("--summary", type=Path, required=True)
    parser.add_argument("--figure", type=Path, required=True)
    args = parser.parse_args()

    before_report = load_json(args.v2_before)
    control_report = load_json(args.v1_control)
    fixed_report = load_json(args.fixed)
    before_trace = summarize_trace(args.v2_before_trace, input_bytes=232)
    control_trace = summarize_trace(args.v1_control_trace, input_bytes=136)
    fixed_trace = summarize_trace(args.fixed_trace, input_bytes=232)

    before_cached = before_report["cached"]["mean_ms"]
    fixed_cached = fixed_report["cached"]["mean_ms"]
    control_cached = control_report["cached"]["mean_ms"]
    summary = {
        "schema": "darwin.loading-cache-hil-analysis.v1",
        "date": fixed_report["date"],
        "scope": fixed_report["scope"],
        "workload": {
            "tasks": fixed_report["tasks"],
            "deploy_parts_per_task": fixed_report["deploy_parts_per_task"],
            "source_wire_bytes_total": sum(fixed_report["deploy_bytes_per_task"]),
            "dma_ports": [2, 3],
        },
        "end_to_end": {
            "v2_before": report_metrics(before_report),
            "v1_control": report_metrics(control_report),
            "fixed": report_metrics(fixed_report),
        },
        "trace": {
            "v2_before": before_trace,
            "v1_control": control_trace,
            "fixed": fixed_trace,
        },
        "comparisons": {
            "binding_transition_memoization_speedup": before_cached / fixed_cached,
            "fixed_vs_v1_control_ratio": fixed_cached / control_cached,
            "fixed_cached_host_byte_reduction": fixed_report[
                "cached_host_bytes_reduction"
            ],
            "fixed_cached_aggregate_dma_mib_s": fixed_trace["aggregate_dma_mib_s"],
        },
        "conclusion": {
            "root_cause": "v2 recomputed the exact Type 3 SHA-256 transition over cached flits on every replay",
            "fix": "bounded exact TaskBinding transition memoization, prefilled during cold admission",
            "remaining": "cold template admission still computes deploy_template_key on the ARM Node",
        },
    }
    if args.historical_v1:
        historical = load_json(args.historical_v1)
        summary["historical_v1"] = report_metrics(historical)
        summary["comparisons"].update(
            {
                "current_explicit_minus_historical_ms": fixed_report["explicit"]["mean_ms"]
                - historical["explicit"]["mean_ms"],
                "current_streamed_minus_historical_ms": fixed_report["streamed"]["mean_ms"]
                - historical["streamed"]["mean_ms"],
            }
        )

    args.summary.parent.mkdir(parents=True, exist_ok=True)
    args.summary.write_text(
        json.dumps(summary, indent=2, sort_keys=True) + "\n", encoding="utf-8"
    )
    plot(summary, args.figure)
    print(json.dumps(summary, indent=2, sort_keys=True))
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
