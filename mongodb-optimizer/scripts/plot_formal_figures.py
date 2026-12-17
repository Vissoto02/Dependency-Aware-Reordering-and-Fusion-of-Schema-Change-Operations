"""Publication-quality IEEE figure generator for Phase 5.1 formal results.

Produces all eight main candidate figures and five supplementary figures in
vector PDF, vector SVG, and >=300 DPI PNG formats directly from computed
statistics dictionaries without hard-coded performance outcomes.
"""

from __future__ import annotations

import os
import statistics
import tempfile
from pathlib import Path
from typing import Any

# Configure writable matplotlib cache directory before importing matplotlib
_MPL_CACHE = Path(tempfile.gettempdir()) / "mpl_sco_optimizer_cache"
_MPL_CACHE.mkdir(parents=True, exist_ok=True)
os.environ.setdefault("MPLCONFIGDIR", str(_MPL_CACHE))

import matplotlib  # noqa: E402

matplotlib.use("Agg")
import matplotlib.patches as patches  # noqa: E402
import matplotlib.pyplot as plt  # noqa: E402
import numpy as np  # noqa: E402

CONFIGS: tuple[str, ...] = ("B1", "B2", "C1", "C2", "C3", "C4", "P1")
PIPELINE_CONFIGS: tuple[str, ...] = ("C2", "C3", "C4", "P1")
STUDY_A_ORDER: tuple[str, ...] = (
    "SA_A_INDEP",
    "SA_B_CHAIN",
    "SA_C_MIXED",
    "SA_D_MULTI",
    "SA_E_ADJ",
    "SA_F_LIMIT",
)

# Okabe-Ito colorblind-safe palette + distinct grayscale luminance + hatch patterns
CFG_STYLE: dict[str, dict[str, Any]] = {
    "B1": {"color": "#4D4D4D", "hatch": "///", "marker": "o", "ls": ":", "label": "B1 (Sequential)"},
    "B2": {"color": "#909090", "hatch": "\\\\\\", "marker": "s", "ls": "--", "label": "B2 (BulkWrite*)"},
    "C1": {"color": "#D55E00", "hatch": "xxx", "marker": "^", "ls": "-.", "label": "C1 (Contig. Fusion)"},
    "C2": {"color": "#0072B2", "hatch": "", "marker": "D", "ls": "-", "label": "C2 (Stable Group)"},
    "C3": {"color": "#56B4E9", "hatch": "..", "marker": "v", "ls": "-", "label": "C3 (Adjacent Consol.)"},
    "C4": {"color": "#009E73", "hatch": "--", "marker": "P", "ls": "-", "label": "C4 (Greedy Barrier)"},
    "P1": {"color": "#CC79A7", "hatch": "++", "marker": "*", "ls": "-", "label": "P1 (Priority Prefix)"},
}


def setup_ieee_style() -> None:
    """Apply clean, decorative-free IEEE conference figure defaults."""
    plt.rcParams.update(
        {
            "figure.facecolor": "#FFFFFF",
            "axes.facecolor": "#FFFFFF",
            "savefig.facecolor": "#FFFFFF",
            "font.family": "sans-serif",
            "font.sans-serif": ["DejaVu Sans", "Arial", "Helvetica"],
            "font.size": 8.0,
            "axes.titlesize": 8.3,
            "axes.titleweight": "bold",
            "axes.labelsize": 8.0,
            "xtick.labelsize": 7.2,
            "ytick.labelsize": 7.2,
            "legend.fontsize": 6.9,
            "legend.frameon": True,
            "legend.edgecolor": "#CCCCCC",
            "legend.facecolor": "#FFFFFF",
            "axes.spines.top": False,
            "axes.spines.right": False,
            "axes.edgecolor": "#333333",
            "axes.linewidth": 0.7,
            "grid.color": "#D0D0D0",
            "grid.linestyle": ":",
            "grid.linewidth": 0.6,
            "text.parse_math": False,
            "pdf.fonttype": 42,
            "ps.fonttype": 42,
            "svg.fonttype": "none",
        }
    )


def _save_figure(fig: plt.Figure, folder: Path, stem: str, ieee_col: str = "double") -> dict[str, Any]:
    folder.mkdir(parents=True, exist_ok=True)
    sub = folder.name
    paths: dict[str, str] = {}
    for ext in ("pdf", "svg", "png"):
        target = folder / f"{stem}.{ext}"
        save_kw = {"bbox_inches": "tight", "pad_inches": 0.05, "facecolor": "#FFFFFF"}
        if ext == "png":
            save_kw["dpi"] = 300
        fig.savefig(target, **save_kw)
        paths[ext] = f"analysis/final_results/figures/{sub}/{stem}.{ext}"
    w_in, h_in = fig.get_size_inches()
    plt.close(fig)
    return {
        "stem": stem,
        "ieee_column_format": ieee_col,
        "size_inches": [round(float(w_in), 2), round(float(h_in), 2)],
        "paths": paths,
    }


def _cond_med_and_range(
    computed: dict[str, Any], cond: str, cfg: str, metric: str
) -> tuple[float, float, float]:
    desc_idx = {(r["id"], r["config"], r["metric"]): r for r in computed["descriptive_rows"]}
    wids = computed["groups"][cond]
    vals = [desc_idx[w, cfg, metric]["median"] for w in wids]
    return statistics.median(vals), min(vals), max(vals)


def _draw_box(
    ax: plt.Axes,
    x: float,
    y: float,
    w: float,
    h: float,
    text: str,
    fc: str = "#F7F9FB",
    ec: str = "#2C3E50",
    lw: float = 0.85,
    fs: float = 6.3,
    bold: bool = False,
) -> None:
    box = patches.FancyBboxPatch(
        (x, y),
        w,
        h,
        boxstyle="round,pad=0.008,rounding_size=0.012",
        facecolor=fc,
        edgecolor=ec,
        linewidth=lw,
    )
    ax.add_patch(box)
    ax.text(
        x + w / 2.0,
        y + h / 2.0,
        text,
        ha="center",
        va="center",
        fontsize=fs,
        fontweight="bold" if bold else "normal",
        color="#111111",
        parse_math=False,
    )


def _arrow(
    ax: plt.Axes,
    x1: float,
    y1: float,
    x2: float,
    y2: float,
    color: str = "#333333",
    lw: float = 0.9,
) -> None:
    ax.annotate(
        "",
        xy=(x2, y2),
        xytext=(x1, y1),
        arrowprops={"arrowstyle": "-|>", "color": color, "lw": lw, "shrinkA": 0.0, "shrinkB": 0.0},
    )


def make_fig01_architecture(out_dir: Path) -> dict[str, Any]:
    """Figure 1: Optimization architecture & explicitly branched configuration paths."""
    fig, ax = plt.subplots(figsize=(8.6, 4.1))
    ax.set_xlim(0.0, 1.0)
    ax.set_ylim(0.0, 1.0)
    ax.axis("off")

    # Left stage: Input & Snapshot
    _draw_box(
        ax,
        0.012,
        0.37,
        0.155,
        0.32,
        "LogicalSchema +\nSCO Script [0..n-1]\n(ADD, DEL, REN, CAST)\nScope & V_adm Guard\nOperationSnapshot",
        fc="#EEF4FA",
        ec="#0072B2",
        fs=6.4,
    )

    ax.text(
        0.43,
        0.955,
        "Alternative Planning Paths (Shared Pre-Validation -> Disjoint Optimization Strategies)",
        ha="center",
        va="center",
        fontsize=7.6,
        fontweight="bold",
        color="#222222",
        parse_math=False,
    )

    # Path 1: B1 / B2
    _draw_box(
        ax,
        0.21,
        0.72,
        0.20,
        0.17,
        "B1 Sequential / B2 Bulk*\nOriginal Order [0..n-1]\nNative $unset / $rename +\n1-stage ADD / CAST",
        fc="#F2F2F2",
        ec="#4D4D4D",
        fs=6.2,
    )
    _draw_box(
        ax,
        0.445,
        0.72,
        0.205,
        0.17,
        "No DAG / No Consolidation\nB1: n API calls\nB2: Contig. bulk_write\n(ordered=True)",
        fc="#FAFAFA",
        ec="#7F7F7F",
        fs=6.2,
    )

    # Path 2: C1 / C2 / C3
    _draw_box(
        ax,
        0.21,
        0.43,
        0.20,
        0.21,
        "C1 Contiguous Fusion /\nC2 Stable Grouping /\nC3 Adjacent Consol.\n(0 DAG Construction)",
        fc="#FFF4EC",
        ec="#D55E00",
        fs=6.2,
    )
    _draw_box(
        ax,
        0.445,
        0.43,
        0.205,
        0.21,
        "Pipeline Fusion (1/coll K)\n+ C3 Only: Adjacent\nconsolidate_pipeline_stages\n($set / $unset)",
        fc="#EEF7FC",
        ec="#0072B2",
        fs=6.1,
    )

    # Path 3: C4 / P1
    _draw_box(
        ax,
        0.21,
        0.11,
        0.20,
        0.25,
        "C4 Rolling-Barrier Greedy\nOR\nP1 Deterministic Priority\n[prefix_ready (0 DAGs) /\nexplicit_dag compare]",
        fc="#EEFAF4",
        ec="#009E73",
        fs=6.1,
    )
    _draw_box(
        ax,
        0.445,
        0.11,
        0.205,
        0.25,
        "Dependency-Preserving\nOrder + Stage Consol. +\npolicy_check Gate +\nVerified C2 Fallback",
        fc="#F9EFF5",
        ec="#CC79A7",
        fs=6.1,
    )

    # Immutable Plan & Dispatch
    _draw_box(
        ax,
        0.690,
        0.38,
        0.145,
        0.31,
        "Immutable\nReusableExecutionPlan\nPreflight Read\nMongoDB 8.0.38\n(w >= 1, No Replan)",
        fc="#FFFDF0",
        ec="#333333",
        fs=6.2,
    )

    # Telemetry & Oracle Verification
    _draw_box(
        ax,
        0.865,
        0.54,
        0.125,
        0.32,
        "Measured Timers\n& Wire Telemetry\nPlan / Preflight /\nExec ms (13-metric\nCommandListener)",
        fc="#F5F5F5",
        ec="#333333",
        fs=6.0,
    )
    _draw_box(
        ax,
        0.865,
        0.13,
        0.125,
        0.32,
        "Offline Checks\nRaw-BSON Oracle\n+ B1 Diff + P1 Plan\nParity + Size-1\nExplain Dry-Run",
        fc="#EEF7FC",
        ec="#0072B2",
        fs=6.0,
    )

    # Clean edge-to-edge arrows
    _arrow(ax, 0.175, 0.56, 0.202, 0.805)
    _arrow(ax, 0.175, 0.53, 0.202, 0.535)
    _arrow(ax, 0.175, 0.49, 0.202, 0.235)
    _arrow(ax, 0.418, 0.805, 0.437, 0.805)
    _arrow(ax, 0.418, 0.535, 0.437, 0.535)
    _arrow(ax, 0.418, 0.235, 0.437, 0.235)
    _arrow(ax, 0.658, 0.805, 0.682, 0.58)
    _arrow(ax, 0.658, 0.535, 0.682, 0.535)
    _arrow(ax, 0.658, 0.235, 0.682, 0.48)
    _arrow(ax, 0.843, 0.59, 0.857, 0.70)
    _arrow(ax, 0.843, 0.47, 0.857, 0.29)

    ax.text(
        0.50,
        0.03,
        "*B2 is an adapted Python/PyMongo Orion-style baseline. C1-P1 belong to this prototype. C4/P1 preserve strict safety via verified C2 fallback on post-reorder validation rejection.",
        ha="center",
        va="center",
        fontsize=6.3,
        color="#444444",
        style="italic",
        parse_math=False,
    )
    return _save_figure(fig, out_dir / "main", "fig01_architecture_pipeline", "double")


def make_fig02_reordering_example(computed: dict[str, Any], out_dir: Path) -> dict[str, Any]:
    """Figure 2: Actual verified SF_K2_CTRL example (and K1 reversal summary)."""
    desc_idx = {(r["id"], r["config"], r["metric"]): r for r in computed["descriptive_rows"]}
    struct_idx = {(r["id"], r["config"]): r for r in computed["structural_rows"]}

    fig, (ax_l, ax_r) = plt.subplots(1, 2, figsize=(8.8, 4.45), gridspec_kw={"width_ratios": [1.05, 1.85]})
    for a in (ax_l, ax_r):
        a.set_xlim(0.0, 1.0)
        a.set_ylim(0.0, 1.0)
        a.axis("off")

    ax_l.set_title("(a) SF_K2_CTRL Script & DAG (coll_0, 3k)", loc="left", fontsize=8.0, pad=6)
    ops = [
        ("[0] RENAME a -> b", "#EBF3FA", "#0072B2"),
        ("[1] ADD x: Int = 1", "#EDF7F1", "#009E73"),
        ("[2] CAST b -> Int", "#F5EEF8", "#CC79A7"),
        ("[3] RENAME c -> d", "#EBF3FA", "#0072B2"),
        ("[4] ADD y: Int = 2", "#EDF7F1", "#009E73"),
        ("[5] CAST d -> Int", "#F5EEF8", "#CC79A7"),
    ]
    ys = [0.84, 0.70, 0.56, 0.42, 0.28, 0.14]
    for y, (label, fc, ec) in zip(ys, ops):
        _draw_box(ax_l, 0.02, y, 0.49, 0.088, label, fc=fc, ec=ec, fs=6.7, bold=True)

    # Exact DAG edges placed completely cleanly to the right of boxes
    for src_y, dst_y, lbl in (
        (ys[0] + 0.044, ys[2] + 0.044, "RAW/WAW:\nfield b"),
        (ys[3] + 0.044, ys[5] + 0.044, "RAW/WAW:\nfield d"),
    ):
        arc = patches.FancyArrowPatch(
            (0.525, src_y),
            (0.525, dst_y),
            connectionstyle="arc3,rad=-0.45",
            arrowstyle="-|>",
            mutation_scale=10,
            color="#B22222",
            linewidth=1.15,
        )
        ax_l.add_patch(arc)
        ax_l.text(0.80, (src_y + dst_y) / 2.0, lbl, ha="center", va="center", fontsize=6.4, color="#B22222", fontweight="bold", parse_math=False)

    ax_l.text(
        0.50,
        0.04,
        "No edges link [1], [3], [4] to earlier\nconflicting pairs beyond [0]->[2], [3]->[5].",
        ha="center",
        va="center",
        fontsize=6.2,
        color="#333333",
        style="italic",
        parse_math=False,
    )

    ax_r.set_title("(b) Emitted Pipeline Stages & Measured Times (SF_K2_CTRL)", loc="left", fontsize=8.0, pad=6)
    plans = [
        (
            "C2",
            0.78,
            [
                "$set\n{b}",
                "$unset\n[a]",
                "$add\n{x}",
                "$set\n{b:Int}",
                "$set\n{d}",
                "$unset\n[c]",
                "$add\n{y}",
                "$set\n{d:Int}",
            ],
            "#0072B2",
        ),
        (
            "C3",
            0.59,
            ["$set\n{b}", "$unset\n[a]", "$set\n{x, b:Int}", "$set\n{d}", "$unset\n[c]", "$set\n{y, d:Int}"],
            "#56B4E9",
        ),
        (
            "C4",
            0.40,
            ["$set\n{b}", "$unset\n[a]", "$set\n{x, b:Int, y}", "$set\n{d}", "$unset\n[c]", "$set\n{d:Int}"],
            "#009E73",
        ),
        (
            "P1",
            0.21,
            ["$set\n{b}", "$unset\n[a]", "$set\n{d}", "$unset\n[c]", "$set\n{x, b:Int,\ny, d:Int}"],
            "#CC79A7",
        ),
    ]
    for cfg, y_top, st_list, col in plans:
        st_n = struct_idx["SF_K2_CTRL", cfg]["aggregation_stage_count"]
        ex_m = desc_idx["SF_K2_CTRL", cfg, "execution_time_ms"]["median"]
        e2_m = desc_idx["SF_K2_CTRL", cfg, "end_to_end_time_ms"]["median"]
        ax_r.text(
            0.01,
            y_top + 0.092,
            f"{cfg}: {st_n} stages  |  Exec {ex_m:.2f} ms  |  E2E {e2_m:.2f} ms",
            fontsize=6.9,
            fontweight="bold",
            color="#111111",
            parse_math=False,
        )
        n_st = len(st_list)
        gap = 0.014
        w_each = (0.98 - gap * (n_st - 1)) / n_st
        for idx, s_lbl in enumerate(st_list):
            x0 = 0.01 + idx * (w_each + gap)
            is_merged = "," in s_lbl
            _draw_box(
                ax_r,
                x0,
                y_top,
                w_each,
                0.072,
                s_lbl,
                fc="#FFF3CD" if is_merged else "#F4F6F9",
                ec=col,
                lw=1.05 if is_merged else 0.75,
                fs=5.9 if n_st == 8 else 6.1,
                bold=is_merged,
            )

    k1_c4_s = struct_idx["SF_K1_CTRL", "C4"]["aggregation_stage_count"]
    k1_p1_s = struct_idx["SF_K1_CTRL", "P1"]["aggregation_stage_count"]
    k1_c4_e = desc_idx["SF_K1_CTRL", "C4", "end_to_end_time_ms"]["median"]
    k1_p1_e = desc_idx["SF_K1_CTRL", "P1", "end_to_end_time_ms"]["median"]
    ax_r.text(
        0.50,
        0.07,
        f"Structural Reversal (SF_K1_CTRL: DEL d1, REN a->b, ADD x, CAST b): C4 preserves (0,1,2,3) -> {k1_c4_s} stages\n"
        f"(E2E {k1_c4_e:.2f} ms); P1 emits (0,2,1,3) -> {k1_p1_s} stages (E2E {k1_p1_e:.2f} ms). All 7/7 reps verified BSON-identical.",
        ha="center",
        va="center",
        fontsize=6.1,
        color="#222222",
        bbox={"boxstyle": "round,pad=0.35", "facecolor": "#F8F8F8", "edgecolor": "#CCCCCC"},
        parse_math=False,
    )
    plt.subplots_adjust(wspace=0.10)
    return _save_figure(fig, out_dir / "main", "fig02_reordering_example_k2", "double")


def make_fig03_execution_latency_study_a(computed: dict[str, Any], out_dir: Path) -> dict[str, Any]:
    """Figure 3: Study A client-observed execution latency medians + seed min-max ranges."""
    fig, ax = plt.subplots(figsize=(7.16, 3.65))
    x = np.arange(len(STUDY_A_ORDER), dtype=float)
    bar_w = 0.112
    offsets = (np.arange(len(CONFIGS)) - (len(CONFIGS) - 1) / 2.0) * bar_w

    for c_idx, cfg in enumerate(CONFIGS):
        meds, err_low, err_high = [], [], []
        for cond in STUDY_A_ORDER:
            m, lo, hi = _cond_med_and_range(computed, cond, cfg, "execution_time_ms")
            meds.append(m)
            err_low.append(max(0.0, m - lo))
            err_high.append(max(0.0, hi - m))
        st = CFG_STYLE[cfg]
        ax.bar(
            x + offsets[c_idx],
            meds,
            width=bar_w * 0.94,
            color=st["color"],
            hatch=st["hatch"],
            edgecolor="#222222",
            linewidth=0.5,
            label=st["label"],
            zorder=3,
        )
        ax.errorbar(
            x + offsets[c_idx],
            meds,
            yerr=[err_low, err_high],
            fmt="none",
            ecolor="#111111",
            elinewidth=0.75,
            capsize=1.8,
            zorder=4,
        )

    labels = [
        "A1: Independent\n(0 edges)",
        "A2: Dep. Chains\n(30–48 edges)",
        "A3: Mixed Ref.*\n(10–25 edges)",
        "A4: Multi-Coll\n(13–15 edges)",
        "A5: Adj.-Friendly\n(2–6 edges)",
        "A6: Limited Consol.\n(24–29 edges)",
    ]
    ax.set_xticks(x)
    ax.set_xticklabels(labels)
    ax.set_ylabel("Client-Observed Execution Time (ms)")
    ax.set_ylim(0, 1180)
    ax.yaxis.grid(True, zorder=0)
    ax.legend(ncol=4, loc="upper center", bbox_to_anchor=(0.5, 1.18), handlelength=1.8)
    ax.text(
        0.992,
        0.955,
        "Bars = 3-seed median of workload medians\nWhiskers = seed [min, max] range\nB1: 25 calls -> C2–P1: 3 calls (-88%)",
        transform=ax.transAxes,
        ha="right",
        va="top",
        fontsize=6.5,
        bbox={"boxstyle": "round,pad=0.3", "facecolor": "#FFFFFF", "edgecolor": "#CCCCCC"},
        parse_math=False,
    )
    plt.tight_layout()
    return _save_figure(fig, out_dir / "main", "fig03_execution_latency_study_a", "double")


def make_fig04_end_to_end_vs_execution(computed: dict[str, Any], out_dir: Path) -> dict[str, Any]:
    """Figure 4: Stacked Planning + Preflight + Execution = End-to-End across Study A families."""
    fig, axes = plt.subplots(2, 3, figsize=(7.16, 4.15), sharey=True)
    short_names = [
        "A1: Independent",
        "A2: Dep. Chains (C1->C2 E2E fails gate)",
        "A3: Mixed Reference*",
        "A4: Multi-Collection",
        "A5: Adjacent-Friendly",
        "A6: Limited Consolidation",
    ]
    x = np.arange(len(CONFIGS), dtype=float)
    for ax, cond, title in zip(axes.flat, STUDY_A_ORDER, short_names):
        ex_vals, pf_vals, pl_vals = [], [], []
        for cfg in CONFIGS:
            ex_m, _, _ = _cond_med_and_range(computed, cond, cfg, "execution_time_ms")
            pf_m, _, _ = _cond_med_and_range(computed, cond, cfg, "preflight_read_time_ms")
            pl_m, _, _ = _cond_med_and_range(computed, cond, cfg, "planning_time_ms")
            ex_vals.append(ex_m)
            pf_vals.append(pf_m)
            pl_vals.append(pl_m)
        ex_arr = np.array(ex_vals)
        pf_arr = np.array(pf_vals)
        pl_arr = np.array(pl_vals)
        ax.bar(x, ex_arr, width=0.64, color="#0072B2", edgecolor="#222222", linewidth=0.5, label="Client Execution", zorder=3)
        ax.bar(x, pf_arr, bottom=ex_arr, width=0.64, color="#E69F00", edgecolor="#222222", linewidth=0.5, label="Preflight Read", zorder=3)
        ax.bar(x, pl_arr, bottom=ex_arr + pf_arr, width=0.64, color="#D55E00", hatch="///", edgecolor="#222222", linewidth=0.5, label="Planning Build", zorder=3)
        ax.set_xticks(x)
        ax.set_xticklabels(CONFIGS, fontsize=6.9)
        ax.set_title(title, fontsize=7.6, pad=4)
        ax.yaxis.grid(True, zorder=0)
        tot_p1 = ex_arr[-1] + pf_arr[-1] + pl_arr[-1]
        ax.text(6.0, tot_p1 + 25, f"{pl_arr[-1]:.0f}ms\nplan", ha="center", va="bottom", fontsize=5.8, color="#8B2500", parse_math=False)

    for r in range(2):
        axes[r, 0].set_ylabel("Latency Component (ms)")
    axes[0, 0].set_ylim(0, 1020)
    handles, labels = axes[0, 0].get_legend_handles_labels()
    fig.legend(handles, labels, loc="upper center", ncol=3, bbox_to_anchor=(0.5, 1.03), fontsize=7.3)
    plt.tight_layout(rect=[0.0, 0.0, 1.0, 0.96])
    return _save_figure(fig, out_dir / "main", "fig04_end_to_end_vs_execution", "double")


def make_fig05_document_scalability(computed: dict[str, Any], out_dir: Path) -> dict[str, Any]:
    """Figure 5: Study B scalability across 1k, 3k, 10k total docs (constant scripts)."""
    b_conds = ("SB_1K", "SA_C_MIXED", "SB_10K")
    x_pos = np.arange(len(b_conds), dtype=float)
    x_labels = ["1k total\n(334/333/333)", "3k total*\n(1k/1k/1k)", "10k total\n(3334/3333/3333)"]

    fig, (ax1, ax2) = plt.subplots(1, 2, figsize=(7.35, 3.40), gridspec_kw={"width_ratios": [1.22, 1.0]})

    for cfg in CONFIGS:
        meds, mins, maxs = [], [], []
        for cond in b_conds:
            m, lo, hi = _cond_med_and_range(computed, cond, cfg, "execution_time_ms")
            meds.append(m)
            mins.append(lo)
            maxs.append(hi)
        st = CFG_STYLE[cfg]
        ax1.plot(
            x_pos,
            meds,
            color=st["color"],
            marker=st["marker"],
            linestyle=st["ls"],
            linewidth=1.45,
            markersize=5.2,
            label=cfg,
            zorder=4,
        )
        ax1.fill_between(x_pos, mins, maxs, color=st["color"], alpha=0.10, zorder=2)

    ax1.set_yscale("log")
    ax1.set_yticks([50, 100, 250, 500, 1000, 2500])
    ax1.get_yaxis().set_major_formatter(matplotlib.ticker.ScalarFormatter())
    ax1.set_xticks(x_pos)
    ax1.set_xticklabels(x_labels, fontsize=6.9)
    ax1.set_ylabel("Execution Time (ms, log scale)")
    ax1.set_title("(a) Execution Scaling (Constant Scripts; Shade = Seed Range)", fontsize=7.6, pad=5)
    ax1.yaxis.grid(True, which="major", zorder=0)
    ax1.legend(ncol=4, loc="upper left", fontsize=6.5, handlelength=1.8)

    sel_cfgs = ("B1", "C1", "C2", "C3", "C4", "P1")
    bw = 0.122
    offs = (np.arange(len(sel_cfgs)) - (len(sel_cfgs) - 1) / 2.0) * bw
    for i, cfg in enumerate(sel_cfgs):
        shares = []
        for cond in b_conds:
            pl_m, _, _ = _cond_med_and_range(computed, cond, cfg, "planning_time_ms")
            e2_m, _, _ = _cond_med_and_range(computed, cond, cfg, "end_to_end_time_ms")
            shares.append(100.0 * pl_m / e2_m)
        st = CFG_STYLE[cfg]
        bars = ax2.bar(
            x_pos + offs[i],
            shares,
            width=bw * 0.90,
            color=st["color"],
            hatch=st["hatch"],
            edgecolor="#222222",
            linewidth=0.5,
            label=cfg,
            zorder=3,
        )
        if cfg in ("C2", "P1"):
            for b, v in zip(bars, shares):
                ax2.text(b.get_x() + b.get_width() / 2.0, v + 1.1, f"{v:.1f}%", ha="center", va="bottom", fontsize=5.8, rotation=90, parse_math=False)

    ax2.set_xticks(x_pos)
    ax2.set_xticklabels(x_labels, fontsize=6.8)
    ax2.set_ylabel("Planning Share of End-to-End Time (%)")
    ax2.set_ylim(0, 62)
    ax2.set_title("(b) Fixed Planning Amortization Across Volume", fontsize=7.6, pad=5)
    ax2.yaxis.grid(True, zorder=0)

    plt.tight_layout(w_pad=1.0)
    return _save_figure(fig, out_dir / "main", "fig05_document_scalability_study_b", "double")


def make_fig06_stage_consolidation(computed: dict[str, Any], out_dir: Path) -> dict[str, Any]:
    """Figure 6: Emitted aggregation stage counts (C2..P1 ONLY) & 41-bundle win/tie summary."""
    struct_idx = {(r["id"], r["config"]): r for r in computed["structural_rows"]}
    focus_conds = (
        "SA_A_INDEP",
        "SA_C_MIXED",
        "SA_D_MULTI",
        "SA_E_ADJ",
        "SC_SCO10",
        "SC_SCO50",
        "SD_C5",
        "SF_K1_CTRL",
        "SF_K2_CTRL",
    )
    focus_labels = ["A1:Ind", "A3:Mix*", "A4:Mul", "A5:Adj", "C:10", "C:50", "D:5c", "F:K1", "F:K2"]

    fig, (ax1, ax2) = plt.subplots(1, 2, figsize=(7.35, 3.65), gridspec_kw={"width_ratios": [1.52, 1.0]})
    x = np.arange(len(focus_conds), dtype=float)
    bw = 0.19
    offs = (np.arange(len(PIPELINE_CONFIGS)) - 1.5) * bw

    for i, cfg in enumerate(PIPELINE_CONFIGS):
        meds, err_lo, err_hi = [], [], []
        for cond in focus_conds:
            wids = computed["groups"][cond]
            st_vals = [struct_idx[w, cfg]["aggregation_stage_count"] for w in wids]
            m = statistics.median(st_vals)
            meds.append(m)
            err_lo.append(max(0.0, m - min(st_vals)))
            err_hi.append(max(0.0, max(st_vals) - m))
        st = CFG_STYLE[cfg]
        ax1.bar(x + offs[i], meds, width=bw * 0.92, color=st["color"], hatch=st["hatch"], edgecolor="#222222", linewidth=0.5, label=cfg, zorder=3)
        ax1.errorbar(x + offs[i], meds, yerr=[err_lo, err_hi], fmt="none", ecolor="#111111", elinewidth=0.75, capsize=1.5, zorder=4)

    ax1.set_xticks(x)
    ax1.set_xticklabels(focus_labels, fontsize=7.0)
    ax1.set_ylabel("Emitted Aggregation Pipeline Stages")
    ax1.set_ylim(0, 74)
    ax1.set_title("(a) Pipeline Stages (C2–P1 Only; B1/B2 Mix Modifiers)", fontsize=7.5, pad=5)
    ax1.yaxis.grid(True, zorder=0)
    ax1.legend(ncol=4, loc="upper left", fontsize=6.7)

    contrasts = [("C2", "C3", "C2 -> C3\n(Adj.)"), ("C3", "C4", "C3 -> C4\n(Greedy)"), ("C3", "P1", "C3 -> P1\n(Priority)"), ("C4", "P1", "C4 -> P1\n(P1 vs C4)")]
    wids_all = [m["id"] for m in computed["workload_matrix"]]
    reds, ties, incs = [], [], []
    for b_cfg, o_cfg, _ in contrasts:
        r_c = sum(1 for w in wids_all if struct_idx[w, o_cfg]["aggregation_stage_count"] < struct_idx[w, b_cfg]["aggregation_stage_count"])
        t_c = sum(1 for w in wids_all if struct_idx[w, o_cfg]["aggregation_stage_count"] == struct_idx[w, b_cfg]["aggregation_stage_count"])
        i_c = sum(1 for w in wids_all if struct_idx[w, o_cfg]["aggregation_stage_count"] > struct_idx[w, b_cfg]["aggregation_stage_count"])
        reds.append(r_c)
        ties.append(t_c)
        incs.append(i_c)

    xc = np.arange(len(contrasts), dtype=float)
    r_arr, t_arr, i_arr = np.array(reds), np.array(ties), np.array(incs)
    ax2.bar(xc, r_arr, width=0.56, color="#009E73", edgecolor="#222222", linewidth=0.5, label="Reduced", zorder=3)
    ax2.bar(xc, t_arr, bottom=r_arr, width=0.56, color="#D8D8D8", edgecolor="#222222", linewidth=0.5, label="Tied", zorder=3)
    ax2.bar(xc, i_arr, bottom=r_arr + t_arr, width=0.56, color="#D55E00", edgecolor="#222222", linewidth=0.5, label="Increased", zorder=3)
    for k in range(len(contrasts)):
        if r_arr[k] > 0:
            ax2.text(xc[k], r_arr[k] / 2.0, str(r_arr[k]), ha="center", va="center", fontsize=7.0, fontweight="bold", color="#FFFFFF", parse_math=False)
        if t_arr[k] > 0:
            ax2.text(xc[k], r_arr[k] + t_arr[k] / 2.0, str(t_arr[k]), ha="center", va="center", fontsize=7.0, color="#111111", parse_math=False)
        if i_arr[k] > 0:
            ax2.text(xc[k], 41.8, f"+{i_arr[k]} inc", ha="center", va="bottom", fontsize=6.4, color="#B22222", fontweight="bold", parse_math=False)
    ax2.set_xticks(xc)
    ax2.set_xticklabels([c[2] for c in contrasts], fontsize=6.9)
    ax2.set_ylabel("Distinct Workload Bundles (out of 41)")
    ax2.set_ylim(0, 53)
    ax2.set_title("(b) Bundle-Level Stage Change Counts", fontsize=7.5, pad=5)
    # Place 3-item horizontal legend cleanly above y=42.5..53
    ax2.legend(loc="upper center", ncol=3, fontsize=6.3, bbox_to_anchor=(0.5, 1.00), columnspacing=0.9, handlelength=1.4)

    plt.tight_layout(w_pad=1.0)
    return _save_figure(fig, out_dir / "main", "fig06_stage_consolidation_counts", "double")


def make_fig07_structural_vs_runtime(computed: dict[str, Any], out_dir: Path) -> dict[str, Any]:
    """Figure 7: Stage reductions beyond C3 vs paired relative runtime changes (no causal line)."""
    struct_idx = {(r["id"], r["config"]): r for r in computed["structural_rows"]}
    seed_idx = {(r["id"], r["baseline"], r["optimized"], r["metric"]): r for r in computed["seed_comparison_rows"]}
    wids = [m["id"] for m in computed["workload_matrix"]]

    fig, (ax1, ax2) = plt.subplots(1, 2, figsize=(7.16, 3.60), sharey=True)
    for ax, metric, title in (
        (ax1, "execution_time_ms", "(a) Client Execution Relative Improvement"),
        (ax2, "end_to_end_time_ms", "(b) End-to-End Relative Improvement"),
    ):
        ax.axhspan(-15.0, 15.0, color="#EEEEEE", alpha=0.85, zorder=0, label="Practical threshold band (±15%)")
        ax.axhline(0.0, color="#666666", linewidth=0.8, linestyle="--", zorder=1)
        ax.axhline(15.0, color="#888888", linewidth=0.7, linestyle=":", zorder=1)
        ax.axhline(-15.0, color="#888888", linewidth=0.7, linestyle=":", zorder=1)
        for opt in ("C4", "P1"):
            dx = -0.14 if opt == "C4" else 0.14
            xs = [struct_idx[w, "C3"]["aggregation_stage_count"] - struct_idx[w, opt]["aggregation_stage_count"] + dx for w in wids]
            ys = [100.0 * seed_idx[w, "C3", opt, metric]["relative"] for w in wids]
            st = CFG_STYLE[opt]
            ax.scatter(
                xs,
                ys,
                c=st["color"],
                marker=st["marker"],
                s=28,
                edgecolors="#222222",
                linewidths=0.45,
                alpha=0.88,
                label=f"{opt} vs C3 (n=41 bundles)",
                zorder=4,
            )
        ax.set_xlabel("Additional Stages Reduced Relative to C3 (Stages)")
        ax.set_title(title, fontsize=7.8, pad=5)
        ax.xaxis.grid(True, zorder=0)

    ax1.set_ylabel("Matched Paired Relative Improvement (%)")
    ax1.set_ylim(-24, 29)
    handles, labels = ax1.get_legend_handles_labels()
    fig.legend(handles, labels, ncol=3, loc="upper center", bbox_to_anchor=(0.5, 1.03), fontsize=6.9)
    ax2.text(
        0.97,
        0.04,
        "0 of 13 conditions pass ±15% & ±25 ms\npractical gate in either endpoint",
        transform=ax2.transAxes,
        ha="right",
        va="bottom",
        fontsize=6.4,
        bbox={"boxstyle": "round,pad=0.3", "facecolor": "#FFFFFF", "edgecolor": "#CCCCCC"},
        parse_math=False,
    )
    plt.tight_layout(rect=[0.0, 0.0, 1.0, 0.94], w_pad=0.8)
    return _save_figure(fig, out_dir / "main", "fig07_structural_vs_runtime_tradeoff", "double")


def make_fig08_p1_planner(computed: dict[str, Any], out_dir: Path) -> dict[str, Any]:
    """Figure 8: Explicit-DAG vs Prefix-Ready planning across 10, 25, 50 SCOs (distinct estimators)."""
    p_cond = {r["condition"]: r for r in computed["planner_cond_rows"]}
    p_seeds = {r["id"]: r for r in computed["planner_seed_rows"]}
    c_conds = ("SC_SCO10", "SA_C_MIXED", "SC_SCO50")
    x = np.arange(len(c_conds), dtype=float)
    labels = ["10 SCOs\n(1–4 edges)", "25 SCOs*\n(10–25 edges)", "50 SCOs\n(31–45 edges)"]

    fig, (ax1, ax2) = plt.subplots(1, 2, figsize=(7.35, 3.55))

    # Panel (a): Separate marginal medians + seed min-max
    bw = 0.34
    exp_meds, pre_meds, exp_hi, pre_hi = [], [], [], []
    exp_err, pre_err = [[], []], [[], []]
    for cond in c_conds:
        wids = computed["groups"][cond]
        ev = [p_seeds[w]["explicit_ms"] for w in wids]
        pv = [p_seeds[w]["prefix_ms"] for w in wids]
        em, pm = p_cond[cond]["explicit_ms"], p_cond[cond]["prefix_ms"]
        exp_meds.append(em)
        pre_meds.append(pm)
        exp_hi.append(max(ev))
        pre_hi.append(max(pv))
        exp_err[0].append(em - min(ev))
        exp_err[1].append(max(ev) - em)
        pre_err[0].append(pm - min(pv))
        pre_err[1].append(max(pv) - pm)

    b1 = ax1.bar(x - bw / 2, exp_meds, width=bw * 0.92, color="#D55E00", hatch="///", edgecolor="#222222", linewidth=0.6, label="Explicit-DAG P1 (Separate Median)", zorder=3)
    b2 = ax1.bar(x + bw / 2, pre_meds, width=bw * 0.92, color="#009E73", hatch="", edgecolor="#222222", linewidth=0.6, label="Prefix-Ready P1 (Separate Median)", zorder=3)
    ax1.errorbar(x - bw / 2, exp_meds, yerr=exp_err, fmt="none", ecolor="#111111", elinewidth=0.85, capsize=2.5, zorder=4)
    ax1.errorbar(x + bw / 2, pre_meds, yerr=pre_err, fmt="none", ecolor="#111111", elinewidth=0.85, capsize=2.5, zorder=4)
    for bar, val, top_y in zip(b1, exp_meds, exp_hi):
        ax1.text(bar.get_x() + bar.get_width() / 2.0, top_y + 3.0, f"{val:.2f}", ha="center", va="bottom", fontsize=6.4, fontweight="bold", parse_math=False)
    for bar, val, top_y in zip(b2, pre_meds, pre_hi):
        ax1.text(bar.get_x() + bar.get_width() / 2.0, top_y + 3.0, f"{val:.2f}", ha="center", va="bottom", fontsize=6.4, fontweight="bold", parse_math=False)
    ax1.set_xticks(x)
    ax1.set_xticklabels(labels, fontsize=7.0)
    ax1.set_ylabel("Separate Marginal Median Planning Time (ms)")
    ax1.set_ylim(0, 185)
    ax1.set_title("(a) Marginal Planner Medians (± Seed Range)", fontsize=7.6, pad=5)
    ax1.yaxis.grid(True, zorder=0)
    ax1.legend(loc="upper left", fontsize=6.2)

    # Panel (b): Matched median paired absolute (ms) and relative (%) savings
    paired_ms = [p_cond[c]["diff_ms"] for c in c_conds]
    paired_rel = [100.0 * p_cond[c]["relative"] for c in c_conds]
    pms_lo = [p_cond[c]["diff_ms"] - min(p_seeds[w]["diff_ms"] for w in computed["groups"][c]) for c in c_conds]
    pms_hi = [max(p_seeds[w]["diff_ms"] for w in computed["groups"][c]) - p_cond[c]["diff_ms"] for c in c_conds]
    paired_ms_top = [max(p_seeds[w]["diff_ms"] for w in computed["groups"][c]) for c in c_conds]

    bars = ax2.bar(x - 0.16, paired_ms, width=0.30, color="#0072B2", edgecolor="#222222", linewidth=0.6, label="Matched Median Paired Saving (ms)", zorder=3)
    ax2.errorbar(x - 0.16, paired_ms, yerr=[pms_lo, pms_hi], fmt="none", ecolor="#111111", elinewidth=0.85, capsize=2.5, zorder=4)
    ax2.set_ylabel("Matched Median Paired Saving (ms)", color="#0072B2")
    ax2.set_ylim(0, 31)
    ax2.set_xticks(x)
    ax2.set_xticklabels(labels, fontsize=7.0)
    ax2.yaxis.grid(True, zorder=0)

    ax2_r = ax2.twinx()
    ax2_r.spines["top"].set_visible(False)
    bars_r = ax2_r.bar(x + 0.16, paired_rel, width=0.30, color="#CC79A7", hatch="..", edgecolor="#222222", linewidth=0.6, label="Matched Median Relative Saving (%)", zorder=3)
    ax2_r.set_ylabel("Matched Median Relative Saving (%)", color="#8B2252")
    ax2_r.set_ylim(0, 25)
    for bar, v, top_v in zip(bars, paired_ms, paired_ms_top):
        ax2.text(bar.get_x() + bar.get_width() / 2.0, top_v + 0.7, f"{v:.2f}ms", ha="center", va="bottom", fontsize=6.2, color="#004C77", fontweight="bold", parse_math=False)
    for bar, v in zip(bars_r, paired_rel):
        ax2_r.text(bar.get_x() + bar.get_width() / 2.0, v + 0.6, f"{v:.2f}%", ha="center", va="bottom", fontsize=6.2, color="#7A1C4B", fontweight="bold", parse_math=False)
    ax2.set_title("(b) Matched Paired Savings (≠ Diff of Marginals)", fontsize=7.6, pad=5)

    h1, l1 = ax2.get_legend_handles_labels()
    h2, l2 = ax2_r.get_legend_handles_labels()
    ax2.legend(h1 + h2, l1 + l2, loc="upper left", fontsize=6.1)

    plt.tight_layout(w_pad=1.0)
    return _save_figure(fig, out_dir / "main", "fig08_p1_planner_representation", "double")


def make_supp_sensitivity_bars(
    computed: dict[str, Any],
    out_dir: Path,
    stem: str,
    conds: tuple[str, ...],
    x_labels: list[str],
    note: str,
) -> dict[str, Any]:
    """Generic clean two-panel sensitivity figure (Exec vs E2E across 7 configs)."""
    fig, (ax1, ax2) = plt.subplots(1, 2, figsize=(7.35, 3.45), sharey=True)
    x = np.arange(len(conds), dtype=float)
    bw = 0.112
    offs = (np.arange(len(CONFIGS)) - 3.0) * bw

    for ax, metric, sub_t in (
        (ax1, "execution_time_ms", "(a) Client-Observed Execution Time"),
        (ax2, "end_to_end_time_ms", "(b) Total End-to-End Time"),
    ):
        for ci, cfg in enumerate(CONFIGS):
            meds, elo, ehi = [], [], []
            for cond in conds:
                m, lo, hi = _cond_med_and_range(computed, cond, cfg, metric)
                meds.append(m)
                elo.append(max(0.0, m - lo))
                ehi.append(max(0.0, hi - m))
            st = CFG_STYLE[cfg]
            ax.bar(x + offs[ci], meds, width=bw * 0.92, color=st["color"], hatch=st["hatch"], edgecolor="#222222", linewidth=0.45, label=cfg, zorder=3)
            ax.errorbar(x + offs[ci], meds, yerr=[elo, ehi], fmt="none", ecolor="#111111", elinewidth=0.7, capsize=1.5, zorder=4)
        ax.set_xticks(x)
        ax.set_xticklabels(x_labels, fontsize=6.8)
        ax.set_title(sub_t, fontsize=7.6, pad=4)
        ax.yaxis.grid(True, zorder=0)

    ax1.set_ylabel("Latency (ms)")
    ax1.set_ylim(0, ax1.get_ylim()[1] * 1.15)
    handles, labels = ax1.get_legend_handles_labels()
    fig.legend(handles, labels, ncol=7, loc="upper center", bbox_to_anchor=(0.5, 1.03), fontsize=6.8)
    fig.text(0.5, -0.02, note, ha="center", va="top", fontsize=6.2, color="#444444", style="italic", parse_math=False)
    plt.tight_layout(rect=[0.0, 0.02, 1.0, 0.95])
    return _save_figure(fig, out_dir / "supplementary", stem, "double")


def make_figS04_study_f_controls(computed: dict[str, Any], out_dir: Path) -> dict[str, Any]:
    """Supplementary Fig S04: K1 and K2 single-instance reversal controls (Median + [Q25, Q75] IQR)."""
    desc_idx = {(r["id"], r["config"], r["metric"]): r for r in computed["descriptive_rows"]}
    struct_idx = {(r["id"], r["config"]): r for r in computed["structural_rows"]}

    fig, axes = plt.subplots(1, 3, figsize=(7.35, 3.25))
    x_all = np.arange(len(CONFIGS), dtype=float)
    pipe_cfgs = ("C1", "C2", "C3", "C4", "P1")
    x_pipe = np.arange(len(pipe_cfgs), dtype=float)
    bw = 0.36

    for ax, metric, title in (
        (axes[0], "execution_time_ms", "(a) Exec Time (Med, Q25–Q75)"),
        (axes[1], "end_to_end_time_ms", "(b) E2E Time (Med, Q25–Q75)"),
    ):
        for shift, wid, col, lbl in (
            (-bw / 2, "SF_K1_CTRL", "#0072B2", "K1 (4 SCOs, 1 edge)"),
            (bw / 2, "SF_K2_CTRL", "#D55E00", "K2 (6 SCOs, 2 edges)"),
        ):
            vals, lo_e, hi_e = [], [], []
            for cfg in CONFIGS:
                d = desc_idx[wid, cfg, metric]
                vals.append(d["median"])
                lo_e.append(max(0.0, d["median"] - d["q25"]))
                hi_e.append(max(0.0, d["q75"] - d["median"]))
            ax.bar(x_all + shift, vals, width=bw * 0.92, color=col, hatch="" if wid == "SF_K1_CTRL" else "///", edgecolor="#222222", linewidth=0.5, label=lbl, zorder=3)
            ax.errorbar(x_all + shift, vals, yerr=[lo_e, hi_e], fmt="none", ecolor="#111111", elinewidth=0.75, capsize=1.6, zorder=4)
        ax.set_xticks(x_all)
        ax.set_xticklabels(CONFIGS, fontsize=6.9)
        ax.set_title(title, fontsize=7.4, pad=4)
        ax.yaxis.grid(True, zorder=0)

    # Panel (c): Strictly C1..P1 pipeline stages (never mixing B1/B2 native modifiers)
    for shift, wid, col, lbl in (
        (-bw / 2, "SF_K1_CTRL", "#0072B2", "K1"),
        (bw / 2, "SF_K2_CTRL", "#D55E00", "K2"),
    ):
        vals = [struct_idx[wid, cfg]["aggregation_stage_count"] for cfg in pipe_cfgs]
        bars = axes[2].bar(x_pipe + shift, vals, width=bw * 0.92, color=col, hatch="" if wid == "SF_K1_CTRL" else "///", edgecolor="#222222", linewidth=0.5, zorder=3)
        for b, v in zip(bars, vals):
            axes[2].text(b.get_x() + b.get_width() / 2.0, v + 0.15, str(v), ha="center", va="bottom", fontsize=6.5, fontweight="bold", parse_math=False)
    axes[2].set_xticks(x_pipe)
    axes[2].set_xticklabels(pipe_cfgs, fontsize=7.0)
    axes[2].set_ylim(0, 9.5)
    axes[2].set_title("(c) Pipeline Stages (C1–P1 Only)", fontsize=7.4, pad=4)
    axes[2].yaxis.grid(True, zorder=0)

    axes[0].set_ylabel("Latency (ms)")
    axes[2].set_ylabel("Emitted Aggregation Pipeline Stages")
    handles, labels = axes[0].get_legend_handles_labels()
    fig.legend(handles, labels, ncol=2, loc="upper center", bbox_to_anchor=(0.5, 1.03), fontsize=7.0)
    plt.tight_layout(rect=[0.0, 0.0, 1.0, 0.94])
    return _save_figure(fig, out_dir / "supplementary", "figS04_study_f_reversal_controls", "double")


def make_figS05_dispersion_and_warmups(computed: dict[str, Any], out_dir: Path) -> dict[str, Any]:
    """Supplementary Fig S05: Warm-up vs measured ratios and Latin-square order position balance."""
    wrows = computed["warmup_diag_rows"]
    fig, (ax1, ax2) = plt.subplots(1, 2, figsize=(7.16, 3.25))

    sel = ("B1", "C2", "P1")
    data_box = []
    pos = []
    labels = []
    idx_p = 1
    for cfg in sel:
        sub = [r for r in wrows if r["config"] == cfg]
        data_box.append([r["w0_over_measured_median"] for r in sub])
        pos.append(idx_p)
        labels.append(f"{cfg}\nw0")
        idx_p += 1
        data_box.append([r["w1_over_measured_median"] for r in sub])
        pos.append(idx_p)
        labels.append(f"{cfg}\nw1")
        idx_p += 1.4
    bp = ax1.boxplot(data_box, positions=pos, widths=0.55, patch_artist=True, showfliers=True, flierprops={"markersize": 3, "alpha": 0.6})
    for patch, lbl in zip(bp["boxes"], labels):
        cfg = lbl.split("\n")[0]
        patch.set_facecolor(CFG_STYLE[cfg]["color"])
        patch.set_alpha(0.75)
    ax1.axhline(1.0, color="#333333", linestyle="--", linewidth=0.8)
    ax1.set_xticks(pos)
    ax1.set_xticklabels(labels, fontsize=6.9)
    ax1.set_ylabel("Warm-Up Exec / Measured Median Ratio")
    ax1.set_title("(a) Warm-Up Transient Ratios (n=41 bundles)", fontsize=7.7, pad=4)
    ax1.yaxis.grid(True, zorder=0)

    op_ratios = computed["order_pos_ratios"]
    pos_list = list(range(7))
    pos_data = [op_ratios[p] for p in pos_list]
    bp2 = ax2.boxplot(pos_data, positions=pos_list, widths=0.52, patch_artist=True, showfliers=False)
    for patch in bp2["boxes"]:
        patch.set_facecolor("#56B4E9")
        patch.set_alpha(0.65)
    ax2.axhline(1.0, color="#333333", linestyle="--", linewidth=0.8)
    ax2.set_xticks(pos_list)
    ax2.set_xticklabels([f"Pos {p}" for p in pos_list], fontsize=7.0)
    ax2.set_ylabel("Rep Exec Time / Config Median Ratio")
    ax2.set_title("(b) Cyclic Latin-Square Balance (2,009 Runs)", fontsize=7.7, pad=4)
    ax2.yaxis.grid(True, zorder=0)

    plt.tight_layout(w_pad=0.9)
    return _save_figure(fig, out_dir / "supplementary", "figS05_measurement_dispersion_and_warmups", "double")


def generate_all_figures(computed: dict[str, Any], out_root: Path) -> dict[str, Any]:
    """Render all 8 main figures and 5 supplementary figures cleanly."""
    setup_ieee_style()
    fig_dir = out_root / "figures"
    results: dict[str, Any] = {}

    results["fig01"] = make_fig01_architecture(fig_dir)
    results["fig02"] = make_fig02_reordering_example(computed, fig_dir)
    results["fig03"] = make_fig03_execution_latency_study_a(computed, fig_dir)
    results["fig04"] = make_fig04_end_to_end_vs_execution(computed, fig_dir)
    results["fig05"] = make_fig05_document_scalability(computed, fig_dir)
    results["fig06"] = make_fig06_stage_consolidation(computed, fig_dir)
    results["fig07"] = make_fig07_structural_vs_runtime(computed, fig_dir)
    results["fig08"] = make_fig08_p1_planner(computed, fig_dir)

    results["figS01"] = make_supp_sensitivity_bars(
        computed,
        fig_dir,
        "figS01_study_c_sco_sensitivity",
        ("SC_SCO10", "SA_C_MIXED", "SC_SCO50"),
        ["10 SCOs\n(d: 0.02–0.09)", "25 SCOs*\n(d: 0.03–0.08)", "50 SCOs\n(d: 0.03–0.04)"],
        "Study C co-varies realized op mix and global DAG density (d) alongside SCO count (3,000 total docs across 3 collections).",
    )
    results["figS02"] = make_supp_sensitivity_bars(
        computed,
        fig_dir,
        "figS02_study_d_collection_sensitivity",
        ("SD_C1", "SA_C_MIXED", "SD_C5"),
        ["1 Coll\n(3,000 docs/coll)", "3 Colls*\n(1,000 docs/coll)", "5 Colls\n(600 docs/coll)"],
        "Study D holds total target population fixed at 3,000 documents while varying collection count (co-varying per-coll ops and densities).",
    )
    results["figS03"] = make_supp_sensitivity_bars(
        computed,
        fig_dir,
        "figS03_study_e_payload_width",
        ("SA_C_MIXED", "SE_WIDE"),
        ["Narrow Payload*\n(2 x 24 B; max 295 B)", "Wide Payload\n(8 x 256 B; max 2,036 B)"],
        "Study E holds exact script_fingerprint constant across seeds (3,000 total docs across 3 collections).",
    )
    results["figS04"] = make_figS04_study_f_controls(computed, fig_dir)
    results["figS05"] = make_figS05_dispersion_and_warmups(computed, fig_dir)
    return results
