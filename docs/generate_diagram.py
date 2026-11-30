"""
Render a clean, high-resolution architecture diagram for the Smart Parking
Streaming Pipeline (docs/architecture.png).
"""

from pathlib import Path

import matplotlib.pyplot as plt
from matplotlib.patches import FancyBboxPatch, FancyArrowPatch

OUT_PATH = Path(__file__).resolve().parent / "architecture.png"


def draw_box(ax, x, y, w, h, title, lines, header_color, body_color="#F7FAFD", border_color="#002855"):
    # Outer container
    box = FancyBboxPatch(
        (x, y),
        w,
        h,
        boxstyle="round,pad=0.015,rounding_size=0.02",
        linewidth=1.8,
        edgecolor=border_color,
        facecolor=body_color,
        zorder=2,
    )
    ax.add_patch(box)

    # Header bar
    hdr_h = 0.068
    hdr = FancyBboxPatch(
        (x, y + h - hdr_h),
        w,
        hdr_h,
        boxstyle="round,pad=0.015,rounding_size=0.02",
        linewidth=0,
        facecolor=header_color,
        zorder=3,
    )
    ax.add_patch(hdr)

    ax.text(
        x + w / 2,
        y + h - hdr_h / 2,
        title,
        ha="center",
        va="center",
        fontsize=10.5,
        fontweight="bold",
        color="white",
        zorder=4,
    )

    # Body bullet lines
    start_y = y + h - hdr_h - 0.045
    step_y = 0.048
    for idx, line in enumerate(lines):
        ax.text(
            x + 0.018,
            start_y - idx * step_y,
            line,
            ha="left",
            va="top",
            fontsize=8.5,
            color="#1F2937",
            zorder=4,
        )


def draw_arrow(ax, start, end, label="", color="#004B8D", rad=0.0):
    arrow = FancyArrowPatch(
        start,
        end,
        connectionstyle=f"arc3,rad={rad}",
        arrowstyle="-|>,head_length=8,head_width=5",
        linewidth=2.0,
        color=color,
        zorder=5,
    )
    ax.add_patch(arrow)
    if label:
        mx = (start[0] + end[0]) / 2
        my = (start[1] + end[1]) / 2 + 0.032
        ax.text(
            mx,
            my,
            label,
            ha="center",
            va="bottom",
            fontsize=8.0,
            fontweight="bold",
            color=color,
            bbox=dict(boxstyle="round,pad=0.2", facecolor="white", edgecolor="#D1D5DB", lw=0.8),
            zorder=6,
        )


def main() -> None:
    fig, ax = plt.subplots(figsize=(14, 7.2), dpi=300)
    ax.set_xlim(0, 1.4)
    ax.set_ylim(0, 0.78)
    ax.axis("off")
    fig.patch.set_facecolor("white")

    # Title banner
    ax.text(
        0.70,
        0.735,
        "Smart Parking Occupancy & Dynamic Revenue Analytics — Streaming Architecture",
        ha="center",
        va="center",
        fontsize=13.5,
        fontweight="bold",
        color="#002855",
    )
    ax.text(
        0.70,
        0.695,
        "Docker Network: spark-cluster_default  |  Credentials via .env  |  End-to-End Idempotent Pipeline",
        ha="center",
        va="center",
        fontsize=9.2,
        color="#4B5563",
    )

    # 1. Producer
    draw_box(
        ax,
        x=0.03,
        y=0.25,
        w=0.25,
        h=0.36,
        title="1. Python Producer",
        lines=[
            "src/producer.py (kafka-python)",
            "• Stateful 5-lot simulator",
            "• Coherent ENTRY / EXIT pairs",
            "• Rush waves & overstay events",
            "• ~3% malformed fault injection",
            "• Key = lot_id (UTF-8 JSON)",
        ],
        header_color="#004B8D",
    )

    # 2. Kafka
    draw_box(
        ax,
        x=0.34,
        y=0.25,
        w=0.23,
        h=0.36,
        title="2. Apache Kafka",
        lines=[
            "Topic: smart-parking-events",
            "• 3 partitions (per-lot order)",
            "• Replication factor: 1",
            "• Listener: kafka:9093",
            "• Coordinated by Zookeeper",
            "• Buffer & decouple stream",
        ],
        header_color="#0077C8",
    )

    # 3. Spark Structured Streaming
    draw_box(
        ax,
        x=0.63,
        y=0.22,
        w=0.34,
        h=0.42,
        title="3. Apache Spark Structured Streaming",
        lines=[
            "src/consumer_spark.py + SparkUtils",
            "• Parse JSON & filter invalid records",
            "• Broadcast stream-static lot join",
            "• Dynamic pricing & stay category",
            "• Query A (append, 5s): events & alerts",
            "• Query B (update, 10s): 1m watermark",
            "  + 1m tumbling window metrics",
        ],
        header_color="#002855",
    )

    # 4. PostgreSQL
    draw_box(
        ax,
        x=1.04,
        y=0.22,
        w=0.33,
        h=0.42,
        title="4. PostgreSQL 16 (Sink)",
        lines=[
            "DB: smart_parking (JDBC + Upserts)",
            "• parking_lots (static catalog)",
            "• parking_events (ON CONFLICT)",
            "• parking_lot_live_status (UPSERT)",
            "• parking_window_metrics (UPSERT)",
            "• parking_alerts (WARNING/CRITICAL)",
            "• Staging tables + ACID commits",
        ],
        header_color="#0F766E",
        border_color="#0F766E",
    )

    # Checkpoints box under Spark
    draw_box(
        ax,
        x=0.65,
        y=0.04,
        w=0.30,
        h=0.12,
        title="Fault Tolerance & State",
        lines=[
            "checkpoints/{parking_events, parking_windows}",
        ],
        header_color="#475569",
        border_color="#475569",
        body_color="#F8FAFC",
    )

    # Validation box under Postgres
    draw_box(
        ax,
        x=1.06,
        y=0.04,
        w=0.29,
        h=0.12,
        title="SQL Validation Layer",
        lines=[
            "sql/validation_queries.sql (GROUP BY / JOIN)",
        ],
        header_color="#334155",
        border_color="#334155",
        body_color="#F8FAFC",
    )

    # Arrows
    draw_arrow(ax, (0.285, 0.43), (0.335, 0.43), "JSON\n(acks=all)")
    draw_arrow(ax, (0.575, 0.43), (0.625, 0.43), "readStream")
    draw_arrow(ax, (0.975, 0.46), (1.035, 0.46), "foreachBatch\nJDBC")
    draw_arrow(ax, (1.035, 0.31), (0.975, 0.31), "static dim\njoin", color="#0F766E")
    draw_arrow(ax, (0.80, 0.215), (0.80, 0.165), "", color="#475569")
    draw_arrow(ax, (1.205, 0.215), (1.205, 0.165), "", color="#334155")

    plt.tight_layout(pad=0.3)
    plt.savefig(OUT_PATH, dpi=300, bbox_inches="tight")
    print(f"Saved architecture diagram to {OUT_PATH}")


if __name__ == "__main__":
    main()
