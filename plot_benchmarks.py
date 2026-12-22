import matplotlib.pyplot as plt
import numpy as np

# Your actual benchmark numbers (ops/sec)
tests = [
    "LPUSH\n(50k Front Inserts)\n[vector -> deque]",
    "GET w/ 10k TTLs\n(Active Expirations)\n[O(N) -> O(1) Lazy]",
    "8-Thread Mixed\n(80% Read / 20% Write)\n[1 Mutex -> 32 Shards]"
]

baseline = [52818, 26092, 4643644]
optimized = [10300252, 5108666, 16403331]
speedups = [opt / base for base, opt in zip(baseline, optimized)]

def fmt(val):
    if val >= 1_000_000:
        return f"{val / 1_000_000:.1f}M"
    return f"{val / 1_000:.1f}K"

# GitHub Dark theme palette
BG_COLOR = "#0d1117"
CARD_COLOR = "#161b22"
TEXT_COLOR = "#e6edf3"
MUTED_TEXT = "#8b949e"
BASE_COLOR = "#f85149"   # Coral red
OPT_COLOR = "#2ea043"    # Bright green
BADGE_COLOR = "#58a6ff"  # Accent blue

plt.rcParams["font.sans-serif"] = ["DejaVu Sans", "Arial", "Helvetica"]
fig, ax = plt.subplots(figsize=(11, 6.2), dpi=300)
fig.patch.set_facecolor(BG_COLOR)
ax.set_facecolor(CARD_COLOR)

x = np.arange(len(tests))
width = 0.34

bars1 = ax.bar(x - width/2, baseline, width, label="Baseline", color=BASE_COLOR, edgecolor="none", zorder=3)
bars2 = ax.bar(x + width/2, optimized, width, label="Optimized", color=OPT_COLOR, edgecolor="none", zorder=3)

# Log scale so 26K and 16.4M both look crisp
ax.set_yscale("log")
ax.set_ylim(5_000, 120_000_000)

# Grid & spines
ax.yaxis.grid(True, linestyle="--", alpha=0.2, color=MUTED_TEXT, zorder=0)
for spine in ["top", "right"]:
    ax.spines[spine].set_visible(False)
for spine in ["left", "bottom"]:
    ax.spines[spine].set_color("#30363d")

ax.tick_params(axis="x", colors=TEXT_COLOR, labelsize=10.5, pad=8)
ax.tick_params(axis="y", colors=MUTED_TEXT, labelsize=9.5)
ax.set_xticks(x)
ax.set_xticklabels(tests, fontweight="bold")
ax.set_ylabel("Throughput (ops/sec, log scale)", color=TEXT_COLOR, fontsize=11, fontweight="bold", labelpad=10)

# Value labels on bars
for bar in bars1:
    h = bar.get_height()
    ax.text(bar.get_x() + bar.get_width()/2, h * 1.18, fmt(h),
            ha="center", va="bottom", color="#ffa198", fontsize=10, fontweight="bold")

for bar in bars2:
    h = bar.get_height()
    ax.text(bar.get_x() + bar.get_width()/2, h * 1.18, fmt(h),
            ha="center", va="bottom", color="#7ee787", fontsize=10, fontweight="bold")

# Speedup callout badges
for i, sp in enumerate(speedups):
    top_y = max(baseline[i], optimized[i]) * 2.6
    badge_text = f"{sp:.0f}x faster" if sp >= 10 else f"{sp:.1f}x faster"
    ax.text(x[i], top_y, badge_text, ha="center", va="center",
            color=BG_COLOR, fontsize=10.5, fontweight="bold",
            bbox=dict(boxstyle="round,pad=0.35", facecolor=BADGE_COLOR, edgecolor="none"))

# Title, subtitle, legend
fig.suptitle("Custom C++ Redis Engine — Optimization Benchmarks",
             color=TEXT_COLOR, fontsize=15.5, fontweight="bold", y=0.96)
ax.set_title("Compiled with g++ -O3 -std=c++17  |  Higher is better",
             color=MUTED_TEXT, fontsize=10.5, pad=14)

legend = ax.legend(frameon=True, facecolor=BG_COLOR, edgecolor="#30363d",
                   fontsize=10.5, loc="upper left")
for text in legend.get_texts():
    text.set_color(TEXT_COLOR)

plt.tight_layout(rect=[0, 0, 1, 0.92])
plt.savefig("benchmark_results.png", dpi=300, facecolor=BG_COLOR)
print("Saved benchmark_results.png")