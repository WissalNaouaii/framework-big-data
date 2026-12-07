"""
draw_architecture.py - Draw the full architecture (Hadoop + Spark + producer)
used in Livrable 3. Output: docs/architecture-complete.png

Run (repo root, .venv):  python docs/draw_architecture.py
"""

import matplotlib

matplotlib.use("Agg")
import matplotlib.pyplot as plt
from matplotlib.patches import FancyArrowPatch, FancyBboxPatch

fig, ax = plt.subplots(figsize=(12, 7.2))
ax.set_xlim(0, 120)
ax.set_ylim(0, 72)
ax.axis("off")


def box(x, y, w, h, title, lines=(), face="#ffffff", edge="#555555", title_color="#222222", fs=10):
    ax.add_patch(FancyBboxPatch((x, y), w, h, boxstyle="round,pad=0.4,rounding_size=1.2",
                                facecolor=face, edgecolor=edge, linewidth=1.4))
    ax.text(x + w / 2, y + h - 2.2, title, ha="center", va="top", fontsize=fs, fontweight="bold", color=title_color)
    for i, line in enumerate(lines):
        ax.text(x + w / 2, y + h - 6 - i * 2.8, line, ha="center", va="top", fontsize=8.5, color="#333333")


def arrow(x1, y1, x2, y2, label="", color="#444444", style="-|>", both=False, ls="-"):
    a = FancyArrowPatch((x1, y1), (x2, y2), arrowstyle=("<|-|>" if both else style), mutation_scale=14,
                        color=color, linewidth=1.5, linestyle=ls)
    ax.add_patch(a)
    if label:
        ax.text((x1 + x2) / 2 + 1, (y1 + y2) / 2, label, fontsize=8.5, color=color, ha="left", va="center",
                style="italic")


# Docker network frame
ax.add_patch(FancyBboxPatch((2, 16), 116, 54, boxstyle="round,pad=0.4,rounding_size=2",
                            facecolor="#f7f7f7", edgecolor="#999999", linewidth=1.2, linestyle="--"))
ax.text(4, 68, "Réseau Docker « hadoop-net » (bridge)  —  Docker Desktop / WSL2, 6 Go RAM",
        fontsize=10, color="#666666", va="top")

# Hadoop HDFS
box(5, 40, 34, 24, "HDFS (stockage)", ["namenode  :9870 / :9000", "datanode1   datanode2",
                                       "réplication 2, blocs 128 Mo", "/data/taxi  /streaming  /models"],
    face="#dbe8f7", edge="#2f6db3", title_color="#2f6db3")
# Hadoop YARN
box(43, 40, 34, 24, "YARN (calcul MapReduce)", ["resourcemanager  :8088", "nodemanager1   nodemanager2",
                                               "historyserver  :8188", "Livrable 2 : 3 jobs Streaming"],
    face="#e3f1df", edge="#3c8d2f", title_color="#3c8d2f")
# Spark
box(81, 40, 34, 24, "Spark 3.2.1 standalone", ["spark-master  :8080 / :7077", "+ driver (UI :4040)",
                                              "spark-worker  :8081", "2 cœurs, 1,5 Go"],
    face="#fde8d7", edge="#d0661c", title_color="#d0661c")

# Applications inside Spark
box(64, 19, 24, 15, "consumer.py", ["Structured Streaming", "fenêtres 30 s, top 3"],
    face="#ffffff", edge="#d0661c", fs=9.5)
box(91, 19, 24, 15, "train_model.py", ["MLlib : LinearRegression", "vs RandomForest"],
    face="#ffffff", edge="#d0661c", fs=9.5)
box(24, 19, 34, 15, "MapReduce (Python)", ["mapper / combiner / reducer", "Hadoop Streaming"],
    face="#ffffff", edge="#3c8d2f", fs=9.5)

# Producer on Windows
box(64, 1.5, 24, 10, "producer.py (Windows)", ["flux JSON simulé, ~4 évén./s"],
    face="#fff6cc", edge="#b8960c", fs=9.5)

# Arrows
arrow(39, 52, 43, 52, both=True)                      # HDFS <-> YARN
# Spark <-> HDFS: route BELOW the YARN box (Spark talks to HDFS directly, not via YARN)
ax.plot([98, 98, 14, 14], [39.3, 37, 37, 39.3], color="#d0661c", lw=1.5)
arrow(14, 38.2, 14, 39.6, color="#d0661c")
arrow(98, 38.2, 98, 39.6, color="#d0661c")
ax.text(60, 37.8, "Spark lit / écrit directement dans HDFS : hdfs://namenode:9000", fontsize=8.5,
        color="#d0661c", ha="center", va="bottom", style="italic")
arrow(50, 34, 56, 39.6, color="#3c8d2f")                 # MR jobs run on YARN
arrow(76, 34, 92, 40, color="#d0661c")                 # consumer on Spark
arrow(103, 34, 100, 40, color="#d0661c")               # train on Spark
arrow(76, 11.9, 76, 18.6, color="#b8960c")
ax.text(90, 7, "socket TCP :9999\n(host.docker.internal)", fontsize=8.5, color="#b8960c", style="italic", va="center")
# Browser access
ax.text(4, 13, "Navigateur : localhost:9870 (HDFS) · :8088 (YARN) · :8188 (historique) · :8080 / :4040 (Spark)",
        fontsize=8.5, color="#555555")

ax.set_title("Architecture complète du projet : Hadoop (HDFS + YARN) et Spark", fontsize=13, fontweight="bold")
fig.savefig("docs/architecture-complete.png", dpi=150, bbox_inches="tight")
print("written docs/architecture-complete.png")
