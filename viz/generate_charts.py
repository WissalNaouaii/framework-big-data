"""
generate_charts.py - Build every chart of the project (PNG, 150 dpi, French titles).

Inputs (produced by the other parts of the project):
  batch/results/trips_per_hour.tsv        MapReduce job 1   (hour, trips)
  batch/results/avg_fare_by_payment.tsv   MapReduce job 2   (code, label, trips, total, avg)
  batch/results/revenue_by_zone.tsv       MapReduce job 3   (zone, borough, name, trips, revenue, avg)
  ml/predictions.csv                      Spark MLlib       (actual vs predicted fare)
  ml/metrics.json                         Spark MLlib       (RMSE / MAE / R2 per model)
  streaming/results/*.csv                 Spark Streaming   (windowed metrics)

Outputs: viz/output/*.png

A chart whose input file does not exist yet is simply skipped, so the
script can be run after each part of the project.

Run (repo root, .venv):  python viz/generate_charts.py
"""

import glob
import json
from pathlib import Path

import matplotlib

matplotlib.use("Agg")  # no screen needed: render straight to PNG files
import matplotlib.pyplot as plt
import pandas as pd
import seaborn as sns

OUT = Path("viz/output")
OUT.mkdir(parents=True, exist_ok=True)

sns.set_theme(style="whitegrid", context="notebook")
MAIN = "#8b0000"      # dark red, same accent as the PDF reports
SECOND = "#d98880"
DPI = 150


def save(fig, name):
    fig.tight_layout()
    fig.savefig(OUT / name, dpi=DPI, bbox_inches="tight")  # keep outside legends
    plt.close(fig)
    print("  chart written:", OUT / name)


# ---------------------------------------------------------------------------
# 1. Trips per hour of day (MapReduce job 1) - bar chart
# ---------------------------------------------------------------------------
def chart_trips_per_hour():
    src = Path("batch/results/trips_per_hour.tsv")
    if not src.exists():
        return
    df = pd.read_csv(src, sep="\t", names=["hour", "trips"]).sort_values("hour")
    fig, ax = plt.subplots(figsize=(11, 5))
    colors = [MAIN if t == df.trips.max() else SECOND for t in df.trips]
    ax.bar(df.hour, df.trips, color=colors)
    ax.set_xticks(range(24))
    ax.set_xticklabels([f"{h}h" for h in range(24)])
    ax.set_xlabel("Heure de prise en charge")
    ax.set_ylabel("Nombre de courses")
    ax.set_title("Nombre de courses de taxi par heure de la journée (janvier 2024)")
    ax.yaxis.set_major_formatter(matplotlib.ticker.FuncFormatter(lambda v, _: f"{v/1000:.0f} k"))
    save(fig, "01_courses_par_heure.png")


# ---------------------------------------------------------------------------
# 2. Payment types (MapReduce job 2) - pie chart of trips + bar chart of avg fare
# ---------------------------------------------------------------------------
def chart_payment():
    src = Path("batch/results/avg_fare_by_payment.tsv")
    if not src.exists():
        return
    df = pd.read_csv(src, sep="\t", names=["code", "label", "trips", "total", "avg"])
    df["label"] = df["label"].replace({"Especes": "Espèces", "Inconnu (Flex Fare)": "Inconnu (Flex)"})
    df = df.sort_values("trips", ascending=False)

    # Pie: share of trips per payment type (small slices grouped in the legend)
    fig, ax = plt.subplots(figsize=(8, 6))
    palette = sns.color_palette("Reds_r", len(df))
    wedges, _texts, autotexts = ax.pie(
        df.trips, colors=palette, startangle=90, counterclock=False,
        autopct=lambda p: f"{p:.1f} %" if p > 3 else "", pctdistance=0.75,
        wedgeprops={"edgecolor": "white"},
    )
    for t in autotexts:
        t.set_color("white"); t.set_fontweight("bold")
    ax.legend(wedges, [f"{l} ({n:,} courses)".replace(",", " ") for l, n in zip(df.label, df.trips)],
              loc="center left", bbox_to_anchor=(1, 0.5), frameon=False)
    ax.set_title("Répartition des courses par mode de paiement")
    save(fig, "02_repartition_paiement.png")

    # Bar: average fare per payment type
    fig, ax = plt.subplots(figsize=(9, 4.5))
    d = df.sort_values("avg", ascending=False)
    bars = ax.bar(d.label, d.avg, color=MAIN)
    ax.bar_label(bars, labels=[f"{v:.2f} $" for v in d.avg], padding=3)
    ax.set_ylabel("Prix moyen de la course ($)")
    ax.set_title("Prix moyen (fare_amount) par mode de paiement")
    ax.set_ylim(0, d.avg.max() * 1.15)
    save(fig, "03_prix_moyen_paiement.png")


# ---------------------------------------------------------------------------
# 3. Top 10 pickup zones by revenue (MapReduce job 3) - horizontal bar chart
# ---------------------------------------------------------------------------
def chart_revenue_by_zone():
    src = Path("batch/results/revenue_by_zone.tsv")
    if not src.exists():
        return
    df = pd.read_csv(src, sep="\t", names=["zone", "borough", "name", "trips", "revenue", "avg"])
    top = df.nlargest(10, "revenue").iloc[::-1]  # reversed: biggest bar on top
    fig, ax = plt.subplots(figsize=(10, 5.5))
    bars = ax.barh([f"{n} ({b})" for n, b in zip(top.name, top.borough)], top.revenue / 1e6, color=MAIN)
    ax.bar_label(bars, labels=[f"{v/1e6:.2f} M$" for v in top.revenue], padding=3)
    ax.set_xlabel("Chiffre d'affaires (millions de $, fare_amount)")
    ax.set_title("Top 10 des zones de prise en charge par chiffre d'affaires")
    ax.set_xlim(0, top.revenue.max() / 1e6 * 1.18)
    save(fig, "04_top10_zones_ca.png")


# ---------------------------------------------------------------------------
# 4. ML: actual vs predicted fare - scatter plot
# ---------------------------------------------------------------------------
def chart_predictions():
    src = Path("ml/predictions.csv")
    if not src.exists():
        return
    df = pd.read_csv(src)
    fig, ax = plt.subplots(figsize=(7, 7))
    ax.scatter(df.fare_amount, df.prediction, s=6, alpha=0.35, color=MAIN, label="Courses du jeu de test")
    lim = max(df.fare_amount.quantile(0.995), df.prediction.quantile(0.995))
    ax.plot([0, lim], [0, lim], "--", color="black", lw=1, label="Prédiction parfaite (y = x)")
    ax.set_xlim(0, lim); ax.set_ylim(0, lim)
    ax.set_xlabel("Prix réel ($)")
    ax.set_ylabel("Prix prédit ($)")
    title = "Prix réel vs prix prédit"
    metrics = Path("ml/metrics.json")
    if metrics.exists():
        m = json.loads(metrics.read_text(encoding="utf-8"))
        best = m["best_model"]
        title += f" — {best}\nRMSE = {m['models'][best]['rmse']:.2f} $   R² = {m['models'][best]['r2']:.3f}"
    ax.set_title(title)
    ax.legend(loc="upper left")
    save(fig, "05_reel_vs_predit.png")

    # Model comparison bar chart
    if metrics.exists():
        m = json.loads(metrics.read_text(encoding="utf-8"))["models"]
        names = list(m)
        fig, axes = plt.subplots(1, 3, figsize=(12, 4))
        for ax, (key, label) in zip(axes, [("rmse", "RMSE ($)"), ("mae", "MAE ($)"), ("r2", "R²")]):
            vals = [m[n][key] for n in names]
            bars = ax.bar(names, vals, color=[SECOND, MAIN][: len(names)])
            ax.bar_label(bars, labels=[f"{v:.3f}" for v in vals], padding=2)
            ax.set_title(label)
            ax.set_ylim(0, max(vals) * 1.2)
            ax.tick_params(axis="x", labelsize=9)
        fig.suptitle("Comparaison des modèles sur le jeu de test (20 %)")
        save(fig, "06_comparaison_modeles.png")


# ---------------------------------------------------------------------------
# 5. Streaming: trips per window over time - line chart
# ---------------------------------------------------------------------------
def chart_streaming():
    files = sorted(glob.glob("streaming/results/trips_per_window*.csv"))
    if not files:
        return
    df = pd.concat(pd.read_csv(f) for f in files)
    df["window_start"] = pd.to_datetime(df["window_start"])
    df = df.sort_values("window_start").drop_duplicates("window_start", keep="last")
    fig, ax1 = plt.subplots(figsize=(11, 4.5))
    ax1.plot(df.window_start, df.trips_per_minute, marker="o", color=MAIN, label="Courses / minute")
    ax1.set_ylabel("Courses par minute", color=MAIN)
    ax1.set_xlabel("Début de la fenêtre de 30 s")
    ax2 = ax1.twinx()
    ax2.plot(df.window_start, df.avg_fare, marker="s", color="grey", alpha=0.7, label="Prix moyen")
    ax2.set_ylabel("Prix moyen ($)", color="grey")
    ax2.grid(False)
    ax1.set_title("Flux temps réel : débit de courses et prix moyen par fenêtre de 30 secondes")
    fig.autofmt_xdate()
    save(fig, "07_streaming_debit.png")

    top_files = sorted(glob.glob("streaming/results/fare_by_zone*.csv"))
    if top_files:
        z = pd.concat(pd.read_csv(f) for f in top_files)
        agg = z.groupby("zone_name").agg(trips=("trips", "sum")).nlargest(10, "trips").iloc[::-1]
        fig, ax = plt.subplots(figsize=(9, 5))
        ax.barh(agg.index, agg.trips, color=MAIN)
        ax.set_xlabel("Nombre d'événements reçus")
        ax.set_title("Zones les plus actives sur toute la durée du flux")
        save(fig, "08_streaming_top_zones.png")


if __name__ == "__main__":
    print("Generating charts into", OUT)
    chart_trips_per_hour()
    chart_payment()
    chart_revenue_by_zone()
    chart_predictions()
    chart_streaming()
