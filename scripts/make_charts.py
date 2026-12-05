"""Render report/slide charts (PNG) from the pipeline exports.

Style: Google Sans + Google brand colours (Blue/Red/Yellow/Green), transparent
background so the charts sit on any slide surface.

usage: python scripts/make_charts.py [results_dir] [out_dir]
"""
import glob
import json
import os
import sys

import matplotlib

matplotlib.use("Agg")
import matplotlib.pyplot as plt  # noqa: E402
import numpy as np  # noqa: E402
import pandas as pd  # noqa: E402
from matplotlib import font_manager  # noqa: E402
from matplotlib.colors import LinearSegmentedColormap  # noqa: E402

RES = sys.argv[1] if len(sys.argv) > 1 else "results"
OUT = sys.argv[2] if len(sys.argv) > 2 else "report/charts"
EXP = f"{RES}/runs/ghcn-full/export"
os.makedirs(OUT, exist_ok=True)

# ---------------------------------------------------------------- style
for f in glob.glob(os.path.expanduser("~/Library/Fonts/GoogleSans*.ttf")) + glob.glob("/Library/Fonts/GoogleSans*.ttf"):
    font_manager.fontManager.addfont(f)
BLUE, RED, YELLOW, GREEN = "#1A73E8", "#D93025", "#E8A000", "#1E8E3E"
INK, INK2, GRID, MUTED = "#202124", "#5F6368", "#DADCE0", "#BDC1C6"
plt.rcParams.update(
    {
        "font.family": "Google Sans",
        "font.size": 13,
        "text.color": INK,
        "axes.labelcolor": INK2,
        "axes.edgecolor": GRID,
        "axes.linewidth": 1,
        "axes.spines.top": False,
        "axes.spines.right": False,
        "axes.grid": True,
        "axes.grid.axis": "y",
        "grid.color": GRID,
        "grid.linewidth": 0.8,
        "xtick.color": INK2,
        "ytick.color": INK2,
        "xtick.major.size": 0,
        "ytick.major.size": 0,
        "axes.titlesize": 15,
        "axes.titlelocation": "left",
        "axes.titlepad": 14,
        "legend.frameon": False,
        "savefig.transparent": True,
        "figure.dpi": 150,
    }
)
DIVERGING = LinearSegmentedColormap.from_list("gdiv", [BLUE, "#E8EAED", RED])


def save(fig, name):
    fig.savefig(f"{OUT}/{name}.png", bbox_inches="tight", pad_inches=0.15, dpi=240)
    plt.close(fig)
    print("wrote", name)


def fig(w=1664, h=700):
    return plt.subplots(figsize=(w / 150, h / 150))


def label_end(ax, x, y, text, color, dy=0):
    ax.annotate(text, (x, y), xytext=(8, dy), textcoords="offset points", color=INK, va="center", fontsize=13)
    ax.plot([x], [y], "o", color=color, ms=6, mec="white", mew=1.5, zorder=5)


# ---------------------------------------------------------------- data volume
def chart_rows_per_year():
    d = pd.read_csv(f"{EXP}/rows_per_year.csv")
    d = d[(d.year >= 1850) & (d.year <= 2025)]
    f, ax = fig(1664, 620)
    colors = {"PRCP": YELLOW, "TMAX": RED, "TMIN": BLUE}
    names = {"PRCP": "Lượng mưa (PRCP)", "TMAX": "Nhiệt độ cao nhất (TMAX)", "TMIN": "Nhiệt độ thấp nhất (TMIN)"}
    for el in ("PRCP", "TMAX", "TMIN"):
        s = d[d.element == el].sort_values("year")
        ax.plot(s.year, s.rows / 1e6, color=colors[el], lw=2)
        last = s[s.year == 2025].iloc[0]
        label_end(ax, 2025, last.rows / 1e6, names[el], colors[el], dy=(8 if el == "TMAX" else -8 if el == "TMIN" else 0))
    ax.set_ylabel("Triệu bản ghi / năm")
    ax.set_xlim(1850, 2060)
    ax.set_ylim(0)
    save(f, "rows_per_year")


# ---------------------------------------------------------------- global anomaly
def chart_global_anomaly():
    g = pd.read_csv(f"{EXP}/global_anomaly.csv")
    g = g[(g.year >= 1951) & (g.year <= 2025)]
    f, ax = fig(1664, 640)
    ax.axhline(0, color=INK2, lw=1)
    for el, c, name in (("TMAX", RED, "TMAX"), ("TMIN", BLUE, "TMIN")):
        s = g[g.element == el].sort_values("year")
        ax.plot(s.year, s.anom, color=c, lw=1, alpha=0.45)
        r = s.set_index("year").anom.rolling(10, min_periods=5).mean()
        ax.plot(r.index, r.values, color=c, lw=2.6)
        label_end(ax, r.index[-1], r.values[-1], f"{name}  (TB 10 năm)", c, dy=10 if el == "TMAX" else -10)
    ax.set_ylabel("Dị thường so với 1991–2020 (°C)")
    ax.set_xlim(1950, 2038)
    ax.text(1952, ax.get_ylim()[1] * 0.92, "Đường mảnh: từng năm · Đường đậm: trung bình trượt 10 năm",
            color=INK2, fontsize=12)
    save(f, "global_anomaly")


# ---------------------------------------------------------------- trend map + histogram
def chart_trend():
    t = pd.read_csv(f"{EXP}/station_trend.csv")
    t = t[t.element == "TMAX"]
    f, ax = fig(1664, 820)
    v = t.slope_decade.clip(-0.8, 0.8)
    sc = ax.scatter(t.lon, t.lat, c=v, cmap=DIVERGING, vmin=-0.8, vmax=0.8, s=7, linewidths=0)
    ax.set_xlim(-180, 180)
    ax.set_ylim(-60, 80)
    ax.set_aspect("equal")
    ax.grid(False)
    for s in ax.spines.values():
        s.set_visible(False)
    ax.set_xticks([])
    ax.set_yticks([])
    cb = f.colorbar(sc, ax=ax, orientation="horizontal", fraction=0.04, pad=0.02, aspect=50)
    cb.set_label("Xu hướng TMAX 1975–2025 (°C / thập kỷ)", color=INK2)
    cb.outline.set_visible(False)
    save(f, "trend_map")

    f, ax = fig(1100, 620)
    bins = np.arange(-0.8, 0.85, 0.05)
    for el, c in (("TMAX", RED),):
        x = pd.read_csv(f"{EXP}/station_trend.csv").query("element == @el").slope_decade.clip(-0.8, 0.8)
        n, b, patches = ax.hist(x, bins=bins, color=c, edgecolor="white", linewidth=1.5)
        for p, left in zip(patches, b[:-1]):
            if left < 0:
                p.set_facecolor(BLUE)
    med = t.slope_decade.median()
    ax.axvline(med, color=INK, lw=1.2, ls="--")
    ax.text(med + 0.02, ax.get_ylim()[1] * 0.92, f"Trung vị +{med:.2f} °C/thập kỷ".replace(".", ","), color=INK, fontsize=13)
    ax.set_xlabel("°C / thập kỷ")
    ax.set_ylabel("Số trạm")
    save(f, "trend_hist")


# ---------------------------------------------------------------- heatwaves
def chart_heatwave():
    h = pd.read_csv(f"{EXP}/heatwave_global.csv")
    h = h[(h.year >= 1951) & (h.year <= 2025)]
    f, ax = fig(1664, 640)
    ax.bar(h.year, h.hw_days, color="#F4B4AE", width=0.8)
    r = h.set_index("year").hw_days.rolling(10, min_periods=5).mean()
    ax.plot(r.index, r.values, color=RED, lw=2.6)
    label_end(ax, r.index[-1], r.values[-1], "Trung bình 10 năm", RED)
    ax.set_ylabel("Ngày nắng nóng / trạm / năm")
    ax.set_xlim(1949, 2036)
    save(f, "heatwave_global")

    v = pd.read_csv(f"{EXP}/heatwave_vn.csv")
    v = v[(v.year >= 1990) & (v.year <= 2014) & (v.stations >= 8)]
    f, ax = fig(1100, 620)
    colors = [RED if y in (1998, 2010) else MUTED for y in v.year]
    ax.bar(v.year, v.hw_days, color=colors, width=0.75)
    for y in (1998, 2010):
        val = v[v.year == y].hw_days.iloc[0]
        ax.annotate(f"{y}\nEl Niño mạnh", (y, val), xytext=(0, 6), textcoords="offset points", ha="center",
                    va="bottom", fontsize=12, color=INK)
    ax.set_ylabel("Ngày nắng nóng / trạm")
    ax.set_ylim(0, v.hw_days.max() * 1.3)
    save(f, "heatwave_vn")


# ---------------------------------------------------------------- models
def chart_models():
    m = pd.read_csv(f"{EXP}/models.csv")
    vals = [m.mae_climatology.mean(), m.mae_persistence.mean(), m.mae_model.mean()]
    names = ["Khí hậu trung bình\n(theo ngày trong năm)", "Persistence\n(mai = hôm nay)", "Gradient Boosting\n(mỗi trạm 1 mô hình)"]
    f, ax = fig(1100, 620)
    bars = ax.barh(names[::-1], vals[::-1], color=[BLUE, MUTED, MUTED], height=0.55)
    for b, v in zip(bars, vals[::-1]):
        ax.text(v + 0.05, b.get_y() + b.get_height() / 2, f"{v:.2f} °C".replace(".", ","), va="center", fontsize=14, color=INK)
    ax.set_xlabel("MAE dự báo TMAX ngày mai, 2022–2025 (°C, thấp hơn là tốt hơn)")
    ax.grid(axis="x")
    ax.grid(axis="y", visible=False)
    ax.set_xlim(0, max(vals) * 1.22)
    save(f, "models_mae")

    imp = (1 - m.mae_model / m.mae_persistence) * 100
    f, ax = fig(1100, 620)
    bins = np.arange(-10, 31, 1.5)
    n, b, patches = ax.hist(imp.clip(-10, 30), bins=bins, color=BLUE, edgecolor="white", linewidth=1.2)
    for p, left in zip(patches, b[:-1]):
        if left < 0:
            p.set_facecolor(MUTED)
    ax.axvline(imp.median(), color=INK, lw=1.2, ls="--")
    ax.text(imp.median() + 0.6, ax.get_ylim()[1] * 0.9, f"Trung vị {imp.median():.1f}%".replace(".", ","), fontsize=13)
    ax.set_xlabel("Mức giảm sai số so với persistence (%)")
    ax.set_ylabel("Số trạm")
    save(f, "models_improvement")


# ---------------------------------------------------------------- k-means small multiples
CLUSTER_NAMES = {}


def name_clusters(c):
    names = {}
    for _, r in c.iterrows():
        if r.tmax_mean < 10:
            n = "Lục địa lạnh"
        elif r.lat_mean < 0:
            n = "Ôn hòa Nam bán cầu"
        elif r.tmax_mean > 25 and r.prcp_annual < 600:
            n = "Nóng khô"
        elif r.tmax_mean > 25:
            n = "Nhiệt đới / cận nhiệt ẩm"
        elif r.prcp_annual < 600:
            n = "Bán khô hạn"
        else:
            n = "Ôn đới ẩm"
        names[int(r.cluster)] = n
    return names


def chart_kmeans():
    s = pd.read_csv(f"{EXP}/kmeans_stations.csv")
    c = pd.read_csv(f"{EXP}/kmeans_centers.csv")
    names = name_clusters(c)
    order = c.sort_values("tmax_mean", ascending=False).cluster.tolist()
    f, axes = plt.subplots(2, 3, figsize=(1664 / 150, 760 / 150))
    for ax, k in zip(axes.flat, order):
        ax.scatter(s.lon, s.lat, s=1.2, c="#E8EAED", linewidths=0)
        sel = s[s.cluster == k]
        ax.scatter(sel.lon, sel.lat, s=2.2, c=BLUE, linewidths=0)
        r = c[c.cluster == k].iloc[0]
        ax.text(0, 1.17, names[k], transform=ax.transAxes, fontsize=14, color=INK, va="bottom")
        ax.text(0, 1.0, f"{int(r.stations):,} trạm · {r.tmax_mean:.0f} °C · {r.prcp_annual:,.0f} mm".replace(",", "."),
                transform=ax.transAxes, fontsize=11, color=INK2, va="bottom")
        ax.set_xlim(-170, 180)
        ax.set_ylim(-45, 75)
        ax.set_aspect("equal")
        ax.axis("off")
    f.subplots_adjust(wspace=0.08, hspace=0.32)
    save(f, "kmeans_maps")
    c["name"] = c.cluster.map(names)
    c.to_csv(f"{OUT}/kmeans_centers_named.csv", index=False)


# ---------------------------------------------------------------- performance
STAGE_VI = {
    "etl": "ETL CSV.gz → Parquet",
    "profile": "Thống kê dữ liệu",
    "format": "So sánh CSV / Parquet",
    "normals": "Chuẩn khí hậu 1991–2020",
    "anomaly": "Dị thường & chuỗi toàn cầu",
    "trend": "Xu hướng từng trạm",
    "heatwave": "Phát hiện nắng nóng",
    "models": "Huấn luyện mô hình",
    "kmeans": "Phân cụm K-Means",
}


def chart_full_stages():
    d = json.load(open(f"{RES}/runs/ghcn-full.json"))
    st = pd.DataFrame(d["stages"])
    f, ax = fig(1664, 640)
    st = st.iloc[::-1]
    bars = ax.barh([STAGE_VI[s] for s in st.stage], st.seconds / 60, color=BLUE, height=0.6)
    for b, v in zip(bars, st.seconds):
        ax.text(v / 60 + 0.25, b.get_y() + b.get_height() / 2, f"{v / 60:.1f} phút".replace(".", ","), va="center", fontsize=13)
    ax.grid(axis="x")
    ax.grid(axis="y", visible=False)
    ax.set_xlabel("Thời gian (phút), 1 lần chạy đầy đủ")
    ax.set_xlim(0, st.seconds.max() / 60 * 1.15)
    save(f, "full_stages")


def chart_format():
    d = json.load(open(f"{RES}/runs/ghcn-full.json"))
    fm = [s for s in d["stages"] if s["stage"] == "format"][0]
    f, ax = fig(1100, 420)
    vals = [fm["csv_gz_seconds"], fm["parquet_seconds"]]
    bars = ax.barh(["Parquet\n(cột, phân vùng)", "CSV.gz\n(dòng, nén gzip)"], vals[::-1], color=[BLUE, MUTED],
                   height=0.55)
    for b, v in zip(bars, vals[::-1]):
        ax.text(v + 2, b.get_y() + b.get_height() / 2, f"{v:.1f} s".replace(".", ","), va="center", fontsize=14)
    ax.grid(axis="x")
    ax.grid(axis="y", visible=False)
    ax.set_xlabel("Truy vấn TMAX trung bình theo năm 2000–2025 (giây)")
    ax.set_xlim(0, max(vals) * 1.18)
    save(f, "format")


def load_scaling():
    rows = []
    for p in sorted(glob.glob(f"{RES}/runs/ghcn-scale-e*.json")):
        if p.endswith(".wall.json"):
            continue
        d = json.load(open(p))
        if not d.get("total_seconds"):
            continue
        for s in d["stages"]:
            rows.append({"cores": d["total_cores"], "stage": s["stage"], "seconds": s["seconds"]})
        rows.append({"cores": d["total_cores"], "stage": "total", "seconds": d["total_seconds"]})
    return pd.DataFrame(rows)


def chart_scaling():
    df = load_scaling()
    if df.empty or df.cores.nunique() < 2:
        print("no scaling data yet")
        return None
    piv = df.pivot_table(index="stage", columns="cores", values="seconds")
    base = piv.columns.min()
    speed = piv.apply(lambda r: r[base] / r, axis=1)
    cores = list(piv.columns)
    f, ax = fig(1100, 700)
    ideal = [c / base for c in cores]
    ax.plot(cores, ideal, color=INK2, lw=1.2, ls="--")
    ax.annotate("Lý tưởng (tuyến tính)", (cores[-1], ideal[-1]), xytext=(-6, 6), textcoords="offset points",
                ha="right", fontsize=12, color=INK2)
    ax.plot(cores, speed.loc["total"], color=BLUE, lw=2.6, marker="o", ms=8, mec="white", mew=1.5)
    for c, s in zip(cores, speed.loc["total"]):
        ax.annotate(f"{s:.1f}×".replace(".", ","), (c, s), xytext=(0, -20), textcoords="offset points", ha="center", fontsize=13)
    ax.set_xlabel("Số core (executor × 2 core)")
    ax.set_ylabel("Tăng tốc so với 2 core")
    ax.set_xticks(cores)
    ax.set_ylim(0, max(ideal) * 1.1)
    save(f, "scaling_speedup")

    # per-stage speed-up at max cores
    top = cores[-1]
    st = speed[top].drop("total").sort_values()
    f, ax = fig(1100, 700)
    bars = ax.barh([STAGE_VI[s] for s in st.index], st.values, color=BLUE, height=0.6)
    for b, v in zip(bars, st.values):
        ax.text(v + 0.08, b.get_y() + b.get_height() / 2, f"{v:.1f}×  ({v / (top / base) * 100:.0f}%)".replace(".", ","), va="center",
                fontsize=13)
    ax.axvline(top / base, color=INK2, lw=1.2, ls="--")
    ax.grid(axis="x")
    ax.grid(axis="y", visible=False)
    ax.set_xlabel(f"Tăng tốc ở {top} core so với {base} core (hiệu suất song song)")
    ax.set_xlim(0, top / base * 1.3)
    save(f, "scaling_stages")

    # stacked minutes per configuration
    stages = [s for s in ["etl", "normals", "anomaly", "trend", "heatwave", "models", "kmeans"] if s in piv.index]
    f, ax = fig(1664, 640)
    left = np.zeros(len(cores))
    shades = ["#174EA6", "#1A73E8", "#4285F4", "#669DF6", "#8AB4F8", "#AECBFA", "#D2E3FC"]
    for s, col in zip(stages, shades):
        vals = piv.loc[s, cores].values / 60
        ax.barh([f"{c} core" for c in cores], vals, left=left, color=col, height=0.6, edgecolor="white",
                linewidth=2, label=STAGE_VI[s])
        left += vals
    for i, tot in enumerate(left):
        ax.text(tot + 0.6, i, f"{tot:.0f} phút", va="center", fontsize=13)
    ax.legend(ncol=4, loc="upper center", bbox_to_anchor=(0.5, -0.14), fontsize=12)
    ax.grid(axis="x")
    ax.grid(axis="y", visible=False)
    ax.set_xlabel("Phút")
    ax.set_xlim(0, left.max() * 1.12)
    save(f, "scaling_stacked")
    out = piv.copy()
    out.to_csv(f"{OUT}/scaling_table.csv")
    speed.to_csv(f"{OUT}/scaling_speedup.csv")
    return piv


if __name__ == "__main__":
    chart_rows_per_year()
    chart_global_anomaly()
    chart_trend()
    chart_heatwave()
    chart_models()
    chart_kmeans()
    chart_full_stages()
    chart_format()
    chart_scaling()
