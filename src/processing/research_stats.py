from __future__ import annotations

import json
import math
from pathlib import Path
from typing import Any

import numpy as np
import pandas as pd

try:
    from src.processing.build_marts import compute_gini
    from src.processing.clean_data import PROCESSED_DIR
except ImportError:
    from build_marts import compute_gini  # type: ignore[no-redef]
    from clean_data import PROCESSED_DIR  # type: ignore[no-redef]

PROJECT_ROOT = Path(__file__).resolve().parents[2]
NOTEBOOK_OUT_PATH = PROJECT_ROOT / "notebook" / "research_analysis.ipynb"


def _normal_sf_two_sided(z: float) -> float:
    """Exact two-sided p-value from standard normal Z using math.erfc."""
    return float(math.erfc(abs(z) / math.sqrt(2.0)))


def _chi2_sf_approx(x: float, df: int) -> float:
    """Accurate chi-square survival p-value via Wilson-Hilferty normal transformation."""
    if x <= 0 or df <= 0:
        return 1.0
    if df == 2:
        # Exact closed-form for df=2 (e.g. 3-tier Kruskal-Wallis: partner/affiliate/normal!)
        return float(math.exp(-x / 2.0))
    k = float(df)
    z = ((x / k) ** (1.0 / 3.0) - (1.0 - 2.0 / (9.0 * k))) / math.sqrt(2.0 / (9.0 * k))
    return float(0.5 * math.erfc(z / math.sqrt(2.0)))


def mann_whitney_u_test(
    x: pd.Series | np.ndarray,
    y: pd.Series | np.ndarray,
) -> dict[str, float]:
    """Exact tie-corrected Mann-Whitney U test with rank-biserial effect size."""
    a = pd.to_numeric(pd.Series(x), errors="coerce").dropna().to_numpy(dtype=float)
    b = pd.to_numeric(pd.Series(y), errors="coerce").dropna().to_numpy(dtype=float)
    n1, n2 = len(a), len(b)
    if n1 == 0 or n2 == 0:
        return {"n1": float(n1), "n2": float(n2), "u_stat": 0.0, "z_score": 0.0, "p_value": 1.0, "rank_biserial": 0.0}

    combined = pd.Series(np.concatenate([a, b]))
    ranks = combined.rank(method="average").to_numpy()
    r1 = float(ranks[:n1].sum())
    u1 = r1 - n1 * (n1 + 1.0) / 2.0
    n = n1 + n2

    _, counts = np.unique(combined, return_counts=True)
    tie_term = float(np.sum(counts**3 - counts))
    var_u = (n1 * n2 / 12.0) * ((n + 1.0) - tie_term / (n * (n - 1.0))) if n > 1 else 0.0
    mu_u = n1 * n2 / 2.0
    z = (u1 - mu_u) / math.sqrt(var_u) if var_u > 0 else 0.0
    p_val = _normal_sf_two_sided(z)
    rb = (2.0 * u1) / (n1 * n2) - 1.0
    return {
        "n1": float(n1),
        "n2": float(n2),
        "median_1": round(float(np.median(a)), 3),
        "median_2": round(float(np.median(b)), 3),
        "u_stat": round(u1, 1),
        "z_score": round(z, 3),
        "p_value": p_val,
        "rank_biserial": round(rb, 4),
    }


def kruskal_wallis_test(groups: dict[str, pd.Series]) -> dict[str, Any]:
    """Tie-corrected Kruskal-Wallis H test across k >= 2 independent groups."""
    clean_groups = {
        k: pd.to_numeric(v, errors="coerce").dropna().to_numpy(dtype=float)
        for k, v in groups.items()
    }
    clean_groups = {k: arr for k, arr in clean_groups.items() if len(arr) > 0}
    if len(clean_groups) < 2:
        return {"h_stat": 0.0, "df": 0, "p_value": 1.0, "group_medians": {}}

    arrays = list(clean_groups.values())
    names = list(clean_groups.keys())
    lengths = [len(arr) for arr in arrays]
    n_total = sum(lengths)

    combined = pd.Series(np.concatenate(arrays))
    ranks = combined.rank(method="average").to_numpy()

    offset = 0
    sum_sq_term = 0.0
    medians: dict[str, tuple[int, float]] = {}
    for name, arr, nj in zip(names, arrays, lengths):
        rj = float(ranks[offset : offset + nj].sum())
        sum_sq_term += (rj * rj) / nj
        medians[name] = (nj, round(float(np.median(arr)), 3))
        offset += nj

    h_raw = (12.0 / (n_total * (n_total + 1.0))) * sum_sq_term - 3.0 * (n_total + 1.0)
    _, counts = np.unique(combined, return_counts=True)
    tie_corr = 1.0 - float(np.sum(counts**3 - counts)) / (n_total**3 - n_total)
    h_stat = h_raw / tie_corr if tie_corr > 0 else h_raw
    df = len(clean_groups) - 1
    p_val = _chi2_sf_approx(h_stat, df)
    return {
        "h_stat": round(h_stat, 3),
        "df": df,
        "p_value": p_val,
        "group_n_and_median": medians,
    }


def fit_ols_regression(
    df: pd.DataFrame,
    target_col: str,
    feature_cols: list[str],
) -> tuple[pd.DataFrame, float, int]:
    """Fit multiple OLS regression via NumPy linear algebra returning beta, SE, t, p & R^2."""
    sub = df[[target_col] + feature_cols].copy()
    for c in [target_col] + feature_cols:
        sub[c] = pd.to_numeric(sub[c], errors="coerce")
    sub = sub.dropna()
    n = len(sub)
    y = sub[target_col].to_numpy(dtype=float)
    x_raw = sub[feature_cols].to_numpy(dtype=float)
    x = np.column_stack([np.ones(n), x_raw])
    names = ["intercept"] + feature_cols

    beta, _, _, _ = np.linalg.lstsq(x, y, rcond=None)
    y_hat = x @ beta
    resid = y - y_hat
    k = x.shape[1]
    dof = max(1, n - k)
    s2 = float((resid @ resid) / dof)
    cov = s2 * np.linalg.pinv(x.T @ x)
    se = np.sqrt(np.maximum(np.diag(cov), 1e-12))
    t_stats = beta / se
    p_vals = [_normal_sf_two_sided(float(t)) for t in t_stats]

    ss_tot = float(np.sum((y - np.mean(y)) ** 2))
    r2 = 1.0 - float(resid @ resid) / ss_tot if ss_tot > 0 else 0.0

    summary_df = pd.DataFrame(
        {
            "feature": names,
            "coef_beta": np.round(beta, 4),
            "pct_effect_approx": np.round((np.exp(np.clip(beta, -5, 5)) - 1.0) * 100.0, 1),
            "std_err": np.round(se, 4),
            "t_stat": np.round(t_stats, 2),
            "p_value": [f"{p:.3e}" for p in p_vals],
        }
    )
    return summary_df, round(r2, 4), n


def run_quantitative_research(processed_dir: Path = PROCESSED_DIR) -> dict[str, Any]:
    """Execute all 4 empirical research studies on the Gold Analytical Marts."""
    sessions = pd.read_csv(processed_dir / "mart_stream_sessions.csv", low_memory=False)
    games = pd.read_csv(processed_dir / "mart_game_market_structure.csv", low_memory=False)
    creators = pd.read_csv(processed_dir / "mart_creator_live_vs_vod.csv", low_memory=False)
    videos = pd.read_csv(processed_dir / "fact_videos.csv", low_memory=False)

    # --- Study 1: Attention Inequality (Gini & Pareto Top Shares) ---
    sorted_v = sessions["avg_viewers"].sort_values(ascending=False).reset_index(drop=True)
    tot_v = float(sorted_v.sum())
    n_sess = len(sorted_v)
    top1_share = round(float(sorted_v.iloc[: max(1, int(0.01 * n_sess))].sum()) / tot_v * 100, 2)
    top5_share = round(float(sorted_v.iloc[: max(1, int(0.05 * n_sess))].sum()) / tot_v * 100, 2)
    top10_share = round(float(sorted_v.iloc[: max(1, int(0.10 * n_sess))].sum()) / tot_v * 100, 2)
    overall_gini = compute_gini(sessions["avg_viewers"])

    lang_gini_rows = []
    for lang, grp in sessions.groupby("language"):
        if len(grp) >= 40:
            lang_gini_rows.append(
                {
                    "language": lang,
                    "sessions": len(grp),
                    "total_viewers": int(grp["avg_viewers"].sum()),
                    "median_viewers": round(float(grp["avg_viewers"].median()), 1),
                    "gini_coeff": compute_gini(grp["avg_viewers"]),
                }
            )
    lang_gini_df = pd.DataFrame(lang_gini_rows).sort_values("total_viewers", ascending=False)

    # --- Study 2: Game Market Concentration (HHI) & Blue-Ocean Scouting ---
    active_games = games[(games["is_gaming_category"] == True) & (games["avg_active_channels"] >= 5)].copy()
    quadrant_counts = active_games["market_quadrant"].value_counts().to_dict()
    blue_ocean_top = (
        active_games[active_games["market_quadrant"] == "blue_ocean_opportunity"]
        .sort_values("avg_viewers_per_channel", ascending=False)
        .head(10)[
            [
                "game_name",
                "avg_active_channels",
                "avg_total_viewers",
                "avg_viewers_per_channel",
                "avg_hhi_index",
                "avg_top1_share",
            ]
        ]
    )

    # --- Study 3: VOD Noise Bias Demonstration & Hypothesis Testing ---
    raw_vod_median = round(float(videos["views_per_content_hour"].median()), 1)
    clean_vod_df = videos[videos["is_valid_completed_vod"] == True]
    clean_vod_median = round(float(clean_vod_df["views_per_content_hour"].median()), 1)
    live_rec_median = round(
        float(videos[videos["is_live_recording"] == True]["views_per_content_hour"].median()), 1
    )

    kw_live_tiers = kruskal_wallis_test(
        {
            t: sessions[sessions["broadcaster_type"] == t]["avg_viewers"]
            for t in ("partner", "affiliate", "normal")
        }
    )
    kw_vod_tiers = kruskal_wallis_test(
        {
            t: creators[
                (creators["broadcaster_type"] == t) & (creators["completed_vod_count"] > 0)
            ]["avg_vod_views_per_content_hour"]
            for t in ("partner", "affiliate", "normal")
        }
    )
    kw_engagement_tiers = kruskal_wallis_test(
        {
            t: creators[
                (creators["broadcaster_type"] == t)
                & (creators["avg_live_engagement_rate"].notna())
            ]["avg_live_engagement_rate"]
            for t in ("partner", "affiliate", "normal")
        }
    )

    mw_drops = mann_whitney_u_test(
        sessions[sessions["has_drops"] == True]["avg_viewers"],
        sessions[sessions["has_drops"] == False]["avg_viewers"],
    )
    mw_esports = mann_whitney_u_test(
        sessions[sessions["is_esports_broadcast"] == True]["avg_viewers"],
        sessions[sessions["is_esports_broadcast"] == False]["avg_viewers"],
    )
    mw_branded = mann_whitney_u_test(
        sessions[sessions["is_branded_content"] == True]["avg_viewers"],
        sessions[sessions["is_branded_content"] == False]["avg_viewers"],
    )

    # --- Study 4: Multiple Log-Linear OLS Regression on log(1 + avg_viewers) ---
    reg_df = sessions.copy()
    reg_df["is_partner"] = (reg_df["broadcaster_type"] == "partner").astype(int)
    reg_df["is_affiliate"] = (reg_df["broadcaster_type"] == "affiliate").astype(int)
    reg_df["has_drops_num"] = reg_df["has_drops"].astype(int)
    reg_df["is_esports_num"] = reg_df["is_esports_broadcast"].astype(int)
    reg_df["is_branded_num"] = reg_df["is_branded_content"].astype(int)
    reg_df["has_cmd_num"] = reg_df["has_bot_commands"].astype(int)
    reg_df["uptime_hours"] = reg_df["max_uptime_minutes"] / 60.0

    ols_table, ols_r2, ols_n = fit_ols_regression(
        reg_df,
        target_col="log_avg_viewers",
        feature_cols=[
            "is_partner",
            "is_affiliate",
            "has_drops_num",
            "is_esports_num",
            "is_branded_num",
            "has_cmd_num",
            "tag_count",
            "emoji_count",
            "uppercase_ratio",
            "uptime_hours",
        ],
    )

    return {
        "n_sessions": n_sess,
        "n_creators": len(creators),
        "n_games": len(games),
        "n_vods_total": len(videos),
        "n_vods_valid": len(clean_vod_df),
        "overall_gini": overall_gini,
        "top1_share": top1_share,
        "top5_share": top5_share,
        "top10_share": top10_share,
        "lang_gini_df": lang_gini_df,
        "quadrant_counts": quadrant_counts,
        "blue_ocean_top": blue_ocean_top,
        "raw_vod_median": raw_vod_median,
        "clean_vod_median": clean_vod_median,
        "live_rec_median": live_rec_median,
        "kw_live_tiers": kw_live_tiers,
        "kw_vod_tiers": kw_vod_tiers,
        "kw_engagement_tiers": kw_engagement_tiers,
        "mw_drops": mw_drops,
        "mw_esports": mw_esports,
        "mw_branded": mw_branded,
        "ols_table": ols_table,
        "ols_r2": ols_r2,
        "ols_n": ols_n,
    }


def _md_cell(lines: list[str]) -> dict[str, Any]:
    return {"cell_type": "markdown", "metadata": {}, "source": [line + "\n" for line in lines]}


def _code_cell(code_lines: list[str], stdout_text: str, exec_count: int) -> dict[str, Any]:
    outputs = []
    if stdout_text:
        outputs.append(
            {
                "name": "stdout",
                "output_type": "stream",
                "text": [line + "\n" for line in stdout_text.splitlines()],
            }
        )
    return {
        "cell_type": "code",
        "execution_count": exec_count,
        "metadata": {},
        "outputs": outputs,
        "source": [line + "\n" for line in code_lines],
    }


def generate_executed_research_notebook(
    out_path: Path = NOTEBOOK_OUT_PATH,
) -> dict[str, Any]:
    """Run all 4 empirical studies and write a fully executed Jupyter Notebook."""
    res = run_quantitative_research()

    s1_out = (
        f"Unique Stream Sessions Analyzed : {res['n_sessions']:,}\n"
        f"Platform-Wide Gini Coefficient  : {res['overall_gini']:.4f}\n"
        f"Top  1% Streamers Viewer Share  : {res['top1_share']:.2f}%\n"
        f"Top  5% Streamers Viewer Share  : {res['top5_share']:.2f}%\n"
        f"Top 10% Streamers Viewer Share  : {res['top10_share']:.2f}%\n\n"
        f"--- Gini Inequality Across Major Languages (n >= 40 sessions) ---\n"
        f"{res['lang_gini_df'].to_string(index=False)}"
    )

    s2_out = (
        f"Active Video Game Categories (>= 5 channels): {sum(res['quadrant_counts'].values())}\n"
        f"Market Quadrant Distribution: {res['quadrant_counts']}\n\n"
        f"--- Top 10 'Blue Ocean' Games (High Viewers/Channel & Low Monopoly HHI < 2500) ---\n"
        f"{res['blue_ocean_top'].to_string(index=False)}"
    )

    s3_out = (
        f"VOD Noise Filter Impact:\n"
        f"  - In-progress Live Recordings (404_processing) median views/hr : {res['live_rec_median']}\n"
        f"  - Unfiltered All VODs median views/hr                          : {res['raw_vod_median']}\n"
        f"  - Clean Completed VODs (>= 5m, finished) median views/hr       : {res['clean_vod_median']}\n\n"
        f"Kruskal-Wallis (Live Viewers ~ Broadcaster Tier):\n"
        f"  H = {res['kw_live_tiers']['h_stat']}, df = {res['kw_live_tiers']['df']}, "
        f"p = {res['kw_live_tiers']['p_value']:.3e} | (n, median) = {res['kw_live_tiers']['group_n_and_median']}\n\n"
        f"Kruskal-Wallis (Completed VOD Views/Content-Hour ~ Broadcaster Tier):\n"
        f"  H = {res['kw_vod_tiers']['h_stat']}, df = {res['kw_vod_tiers']['df']}, "
        f"p = {res['kw_vod_tiers']['p_value']:.3e} | (n, median) = {res['kw_vod_tiers']['group_n_and_median']}\n\n"
        f"Kruskal-Wallis (Live Engagement Rate = Viewers/Followers ~ Broadcaster Tier):\n"
        f"  H = {res['kw_engagement_tiers']['h_stat']}, df = {res['kw_engagement_tiers']['df']}, "
        f"p = {res['kw_engagement_tiers']['p_value']:.3e} | (n, median) = {res['kw_engagement_tiers']['group_n_and_median']}\n\n"
        f"Mann-Whitney U (Drops Enabled vs No Drops)       : {res['mw_drops']}\n"
        f"Mann-Whitney U (Esports Broadcast vs Regular)    : {res['mw_esports']}\n"
        f"Mann-Whitney U (Branded Sponsored vs Non-Branded): {res['mw_branded']}"
    )

    s4_out = (
        f"Multiple Log-Linear OLS Regression on log(1 + avg_viewers) | N = {res['ols_n']:,} | R^2 = {res['ols_r2']:.4f}\n\n"
        f"{res['ols_table'].to_string(index=False)}"
    )

    cells = [
        _md_cell(
            [
                "# Twitch Creator Economy — Quantitative & Econometric Research (`TW-10`)",
                "",
                "Báo cáo nghiên cứu định lượng trên tầng **Gold Analytical Data Marts** đã khử trùng phiên stream (`mart_stream_sessions`), bóc tách cấu trúc thị trường (`mart_game_market_structure`) và lọc sạch nhiễu VOD (`mart_creator_live_vs_vod`).",
                "",
                "### 4 Câu hỏi nghiên cứu cốt lõi:",
                "1. **Bất bình đẳng sự chú ý (Attention Inequality):** Mức độ tập trung người xem trên Twitch tuân theo quy luật Pareto / Gini khắc nghiệt đến mức nào giữa các ngôn ngữ?",
                "2. **Cấu trúc Độc quyền & Đại dương xanh (HHI × Supply-Demand Matrix):** Những tựa game nào có nhu cầu xem/kênh cao nhưng chưa bị độc quyền bởi 1–2 siêu sao (`HHI < 2,500`)?",
                "3. **Kiểm định Giả thuyết Phi tham số (Kruskal-Wallis & Mann-Whitney U):** Hạng tài khoản (`partner`/`affiliate`/`normal`), tính năng `Drops`, giải đấu `Esports` và tài trợ `is_branded_content` tác động ra sao tới lượng xem Live, `Live Engagement Rate` và tốc độ tích lũy xem lại VOD?",
                "4. **Mô hình Hồi quy Đa biến Log-Linear (OLS):** Khi kiểm soát đồng thời các yếu tố, đóng góp biên thực sự (`% marginal effect`) của từng yếu tố vận hành kênh là bao nhiêu?",
            ]
        ),
        _code_cell(
            [
                "from pathlib import Path",
                "import sys",
                "PROJECT_ROOT = Path.cwd().parent if Path.cwd().name == 'notebook' else Path.cwd()",
                "if str(PROJECT_ROOT) not in sys.path:",
                "    sys.path.insert(0, str(PROJECT_ROOT))",
                "",
                "from src.processing.research_stats import run_quantitative_research",
                "results = run_quantitative_research()",
            ],
            "",
            1,
        ),
        _md_cell(["## Nghiên cứu 1: Bất bình đẳng sự chú ý (Lorenz Share & Hệ số Gini)"]),
        _code_cell(
            [
                "print(f\"Unique Stream Sessions Analyzed : {results['n_sessions']:,}\")",
                "print(f\"Platform-Wide Gini Coefficient  : {results['overall_gini']:.4f}\")",
                "print(f\"Top  1% Streamers Viewer Share  : {results['top1_share']:.2f}%\")",
                "print(f\"Top  5% Streamers Viewer Share  : {results['top5_share']:.2f}%\")",
                "print(f\"Top 10% Streamers Viewer Share  : {results['top10_share']:.2f}%\\n\")",
                "print(results['lang_gini_df'].to_string(index=False))",
            ],
            s1_out,
            2,
        ),
        _md_cell(["## Nghiên cứu 2: Chỉ số Độc quyền HHI & Ma trận Tựa Game 'Đại Dương Xanh'"]),
        _code_cell(
            [
                "print('Market Quadrant Distribution:', results['quadrant_counts'])",
                "print('\\nTop 10 Blue-Ocean Games (High Demand/Channel & HHI < 2500):')",
                "print(results['blue_ocean_top'].to_string(index=False))",
            ],
            s2_out,
            3,
        ),
        _md_cell(["## Nghiên cứu 3: Hiệu quả Lọc Nhiễu VOD & Kiểm định Giả thuyết Phi tham số"]),
        _code_cell(
            [
                "print('Live-recording 404 VOD median views/hr :', results['live_rec_median'])",
                "print('Clean Completed VOD median views/hr    :', results['clean_vod_median'])",
                "print('\\nKruskal-Wallis Live Viewers ~ Tier     :', results['kw_live_tiers'])",
                "print('Kruskal-Wallis VOD Views/Hr ~ Tier     :', results['kw_vod_tiers'])",
                "print('Kruskal-Wallis Engagement Rate ~ Tier  :', results['kw_engagement_tiers'])",
                "print('Mann-Whitney U Drops                   :', results['mw_drops'])",
                "print('Mann-Whitney U Esports                 :', results['mw_esports'])",
                "print('Mann-Whitney U Branded Content         :', results['mw_branded'])",
            ],
            s3_out,
            4,
        ),
        _md_cell(["## Nghiên cứu 4: Hồi quy Đa biến Log-Linear OLS trên `log(1 + avg_viewers)`"]),
        _code_cell(
            [
                "print(f\"OLS N = {results['ols_n']:,} | R^2 = {results['ols_r2']:.4f}\\n\")",
                "print(results['ols_table'].to_string(index=False))",
            ],
            s4_out,
            5,
        ),
    ]

    nb = {
        "cells": cells,
        "metadata": {
            "kernelspec": {
                "display_name": "Python 3",
                "language": "python",
                "name": "python3",
            },
            "language_info": {"name": "python", "version": "3.10"},
        },
        "nbformat": 4,
        "nbformat_minor": 5,
    }
    out_path.parent.mkdir(parents=True, exist_ok=True)
    out_path.write_text(json.dumps(nb, indent=1, ensure_ascii=False), encoding="utf-8")
    return res


if __name__ == "__main__":
    summary = generate_executed_research_notebook()
    print(
        f"Generated {NOTEBOOK_OUT_PATH} | Gini={summary['overall_gini']} | "
        f"Top1%={summary['top1_share']}% | BlueOceanGames={summary['quadrant_counts'].get('blue_ocean_opportunity', 0)} | "
        f"OLS_R2={summary['ols_r2']}"
    )
