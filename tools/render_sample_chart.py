"""Render the refined moving average from a small raw sample. No AWS calls."""

import sys
from pathlib import Path

import matplotlib

matplotlib.use("Agg")
import matplotlib.pyplot as plt
import pandas as pd

ROOT = Path(__file__).resolve().parents[1]
if str(ROOT) not in sys.path:
    sys.path.insert(0, str(ROOT))

from pipeline.refine import refine_quotes

OUT = ROOT / "docs" / "assets"


def sample():
    dates = pd.bdate_range("2024-01-02", periods=12)
    petr = [38.2, 38.6, 37.9, 38.4, 39.1, 39.0, 39.8, 40.2, 39.6, 40.4, 40.9, 41.1]
    vale = [68.0, 67.4, 67.9, 68.8, 69.2, 68.6, 69.5, 70.1, 69.4, 70.0, 70.6, 71.0]
    rows = []
    for ticker, closes in (("PETR4.SA", petr), ("VALE3.SA", vale)):
        for day, close in zip(dates, closes):
            rows.append(
                {
                    "ticker": ticker,
                    "open": close - 0.4,
                    "high": close + 0.6,
                    "low": close - 0.7,
                    "close": close,
                    "volume": 1_000_000,
                    "reference_date": day.strftime("%Y-%m-%d"),
                }
            )
    return pd.DataFrame(rows)


def main():
    refined = refine_quotes(sample())
    OUT.mkdir(parents=True, exist_ok=True)
    refined.to_csv(OUT / "refined-sample.csv", index=False)

    fig, ax = plt.subplots(figsize=(9.6, 4.4))
    for ticker, color in (("PETR4.SA", "#4C72B0"), ("VALE3.SA", "#C44E52")):
        part = refined[refined["codigo_acao"] == ticker]
        ax.plot(part["data"], part["valor_fechamento"], color=color, linewidth=1.6, label=f"{ticker} close")
        ax.plot(
            part["data"],
            part["media_movel_3d"],
            color=color,
            linewidth=1.6,
            linestyle="--",
            label=f"{ticker} 3-day average",
        )
    ax.set_title("Refined sample — close and 3-day moving average")
    ax.set_ylabel("BRL")
    ax.legend(ncol=2, frameon=False, fontsize=8)
    fig.autofmt_xdate()
    fig.tight_layout()
    fig.savefig(OUT / "refined-sample.png", dpi=140)
    print(OUT / "refined-sample.png")


if __name__ == "__main__":
    main()
