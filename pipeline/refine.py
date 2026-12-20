"""Refined metrics for the daily B3 quote table.

The Glue job reads raw Parquet with Spark, then calls this function. The batch
is a handful of tickers, so the window math is pandas and can be tested without
a cluster. The rules match the original Spark windows: a 3-row trailing average
of the close, the historical average volume of the ticker, and the daily range.
"""

import pandas as pd

RENAME = {
    "ticker": "codigo_acao",
    "open": "valor_abertura",
    "high": "valor_maximo",
    "low": "valor_minimo",
    "close": "valor_fechamento",
    "volume": "volume_negociado",
}


def refine_quotes(df: pd.DataFrame) -> pd.DataFrame:
    frame = df.copy()
    frame.columns = [str(column).strip().lower() for column in frame.columns]
    frame = frame.rename(columns=RENAME)

    frame["data"] = pd.to_datetime(frame["reference_date"], errors="coerce")
    frame = frame.dropna(subset=["data"]).sort_values(["codigo_acao", "data"])

    grouped_close = frame.groupby("codigo_acao")["valor_fechamento"]
    frame["media_movel_3d"] = grouped_close.transform(lambda series: series.rolling(3, min_periods=1).mean())
    frame["volume_medio_historico"] = frame.groupby("codigo_acao")["volume_negociado"].transform("mean")
    frame["amplitude_valor"] = frame["valor_maximo"] - frame["valor_minimo"]
    frame["ano"] = frame["data"].dt.strftime("%Y")
    frame["mes"] = frame["data"].dt.strftime("%m")
    frame["dia"] = frame["data"].dt.strftime("%d")
    frame["data"] = frame["data"].dt.date
    return frame.reset_index(drop=True)
