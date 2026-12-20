"""Turn a yfinance download into the raw-lake table."""

import pandas as pd


def transform_data(df_raw, execution_date: str):
    """Flatten a yfinance frame and stamp the partition date.

    Returns None when the download is empty (weekend or holiday).
    Column names are lowercased so the refined job can rely on them.
    """
    if df_raw is None or df_raw.empty:
        return None

    frame = df_raw.copy()
    if isinstance(frame.columns, pd.MultiIndex):
        frame = frame.stack(level=0, future_stack=True).reset_index()
    else:
        frame = frame.reset_index()

    if "level_1" in frame.columns:
        frame = frame.rename(columns={"level_1": "ticker"})
    frame.columns = [str(column).strip().lower() for column in frame.columns]
    if "date" in frame.columns:
        frame = frame.drop(columns=["date"])
    frame["reference_date"] = execution_date
    return frame.reset_index(drop=True)
