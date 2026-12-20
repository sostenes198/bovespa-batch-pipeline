import pandas as pd

from pipeline.raw import transform_data


def yfinance_frame():
    columns = pd.MultiIndex.from_product(
        [["PETR4.SA", "VALE3.SA"], ["Open", "High", "Low", "Close", "Volume"]]
    )
    frame = pd.DataFrame(
        [[10, 11, 9, 10.5, 1000, 20, 21, 19, 20.5, 2000]],
        index=pd.to_datetime(["2024-01-02"]),
        columns=columns,
    )
    frame.index.name = "Date"
    return frame


def test_empty_download_is_skipped():
    assert transform_data(pd.DataFrame(), "2024-01-06") is None


def test_flattens_tickers_and_stamps_the_partition_date():
    cleaned = transform_data(yfinance_frame(), "2024-01-02")
    assert list(cleaned["ticker"]) == ["PETR4.SA", "VALE3.SA"]
    assert set(cleaned["reference_date"]) == {"2024-01-02"}
    assert "date" not in cleaned.columns
    assert cleaned.loc[0, "close"] == 10.5
    assert cleaned.loc[0, "volume"] == 1000
