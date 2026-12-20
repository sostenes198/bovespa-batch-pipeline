import pandas as pd

from pipeline.refine import refine_quotes


def raw_quotes():
    return pd.DataFrame(
        {
            "ticker": ["PETR4.SA", "PETR4.SA", "PETR4.SA", "VALE3.SA", "PETR4.SA"],
            "open": [10, 12, 11, 20, 13],
            "high": [11, 13, 12, 22, 14],
            "low": [9, 11, 10, 19, 12],
            "close": [10, 12, 11, 21, 13],
            "volume": [100, 200, 300, 50, 400],
            "reference_date": ["2024-01-02", "2024-01-03", "2024-01-04", "2024-01-02", "not-a-date"],
        }
    )


def test_computes_window_metrics_and_drops_bad_dates():
    refined = refine_quotes(raw_quotes())
    petr = refined[refined["codigo_acao"] == "PETR4.SA"].sort_values("data")
    vale = refined[refined["codigo_acao"] == "VALE3.SA"]

    assert len(refined) == 4
    assert list(petr["media_movel_3d"].round(2)) == [10.0, 11.0, 11.0]
    assert list(petr["volume_medio_historico"]) == [200.0, 200.0, 200.0]
    assert list(petr["amplitude_valor"]) == [2, 2, 2]
    assert list(petr["ano"]) == ["2024", "2024", "2024"]
    assert list(petr["mes"]) == ["01", "01", "01"]
    assert list(vale["volume_medio_historico"]) == [50.0]


def test_accepts_uppercase_source_columns():
    frame = raw_quotes().rename(columns=str.upper).iloc[:1]
    refined = refine_quotes(frame)
    assert refined.loc[0, "codigo_acao"] == "PETR4.SA"
    assert refined.loc[0, "valor_fechamento"] == 10
