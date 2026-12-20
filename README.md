**English** | [Português (Brasil)](README.pt-BR.md)

<img src="docs/assets/banner.png" alt="B3 batch pipeline. Airflow, S3, Lambda, Glue and Athena." width="100%">

# B3 Daily Batch Pipeline

[![CI](https://github.com/sostenes198/bovespa-batch-pipeline/actions/workflows/ci.yml/badge.svg)](https://github.com/sostenes198/bovespa-batch-pipeline/actions/workflows/ci.yml)
![Python](https://img.shields.io/badge/python-3.12-blue)
![AWS](https://img.shields.io/badge/AWS-S3%20Glue%20Athena-FF9900)
![License](https://img.shields.io/badge/license-MIT-green)

A daily batch path for five B3 stocks. Airflow on an EC2 instance pulls the session from Yahoo Finance, writes Parquet to S3, and an S3 event starts a Glue job through SQS and Lambda. Athena reads the refined table.

The repository is the pipeline code, the tests, and the runbook. The AWS resources were created in the console. There is no Terraform.

Originally built as the Phase 2 challenge of the FIAP Pos-Tech in Machine Learning Engineering, then cleaned up: the transform is unit tested, the public Airflow address and the embedded passwords are gone, and the resource names that already exist in AWS were left as they are.

## What the refined table adds

![Close and 3-day moving average produced by the refined transform](docs/assets/refined-sample.png)

The lines above are a synthetic sample passed through `refine_quotes`, the same function the Glue job runs. They are not a market download. For each ticker the function adds:

| Column | Rule |
|---|---|
| `media_movel_3d` | Trailing 3-session average of the close. The first sessions use whatever history exists. |
| `volume_medio_historico` | Average volume of that ticker across the rows in the batch. |
| `amplitude_valor` | High minus low. |
| `ano`, `mes`, `dia` | Partition columns taken from the session date. |

Rows with a date that does not parse are dropped. Source columns are matched case-insensitively, because Yahoo Finance emits `Open` and `Close` and the lake stores them in lower case.

Regenerate the figure with `python tools/render_sample_chart.py`. The rows are also in [docs/assets/refined-sample.csv](docs/assets/refined-sample.csv).

## Architecture

```mermaid
flowchart LR
    subgraph ingest [Ingest]
        AF["Airflow on EC2<br/>22:00 UTC"]
        YF["Yahoo Finance"]
        RAW[("S3 raw/b3_stocks")]
    end
    subgraph trigger [Trigger]
        SQS["SQS"]
        LAM["Lambda<br/>reserved concurrency 1"]
    end
    subgraph process [Refine]
        GLUE["Glue job"]
        REF[("S3 refined/b3_stocks")]
        CAT["Glue Data Catalog"]
    end
    ATH["Athena"]
    AF --> YF --> AF
    AF --> RAW
    AF --> CRAWL["Glue Crawler<br/>db_b3_stocks_raw"]
    RAW --> SQS --> LAM --> GLUE
    GLUE --> REF
    GLUE --> CAT
    ATH --> REF
```

Tickers: `PETR4.SA`, `VALE3.SA`, `ITUB4.SA`, `BBDC4.SA`, `WEGE3.SA`.

## Decisions

- **SQS sits between S3 and Lambda.** A burst of object-created events waits in the queue instead of depending on a single synchronous invoke.
- **The Lambda concurrency is 1.** The Glue job reads the whole `raw/b3_stocks/` prefix, so a second start would redo the same work. If Glue answers that a run is already active, the message is acknowledged and not retried.
- **The window math is pandas inside the Glue job.** A day of five tickers does not need a Spark shuffle. Spark still reads and writes the Parquet and registers the table. The pandas function is what the tests run.
- **`catchup` is off.** The DAG id is `b3_stock_to_s3_raw_pipeline` and the schedule is `0 22 * * *`. A backfill is started from the Airflow UI on purpose, not by un-pausing the DAG.
- **Names that already exist were not renamed.** The bucket, the Glue job and the IAM role still use the original spelling `challange-2-pipeline-batch-bovespa`. Renaming them would point the code at resources that are not there.
- **The stack is not described as code.** Recreating it means following [ec2/airflow/airflow.md](ec2/airflow/airflow.md) and the catalog notes in [s3/datalake.md](s3/datalake.md). The role ARN comes from `GLUE_CRAWLER_ROLE_ARN`.

## Layout

```
pipeline/            Raw flatten, refined metrics, SQS-to-Glue trigger
lambda/handler.py    AWS entry point. Package it with the pipeline directory.
glue/glue_etl.py     Glue job. Ship it with the pipeline package as extra Python files.
ec2/airflow/         DAG and the EC2 setup notes
tools/               Renders the sample chart
tests/               No AWS account required
```

## Run the tests

Python 3.11 or newer.

```bash
pip install -e ".[dev]"
ruff check pipeline tests lambda tools
pytest
```

CI on GitHub Actions does the same on Python 3.12.

## Run the pipeline

1. Create the bucket and the Glue role. Put the role ARN in `GLUE_CRAWLER_ROLE_ARN` (see `.env.example`). The raw objects expire after 15 days, as noted in `s3/datalake.md`.
2. Install Airflow on the EC2 instance with [ec2/airflow/airflow.md](ec2/airflow/airflow.md). Open SSH and port 8080 to your own IP. The UI address is the Elastic IP you allocate.
3. Point `PYTHONPATH` at this repository and the Airflow DAG folder at `ec2/airflow`. The DAG file imports `pipeline`.
4. Unpause `b3_stock_to_s3_raw_pipeline`.
5. The upload to `raw/b3_stocks/` notifies SQS, the Lambda starts `challange-2-pipeline-batch-bovespa-glue-etl`, and the job writes `refined/b3_stocks/` partitioned by `ano`, `mes`, `dia` and `codigo_acao`.

The Lambda zip needs `handler.py` at the root and the `pipeline` package beside it. The Glue job needs `glue/glue_etl.py` plus the same package on `--extra-py-files`.

### Athena

```sql
SELECT * FROM db_b3_stocks_raw.tb_b3_stocks LIMIT 10;
```

```sql
SELECT codigo_acao, data, valor_fechamento, media_movel_3d, amplitude_valor
FROM db_b3_stocks.tb_b3_stocks
WHERE ano = '2024' AND mes = '01'
ORDER BY codigo_acao, data;
```

If a new partition does not show up, run `MSCK REPAIR TABLE db_b3_stocks.tb_b3_stocks`.

## License

[MIT](LICENSE) © 2026 Sóstenes Gonçalves de Souza
