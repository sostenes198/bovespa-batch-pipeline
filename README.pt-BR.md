**Português (Brasil)** | [English](README.md)

<img src="docs/assets/banner.pt-BR.png" alt="Pipeline batch da B3. Airflow, S3, Lambda, Glue e Athena." width="100%">

# Pipeline batch diário da B3

[![CI](https://github.com/sostenes198/bovespa-batch-pipeline/actions/workflows/ci.yml/badge.svg)](https://github.com/sostenes198/bovespa-batch-pipeline/actions/workflows/ci.yml)
![Python](https://img.shields.io/badge/python-3.12-blue)
![AWS](https://img.shields.io/badge/AWS-S3%20Glue%20Athena-FF9900)
![License](https://img.shields.io/badge/license-MIT-green)

Um caminho batch diário para cinco ações da B3. O Airflow, numa instância EC2, busca o pregão no Yahoo Finance, grava Parquet no S3, e um evento do S3 dispara um job do Glue passando por SQS e Lambda. O Athena lê a tabela refinada.

O repositório é o código do pipeline, os testes e o roteiro de execução. Os recursos na AWS foram criados pelo console. Não há Terraform.

Nasceu como o desafio da Fase 2 da Pós-Tech em Machine Learning Engineering da FIAP e depois foi limpo: a transformação tem teste de unidade, o endereço público do Airflow e as senhas que estavam no guia saíram, e os nomes de recurso que já existem na AWS ficaram como estão.

## O que a tabela refinada acrescenta

![Fechamento e média móvel de 3 pregões gerados pela transformação refinada](docs/assets/refined-sample.png)

As linhas acima são uma amostra sintética passando por `refine_quotes`, a mesma função que o job do Glue executa. Não é uma descarga de mercado. Para cada ticker a função acrescenta:

| Coluna | Regra |
|---|---|
| `media_movel_3d` | Média móvel de 3 pregões do fechamento. Os primeiros pregões usam o histórico que já existe. |
| `volume_medio_historico` | Volume médio daquele ticker nas linhas do lote. |
| `amplitude_valor` | Máxima menos mínima. |
| `ano`, `mes`, `dia` | Colunas de partição tiradas da data do pregão. |

Linhas com data que não dá para interpretar são descartadas. As colunas de origem são reconhecidas sem diferenciar maiúsculas, porque o Yahoo Finance manda `Open` e `Close` e o lago grava em minúsculas.

Gere a figura de novo com `python tools/render_sample_chart.py`. As linhas também estão em [docs/assets/refined-sample.csv](docs/assets/refined-sample.csv).

## Arquitetura

```mermaid
flowchart LR
    subgraph ingest [Ingestão]
        AF["Airflow na EC2<br/>22:00 UTC"]
        YF["Yahoo Finance"]
        RAW[("S3 raw/b3_stocks")]
    end
    subgraph trigger [Disparo]
        SQS["SQS"]
        LAM["Lambda<br/>concorrência reservada 1"]
    end
    subgraph process [Refino]
        GLUE["Job do Glue"]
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

## Decisões

- **A SQS fica entre o S3 e a Lambda.** Um pico de eventos de objeto criado espera na fila em vez de depender de uma invocação síncrona só.
- **A concorrência da Lambda é 1.** O job do Glue lê o prefixo `raw/b3_stocks/` inteiro, então um segundo disparo refaria o mesmo trabalho. Se o Glue responder que já existe uma execução, a mensagem é confirmada e não volta para a fila.
- **A conta das janelas é pandas dentro do job do Glue.** Um dia de cinco tickers não precisa de shuffle no Spark. O Spark continua lendo e gravando o Parquet e registrando a tabela. A função pandas é o que os testes executam.
- **`catchup` está desligado.** O id da DAG é `b3_stock_to_s3_raw_pipeline` e o agendamento é `0 22 * * *`. Um backfill sai da UI do Airflow de propósito, não ao despausar a DAG.
- **Nomes que já existiam não foram renomeados.** O bucket, o job do Glue e a role do IAM ainda usam a grafia original `challange-2-pipeline-batch-bovespa`. Renomear apontaria o código para recursos que não estão lá.
- **A stack não está descrita como código.** Recriar significa seguir [ec2/airflow/airflow.md](ec2/airflow/airflow.md) e as notas de catálogo em [s3/datalake.md](s3/datalake.md). O ARN da role vem de `GLUE_CRAWLER_ROLE_ARN`.

## Organização

```
pipeline/            Achatar o bruto, métricas refinadas, disparo SQS para o Glue
lambda/handler.py    Ponto de entrada na AWS. Empacote junto com o diretório pipeline.
glue/glue_etl.py     Job do Glue. Envie junto com o pacote pipeline em extra Python files.
ec2/airflow/         DAG e o roteiro da EC2
tools/               Gera o gráfico da amostra
tests/               Não precisa de conta AWS
```

## Rodar os testes

Python 3.11 ou mais novo.

```bash
pip install -e ".[dev]"
ruff check pipeline tests lambda tools
pytest
```

O CI no GitHub Actions faz o mesmo em Python 3.12.

## Rodar o pipeline

1. Crie o bucket e a role do Glue. Coloque o ARN da role em `GLUE_CRAWLER_ROLE_ARN` (veja `.env.example`). Os objetos brutos expiram em 15 dias, como está em `s3/datalake.md`.
2. Instale o Airflow na EC2 com [ec2/airflow/airflow.md](ec2/airflow/airflow.md). Abra SSH e a porta 8080 só para o seu IP. O endereço da UI é o Elastic IP que você alocar.
3. Aponte o `PYTHONPATH` para este repositório e a pasta de DAGs do Airflow para `ec2/airflow`. O arquivo da DAG importa `pipeline`.
4. Despause `b3_stock_to_s3_raw_pipeline`.
5. O upload em `raw/b3_stocks/` avisa a SQS, a Lambda inicia `challange-2-pipeline-batch-bovespa-glue-etl`, e o job grava `refined/b3_stocks/` particionado por `ano`, `mes`, `dia` e `codigo_acao`.

O zip da Lambda precisa do `handler.py` na raiz e do pacote `pipeline` ao lado. O job do Glue precisa de `glue/glue_etl.py` mais o mesmo pacote em `--extra-py-files`.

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

Se uma partição nova não aparecer, rode `MSCK REPAIR TABLE db_b3_stocks.tb_b3_stocks`.

## Licença

[MIT](LICENSE) © 2026 Sóstenes Gonçalves de Souza
