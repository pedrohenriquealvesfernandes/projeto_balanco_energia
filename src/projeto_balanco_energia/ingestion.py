import logging
import requests
import tempfile
import pyarrow.parquet as pq
from datetime import datetime, timezone
from pathlib import Path
from databricks.sdk import WorkspaceClient 
from botocore.exceptions import ClientError
from projeto_balanco_energia.config.credentials import s3_client, DATABRICKS_HOST, DATABRICKS_TOKEN, DATABRICKS_USERNAME, DATABRICKS_PASSWORD

w = WorkspaceClient(host=DATABRICKS_HOST, token=DATABRICKS_TOKEN, username=DATABRICKS_USERNAME, password=DATABRICKS_PASSWORD)

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s - %(levelname)s - %(message)s"
)

logger = logging.getLogger(__name__)

BUCKET_NAME = "balanco-energia"
BASE_URL = "https://ons-aws-prod-opendata.s3.amazonaws.com/dataset/balanco_energia_subsistema_ho/"
START_YEAR = 2000
END_YEAR = 2026


def ingest_year(year: int) -> None:
    filename = f"BALANCO_ENERGIA_SUBSISTEMA_{year}.parquet"

    source_url = f"{BASE_URL}{filename}"

    s3_key = (
        f"raw/ons/{filename}"
    )

    logger.info("Iniciando ingestão do ano %s", year)

    # 1. Consulta de arquivos na origem
    response = requests.head(
        source_url,
        timeout=30,
        allow_redirects=True
    )

    if response.status_code == 404:
        logger.warning("Arquivo não encontrado: %s", year)
        return

    # Dentro do dicionário que é gerado pelo método "headers",
    # buscado pelo valor da chave "Etag" que é alterado sempre que há alguma modificação no arquivo
    source_etag = response.headers.get("ETag", "").strip('"')
    source_last_modified = response.headers.get("Last-Modified", "")

    if not source_etag:
        raise ValueError(f'Etag não encontrado para o ano {year}')

    # 2. Verificar se o arquivo já existe no S3
    try:
        existing_object = s3_client.head_object(
            Bucket=BUCKET_NAME,
            Key=s3_key
        )

        stored_etag = existing_object.get(
            "Metadata", {}
        ).get("source_etag")

        if source_etag == stored_etag:
            logger.info(
                "Ano %s sem alterações. Ignorando", year
            )
            return
    except s3_client.exceptions.ClientError as error:

        status = error.response["ResponseMetadata"]["HTTPStatusCode"]

        if status != 404:
            raise

    # 3. Download temporário
    with tempfile.TemporaryDirectory() as temp_dir:

        local_path = Path(temp_dir) / filename

        with requests.get(
            source_url,
            stream=True,
            timeout=(30, 100)
        ) as download:

            download.raise_for_status()

            with local_path.open("wb") as file:
                for chunk in download.iter_content(
                    chunk_size=1024 * 1024
                ):
                    if chunk:
                        file.write(chunk)

        # Verificar se o arquivo existe
        if not local_path.exists():
            raise FileNotFoundError(
                f"Arquivo não encontrado: {local_path}"
            )

        # Verificar tamanho
        if local_path.stat().st_size == 0:
            raise ValueError("Arquivo baixado está vazio.")

        # Verificar existência
        if not local_path.is_file():
            raise FileNotFoundError(
                f"Arquivo não encontrado: {local_path}"
            )

        logger.info("Arquivo baixado: %s", local_path)

        # 4. Validar estrutura Parquet
        with pq.ParquetFile(local_path) as parquet_file:

            num_rows = parquet_file.metadata.num_rows

            logger.info(
                "Arquivo validado: %s linhas",
                num_rows
            )

        # 5. Upload para S3
        s3_client.upload_file(
            str(local_path),
            BUCKET_NAME,
            s3_key,
            ExtraArgs={
                "Metadata": {
                    "source_etag": source_etag,
                    "source_last_modified": source_last_modified,
                    "ingested_at": datetime.now(timezone.utc).isoformat()
                }
            }
        )

    logger.info(
        "Ano %s enviado com sucesso para S3.", year
    )

    # 6. Upload da S3 -> LOCAL -> DATABRICKS

    # Criação da pasta data(caso ela não exista) e criação da pasta raw(caso ela não exista) dentro da pasta data
    data_path = Path('../../data')
    data_raw_path = Path(data_path / 'raw')
    if not data_path.exists():
        data_path.mkdir()
        if not data_raw_path.exists():
            data_raw_path.mkdir()

    try:
        # Verificando se a pasta data e a pasta raw(que está dentro da pasta data) existem localmente
        if data_path.exists() and data_raw_path.exists():
            # Verificando se o arquivo parquet do ano em questão existe na pasta data/raw
            if (data_raw_path / filename).exists():
                logger.info(f"Arquivo {filename} já existente na {data_raw_path}")
                return
            
        # Baixando os arquivos que estão no bucket s3 pra dentro da pasta data/raw  
        s3_client.download_file(Bucket=BUCKET_NAME, Key=s3_key, Filename=f'{data_raw_path}/{filename}')
        logger.info(f"Arquivo {filename} baixado e salvo na pasta: {data_raw_path}")
        return True
    except ClientError as e:
        error_code = e.response['Error']['Code']
        if error_code == '404':
            raise FileNotFoundError(f"Objeto não encontrado: {s3_key}")
        elif error_code == 'AccessDenied':
            raise PermissionError(f'Acess Denied: {s3_key}')
        else:
            raise ValueError(f"AWS error: {s3_key}")    


def run_historical_ingestion():
    for year in range(START_YEAR, END_YEAR + 1):
        try:
            ingest_year(year)
        except Exception:
            logger.exception(
                "Falha na ingestão do ano %s",
                year
            )

if __name__ == "__main__":
    run_historical_ingestion()

