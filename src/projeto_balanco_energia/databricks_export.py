from pathlib import Path
from databricks.sdk import WorkspaceClient

w = WorkspaceClient(profile="data_balanco_energia")

LOCAL_DATA_DIR = Path(r"C:\Users\Pedro\Desktop\ESTUDOS\ANALISE_ENGENHARIA_DADOS\PROJETOS\PROJETO_BALANCO_ENERGIA\data\raw")
DATABRICKS_DATA_DIR = r"/Volumes/balanco_energia/raw/data_balanco_energia"

def upload_file(local_file: Path) -> None:

    # Caminho relativo ao diretório de origem
    relative_path = local_file.relative_to(LOCAL_DATA_DIR)

    # Caminho de destino no DataBricks
    remote_path = (
        f"{DATABRICKS_DATA_DIR}/{relative_path.as_posix()}"
    )

    # Criar diretórios remotos necessários
    # Utilizado rsplit para converter da direita pra esquerda a string em lista, no caso, abaixo, o resultado será uma lista com dois elementos:
    # ['/Volumes/balanco_energia/raw/data_balanco_energia', 'BALANCO_ENERGIA_SUBSISTEMA_2000.parquet'] 
    # E por fim, puxando o primeiro elemento dessa array "[0]" que é o próprio diretório
    remote_directory = remote_path.rsplit("/", 1)[0]

    w.files.create_directory(remote_directory)

    # Upload
    w.files.upload_from(
        remote_path,
        str(local_file),
        overwrite=True
    )

def upload_directory() -> None:

    files = [
        file 
        for file in LOCAL_DATA_DIR.rglob("*") 
        if file.is_file()
    ]

    for file in files:
        upload_file(file)

upload_directory()
