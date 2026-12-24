# Recebimentos no Databricks

Exemplo de consulta: CSV → Bronze → Silver → Gold → Dashboard.

## Como rodar

No Databricks, importe os arquivos de `notebooks/` (Workspace > Import).

1. `01_Start`: cria o schema e o volume.
2. Suba os 2 CSVs de `dados/` no volume `/Volumes/workspace/exercicio_recebimento/arquivos_brutos`.
3. `2_Verificacao`: confere os arquivos e o encoding.
4. `3_Bronze`: grava o dado bruto, com arquivo de origem e data da carga.
5. `4_Silver`: limpa, converte tipos, remove duplicados e separa os rejeitados.
6. `5_Gold`: resumos por mês, fornecedor e produto.
7. Importe o arquivo de `dashboard/`.

## Se o catálogo não for `workspace`

Troque a variável `catalogo` em cada notebook e o caminho do volume do passo 2.
No dashboard, o nome `workspace` está fixo nas fontes de dados e precisa ser trocado também.
