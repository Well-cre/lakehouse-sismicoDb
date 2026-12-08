# lakehouse-sismicoDb

Pipeline medalhao Databricks para ingestao de terremotos das fontes USGS e EMSC.

## Databricks Declarative Automation Bundle

O bundle `lakehouse-sismicoDb` publica os notebooks deste repositorio e define o
job `lakehouse_sismico`, executado em compute serverless nesta ordem:

1. Bronze USGS
2. Bronze EMSC
3. Silver USGS
4. Silver EMSC
5. Gold

O ano da ingestao e `2025` por padrao. Para usar outro ano, altere a variavel
`ano` em `databricks.yml` ou passe `--var="ano=AAAA"` ao validar e fazer deploy.
O job nao tem agendamento automatico; ele e iniciado manualmente.

### Pre-requisitos

- Databricks CLI instalado (com suporte a `bundle`).
- Autenticacao configurada para o workspace Databricks.
- Compute serverless habilitado no workspace.
- Permissoes no Unity Catalog para criar e gravar no catalogo `sismos`, incluindo
  schemas, volumes e tabelas usados pelos notebooks.

Configure uma conexao (substitua pela URL do seu workspace):

```powershell
databricks auth login --host https://<workspace-url> --profile lakehouse-sismico
```

Valide e publique no ambiente de desenvolvimento:

```powershell
databricks bundle validate --target dev --profile lakehouse-sismico
databricks bundle deploy --target dev --profile lakehouse-sismico
databricks bundle run --target dev --profile lakehouse-sismico lakehouse_sismico
```

Para publicar no ambiente de producao, use `--target prod` nos comandos de
validacao e deploy. O bundle requer uma autenticacao configurada para o workspace
de destino.
