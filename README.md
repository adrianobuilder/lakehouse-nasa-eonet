# Lakehouse NASA EONET

Projeto final de engenharia de dados no Databricks Free Edition. O pipeline transforma o catálogo público da NASA EONET em duas tabelas para monitoramento ambiental. Uma mostra a frequência mensal de incêndios florestais e tempestades severas. A outra mede o tempo entre a primeira observação e o encerramento registrado. O recorte inicial é 2025.

[Rodar no Databricks](#rodar-no-databricks) · [Consultar os resultados](#consultar-os-resultados) · [Evidências e requisitos do curso](docs/validacao.md)

## Perguntas

1. Em quais meses se concentra a primeira observação disponível de cada categoria no recorte de 2025?
2. Quantos eventos têm encerramento registrado e qual é a mediana do tempo entre a primeira observação e o encerramento, por categoria?

A análise cobre o catálogo curado pela NASA e pelas fontes indicadas em cada evento. As datas e geometrias representam registros de acompanhamento e podem ser aproximações da extensão do evento. [Documentação da API](https://eonet.gsfc.nasa.gov/docs/v3) · [Curadoria e limitações da NASA](https://eonet.gsfc.nasa.gov/what-is-eonet)

## Clonar e testar localmente

Com Git e Python 3.12, clone a versão estável, rode os testes e consulte uma amostra de janeiro de 2025. O extrator usa a biblioteca padrão do Python. Essa amostra roda no seu computador e grava em `data/landing/`, ignorada pelo Git. A API aceita consultas sem chave.

```sh
git clone --branch main https://github.com/adrianobuilder/lakehouse-nasa-eonet.git
cd lakehouse-nasa-eonet
python -m unittest discover -s tests -v
python -m src.eonet --categoria wildfires --inicio 2025-01-01 --fim 2025-01-31
```

O extrator divide o período em janelas mensais inclusivas e consulta os estados aberto e encerrado. Para cada resposta, confere o array `events`, preserva o JSON original e imprime a contagem e o caminho do arquivo. A categoria e as datas organizam a landing. O nome do arquivo registra a hora da coleta UTC e identifica o snapshot em futuras reexecuções.

## Diagnóstico da coleta inicial

Em 04/12/2026, a coleta local de todo o ano de 2025 completou 12 janelas por categoria, com aproximadamente 3,3 MB de JSON bruto.

| Categoria | Registros recebidos | IDs distintos |
| --- | ---: | ---: |
| Incêndios florestais | 4.038 | 4.038 |
| Tempestades severas | 111 | 97 |

As 14 ocorrências repetidas de IDs de tempestades entre as janelas mostram por que a Silver prepara uma linha por evento antes do `MERGE`. A Silver sinaliza os 85 incêndios com encerramento registrado antes da primeira observação e mantém esses registros nas contagens. A Gold de duração usa apenas intervalos válidos. Esses valores descrevem a coleta local e podem mudar em novas consultas.

## Arquitetura e tabelas

```mermaid
flowchart LR
    api["NASA EONET"] --> landing["Landing · JSON original"]
    provisionamento["Provisionamento"] --> incendios
    provisionamento --> tempestades
    landing --> incendios["Bronze · incêndios"]
    landing --> tempestades["Bronze · tempestades"]
    incendios -->|Change Data Feed| silver["Silver · eventos por ID"]
    tempestades -->|Change Data Feed| silver
    silver --> mensal["Gold · eventos por mês"]
    silver --> duracao["Gold · encerramentos por categoria"]
```

| Notebook Databricks | Entrada e saída |
| --- | --- |
| [00_provisionamento](notebooks/00_provisionamento.py) | Catálogo, schemas, volumes e tabelas Bronze com Change Data Feed. |
| [01_bronze](notebooks/01_bronze.py) | API → volume `bronze.landing` → `bronze.wildfires_raw` e `bronze.severestorms_raw`. Cada tabela tem uma linha por resposta. O Auto Loader controla arquivos processados com um checkpoint por categoria. |
| [02_silver](notebooks/02_silver.py) | Mudanças da Bronze → `silver.eventos`. `silver.progresso_bronze` registra a última versão aplicada por origem. As funções de qualidade e seleção de versão ficam em `src/silver.py`. |
| [03_gold](notebooks/03_gold.py) | Silver → `gold.eventos_por_mes` e `gold.encerramentos_por_categoria`, com comentários e reconciliação das contagens. |

As duas tarefas Bronze reutilizam o mesmo notebook e podem rodar em paralelo depois do provisionamento. A Silver depende das duas Bronze e a Gold depende da Silver. O Job usa Serverless `STANDARD` porque é uma carga batch pequena sem exigência de inicialização imediata. O limite é de uma execução concorrente. [Modos Serverless](https://docs.databricks.com/aws/en/compute/serverless/performance-modes)

## Contrato Silver e regras de qualidade

- **Chave e versão.** O grão é um evento por ID da NASA EONET. Como a resposta não fornece um horário de revisão do registro, a versão é a coleta em UTC no nome do snapshot. Um hash dos campos normalizados detecta conflitos de conteúdo para o mesmo ID e horário.
- **Deduplicação.** A Silver seleciona uma versão por ID no lote, com desempate pelo arquivo de origem, e aplica `MERGE` por ID. A coleta mais recente avança a versão mesmo quando o hash é igual, para que uma coleta atrasada jamais sobrescreva essa versão.
- **Progresso.** A primeira execução ou migração lê uma versão fixa de cada Bronze e registra as posições. Depois, cada leitura usa apenas os inserts do Change Data Feed posteriores às posições registradas. O progresso avança após o `MERGE` e as conferências. [Change Data Feed](https://docs.databricks.com/aws/en/delta/delta-change-data-feed)
- **Qualidade.** IDs ausentes, eventos sem observação válida e eventos sem categoria são rejeitados. Um encerramento malformado ou anterior à primeira observação é sinalizado. O evento continua na contagem e fica fora do cálculo de duração. Cada regra informa sua contagem na saída do Job. As contagens por regra podem se sobrepor.
- **Escopo Gold.** Considere a primeira observação dentro do recorte em UTC. O evento entra uma vez em cada categoria válida que lhe foi atribuída. A duração é a diferença em dias entre a primeira observação do recorte e o encerramento informado, calculada somente para intervalos válidos. Um encerramento posterior ao fim do recorte pode entrar porque a janela seleciona observações.

## Rodar no Databricks

Use um workspace Databricks Free Edition com acesso Serverless, permissão para criar catálogo no Unity Catalog e Databricks CLI ≥ 1.0. A API EONET foi acessada sem chave a partir do Job. Use um catálogo próprio por ambiente. O target do bundle `dev` usa `eonet_dev` por padrão. [Instalar a CLI](https://docs.databricks.com/aws/en/dev-tools/cli/install)

Na raiz de um clone, autentique o seu ambiente e valide o bundle. Substitua o host de exemplo pelo endereço do seu workspace. Esse valor fica no perfil local.

```sh
databricks auth login --host https://seu-workspace.cloud.databricks.com --profile eonet
databricks bundle validate --strict -t dev -p eonet
databricks bundle deploy -t dev -p eonet
databricks bundle run eonet_pipeline -t dev -p eonet --params "inicio=2025-01-01,fim=2025-12-31,extrair=incremental"
databricks bundle run eonet_pipeline -t dev -p eonet --params "inicio=2025-01-01,fim=2025-12-31,extrair=nao"
```

O padrão `extrair=incremental` consulta janelas ausentes e as do mês corrente em UTC. Use `extrair=sim` com um recorte específico para revisar meses antigos. Um snapshot novo só é gravado quando o JSON difere do mais recente da mesma janela. O modo `extrair=nao` usa a landing existente, preserva os checkpoints e permite repetir o lote sem chamadas à API. Depois de revisar apenas um mês, rode o recorte anual com `extrair=nao` para voltar a publicar a Gold anual.

Se o workspace só permitir um catálogo existente, acrescente `--var "catalog=meu_catalogo"` ao `validate`, `deploy` e `run`. Use um catálogo onde você possa criar os schemas, volumes e tabelas do projeto. O parâmetro por tarefa `categoria` seleciona a tabela, o caminho e o checkpoint.

Na primeira execução em um catálogo existente, o provisionamento habilita o Change Data Feed e a Silver lê o estado atual das duas Bronze uma vez. Se uma tarefa falhar antes do avanço do progresso, repita a execução com o mesmo recorte. Para recuperar uma tabela recriada ou histórico expirado, valide a reconstrução em outro catálogo antes de trocar o destino do Job.

## Consultar os resultados

No Databricks, abra **Jobs & Pipelines** e selecione `lakehouse-nasa-eonet`, com o prefixo do target de desenvolvimento. Em **Runs**, confira as cinco tarefas e suas saídas. Na repetição, as Bronze devem exibir `arquivos_novos = 0`. A Silver deve exibir `bronze_registros = 0` e `merge.num_affected_rows = 0`.

No editor SQL do workspace, consulte a Gold. Se você configurou outro catálogo, substitua `eonet_dev` pelo nome usado no deploy.

```sql
SELECT categoria, mes, eventos
FROM eonet_dev.gold.eventos_por_mes
ORDER BY categoria, mes;

SELECT categoria, eventos, com_encerramento, sem_encerramento,
       com_duracao_valida, mediana_dias
FROM eonet_dev.gold.encerramentos_por_categoria
ORDER BY categoria;
```

A carga validada de 2025 produziu **4.038 incêndios** e **97 tempestades severas** na Gold. Os picos de primeiras observações foram **dezembro para incêndios (655)** e **outubro para tempestades (15)**. A mediana até o encerramento, entre os eventos com duração válida, foi de **4,21 dias** para incêndios e **8,25 dias** para tempestades. Cada tabela mostra o último recorte executado. Uma nova extração pode trazer revisões do catálogo. [Conferência entre as camadas e regras de qualidade](docs/validacao.md)

## Colaboração e segurança

O trabalho entra em `dev` com commits por etapa. A versão estável é promovida a `main` por pull request. No Databricks, use um Git folder apontado para este repositório para revisar o código versionado. A branch Git `dev` organiza o código e o target do bundle `dev` isola o deploy.

O GitHub Actions roda testes locais e Gitleaks, com acesso de leitura ao repositório. O JSON bruto e arquivos de configuração locais ficam fora do Git. Mantenha senhas, tokens e chaves nos mecanismos de autenticação da plataforma. Antes de publicar, revise os arquivos rastreados, o histórico e qualquer evidência anexada.

## Resultados verificados

Na entrega original, o Job Serverless completou as quatro tarefas na carga de 2025. A Bronze registrou **4.149** ocorrências em 24 respostas. A Silver consolidou **4.135** IDs após contar 14 ocorrências repetidas. Na repetição com `extrair=nao`, a Bronze registrou zero arquivos novos e o `MERGE` afetou **zero linhas**. As duas Gold preservaram o mesmo total da Silver para cada categoria. [Evidências e conferências](docs/validacao.md)
