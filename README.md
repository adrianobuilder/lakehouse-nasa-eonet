# Lakehouse NASA EONET

Projeto final de engenharia de dados no Databricks Free Edition. O pipeline transforma o catálogo público da NASA EONET em duas tabelas para monitoramento ambiental. Uma mostra a frequência mensal de incêndios florestais e tempestades severas. A outra mede o tempo entre a primeira observação e o encerramento registrado. O recorte inicial é 2025.

[Rodar no Databricks](#rodar-no-databricks) · [Testar localmente](#testar-localmente) · [Consultar os resultados](#consultar-os-resultados) · [Evidências e requisitos do curso](docs/validacao.md)

## Perguntas

1. Em quais meses se concentra a primeira observação disponível de cada categoria no recorte de 2025?
2. Quantos eventos têm encerramento registrado e qual é a mediana do tempo entre a primeira observação e o encerramento, por categoria?

A análise cobre o catálogo curado pela NASA e pelas fontes indicadas em cada evento. As datas e geometrias representam registros de acompanhamento e podem ser aproximações da extensão do evento. [Documentação da API](https://eonet.gsfc.nasa.gov/docs/v3) · [Curadoria e limitações da NASA](https://eonet.gsfc.nasa.gov/what-is-eonet)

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

### 1. Preparar o ambiente

- Uma conta com acesso a um workspace do [Databricks Free Edition](https://www.databricks.com/learn/free-edition) e permissão para criar Jobs Serverless e os objetos do pipeline no Unity Catalog.
- [Git](https://git-scm.com/downloads) e Databricks CLI **1.0.0 ou superior**. Para os testes locais, use [Python 3.12](https://www.python.org/downloads/).
- A API pública NASA EONET aceita consultas sem chave. O terminal usa OAuth para autenticar no Databricks.

No Windows, abra o PowerShell e instale a CLI. Depois, reabra o terminal.

```powershell
winget install Databricks.DatabricksCLI
```

No macOS, com Homebrew, instale a CLI pelo tap oficial.

```sh
brew install databricks/tap/databricks
```

Confirme as versões no terminal. Para instalar no Linux ou atualizar uma versão instalada, siga o guia oficial. [Instalação da CLI](https://docs.databricks.com/aws/en/dev-tools/cli/install)

```sh
git --version
databricks --version
```

### 2. Clonar o repositório

No terminal, entre na pasta onde quer guardar o projeto. Clone a `main` e execute as próximas etapas na raiz do clone, onde está o `databricks.yml`.

```sh
git clone --branch main https://github.com/adrianobuilder/lakehouse-nasa-eonet.git
cd lakehouse-nasa-eonet
```

### 3. Autenticar no workspace

Abra o seu workspace no navegador e copie apenas o endereço base, sem o caminho das páginas. Substitua `https://seu-workspace.cloud.databricks.com` no primeiro comando. Conclua o login no navegador e confira se o segundo comando mostra a sua conta. O perfil `eonet` fica em `~/.databrickscfg`. [Autenticação pela CLI](https://docs.databricks.com/aws/en/dev-tools/cli/authentication#oauth-user-to-machine-u2m-authentication)

```sh
databricks auth login --host https://seu-workspace.cloud.databricks.com --profile eonet
databricks current-user me -p eonet
```

### 4. Validar e implantar o bundle

O target `dev` cria ou atualiza o Job Serverless no seu workspace. A validação estrita confere a configuração e os caminhos. O catálogo padrão é `eonet_dev`.

```sh
databricks bundle validate --strict -t dev -p eonet
databricks bundle deploy -t dev -p eonet
```

Se você só puder usar um catálogo existente, selecione-o no **Catalog Explorer**. Use o nome real no lugar de `meu_catalogo` e acrescente `--var "catalog=meu_catalogo"` ao `validate`, ao `deploy` e aos dois comandos `run`. O catálogo escolhido precisa permitir a criação dos schemas, volumes e tabelas do projeto.

### 5. Executar a carga e repetir o lote

O primeiro comando preenche as janelas ausentes de 2025 e executa Bronze, Silver e Gold. O segundo reutiliza a mesma landing. Mantenha o catálogo, as datas e os arquivos entre as duas execuções.

```sh
databricks bundle run eonet_pipeline -t dev -p eonet --params "inicio=2025-01-01,fim=2025-12-31,extrair=incremental"
databricks bundle run eonet_pipeline -t dev -p eonet --params "inicio=2025-01-01,fim=2025-12-31,extrair=nao"
```

### 6. Conferir a execução no workspace

No Databricks, abra **Jobs & Pipelines**, encontre o Job pelo nome `lakehouse-nasa-eonet` e selecione **Runs**. Abra a segunda execução e confira as cinco tarefas. Nas duas Bronze, espere `janelas_consultadas = 0` e `arquivos_novos = 0`. Na Silver, espere `bronze_registros = 0` e `merge.num_affected_rows = 0`. Abra a tarefa Gold para conferir a reconciliação com a Silver. [Consultas das tabelas Gold](#consultar-os-resultados)

### Modos de extração e recuperação

| `extrair` | Comportamento |
| --- | --- |
| `incremental` (padrão) | Consulta as janelas ausentes e as que alcançam o mês corrente em UTC. Ignora meses que ainda não começaram. Um recorte histórico completo aciona zero chamadas. |
| `sim` | Reconsulta o recorte solicitado. Use, por exemplo, `inicio=2025-09-01,fim=2025-09-30,extrair=sim` para checar uma revisão de setembro. |
| `nao` | Confere a existência das janelas na landing e processa arquivos pendentes. Use com o mesmo catálogo e recorte para testar a repetição. |

A landing grava um novo snapshot apenas quando o JSON difere do mais recente da mesma categoria e janela. Mantenha datas de janela estáveis entre execuções. Depois de uma revisão limitada a um mês, execute novamente o recorte anual com `extrair=nao` para republicar a Gold anual. Alterar o catálogo exige validar e fazer deploy com `--var catalog=nome_do_catalogo`.

**Migração e retomada.** Em um catálogo existente, o provisionamento habilita o Change Data Feed nas tabelas Bronze. A primeira Silver após a mudança lê o estado atual uma única vez e reaproveita a tabela de eventos. Se o Job falhar antes de salvar o progresso, repita o run para que o `MERGE` reaplique o intervalo com segurança. Se a janela do Change Data Feed tiver expirado ou uma tabela tiver sido recriada, confira os objetos e reconstrua em um catálogo separado antes de trocar o ambiente usado pelo Job.

## Consultar os resultados

No workspace, abra **SQL Editor**, selecione o compute disponível e rode as consultas abaixo. Você também pode abrir as tabelas pelo **Catalog Explorer**, em **eonet_dev → gold**. Se usou outro catálogo, substitua `eonet_dev` pelo nome escolhido.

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

## Testar localmente

Na raiz do clone, com Python 3.12, verifique a sintaxe, rode os testes unitários e, se quiser testar a API, consulte a amostra de janeiro de 2025. O extrator usa a biblioteca padrão do Python e imprime a contagem e o caminho em `data/landing/`, ignorado pelo Git.

```sh
python -m compileall -q notebooks src tests
python -m unittest discover -s tests -v
python -m src.eonet --categoria wildfires --inicio 2025-01-01 --fim 2025-01-31
```

O GitHub Actions também roda o teste de integração da Silver com Spark e Delta Lake. Para executá-lo em uma máquina com Java 17 e um ambiente virtual Python 3.12 ativo, instale as dependências abaixo. A primeira execução também baixa os componentes Delta do Maven.

```sh
python -m pip install pyspark==4.0.1 delta-spark==4.0.0
python tests/integration_silver.py
```

## Colaboração e segurança

O trabalho entra em `dev` com commits por etapa. A versão estável é promovida a `main` por pull request. No Databricks, use um Git folder apontado para este repositório para revisar o código versionado. A branch Git `dev` organiza o código e o target do bundle `dev` isola o deploy.

O GitHub Actions roda testes locais e Gitleaks, com acesso de leitura ao repositório. O JSON bruto e arquivos de configuração locais ficam fora do Git. Mantenha senhas, tokens e chaves nos mecanismos de autenticação da plataforma. Antes de publicar, revise os arquivos rastreados, o histórico e qualquer evidência anexada.

## Resultados verificados

Na entrega original, o Job registrou **4.149** ocorrências em 24 respostas. A Silver consolidou **4.135** IDs após contar 14 ocorrências repetidas. Na repetição com `extrair=nao`, a Bronze registrou zero arquivos novos e o `MERGE` afetou **zero linhas**. As duas Gold preservaram o mesmo total da Silver para cada categoria. [Evidências e conferências da entrega](docs/validacao.md)
