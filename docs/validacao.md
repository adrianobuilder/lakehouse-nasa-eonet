# Evidências do projeto final

**Fonte e recorte.** API pública NASA EONET v3. Eventos observados em 2025 nas categorias `wildfires` e `severeStorms`, com os estados aberto e encerrado. As perguntas da Gold cobrem a frequência mensal e o tempo até o encerramento registrado. [Contrato da API](https://eonet.gsfc.nasa.gov/docs/v3)

As contagens e os IDs de execução desta página são da entrega original. O Job atual acrescenta provisionamento dedicado, extração seletiva e leitura incremental na Silver. [Código da entrega original](https://github.com/adrianobuilder/lakehouse-nasa-eonet/tree/0d14d814ee8a4512f8c2822fa1616d8e81250ef9)

## API, landing e Bronze

O Job buscou uma resposta original por mês e por categoria, sem limite de amostragem. Cada linha da tabela representa uma resposta. A contagem é o tamanho de `events` no JSON recebido, conferida nos bytes do arquivo e na linha correspondente da Bronze.

| Mês de 2025 | Incêndios | Tempestades |
| --- | ---: | ---: |
| Janeiro | 302 | 5 |
| Fevereiro | 192 | 12 |
| Março | 326 | 7 |
| Abril | 248 | 4 |
| Maio | 339 | 2 |
| Junho | 260 | 9 |
| Julho | 446 | 14 |
| Agosto | 583 | 15 |
| Setembro | 318 | 14 |
| Outubro | 66 | 18 |
| Novembro | 303 | 6 |
| Dezembro | 655 | 5 |
| **Total API = landing = Bronze** | **4.038** | **111** |

## Bronze e Silver

A Silver recebeu 4.149 registros das duas tabelas Bronze. Nenhuma linha foi rejeitada e 14 ocorrências repetidas de tempestades foram consolidadas por ID. Os **4.135 IDs** finais são únicos.

| Regra | Violações na carga inicial | Tratamento |
| --- | ---: | --- |
| ID ausente ou vazio | 0 | Rejeita o registro. |
| Nenhuma observação válida | 0 | Rejeita o registro. |
| Nenhum identificador de categoria | 0 | Rejeita o registro. |
| Encerramento malformado ou anterior à primeira observação | 85 | Marca o registro, preserva sua contagem e exclui da duração. |

## Silver e Gold

Cada coluna de total usa o mesmo recorte da Silver. A Gold mensal conta eventos pela primeira observação no período. A Gold de encerramentos conta todos os eventos do recorte e calcula a mediana somente sobre os intervalos válidos.

Na Gold mensal, **dezembro** concentrou mais primeiras observações de incêndios (**655**) e **outubro** concentrou mais primeiras observações de tempestades severas (**15**). Por exemplo, as 18 ocorrências de tempestades na resposta da API de outubro entram na conferência da Bronze. A Gold atribui cada ID consolidado ao mês da primeira observação no recorte.

| Categoria | Silver no recorte | Gold mensal | Gold encerramentos | Com encerramento | Sem encerramento | Duração válida | Mediana em dias |
| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| Incêndios | 4.038 | 4.038 | 4.038 | 2.537 | 1.501 | 2.452 | 4,21 |
| Tempestades | 97 | 97 | 97 | 97 | 0 | 97 | 8,25 |

## Job e idempotência

Estados obtidos da API de Jobs do Databricks. Os IDs permitem localizar cada execução no workspace autorizado.

| Tarefa | Carga inicial `950104786498686` | Repetição `277826347475638` |
| --- | --- | --- |
| `bronze_incendios` | SUCCESS · 12 arquivos gravados | SUCCESS · 0 arquivos gravados |
| `bronze_tempestades` | SUCCESS · 12 arquivos gravados | SUCCESS · 0 arquivos gravados |
| `silver` | SUCCESS · 4.135 linhas inseridas | SUCCESS · 0 linhas afetadas |
| `gold` | SUCCESS · duas tabelas reconciliadas | SUCCESS · resultados iguais à carga inicial |

Saída do segundo `MERGE`, com `extrair=nao`:

```json
{
  "num_affected_rows": 0,
  "num_inserted_rows": 0,
  "num_updated_rows": 0,
  "num_deleted_rows": 0
}
```

Para conferir a versão atual, execute os dois comandos de run do README em sequência. O catálogo pode revisar os dados em novas extrações, então valide as contagens com a landing da execução.

## Conferir a carga incremental

1. Na primeira execução, confira o modo `inicial` da Silver, as duas entradas em `silver.progresso_bronze` e a reconciliação da Gold.
2. Repita o recorte histórico com `extrair=incremental`. Com a landing completa, espere zero janelas consultadas e zero snapshots novos. Na Silver, espere modo `incremental`, zero registros Bronze lidos, nenhuma versão nova processada e zero linhas afetadas.
3. Em um catálogo de validação, estenda o recorte para incluir uma janela ausente. Confira que só a janela ausente foi buscada e que a Silver lê apenas as versões novas das Bronze. Repita com `extrair=nao` e compare as contagens Gold.

## Requisitos do curso

| Item | Evidência no projeto |
| --- | --- |
| 1. Unity Catalog | A tarefa de provisionamento cria `eonet_dev` por padrão, os schemas `bronze`, `silver` e `gold` e o volume `bronze.landing`. [Criação no notebook](../notebooks/00_provisionamento.py) |
| 2. Extração e landing | A extração preserva 24 respostas JSON, organizadas por categoria e janela mensal. O número de eventos é conferido por arquivo. [Extrator](../src/eonet.py) · [Conferência API, landing e Bronze](#api-landing-e-bronze) |
| 3. Bronze parametrizada | O widget `categoria` seleciona o destino e os caminhos de landing e checkpoint no mesmo notebook. [Widgets e destinos](../notebooks/01_bronze.py) |
| 4. Contrato e idempotência da Silver | A tabela tem tipos explícitos, comentários e uma linha por ID. O `MERGE` usa ID e versão de coleta. [Contrato e MERGE](../notebooks/02_silver.py) · [Resultado da repetição original](#job-e-idempotência) |
| 5. Qualidade da Silver | Quatro regras registram violações e tratamento. A carga rejeitou zero registros, marcou 85 encerramentos inválidos e consolidou 14 ocorrências duplicadas. [Contagens e decisões](#bronze-e-silver) |
| 6. Duas tabelas Gold | As duas tabelas são criadas com SQL, têm comentários e reconciliam os totais por categoria com a Silver. [SQL e conferências](../notebooks/03_gold.py) · [Resultados](#silver-e-gold) |
| 7. GitHub e Git Folder | O repositório público contém os três notebooks e o bundle, com commits por etapa. O Git Folder do Databricks acompanha a `main`. [Histórico de commits](https://github.com/adrianobuilder/lakehouse-nasa-eonet/commits/main/) |
| 8. Job parametrizado no bundle | Há parâmetros de Job, `categoria` por tarefa Bronze e dependências entre camadas. As quatro tarefas concluíram na carga e na repetição. [Definição do Job](../databricks.yml) · [Execuções](#job-e-idempotência) |
| 9. README | Documenta as perguntas, a API, as camadas, as decisões sobre o contrato e os comandos para reproduzir o projeto. [README](../README.md) |
| 10. Credenciais | A NASA EONET é pública e aceita a consulta sem chave. O GitHub Actions verifica segredos no histórico e nos arquivos. [API](https://eonet.gsfc.nasa.gov/docs/v3) · [Rotina de CI](../.github/workflows/ci.yml) |

[Enunciado do projeto final](https://ckoliveiraa.github.io/lakehouse-sismico/projeto-final.html)
