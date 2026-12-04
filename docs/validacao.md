# Evidências do projeto final

**Fonte e recorte.** API pública NASA EONET v3. Eventos observados em 2025 nas categorias `wildfires` e `severeStorms`, com os estados aberto e encerrado. As perguntas da Gold cobrem a frequência mensal e o tempo até o encerramento registrado. [Contrato da API](https://eonet.gsfc.nasa.gov/docs/v3)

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
| Nenhuma categoria válida para o contrato | 0 | Rejeita o registro. |
| Encerramento malformado ou anterior à primeira observação | 85 | Marca o registro, preserva sua contagem e exclui da duração. |

## Silver e Gold

Cada coluna de total usa o mesmo recorte da Silver. A Gold mensal conta eventos pela primeira observação no período. A Gold de encerramentos conta todos os eventos do recorte e calcula a mediana somente sobre os intervalos válidos.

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

Para reproduzir a prova, execute os dois comandos de run do README em sequência e consulte a saída das quatro tarefas. O catálogo pode revisar os dados em novas extrações, então valide a reconciliação de cada execução com a sua própria landing.
