# Lakehouse NASA EONET

Projeto final de engenharia de dados no Databricks Free Edition. O pipeline acompanha os incêndios florestais e as tempestades severas de 2025 a partir do catálogo NASA EONET.

## Perguntas

1. Em quais meses se concentra a primeira observação disponível de cada categoria no recorte de 2025?
2. Quantos eventos têm encerramento registrado e qual é a mediana do tempo entre a primeira observação e o encerramento, por categoria?

A análise cobre o catálogo curado pela NASA e pelas fontes indicadas em cada evento. As datas e geometrias representam registros de acompanhamento e podem ser aproximações da extensão do evento. [Documentação da API](https://eonet.gsfc.nasa.gov/docs/v3) · [Curadoria e limitações da NASA](https://eonet.gsfc.nasa.gov/what-is-eonet)

## Extrair e conferir a primeira amostra

Na raiz do projeto, com Python 3.12, rode os testes locais e consulte janeiro de 2025. A API pública aceita a consulta sem chave. Os arquivos são gravados em `data/landing/`, ignorada pelo Git.

```sh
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

As 14 ocorrências repetidas de IDs de tempestades entre as janelas mostram por que a Silver precisa preparar uma linha por evento antes do `MERGE`. Também foram encontrados 85 incêndios com encerramento registrado antes da primeira observação. Na Silver, a proposta é sinalizar esses casos e manter os registros para as contagens. A Gold de duração usará apenas intervalos válidos. Esses valores descrevem a coleta local e podem mudar em novas consultas.

## Arquitetura prevista

| Notebook Databricks | Entrada e saída |
| --- | --- |
| `01_bronze` | API → volume `landing` → tabela Bronze por categoria, com linhagem e checkpoint separados. |
| `02_silver` | Bronze → uma linha por ID, com schema, regras de qualidade e `MERGE` por versão de coleta e conteúdo. |
| `03_gold` | Silver → duas tabelas analíticas, com comentários e reconciliação das contagens. |

O Job no bundle usará duas tarefas Bronze com o mesmo notebook, uma para cada categoria. A Silver aguardará as duas cargas e a Gold será executada após a Silver. A repetição do mesmo lote deve demonstrar um segundo `MERGE` com zero linhas afetadas.

## Estado do projeto

O extrator e a validação local da landing são a primeira etapa. Os notebooks, a execução no Databricks e as evidências Bronze → Silver → Gold serão incorporados nas etapas seguintes. A integração de código ocorre em `dev`, com promoção a `main` por pull request. Antes de publicar, serão conferidos os arquivos preparados para envio e o histórico Git, e será executada a varredura de segredos.
