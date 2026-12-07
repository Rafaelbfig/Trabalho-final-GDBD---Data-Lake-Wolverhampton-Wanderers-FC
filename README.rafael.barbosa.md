# Trabalho final GDBD — Data Lake do meu clube

**Integrante:** Rafael Barbosa Figueiroa (2025439)
**Clube:** Wolverhampton Wanderers FC (Premier League 2024/25)
**Bucket:** `s3://trabalhofinal-rafaelbfigueiroa/` — região `us-east-1`

## Arquitetura

O data lake tem 3 camadas no mesmo bucket S3, cada uma em um prefixo próprio e com uma tabela no Glue Data Catalog (database `gdbd_trabalho`).

```
en.1.json (openfootball, 380 jogos)
   │  script Python (gerar_csv.py): JSON -> CSV
   ▼
RAW      s3://.../raw/jogos_raw/          CSV, tudo string           tabela: jogos_raw
   │  CTAS no Athena (casts, renomear colunas, filtrar sem placar)
   ▼
CLEAN    s3://.../clean/jogos_clean/      Parquet (Snappy), tipado   tabela: jogos_clean
   │  CTAS no Athena (visão do clube, UNION ALL, pontos, partições)
   ▼
CURATED  s3://.../curated/jogos_curated/  Parquet particionado       tabela: jogos_curated
                                          (year, month)
```

- **Raw:** o CSV com os 380 jogos da liga, igual ao que veio do JSON (colunas `round, date, time, team1, team2, ht1, ht2, ft1, ft2`). Todas as colunas ficam como `string`, sem tratar nada. A tabela foi criada com `CREATE EXTERNAL TABLE` no Athena, o que a registra no Glue Data Catalog.
- **Clean:** os mesmos 380 jogos, mas com tipos corretos (`data` como `date`, gols como `integer`, rodada como número), nomes de coluna padronizados em português (`rodada, data, hora, mandante, visitante, gols_mandante, gols_visitante`) e sem jogos que não têm placar final. O placar do intervalo foi descartado.
- **Curated:** só os 38 jogos do Wolverhampton, com uma linha por jogo na ótica do clube: `data, adversario, casa, gols_pro, gols_contra, pontos`. Está particionada por `year` e `month`.

A transformação de Raw para Clean e de Clean para Curated foi feita com **CTAS no Athena**, não com Glue Job.

## Decisões

**CTAS no Athena em vez de Glue Job.** O dado é muito pequeno (380 linhas) e as transformações são simples: converter tipos, renomear colunas, filtrar e juntar mandante com visitante. Tudo isso é SQL. Um Glue Job (Spark) é pensado para volumes grandes e transformações mais pesadas, e para este caso só traria mais configuração (role, job, tempo de inicialização) sem ganho. O CTAS já grava o Parquet no S3 e registra a tabela no catálogo em um passo só, e fica tudo em um único `consultas.sql` que dá para reproduzir.

**Parquet nas camadas Clean e Curated.** É um formato colunar e comprimido. Como as perguntas usam poucas colunas, o Athena lê só o que precisa, e isso reduz bytes lidos (e custo). O CSV é texto em linhas e obriga a ler tudo.

**Chave de partição `year` e `month`.** As perguntas do negócio são por período (pontos em um mês, melhor mês), então filtrar por `year` e `month` faz o Athena ignorar as pastas dos outros meses. Com um clube só são 38 jogos em 10 meses, o que dá partições pequenas, mas é a chave que o enunciado pediu e que combina com o tipo de pergunta. Em um dado maior, particionar por uma coluna com poucos valores demais ou valores demais seria ruim.

**Raw tudo como string.** A camada Raw guarda o dado como chegou. Os tipos são responsabilidade da Clean. Assim, se um valor vier estranho, a Raw não quebra e a correção fica concentrada em um lugar.

**Placar do intervalo descartado.** 16 jogos do arquivo não têm placar do intervalo (`ht`). Nenhuma das 8 perguntas usa esse dado, então a Clean não o carrega. No Raw ele continua preservado, com `ht1`/`ht2` vazios nesses jogos. Foi uma decisão de projeto consciente, para não carregar uma coluna incompleta que ninguém usa.

**Curated na ótica do clube.** Um jogo do Wolverhampton aparece ora como mandante, ora como visitante. Para as perguntas ficarem simples, a Curated tem uma linha por jogo com `gols_pro` e `gols_contra`, já do ponto de vista do clube, e com a coluna `pontos` calculada (3, 1 ou 0). Isso foi feito com um `UNION ALL` de dois `SELECT`, invertendo os gols no caso de visitante.

## Comparação CSV x Parquet

Pergunta usada: **quantos pontos o Wolverhampton fez em dezembro de 2024?** As duas consultas deram o mesmo resultado (**7 pontos**).

| Tabela | Formato | Particionada? | Data scanned |
|---|---|---|---|
| jogos_raw | CSV | não | 27321 bytes |
| jogos_curated | Parquet | sim (`year`, `month`) | 74 bytes |

O Parquet particionado leu cerca de **369 vezes menos** dado que o CSV (27321 / 74).

**Por que os números mudam:**

1. **Leitura colunar.** No CSV, cada linha é um texto com todas as colunas juntas, então o Athena precisa ler o arquivo inteiro mesmo que eu só queira o placar e a data. No Parquet, os dados são guardados por coluna, e a consulta `SUM(pontos)` lê só a coluna `pontos`, sem tocar nas outras.
2. **Partition pruning.** Na Parquet, o filtro `year = 2024 AND month = 12` aponta direto para a pasta `year=2024/month=12/`, e o Athena nem abre as pastas dos outros 9 meses. No CSV não existe partição, e o filtro por data (`LIKE '2024-12-%'`) só é aplicado depois de ler todas as linhas.
3. **Dado já preparado e comprimido.** Na Curated, os pontos já estão calculados e o Parquet é comprimido (Snappy). No CSV, a consulta precisa calcular os pontos linha a linha a partir do placar em texto.

Observação: como o dado aqui é minúsculo (alguns KB), a diferença em bytes é pequena em termos absolutos. O ganho de verdade aparece com volumes grandes, em que a redução proporcional vira economia real de custo e de tempo. O Athena também tem uma cobrança mínima por consulta, então neste volume o custo em dinheiro é praticamente o mesmo.

**IDs das consultas no Athena:**
- CSV: `69534fb1-3640-4d62-b756-52a82513db0d` (27321 bytes)
- Parquet particionado: `56270524-1272-4ac0-bd47-da24bb8f5c3c` (74 bytes)
- Curated (contagem, pontos e saldo): `667c03da-3910-459e-b664-c15d0f6d4ff2` (2118 bytes)

## Limpeza

<!-- PREENCHER DEPOIS de apagar os recursos na AWS. -->

Recursos apagados ao final:

- **Buckets S3:** `trabalhofinal-rafaelbfigueiroa` (esvaziado e apagado) — _confirmar_
- **Tabelas do Glue/Athena:** `jogos_raw`, `jogos_clean`, `jogos_curated` — _confirmar_
- **Database:** `gdbd_trabalho` — _confirmar_
- **Jobs / Crawlers do Glue:** nenhum foi criado (as transformações foram feitas com CTAS no Athena)
- **Resultados do Athena:** a pasta `athena-results/` foi apagada junto com o bucket — _confirmar_
