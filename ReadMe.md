# reter_linhas_com_info_das_chaves

Ferramenta em Rust que **cruza as chaves de acesso de 44 dígitos** escrituradas na **EFD Contribuições** com os **Documentos Fiscais Eletrônicos** (NF-e, CT-e e outros modelos) e **retém, num único CSV, somente as linhas que interessam à auditoria**.

Em uma frase: *"quais documentos fiscais a EFD cita, o que os XML dizem sobre eles, e quais ainda faltam?"*

## Sumário

1. [O problema que a ferramenta resolve](#1-o-problema-que-a-ferramenta-resolve)
2. [Conceitos básicos](#2-conceitos-básicos)
3. [Arquivos de entrada](#3-arquivos-de-entrada)
4. [Como as correlações são construídas](#4-como-as-correlações-são-construídas)
5. [O fluxo em 4 etapas](#5-o-fluxo-em-4-etapas)
6. [Retenção de linhas e chave "encontrada"](#6-retenção-de-linhas-e-chave-encontrada)
7. [Arquivos gerados e como ler o relatório](#7-arquivos-gerados-e-como-ler-o-relatório)
8. [Uso](#8-uso)
9. [Perguntas frequentes](#9-perguntas-frequentes)
10. [Arquitetura do projeto](#10-arquitetura-do-projeto)
11. [Testes, qualidade e privacidade](#11-testes-qualidade-e-privacidade)

## 1. O problema que a ferramenta resolve

A EFD Contribuições lista milhares de documentos fiscais. Os CSVs de Documentos Fiscais (gerados a partir dos XML) são muito maiores, com centenas de milhares de linhas e várias centenas de MiB. O auditor precisa:

* **separar** nesses CSVs apenas as linhas ligadas aos documentos da EFD;
* **incluir os documentos correlacionados**: um CT-e de frete se liga às NF-es que transportou, e um CT-e complementar se liga ao CT-e original;
* **descobrir o que falta**: chaves da EFD que não aparecem nos CSVs, para pesquisá-las em lote no ReceitaNet-BX.

## 2. Conceitos básicos

### 2.1 Chave de acesso (44 dígitos)

Cada documento fiscal eletrônico tem uma chave numérica de 44 dígitos:

```
UF  AAMM  CNPJ(14)  MOD  SERIE  NUMERO  TIPO+CODIGO  DV
2   4     14        2    3      9       1+8          1
```

* `MOD` (posições 21 e 22) identifica o modelo do documento.
* `DV` é o dígito verificador, calculado por **Módulo 11** (pesos de 2 a 9, repetidos). Uma chave com DV errado é inválida.

| Modelo | Documento |
| :-- | :-- |
| `55` | NF-e (Nota Fiscal Eletrônica) |
| `57` | CT-e (Conhecimento de Transporte Eletrônico) |
| `65` | NFC-e (Nota Fiscal ao Consumidor) |
| `66` | NF3e (Nota Fiscal de Energia Elétrica) |

Na EFD as chaves aparecem formatadas, por exemplo com pontos, traços e barras. A ferramenta reconhece a chave mesmo assim e a converte para os 44 dígitos.

### 2.2 Correlação entre documentos

Dois documentos são **correlatos** quando o próprio XML os liga:

* um **CT-e** lista as **NF-es** que transportou (tag `infNFe/chave`);
* um **CT-e complementar** cita o CT-e original (`infCteComp/chCTe`);
* um **CT-e substituto**, de **anulação** ou **multimodal** cita os CT-es relacionados (`infCteSub`, `infCTeMultimodal` e eventos, como "Autorizado CT-e Complementar" e "CT-e Substituído").

A ferramenta **nunca inventa correlações**: usa somente as que constam dos XML. Por isso a fonte é o `read-xml`, que lê as tags e os schemas, e não um programa que procura qualquer sequência de 44 dígitos.

## 3. Arquivos de entrada

### 3.1 EFD Contribuições (`-e`)

CSV com delimitador barra vertical (caractere `|`), 42 colunas. A coluna usada é `Chave do Documento`. As demais colunas essenciais são validadas na leitura.

### 3.2 Documentos Fiscais (gerados pelo `read-xml`)

Os dois arquivos abaixo devem estar no **diretório de execução**:

* `documentos_fiscais-ctes.csv`
* `documentos_fiscais-nfes.csv`

Gere-os a partir dos XML com o [read-xml](https://github.com/claudiofsr/read_xml):

```bash
read-xml -catbr --collapse-spaces
```

Não use `--diversos`: ele troca a lista de chaves por `*DIVERSOS*` e esconde as correlações.

Formato: delimitador ponto e vírgula (caractere `;`), 56 colunas, cabeçalho validado na ordem exata. Campos vazios aparecem como `<N/D>`. Duas colunas importam:

* **Coluna 1**, `Chave da Nota Fiscal Eletrônica : NF Item (Todos)`: a chave **própria** da linha (sem aspas/apóstrofos no `read-xml` atual; apóstrofos legados também são aceitos).
* **Coluna 2**, `Inf. NFe - Chave de acesso da NF-e : ConhecimentoInformacaoNFe`: as chaves **correlacionadas** à da coluna 1, separadas por vírgula, por exemplo `chave1, chave2, chave3`.

## 4. Como as correlações são construídas

O programa lê **somente as colunas 1 e 2 de `documentos_fiscais-ctes.csv`** (o CSV de NF-es, que é bem maior, não é necessário para o grafo). Cada linha dá uma regra simples:

> Toda chave da coluna 2 é correlata à chave da coluna 1.

Com base nisso:

* chave da coluna 2 de **modelo 57** (CT-e): aresta **CT-e ↔ CT-e**, nos dois sentidos;
* chave da coluna 2 de **modelo 55** (NF-e): aresta **CT-e → NF-e**;
* chaves de outros modelos (`59`, `65`) ou com DV inválido são **ignoradas e contadas** num aviso.

### 4.1 Transitividade com Union-Find (DSU)

Os CT-es ligados entre si formam **componentes** (grupos conexos). Todos os CT-es de uma componente compartilham as NF-es de todos eles:

```
CT-e A ── complementar ── CT-e B ── substituto ── CT-e C
  │                          │
  NF-e 1                     NF-e 2

Componente {A, B, C}  ==>  cada CT-e fica ligado às NF-es 1 e 2.
```

O cálculo usa Union-Find com compressão iterativa de caminho, em tempo quase linear.

### 4.2 O que NÃO é correlato

* **NF-es de um mesmo CT-e não são correlatas entre si.** Viajaram juntas, mas podem ter emitentes e operações distintos. Se a EFD cita a NF-e 1, entram no filtro o CT-e dela e os CT-es da componente, mas não as NF-es irmãs.
* Ligações NF-e ↔ NF-e (`NFref`) **não** entram no grafo.

## 5. O fluxo em 4 etapas

O programa imprime cada etapa, de `[1/4]` a `[4/4]`.

**[1/4] Arquivos de entrada e relacionamentos.** Localiza `documentos_fiscais-ctes.csv` e `documentos_fiscais-nfes.csv`, lê o CSV de CT-es e monta o grafo. Imprime, por exemplo: `165 CT-es -> 602 NF-es | 138 CT-es -> 2.248 CT-es correlacionados`.

**[2/4] SPED EFD Contribuições.** Lê a EFD, extrai as chaves (inclusive formatadas), sanea as de NF-e e CT-e com DV inválido (gravando `chaves_invalidas-nfe.txt` e `chaves_invalidas-cte.txt`) e acrescenta as **chaves correlacionadas**. O resultado é o **filtro**:

* *chaves diretas*: as que estão na EFD;
* *correlacionadas*: as trazidas pelo grafo;
* *filtro total*: a soma das duas.

**[3/4] Documentos Fiscais.** Lê os CSVs em paralelo (`rayon`), retém as linhas pela regra da seção 6, copia cada campo **sem alterá-lo** (a limpeza de espaços é feita pelo `read-xml --collapse-spaces`) e consolida tudo num único CSV, sem duplicatas (hash BLAKE3). O CSV consolidado nunca sobrescreve um arquivo existente.

**[4/4] Cruzamento e resultado final.** Compara o filtro com as chaves encontradas, mostra a cobertura por modelo e grava as chaves faltantes em arquivos `.txt`.

## 6. Retenção de linhas e chave "encontrada"

Uma **linha** dos Documentos Fiscais é **retida** quando:

* **a)** a chave da **coluna 1** pertence ao filtro; **ou**
* **b)** alguma chave da **coluna 2** pertence ao filtro.

Uma **chave** só é considerada **encontrada** se constar na **coluna 1** de alguma linha. A coluna 2 apenas mostra correlações.

**Exemplo.** Filtro: o CT-e `X` e a NF-e `N1`. O CT-e `X` transportou `N1` e `N2`.

* a linha do CT-e `X` é retida (coluna 1) e `X` é encontrado;
* a linha de `N1` é retida (coluna 1) e `N1` é encontrada;
* a linha de `N2` é retida (a coluna 2 cita `X`), mas `N2` **não** é contada como encontrada, pois não estava no filtro.

## 7. Arquivos gerados e como ler o relatório

| Arquivo | Conteúdo |
| :-- | :-- |
| `ZZZ-<N>-Info da Receita sobre o Contribuinte.csv` | Linhas retidas, consolidadas e sem duplicatas. `<N>` é um número aleatório de 6 dígitos. |
| `ZZZ-<N>-Info da Receita sobre o Contribuinte.csv-<Modelo>-<Offset>.txt` | Chaves **não encontradas**, uma por linha, até 900 por arquivo, prontas para pesquisa no ReceitaNet-BX. |
| `chaves_invalidas-nfe.txt`, `chaves_invalidas-cte.txt` | Chaves de modelo `55` ou `57` com DV incorreto na EFD. Só são gerados se houver. |

Tabela final (valores fictícios):

```
  Modelo | Documento                                  |   EFD |  Docs | Faltantes | Cobertura
  -------+--------------------------------------------+-------+-------+-----------+----------
    55   | Nota Fiscal Eletrônica NF-e                | 1.000 |   998 |         2 |    99.80%
    57   | Conhecimento de Transporte Eletrônico CT-e |   120 |   120 |         0 |   100.00%
    66   | Nota Fiscal de Energia Elétrica Eletrônica |    10 |     0 |        10 |     0.00%
```

* **EFD**: chaves do filtro daquele modelo. **Docs**: as encontradas na coluna 1. **Faltantes**: a diferença.
* "Correlacionada(s) por CT-e" no resumo indica faltantes que vieram do grafo e não direto da EFD.

## 8. Uso

```bash
cargo build --release
cd pasta-com-os-csvs
reter_linhas_com_info_das_chaves -e "Info do Contribuinte EFD Contribuicoes.csv"
```

| Opção | Descrição |
| :-- | :-- |
| `-e, --efd-path <ARQUIVO>` | CSV da EFD Contribuições (obrigatório) |
| `-c, --clear` | Limpa a tela antes do relatório |
| `--efd-keys` | Lista as chaves lidas da EFD, ordenadas |
| `--docs-keys` | Lista as chaves encontradas nos Documentos Fiscais, ordenadas |
| `-v, --verbose` | Mostra a configuração e os cabeçalhos validados |
| `-h, --help` | Ajuda detalhada |

## 9. Perguntas frequentes

**Por que um CT-e aparece como faltante se ele nem está na EFD?**
Porque outro CT-e o cita, por exemplo um complemento cujo original não tem XML na pasta. Ele entra no filtro por correlação, mas sem XML próprio não há linha para reter. É exatamente a lista a pesquisar no ReceitaNet-BX.

**Por que NFC-e (`65`) e NF3e (`66`) aparecem como 0% de cobertura?**
Os CSVs gerados do XML dessas pastas normalmente não os trazem. São listados como faltantes para pesquisa.

**Erro de cabeçalho inválido.**
O CSV precisa ter as 56 colunas na ordem exata. Gere-o de novo com `read-xml -catbr --collapse-spaces`.

**Erro "nenhum CSV encontrado".**
Execute o programa na pasta onde estão `documentos_fiscais-ctes.csv` e/ou `documentos_fiscais-nfes.csv`. Sem o CSV de CT-es não há correlações: o filtro tem só as chaves diretas.

## 10. Arquitetura do projeto

* `src/main.rs`: orquestra as 4 etapas e devolve `ExitCode`.
* `src/args.rs`: CLI (`clap`), `Config` e descoberta dos CSVs.
* `src/metadata.rs`: modelos fiscais, `COLUNAS_EFD` e `COLUNAS_DOC`.
* `src/digito_verificador.rs`: Módulo 11 sobre bytes ASCII.
* `src/graph.rs`: Union-Find (`CteComponents`), propagação CT-e ↔ NF-e e `Grafo`, as correlações prontas para consulta.
* `src/sped_efd.rs`: leitura da EFD, saneamento, cruzamento e exportação dos faltantes.
* `src/docs_fiscais.rs`: correlações das colunas 1 e 2, leitura paralela, validação de cabeçalho e merge BLAKE3.
* `src/utils.rs`: extração de chaves sem alocação, I/O e formatação.
* `src/regex.rs`: normalização de espaços múltiplos.
* `src/error.rs`: erros estruturados (`thiserror`).
* `src/tests/`: `common.rs`, `sped_efd_tests.rs`, `grafo_tests.rs`, `docs_fiscais_tests.rs`, `utils_tests.rs` e `layouts_reais_tests.rs`.

## 11. Testes, qualidade e privacidade

```bash
cargo fmt --check
cargo clippy --all-targets -- -D warnings
cargo test
```

* Um teste de propriedades compara o grafo com uma busca ingênua em 300 grafos aleatórios, o que impede regressões no cálculo das componentes.
* Os testes cobrem os layouts reais da EFD e dos Documentos Fiscais (NF-e, CT-e e outros modelos), as regras de correlação, a retenção e os casos de regressão.
* **Todos os dados de teste são fictícios**: nenhuma chave, CNPJ ou nome real vai para o repositório.
* Os CSVs e os `.txt` gerados em auditorias reais **contêm chaves de documentos reais**. Não os versione.
