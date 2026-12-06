# reter_linhas_com_info_das_chaves

Ferramenta em Rust para auditar e cruzar chaves de acesso de **44 dígitos** entre o arquivo **SPED EFD Contribuições** e os arquivos CSV de **Documentos Fiscais Eletrônicos** (NF-e / CT-e) exportados via ReceitaNet-BX.

## Visão Geral do Fluxo

1. **Grafo e Transitividade (`src/graph.rs`, `src/docs_fiscais.rs`)**
   * Lê `cte_nfes.txt` (NF-es transportadas por CT-e) e `transporte_subcontratado-chaves_complementares_dos_CTes.txt` (CT-es subcontratados/complementares).
   * Valida modelo (`55`/`57`) e dígito verificador (Módulo 11) antes de inserir arestas.
   * Calcula componentes conexas via Union-Find (DSU) com compressão iterativa de caminho e propaga os vínculos CT-e <-> NF-e em tempo quase linear.
2. **SPED EFD Contribuições (`src/sped_efd.rs`)**
   * Lê o arquivo delimitado por `|` e valida as colunas essenciais (`COLUNAS_EFD`).
   * Extrai chaves de 44 dígitos (inclusive formatadas com espaços/separadores) sem alocações no *heap*.
   * Sanea chaves NF-e (`55`) e CT-e (`57`) com dígito verificador inválido, exportando inconsistências para `chaves_invalidas-nfe.txt` e `chaves_invalidas-cte.txt`.
3. **Documentos Fiscais em Paralelo (`src/docs_fiscais.rs`)**
   * Localiza no diretório atual os CSVs compatíveis (`YYYY-CTe-*`, `YYYY-NFe-*`, `DadosAdicionais-CTe.csv`, `DadosAdicionais-NFe.csv`).
   * Valida estritamente as 56 colunas e sua ordem exata (`COLUNAS_DOC`) em *fast-path* `O(N)` sem alocações.
   * Processa os CSVs em paralelo com `rayon`, retendo linhas cuja `chave44_digitos` (Coluna 1) ou `chave_de_acesso` (Coluna 2) pertença ao filtro da EFD, normalizando espaços múltiplos e preservando campos multilinha.
   * Consolida os temporários com deduplicação determinística via hash **BLAKE3**.
4. **Cruzamento e Chaves Faltantes (`src/sped_efd.rs`)**
   * Compara as chaves da EFD contra as encontradas nos Documentos Fiscais, exibindo cobertura percentual por modelo.
   * Exporta eventuais chaves ausentes em blocos de até 900 linhas por arquivo `.txt`, prontos para pesquisa em lote no ReceitaNet-BX.

## Arquivos Esperados no Diretório de Execução

* Arquivo da EFD Contribuições (passado via `-e`).
* Arquivos CSV de NF-e / CT-e (`;` como delimitador).
* Arquivos auxiliares de relacionamento:
  * `cte_nfes.txt`
  * `transporte_subcontratado-chaves_complementares_dos_CTes.txt`

## Uso

```bash
cargo build --release
./target/release/reter_linhas_com_info_das_chaves -e "Info do Contribuinte EFD Contribuicoes.csv"
```

### Opções de Linha de Comando

| Flag | Descrição |
| :-- | :-- |
| `-e, --efd-path <ARQUIVO>` | Caminho do arquivo CSV da EFD Contribuições (obrigatório) |
| `-c, --clear` | Limpa a tela antes de exibir o relatório |
| `--efd-keys` | Lista ordenadamente todas as chaves extraídas da EFD |
| `--docs-keys` | Lista ordenadamente todas as chaves encontradas nos Documentos Fiscais |
| `-v, --verbose` | Exibe configuração e cabeçalhos validados |
| `-h, --help` | Exibe ajuda detalhada |

## Arquivos Gerados

* `ZZZ-<N>-Info da Receita sobre o Contribuinte.csv`: registros consolidados e deduplicados.
* `ZZZ-<N>-Info da Receita sobre o Contribuinte.csv-<Modelo>-<Offset>.txt`: chaves não encontradas (até 900 linhas por arquivo).
* `chaves_invalidas-nfe.txt` / `chaves_invalidas-cte.txt`: gerados apenas se houver chaves `55`/`57` com dígito verificador incorreto na EFD.

## Arquitetura do Projeto

* `src/main.rs`: orquestração das 4 etapas da auditoria e retorno via `ExitCode`.
* `src/args.rs`: parsing de CLI (`clap`) e descoberta de CSVs.
* `src/metadata.rs`: tabelas estáticas de modelos fiscais, `COLUNAS_EFD` e `COLUNAS_DOC`.
* `src/digito_verificador.rs`: validação Módulo 11 sobre bytes ASCII.
* `src/graph.rs`: DSU (`CteComponents`) e propagação bipartida CT-e <-> NF-e.
* `src/sped_efd.rs`: leitura, saneamento, cruzamento e exportação de faltantes da EFD.
* `src/docs_fiscais.rs`: leitura paralela, validação estrita de cabeçalho e merge BLAKE3 dos CSVs.
* `src/utils.rs`: primitivas compartilhadas de I/O, extração de chaves e formatação.
* `src/error.rs`: tipos de erro estruturados (`thiserror`).
* `src/tests/`: suíte de testes unitários e de regressão (`common.rs`, `sped_efd_tests.rs`, `docs_fiscais_tests.rs`).

## Testes e Qualidade

```bash
cargo fmt --check
cargo clippy --all-targets -- -D warnings
cargo test
```
