//! Processamento paralelo, validação de esquema e consolidação dos CSVs de Documentos Fiscais.
//!
//! Trata arquivos delimitados por `;` seguindo exatamente a ordem de colunas de `COLUNAS_DOC`,
//! além das correlações CT-e <-> CT-e / CT-e -> NF-e da coluna 2 do CSV de CT-es.

use rayon::prelude::*;
use std::{
    collections::{HashMap, HashSet},
    fs::{self, File},
    io::BufWriter,
    ops::ControlFlow,
    path::{Path, PathBuf},
};

use crate::{
    ARQUIVO_CTES, COLUNAS_DOC, Config, RE_MULTISPACE, SpedError, SpedResult, TipoDeArquivo,
    buscar_coluna, fmt_milhares,
    utils::{
        abrir_bufreader, build_csv_reader, chave_valida_modelo, contem_chave_no_filtro,
        extrair_chave_44, extrair_chave_44_em_buf, imprimir_cabecalho_verbose,
        validar_cabecalho_basico, visitar_chaves_44,
    },
};

/// Mapa de relações entre chaves de CT-e e NF-es/CT-es correlacionados.
pub type MapaChaves = HashMap<String, HashSet<String>>;

#[derive(Debug)]
pub struct CsvArquivoStats {
    pub caminho: PathBuf,
    pub itens_lidos: usize,
    pub linhas_retidas: usize,
}

#[derive(Debug, Default)]
pub struct DocsResumo {
    pub chaves_encontradas: HashSet<String>,
    pub arquivos: Vec<CsvArquivoStats>,
    pub total_itens_lidos: usize,
    pub total_linhas_retidas: usize,
}

#[derive(Debug, Default, PartialEq, Eq)]
pub struct MergeResumo {
    pub registros_dados: usize,
    pub duplicatas_removidas: usize,
    pub tamanho_bytes: u64,
}

/// Correlações extraídas das colunas 1 e 2 do CSV de CT-es gerado pelo `read-xml`.
#[derive(Debug, Default)]
pub struct Correlacoes {
    /// CT-e -> NF-es citadas na coluna 2.
    pub cte_nfes: MapaChaves,
    /// CT-e <-> CT-es citados na coluna 2 (complementar, subcontratação, anulação...).
    pub cte_cte: MapaChaves,
}

/// Insere a aresta `de -> para`, alocando a chave de origem somente quando ela é nova.
fn inserir_aresta(mapa: &mut MapaChaves, de: &str, para: &str) {
    if let Some(destinos) = mapa.get_mut(de) {
        destinos.insert(para.to_string());
    } else {
        mapa.insert(de.to_string(), HashSet::from([para.to_string()]));
    }
}

/// Posição das colunas 1 (chave própria) e 2 (chaves correlacionadas) no cabeçalho validado.
fn indices_chaves(headers: &csv::StringRecord, path: &Path) -> SpedResult<(usize, usize)> {
    let achar = |chave: &str| -> SpedResult<usize> {
        let nome = buscar_coluna(COLUNAS_DOC, chave)
            .ok_or_else(|| SpedError::Config(format!("Configuração '{chave}' ausente")))?;
        headers.iter().position(|col| col == nome).ok_or_else(|| {
            SpedError::MissingEssentialColumn {
                arquivo: path.to_path_buf(),
                coluna: nome.to_string(),
                tipo: TipoDeArquivo::DocFiscais,
            }
        })
    };
    Ok((achar("chave44_digitos")?, achar("chave_de_acesso")?))
}

/// Linha de CT-e: cada chave da coluna 2 é correlacionada à chave (modelo 57) da coluna 1.
/// Retorna quantas chaves foram ignoradas (modelo diferente de 55/57 ou DV inválido).
fn registrar_correlacoes(col1: &str, col2: &str, correlacoes: &mut Correlacoes) -> usize {
    let Some(cte) = extrair_chave_44(col1) else {
        return 0;
    };
    if !chave_valida_modelo(&cte, "57") {
        return 1;
    }

    let mut ignoradas = 0;
    visitar_chaves_44(col2, |chave| {
        if chave_valida_modelo(chave, "57") {
            if chave != cte {
                inserir_aresta(&mut correlacoes.cte_cte, &cte, chave);
                inserir_aresta(&mut correlacoes.cte_cte, chave, &cte);
            }
        } else if chave_valida_modelo(chave, "55") {
            inserir_aresta(&mut correlacoes.cte_nfes, &cte, chave);
        } else {
            ignoradas += 1;
        }
        ControlFlow::Continue(())
    });
    ignoradas
}

fn imprimir_resumo_correlacoes(path: &Path, correlacoes: &Correlacoes, ignoradas: usize) {
    let total = |mapa: &MapaChaves| fmt_milhares(mapa.values().map(HashSet::len).sum());
    println!(
        "  <{}>: {} CT-es -> {} NF-es | {} CT-es -> {} CT-es correlacionados",
        path.display(),
        fmt_milhares(correlacoes.cte_nfes.len()),
        total(&correlacoes.cte_nfes),
        fmt_milhares(correlacoes.cte_cte.len()),
        total(&correlacoes.cte_cte),
    );
    if ignoradas > 0 {
        println!(
            "  ⚠ Ignorada(s) {} chave(s) fora do modelo 55/57 ou com DV inválido em <{}>.",
            fmt_milhares(ignoradas),
            path.display()
        );
    }
}

/// Lê o CSV de CT-es (se existir) e constrói as correlações das colunas 1 e 2.
pub fn carregar_correlacoes(config: &Config) -> SpedResult<Correlacoes> {
    let mut correlacoes = Correlacoes::default();
    let Some(path) = config.arquivo_ctes() else {
        println!("  Sem {ARQUIVO_CTES}: nenhuma correlação CT-e carregada.");
        return Ok(correlacoes);
    };

    let mut rdr = build_csv_reader(path, b';')?;
    let headers = rdr.headers()?.clone();
    validar_colunas_csv(&headers, path)?;
    let (col1_idx, col2_idx) = indices_chaves(&headers, path)?;

    let mut record = csv::StringRecord::new();
    let mut count = 0usize;
    let mut ignoradas = 0usize;

    while rdr
        .read_record(&mut record)
        .map_err(|e| SpedError::from_csv(e, path.to_path_buf(), count + 2))?
    {
        count += 1;
        ignoradas += registrar_correlacoes(
            record.get(col1_idx).unwrap_or_default(),
            record.get(col2_idx).unwrap_or_default(),
            &mut correlacoes,
        );
    }

    imprimir_resumo_correlacoes(path, &correlacoes, ignoradas);
    Ok(correlacoes)
}

/// Verifica se o cabeçalho do CSV de documentos fiscais possui exatamente as mesmas colunas
/// e na mesma ordem definida em `COLUNAS_DOC`.
pub fn validar_colunas_csv(headers: &csv::StringRecord, path: &Path) -> SpedResult<()> {
    // Fast-path O(N) com zero alocações para o caso comum válido
    if headers.len() == COLUNAS_DOC.len()
        && headers.iter().zip(COLUNAS_DOC).all(|(a, &(_, b))| a == b)
    {
        return Ok(());
    }

    let vistas = validar_cabecalho_basico(headers, path)?;

    let esperadas_set: HashSet<&str> = COLUNAS_DOC.iter().map(|&(_, nome)| nome).collect();
    let ausentes: Vec<&str> = COLUNAS_DOC
        .iter()
        .map(|&(_, nome)| nome)
        .filter(|c| !vistas.contains(c))
        .collect();
    let extras: Vec<&str> = headers
        .iter()
        .filter(|c| !esperadas_set.contains(c))
        .collect();

    if !ausentes.is_empty() || !extras.is_empty() || headers.len() != COLUNAS_DOC.len() {
        return Err(SpedError::InvalidHeader {
            arquivo: path.to_path_buf(),
            detalhe: format!(
                "Esperado: {} colunas, Encontrado: {} colunas. Ausentes: {:?}. Inesperadas: {:?}.",
                COLUNAS_DOC.len(),
                headers.len(),
                ausentes,
                extras
            ),
        });
    }

    for (i, (encontrada, &(_, esperada))) in headers.iter().zip(COLUNAS_DOC.iter()).enumerate() {
        if encontrada != esperada {
            return Err(SpedError::InvalidHeader {
                arquivo: path.to_path_buf(),
                detalhe: format!(
                    "Ordem das colunas diverge na posição {} (1-based): esperado '{}', encontrado '{}'.",
                    i + 1,
                    esperada,
                    encontrada
                ),
            });
        }
    }

    Ok(())
}

struct TempFilesCleanup<'a>(&'a Config);

impl Drop for TempFilesCleanup<'_> {
    fn drop(&mut self) {
        for path in &self.0.arquivos_csv {
            let _ = fs::remove_file(self.0.temp_path(path));
        }
    }
}

/// Processamento paralelo dos CSVs de Documentos Fiscais.
pub fn processar_arquivos_csv(
    config: &Config,
    keys_efd: &HashSet<String>,
) -> SpedResult<DocsResumo> {
    let results = config
        .arquivos_csv
        .par_iter()
        .map(|path| process_single_csv(path.to_path_buf(), config, keys_efd))
        .collect::<SpedResult<Vec<(HashSet<String>, CsvArquivoStats)>>>();

    let results = match results {
        Ok(res) => res,
        Err(err) => {
            let _cleanup = TempFilesCleanup(config);
            return Err(err);
        }
    };

    let mut resumo = DocsResumo::default();
    for (set, stats) in results {
        resumo.total_itens_lidos += stats.itens_lidos;
        resumo.total_linhas_retidas += stats.linhas_retidas;
        resumo.arquivos.push(stats);
        resumo.chaves_encontradas.extend(set);
    }

    let max_nome = resumo
        .arquivos
        .iter()
        .map(|a| a.caminho.display().to_string().len())
        .max()
        .unwrap_or_default()
        .max(5);

    for arq in &resumo.arquivos {
        println!(
            "  {:<max_nome$} : {:>9} itens lidos -> {:>9} retidos",
            arq.caminho.display(),
            fmt_milhares(arq.itens_lidos),
            fmt_milhares(arq.linhas_retidas),
        );
    }
    println!(
        "  {:<max_nome$} : {:>9} itens lidos -> {:>9} retidos\n",
        "Total",
        fmt_milhares(resumo.total_itens_lidos),
        fmt_milhares(resumo.total_linhas_retidas),
    );

    Ok(resumo)
}

fn process_single_csv(
    path: PathBuf,
    config: &Config,
    filter: &HashSet<String>,
) -> SpedResult<(HashSet<String>, CsvArquivoStats)> {
    let delimiter = b';';
    let mut rdr = build_csv_reader(&path, delimiter)?;
    let headers = rdr.headers()?.clone();

    validar_colunas_csv(&headers, &path)?;
    if config.verbose {
        imprimir_cabecalho_verbose(&headers, TipoDeArquivo::DocFiscais, &path);
    }

    let (col1_idx, col2_idx) = indices_chaves(&headers, &path)?;

    let temp_path = config.temp_path(&path);
    let temp_file = File::create(&temp_path)?;
    let mut wtr = csv::WriterBuilder::new()
        .delimiter(delimiter)
        .has_headers(false)
        .quote_style(csv::QuoteStyle::Necessary)
        .double_quote(true)
        .from_writer(BufWriter::with_capacity(1024 * 1024, temp_file));

    if config.arquivos_csv.first() == Some(&path) {
        wtr.write_record(&headers)?;
    }

    let mut record = csv::StringRecord::new();
    let mut out_record = csv::ByteRecord::new();
    let mut found_in_file = HashSet::new();
    let mut key_buf = [0u8; 44];
    let mut count = 0usize;
    let mut linhas_retidas = 0usize;

    while rdr
        .read_record(&mut record)
        .map_err(|e| SpedError::from_csv(e, path.clone(), count + 2))?
    {
        count += 1;

        let match_col1 = record
            .get(col1_idx)
            .and_then(|s| extrair_chave_44_em_buf(s, &mut key_buf))
            .filter(|&k| filter.contains(k));

        let match_col2 = record
            .get(col2_idx)
            .is_some_and(|s| contem_chave_no_filtro(s, filter));

        if match_col1.is_some() || match_col2 {
            linhas_retidas += 1;
            if let Some(k1) = match_col1
                && !found_in_file.contains(k1)
            {
                found_in_file.insert(k1.to_string());
            }
            out_record.clear();

            for field in record.iter() {
                if field.contains("  ") {
                    let normalized = RE_MULTISPACE.replace_all(field, " ");
                    out_record.push_field(normalized.as_bytes());
                } else {
                    out_record.push_field(field.as_bytes());
                }
            }

            wtr.write_byte_record(&out_record)?;
        }
    }

    wtr.flush()?;
    Ok((
        found_in_file,
        CsvArquivoStats {
            caminho: path,
            itens_lidos: count,
            linhas_retidas,
        },
    ))
}

pub fn mesclar_arquivos_temporarios(config: &Config) -> SpedResult<MergeResumo> {
    let _cleanup = TempFilesCleanup(config);

    let final_file = File::create(&config.target)?;
    let mut wtr = csv::WriterBuilder::new()
        .delimiter(b';')
        .has_headers(false)
        .quote_style(csv::QuoteStyle::Necessary)
        .double_quote(true)
        .from_writer(BufWriter::with_capacity(1024 * 1024, final_file));

    let mut seen_records: HashSet<blake3::Hash> = HashSet::new();
    let max = config
        .arquivos_csv
        .iter()
        .map(|p| p.display().to_string().len())
        .max()
        .unwrap_or_default();

    let mut record = csv::ByteRecord::new();
    let mut total_lidos = 0usize;
    let mut total_escritos = 0usize;

    for path in &config.arquivos_csv {
        let temp_path = config.temp_path(path);
        println!(
            "  Mesclando {:<max$} -> {}",
            path.display(),
            temp_path.display()
        );

        {
            let reader = abrir_bufreader(&temp_path)?;
            let mut rdr = csv::ReaderBuilder::new()
                .delimiter(b';')
                .has_headers(false)
                .from_reader(reader);

            while rdr.read_byte_record(&mut record)? {
                total_lidos += 1;
                let mut hasher = blake3::Hasher::new();
                for field in &record {
                    hasher.update(&(field.len() as u64).to_le_bytes());
                    hasher.update(field);
                }
                if seen_records.insert(hasher.finalize()) {
                    wtr.write_byte_record(&record)?;
                    total_escritos += 1;
                }
            }
        }

        if temp_path.exists() {
            fs::remove_file(&temp_path)?;
        }
    }

    wtr.flush()?;
    let tamanho_bytes = fs::metadata(&config.target)?.len();
    let registros_dados = if config.arquivos_csv.is_empty() {
        0
    } else {
        total_escritos.saturating_sub(1)
    };
    let duplicatas_removidas = total_lidos.saturating_sub(total_escritos);

    Ok(MergeResumo {
        registros_dados,
        duplicatas_removidas,
        tamanho_bytes,
    })
}

#[cfg(test)]
#[path = "tests/docs_fiscais_tests.rs"]
mod docs_fiscais_tests;
