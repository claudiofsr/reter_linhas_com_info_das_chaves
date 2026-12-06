//! Processamento paralelo, validação de esquema e consolidação dos CSVs de Documentos Fiscais.
//!
//! Trata arquivos delimitados por `;` seguindo exatamente a ordem de colunas de `COLUNAS_DOC`,
//! além dos mapas auxiliares `cte_nfes.txt` e de CT-es complementares.

use rayon::prelude::*;
use std::{
    collections::{HashMap, HashSet},
    fs::{self, File},
    io::{BufRead, BufWriter},
    ops::ControlFlow,
    path::{Path, PathBuf},
};

use crate::{
    COLUNAS_DOC, Config, RE_MULTISPACE, SpedError, SpedResult, TipoDeArquivo, buscar_coluna,
    fmt_milhares,
    utils::{
        abrir_bufreader, build_csv_reader, chave_valida_modelo, contem_chave_no_filtro,
        extrair_chave_44_em_buf, imprimir_cabecalho_verbose, validar_cabecalho_basico,
        visitar_chaves_44,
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

fn mesclar_mapas(mut map_a: MapaChaves, map_b: MapaChaves) -> MapaChaves {
    for (key, values) in map_b {
        map_a.entry(key).or_default().extend(values);
    }
    map_a
}

pub fn carregar_mapa_cte_nfes(path: impl AsRef<Path>) -> SpedResult<MapaChaves> {
    let path = path.as_ref();
    let reader = abrir_bufreader(path)?;

    let (hash, invalidas): (MapaChaves, usize) = reader
        .lines()
        .par_bridge()
        .try_fold(
            || (HashMap::new(), 0usize),
            |(mut acc, mut inv): (MapaChaves, usize),
             line_result|
             -> SpedResult<(MapaChaves, usize)> {
                let line = line_result?;
                let mut cte_opt: Option<&str> = None;

                visitar_chaves_44(&line, |chave| {
                    if let Some(cte) = cte_opt {
                        if chave_valida_modelo(chave, "55") {
                            if let Some(set) = acc.get_mut(cte) {
                                set.insert(chave.to_string());
                            } else {
                                acc.entry(cte.to_string())
                                    .or_default()
                                    .insert(chave.to_string());
                            }
                        } else {
                            inv += 1;
                        }
                        ControlFlow::Continue(())
                    } else if chave_valida_modelo(chave, "57") {
                        cte_opt = Some(chave);
                        ControlFlow::Continue(())
                    } else {
                        inv += 1;
                        ControlFlow::Break(())
                    }
                });
                Ok((acc, inv))
            },
        )
        .try_reduce(
            || (HashMap::new(), 0usize),
            |(a, inv_a), (b, inv_b)| Ok((mesclar_mapas(a, b), inv_a + inv_b)),
        )?;

    let num_cte = hash.len();
    let num_nfe = hash.values().map(|v| v.len()).sum::<usize>();

    println!(
        "  <{}>: {} CT-es -> {} NF-es",
        path.display(),
        fmt_milhares(num_cte),
        fmt_milhares(num_nfe),
    );
    if invalidas > 0 {
        println!(
            "  ⚠ Ignorada(s) {} chave(s) com modelo/DV inválido em <{}>.",
            fmt_milhares(invalidas),
            path.display()
        );
    }

    Ok(hash)
}

pub fn carregar_grafo_cte_complementar(path: impl AsRef<Path>) -> SpedResult<MapaChaves> {
    let path = path.as_ref();
    let reader = abrir_bufreader(path)?;

    let (hash, invalidas): (MapaChaves, usize) = reader
        .lines()
        .par_bridge()
        .try_fold(
            || (HashMap::new(), 0usize),
            |(mut acc, mut inv): (MapaChaves, usize),
             line_result|
             -> SpedResult<(MapaChaves, usize)> {
                let line = line_result?;
                let mut pair: [Option<&str>; 2] = [None, None];
                let mut count = 0usize;

                visitar_chaves_44(&line, |chave| {
                    pair[count] = Some(chave);
                    count += 1;
                    if count == 2 {
                        ControlFlow::Break(())
                    } else {
                        ControlFlow::Continue(())
                    }
                });

                if let [Some(cte), Some(comp)] = pair {
                    if chave_valida_modelo(cte, "57") && chave_valida_modelo(comp, "57") {
                        if cte != comp {
                            acc.entry(cte.to_string())
                                .or_default()
                                .insert(comp.to_string());
                            acc.entry(comp.to_string())
                                .or_default()
                                .insert(cte.to_string());
                        }
                    } else {
                        inv += 1;
                    }
                }
                Ok((acc, inv))
            },
        )
        .try_reduce(
            || (HashMap::new(), 0usize),
            |(a, inv_a), (b, inv_b)| Ok((mesclar_mapas(a, b), inv_a + inv_b)),
        )?;

    let num_cte = hash.len();
    let num_com = hash.values().map(|v| v.len()).sum::<usize>();

    println!(
        "  <{}>: {} CT-es -> {} CT-es complementares",
        path.display(),
        fmt_milhares(num_cte),
        fmt_milhares(num_com),
    );
    if invalidas > 0 {
        println!(
            "  ⚠ Ignorada(s) {} linha(s) com modelo/DV inválido em <{}>.",
            fmt_milhares(invalidas),
            path.display()
        );
    }

    Ok(hash)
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

    let col1_name = buscar_coluna(COLUNAS_DOC, "chave44_digitos")
        .ok_or_else(|| SpedError::Config("Configuração 'chave44_digitos' ausente".into()))?;
    let col2_name = buscar_coluna(COLUNAS_DOC, "chave_de_acesso")
        .ok_or_else(|| SpedError::Config("Configuração 'chave_de_acesso' ausente".into()))?;

    let find_col_idx = |col_name: &str| -> SpedResult<usize> {
        headers
            .iter()
            .position(|col| col == col_name)
            .ok_or_else(|| SpedError::MissingEssentialColumn {
                arquivo: path.clone(),
                coluna: col_name.to_string(),
                tipo: TipoDeArquivo::DocFiscais,
            })
    };

    let col1_idx = find_col_idx(col1_name)?;
    let col2_idx = find_col_idx(col2_name)?;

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
