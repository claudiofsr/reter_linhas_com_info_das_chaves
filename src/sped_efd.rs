//! Leitura, saneamento de dígito verificador e cruzamento das chaves do SPED EFD Contribuições.
//!
//! Espera arquivo delimitado por `|` contendo as colunas obrigatórias definidas em `COLUNAS_EFD`.

use std::{
    collections::{BTreeMap, HashSet},
    fs::{self, File},
    io::{BufWriter, Write},
    path::Path,
};

use crate::{
    COLUNAS_DOC, COLUNAS_EFD, Config, SpedError, SpedResult, TipoDeArquivo, buscar_coluna,
    fmt_milhares, get_modelo_documentos_fiscais,
    utils::{
        build_csv_reader, extrair_chave_44_em_buf, imprimir_cabecalho_verbose, modelo_da_chave,
        validar_cabecalho_basico,
    },
    validar_chave_acesso,
};

#[derive(Debug, Default)]
pub struct EfdResumo {
    pub linhas_lidas: usize,
    pub chaves_diretas: HashSet<String>,
    pub chaves_totais: HashSet<String>,
}

pub fn validar_colunas_efd(
    headers: &csv::StringRecord,
    input_file: &Path,
    verbose: bool,
) -> SpedResult<()> {
    let vistas = validar_cabecalho_basico(headers, input_file)?;
    if let Some(&(_, ausente)) = COLUNAS_EFD
        .iter()
        .find(|&&(_, essencial)| !vistas.contains(essencial))
    {
        return Err(SpedError::MissingEssentialColumn {
            arquivo: input_file.to_path_buf(),
            coluna: ausente.to_string(),
            tipo: TipoDeArquivo::EFDContrib,
        });
    }

    if verbose {
        imprimir_cabecalho_verbose(headers, TipoDeArquivo::EFDContrib, input_file);
    }

    Ok(())
}

pub fn get_efd_info(config: &Config) -> SpedResult<EfdResumo> {
    let mut rdr = build_csv_reader(&config.efd_path, b'|')?;
    let headers = rdr.headers()?.clone();

    validar_colunas_efd(&headers, &config.efd_path, config.verbose)?;

    let target_col_name = buscar_coluna(COLUNAS_EFD, "chave_documento")
        .ok_or_else(|| SpedError::Config("Configuração 'chave_documento' ausente".into()))?;

    let idx_chave = headers
        .iter()
        .position(|col| col == target_col_name)
        .ok_or_else(|| SpedError::MissingEssentialColumn {
            arquivo: config.efd_path.clone(),
            coluna: target_col_name.to_string(),
            tipo: TipoDeArquivo::EFDContrib,
        })?;

    let mut resumo = EfdResumo::default();
    let mut key_buf = [0u8; 44];

    for (idx, result) in rdr.records().enumerate() {
        let record =
            result.map_err(|e| SpedError::from_csv(e, config.efd_path.clone(), idx + 2))?;
        resumo.linhas_lidas += 1;

        if let Some(content) = record.get(idx_chave)
            && let Some(chave) = extrair_chave_44_em_buf(content, &mut key_buf)
        {
            adicionar_chaves_correlacionadas(config, chave, &mut resumo.chaves_totais);
            if !resumo.chaves_diretas.contains(chave) {
                let owned = chave.to_string();
                resumo.chaves_totais.insert(owned.clone());
                resumo.chaves_diretas.insert(owned);
            }
        }
    }

    Ok(resumo)
}

fn adicionar_chaves_correlacionadas(config: &Config, chave: &str, info: &mut HashSet<String>) {
    for mapa in [&config.nfe_ctes, &config.cte_nfes] {
        if let Some(itens) = mapa.get(chave) {
            info.extend(itens.iter().cloned());
        }
    }

    for cte_rel in config.cte_components.related_ctes(chave) {
        if cte_rel != chave {
            info.insert(cte_rel.clone());
        }
    }
}

pub fn exibir_orientacoes_auditoria() {
    let col1 = buscar_coluna(COLUNAS_DOC, "chave44_digitos").unwrap_or("N/D");
    let col2 = buscar_coluna(COLUNAS_DOC, "chave_de_acesso").unwrap_or("N/D");

    println!("  Colunas de pesquisa nos Documentos Fiscais:");
    println!("    Coluna 1 (chave própria)      : '{col1}'");
    println!("    Coluna 2 (chave referenciada) : '{col2}'");
    println!("  Critérios de retenção (transitividade aplicada):");
    println!("    a) Chave presente na Coluna 1 dos Documentos Fiscais.");
    println!("    b) Chave presente na Coluna 2 (CT-e com única NF-e).");
    println!("    c) NF-e vinculada a CT-e com múltiplos documentos (DIVERSOS / XML).");
    println!("    d) CT-e original e CT-e complementar (transporte subcontratado).\n");
}

pub fn imprimir_chaves_nao_encontradas(
    keys_efd: &HashSet<String>,
    chaves_diretas: &HashSet<String>,
    keys_doc: &HashSet<String>,
) -> HashSet<String> {
    let mut chaves_nao_encontradas = HashSet::new();

    let hash_seg = keys_efd
        .iter()
        .filter_map(|chave| modelo_da_chave(chave).map(|cod| (cod, chave)))
        .fold(
            BTreeMap::<String, HashSet<String>>::new(),
            |mut acc, (codigo_doc_fiscal, chave)| {
                acc.entry(codigo_doc_fiscal.to_string())
                    .or_default()
                    .insert(chave.clone());
                acc
            },
        );

    if hash_seg.is_empty() {
        println!("  Nenhuma chave na EFD Contribuições para cruzar.\n");
        return chaves_nao_encontradas;
    }

    let max_len = hash_seg
        .keys()
        .map(|codigo| get_modelo_documentos_fiscais(codigo).chars().count())
        .max()
        .unwrap_or_default()
        .max(9);

    println!(
        "  {:<6} | {:<max_len$} | {:>10} | {:>10} | {:>9} | {:>9}",
        "Modelo", "Documento", "EFD", "Docs", "Faltantes", "Cobertura"
    );
    println!(
        "  {:-<6}-+-{:-<max_len$}-+-{:-<10}-+-{:-<10}-+-{:-<9}-+-{:-<9}",
        "", "", "", "", "", ""
    );

    for (codigo, chaves) in &hash_seg {
        let doc_nome = get_modelo_documentos_fiscais(codigo);
        let num = chaves.len();

        let faltantes: HashSet<String> = chaves
            .iter()
            .filter(|&chave| !keys_doc.contains(chave))
            .cloned()
            .collect();

        let sum = faltantes.len();
        let encontradas = num.saturating_sub(sum);
        let cobertura_str = if sum == 0 {
            "100.00%".to_string()
        } else {
            let pct = (encontradas as f64 / num as f64) * 100.0;
            format!("{:.2}%", pct.min(99.99))
        };

        chaves_nao_encontradas.extend(faltantes);

        println!(
            "  {:^6} | {:<max_len$} | {:>10} | {:>10} | {:>9} | {:>9}",
            codigo,
            doc_nome,
            fmt_milhares(num),
            fmt_milhares(encontradas),
            fmt_milhares(sum),
            cobertura_str,
        );
    }

    let faltantes_diretas = chaves_nao_encontradas
        .iter()
        .filter(|k| chaves_diretas.contains(*k))
        .count();
    let faltantes_corr = chaves_nao_encontradas
        .len()
        .saturating_sub(faltantes_diretas);

    println!(
        "\n  Total NÃO encontradas: {} ({} direta(s) da EFD, {} correlacionada(s) por CT-e)\n",
        fmt_milhares(chaves_nao_encontradas.len()),
        fmt_milhares(faltantes_diretas),
        fmt_milhares(faltantes_corr),
    );

    chaves_nao_encontradas
}

/// Exporta chaves de acesso não encontradas para arquivos de texto, segmentando-as
/// por modelo de documento fiscal e limitando a quantidade de linhas por arquivo.
pub fn exportar_chaves_faltantes(chaves: &HashSet<String>, target_base: &Path) -> SpedResult<()> {
    const MAX_LINHAS: usize = 900;

    if chaves.is_empty() {
        return Ok(());
    }

    let mut sorted_chaves: Vec<(&str, &str)> = chaves
        .iter()
        .filter_map(|c| modelo_da_chave(c).map(|m| (m, c.as_str())))
        .collect();

    sorted_chaves.sort_unstable();

    let seta = concat!("-", "--", ">");
    for grupo_modelo in sorted_chaves.chunk_by(|a, b| a.0 == b.0) {
        let modelo_cod = grupo_modelo[0].0;
        let doc_nome = get_modelo_documentos_fiscais(modelo_cod);

        for (i, chunk) in grupo_modelo.chunks(MAX_LINHAS).enumerate() {
            let offset = i * MAX_LINHAS;
            let file_path = format!("{}-{}-{:06}.txt", target_base.display(), doc_nome, offset);

            println!("  {seta} Arquivo de chaves faltantes: <{file_path}>");

            let file = File::create(&file_path)?;
            let mut writer = BufWriter::new(file);

            for &(_, chave) in chunk {
                writeln!(writer, "{chave}")?;
            }

            writer.flush()?;
        }
    }

    Ok(())
}

/// Valida, remove do conjunto e salva chaves inválidas em streaming para o disco.
pub fn sanear_chaves_invalidas(keys_doc: &mut HashSet<String>) -> SpedResult<()> {
    sanear_chaves_invalidas_em_dir(keys_doc, Path::new("."))
}

pub fn sanear_chaves_invalidas_em_dir(
    keys_doc: &mut HashSet<String>,
    dir: &Path,
) -> SpedResult<()> {
    let path_nfe = dir.join("chaves_invalidas-nfe.txt");
    let path_cte = dir.join("chaves_invalidas-cte.txt");

    let mut w_nfe = BufWriter::with_capacity(1024 * 1024, File::create(&path_nfe)?);
    let mut w_cte = BufWriter::with_capacity(1024 * 1024, File::create(&path_cte)?);

    let mut count_nfe = 0;
    let mut count_cte = 0;
    let mut first_io_error: Option<std::io::Error> = None;

    keys_doc.retain(|chave| {
        let Some(modelo) = modelo_da_chave(chave) else {
            return true;
        };

        if (modelo == "55" || modelo == "57") && validar_chave_acesso(chave).is_err() {
            let res = if modelo == "55" {
                count_nfe += 1;
                writeln!(w_nfe, "{chave}")
            } else {
                count_cte += 1;
                writeln!(w_cte, "{chave}")
            };

            if let Err(e) = res
                && first_io_error.is_none()
            {
                first_io_error = Some(e);
            }
            return false;
        }
        true
    });

    if let Some(e) = first_io_error {
        return Err(SpedError::Io(e));
    }

    w_nfe.flush()?;
    w_cte.flush()?;

    finalizar_auditoria_invalidas(count_nfe, &path_nfe, "NFe")?;
    finalizar_auditoria_invalidas(count_cte, &path_cte, "CTe")?;

    if count_nfe == 0 && count_cte == 0 {
        println!(
            "  ✅ Integridade validada: Todas as chaves NF-e/CT-e possuem dígito verificador correto."
        );
    }

    Ok(())
}

fn finalizar_auditoria_invalidas(count: usize, path: &Path, label: &str) -> SpedResult<()> {
    if count > 0 {
        println!(
            "  ❌ Detectadas {:>6} chaves de {label} inválidas. Relatório: <{}>",
            fmt_milhares(count),
            path.display()
        );
    } else {
        fs::remove_file(path)?;
    }
    Ok(())
}

#[cfg(test)]
#[path = "tests/sped_efd_tests.rs"]
mod sped_efd_tests;
