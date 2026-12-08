//! Leitura, saneamento de dígito verificador e cruzamento das chaves do SPED EFD Contribuições.
//!
//! Espera arquivo delimitado por `|` contendo as colunas obrigatórias definidas em `COLUNAS_EFD`.

use std::{
    collections::HashSet,
    fs::{self, File},
    io::{BufWriter, Write},
    path::Path,
};

use crate::{
    COLUNAS_DOC, COLUNAS_EFD, Config, SpedError, SpedResult, TipoDeArquivo, buscar_coluna,
    fmt_milhares, get_modelo_documentos_fiscais,
    utils::{
        agrupar_por_modelo, build_csv_reader, extrair_chave_44_em_buf, imprimir_cabecalho_verbose,
        largura_coluna_documento, modelo_da_chave, validar_cabecalho_basico,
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
    println!("    b) Chave do filtro presente na Coluna 2 (correlação extraída dos XML).");
    println!("    c) Chaves correlacionadas à EFD: CT-es da mesma componente (complementar,");
    println!("       substituição, anulação) e as NF-es citadas por eles.");
    println!("       NF-es de um mesmo CT-e não são correlatas entre si.");
    println!("    Uma chave só é considerada encontrada se constar na Coluna 1.\n");
}

pub fn imprimir_chaves_nao_encontradas(
    keys_efd: &HashSet<String>,
    chaves_diretas: &HashSet<String>,
    keys_doc: &HashSet<String>,
) -> HashSet<String> {
    let grupos = agrupar_por_modelo(keys_efd);
    let mut nao_encontradas = HashSet::new();

    if grupos.is_empty() {
        println!("  Nenhuma chave na EFD Contribuições para cruzar.\n");
        return nao_encontradas;
    }

    let max_len = largura_coluna_documento(&grupos);

    println!(
        "  {:<6} | {:<max_len$} | {:>10} | {:>10} | {:>9} | {:>9}",
        "Modelo", "Documento", "EFD", "Docs", "Faltantes", "Cobertura"
    );
    println!(
        "  {:-<6}-+-{:-<max_len$}-+-{:-<10}-+-{:-<10}-+-{:-<9}-+-{:-<9}",
        "", "", "", "", "", ""
    );

    for (codigo, chaves) in &grupos {
        let total = chaves.len();
        let faltantes: Vec<&str> = chaves
            .iter()
            .copied()
            .filter(|chave| !keys_doc.contains(*chave))
            .collect();
        let encontradas = total - faltantes.len();
        let cobertura = if faltantes.is_empty() {
            "100.00%".to_string()
        } else {
            format!(
                "{:.2}%",
                (encontradas as f64 / total as f64 * 100.0).min(99.99)
            )
        };

        println!(
            "  {:^6} | {:<max_len$} | {:>10} | {:>10} | {:>9} | {:>9}",
            codigo,
            get_modelo_documentos_fiscais(codigo),
            fmt_milhares(total),
            fmt_milhares(encontradas),
            fmt_milhares(faltantes.len()),
            cobertura,
        );

        nao_encontradas.extend(faltantes.into_iter().map(String::from));
    }

    let faltantes_diretas = nao_encontradas
        .iter()
        .filter(|k| chaves_diretas.contains(*k))
        .count();

    println!(
        "\n  Total NÃO encontradas: {} ({} direta(s) da EFD, {} correlacionada(s) por CT-e)\n",
        fmt_milhares(nao_encontradas.len()),
        fmt_milhares(faltantes_diretas),
        fmt_milhares(nao_encontradas.len() - faltantes_diretas),
    );

    nao_encontradas
}

/// Exporta chaves de acesso não encontradas para arquivos de texto, um conjunto por modelo
/// de documento fiscal, com no máximo `MAX_LINHAS` chaves ordenadas por arquivo.
pub fn exportar_chaves_faltantes(chaves: &HashSet<String>, target_base: &Path) -> SpedResult<()> {
    const MAX_LINHAS: usize = 900;

    let seta = concat!("-", "--", ">");
    for (modelo, mut grupo) in agrupar_por_modelo(chaves) {
        grupo.sort_unstable();
        let doc_nome = get_modelo_documentos_fiscais(modelo);

        for (i, bloco) in grupo.chunks(MAX_LINHAS).enumerate() {
            let file_path = format!(
                "{}-{}-{:06}.txt",
                target_base.display(),
                doc_nome,
                i * MAX_LINHAS
            );

            println!("  {seta} Arquivo de chaves faltantes: <{file_path}>");

            let mut writer = BufWriter::new(File::create(&file_path)?);
            for chave in bloco {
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
