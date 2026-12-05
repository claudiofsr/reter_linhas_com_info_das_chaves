use rayon::prelude::*;
use std::{
    collections::{BTreeMap, HashMap, HashSet},
    fmt::Display,
    fs::{self, File},
    io::{BufRead, BufReader, BufWriter, Write},
    path::{Path, PathBuf},
    process::Command,
};

use crate::{
    COLUNAS_DOC, Config, RE_CHAVE_WORD, RE_MULTISPACE, SpedError, SpedResult, coluna_doc,
    get_modelo_documentos_fiscais, validar_chave_acesso,
};

/// Limpar a tela.
pub fn clear_screen(clear_screen: bool) -> SpedResult<()> {
    if clear_screen {
        if cfg!(target_os = "windows") {
            // No Windows, 'cls' é um comando interno do 'cmd'.
            // Precisamos chamar o interpretador para executá-lo.
            Command::new("cmd").args(["/c", "cls"]).status()?;
        } else {
            // Em Linux/macOS, o comando 'clear' costuma ser um executável independente.
            Command::new("clear").status()?;
        }
    }

    Ok(())
}

/// Exibe a descrição, autoria e versão do programa.
/// Equivalente a Imprimir_Versao_do_Programa em Perl.
pub fn imprimir_versao_do_programa() {
    let descr = [
        "Este programa analisa informações do arquivo de EFD Contribuições e de arquivos de Documentos Fiscais.",
        "Estas informações são identificadas por chaves numéricas (cada chave pode conter vários itens).",
        "As chaves são compostas por 44 dígitos e classificadas por códigos de 2 dígitos internos.",
        "As chaves classificadas como NFe possuem o código 55.",
        "As chaves classificadas como CTe possuem o código 57.",
        "Do arquivo de EFD Contribuições são retidas as informações das chaves NFes e CTes.",
        "Em seguida, informações destas chaves indicadas no arquivo de EFD Contribuições são pesquisadas nos arquivos de Documentos Fiscais.",
        "As informações das chaves encontradas nos arquivos de Documentos Fiscais são retidas no arquivo <Info da Receita sobre o Contribuinte.csv>.",
        "As informações das chaves não encontradas nos arquivos de Documentos Fiscais são indicadas em arquivos com códigos de 44 dígitos a serem pesquisados no ReceitaNet-BX.",
    ];

    let author = "Claudio Fernandes de Souza Rodrigues (claudiofsr@yahoo.com)";
    let date = "3 de Fevereiro de 2026 (inicio: 01 de Outubro de 2018)";
    let version = "0.80";

    // Loop de impressão da descrição (semelhante ao foreach do Perl)
    for line in &descr {
        println!(" {}", line);
    }

    // Impressão do rodapé utilizando interpolação de strings
    println!("\n {}\n {}\n versão: {}\n", author, date, version);
}

/// Tipo alias para representar o mapa de relações entre chaves de CTe.
pub type KeyMap = HashMap<String, HashSet<String>>;

fn abrir_bufreader(path: &Path) -> SpedResult<BufReader<File>> {
    let file = File::open(path).map_err(|e| SpedError::IoReader {
        source: e,
        arquivo: path.to_path_buf(),
    })?;
    Ok(BufReader::new(file))
}

fn build_csv_reader(path: &Path, delimiter: u8) -> SpedResult<csv::Reader<BufReader<File>>> {
    let reader = abrir_bufreader(path)?;
    Ok(csv::ReaderBuilder::new()
        .delimiter(delimiter)
        .has_headers(true)
        .flexible(false)
        .trim(csv::Trim::All)
        .buffer_capacity(128 * 1024)
        .from_reader(reader))
}

/// Extrai exatamente 44 dígitos ASCII de uma string (ignorando aspas/espaços/ruído).
pub fn extrair_chave_44(s: &str) -> Option<String> {
    if s.len() < 44 {
        return None;
    }
    let mut digits = String::with_capacity(44);
    for b in s.bytes() {
        if b.is_ascii_digit() {
            if digits.len() == 44 {
                return None;
            }
            digits.push(b as char);
        }
    }
    (digits.len() == 44).then_some(digits)
}

/// Extrai todas as sequências contíguas de exatamente 44 dígitos ASCII em `s`.
/// Suporta chaves com ou sem apóstrofos, separadas por vírgula/espaço, e ignora textos
/// como `"diversos"`, `"*diversos*"` ou `"<N/D>"`.
pub fn extrair_todas_chaves_44(s: &str) -> Vec<&str> {
    if s.len() < 44 {
        return Vec::new();
    }

    let bytes = s.as_bytes();
    let mut chaves = Vec::new();
    let mut i = 0;

    while i < bytes.len() {
        if bytes[i].is_ascii_digit() {
            let start = i;
            while i < bytes.len() && bytes[i].is_ascii_digit() {
                i += 1;
            }
            if i - start == 44
                && let Some(slice) = s.get(start..i)
            {
                chaves.push(slice);
            }
        } else {
            i += 1;
        }
    }

    chaves
}

/// Retorna o código do modelo (posições 21-22) de forma segura sem panics.
fn modelo_da_chave(chave: &str) -> Option<&str> {
    if chave.is_ascii() {
        chave.get(20..22)
    } else {
        None
    }
}

/// Verifica se a chave tem 44 dígitos ASCII e se o modelo (posições 21-22) coincide.
fn eh_modelo(chave: &str, modelo: &str) -> bool {
    chave.len() == 44 && modelo_da_chave(chave) == Some(modelo)
}

fn mesclar_keymaps(mut map_a: KeyMap, map_b: KeyMap) -> KeyMap {
    for (key, values) in map_b {
        map_a.entry(key).or_default().extend(values);
    }
    map_a
}

pub fn ler_todas_as_nfes_deste_cte<P>(path: P) -> SpedResult<KeyMap>
where
    P: AsRef<Path> + Clone + Display,
{
    let reader = abrir_bufreader(path.as_ref())?;

    let hash: KeyMap = reader
        .lines()
        .par_bridge()
        .try_fold(
            HashMap::new,
            |mut acc: KeyMap, line_result| -> SpedResult<KeyMap> {
                let line = line_result?;
                let mut chaves = RE_CHAVE_WORD.find_iter(&line).map(|m| m.as_str());

                if let Some(cte) = chaves.next()
                    && eh_modelo(cte, "57")
                {
                    let nfes: Vec<String> = chaves
                        .filter(|nfe| eh_modelo(nfe, "55"))
                        .map(String::from)
                        .collect();

                    if !nfes.is_empty() {
                        acc.entry(cte.to_string()).or_default().extend(nfes);
                    }
                }
                Ok(acc)
            },
        )
        .try_reduce(HashMap::new, |a, b| Ok(mesclar_keymaps(a, b)))?;

    let num_cte = hash.len();
    let num_nfe = hash.values().map(|v| v.len()).sum::<usize>();

    println!(
        "Encontrado {:>6} CTes contendo no total {:>6} NFes no arquivo <{}>.",
        fmt_milhares(num_cte),
        fmt_milhares(num_nfe),
        path
    );

    Ok(hash)
}

pub fn ler_chave_complementar_deste_cte<P>(path: P) -> SpedResult<KeyMap>
where
    P: AsRef<Path> + Clone + Display,
{
    let reader = abrir_bufreader(path.as_ref())?;

    let hash: KeyMap = reader
        .lines()
        .par_bridge()
        .try_fold(
            HashMap::new,
            |mut acc: KeyMap, line_result| -> SpedResult<KeyMap> {
                let line = line_result?;
                let mut matches = RE_CHAVE_WORD.find_iter(&line).map(|m| m.as_str());

                if let (Some(cte), Some(comp)) = (matches.next(), matches.next())
                    && eh_modelo(cte, "57")
                    && eh_modelo(comp, "57")
                    && cte != comp
                {
                    acc.entry(cte.to_string())
                        .or_default()
                        .insert(comp.to_string());
                    acc.entry(comp.to_string())
                        .or_default()
                        .insert(cte.to_string());
                }
                Ok(acc)
            },
        )
        .try_reduce(HashMap::new, |a, b| Ok(mesclar_keymaps(a, b)))?;

    let num_cte = hash.len();
    let num_com = hash.values().map(|v| v.len()).sum::<usize>();

    println!(
        "Encontrado {:>6} CTes contendo no total {:>6} CTes Complementares no arquivo <{}>.",
        fmt_milhares(num_cte),
        fmt_milhares(num_com),
        path
    );

    Ok(hash)
}

pub fn get_efd_info(config: &Config) -> SpedResult<HashSet<String>> {
    let mut rdr = build_csv_reader(&config.efd_path, b'|')?;
    let headers = rdr.headers()?.clone();

    verificar_existencia_de_colunas_essenciais(
        &headers,
        TipoDeArquivo::EFDContrib,
        config,
        &config.efd_path,
    )?;

    let target_col_name = config
        .colunas_efd
        .get("chave_documento")
        .ok_or_else(|| SpedError::Config("Configuração 'chave_documento' ausente".into()))?;

    let idx_chave = headers
        .iter()
        .position(|col| col == *target_col_name)
        .ok_or_else(|| SpedError::MissingEssentialColumn {
            arquivo: config.efd_path.clone(),
            coluna: target_col_name.to_string(),
            tipo: TipoDeArquivo::EFDContrib,
        })?;

    let mut keys_efd = HashSet::new();

    for (idx, result) in rdr.records().enumerate() {
        let record =
            result.map_err(|e| SpedError::from_csv(e, config.efd_path.clone(), idx + 2))?;

        if let Some(content) = record.get(idx_chave)
            && let Some(chave) = extrair_chave_44(content)
        {
            add_correlated_keys_to_info(config, &chave, &mut keys_efd);
            keys_efd.insert(chave);
        }
    }

    Ok(keys_efd)
}

fn add_correlated_keys_to_info(config: &Config, chave: &str, info: &mut HashSet<String>) {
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

#[derive(Debug, Clone, Copy)]
pub enum TipoDeArquivo {
    EFDContrib,
    DocFiscais,
}

fn validar_cabecalho_basico<'a>(
    headers: &'a csv::StringRecord,
    path: &Path,
) -> SpedResult<HashSet<&'a str>> {
    if headers.is_empty() {
        return Err(SpedError::InvalidHeader {
            arquivo: path.to_path_buf(),
            detalhe: "Arquivo CSV vazio ou sem cabeçalho.".to_string(),
        });
    }

    let mut vistas = HashSet::with_capacity(headers.len());
    for col in headers {
        if col.trim().is_empty() {
            return Err(SpedError::InvalidHeader {
                arquivo: path.to_path_buf(),
                detalhe: "Cabeçalho contém coluna com nome em branco.".to_string(),
            });
        }
        if !vistas.insert(col) {
            return Err(SpedError::InvalidHeader {
                arquivo: path.to_path_buf(),
                detalhe: format!("Cabeçalho contém coluna duplicada: '{col}'."),
            });
        }
    }

    Ok(vistas)
}

/// Verifica se o cabeçalho do CSV de documentos fiscais possui exatamente as mesmas colunas
/// e na mesma ordem definida em `COLUNAS_DOC`.
pub fn validar_colunas_csv(headers: &csv::StringRecord, path: &Path) -> SpedResult<()> {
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

pub fn verificar_existencia_de_colunas_essenciais(
    headers: &csv::StringRecord,
    tipo: TipoDeArquivo,
    config: &Config,
    input_file: &Path,
) -> SpedResult<()> {
    match tipo {
        TipoDeArquivo::EFDContrib => {
            let vistas = validar_cabecalho_basico(headers, input_file)?;
            if let Some(&ausente) = config
                .colunas_efd
                .values()
                .find(|&&essencial| !vistas.contains(essencial))
            {
                return Err(SpedError::MissingEssentialColumn {
                    arquivo: input_file.to_path_buf(),
                    coluna: ausente.to_string(),
                    tipo,
                });
            }
        }
        TipoDeArquivo::DocFiscais => {
            validar_colunas_csv(headers, input_file)?;
        }
    }

    if config.verbose {
        println!("\nArquivo validado: <{}>", input_file.display());
        println!("Tipo: {:?}", tipo);
        for (i, name) in headers.iter().enumerate() {
            println!("  coluna [{:02}]: '{}'", i + 1, name);
        }
        println!();
    }

    Ok(())
}

/// Processamento Paralelo de CSVs de Documentos Fiscais
pub fn read_csv_files(config: &Config, keys_efd: &HashSet<String>) -> SpedResult<HashSet<String>> {
    let results = config
        .arquivos_csv
        .par_iter()
        .map(|path| process_single_csv(path.to_path_buf(), config, keys_efd))
        .collect::<SpedResult<Vec<(HashSet<String>, usize)>>>();

    let results = match results {
        Ok(res) => res,
        Err(err) => {
            // Limpa eventuais arquivos temporários já criados antes de propagar o erro
            for path in &config.arquivos_csv {
                let temp_path = config.to_hash(path);
                let _ = fs::remove_file(&temp_path);
            }
            return Err(err);
        }
    };

    let mut total_itens = 0usize;
    let mut keys_encontradas = HashSet::new();
    for (set, count) in results {
        total_itens += count;
        keys_encontradas.extend(set);
    }

    println!(
        " Total de itens analisados nos documentos fiscais: {}",
        fmt_milhares(total_itens)
    );

    Ok(keys_encontradas)
}

fn process_single_csv(
    path: PathBuf,
    config: &Config,
    filter: &HashSet<String>,
) -> SpedResult<(HashSet<String>, usize)> {
    let delimiter = b';';
    let mut rdr = build_csv_reader(&path, delimiter)?;
    let headers = rdr.headers()?.clone();

    verificar_existencia_de_colunas_essenciais(&headers, TipoDeArquivo::DocFiscais, config, &path)?;

    let col1_name = coluna_doc(config.colunas_doc, "chave44_digitos")
        .ok_or_else(|| SpedError::Config("Configuração 'chave44_digitos' ausente".into()))?;
    let col2_name = coluna_doc(config.colunas_doc, "chave_de_acesso")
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

    let temp_path = config.to_hash(&path);
    let temp_file = File::create(&temp_path)?;
    let mut wtr = csv::WriterBuilder::new()
        .delimiter(delimiter)
        .has_headers(false)
        .quote_style(csv::QuoteStyle::Necessary)
        .double_quote(true)
        .from_writer(BufWriter::with_capacity(1024 * 1024, temp_file));

    // Grava cabeçalho apenas no primeiro arquivo
    if config.arquivos_csv.first() == Some(&path) {
        wtr.write_record(&headers)?;
    }

    let mut record = csv::StringRecord::new();
    let mut out_record = csv::ByteRecord::new();
    let mut found_in_file = HashSet::new();
    let mut count = 0;

    while rdr
        .read_record(&mut record)
        .map_err(|e| SpedError::from_csv(e, path.clone(), count + 2))?
    {
        count += 1;

        let match_col1 = record
            .get(col1_idx)
            .and_then(extrair_chave_44)
            .filter(|k| filter.contains(k));

        let match_col2 = record
            .get(col2_idx)
            .map(extrair_todas_chaves_44)
            .is_some_and(|chaves| chaves.into_iter().any(|k| filter.contains(k)));

        if match_col1.is_some() || match_col2 {
            if let Some(k1) = match_col1 {
                found_in_file.insert(k1);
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
    Ok((found_in_file, count))
}

pub fn merge_files(config: &Config) -> SpedResult<()> {
    println!(
        "\n Mesclar arquivos temporários em <{}>...\n",
        config.target.display()
    );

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

    for path in &config.arquivos_csv {
        let temp_path = config.to_hash(path);
        println!("{:<max$} -> {temp_path:?}", path.display());

        {
            let reader = abrir_bufreader(Path::new(&temp_path))?;
            let mut rdr = csv::ReaderBuilder::new()
                .delimiter(b';')
                .has_headers(false)
                .from_reader(reader);

            while rdr.read_byte_record(&mut record)? {
                let mut hasher = blake3::Hasher::new();
                for field in &record {
                    hasher.update(&(field.len() as u64).to_le_bytes());
                    hasher.update(field);
                }
                if seen_records.insert(hasher.finalize()) {
                    wtr.write_byte_record(&record)?;
                }
            }
        }

        if Path::new(&temp_path).exists() {
            fs::remove_file(&temp_path)?;
        }
    }

    println!();

    wtr.flush()?;
    Ok(())
}

pub fn exibir_orientacoes_auditoria(config: &Config) {
    println!(
        "\n 1.1 Foram analisadas as chaves NFe/CTe de 44 dígitos contidas na EFD Contribuições."
    );

    // As colunas vêm da definição estática ordenada
    let col1 = coluna_doc(config.colunas_doc, "chave44_digitos").unwrap_or("N/D");
    let col2 = coluna_doc(config.colunas_doc, "chave_de_acesso").unwrap_or("N/D");

    println!("\n Nos Documentos Fiscais de NFe/CTe, há duas colunas principais:");
    println!("  Coluna 1: '{}'", col1);
    println!("  Coluna 2: '{}'\n", col2);

    println!(" 1.2 Foram pesquisadas informações complementares (Transitividade):");
    println!("  - Chaves complementares de CTes (transporte subcontratado).");
    println!("  - NFes vinculadas a CTes com múltiplos documentos (DIVERSOS).");
    println!("  - Estas chaves são obtidas via análise de XML ou chaves complementares.\n");

    println!(" Serão adicionadas ao filtro as chaves onde:");
    println!("  a) NFe está na Coluna 1 dos Docs Fiscais.");
    println!("  b) NFe está na Coluna 2 (casos de CTe com uma única NFe).");
    println!("  c) NFe vinculada a CTe (casos de múltiplos itens obtidos via XML).");
    println!("  d) CTe original e CTe complementar (subcontratação).\n");

    println!(" 2. Analisando chaves nos arquivos de Documentos Fiscais...\n");
}

pub fn imprimir_informacao_segregada(keys: &HashSet<String>, nome: &str, exibir_chaves: bool) {
    // 1. Agrupamento funcional: Código -> Quantidade
    // Usamos BTreeMap para que o loop de impressão seja ordenado pelo código do modelo
    let hash_seg = keys.iter().filter_map(|key| modelo_da_chave(key)).fold(
        BTreeMap::<String, usize>::new(),
        |mut acc, codigo_doc_fiscal| {
            *acc.entry(codigo_doc_fiscal.to_string()).or_insert(0) += 1;
            acc
        },
    );

    let mut running_sum = 0;

    let max_len = hash_seg
        .keys()
        .map(|codigo| get_modelo_documentos_fiscais(codigo).chars().count())
        .max()
        .unwrap_or_default();

    println!(" --- Relatório de Chaves: {} ---", nome);

    for (codigo, qtd) in &hash_seg {
        let doc_nome = get_modelo_documentos_fiscais(codigo);
        running_sum += qtd;

        println!(
            " Número de chaves em {} (modelo {} : {:<max_len$}) = {:>9} ( soma acumulada = {:>9} )",
            nome,
            codigo,
            doc_nome,
            fmt_milhares(*qtd),
            fmt_milhares(running_sum)
        );
    }

    // Opcional: imprimir as chaves (equivalente ao exibir_chaves do Perl)
    if exibir_chaves {
        println!("\n Detalhamento das chaves:");
        for key in keys {
            println!("  -> {}", key);
        }
    }
    println!();
}

pub fn fmt_milhares(n: usize) -> String {
    let s = n.to_string();
    let len = s.len();
    let mut result = String::with_capacity(len + len / 3);

    s.chars().enumerate().for_each(|(i, c)| {
        // Adiciona o ponto se:
        // 1. Não for o primeiro caractere (i > 0)
        // 2. A distância até o fim for múltipla de 3
        if i > 0 && (len - i).is_multiple_of(3) {
            result.push('.');
        }
        result.push(c);
    });

    result
}

pub fn imprimir_chaves_nao_encontradas(
    keys_efd: &HashSet<String>,
    keys_doc: &HashSet<String>,
) -> HashSet<String> {
    let mut chaves_nao_encontradas = HashSet::new();

    // 1. Segregar todas as chaves por modelo (substr 20, 2)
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

    let max_len = hash_seg
        .keys()
        .map(|codigo| get_modelo_documentos_fiscais(codigo).chars().count())
        .max()
        .unwrap_or_default();

    println!(" Chaves indicadas em EFD Contribuições e procuradas em Documentos Fiscais:");

    // 2. Iterar pelos modelos ordenados (BTreeMap já provê ordem)
    for (codigo, chaves) in &hash_seg {
        let doc_nome = get_modelo_documentos_fiscais(codigo);
        let num = chaves.len(); // Total de chaves deste modelo

        // Diferença de conjuntos: o que tem na EFD mas não em Documentos Fiscais.
        // Chaves não encontradas segregadas por código do Documento Fiscal.
        let faltantes: HashSet<String> = chaves
            .iter()
            .filter(|&chave| !keys_doc.contains(chave))
            .cloned()
            .collect();

        let sum = faltantes.len(); // chaves não encontradas deste modelo

        chaves_nao_encontradas.extend(faltantes);

        // 3. Print mensagens
        match sum {
            0 => {
                println!(
                    " Número de chaves em EFD Contribuições (modelo {} : {:<max_len$}) = {:>9} sendo que todas foram encontradas nos Documentos Fiscais.",
                    codigo,
                    doc_nome,
                    fmt_milhares(num),
                );
            }
            1 => {
                println!(
                    " Número de chaves em EFD Contribuições (modelo {} : {:<max_len$}) = {:>9} das quais apenas {:>7} não foi encontrada nos Documentos Fiscais.",
                    codigo,
                    doc_nome,
                    fmt_milhares(num),
                    fmt_milhares(sum)
                );
            }
            _ => {
                println!(
                    " Número de chaves em EFD Contribuições (modelo {} : {:<max_len$}) = {:>9} das quais {:>7} não foram encontradas nos Documentos Fiscais.",
                    codigo,
                    doc_nome,
                    fmt_milhares(num),
                    fmt_milhares(sum)
                );
            }
        };
    }

    println!(
        "\n Número total de chaves NÃO encontradas em Documentos Fiscais: {}\n",
        fmt_milhares(chaves_nao_encontradas.len())
    );

    chaves_nao_encontradas
}

/// Exporta chaves de acesso não encontradas para arquivos de texto, segmentando-as
/// por modelo de documento fiscal e limitando a quantidade de linhas por arquivo.
///
/// ### Argumentos
/// * `chaves` - Um `HashSet` contendo as chaves de acesso (strings de 44 caracteres).
/// * `target_base` - O caminho base (prefixo) onde os arquivos serão gerados.
///
/// ### Erros
/// Retorna `SpedResult` em caso de falha na criação ou escrita dos arquivos em disco.
///
/// ### Exemplo de Saída
/// Se o target for `/tmp/falta`, gera arquivos como:
/// `/tmp/falta-NFe-000000.txt`, `/tmp/falta-NFe-000900.txt`, etc.
pub fn exportar_chaves_faltantes(chaves: &HashSet<String>, target_base: &Path) -> SpedResult<()> {
    // Definimos o limite de linhas em um arquivo
    const MAX_LINHAS: usize = 900;

    if chaves.is_empty() {
        return Ok(());
    }

    // --- 1. PREPARAÇÃO E ORDENAÇÃO ---
    // Filtramos chaves válidas e coletamos referências para evitar clonagem desnecessária de strings.
    // Usamos sort_unstable_by_key por ser mais rápido que o sort estável original.
    let mut sorted_chaves: Vec<&String> = chaves
        .iter()
        .filter(|c| modelo_da_chave(c).is_some())
        .collect();

    sorted_chaves.sort_unstable_by_key(|&c| (modelo_da_chave(c).unwrap_or_default(), c));

    // --- 2. PROCESSAMENTO POR GRUPOS (MODELOS) ---
    for grupo_modelo in sorted_chaves.chunk_by(|a, b| modelo_da_chave(a) == modelo_da_chave(b)) {
        let Some(modelo_cod) = modelo_da_chave(grupo_modelo[0]) else {
            continue;
        };
        let doc_nome = get_modelo_documentos_fiscais(modelo_cod);

        // --- 3. DIVISÃO EM CHUNKS (ARQUIVOS) ---
        // Para cada modelo, dividimos as chaves em blocos de no máximo 900 linhas.
        for (i, chunk) in grupo_modelo.chunks(MAX_LINHAS).enumerate() {
            // i=0 -> 000000, i=1 -> 000900, i=2 -> 001800, etc.
            let offset = i * MAX_LINHAS;

            let file_path = format!("{}-{}-{:06}.txt", target_base.display(), doc_nome, offset);

            println!(" ---> Novo arquivo de chaves faltantes: <{}>", file_path);

            // Criamos o arquivo e usamos BufWriter para minimizar chamadas de sistema (I/O caro)
            let file = File::create(&file_path)?;
            let mut writer = BufWriter::new(file);

            for chave in chunk {
                // writeln! gerencia a quebra de linha conforme o SO (\n ou \r\n)
                writeln!(writer, "{}", chave)?;
            }

            // O flush garante que os dados saiam do buffer para o disco antes de fechar.
            // O arquivo é fechado automaticamente ao fim deste escopo (RAII).
            writer.flush()?;
        }
    }

    Ok(())
}

/// Valida, remove do conjunto e salva chaves inválidas em streaming para o disco.
///
/// Otimizações:
/// - Zero alocação de vetores intermediários (O(1) extra memory).
/// - Buffers de 1MB para reduzir syscalls de I/O.
/// - Saneamento in-place no HashSet original.
pub fn processar_saneamento_e_salvar_chaves_invalidas(
    keys_doc: &mut HashSet<String>,
) -> SpedResult<()> {
    processar_saneamento_e_salvar_chaves_invalidas_em_dir(keys_doc, Path::new("."))
}

pub fn processar_saneamento_e_salvar_chaves_invalidas_em_dir(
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
                writeln!(w_nfe, "{}", chave)
            } else {
                count_cte += 1;
                writeln!(w_cte, "{}", chave)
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
            " ✅ Integridade validada: Todas as chaves NFe/CTe possuem dígito verificador correto."
        );
    }

    Ok(())
}

/// Helper para reportar resultados e remover arquivos que ficaram vazios.
fn finalizar_auditoria_invalidas(count: usize, path: &Path, label: &str) -> SpedResult<()> {
    if count > 0 {
        println!(
            " ❌ Detectadas {:>6} chaves de {} inválidas. Relatório gerado em: <{}>",
            fmt_milhares(count),
            label,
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
