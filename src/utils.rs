use std::{
    collections::{BTreeMap, HashSet},
    fs::File,
    io::{self, BufReader, Write},
    ops::ControlFlow,
    path::Path,
    process::Command,
};

use crate::{SpedError, SpedResult, get_modelo_documentos_fiscais, validar_chave_acesso};

#[derive(Debug, Clone, Copy)]
pub enum TipoDeArquivo {
    EFDContrib,
    DocFiscais,
}

/// Limpar a tela.
pub fn clear_screen(clear_screen: bool) -> SpedResult<()> {
    if clear_screen {
        if cfg!(target_os = "windows") {
            Command::new("cmd").args(["/c", "cls"]).status()?;
        } else {
            Command::new("clear").status()?;
        }
    }

    Ok(())
}

/// Exibe a descrição, autoria e versão do programa.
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

    for line in &descr {
        println!(" {line}");
    }

    println!("\n {author}\n {date}\n versão: {version}\n");
}

pub(crate) fn abrir_bufreader(path: &Path) -> SpedResult<BufReader<File>> {
    let file = File::open(path).map_err(|e| SpedError::IoReader {
        source: e,
        arquivo: path.to_path_buf(),
    })?;
    Ok(BufReader::new(file))
}

pub(crate) fn build_csv_reader(
    path: &Path,
    delimiter: u8,
) -> SpedResult<csv::Reader<BufReader<File>>> {
    let reader = abrir_bufreader(path)?;
    Ok(csv::ReaderBuilder::new()
        .delimiter(delimiter)
        .has_headers(true)
        .flexible(false)
        .trim(csv::Trim::All)
        .buffer_capacity(128 * 1024)
        .from_reader(reader))
}

pub(crate) fn validar_cabecalho_basico<'a>(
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

pub(crate) fn imprimir_cabecalho_verbose(
    headers: &csv::StringRecord,
    tipo: TipoDeArquivo,
    input_file: &Path,
) {
    let mut out = io::stdout().lock();
    let _ = writeln!(out, "\nArquivo validado: <{}>", input_file.display());
    let _ = writeln!(out, "Tipo: {tipo:?}");
    for (i, name) in headers.iter().enumerate() {
        let _ = writeln!(out, "  coluna [{:02}]: '{name}'", i + 1);
    }
    let _ = writeln!(out);
}

/// Percorre cada sequência contígua de exatamente 44 dígitos ASCII em `s` sem alocar memória.
/// Retorna `true` se a iteração foi interrompida por `ControlFlow::Break(())`.
pub(crate) fn visitar_chaves_44<'a>(
    s: &'a str,
    mut visitor: impl FnMut(&'a str) -> ControlFlow<()>,
) -> bool {
    if s.len() < 44 {
        return false;
    }

    let bytes = s.as_bytes();
    let mut i = 0;

    while i < bytes.len() {
        if bytes[i].is_ascii_digit() {
            let start = i;
            while i < bytes.len() && bytes[i].is_ascii_digit() {
                i += 1;
            }
            if i - start == 44
                && let Some(slice) = s.get(start..i)
                && visitor(slice).is_break()
            {
                return true;
            }
        } else {
            i += 1;
        }
    }

    false
}

/// Extrai exatamente 44 dígitos ASCII de `s` (ignorando aspas, espaços e separadores)
/// usando buffer em pilha, sem alocações no heap.
pub(crate) fn extrair_chave_44_em_buf<'a>(s: &str, buf: &'a mut [u8; 44]) -> Option<&'a str> {
    if s.len() < 44 {
        return None;
    }

    let mut len = 0usize;
    for b in s.bytes() {
        if b.is_ascii_digit() {
            if len == 44 {
                return None;
            }
            buf[len] = b;
            len += 1;
        }
    }

    if len == 44 {
        std::str::from_utf8(buf).ok()
    } else {
        None
    }
}

/// Extrai exatamente 44 dígitos ASCII de uma string (ignorando aspas/espaços/ruído).
pub fn extrair_chave_44(s: &str) -> Option<String> {
    let mut buf = [0u8; 44];
    extrair_chave_44_em_buf(s, &mut buf).map(str::to_string)
}

/// Extrai todas as sequências contíguas de exatamente 44 dígitos ASCII em `s`.
/// Suporta chaves com ou sem apóstrofos, separadas por vírgula/espaço, e ignora textos
/// como `"diversos"`, `"*diversos*"` ou `"<N/D>"`.
pub fn extrair_todas_chaves_44(s: &str) -> Vec<&str> {
    let mut chaves = Vec::new();
    visitar_chaves_44(s, |chave| {
        chaves.push(chave);
        ControlFlow::Continue(())
    });
    chaves
}

pub(crate) fn contem_chave_no_filtro(s: &str, filter: &HashSet<String>) -> bool {
    visitar_chaves_44(s, |chave| {
        if filter.contains(chave) {
            ControlFlow::Break(())
        } else {
            ControlFlow::Continue(())
        }
    })
}

/// Retorna o código do modelo (posições 21-22) de forma segura sem panics.
pub(crate) fn modelo_da_chave(chave: &str) -> Option<&str> {
    if chave.is_ascii() {
        chave.get(20..22)
    } else {
        None
    }
}

/// Verifica se a chave tem 44 dígitos ASCII, modelo esperado e dígito verificador válido.
pub(crate) fn chave_valida_modelo(chave: &str, modelo: &str) -> bool {
    chave.len() == 44
        && modelo_da_chave(chave) == Some(modelo)
        && validar_chave_acesso(chave).is_ok()
}

pub fn fmt_milhares(n: usize) -> String {
    let s = n.to_string();
    let len = s.len();
    let mut result = String::with_capacity(len + len / 3);

    s.chars().enumerate().for_each(|(i, c)| {
        if i > 0 && (len - i).is_multiple_of(3) {
            result.push('.');
        }
        result.push(c);
    });

    result
}

pub fn imprimir_informacao_segregada(keys: &HashSet<String>, nome: &str, exibir_chaves: bool) {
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

    println!(" --- Relatório de Chaves: {nome} ---");

    for (codigo, qtd) in &hash_seg {
        let doc_nome = get_modelo_documentos_fiscais(codigo);
        running_sum += qtd;

        println!(
            " Número de chaves em {nome} (modelo {codigo} : {doc_nome:<max_len$}) = {:>9} ( soma acumulada = {:>9} )",
            fmt_milhares(*qtd),
            fmt_milhares(running_sum)
        );
    }

    if exibir_chaves {
        let mut sorted: Vec<&str> = keys.iter().map(String::as_str).collect();
        sorted.sort_unstable();
        println!("\n Detalhamento das chaves:");
        for key in sorted {
            println!("  -> {key}");
        }
    }
    println!();
}
