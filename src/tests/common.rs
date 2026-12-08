use std::{
    collections::HashMap,
    fs,
    path::{Path, PathBuf},
    sync::atomic::{AtomicUsize, Ordering},
};

use crate::{COLUNAS_DOC, COLUNAS_EFD, Config, CteComponents, buscar_coluna, calcular_dv};

static COUNTER: AtomicUsize = AtomicUsize::new(0);

pub struct TempDirGuard(PathBuf);

impl Drop for TempDirGuard {
    fn drop(&mut self) {
        let _ = fs::remove_dir_all(&self.0);
    }
}

pub fn new_temp_dir(nome: &str) -> (PathBuf, TempDirGuard) {
    let id = COUNTER.fetch_add(1, Ordering::Relaxed);
    let dir = std::env::temp_dir().join(format!("reter_test_{nome}_{}_{id}", std::process::id()));
    let _ = fs::remove_dir_all(&dir);
    fs::create_dir_all(&dir).unwrap();
    (dir.clone(), TempDirGuard(dir))
}

pub fn mock_config(dir: &Path, efd_path: PathBuf, arquivos_csv: Vec<PathBuf>) -> Config {
    Config {
        clear: false,
        docs_keys: false,
        efd_keys: false,
        efd_path,
        verbose: false,
        arquivos_csv,
        target: dir.join("ZZZ-000000-Resultado.csv"),
        nfe_ctes: HashMap::new(),
        cte_nfes: HashMap::new(),
        cte_components: CteComponents::default(),
    }
}

pub fn chave_ficticia_valida(modelo: &str, serie_num: &str) -> String {
    let corpo = format!("35240100000000000100{modelo}{serie_num:0>21}");
    assert_eq!(corpo.len(), 43);
    let dv = calcular_dv(&corpo).unwrap();
    format!("{corpo}{dv}")
}

// --- Layouts reais do ReceitaNet-BX, reproduzidos com dados inteiramente fictícios ---

/// Cabeçalho completo (42 colunas) do CSV da EFD Contribuições.
pub const CABECALHO_EFD: [&str; 42] = [
    "Linhas",
    "Arquivo da EFD Contribuições",
    "Nº da Linha da EFD",
    "CNPJ dos Estabelecimentos do Contribuinte",
    "Nome do Contribuinte",
    "Período de Apuração",
    "Ano do Período de Apuração",
    "Trimestre do Período de Apuração",
    "Mês do Período de Apuração",
    "Tipo de Operação",
    "Indicador de Origem",
    "Código do Tipo de Crédito",
    "Tipo de Crédito",
    "Registro",
    "Código de Situação Tributária (CST)",
    "Código Fiscal de Operações e Prestações (CFOP)",
    "Natureza da Base de Cálculo dos Créditos",
    "CNPJ do Participante",
    "CPF do Participante",
    "Nome do Participante",
    "Nº do Documento Fiscal",
    "Chave do Documento",
    "Modelo do Documento Fiscal",
    "Nº do Item do Documento Fiscal",
    "Tipo do Item",
    "Descrição do Item",
    "Código NCM",
    "Natureza da Operação/Prestação",
    "Informação Complementar do Documento Fiscal",
    "Escrituração Contábil: Nome da Conta",
    "Data da Emissão do Documento Fiscal",
    "Data da Entrada / Aquisição / Execução ou da Saída / Prestação / Conclusão",
    "Valor Total do Item",
    "Valor da Base de Cálculo das Contribuições",
    "Alíquota de PIS/PASEP (em percentual)",
    "Alíquota de COFINS (em percentual)",
    "Valor de PIS/PASEP",
    "Valor de COFINS",
    "Valor de ISS",
    "Valor da Base de Cálculo de ICMS",
    "Alíquota de ICMS (em percentual)",
    "Valor de ICMS",
];

/// Linha C170 fictícia (devolução de venda), na ordem de `CABECALHO_EFD`.
const LINHA_EFD_BASE: [&str; 42] = [
    "158662",
    "PISCOFINS_20240401_20240430_00000000000100_Original_20240601000000_0000000000000000000000000000000000000000.txt",
    "3052572",
    "99.999.999/0001-99",
    "EMPRESA VAREJISTA FICTICIA S/A",
    "2024-04-01",
    "2024",
    "2",
    "4",
    "1",
    "0",
    "",
    "1",
    "C170",
    "53",
    "1411",
    "12",
    "",
    "111.111.111-11",
    "CLIENTE FICTICIO UM",
    "600547",
    "",
    "55 - Nota Fiscal Eletrônica: NF-e",
    "1",
    "00 - Mercadoria para Revenda",
    "PRODUTO FICTICIO 14KG BRANCO 110V",
    "8450.20.90",
    "DEV. VENDA MERC. ADQ. TERCEIROS - TROCA",
    "",
    "04 - Contas de Resultado: DEVOLUCOES DE VENDAS",
    "2024-04-01",
    "2024-04-01",
    "660.0",
    "720.0",
    "1.65",
    "7.6",
    "11.88",
    "54.72",
    "",
    "0.0",
    "0.0",
    "0.0",
];

/// Posição da coluna da EFD (identificada pela chave interna de `COLUNAS_EFD`) em `CABECALHO_EFD`.
pub fn indice_efd(chave: &str) -> usize {
    let nome = buscar_coluna(COLUNAS_EFD, chave).expect("coluna EFD desconhecida");
    CABECALHO_EFD
        .iter()
        .position(|&coluna| coluna == nome)
        .expect("coluna ausente no cabeçalho real da EFD")
}

/// Posição da coluna de Documentos Fiscais (chave interna de `COLUNAS_DOC`).
pub fn indice_doc(chave: &str) -> usize {
    COLUNAS_DOC
        .iter()
        .position(|&(k, _)| k == chave)
        .expect("coluna DOC desconhecida")
}

pub fn cabecalho_doc() -> Vec<&'static str> {
    COLUNAS_DOC.iter().map(|&(_, nome)| nome).collect()
}

/// Linha da EFD com os valores fictícios padrão, sobrescrevendo os campos informados.
pub fn linha_efd(campos: &[(&str, &str)]) -> Vec<String> {
    let mut linha: Vec<String> = LINHA_EFD_BASE.iter().map(|&c| c.to_string()).collect();
    for &(chave, valor) in campos {
        linha[indice_efd(chave)] = valor.to_string();
    }
    linha
}

/// Linha de Documento Fiscal com `<N/D>` em todas as colunas, exceto as informadas.
pub fn linha_doc(campos: &[(&str, &str)]) -> Vec<String> {
    let mut linha = vec!["<N/D>".to_string(); COLUNAS_DOC.len()];
    for &(chave, valor) in campos {
        linha[indice_doc(chave)] = valor.to_string();
    }
    linha
}

/// Formata os 44 dígitos como a EFD os exibe: `UF-AAMM-CNPJ-MOD-SERIE-NUMERO-CODIGO-DV`.
pub fn formatar_chave_efd(chave: &str) -> String {
    let c = |ini: usize, fim: usize| &chave[ini..fim];
    let cnpj = format!(
        "{}.{}.{}/{}-{}",
        c(6, 8),
        c(8, 11),
        c(11, 14),
        c(14, 18),
        c(18, 20)
    );
    let milhar = |ini: usize| {
        format!(
            "{}.{}.{}",
            c(ini, ini + 3),
            c(ini + 3, ini + 6),
            c(ini + 6, ini + 9)
        )
    };
    format!(
        "{}-{}-{cnpj}-{}-{}-{}-{}-{}",
        c(0, 2),
        c(2, 6),
        c(20, 22),
        c(22, 25),
        milhar(25),
        milhar(34),
        c(43, 44)
    )
}

pub fn escrever_csv(
    path: &Path,
    delimitador: u8,
    estilo: csv::QuoteStyle,
    cabecalho: &[&str],
    linhas: &[Vec<String>],
) {
    let mut wtr = csv::WriterBuilder::new()
        .delimiter(delimitador)
        .quote_style(estilo)
        .from_path(path)
        .unwrap();
    wtr.write_record(cabecalho).unwrap();
    for linha in linhas {
        wtr.write_record(linha).unwrap();
    }
    wtr.flush().unwrap();
}
