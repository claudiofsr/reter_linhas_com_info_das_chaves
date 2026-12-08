use clap::Parser;
use rand::RngExt;
use std::{
    collections::{HashMap, HashSet},
    path::{Path, PathBuf},
};

use crate::{CteComponents, SpedError, SpedResult};

/// CSV de CT-es gerado por `read-xml -catbr --clean-spaces`.
pub const ARQUIVO_CTES: &str = "documentos_fiscais-ctes.csv";
/// CSV de NF-es gerado por `read-xml -catbr --clean-spaces`.
pub const ARQUIVO_NFES: &str = "documentos_fiscais-nfes.csv";

// Estrutura para o Clap processar os argumentos da linha de comando
#[derive(Parser, Debug)]
#[command(
    author,
    version,
    about,
    long_about = "Analisa chaves de 44 dígitos do SPED EFD Contribuições e cruza com os CSVs de Documentos Fiscais (NF-e / CT-e), aplicando transitividade via CT-es complementares e NF-es vinculadas."
)]
struct Arguments {
    /// Clear screen
    #[arg(short, long, default_value_t = false)]
    clear: bool,

    /// Imprimir chaves contidas em Documentos Fiscais
    #[arg(long, default_value_t = false)]
    docs_keys: bool,

    /// Imprimir chaves contidas na EFD Contribuições
    #[arg(long, default_value_t = false)]
    efd_keys: bool,

    /// Arquivo da EFD Contribuições.
    ///
    /// Arquivo esperado:
    ///
    /// - `Info do Contribuinte EFD Contribuicoes.csv`
    #[arg(short, long)]
    efd_path: PathBuf,

    /// Ativar modo detalhado (verbose)
    #[arg(short, long, default_value_t = false)]
    verbose: bool,
}

#[derive(Debug)]
pub struct Config {
    pub clear: bool,
    pub docs_keys: bool,
    pub efd_keys: bool,
    pub efd_path: PathBuf,
    pub verbose: bool,

    // Lista de arquivos de suporte (NFes/CTes)
    pub arquivos_csv: Vec<PathBuf>,

    pub target: PathBuf,

    pub nfe_ctes: HashMap<String, HashSet<String>>,
    pub cte_nfes: HashMap<String, HashSet<String>>,
    pub cte_components: CteComponents,
}

impl Config {
    /// CSV de CT-es entre os arquivos de Documentos Fiscais, se existir.
    pub fn arquivo_ctes(&self) -> Option<&Path> {
        self.arquivos_csv
            .iter()
            .map(PathBuf::as_path)
            .find(|path| path.file_name().is_some_and(|nome| nome == ARQUIVO_CTES))
    }

    pub fn temp_path(&self, path: &Path) -> PathBuf {
        let hash = blake3::hash(path.display().to_string().as_bytes());
        let hex = hash.to_hex();
        PathBuf::from(format!("{}.tmp.{}", self.target.display(), &hex[..16]))
    }
}

pub fn get_config() -> SpedResult<Config> {
    let args = Arguments::parse();

    // Arquivos CSV de NFes/CTes no diretório atual.
    let arquivos_csv = search_csv_files(Path::new("."))?;

    // Nome do arquivo consolidado (sufixo aleatório evita sobrescrever resultados anteriores).
    let mut rng = rand::rng();
    let file_name = format!(
        "ZZZ-{:06}-Info da Receita sobre o Contribuinte.csv",
        rng.random_range(0..=999_999)
    );

    Ok(Config {
        clear: args.clear,
        docs_keys: args.docs_keys,
        efd_keys: args.efd_keys,
        efd_path: args.efd_path,
        verbose: args.verbose,
        arquivos_csv,
        target: PathBuf::from(&file_name),
        nfe_ctes: HashMap::new(),
        cte_nfes: HashMap::new(),
        cte_components: CteComponents::default(),
    })
}

/// Procura em `dir` os CSVs de Documentos Fiscais (CT-es e NF-es) gerados pelo `read-xml`.
pub fn search_csv_files(dir: &Path) -> SpedResult<Vec<PathBuf>> {
    let arquivos_csv: Vec<PathBuf> = [ARQUIVO_CTES, ARQUIVO_NFES]
        .iter()
        .map(|nome| dir.join(nome))
        .filter(|path| path.is_file())
        .collect();

    if arquivos_csv.is_empty() {
        return Err(SpedError::NoCSVFilesFound);
    }

    Ok(arquivos_csv)
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::fs::{self, File};

    struct TempDirGuard(PathBuf);
    impl Drop for TempDirGuard {
        fn drop(&mut self) {
            let _ = fs::remove_dir_all(&self.0);
        }
    }

    #[test]
    fn search_csv_files_filtra_e_ordena() {
        let dir = std::env::temp_dir().join(format!("test_search_csv_{}", std::process::id()));
        let _ = fs::remove_dir_all(&dir);
        fs::create_dir_all(&dir).unwrap();
        let _guard = TempDirGuard(dir.clone());

        assert!(matches!(
            search_csv_files(&dir),
            Err(SpedError::NoCSVFilesFound)
        ));

        for nome in [
            "documentos_fiscais-nfes.csv",
            "documentos_fiscais-ctes.csv",
            "2024-CTe-Destinatario.csv",
            "ZZZ-000001-Info da Receita sobre o Contribuinte.csv",
            "ignorar.txt",
        ] {
            File::create(dir.join(nome)).unwrap();
        }

        let encontrados = search_csv_files(&dir).unwrap();
        let nomes: Vec<String> = encontrados
            .iter()
            .map(|p| p.file_name().unwrap().to_string_lossy().into_owned())
            .collect();

        assert_eq!(
            nomes,
            vec!["documentos_fiscais-ctes.csv", "documentos_fiscais-nfes.csv"]
        );
    }

    #[test]
    fn config_temp_path_gera_caminho_deterministico() {
        let cfg = Config {
            clear: false,
            docs_keys: false,
            efd_keys: false,
            efd_path: PathBuf::from("efd.csv"),
            verbose: false,
            arquivos_csv: vec![],
            target: PathBuf::from("/tmp/saida.csv"),
            nfe_ctes: HashMap::new(),
            cte_nfes: HashMap::new(),
            cte_components: CteComponents::default(),
        };

        let h1 = cfg.temp_path(Path::new("a.csv"));
        let h2 = cfg.temp_path(Path::new("a.csv"));
        let h3 = cfg.temp_path(Path::new("b.csv"));

        assert!(h1.to_string_lossy().starts_with("/tmp/saida.csv.tmp."));
        assert_eq!(h1, h2);
        assert_ne!(h1, h3);
    }
}
