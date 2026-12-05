use std::{io, path::PathBuf};
use thiserror::Error;

/// Tipo de retorno conveniente para todo o projeto
pub type SpedResult<T> = Result<T, SpedError>;

#[derive(Error, Debug)]
pub enum SpedError {
    #[error(
        "Erro no número de colunas!\n\
        Arquivo: {arquivo:?}\n\
        Linha nº: {linha}\n\
        Esperado: {esperado} colunas\n\
        Encontrado: {encontrado} colunas"
    )]
    ColumnCount {
        arquivo: PathBuf,
        linha: usize,
        esperado: usize,
        encontrado: usize,
    },

    #[error("Erro de configuração: {0}")]
    Config(String),

    #[error("Erro no processamento CSV: {0}")]
    Csv(#[from] csv::Error),

    #[error("Arquivo <{arquivo}> contém colunas repetidas: <{coluna}>")]
    DuplicateColumnName { arquivo: PathBuf, coluna: String },

    #[error(
        "Arquivo EFD não definido ou inválido!\n\
        Exemplo:\n\
        reter_linhas_com_info_das_chaves -e 'Info do Contribuinte EFD Contribuicoes.csv'"
    )]
    EfdFileNotFound,

    #[error("Arquivo <{arquivo}> contém colunas com nome em branco!")]
    EmptyColumnName { arquivo: PathBuf },

    #[error("Erro de I/O: {0}")]
    Io(#[from] io::Error),

    #[error(
        "Erro ao abrir arquivo!\n\
        Arquivo: {arquivo:?}\n\
        {source}"
    )]
    IoReader {
        #[source]
        source: io::Error,
        arquivo: PathBuf,
    },

    #[error("Coluna essencial ausente no arquivo <{arquivo}>: {coluna} (Tipo: {tipo:?})")]
    MissingEssentialColumn {
        arquivo: PathBuf,
        coluna: String,
        tipo: crate::sped_efd::TipoDeArquivo,
    },

    #[error("NFes/CTes CSV files not found in directory!")]
    NoCSVFilesFound,
}

impl SpedError {
    pub fn from_csv(e: csv::Error, arquivo: PathBuf, linha: usize) -> Self {
        if let csv::ErrorKind::UnequalLengths {
            expected_len, len, ..
        } = e.kind()
        {
            return SpedError::ColumnCount {
                arquivo,
                linha,
                esperado: *expected_len as usize,
                encontrado: *len as usize,
            };
        }
        SpedError::Csv(e)
    }
}
