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

    #[error("Cabeçalho CSV inválido em {arquivo:?}: {detalhe}")]
    InvalidHeader { arquivo: PathBuf, detalhe: String },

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
        tipo: crate::TipoDeArquivo,
    },

    #[error(
        "Nenhum CSV de Documentos Fiscais encontrado no diretório (esperado: {} e/ou {})!",
        crate::ARQUIVO_CTES,
        crate::ARQUIVO_NFES
    )]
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
