use std::{
    collections::HashMap,
    fs,
    path::{Path, PathBuf},
    sync::atomic::{AtomicUsize, Ordering},
};

use crate::{Config, CteComponents, calcular_dv};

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
