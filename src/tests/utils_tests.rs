use std::{collections::HashSet, fs};

use super::*;
use crate::{
    exportar_chaves_faltantes, imprimir_chaves_nao_encontradas,
    test_common::{chave_ficticia_valida, new_temp_dir},
};

#[test]
fn agrupar_por_modelo_separa_e_ordena_por_modelo() {
    let nfe = chave_ficticia_valida("55", "1");
    let cte = chave_ficticia_valida("57", "2");
    let nf3e = chave_ficticia_valida("66", "3");
    let chaves = HashSet::from([nf3e.clone(), cte.clone(), nfe.clone()]);

    let grupos = agrupar_por_modelo(&chaves);

    assert_eq!(
        grupos.keys().copied().collect::<Vec<_>>(),
        ["55", "57", "66"]
    );
    assert_eq!(grupos["55"], [nfe.as_str()]);
    assert_eq!(grupos["57"], [cte.as_str()]);
    assert_eq!(grupos["66"], [nf3e.as_str()]);
    assert!(agrupar_por_modelo(&HashSet::new()).is_empty());
}

#[test]
fn largura_coluna_documento_respeita_minimo_e_maior_nome() {
    assert_eq!(largura_coluna_documento(&BTreeMap::new()), 9);

    let chaves = HashSet::from([chave_ficticia_valida("55", "1")]);
    let grupos = agrupar_por_modelo(&chaves);
    assert_eq!(
        largura_coluna_documento(&grupos),
        get_modelo_documentos_fiscais("55").chars().count()
    );
}

#[test]
fn chaves_nao_encontradas_retorna_somente_as_ausentes_de_todos_os_modelos() {
    let nfe_ok = chave_ficticia_valida("55", "1");
    let nfe_falta = chave_ficticia_valida("55", "2");
    let cte_falta = chave_ficticia_valida("57", "3");

    let efd = HashSet::from([nfe_ok.clone(), nfe_falta.clone(), cte_falta.clone()]);
    let diretas = HashSet::from([nfe_falta.clone()]);
    let docs = HashSet::from([nfe_ok]);

    let faltantes = imprimir_chaves_nao_encontradas(&efd, &diretas, &docs);

    assert_eq!(faltantes, HashSet::from([nfe_falta, cte_falta]));
}

#[test]
fn exportar_chaves_faltantes_separa_por_modelo_e_ordena() {
    let (dir, _guard) = new_temp_dir("export_ordem");
    let base = dir.join("ZZZ-000000-Saida.csv");

    let nfes: Vec<String> = (1..=3)
        .rev()
        .map(|i| chave_ficticia_valida("55", &i.to_string()))
        .collect();
    let cte = chave_ficticia_valida("57", "9");
    let chaves: HashSet<String> = nfes.iter().cloned().chain([cte.clone()]).collect();

    exportar_chaves_faltantes(&chaves, &base).unwrap();

    let arquivo = |modelo: &str| {
        format!(
            "{}-{}-000000.txt",
            base.display(),
            get_modelo_documentos_fiscais(modelo)
        )
    };

    let mut esperadas = nfes;
    esperadas.sort();
    let gravadas: Vec<String> = fs::read_to_string(arquivo("55"))
        .unwrap()
        .lines()
        .map(String::from)
        .collect();

    assert_eq!(gravadas, esperadas);
    assert_eq!(fs::read_to_string(arquivo("57")).unwrap().trim(), cte);
}

#[test]
fn exportar_chaves_faltantes_vazio_nao_cria_arquivos() {
    let (dir, _guard) = new_temp_dir("export_vazio");

    exportar_chaves_faltantes(&HashSet::new(), &dir.join("ZZZ-000000-Saida.csv")).unwrap();

    assert_eq!(fs::read_dir(&dir).unwrap().count(), 0);
}
