use std::{collections::HashSet, fs};

use super::*;
use crate::{
    Chave, Grafo, MapaChaves, fmt_tamanho,
    test_common::{chave_ficticia_valida, mock_config, new_temp_dir},
};

#[test]
fn teste_saneamento_chaves_invalidas_sem_panico() {
    let (dir, _guard) = new_temp_dir("saneamento");
    let nfe_ok = chave_ficticia_valida("55", "1");
    let cte_ok = chave_ficticia_valida("57", "2");
    let outro_modelo = chave_ficticia_valida("59", "3");

    let ultimo = if nfe_ok.as_str().ends_with('0') {
        '1'
    } else {
        '0'
    };
    let nfe_bad = Chave::new(&format!("{}{ultimo}", &nfe_ok.as_str()[..43])).unwrap();

    let mut keys = HashSet::from([nfe_ok, cte_ok, nfe_bad, outro_modelo]);
    sanear_chaves_invalidas_em_dir(&mut keys, &dir).unwrap();

    assert!(keys.contains(&nfe_ok));
    assert!(keys.contains(&cte_ok));
    assert!(keys.contains(&outro_modelo));
    assert!(!keys.contains(&nfe_bad));

    let inv_nfe = fs::read_to_string(dir.join("chaves_invalidas-nfe.txt")).unwrap();
    assert_eq!(inv_nfe.trim(), nfe_bad.as_str());
    assert!(!dir.join("chaves_invalidas-cte.txt").exists());
}

#[test]
fn teste_get_efd_info_e_validacao_colunas() {
    let (dir, _guard) = new_temp_dir("efd_info");
    let efd_path = dir.join("efd.csv");
    let headers: Vec<&str> = COLUNAS_EFD.iter().map(|&(_, v)| v).collect();
    let idx_chave = headers
        .iter()
        .position(|&h| h == buscar_coluna(COLUNAS_EFD, "chave_documento").unwrap())
        .unwrap();

    let nfe_1 = chave_ficticia_valida("55", "10");
    let cte_rel = chave_ficticia_valida("57", "20");

    let mut row = vec!["x"; headers.len()];
    row[idx_chave] = nfe_1.as_str();
    let conteudo = format!("{}\n{}\n", headers.join("|"), row.join("|"));
    fs::write(&efd_path, conteudo).unwrap();

    let mut cfg = mock_config(&dir, efd_path, vec![]);
    let grafo = Grafo::new(
        MapaChaves::from([(cte_rel, HashSet::from([nfe_1]))]),
        &MapaChaves::new(),
    );

    let efd = get_efd_info(&cfg, &grafo).unwrap();
    assert_eq!(efd.linhas_lidas, 1);
    assert_eq!(efd.chaves_diretas, HashSet::from([nfe_1]));
    assert!(efd.chaves_totais.contains(&nfe_1));
    assert!(efd.chaves_totais.contains(&cte_rel));

    let efd_invalido = dir.join("efd_invalido.csv");
    fs::write(&efd_invalido, "ColA|ColB\n1|2\n").unwrap();
    cfg.efd_path = efd_invalido;
    assert!(matches!(
        get_efd_info(&cfg, &grafo),
        Err(SpedError::MissingEssentialColumn { .. })
    ));
}

#[test]
fn teste_regressao_get_efd_info_com_chave_formatada_com_espacos() {
    let (dir, _guard) = new_temp_dir("efd_espacos");
    let efd_path = dir.join("efd_espacos.csv");
    let headers: Vec<&str> = COLUNAS_EFD.iter().map(|&(_, v)| v).collect();
    let idx_chave = headers
        .iter()
        .position(|&h| h == buscar_coluna(COLUNAS_EFD, "chave_documento").unwrap())
        .unwrap();

    let nfe_1 = chave_ficticia_valida("55", "777");
    let nfe_formatada = nfe_1
        .as_str()
        .as_bytes()
        .chunks(4)
        .map(|c| std::str::from_utf8(c).unwrap())
        .collect::<Vec<_>>()
        .join(" ");

    let mut row = vec!["x"; headers.len()];
    row[idx_chave] = &nfe_formatada;
    let conteudo = format!("{}\n{}\n", headers.join("|"), row.join("|"));
    fs::write(&efd_path, conteudo).unwrap();

    let cfg = mock_config(&dir, efd_path, vec![]);
    let efd = get_efd_info(&cfg, &Grafo::default()).unwrap();
    assert_eq!(efd.chaves_diretas, HashSet::from([nfe_1]));
    assert_eq!(efd.chaves_totais, HashSet::from([nfe_1]));
}

#[test]
fn teste_chaves_nao_encontradas_e_exportacao_em_blocos() {
    let (dir, _guard) = new_temp_dir("exportar");
    let mut keys_efd = HashSet::new();
    for i in 1..=905 {
        keys_efd.insert(chave_ficticia_valida("55", &i.to_string()));
    }

    let presente = chave_ficticia_valida("55", "1");
    let keys_doc = HashSet::from([presente]);
    let faltantes = imprimir_chaves_nao_encontradas(&keys_efd, &keys_efd, &keys_doc);
    assert_eq!(faltantes.len(), 904);

    let target_base = dir.join("ZZZ-000000-Saida.csv");
    exportar_chaves_faltantes(&faltantes, &target_base).unwrap();

    let doc_nome = get_modelo_documentos_fiscais("55");
    let arq0 = dir.join(format!("ZZZ-000000-Saida.csv-{doc_nome}-000000.txt"));
    let arq1 = dir.join(format!("ZZZ-000000-Saida.csv-{doc_nome}-000900.txt"));
    assert_eq!(fs::read_to_string(arq0).unwrap().lines().count(), 900);
    assert_eq!(fs::read_to_string(arq1).unwrap().lines().count(), 4);
}

#[test]
fn teste_colunas_efd_integridade_estatica() {
    assert_eq!(COLUNAS_EFD.len(), 39);
    let mut chaves = HashSet::with_capacity(COLUNAS_EFD.len());
    let mut nomes = HashSet::with_capacity(COLUNAS_EFD.len());

    for &(chave, nome) in COLUNAS_EFD {
        assert!(!chave.trim().is_empty());
        assert!(!nome.trim().is_empty());
        assert!(
            chaves.insert(chave),
            "Chave duplicada em COLUNAS_EFD: {chave}"
        );
        assert!(nomes.insert(nome), "Nome duplicado em COLUNAS_EFD: {nome}");
    }

    assert!(buscar_coluna(COLUNAS_EFD, "chave_documento").is_some());
    assert!(buscar_coluna(COLUNAS_EFD, "inexistente").is_none());
}

#[test]
fn teste_fmt_milhares() {
    assert_eq!(fmt_milhares(0), "0");
    assert_eq!(fmt_milhares(999), "999");
    assert_eq!(fmt_milhares(1000), "1.000");
    assert_eq!(fmt_milhares(1_234_567), "1.234.567");
}

#[test]
fn teste_fmt_tamanho() {
    assert_eq!(fmt_tamanho(512), "512 B");
    assert_eq!(fmt_tamanho(1536), "1.50 KB");
    assert_eq!(fmt_tamanho(2 * 1024 * 1024), "2.00 MB");
}

/// Regressão: o saneamento de DV alcança apenas os modelos 55 e 57. Chaves de
/// outros modelos permanecem no filtro mesmo com DV inválido — a EFD é a fonte
/// da verdade e não se descarta documento por regra de modelo alheia.
#[test]
fn teste_saneamento_preserva_outros_modelos_mesmo_com_dv_invalido() {
    let (dir, _guard) = new_temp_dir("saneamento_outros_modelos");

    let dv_errado = |chave: Chave| {
        let s = chave.as_str();
        let ultimo = if s.ends_with('0') { '1' } else { '0' };
        Chave::new(&format!("{}{ultimo}", &s[..43])).unwrap()
    };

    let cfe = dv_errado(chave_ficticia_valida("59", "1"));
    let nf3e = dv_errado(chave_ficticia_valida("66", "2"));
    assert!(!cfe.dv_valido() && !nf3e.dv_valido());

    let mut keys = HashSet::from([cfe, nf3e]);
    sanear_chaves_invalidas_em_dir(&mut keys, &dir).unwrap();

    assert_eq!(keys, HashSet::from([cfe, nf3e]));
    assert!(!dir.join("chaves_invalidas-nfe.txt").exists());
    assert!(!dir.join("chaves_invalidas-cte.txt").exists());
}
