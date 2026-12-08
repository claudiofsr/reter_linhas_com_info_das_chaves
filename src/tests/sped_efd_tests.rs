use std::{collections::HashSet, fs};

use super::*;
use crate::{
    extrair_chave_44, extrair_todas_chaves_44, fmt_tamanho,
    test_common::{chave_ficticia_valida, mock_config, new_temp_dir},
};

#[test]
fn teste_extrair_chave_44() {
    let valida = chave_ficticia_valida("55", "77");
    let com_ruido = format!(" '{valida}' ");
    assert_eq!(extrair_chave_44(&com_ruido), Some(valida.clone()));
    assert_eq!(extrair_chave_44("12345"), None);
    assert_eq!(extrair_chave_44(&format!("{valida}9")), None);
}

#[test]
fn teste_extrair_chave_44_suporta_espacos_e_separadores() {
    let valida = chave_ficticia_valida("55", "123");
    let em_blocos = valida
        .as_bytes()
        .chunks(4)
        .map(|c| std::str::from_utf8(c).unwrap())
        .collect::<Vec<_>>()
        .join(" ");
    let com_tracos = format!("{}-{}-{}", &valida[..14], &valida[14..28], &valida[28..]);

    assert_eq!(extrair_chave_44(&em_blocos), Some(valida.clone()));
    assert_eq!(extrair_chave_44(&com_tracos), Some(valida.clone()));
    assert_eq!(extrair_chave_44(&format!("{valida}, {valida}")), None);
}

#[test]
fn teste_extrair_todas_chaves_44_com_e_sem_apostrofos_e_diversos() {
    let k1 = chave_ficticia_valida("55", "10");
    let k2 = chave_ficticia_valida("57", "20");

    assert_eq!(
        extrair_todas_chaves_44(&format!("'{k1}'")),
        vec![k1.as_str()]
    );
    assert_eq!(extrair_todas_chaves_44(&k1), vec![k1.as_str()]);
    assert_eq!(
        extrair_todas_chaves_44(&format!("{k1}, {k2}")),
        vec![k1.as_str(), k2.as_str()]
    );
    assert_eq!(
        extrair_todas_chaves_44(&format!("'{k1}','{k2}'")),
        vec![k1.as_str(), k2.as_str()]
    );

    assert!(extrair_todas_chaves_44("diversos").is_empty());
    assert!(extrair_todas_chaves_44("*diversos*").is_empty());
    assert!(extrair_todas_chaves_44("<N/D>").is_empty());
    assert!(extrair_todas_chaves_44(&format!("{k1}9")).is_empty());
}

#[test]
fn teste_saneamento_chaves_invalidas_sem_panico() {
    let (dir, _guard) = new_temp_dir("saneamento");

    let nfe_ok = chave_ficticia_valida("55", "1");
    let cte_ok = chave_ficticia_valida("57", "2");
    let ultimo_nfe = if nfe_ok.ends_with('0') { '1' } else { '0' };
    let nfe_bad = format!("{}{ultimo_nfe}", &nfe_ok[..43]);
    let outro_modelo = "35240100000000000100590000000000000000000001".to_string();
    let curta = "12345".to_string();

    let mut keys = HashSet::from([
        nfe_ok.clone(),
        cte_ok.clone(),
        nfe_bad.clone(),
        outro_modelo.clone(),
        curta.clone(),
    ]);

    sanear_chaves_invalidas_em_dir(&mut keys, &dir).unwrap();

    assert!(keys.contains(&nfe_ok));
    assert!(keys.contains(&cte_ok));
    assert!(keys.contains(&outro_modelo));
    assert!(keys.contains(&curta));
    assert!(!keys.contains(&nfe_bad));

    let inv_nfe = fs::read_to_string(dir.join("chaves_invalidas-nfe.txt")).unwrap();
    assert_eq!(inv_nfe.trim(), nfe_bad);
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
    let quoted_nfe = format!("'{nfe_1}'");
    row[idx_chave] = &quoted_nfe;

    let conteudo = format!("{}\n{}\n", headers.join("|"), row.join("|"));
    fs::write(&efd_path, conteudo).unwrap();

    let mut cfg = mock_config(&dir, efd_path, vec![]);
    cfg.nfe_ctes
        .insert(nfe_1.clone(), HashSet::from([cte_rel.clone()]));

    let efd = get_efd_info(&cfg).unwrap();
    assert_eq!(efd.linhas_lidas, 1);
    assert_eq!(efd.chaves_diretas, HashSet::from([nfe_1.clone()]));
    assert!(efd.chaves_totais.contains(&nfe_1));
    assert!(efd.chaves_totais.contains(&cte_rel));

    let efd_invalido = dir.join("efd_invalido.csv");
    fs::write(&efd_invalido, "ColA|ColB\n1|2\n").unwrap();
    cfg.efd_path = efd_invalido;
    assert!(matches!(
        get_efd_info(&cfg),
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
    let efd = get_efd_info(&cfg).unwrap();
    assert_eq!(efd.chaves_diretas, HashSet::from([nfe_1.clone()]));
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
