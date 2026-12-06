use std::{collections::HashSet, fs, path::Path};

use super::*;
use crate::{
    CteComponents, GraphExtension, extrair_chave_44,
    test_common::{chave_ficticia_valida, mock_config, new_temp_dir},
};

#[test]
fn teste_regressao_cte_duplicado_preserva_todas_nfes() {
    let (dir, _guard) = new_temp_dir("cte_duplicado");
    let path = dir.join("cte_nfes.txt");

    let cte_1 = chave_ficticia_valida("57", "1");
    let nfe_a = chave_ficticia_valida("55", "10");
    let nfe_b = chave_ficticia_valida("55", "20");

    fs::write(&path, format!("{cte_1};{nfe_a}\n{cte_1};{nfe_b}\n")).unwrap();

    let mapa = carregar_mapa_cte_nfes(&path).unwrap();
    let nfes = mapa.get(&cte_1).unwrap();
    assert_eq!(nfes.len(), 2);
    assert!(nfes.contains(&nfe_a));
    assert!(nfes.contains(&nfe_b));
}

#[test]
fn teste_transitividade_e_propagacao_cte_nfes() {
    let (dir, _guard) = new_temp_dir("transitividade");
    let p_nfes = dir.join("cte_nfes.txt");
    let p_comp = dir.join("cte_comp.txt");

    let cte_a = chave_ficticia_valida("57", "1");
    let cte_b = chave_ficticia_valida("57", "2");
    let cte_c = chave_ficticia_valida("57", "3");
    let nfe_1 = chave_ficticia_valida("55", "100");

    fs::write(&p_nfes, format!("{cte_a};{nfe_1}\n")).unwrap();
    fs::write(&p_comp, format!("{cte_a};{cte_b}\n{cte_b};{cte_c}\n")).unwrap();

    let mut cte_nfes = carregar_mapa_cte_nfes(&p_nfes).unwrap();
    let cte_comp = carregar_grafo_cte_complementar(&p_comp).unwrap();

    let cte_components = CteComponents::from_adj(&cte_comp);
    cte_nfes.expand_nfes_por_componentes(&cte_components);
    let nfe_ctes = cte_nfes.get_nfe_ctes();

    assert!(cte_nfes.get(&cte_c).unwrap().contains(&nfe_1));
    assert_eq!(nfe_ctes.get(&nfe_1).unwrap().len(), 3);
}

#[test]
fn teste_regressao_read_csv_files_e_merge_multilinha_e_duplicatas() {
    let (dir, _guard) = new_temp_dir("merge_csv");
    let csv1 = dir.join("2024-CTe-Destinatario.csv");
    let csv2 = dir.join("2024-NFe-Emitente.csv");

    let headers: Vec<&str> = COLUNAS_DOC.iter().map(|&(_, v)| v).collect();
    let idx_chave = headers
        .iter()
        .position(|&h| h == buscar_coluna(COLUNAS_DOC, "chave44_digitos").unwrap())
        .unwrap();
    let idx_obs = headers
        .iter()
        .position(|&h| h == buscar_coluna(COLUNAS_DOC, "observacoes").unwrap())
        .unwrap();

    let nfe_1 = chave_ficticia_valida("55", "1");
    let nfe_2 = chave_ficticia_valida("55", "2");
    let nfe_fora = chave_ficticia_valida("55", "99");

    let escrever_doc = |path: &Path, linhas: Vec<(&str, &str)>| {
        let mut wtr = csv::WriterBuilder::new()
            .delimiter(b';')
            .from_path(path)
            .unwrap();
        wtr.write_record(&headers).unwrap();
        for (chave, obs) in linhas {
            let mut row = vec!["val"; headers.len()];
            let quoted = format!("'{chave}'");
            row[idx_chave] = &quoted;
            row[idx_obs] = obs;
            wtr.write_record(&row).unwrap();
        }
        wtr.flush().unwrap();
    };

    escrever_doc(
        &csv1,
        vec![
            (&nfe_1, "Texto   espacado\nLinha2"),
            (&nfe_fora, "Nao deve aparecer"),
        ],
    );
    escrever_doc(
        &csv2,
        vec![
            (&nfe_1, "Texto   espacado\nLinha2"),
            (&nfe_2, "Outro texto\nLinha2"),
        ],
    );

    let cfg = mock_config(&dir, dir.join("efd.csv"), vec![csv1.clone(), csv2.clone()]);
    let filter = HashSet::from([nfe_1.clone(), nfe_2.clone()]);

    let docs = processar_arquivos_csv(&cfg, &filter).unwrap();
    assert_eq!(docs.chaves_encontradas, filter);
    assert_eq!(docs.total_itens_lidos, 4);
    assert_eq!(docs.total_linhas_retidas, 3);

    let merge = mesclar_arquivos_temporarios(&cfg).unwrap();
    assert_eq!(merge.registros_dados, 2);
    assert_eq!(merge.duplicatas_removidas, 1);
    assert!(merge.tamanho_bytes > 0);

    assert!(!cfg.temp_path(&csv1).exists());
    assert!(!cfg.temp_path(&csv2).exists());

    let mut rdr = csv::ReaderBuilder::new()
        .delimiter(b';')
        .has_headers(true)
        .from_path(&cfg.target)
        .unwrap();

    assert_eq!(rdr.headers().unwrap().len(), headers.len());
    let records: Vec<csv::StringRecord> = rdr.records().map(|r| r.unwrap()).collect();
    assert_eq!(records.len(), 2);
    assert_eq!(records[0].get(idx_obs).unwrap(), "Texto espacado\nLinha2");
    assert_eq!(records[1].get(idx_obs).unwrap(), "Outro texto\nLinha2");
}

#[test]
fn teste_read_csv_files_propaga_erro_coluna_ausente() {
    let (dir, _guard) = new_temp_dir("csv_erro");
    let csv_ruim = dir.join("2024-NFe-Emitente.csv");
    fs::write(&csv_ruim, "Col1;Col2\na;b\n").unwrap();

    let cfg = mock_config(&dir, dir.join("efd.csv"), vec![csv_ruim.clone()]);
    let res = processar_arquivos_csv(&cfg, &HashSet::new());

    assert!(matches!(res, Err(SpedError::InvalidHeader { .. })));
    assert!(!cfg.temp_path(&csv_ruim).exists());
}

#[test]
fn teste_process_csv_retencao_pela_coluna2() {
    let (dir, _guard) = new_temp_dir("coluna2");
    let csv_path = dir.join("2024-CTe-Destinatario.csv");

    let headers: Vec<&str> = COLUNAS_DOC.iter().map(|&(_, v)| v).collect();
    let idx_col1 = headers
        .iter()
        .position(|&h| h == buscar_coluna(COLUNAS_DOC, "chave44_digitos").unwrap())
        .unwrap();
    let idx_col2 = headers
        .iter()
        .position(|&h| h == buscar_coluna(COLUNAS_DOC, "chave_de_acesso").unwrap())
        .unwrap();

    let cte_1 = chave_ficticia_valida("57", "1");
    let cte_2 = chave_ficticia_valida("57", "2");
    let cte_3 = chave_ficticia_valida("57", "3");
    let cte_4 = chave_ficticia_valida("57", "4");

    let nfe_alvo_1 = chave_ficticia_valida("55", "101");
    let nfe_alvo_2 = chave_ficticia_valida("55", "102");
    let nfe_outra = chave_ficticia_valida("55", "999");

    {
        let mut wtr = csv::WriterBuilder::new()
            .delimiter(b';')
            .from_path(&csv_path)
            .unwrap();
        wtr.write_record(&headers).unwrap();

        let linhas = [
            (format!("'{cte_1}'"), "diversos".to_string()),
            (format!("'{cte_2}'"), "*diversos*".to_string()),
            (format!("'{cte_3}'"), nfe_alvo_1.clone()),
            (cte_4.clone(), format!("'{nfe_alvo_2}', '{nfe_outra}'")),
        ];

        for (c1, c2) in linhas {
            let mut row = vec!["val"; headers.len()];
            row[idx_col1] = &c1;
            row[idx_col2] = &c2;
            wtr.write_record(&row).unwrap();
        }
        wtr.flush().unwrap();
    }

    let cfg = mock_config(&dir, dir.join("efd.csv"), vec![csv_path]);
    let filter = HashSet::from([nfe_alvo_1, nfe_alvo_2]);

    let docs = processar_arquivos_csv(&cfg, &filter).unwrap();
    assert!(docs.chaves_encontradas.is_empty());
    assert_eq!(docs.total_linhas_retidas, 2);

    mesclar_arquivos_temporarios(&cfg).unwrap();

    let mut rdr = csv::ReaderBuilder::new()
        .delimiter(b';')
        .has_headers(true)
        .from_path(&cfg.target)
        .unwrap();

    let records: Vec<csv::StringRecord> = rdr.records().map(|r| r.unwrap()).collect();
    assert_eq!(records.len(), 2);
    assert_eq!(
        extrair_chave_44(records[0].get(idx_col1).unwrap()),
        Some(cte_3)
    );
    assert_eq!(
        extrair_chave_44(records[1].get(idx_col1).unwrap()),
        Some(cte_4)
    );
}

#[test]
fn teste_colunas_doc_integridade_estatica() {
    assert_eq!(COLUNAS_DOC.len(), 56);

    let mut chaves = HashSet::with_capacity(COLUNAS_DOC.len());
    let mut nomes = HashSet::with_capacity(COLUNAS_DOC.len());
    for &(chave, nome) in COLUNAS_DOC {
        assert!(!chave.trim().is_empty());
        assert!(!nome.trim().is_empty());
        assert!(
            chaves.insert(chave),
            "Chave duplicada em COLUNAS_DOC: {chave}"
        );
        assert!(nomes.insert(nome), "Nome duplicado em COLUNAS_DOC: {nome}");
    }

    assert!(buscar_coluna(COLUNAS_DOC, "chave44_digitos").is_some());
    assert!(buscar_coluna(COLUNAS_DOC, "chave_de_acesso").is_some());
    assert!(buscar_coluna(COLUNAS_DOC, "inexistente").is_none());
}

#[test]
fn teste_validar_colunas_csv_sucesso_e_erros() {
    let dummy_path = Path::new("doc_ficticio.csv");
    let esperadas: Vec<&str> = COLUNAS_DOC.iter().map(|&(_, v)| v).collect();

    let rec_ok: csv::StringRecord = esperadas.iter().copied().collect();
    assert!(validar_colunas_csv(&rec_ok, dummy_path).is_ok());

    let rec_vazio = csv::StringRecord::new();
    assert!(matches!(
        validar_colunas_csv(&rec_vazio, dummy_path),
        Err(SpedError::InvalidHeader { ref detalhe, .. }) if detalhe.contains("vazio")
    ));

    let mut com_branco = esperadas.clone();
    com_branco[0] = "   ";
    let rec_branco: csv::StringRecord = com_branco.into_iter().collect();
    assert!(matches!(
        validar_colunas_csv(&rec_branco, dummy_path),
        Err(SpedError::InvalidHeader { ref detalhe, .. }) if detalhe.contains("em branco")
    ));

    let mut com_duplicada = esperadas.clone();
    com_duplicada[1] = esperadas[0];
    let rec_duplicada: csv::StringRecord = com_duplicada.into_iter().collect();
    assert!(matches!(
        validar_colunas_csv(&rec_duplicada, dummy_path),
        Err(SpedError::InvalidHeader { ref detalhe, .. }) if detalhe.contains("duplicada")
    ));

    let rec_ausente: csv::StringRecord = esperadas[..esperadas.len() - 1].iter().copied().collect();
    assert!(matches!(
        validar_colunas_csv(&rec_ausente, dummy_path),
        Err(SpedError::InvalidHeader { ref detalhe, .. }) if detalhe.contains("Ausentes")
    ));

    let mut com_extra = esperadas.clone();
    com_extra.push("Coluna Extra Inesperada");
    let rec_extra: csv::StringRecord = com_extra.into_iter().collect();
    assert!(matches!(
        validar_colunas_csv(&rec_extra, dummy_path),
        Err(SpedError::InvalidHeader { ref detalhe, .. }) if detalhe.contains("Inesperadas")
    ));

    let mut ordem_trocada = esperadas;
    ordem_trocada.swap(0, 1);
    let rec_trocado: csv::StringRecord = ordem_trocada.into_iter().collect();
    assert!(matches!(
        validar_colunas_csv(&rec_trocado, dummy_path),
        Err(SpedError::InvalidHeader { ref detalhe, .. })
            if detalhe.contains("Ordem das colunas diverge na posição 1")
    ));
}

#[test]
fn teste_regressao_read_csv_files_rejeita_ordem_ou_coluna_extra() {
    let (dir, _guard) = new_temp_dir("ordem_divergente");
    let csv_ok = dir.join("2024-CTe-Destinatario.csv");
    let csv_trocado = dir.join("2024-NFe-Emitente.csv");

    let headers_ok: Vec<&str> = COLUNAS_DOC.iter().map(|&(_, v)| v).collect();
    let mut headers_trocados = headers_ok.clone();
    headers_trocados.swap(0, 1);

    let escrever_com_header = |path: &Path, hdrs: &[&str]| {
        let mut wtr = csv::WriterBuilder::new()
            .delimiter(b';')
            .from_path(path)
            .unwrap();
        wtr.write_record(hdrs).unwrap();
        let row = vec!["val"; hdrs.len()];
        wtr.write_record(&row).unwrap();
        wtr.flush().unwrap();
    };

    escrever_com_header(&csv_ok, &headers_ok);
    escrever_com_header(&csv_trocado, &headers_trocados);

    let cfg = mock_config(
        &dir,
        dir.join("efd.csv"),
        vec![csv_ok.clone(), csv_trocado.clone()],
    );
    let res = processar_arquivos_csv(&cfg, &HashSet::new());

    assert!(matches!(
        res,
        Err(SpedError::InvalidHeader { ref detalhe, .. })
            if detalhe.contains("Ordem das colunas diverge na posição 1")
    ));
    assert!(!cfg.temp_path(&csv_ok).exists());
    assert!(!cfg.temp_path(&csv_trocado).exists());
}

#[test]
fn teste_regressao_ler_cte_nfes_e_complementares_ignora_dv_invalido() {
    let (dir, _guard) = new_temp_dir("dv_txt");
    let p_nfes = dir.join("cte_nfes.txt");
    let p_comp = dir.join("cte_comp.txt");

    let cte_ok = chave_ficticia_valida("57", "1");
    let cte_ok2 = chave_ficticia_valida("57", "2");
    let nfe_ok = chave_ficticia_valida("55", "10");

    let invalida_dv = |k: &str| {
        let ultimo = if k.ends_with('0') { '1' } else { '0' };
        format!("{}{ultimo}", &k[..43])
    };
    let cte_bad = invalida_dv(&cte_ok);
    let nfe_bad = invalida_dv(&nfe_ok);

    fs::write(
        &p_nfes,
        format!("{cte_ok};{nfe_bad};{nfe_ok}\n{cte_bad};{nfe_ok}\n"),
    )
    .unwrap();
    fs::write(&p_comp, format!("{cte_ok};{cte_ok2}\n{cte_ok};{cte_bad}\n")).unwrap();

    let mapa_nfes = carregar_mapa_cte_nfes(&p_nfes).unwrap();
    assert_eq!(mapa_nfes.len(), 1);
    assert_eq!(mapa_nfes.get(&cte_ok).unwrap(), &HashSet::from([nfe_ok]));

    let mapa_comp = carregar_grafo_cte_complementar(&p_comp).unwrap();
    assert_eq!(mapa_comp.len(), 2);
    assert_eq!(mapa_comp.get(&cte_ok).unwrap(), &HashSet::from([cte_ok2]));
    assert!(!mapa_comp.contains_key(&cte_bad));
}

#[test]
fn teste_regressao_process_csv_rejeita_linha_com_colunas_desiguais() {
    let (dir, _guard) = new_temp_dir("linha_desigual");
    let csv_path = dir.join("2025-NFe-Emitente.csv");

    let headers: Vec<&str> = COLUNAS_DOC.iter().map(|&(_, v)| v).collect();
    let row_curta = vec!["val"; headers.len() - 1];

    let conteudo = format!("{}\n{}\n", headers.join(";"), row_curta.join(";"));
    fs::write(&csv_path, conteudo).unwrap();

    let cfg = mock_config(&dir, dir.join("efd.csv"), vec![csv_path.clone()]);
    let res = processar_arquivos_csv(&cfg, &HashSet::new());

    assert!(matches!(
        res,
        Err(SpedError::ColumnCount {
            linha: 2,
            esperado: 56,
            encontrado: 55,
            ..
        })
    ));
    assert!(!cfg.temp_path(&csv_path).exists());
}
