use std::{collections::HashSet, fs, path::Path};

use super::*;
use crate::{
    Correlacoes, Grafo, extrair_chave_44,
    test_common::{chave_ficticia_valida, mock_config, new_temp_dir},
};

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
    assert_eq!(records[0].get(idx_obs).unwrap(), "Texto   espacado\nLinha2");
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

use crate::{
    ARQUIVO_CTES, ARQUIVO_NFES,
    test_common::{cabecalho_doc, escrever_csv, linha_doc},
};

/// Escreve `documentos_fiscais-ctes.csv` no layout do `read-xml -r`
/// (coluna 2 com as chaves correlacionadas separadas por ", ") e devolve a configuração.
fn config_com_ctes(dir: &Path, linhas: &[(&str, &str)]) -> Config {
    let path = dir.join(ARQUIVO_CTES);
    let registros: Vec<Vec<String>> = linhas
        .iter()
        .map(|&(chave, correlatas)| {
            let chave = format!("'{chave}'");
            linha_doc(&[
                ("chave44_digitos", chave.as_str()),
                ("chave_de_acesso", correlatas),
            ])
        })
        .collect();
    escrever_csv(
        &path,
        b';',
        csv::QuoteStyle::Necessary,
        &cabecalho_doc(),
        &registros,
    );
    mock_config(dir, dir.join("efd.csv"), vec![path])
}

#[test]
fn teste_carregar_correlacoes_layout_read_xml() {
    let (dir, _guard) = new_temp_dir("correlacoes_read_xml");

    let cte_1 = chave_ficticia_valida("57", "1");
    let cte_2 = chave_ficticia_valida("57", "2");
    let cte_3 = chave_ficticia_valida("57", "3");
    let nfe_a = chave_ficticia_valida("55", "10");
    let nfe_b = chave_ficticia_valida("55", "20");
    let nfce = chave_ficticia_valida("65", "30");

    let cfg = config_com_ctes(
        &dir,
        &[
            (&cte_1, &format!("{nfe_a}, {nfe_b}, {cte_2}, {nfce}")),
            (&cte_2, &format!("{cte_1}, {nfe_a}")),
            (&cte_3, "<N/D>"),
        ],
    );

    let correlacoes = carregar_correlacoes(&cfg).unwrap();

    assert_eq!(correlacoes.cte_nfes.len(), 2);
    assert_eq!(
        correlacoes.cte_nfes[&cte_1],
        HashSet::from([nfe_a.clone(), nfe_b])
    );
    assert_eq!(correlacoes.cte_nfes[&cte_2], HashSet::from([nfe_a]));
    assert_eq!(correlacoes.cte_cte.len(), 2);
    assert_eq!(correlacoes.cte_cte[&cte_1], HashSet::from([cte_2.clone()]));
    assert_eq!(correlacoes.cte_cte[&cte_2], HashSet::from([cte_1]));
    assert!(!correlacoes.cte_cte.contains_key(&cte_3));
}

#[test]
fn teste_carregar_correlacoes_cte_citado_sem_linha_propria_entra_no_grafo() {
    let (dir, _guard) = new_temp_dir("correlacoes_cte_anulacao");

    let cte = chave_ficticia_valida("57", "1");
    let cte_anulacao = chave_ficticia_valida("57", "2");
    let cfg = config_com_ctes(&dir, &[(&cte, &cte_anulacao)]);

    let correlacoes = carregar_correlacoes(&cfg).unwrap();

    assert_eq!(
        correlacoes.cte_cte[&cte],
        HashSet::from([cte_anulacao.clone()])
    );
    assert_eq!(correlacoes.cte_cte[&cte_anulacao], HashSet::from([cte]));
}

#[test]
fn teste_carregar_correlacoes_sem_csv_de_ctes_retorna_vazio() {
    let (dir, _guard) = new_temp_dir("correlacoes_sem_ctes");
    let cfg = mock_config(&dir, dir.join("efd.csv"), vec![dir.join(ARQUIVO_NFES)]);

    let correlacoes = carregar_correlacoes(&cfg).unwrap();

    assert!(correlacoes.cte_nfes.is_empty());
    assert!(correlacoes.cte_cte.is_empty());
}

#[test]
fn teste_registrar_correlacoes_conta_chaves_ignoradas() {
    let cte = chave_ficticia_valida("57", "1");
    let cte_2 = chave_ficticia_valida("57", "2");
    let nfe = chave_ficticia_valida("55", "3");
    let nfce = chave_ficticia_valida("65", "4");
    let invalida_dv = |k: &str| {
        let ultimo = if k.ends_with('0') { '1' } else { '0' };
        format!("{}{ultimo}", &k[..43])
    };
    let mut correlacoes = Correlacoes::default();

    // Autoaresta é descartada; NFC-e (65) e NF-e com DV inválido são contadas como ignoradas.
    let col2 = format!("{cte}, {cte_2}, {nfe}, {nfce}, {}", invalida_dv(&nfe));
    assert_eq!(
        registrar_correlacoes(&format!("'{cte}'"), &col2, &mut correlacoes),
        2
    );
    assert_eq!(correlacoes.cte_nfes[&cte], HashSet::from([nfe.clone()]));
    assert_eq!(correlacoes.cte_cte[&cte], HashSet::from([cte_2.clone()]));

    // Coluna 1 vazia ou sem chave: ignorada sem contar; chave própria inválida: conta 1.
    assert_eq!(registrar_correlacoes("<N/D>", &nfe, &mut correlacoes), 0);
    assert_eq!(
        registrar_correlacoes(&invalida_dv(&cte), &nfe, &mut correlacoes),
        1
    );
    assert_eq!(
        registrar_correlacoes(&format!("'{nfe}'"), &cte, &mut correlacoes),
        1
    );
    assert_eq!(correlacoes.cte_nfes.len(), 1);
    assert_eq!(correlacoes.cte_cte.len(), 2);
}

/// Regra de retenção vigente: a linha de uma NF-e irmã é retida porque a coluna 2 cita o CT-e
/// do filtro, mas a chave dela só conta como encontrada se estiver na coluna 1 e no filtro.
#[test]
fn teste_regressao_linha_irma_retida_pela_coluna2_nao_conta_como_encontrada() {
    let (dir, _guard) = new_temp_dir("linha_irma");

    let cte = chave_ficticia_valida("57", "1");
    let nfe_alvo = chave_ficticia_valida("55", "10");
    let nfe_irma = chave_ficticia_valida("55", "20");

    let linha_nfe = |chave: &str| {
        linha_doc(&[
            ("chave44_digitos", format!("'{chave}'").as_str()),
            ("chave_de_acesso", cte.as_str()),
        ])
    };
    let path_nfes = dir.join(ARQUIVO_NFES);
    escrever_csv(
        &path_nfes,
        b';',
        csv::QuoteStyle::Necessary,
        &cabecalho_doc(),
        &[linha_nfe(&nfe_alvo), linha_nfe(&nfe_irma)],
    );

    let mut cfg = config_com_ctes(&dir, &[(&cte, &format!("{nfe_alvo}, {nfe_irma}"))]);
    cfg.arquivos_csv.push(path_nfes);

    let filtro = HashSet::from([cte.clone(), nfe_alvo.clone()]);
    let docs = processar_arquivos_csv(&cfg, &filtro).unwrap();

    assert_eq!(docs.chaves_encontradas, HashSet::from([cte, nfe_alvo]));
    assert_eq!(docs.total_linhas_retidas, 3);
}

#[test]
fn teste_regressao_campos_sao_copiados_sem_alteracao() {
    let (dir, _guard) = new_temp_dir("campos_intactos");
    let cte = chave_ficticia_valida("57", "1");
    let observacao = "a  b\n\nc\t\td \n e";

    let path = dir.join(ARQUIVO_CTES);
    escrever_csv(
        &path,
        b';',
        csv::QuoteStyle::Necessary,
        &cabecalho_doc(),
        &[linha_doc(&[
            ("chave44_digitos", format!("'{cte}'").as_str()),
            ("observacoes_gerais", observacao),
        ])],
    );
    let cfg = mock_config(&dir, dir.join("efd.csv"), vec![path]);

    processar_arquivos_csv(&cfg, &HashSet::from([cte])).unwrap();
    mesclar_arquivos_temporarios(&cfg).unwrap();

    let mut rdr = csv::ReaderBuilder::new()
        .delimiter(b';')
        .from_path(&cfg.target)
        .unwrap();
    let registro = rdr.records().next().unwrap().unwrap();
    assert_eq!(
        registro.get(crate::test_common::indice_doc("observacoes_gerais")),
        Some(observacao)
    );
}

#[test]
fn teste_regressao_merge_nao_sobrescreve_arquivo_consolidado_existente() {
    let (dir, _guard) = new_temp_dir("merge_existente");
    let cte = chave_ficticia_valida("57", "1");
    let cfg = config_com_ctes(&dir, &[(&cte, "<N/D>")]);

    processar_arquivos_csv(&cfg, &HashSet::from([cte])).unwrap();
    fs::write(&cfg.target, "ORIGINAL").unwrap();

    let res = mesclar_arquivos_temporarios(&cfg);

    assert!(matches!(
        res,
        Err(SpedError::Io(ref e)) if e.kind() == std::io::ErrorKind::AlreadyExists
    ));
    assert_eq!(fs::read_to_string(&cfg.target).unwrap(), "ORIGINAL");
    assert!(!cfg.temp_path(&cfg.arquivos_csv[0]).exists());
}

/// Regressão do diagnóstico em dados reais: a NF-e citada apenas por um CT-e (`cte_w`)
/// pertence também aos CT-es da mesma componente (`cte_x`), mesmo sem constar da linha de `cte_x`.
#[test]
fn teste_regressao_nfe_do_cte_irmao_propaga_pela_componente() {
    let (dir, _guard) = new_temp_dir("nfe_cte_irmao");

    let cte_x = chave_ficticia_valida("57", "1");
    let cte_w = chave_ficticia_valida("57", "2");
    let nfe_y = chave_ficticia_valida("55", "10");

    let cfg = config_com_ctes(&dir, &[(&cte_x, &cte_w), (&cte_w, &nfe_y)]);
    let Correlacoes { cte_nfes, cte_cte } = carregar_correlacoes(&cfg).unwrap();
    assert!(!cte_nfes.contains_key(&cte_x));

    let grafo = Grafo::new(cte_nfes, &cte_cte);

    assert_eq!(grafo.cte_nfes[&cte_x], HashSet::from([nfe_y.clone()]));
    assert_eq!(grafo.nfe_ctes[&nfe_y], HashSet::from([cte_x, cte_w]));
}

#[test]
fn teste_transitividade_cte_cte_propaga_nfes() {
    let (dir, _guard) = new_temp_dir("transitividade");

    let cte_a = chave_ficticia_valida("57", "1");
    let cte_b = chave_ficticia_valida("57", "2");
    let cte_c = chave_ficticia_valida("57", "3");
    let nfe_1 = chave_ficticia_valida("55", "100");

    let cfg = config_com_ctes(
        &dir,
        &[(&cte_a, &format!("{cte_b}, {nfe_1}")), (&cte_b, &cte_c)],
    );
    let Correlacoes { cte_nfes, cte_cte } = carregar_correlacoes(&cfg).unwrap();

    let grafo = Grafo::new(cte_nfes, &cte_cte);

    assert!(grafo.cte_nfes[&cte_c].contains(&nfe_1));
    assert_eq!(grafo.nfe_ctes[&nfe_1].len(), 3);
}
