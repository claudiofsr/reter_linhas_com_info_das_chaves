//! Testes com os layouts reais dos CSVs do ReceitaNet-BX (EFD Contribuições e Documentos
//! Fiscais NF-e / CT-e / outros modelos), reproduzidos com dados inteiramente fictícios.

use std::{collections::HashSet, fs, path::Path};

use crate::{
    ARQUIVO_CTES, ARQUIVO_NFES, COLUNAS_EFD, Correlacoes, CteComponents, GraphExtension,
    carregar_correlacoes, extrair_chave_44, get_efd_info, imprimir_chaves_nao_encontradas,
    mesclar_arquivos_temporarios, processar_arquivos_csv, search_csv_files,
    test_common::{
        CABECALHO_EFD, cabecalho_doc, chave_ficticia_valida, escrever_csv, formatar_chave_efd,
        indice_doc, linha_doc, linha_efd, mock_config, new_temp_dir,
    },
    validar_chave_acesso, validar_colunas_efd,
};

const DESCRICAO_NCM: &str = "Ventiladores; de mesa, \"de parede\" e de teto";

fn escrever_efd(path: &Path, linhas: &[Vec<String>]) {
    escrever_csv(
        path,
        b'|',
        csv::QuoteStyle::NonNumeric,
        &CABECALHO_EFD,
        linhas,
    );
}

fn escrever_doc(path: &Path, linhas: &[Vec<String>]) {
    escrever_csv(
        path,
        b';',
        csv::QuoteStyle::Necessary,
        &cabecalho_doc(),
        linhas,
    );
}

/// Linha de CT-e (`documentos_fiscais-ctes.csv`): chave própria entre apóstrofos e NF-es referenciadas.
fn linha_cte(chave: &str, referenciadas: &str, observacoes: &str) -> Vec<String> {
    let chave = format!("'{chave}'");
    linha_doc(&[
        ("cnpj_contribuinte", "99.999.999/0001-99"),
        ("nome_contribuinte", "TRANSPORTADORA FICTICIA LTDA"),
        ("entrada_ou_saida", "Saída"),
        (
            "modelo_descricao",
            "Conhecimento de Transporte Eletrônico CT-e",
        ),
        ("chave44_digitos", chave.as_str()),
        ("chave_de_acesso", referenciadas),
        ("observacoes_gerais", observacoes),
    ])
}

/// Linha de item de NF-e ou de outro modelo (`documentos_fiscais-nfes.csv`).
fn linha_item_nf(chave: &str, descricao_ncm: &str) -> Vec<String> {
    let chave = format!("'{chave}'");
    linha_doc(&[
        ("cnpj_contribuinte", "88.888.888/0001-88"),
        ("nome_contribuinte", "INDUSTRIA FICTICIA LTDA"),
        ("entrada_ou_saida", "Saída"),
        ("modelo_descricao", "Nota Fiscal Eletrônica"),
        ("chave44_digitos", chave.as_str()),
        ("codigo_ncm", "84145110"),
        ("descricao_ncm", descricao_ncm),
        ("valor_total", "1955.93"),
    ])
}

#[test]
fn efd_layout_real_contem_todas_as_colunas_essenciais() {
    for &(_, nome) in COLUNAS_EFD {
        assert!(CABECALHO_EFD.contains(&nome), "coluna ausente: {nome}");
    }

    let cabecalho: csv::StringRecord = CABECALHO_EFD.iter().copied().collect();
    validar_colunas_efd(&cabecalho, Path::new("efd.csv"), false).unwrap();
}

#[test]
fn chave_formatada_da_efd_preserva_a_chave_original() {
    let chave = chave_ficticia_valida("55", "600547");
    let formatada = formatar_chave_efd(&chave);

    assert!(formatada.starts_with("35-2401-00.000.000/0001-00-55-000-000.000.000-000.600.547-"));
    assert_eq!(extrair_chave_44(&formatada), Some(chave));
}

#[test]
fn efd_layout_real_extrai_chaves_formatadas_e_ignora_linhas_sem_chave() {
    let (dir, _guard) = new_temp_dir("efd_layout_real");
    let efd_path = dir.join("Info do Contribuinte EFD Contribuicoes.csv");

    let nfe_a = chave_ficticia_valida("55", "600547");
    let nfe_b = chave_ficticia_valida("55", "600549");
    let nfe_c = chave_ficticia_valida("55", "600550");
    let (fmt_a, fmt_b, fmt_c) = (
        formatar_chave_efd(&nfe_a),
        formatar_chave_efd(&nfe_b),
        formatar_chave_efd(&nfe_c),
    );

    escrever_efd(
        &efd_path,
        &[
            linha_efd(&[("chave_documento", fmt_a.as_str())]),
            linha_efd(&[("chave_documento", fmt_b.as_str()), ("num_item", "1")]),
            linha_efd(&[("chave_documento", fmt_b.as_str()), ("num_item", "2")]),
            linha_efd(&[
                ("chave_documento", fmt_c.as_str()),
                ("cnpj_participante", "77.777.777/0001-77"),
                ("cpf_participante", ""),
            ]),
            linha_efd(&[("chave_documento", "")]),
        ],
    );

    let cfg = mock_config(&dir, efd_path, vec![]);
    let efd = get_efd_info(&cfg).unwrap();

    assert_eq!(efd.linhas_lidas, 5);
    assert_eq!(efd.chaves_diretas, HashSet::from([nfe_a, nfe_b, nfe_c]));
    assert_eq!(efd.chaves_totais, efd.chaves_diretas);
    assert!(
        efd.chaves_diretas
            .iter()
            .all(|k| validar_chave_acesso(k).is_ok())
    );
}

#[test]
fn docs_layout_real_retem_cte_nfe_e_outros_modelos_preservando_campos() {
    let (dir, _guard) = new_temp_dir("docs_layout_real");

    let cte_1 = chave_ficticia_valida("57", "473193");
    let cte_2 = chave_ficticia_valida("57", "472998");
    let cte_3 = chave_ficticia_valida("57", "474914");
    let nfe_1 = chave_ficticia_valida("55", "291355");
    let nfe_2 = chave_ficticia_valida("55", "291267");
    let nfe_fora = chave_ficticia_valida("55", "999999");
    let nf3e = chave_ficticia_valida("66", "100");

    let obs = "Nr. Nota(s) Fiscal(is): 111111  222222   333333 LOAD ID: 0001 Subcontratado: TRANSPORTADOR FICTICIO - 111.111.111-11 Rua Exemplo, 1 - Cidade - SP";
    let obs_normalizada = "Nr. Nota(s) Fiscal(is): 111111 222222 333333 LOAD ID: 0001 Subcontratado: TRANSPORTADOR FICTICIO - 111.111.111-11 Rua Exemplo, 1 - Cidade - SP";

    // cte_1: retido pela coluna 1; cte_2: retido porque referencia nfe_2 (coluna 2); cte_3: descartado.
    escrever_doc(
        &dir.join(ARQUIVO_CTES),
        &[
            linha_cte(&cte_1, &nfe_fora, obs),
            linha_cte(&cte_2, &format!("{nfe_2}, {nfe_fora}"), "Outra observacao"),
            linha_cte(&cte_3, &nfe_fora, "Nao deve aparecer"),
        ],
    );
    escrever_doc(
        &dir.join(ARQUIVO_NFES),
        &[
            linha_item_nf(&nfe_1, DESCRICAO_NCM),
            linha_item_nf(&nfe_fora, "Descartada"),
            linha_item_nf(&nf3e, "Energia elétrica"),
        ],
    );

    let arquivos = search_csv_files(&dir).unwrap();
    assert_eq!(arquivos.len(), 2);

    let cfg = mock_config(&dir, dir.join("efd.csv"), arquivos);
    let filtro = HashSet::from([cte_1.clone(), nfe_1.clone(), nfe_2.clone(), nf3e.clone()]);

    let docs = processar_arquivos_csv(&cfg, &filtro).unwrap();
    assert_eq!(
        docs.chaves_encontradas,
        HashSet::from([cte_1.clone(), nfe_1.clone(), nf3e.clone()])
    );
    assert_eq!((docs.total_itens_lidos, docs.total_linhas_retidas), (6, 4));

    let merge = mesclar_arquivos_temporarios(&cfg).unwrap();
    assert_eq!((merge.registros_dados, merge.duplicatas_removidas), (4, 0));

    let mut rdr = csv::ReaderBuilder::new()
        .delimiter(b';')
        .from_path(&cfg.target)
        .unwrap();
    assert_eq!(rdr.headers().unwrap().len(), 56);
    let registros: Vec<csv::StringRecord> = rdr.records().map(|r| r.unwrap()).collect();

    // Ordem: CT-es antes das NF-es.
    let idx_chave = indice_doc("chave44_digitos");
    let chaves: Vec<String> = registros
        .iter()
        .filter_map(|r| extrair_chave_44(r.get(idx_chave)?))
        .collect();
    assert_eq!(chaves, [cte_1, cte_2, nfe_1, nf3e]);

    assert_eq!(
        registros[0].get(indice_doc("observacoes_gerais")).unwrap(),
        obs_normalizada
    );
    assert!(
        registros[1]
            .get(indice_doc("chave_de_acesso"))
            .unwrap()
            .contains(&nfe_2)
    );
    assert_eq!(
        registros[2].get(indice_doc("descricao_ncm")).unwrap(),
        DESCRICAO_NCM
    );
}

#[test]
fn fluxo_completo_correlaciona_pelo_csv_de_ctes_e_aponta_chaves_faltantes() {
    let (dir, _guard) = new_temp_dir("fluxo_completo");

    let nfe_1 = chave_ficticia_valida("55", "600547");
    let cte_1 = chave_ficticia_valida("57", "473193");
    let cte_2 = chave_ficticia_valida("57", "473194");

    let efd_path = dir.join("Info do Contribuinte EFD Contribuicoes.csv");
    escrever_efd(
        &efd_path,
        &[linha_efd(&[(
            "chave_documento",
            formatar_chave_efd(&nfe_1).as_str(),
        )])],
    );

    // Somente o CT-e complementar (cte_2) consta nos Documentos Fiscais; sua coluna 2 correlaciona
    // o CT-e original (cte_1) e a NF-e, como o `read-xml -r` grava.
    let doc_path = dir.join(ARQUIVO_CTES);
    escrever_doc(
        &doc_path,
        &[linha_cte(
            &cte_2,
            &format!("{cte_1}, {nfe_1}"),
            "Observacao",
        )],
    );

    let mut config = mock_config(&dir, efd_path, vec![doc_path]);
    let Correlacoes {
        mut cte_nfes,
        cte_cte,
    } = carregar_correlacoes(&config).unwrap();
    let componentes = CteComponents::from_adj(&cte_cte);
    cte_nfes.expand_nfes_por_componentes(&componentes);

    config.nfe_ctes = cte_nfes.get_nfe_ctes();
    config.cte_nfes = cte_nfes;
    config.cte_components = componentes;

    let efd = get_efd_info(&config).unwrap();
    assert_eq!(efd.chaves_diretas, HashSet::from([nfe_1.clone()]));
    assert_eq!(
        efd.chaves_totais,
        HashSet::from([nfe_1.clone(), cte_1.clone(), cte_2.clone()])
    );

    let docs = processar_arquivos_csv(&config, &efd.chaves_totais).unwrap();
    assert_eq!(docs.chaves_encontradas, HashSet::from([cte_2]));
    mesclar_arquivos_temporarios(&config).unwrap();

    let faltantes = imprimir_chaves_nao_encontradas(
        &efd.chaves_totais,
        &efd.chaves_diretas,
        &docs.chaves_encontradas,
    );
    assert_eq!(faltantes, HashSet::from([nfe_1, cte_1]));
}

#[test]
fn search_csv_files_ignora_diretorios_e_arquivos_fora_do_padrao() {
    let (dir, _guard) = new_temp_dir("busca_csv");

    fs::create_dir(dir.join(ARQUIVO_CTES)).unwrap();
    for nome in [
        ARQUIVO_NFES,
        "2024-NFe-Emitente.csv",
        "Info do Contribuinte EFD Contribuicoes.csv",
    ] {
        fs::write(dir.join(nome), "").unwrap();
    }

    let nomes: Vec<String> = search_csv_files(&dir)
        .unwrap()
        .iter()
        .map(|p| p.file_name().unwrap().to_string_lossy().into_owned())
        .collect();

    assert_eq!(nomes, [ARQUIVO_NFES]);
}
