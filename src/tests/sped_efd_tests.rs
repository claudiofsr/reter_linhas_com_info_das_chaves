use super::*;
use crate::{COLUNAS_DOC, COLUNAS_EFD, CteComponents, GraphExtension, calcular_dv, coluna_doc};
use std::sync::atomic::{AtomicUsize, Ordering};

static COUNTER: AtomicUsize = AtomicUsize::new(0);

struct TempDirGuard(PathBuf);
impl Drop for TempDirGuard {
    fn drop(&mut self) {
        let _ = fs::remove_dir_all(&self.0);
    }
}

fn new_temp_dir(nome: &str) -> (PathBuf, TempDirGuard) {
    let id = COUNTER.fetch_add(1, Ordering::Relaxed);
    let dir = std::env::temp_dir().join(format!("reter_test_{nome}_{}_{id}", std::process::id()));
    let _ = fs::remove_dir_all(&dir);
    fs::create_dir_all(&dir).unwrap();
    (dir.clone(), TempDirGuard(dir))
}

fn mock_config(dir: &Path, efd_path: PathBuf, arquivos_csv: Vec<PathBuf>) -> Config {
    Config {
        clear: false,
        docs_keys: false,
        efd_keys: false,
        efd_path,
        verbose: false,
        arquivos_csv,
        target: dir.join("ZZZ-000000-Resultado.csv"),
        colunas_efd: &COLUNAS_EFD,
        colunas_doc: COLUNAS_DOC,
        nfe_ctes: HashMap::new(),
        cte_nfes: HashMap::new(),
        cte_components: CteComponents::default(),
    }
}

fn chave_ficticia_valida(modelo: &str, serie_num: &str) -> String {
    let corpo = format!("35240100000000000100{modelo}{serie_num:0>21}");
    assert_eq!(corpo.len(), 43);
    let dv = calcular_dv(&corpo).unwrap();
    format!("{corpo}{dv}")
}

#[test]
fn teste_regressao_cte_duplicado_preserva_todas_nfes() {
    let (dir, _guard) = new_temp_dir("cte_duplicado");
    let path = dir.join("cte_nfes.txt");

    let cte_1 = chave_ficticia_valida("57", "1");
    let nfe_a = chave_ficticia_valida("55", "10");
    let nfe_b = chave_ficticia_valida("55", "20");

    // Mesmo CT-e em duas linhas distintas com NF-es diferentes
    fs::write(&path, format!("{cte_1};{nfe_a}\n{cte_1};{nfe_b}\n")).unwrap();

    let mapa = ler_todas_as_nfes_deste_cte(path.to_string_lossy().into_owned()).unwrap();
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

    let mut cte_nfes = ler_todas_as_nfes_deste_cte(p_nfes.to_string_lossy().into_owned()).unwrap();
    let cte_comp = ler_chave_complementar_deste_cte(p_comp.to_string_lossy().into_owned()).unwrap();

    let cte_components = CteComponents::from_adj(&cte_comp);
    cte_nfes.expand_nfes_por_componentes(&cte_components);
    let nfe_ctes = cte_nfes.get_nfe_ctes();

    assert!(cte_nfes.get(&cte_c).unwrap().contains(&nfe_1));
    assert_eq!(nfe_ctes.get(&nfe_1).unwrap().len(), 3);
}

#[test]
fn teste_extrair_chave_44() {
    let valida = chave_ficticia_valida("55", "77");
    let com_ruido = format!(" '{valida}' ");
    assert_eq!(extrair_chave_44(&com_ruido), Some(valida.clone()));
    assert_eq!(extrair_chave_44("12345"), None);
    assert_eq!(extrair_chave_44(&format!("{valida}9")), None);
}

#[test]
fn teste_saneamento_chaves_invalidas_sem_panico() {
    let (dir, _guard) = new_temp_dir("saneamento");

    let nfe_ok = chave_ficticia_valida("55", "1");
    let cte_ok = chave_ficticia_valida("57", "2");
    // Altera último dígito para invalidar o DV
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

    processar_saneamento_e_salvar_chaves_invalidas_em_dir(&mut keys, &dir).unwrap();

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

    let headers: Vec<&str> = COLUNAS_EFD.values().copied().collect();
    let idx_chave = headers
        .iter()
        .position(|&h| h == *COLUNAS_EFD.get("chave_documento").unwrap())
        .unwrap();

    let nfe_1 = chave_ficticia_valida("55", "10");
    let cte_rel = chave_ficticia_valida("57", "20");

    let mut row = vec!["x"; headers.len()];
    let quoted_nfe = format!("'{nfe_1}'");
    row[idx_chave] = &quoted_nfe;

    let conteudo = format!("{}\n{}\n", headers.join("|"), row.join("|"));
    fs::write(&efd_path, conteudo).unwrap();

    let mut cfg = mock_config(&dir, efd_path.clone(), vec![]);
    cfg.nfe_ctes
        .insert(nfe_1.clone(), HashSet::from([cte_rel.clone()]));

    let keys = get_efd_info(&cfg).unwrap();
    assert!(keys.contains(&nfe_1));
    assert!(keys.contains(&cte_rel));

    // Testa erro quando coluna essencial está ausente
    let efd_invalido = dir.join("efd_invalido.csv");
    fs::write(&efd_invalido, "ColA|ColB\n1|2\n").unwrap();
    cfg.efd_path = efd_invalido;
    assert!(matches!(
        get_efd_info(&cfg),
        Err(SpedError::MissingEssentialColumn { .. })
    ));
}

#[test]
fn teste_regressao_read_csv_files_e_merge_multilinha_e_duplicatas() {
    let (dir, _guard) = new_temp_dir("merge_csv");
    let csv1 = dir.join("2024-CTe-Destinatario.csv");
    let csv2 = dir.join("2024-NFe-Emitente.csv");

    let headers: Vec<&str> = COLUNAS_DOC.iter().map(|&(_, v)| v).collect();
    let idx_chave = headers
        .iter()
        .position(|&h| h == coluna_doc(COLUNAS_DOC, "chave44_digitos").unwrap())
        .unwrap();
    let idx_obs = headers
        .iter()
        .position(|&h| h == coluna_doc(COLUNAS_DOC, "observacoes").unwrap())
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

    // csv1 tem registro com campo multilinha e espaços duplos + chave ignorada
    escrever_doc(
        &csv1,
        vec![
            (&nfe_1, "Texto   espacado\nLinha2"),
            (&nfe_fora, "Nao deve aparecer"),
        ],
    );
    // csv2 repete o registro de nfe_1 (deve deduplicar) e adiciona nfe_2 terminando com "\nLinha2"
    escrever_doc(
        &csv2,
        vec![
            (&nfe_1, "Texto   espacado\nLinha2"),
            (&nfe_2, "Outro texto\nLinha2"),
        ],
    );

    let cfg = mock_config(&dir, dir.join("efd.csv"), vec![csv1.clone(), csv2.clone()]);
    let filter = HashSet::from([nfe_1.clone(), nfe_2.clone()]);

    let encontradas = read_csv_files(&cfg, &filter).unwrap();
    assert_eq!(encontradas, filter);

    merge_files(&cfg).unwrap();

    // Arquivos temporários devem ter sido removidos
    assert!(!Path::new(&cfg.to_hash(&csv1)).exists());
    assert!(!Path::new(&cfg.to_hash(&csv2)).exists());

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
    let res = read_csv_files(&cfg, &HashSet::new());

    assert!(matches!(res, Err(SpedError::InvalidHeader { .. })));
    assert!(!Path::new(&cfg.to_hash(&csv_ruim)).exists());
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

    let faltantes = imprimir_chaves_nao_encontradas(&keys_efd, &keys_doc);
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
fn teste_process_csv_retencao_pela_coluna2() {
    let (dir, _guard) = new_temp_dir("coluna2");
    let csv_path = dir.join("2024-CTe-Destinatario.csv");

    let headers: Vec<&str> = COLUNAS_DOC.iter().map(|&(_, v)| v).collect();
    let idx_col1 = headers
        .iter()
        .position(|&h| h == coluna_doc(COLUNAS_DOC, "chave44_digitos").unwrap())
        .unwrap();
    let idx_col2 = headers
        .iter()
        .position(|&h| h == coluna_doc(COLUNAS_DOC, "chave_de_acesso").unwrap())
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

    let encontradas = read_csv_files(&cfg, &filter).unwrap();
    // Nenhuma das chaves da Coluna 1 estava no filtro
    assert!(encontradas.is_empty());

    merge_files(&cfg).unwrap();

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

    assert!(coluna_doc(COLUNAS_DOC, "chave44_digitos").is_some());
    assert!(coluna_doc(COLUNAS_DOC, "chave_de_acesso").is_some());
    assert!(coluna_doc(COLUNAS_DOC, "inexistente").is_none());
}

#[test]
fn teste_validar_colunas_csv_sucesso_e_erros() {
    let dummy_path = Path::new("doc_ficticio.csv");
    let esperadas: Vec<&str> = COLUNAS_DOC.iter().map(|&(_, v)| v).collect();

    // 1. Cabeçalho exato e na mesma ordem
    let rec_ok: csv::StringRecord = esperadas.iter().copied().collect();
    assert!(validar_colunas_csv(&rec_ok, dummy_path).is_ok());

    // 2. Cabeçalho vazio
    let rec_vazio = csv::StringRecord::new();
    assert!(matches!(
        validar_colunas_csv(&rec_vazio, dummy_path),
        Err(SpedError::InvalidHeader { ref detalhe, .. }) if detalhe.contains("vazio")
    ));

    // 3. Coluna com nome em branco
    let mut com_branco = esperadas.clone();
    com_branco[0] = "   ";
    let rec_branco: csv::StringRecord = com_branco.into_iter().collect();
    assert!(matches!(
        validar_colunas_csv(&rec_branco, dummy_path),
        Err(SpedError::InvalidHeader { ref detalhe, .. }) if detalhe.contains("em branco")
    ));

    // 4. Coluna duplicada
    let mut com_duplicada = esperadas.clone();
    com_duplicada[1] = esperadas[0];
    let rec_duplicada: csv::StringRecord = com_duplicada.into_iter().collect();
    assert!(matches!(
        validar_colunas_csv(&rec_duplicada, dummy_path),
        Err(SpedError::InvalidHeader { ref detalhe, .. }) if detalhe.contains("duplicada")
    ));

    // 5. Coluna ausente
    let rec_ausente: csv::StringRecord = esperadas[..esperadas.len() - 1].iter().copied().collect();
    assert!(matches!(
        validar_colunas_csv(&rec_ausente, dummy_path),
        Err(SpedError::InvalidHeader { ref detalhe, .. }) if detalhe.contains("Ausentes")
    ));

    // 6. Coluna extra inesperada
    let mut com_extra = esperadas.clone();
    com_extra.push("Coluna Extra Inesperada");
    let rec_extra: csv::StringRecord = com_extra.into_iter().collect();
    assert!(matches!(
        validar_colunas_csv(&rec_extra, dummy_path),
        Err(SpedError::InvalidHeader { ref detalhe, .. }) if detalhe.contains("Inesperadas")
    ));

    // 7. Mesmas colunas, porém com ordem trocada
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
    let res = read_csv_files(&cfg, &HashSet::new());

    assert!(matches!(
        res,
        Err(SpedError::InvalidHeader { ref detalhe, .. })
            if detalhe.contains("Ordem das colunas diverge na posição 1")
    ));
    assert!(!Path::new(&cfg.to_hash(&csv_ok)).exists());
    assert!(!Path::new(&cfg.to_hash(&csv_trocado)).exists());
}
