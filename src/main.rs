use execution_time::ExecutionTime;
use std::process::ExitCode;

use reter_linhas_com_info_das_chaves::{
    CteComponents, GraphExtension, SpedResult, carregar_grafo_cte_complementar,
    carregar_mapa_cte_nfes, clear_screen, exibir_orientacoes_auditoria, exportar_chaves_faltantes,
    fmt_milhares, fmt_tamanho, get_config, get_efd_info, imprimir_chaves_nao_encontradas,
    imprimir_informacao_segregada, imprimir_versao_do_programa, mesclar_arquivos_temporarios,
    processar_arquivos_csv, sanear_chaves_invalidas,
};

const ARQUIVO_CTE_NFES: &str = "cte_nfes.txt";
const ARQUIVO_CTE_COMPLEMENTAR: &str =
    "transporte_subcontratado-chaves_complementares_dos_CTes.txt";

fn main() -> ExitCode {
    if let Err(err) = run() {
        eprintln!("\n[ERRO CRÍTICO]: {err}");
        return ExitCode::FAILURE;
    }
    ExitCode::SUCCESS
}

fn run() -> SpedResult<()> {
    let timer = ExecutionTime::start();

    let mut config = get_config()?;
    clear_screen(config.clear)?;
    imprimir_versao_do_programa();

    // [1/4] Arquivos de Entrada e Relacionamentos
    println!("[1/4] Arquivos de Entrada e Relacionamentos\n");
    println!("  CSVs de Documentos Fiscais encontrados:");
    for (i, path) in config.arquivos_csv.iter().enumerate() {
        println!("    [{:02}] {}", i + 1, path.display());
    }
    println!();

    let (res_cte_nfes, res_cte_comp) = rayon::join(
        || carregar_mapa_cte_nfes(ARQUIVO_CTE_NFES),
        || carregar_grafo_cte_complementar(ARQUIVO_CTE_COMPLEMENTAR),
    );
    let mut cte_nfes = res_cte_nfes?;
    let cte_complementar = res_cte_comp?;

    let cte_components = CteComponents::from_adj(&cte_complementar);
    cte_nfes.expand_nfes_por_componentes(&cte_components);

    config.nfe_ctes = cte_nfes.get_nfe_ctes();
    config.cte_nfes = cte_nfes;
    config.cte_components = cte_components;

    if config.verbose {
        println!("{config:#?}\n");
    }

    // [2/4] SPED EFD Contribuições
    println!("\n[2/4] SPED EFD Contribuições\n");
    println!("  Arquivo: {}", config.efd_path.display());

    let mut efd = get_efd_info(&config)?;
    sanear_chaves_invalidas(&mut efd.chaves_totais)?;
    efd.chaves_diretas.retain(|k| efd.chaves_totais.contains(k));

    let correlacionadas = efd
        .chaves_totais
        .len()
        .saturating_sub(efd.chaves_diretas.len());
    println!(
        "  Linhas lidas: {} | Chaves diretas: {} | Correlacionadas (+CT-e/NF-e): +{} | Filtro total: {}\n",
        fmt_milhares(efd.linhas_lidas),
        fmt_milhares(efd.chaves_diretas.len()),
        fmt_milhares(correlacionadas),
        fmt_milhares(efd.chaves_totais.len()),
    );
    imprimir_informacao_segregada(&efd.chaves_totais, "EFD Contribuições", config.efd_keys);

    // [3/4] Documentos Fiscais
    println!("[3/4] Documentos Fiscais (NF-e / CT-e)\n");
    exibir_orientacoes_auditoria();

    let docs = processar_arquivos_csv(&config, &efd.chaves_totais)?;
    let merge = mesclar_arquivos_temporarios(&config)?;

    println!(
        "  Consolidado: <{}> | {} registros de dados | {} duplicata(s) removida(s) | {}\n",
        config.target.display(),
        fmt_milhares(merge.registros_dados),
        fmt_milhares(merge.duplicatas_removidas),
        fmt_tamanho(merge.tamanho_bytes),
    );
    imprimir_informacao_segregada(
        &docs.chaves_encontradas,
        "Documentos Fiscais",
        config.docs_keys,
    );

    // [4/4] Cruzamento e Resultado Final
    println!("[4/4] Cruzamento e Resultado Final\n");
    let chaves_faltantes = imprimir_chaves_nao_encontradas(
        &efd.chaves_totais,
        &efd.chaves_diretas,
        &docs.chaves_encontradas,
    );

    if !chaves_faltantes.is_empty() {
        exportar_chaves_faltantes(&chaves_faltantes, &config.target)?;
    }

    println!("\nAuditoria concluída com sucesso.\n");
    timer.print_elapsed_time();

    Ok(())
}
