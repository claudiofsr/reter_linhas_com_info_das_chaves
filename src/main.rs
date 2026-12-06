use execution_time::ExecutionTime;
use std::process::ExitCode;

use reter_linhas_com_info_das_chaves::{
    CteComponents, GraphExtension, SpedResult, clear_screen, exibir_orientacoes_auditoria,
    exportar_chaves_faltantes, get_config, get_efd_info, imprimir_chaves_nao_encontradas,
    imprimir_informacao_segregada, imprimir_versao_do_programa, ler_chave_complementar_deste_cte,
    ler_todas_as_nfes_deste_cte, merge_files, processar_saneamento_e_salvar_chaves_invalidas,
    read_csv_files,
};

fn main() -> ExitCode {
    if let Err(err) = run() {
        eprintln!("\n[ERRO CRÍTICO]: {err}");
        return ExitCode::FAILURE;
    }
    ExitCode::SUCCESS
}

fn run() -> SpedResult<()> {
    let timer = ExecutionTime::start();

    // 1. Obter Configurações
    let mut config = get_config()?;

    // 2. Setup inicial
    clear_screen(config.clear)?;
    imprimir_versao_do_programa();

    // 3. Carregamento de Relacionamentos em paralelo
    let (res_cte_nfes, res_cte_comp) = rayon::join(
        || ler_todas_as_nfes_deste_cte("cte_nfes.txt"),
        || {
            ler_chave_complementar_deste_cte(
                "transporte_subcontratado-chaves_complementares_dos_CTes.txt",
            )
        },
    );
    let mut cte_nfes = res_cte_nfes?;
    let cte_complementar = res_cte_comp?;

    // 4. Componentes conexas via DSU (Union-Find) e propagação de NF-es em O(V)
    let cte_components = CteComponents::from_adj(&cte_complementar);
    cte_nfes.expand_nfes_por_componentes(&cte_components);

    // 5. Índice invertido (NFe -> CTes) e injeção no Config
    config.nfe_ctes = cte_nfes.get_nfe_ctes();
    config.cte_nfes = cte_nfes;
    config.cte_components = cte_components;

    if config.verbose {
        println!("{:#?}\n", config);
    }

    // 6. Processamento EFD
    let mut keys_efd = get_efd_info(&config)?;

    println!(
        "\nAnalisando o arquivo SPED EFD Contribuições: {:?}\n",
        config.efd_path
    );

    // 7. Saneamento de Integridade
    processar_saneamento_e_salvar_chaves_invalidas(&mut keys_efd)?;

    // 8. Orientações e estatísticas da EFD
    exibir_orientacoes_auditoria(&config);
    imprimir_informacao_segregada(&keys_efd, "EFD Contribuições", config.efd_keys);

    // 9. Processamento Documentos Fiscais (Paralelo)
    let keys_doc = read_csv_files(&config, &keys_efd)?;

    // 10. Consolidação
    merge_files(&config)?;
    imprimir_informacao_segregada(&keys_doc, "Documentos Fiscais", config.docs_keys);

    // 11. Relatório Final de Ausências
    let chaves_faltantes = imprimir_chaves_nao_encontradas(&keys_efd, &keys_doc);

    if !chaves_faltantes.is_empty() {
        exportar_chaves_faltantes(&chaves_faltantes, &config.target)?;
    }

    println!(" Auditoria concluída com sucesso.\n");
    timer.print_elapsed_time();

    Ok(())
}
