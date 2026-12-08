use std::collections::{HashMap, HashSet};

use super::*;

fn conjunto(itens: &[&str]) -> HashSet<String> {
    itens.iter().map(|s| s.to_string()).collect()
}

#[test]
fn grafo_expande_nfes_pela_componente_e_inverte_o_indice() {
    let cte_nfes = MapaChaves::from([("cte_w".to_string(), conjunto(&["nfe_y"]))]);
    let cte_cte = MapaChaves::from([("cte_x".to_string(), conjunto(&["cte_w"]))]);

    let grafo = Grafo::new(cte_nfes, &cte_cte);

    assert_eq!(grafo.cte_nfes["cte_x"], conjunto(&["nfe_y"]));
    assert_eq!(grafo.nfe_ctes["nfe_y"], conjunto(&["cte_w", "cte_x"]));
}

/// NF-es de um mesmo CT-e não são correlatas entre si.
#[test]
fn grafo_correlaciona_nfe_com_ctes_e_nao_com_nfes_irmas() {
    let cte_nfes = MapaChaves::from([("cte_1".to_string(), conjunto(&["nfe_a", "nfe_b"]))]);
    let cte_cte = MapaChaves::from([("cte_1".to_string(), conjunto(&["cte_2"]))]);
    let grafo = Grafo::new(cte_nfes, &cte_cte);

    let mut da_nfe = HashSet::new();
    grafo.adicionar_correlacionadas("nfe_a", &mut da_nfe);
    assert_eq!(da_nfe, conjunto(&["cte_1", "cte_2"]));

    let mut do_cte = HashSet::new();
    grafo.adicionar_correlacionadas("cte_2", &mut do_cte);
    assert_eq!(do_cte, conjunto(&["cte_1", "nfe_a", "nfe_b"]));

    let mut desconhecida = HashSet::new();
    grafo.adicionar_correlacionadas("outra", &mut desconhecida);
    assert!(desconhecida.is_empty());
}

/// Gerador pseudoaleatório determinístico (xorshift64): dispensa dependências.
struct Xorshift(u64);

impl Xorshift {
    fn proximo(&mut self, limite: usize) -> usize {
        self.0 ^= self.0 << 13;
        self.0 ^= self.0 >> 7;
        self.0 ^= self.0 << 17;
        (self.0 % limite as u64) as usize
    }
}

/// Oráculo ingênuo: busca em profundidade nas arestas CT-e <-> CT-e, sem direção.
fn alcance(arestas: &MapaChaves, inicio: &str) -> HashSet<String> {
    let mut vizinhos: HashMap<&str, Vec<&str>> = HashMap::new();
    for (de, paras) in arestas {
        for para in paras {
            vizinhos.entry(de).or_default().push(para);
            vizinhos.entry(para).or_default().push(de);
        }
    }

    let mut visitados = HashSet::from([inicio.to_string()]);
    let mut pilha = vec![inicio];
    while let Some(atual) = pilha.pop() {
        for &vizinho in vizinhos.get(atual).into_iter().flatten() {
            if visitados.insert(vizinho.to_string()) {
                pilha.push(vizinho);
            }
        }
    }
    visitados
}

/// Guarda de regressão: em centenas de grafos aleatórios, o resultado do DSU coincide
/// com o de uma busca ingênua, e o índice inverso é consistente com o direto.
#[test]
fn propriedade_grafo_coincide_com_o_oraculo_em_grafos_aleatorios() {
    const CTES: usize = 12;
    let ctes: Vec<String> = (0..CTES).map(|i| format!("cte_{i:02}")).collect();

    for semente in 1..=300u64 {
        let mut rng = Xorshift(semente.wrapping_mul(0x9E37_79B9_7F4A_7C15));

        let mut cte_cte = MapaChaves::new();
        for _ in 0..rng.proximo(14) {
            let (a, b) = (rng.proximo(CTES), rng.proximo(CTES));
            cte_cte
                .entry(ctes[a].clone())
                .or_default()
                .insert(ctes[b].clone());
        }
        let mut cte_nfes = MapaChaves::new();
        for _ in 0..rng.proximo(16) {
            let (cte, nfe) = (rng.proximo(CTES), rng.proximo(8));
            cte_nfes
                .entry(ctes[cte].clone())
                .or_default()
                .insert(format!("nfe_{nfe}"));
        }

        let grafo = Grafo::new(cte_nfes.clone(), &cte_cte);

        for cte in &ctes {
            let componente = alcance(&cte_cte, cte);

            let esperado: HashSet<String> = componente
                .iter()
                .filter_map(|c| cte_nfes.get(c))
                .flatten()
                .cloned()
                .collect();
            let obtido = grafo.cte_nfes.get(cte).cloned().unwrap_or_default();
            assert_eq!(obtido, esperado, "NF-es de {cte} (semente {semente})");

            let relacionados: HashSet<String> = grafo
                .componentes
                .related_ctes(cte)
                .iter()
                .cloned()
                .collect();
            let esperados = if componente.len() > 1 {
                componente
            } else {
                HashSet::new()
            };
            assert_eq!(
                relacionados, esperados,
                "componente de {cte} (semente {semente})"
            );
        }

        for (nfe, ctes_da_nfe) in &grafo.nfe_ctes {
            for cte in ctes_da_nfe {
                assert!(
                    grafo.cte_nfes[cte].contains(nfe),
                    "{nfe} sem {cte} (semente {semente})"
                );
            }
        }
        let direto: usize = grafo.cte_nfes.values().map(HashSet::len).sum();
        let inverso: usize = grafo.nfe_ctes.values().map(HashSet::len).sum();
        assert_eq!(direto, inverso, "semente {semente}");
    }
}
