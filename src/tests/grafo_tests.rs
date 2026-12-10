use std::collections::{HashMap, HashSet};

use super::*;

fn cte(n: u32) -> Chave {
    Chave::new(&format!("1111111111111111111157{n:022}")).unwrap()
}

fn nfe(n: u32) -> Chave {
    Chave::new(&format!("1111111111111111111155{n:022}")).unwrap()
}

fn conectar(grafo: &mut MapaChaves, de: Chave, para: Chave) {
    grafo.entry(de).or_default().insert(para);
}

fn validar_grupo_conexo(comps: &CteComponents, membros: &[Chave]) {
    for &membro in membros {
        let grupo = comps.related_ctes(membro);
        assert_eq!(grupo.len(), membros.len(), "tamanho da componente");
        for &outro in membros {
            assert!(grupo.contains(&outro), "membro ausente da componente");
        }
    }
}

#[test]
fn grafo_expande_nfes_pela_componente_e_inverte_o_indice() {
    let cte_nfes = MapaChaves::from([(cte(1), HashSet::from([nfe(1)]))]);
    let cte_cte = MapaChaves::from([(cte(2), HashSet::from([cte(1)]))]);
    let grafo = Grafo::new(cte_nfes, &cte_cte);

    assert_eq!(grafo.cte_nfes[&cte(2)], HashSet::from([nfe(1)]));
    assert_eq!(grafo.nfe_ctes[&nfe(1)], HashSet::from([cte(1), cte(2)]));
}

/// NF-es de um mesmo CT-e não são correlatas entre si.
#[test]
fn grafo_correlaciona_nfe_com_ctes_e_nao_com_nfes_irmas() {
    let cte_nfes = MapaChaves::from([(cte(1), HashSet::from([nfe(1), nfe(2)]))]);
    let cte_cte = MapaChaves::from([(cte(1), HashSet::from([cte(2)]))]);
    let grafo = Grafo::new(cte_nfes, &cte_cte);

    let mut da_nfe = HashSet::new();
    grafo.adicionar_correlacionadas(nfe(1), &mut da_nfe);
    assert_eq!(da_nfe, HashSet::from([cte(1), cte(2)]));

    let mut do_cte = HashSet::new();
    grafo.adicionar_correlacionadas(cte(2), &mut do_cte);
    assert_eq!(do_cte, HashSet::from([cte(1), nfe(1), nfe(2)]));

    let mut desconhecida = HashSet::new();
    grafo.adicionar_correlacionadas(nfe(99), &mut desconhecida);
    assert!(desconhecida.is_empty());
}

#[test]
fn dsu_componentes_heterogeneas_e_propagacao() {
    let mut grafo = MapaChaves::new();

    // Singleton isolado.
    grafo.insert(cte(0), HashSet::new());

    // Par simples.
    conectar(&mut grafo, cte(1), cte(2));

    // Cadeia linear.
    conectar(&mut grafo, cte(3), cte(4));
    conectar(&mut grafo, cte(4), cte(5));

    // Ciclo com ramificação.
    conectar(&mut grafo, cte(6), cte(7));
    conectar(&mut grafo, cte(6), cte(8));
    conectar(&mut grafo, cte(8), cte(9));
    conectar(&mut grafo, cte(9), cte(10));
    conectar(&mut grafo, cte(10), cte(7));

    // Estrela: hub + 7 folhas.
    for i in 12..=18 {
        conectar(&mut grafo, cte(11), cte(i));
    }

    // Rede densa com ponte entre dois ramos (12 nós).
    for (a, b) in [
        (19, 20),
        (20, 21),
        (20, 22),
        (21, 23),
        (22, 23),
        (23, 24),
        (24, 25),
        (25, 26),
        (25, 27),
        (26, 28),
        (27, 29),
        (28, 30),
        (29, 30),
    ] {
        conectar(&mut grafo, cte(a), cte(b));
    }

    let comps = CteComponents::from_adj(&grafo);

    assert!(comps.related_ctes(cte(0)).is_empty());
    validar_grupo_conexo(&comps, &[cte(1), cte(2)]);
    validar_grupo_conexo(&comps, &[cte(3), cte(4), cte(5)]);
    validar_grupo_conexo(&comps, &[cte(6), cte(7), cte(8), cte(9), cte(10)]);
    validar_grupo_conexo(&comps, &(11..=18).map(cte).collect::<Vec<_>>());
    validar_grupo_conexo(&comps, &(19..=30).map(cte).collect::<Vec<_>>());

    // Sem vazamento entre componentes independentes.
    assert!(!comps.related_ctes(cte(19)).contains(&cte(6)));
    assert_eq!(comps.cte_to_comp.len(), 30);

    // Propagação de NF-es na rede de 12 nós + índice invertido.
    let mut cte_nfes = MapaChaves::from([
        (cte(19), HashSet::from([nfe(1)])),
        (cte(30), HashSet::from([nfe(2)])),
    ]);
    cte_nfes.expand_nfes_por_componentes(&comps);
    assert_eq!(
        cte_nfes.get(&cte(24)).unwrap(),
        &HashSet::from([nfe(1), nfe(2)])
    );

    let nfe_ctes = cte_nfes.get_nfe_ctes();
    assert_eq!(nfe_ctes.get(&nfe(1)).unwrap().len(), 12);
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
fn alcance(arestas: &MapaChaves, inicio: Chave) -> HashSet<Chave> {
    let mut vizinhos: HashMap<Chave, Vec<Chave>> = HashMap::new();
    for (&de, paras) in arestas {
        for &para in paras {
            vizinhos.entry(de).or_default().push(para);
            vizinhos.entry(para).or_default().push(de);
        }
    }

    let mut visitados = HashSet::from([inicio]);
    let mut pilha = vec![inicio];

    while let Some(atual) = pilha.pop() {
        for &vizinho in vizinhos.get(&atual).into_iter().flatten() {
            if visitados.insert(vizinho) {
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
    let ctes: Vec<Chave> = (1..=CTES as u32).map(cte).collect();

    for semente in 1..=300u64 {
        let mut rng = Xorshift(semente.wrapping_mul(0x9E37_79B9_7F4A_7C15));

        let mut cte_cte = MapaChaves::new();
        for _ in 0..rng.proximo(14) {
            let (a, b) = (rng.proximo(CTES), rng.proximo(CTES));
            cte_cte.entry(ctes[a]).or_default().insert(ctes[b]);
        }

        let mut cte_nfes = MapaChaves::new();
        for _ in 0..rng.proximo(16) {
            let (c, n) = (rng.proximo(CTES), rng.proximo(8));
            cte_nfes
                .entry(ctes[c])
                .or_default()
                .insert(nfe(n as u32 + 1));
        }

        let grafo = Grafo::new(cte_nfes.clone(), &cte_cte);

        for &atual in &ctes {
            let componente = alcance(&cte_cte, atual);
            let esperado: HashSet<Chave> = componente
                .iter()
                .filter_map(|c| cte_nfes.get(c))
                .flatten()
                .copied()
                .collect();
            let obtido = grafo.cte_nfes.get(&atual).cloned().unwrap_or_default();
            assert_eq!(obtido, esperado, "NF-es de {atual} (semente {semente})");

            let relacionados: HashSet<Chave> = grafo
                .componentes
                .related_ctes(atual)
                .iter()
                .copied()
                .collect();
            let esperados = if componente.len() > 1 {
                componente
            } else {
                HashSet::new()
            };
            assert_eq!(relacionados, esperados, "componente (semente {semente})");
        }

        for (nfe_atual, ctes_da_nfe) in &grafo.nfe_ctes {
            for cte_atual in ctes_da_nfe {
                assert!(grafo.cte_nfes[cte_atual].contains(nfe_atual));
            }
        }

        let direto: usize = grafo.cte_nfes.values().map(HashSet::len).sum();
        let inverso: usize = grafo.nfe_ctes.values().map(HashSet::len).sum();
        assert_eq!(direto, inverso, "semente {semente}");
    }
}
