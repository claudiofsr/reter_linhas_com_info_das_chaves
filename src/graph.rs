//! # Algoritmos de Grafos e Fecho Transitivo Fiscal
//!
//! Modela as relações entre CT-es (subcontratações, redespachos, complementares)
//! e propaga o vínculo CT-e <-> NF-e em tempo quase linear via Union-Find (DSU).

use std::{
    cmp::Ordering,
    collections::{HashMap, HashSet},
};

/// Mapa de relações entre chaves (CT-e -> NF-es, NF-e -> CT-es ou CT-e -> CT-es).
pub type MapaChaves = HashMap<String, HashSet<String>>;

/// Estrutura Disjoint-Set Union (DSU / Union-Find) com compressão iterativa de caminho
/// e união por rank para identificação de componentes conexas em `O(V + E * α(V))`.
#[derive(Debug, Clone, Default)]
struct DisjointSet {
    parent: Vec<usize>,
    rank: Vec<u8>,
}

impl DisjointSet {
    #[inline]
    fn make_set(&mut self) -> usize {
        let id = self.parent.len();
        self.parent.push(id);
        self.rank.push(0);
        id
    }

    fn find(&mut self, i: usize) -> usize {
        let mut root = i;
        while root != self.parent[root] {
            root = self.parent[root];
        }

        let mut curr = i;
        while curr != root {
            let next = self.parent[curr];
            self.parent[curr] = root;
            curr = next;
        }

        root
    }

    #[inline]
    fn union(&mut self, i: usize, j: usize) {
        let root_i = self.find(i);
        let root_j = self.find(j);

        if root_i != root_j {
            match self.rank[root_i].cmp(&self.rank[root_j]) {
                Ordering::Less => self.parent[root_i] = root_j,
                Ordering::Greater => self.parent[root_j] = root_i,
                Ordering::Equal => {
                    self.parent[root_i] = root_j;
                    self.rank[root_j] = self.rank[root_j].saturating_add(1);
                }
            }
        }
    }
}

/// Representação compacta `O(V)` das componentes conexas de CT-es via DSU.
///
/// Evita a materialização quadrática `O(k²)` de cliques completos em cadeias longas
/// de subcontratação/redespacho/complemento.
#[derive(Debug, Default)]
pub struct CteComponents {
    /// Mapeia cada chave de CT-e participante para o índice de sua componente.
    pub cte_to_comp: HashMap<String, usize>,
    /// Lista ordenada e deduplicada de CT-es pertencentes a cada componente.
    pub components: Vec<Vec<String>>,
}

impl CteComponents {
    /// Calcula componentes conexas via DSU em `O(V + E * α(V))` tempo e `O(V)` RAM.
    ///
    /// # Exemplo
    ///
    /// ```rust
    /// use std::collections::{HashMap, HashSet};
    /// use reter_linhas_com_info_das_chaves::CteComponents;
    ///
    /// let adj = HashMap::from([
    ///     ("cte_a".to_string(), HashSet::from(["cte_b".to_string()])),
    ///     ("cte_b".to_string(), HashSet::from(["cte_c".to_string()])),
    /// ]);
    ///
    /// let comps = CteComponents::from_adj(&adj);
    /// let relacionados = comps.related_ctes("cte_a");
    /// assert!(relacionados.contains(&"cte_c".to_string()));
    /// ```
    pub fn from_adj<'a, I, N, K, V>(adj: I) -> Self
    where
        I: IntoIterator<Item = (&'a K, N)>,
        N: IntoIterator<Item = &'a V>,
        K: AsRef<str> + 'a,
        V: AsRef<str> + 'a,
    {
        #[inline]
        fn intern<'a>(
            s: &'a str,
            key_to_id: &mut HashMap<&'a str, usize>,
            id_to_key: &mut Vec<&'a str>,
            dsu: &mut DisjointSet,
        ) -> usize {
            if let Some(&id) = key_to_id.get(s) {
                id
            } else {
                let id = dsu.make_set();
                key_to_id.insert(s, id);
                id_to_key.push(s);
                id
            }
        }

        let mut key_to_id: HashMap<&'a str, usize> = HashMap::new();
        let mut id_to_key: Vec<&'a str> = Vec::new();
        let mut dsu = DisjointSet::default();

        for (u_key, neighbors) in adj {
            let u = intern(u_key.as_ref(), &mut key_to_id, &mut id_to_key, &mut dsu);
            for v_key in neighbors {
                let v = intern(v_key.as_ref(), &mut key_to_id, &mut id_to_key, &mut dsu);
                dsu.union(u, v);
            }
        }

        if id_to_key.is_empty() {
            return Self::default();
        }

        let mut groups: HashMap<usize, Vec<&'a str>> = HashMap::new();
        for (id, &key) in id_to_key.iter().enumerate() {
            groups.entry(dsu.find(id)).or_default().push(key);
        }

        let mut cte_to_comp = HashMap::new();
        let mut components = Vec::new();
        for mut members in groups.into_values() {
            if members.len() <= 1 {
                continue;
            }
            members.sort_unstable();
            let comp_id = components.len();
            let owned_members: Vec<String> = members
                .into_iter()
                .map(|m| {
                    let s = m.to_string();
                    cte_to_comp.insert(s.clone(), comp_id);
                    s
                })
                .collect();
            components.push(owned_members);
        }

        Self {
            cte_to_comp,
            components,
        }
    }

    /// Retorna todos os CT-es pertencentes à mesma componente conexa de `cte`.
    #[inline]
    pub fn related_ctes(&self, cte: &str) -> &[String] {
        self.cte_to_comp
            .get(cte)
            .map(|&id| self.components[id].as_slice())
            .unwrap_or(&[])
    }
}

/// Extensão para propagação e inversão do grafo bipartido `CT-e <-> NF-e`.
pub trait GraphExtension {
    /// Propaga NF-es entre todos os CT-es pertencentes à mesma componente conexa DSU.
    ///
    /// # Exemplo
    ///
    /// ```rust
    /// use std::collections::{HashMap, HashSet};
    /// use reter_linhas_com_info_das_chaves::{CteComponents, GraphExtension};
    ///
    /// let adj = HashMap::from([
    ///     ("cte_1".to_string(), HashSet::from(["cte_2".to_string()])),
    /// ]);
    /// let comps = CteComponents::from_adj(&adj);
    ///
    /// let mut cte_nfes = HashMap::from([
    ///     ("cte_1".to_string(), HashSet::from(["nfe_a".to_string()])),
    /// ]);
    /// cte_nfes.expand_nfes_por_componentes(&comps);
    ///
    /// assert!(cte_nfes.get("cte_2").unwrap().contains("nfe_a"));
    /// ```
    fn expand_nfes_por_componentes(&mut self, comps: &CteComponents);

    /// Inverte a direção das arestas (`CT-e -> NF-e` para `NF-e -> CT-e`).
    ///
    /// # Exemplo
    ///
    /// ```rust
    /// use std::collections::{HashMap, HashSet};
    /// use reter_linhas_com_info_das_chaves::GraphExtension;
    ///
    /// let cte_nfes = HashMap::from([
    ///     ("cte_1".to_string(), HashSet::from(["nfe_a".to_string(), "nfe_b".to_string()])),
    /// ]);
    ///
    /// let nfe_ctes = cte_nfes.get_nfe_ctes();
    /// assert!(nfe_ctes.get("nfe_a").unwrap().contains("cte_1"));
    /// assert!(nfe_ctes.get("nfe_b").unwrap().contains("cte_1"));
    /// ```
    fn get_nfe_ctes(&self) -> Self;
}

impl GraphExtension for HashMap<String, HashSet<String>> {
    fn expand_nfes_por_componentes(&mut self, comps: &CteComponents) {
        for members in &comps.components {
            let mut union_nfes: HashSet<String> = HashSet::new();
            for cte in members {
                if let Some(nfes) = self.get(cte) {
                    union_nfes.extend(nfes.iter().cloned());
                }
            }

            if union_nfes.is_empty() {
                continue;
            }

            for cte in members {
                self.entry(cte.clone())
                    .or_default()
                    .extend(union_nfes.iter().cloned());
            }
        }
    }

    fn get_nfe_ctes(&self) -> Self {
        let mut nfe_ctes: HashMap<String, HashSet<String>> = HashMap::new();

        for (cte, nfes) in self {
            for nfe in nfes {
                nfe_ctes.entry(nfe.clone()).or_default().insert(cte.clone());
            }
        }

        nfe_ctes
    }
}

/// Correlações prontas para consulta: NF-es por CT-e (já expandidas pela componente),
/// o índice inverso e as componentes de CT-es.
#[derive(Debug, Default)]
pub struct Grafo {
    pub cte_nfes: MapaChaves,
    pub nfe_ctes: MapaChaves,
    pub componentes: CteComponents,
}

impl Grafo {
    /// Une os CT-es de `cte_cte` em componentes e propaga a elas as NF-es de `cte_nfes`.
    pub fn new(mut cte_nfes: MapaChaves, cte_cte: &MapaChaves) -> Self {
        let componentes = CteComponents::from_adj(cte_cte);
        cte_nfes.expand_nfes_por_componentes(&componentes);
        let nfe_ctes = cte_nfes.get_nfe_ctes();
        Self {
            cte_nfes,
            nfe_ctes,
            componentes,
        }
    }

    /// Acrescenta a `destino` as chaves correlacionadas a `chave`: CT-es de uma NF-e,
    /// NF-es de um CT-e e os demais CT-es da mesma componente.
    pub fn adicionar_correlacionadas(&self, chave: &str, destino: &mut HashSet<String>) {
        for mapa in [&self.nfe_ctes, &self.cte_nfes] {
            if let Some(itens) = mapa.get(chave) {
                destino.extend(itens.iter().cloned());
            }
        }
        destino.extend(
            self.componentes
                .related_ctes(chave)
                .iter()
                .filter(|cte| cte.as_str() != chave)
                .cloned(),
        );
    }
}

#[cfg(test)]
mod tests_complexos_grafo {
    use super::*;

    fn conectar(grafo: &mut HashMap<String, HashSet<String>>, de: &str, para: &str) {
        grafo
            .entry(de.to_string())
            .or_default()
            .insert(para.to_string());
    }

    fn validar_grupo_conexo(comps: &CteComponents, membros: &[&str]) {
        for &membro in membros {
            let grupo = comps.related_ctes(membro);
            assert_eq!(
                grupo.len(),
                membros.len(),
                "Tamanho incorreto de componente para '{membro}'"
            );
            for &outro in membros {
                assert!(
                    grupo.iter().any(|x| x == outro),
                    "'{membro}' deveria alcançar '{outro}' na mesma componente"
                );
            }
        }
    }

    #[test]
    fn test_dsu_componentes_heterogeneas_e_propagacao() {
        let mut grafo: HashMap<String, HashSet<String>> = HashMap::new();

        // Grupo 1: Singleton isolado (sem conexões)
        grafo.insert("cte_iso_01".to_string(), HashSet::new());

        // Grupo 2: Par simples (2 elementos)
        conectar(&mut grafo, "cte_p1", "cte_p2");

        // Grupo 3: Cadeia linear (3 elementos)
        conectar(&mut grafo, "cte_t1", "cte_t2");
        conectar(&mut grafo, "cte_t2", "cte_t3");

        // Grupo 4: Ciclos e ramificações (5 elementos)
        conectar(&mut grafo, "cte_q1", "cte_q2");
        conectar(&mut grafo, "cte_q1", "cte_q3");
        conectar(&mut grafo, "cte_q3", "cte_q4");
        conectar(&mut grafo, "cte_q4", "cte_q5");
        conectar(&mut grafo, "cte_q5", "cte_q2");

        // Grupo 5: Topologia em estrela (8 elementos)
        for i in 1..=7 {
            conectar(&mut grafo, "cte_est_hub", &format!("cte_est_{i:02}"));
        }

        // Grupo 6: Rede densa com ponte entre dois ramos (12 elementos)
        conectar(&mut grafo, "cte_g01", "cte_g02");
        conectar(&mut grafo, "cte_g02", "cte_g03");
        conectar(&mut grafo, "cte_g02", "cte_g04");
        conectar(&mut grafo, "cte_g03", "cte_g05");
        conectar(&mut grafo, "cte_g04", "cte_g05");
        conectar(&mut grafo, "cte_g05", "cte_g06");
        conectar(&mut grafo, "cte_g06", "cte_g07");
        conectar(&mut grafo, "cte_g07", "cte_g08");
        conectar(&mut grafo, "cte_g07", "cte_g09");
        conectar(&mut grafo, "cte_g08", "cte_g10");
        conectar(&mut grafo, "cte_g09", "cte_g11");
        conectar(&mut grafo, "cte_g10", "cte_g12");
        conectar(&mut grafo, "cte_g11", "cte_g12");

        let comps = CteComponents::from_adj(&grafo);

        // Singleton não gera componente
        assert!(comps.related_ctes("cte_iso_01").is_empty());

        validar_grupo_conexo(&comps, &["cte_p1", "cte_p2"]);
        validar_grupo_conexo(&comps, &["cte_t1", "cte_t2", "cte_t3"]);
        validar_grupo_conexo(&comps, &["cte_q1", "cte_q2", "cte_q3", "cte_q4", "cte_q5"]);
        validar_grupo_conexo(
            &comps,
            &[
                "cte_est_hub",
                "cte_est_01",
                "cte_est_02",
                "cte_est_03",
                "cte_est_04",
                "cte_est_05",
                "cte_est_06",
                "cte_est_07",
            ],
        );
        validar_grupo_conexo(
            &comps,
            &[
                "cte_g01", "cte_g02", "cte_g03", "cte_g04", "cte_g05", "cte_g06", "cte_g07",
                "cte_g08", "cte_g09", "cte_g10", "cte_g11", "cte_g12",
            ],
        );

        // Sem vazamento entre componentes independentes
        assert!(!comps.related_ctes("cte_g01").iter().any(|x| x == "cte_q1"));
        assert_eq!(comps.cte_to_comp.len(), 30);

        // Propagação de NF-es na rede de 12 nós + índice invertido
        let mut cte_nfes = HashMap::from([
            ("cte_g01".to_string(), HashSet::from(["nfe_1".to_string()])),
            ("cte_g12".to_string(), HashSet::from(["nfe_2".to_string()])),
        ]);
        cte_nfes.expand_nfes_por_componentes(&comps);

        assert_eq!(
            cte_nfes.get("cte_g06").unwrap(),
            &HashSet::from(["nfe_1".to_string(), "nfe_2".to_string()])
        );
        let nfe_ctes = cte_nfes.get_nfe_ctes();
        assert_eq!(nfe_ctes.get("nfe_1").unwrap().len(), 12);
    }
}

#[cfg(test)]
#[path = "tests/grafo_tests.rs"]
mod grafo_tests;
