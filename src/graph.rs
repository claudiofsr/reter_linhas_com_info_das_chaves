//! # Algoritmos de Grafos e Fecho Transitivo Fiscal
//!
//! Modela as relações entre CT-es (subcontratações, redespachos, complementares)
//! e propaga o vínculo CT-e <-> NF-e em tempo quase linear via Union-Find (DSU).

use std::{
    cmp::Ordering,
    collections::{HashMap, HashSet},
};

use crate::Chave;

/// Mapa de relações entre chaves (CT-e -> NF-es, NF-e -> CT-es ou CT-e -> CT-es).
pub type MapaChaves = HashMap<Chave, HashSet<Chave>>;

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
    pub cte_to_comp: HashMap<Chave, usize>,
    /// Lista ordenada e deduplicada de CT-es pertencentes a cada componente.
    pub components: Vec<Vec<Chave>>,
}

impl CteComponents {
    /// Calcula componentes conexas via DSU em `O(V + E * α(V))` tempo e `O(V)` RAM.
    ///
    /// ```
    /// use std::collections::HashSet;
    /// use reter_linhas_com_info_das_chaves::{Chave, CteComponents, MapaChaves};
    ///
    /// let cte = |n: u32| Chave::new(&format!("1111111111111111111157{n:022}")).unwrap();
    /// let (a, b, c) = (cte(1), cte(2), cte(3));
    ///
    /// let adj = MapaChaves::from([(a, HashSet::from([b])), (b, HashSet::from([c]))]);
    /// let comps = CteComponents::from_adj(&adj);
    ///
    /// assert!(comps.related_ctes(a).contains(&c));
    /// assert_eq!(comps.related_ctes(a).len(), 3);
    /// ```
    pub fn from_adj(adj: &MapaChaves) -> Self {
        fn intern(
            chave: Chave,
            key_to_id: &mut HashMap<Chave, usize>,
            id_to_key: &mut Vec<Chave>,
            dsu: &mut DisjointSet,
        ) -> usize {
            if let Some(&id) = key_to_id.get(&chave) {
                return id;
            }
            let id = dsu.make_set();
            key_to_id.insert(chave, id);
            id_to_key.push(chave);
            id
        }

        let mut key_to_id: HashMap<Chave, usize> = HashMap::new();
        let mut id_to_key: Vec<Chave> = Vec::new();
        let mut dsu = DisjointSet::default();

        for (&u_key, neighbors) in adj {
            let u = intern(u_key, &mut key_to_id, &mut id_to_key, &mut dsu);
            for &v_key in neighbors {
                let v = intern(v_key, &mut key_to_id, &mut id_to_key, &mut dsu);
                dsu.union(u, v);
            }
        }

        let mut groups: HashMap<usize, Vec<Chave>> = HashMap::new();
        for (id, &chave) in id_to_key.iter().enumerate() {
            groups.entry(dsu.find(id)).or_default().push(chave);
        }

        let mut cte_to_comp = HashMap::new();
        let mut components = Vec::new();

        for mut members in groups.into_values() {
            if members.len() <= 1 {
                continue;
            }
            members.sort_unstable();
            let comp_id = components.len();
            for &chave in &members {
                cte_to_comp.insert(chave, comp_id);
            }
            components.push(members);
        }

        Self {
            cte_to_comp,
            components,
        }
    }

    /// Retorna todos os CT-es pertencentes à mesma componente conexa de `cte`.
    #[inline]
    pub fn related_ctes(&self, cte: Chave) -> &[Chave] {
        self.cte_to_comp
            .get(&cte)
            .map(|&id| self.components[id].as_slice())
            .unwrap_or(&[])
    }
}

/// Extensão para propagação e inversão do grafo bipartido `CT-e <-> NF-e`.
pub trait GraphExtension {
    /// Propaga NF-es entre todos os CT-es pertencentes à mesma componente conexa DSU.
    ///
    /// ```
    /// use std::collections::HashSet;
    /// use reter_linhas_com_info_das_chaves::{Chave, CteComponents, GraphExtension, MapaChaves};
    ///
    /// let cte = |n: u32| Chave::new(&format!("1111111111111111111157{n:022}")).unwrap();
    /// let nfe = Chave::new(&format!("1111111111111111111155{:022}", 1)).unwrap();
    ///
    /// let comps = CteComponents::from_adj(&MapaChaves::from([(cte(1), HashSet::from([cte(2)]))]));
    /// let mut cte_nfes = MapaChaves::from([(cte(1), HashSet::from([nfe]))]);
    /// cte_nfes.expand_nfes_por_componentes(&comps);
    ///
    /// assert!(cte_nfes[&cte(2)].contains(&nfe));
    /// ```
    fn expand_nfes_por_componentes(&mut self, comps: &CteComponents);

    /// Inverte a direção das arestas (`CT-e -> NF-e` para `NF-e -> CT-e`).
    ///
    /// ```
    /// use std::collections::HashSet;
    /// use reter_linhas_com_info_das_chaves::{Chave, GraphExtension, MapaChaves};
    ///
    /// let cte = Chave::new(&format!("1111111111111111111157{:022}", 1)).unwrap();
    /// let nfe = |n: u32| Chave::new(&format!("1111111111111111111155{n:022}")).unwrap();
    ///
    /// let cte_nfes = MapaChaves::from([(cte, HashSet::from([nfe(1), nfe(2)]))]);
    /// let nfe_ctes = cte_nfes.get_nfe_ctes();
    ///
    /// assert!(nfe_ctes[&nfe(1)].contains(&cte));
    /// assert!(nfe_ctes[&nfe(2)].contains(&cte));
    /// ```
    fn get_nfe_ctes(&self) -> Self;
}

impl GraphExtension for MapaChaves {
    fn expand_nfes_por_componentes(&mut self, comps: &CteComponents) {
        for members in &comps.components {
            let mut union_nfes: HashSet<Chave> = HashSet::new();
            for cte in members {
                if let Some(nfes) = self.get(cte) {
                    union_nfes.extend(nfes.iter().copied());
                }
            }

            if union_nfes.is_empty() {
                continue;
            }

            for cte in members {
                self.entry(*cte)
                    .or_default()
                    .extend(union_nfes.iter().copied());
            }
        }
    }

    fn get_nfe_ctes(&self) -> Self {
        let mut nfe_ctes = MapaChaves::new();
        for (&cte, nfes) in self {
            for &nfe in nfes {
                nfe_ctes.entry(nfe).or_default().insert(cte);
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
    pub fn adicionar_correlacionadas(&self, chave: Chave, destino: &mut HashSet<Chave>) {
        for mapa in [&self.nfe_ctes, &self.cte_nfes] {
            if let Some(itens) = mapa.get(&chave) {
                destino.extend(itens.iter().copied());
            }
        }

        destino.extend(
            self.componentes
                .related_ctes(chave)
                .iter()
                .copied()
                .filter(|cte| *cte != chave),
        );
    }
}

#[cfg(test)]
#[path = "tests/grafo_tests.rs"]
mod grafo_tests;
