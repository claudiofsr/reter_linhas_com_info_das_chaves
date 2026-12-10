//! Chave de acesso fiscal: 44 dígitos ASCII armazenados em pilha, sem alocação.

use std::fmt;

use crate::validar_chave_acesso;

const NUM_DIGITOS: usize = 44;

/// Chave de acesso de documento fiscal eletrônico (44 dígitos ASCII).
///
/// `Copy`: vive em pilha, sem `String` e sem clones caros.
/// A ordenação é a lexicográfica dos próprios dígitos.
#[derive(Copy, Clone, PartialEq, Eq, Hash, PartialOrd, Ord)]
pub struct Chave([u8; NUM_DIGITOS]);

impl Chave {
    /// Extrai os dígitos de `s`, ignorando separadores (pontos, traços, barras, espaços, aspas).
    ///
    /// Retorna `None` quando a quantidade de dígitos não é exatamente 44.
    #[inline]
    pub fn new(s: &str) -> Option<Self> {
        if s.len() < NUM_DIGITOS {
            return None;
        }

        let mut buf = [0u8; NUM_DIGITOS];
        let mut len = 0;

        for b in s.bytes() {
            if b.is_ascii_digit() {
                if len == NUM_DIGITOS {
                    return None;
                }
                buf[len] = b;
                len += 1;
            }
        }

        (len == NUM_DIGITOS).then_some(Self(buf))
    }

    /// Converte uma sequência já isolada de exatamente 44 dígitos (sem separadores).
    #[inline]
    pub fn from_digits(s: &str) -> Option<Self> {
        let bytes = s.as_bytes();
        if bytes.len() != NUM_DIGITOS || !bytes.iter().all(u8::is_ascii_digit) {
            return None;
        }

        let mut buf = [0u8; NUM_DIGITOS];
        buf.copy_from_slice(bytes);
        Some(Self(buf))
    }

    /// Os 44 dígitos, sem aspas e sem apóstrofos.
    #[inline]
    pub fn as_str(&self) -> &str {
        std::str::from_utf8(&self.0).expect("chave contém apenas dígitos ASCII")
    }

    /// Código do modelo (posições 21 e 22).
    #[inline]
    pub fn modelo(&self) -> &str {
        std::str::from_utf8(&self.0[20..22]).expect("modelo em ASCII")
    }

    /// Dígito verificador (Módulo 11) correto.
    #[inline]
    pub fn dv_valido(&self) -> bool {
        validar_chave_acesso(self.as_str()).is_ok()
    }

    /// Modelo esperado e dígito verificador válido.
    #[inline]
    pub fn valida_modelo(&self, modelo: &str) -> bool {
        self.modelo() == modelo && self.dv_valido()
    }
}

impl fmt::Display for Chave {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(self.as_str())
    }
}

impl fmt::Debug for Chave {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "Chave({})", self.as_str())
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::calcular_dv;

    fn chave(modelo: &str, n: u32) -> Chave {
        let corpo = format!("35240100000000000100{modelo}{n:021}");
        let dv = calcular_dv(&corpo).unwrap();
        Chave::new(&format!("{corpo}{dv}")).unwrap()
    }

    #[test]
    fn new_ignora_separadores_e_rejeita_quantidade_errada() {
        let nfe = chave("55", 1);
        let digitos = nfe.as_str();

        assert_eq!(Chave::new(&format!(" ' {digitos} ' ")), Some(nfe));

        let blocos = digitos
            .as_bytes()
            .chunks(4)
            .map(|c| std::str::from_utf8(c).unwrap())
            .collect::<Vec<_>>()
            .join(" ");
        assert_eq!(Chave::new(&blocos), Some(nfe));

        let tracos = format!("{}-{}-{}", &digitos[..14], &digitos[14..28], &digitos[28..]);
        assert_eq!(Chave::new(&tracos), Some(nfe));

        assert_eq!(Chave::new(&format!("{digitos}, {digitos}")), None);
        assert_eq!(Chave::new(&format!("{digitos}9")), None);
        assert_eq!(Chave::new("12345"), None);
        assert_eq!(Chave::new(&"1".repeat(43)), None);
        assert_eq!(Chave::new(&"a".repeat(44)), None);
    }

    #[test]
    fn from_digits_exige_sequencia_isolada() {
        let nfe = chave("55", 2);
        assert_eq!(Chave::from_digits(nfe.as_str()), Some(nfe));
        assert_eq!(Chave::from_digits(&format!(" {}", nfe.as_str())), None);
        assert_eq!(Chave::from_digits(&"1".repeat(45)), None);
    }

    #[test]
    fn modelo_e_digito_verificador() {
        let nfe = chave("55", 3);
        let cte = chave("57", 4);

        assert_eq!(nfe.modelo(), "55");
        assert_eq!(cte.modelo(), "57");
        assert!(nfe.valida_modelo("55"));
        assert!(!nfe.valida_modelo("57"));
        assert!(cte.valida_modelo("57"));

        let ultimo = if nfe.as_str().ends_with('0') {
            '1'
        } else {
            '0'
        };
        let invalida = Chave::new(&format!("{}{ultimo}", &nfe.as_str()[..43])).unwrap();
        assert!(!invalida.dv_valido());
        assert!(!invalida.valida_modelo("55"));
    }

    /// Regressão (mandamento 08): a chave é sempre exibida como 44 dígitos limpos.
    #[test]
    fn display_sem_aspas_e_sem_apostrofos() {
        let cte = chave("57", 5);
        let texto = cte.to_string();
        assert_eq!(texto.len(), 44);
        assert!(texto.bytes().all(|b| b.is_ascii_digit()));
        assert_eq!(texto, cte.as_str());
    }

    #[test]
    fn ordem_lexicografica_dos_digitos() {
        assert!(chave("55", 1) < chave("55", 2));
    }
}
