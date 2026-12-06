/*
O algoritmo do dígito verificador (DV) da chave de acesso da NF-e (Nota Fiscal Eletrônica)
usa o método módulo 11, multiplicando os 43 primeiros dígitos da chave (da direita para a esquerda)
por pesos de 2 a 9 (2, 3, 4, 5, 6, 7, 8, 9, 2, 3...) para somar os resultados e encontrar
o resto da divisão por 11; o DV é 11 menos esse resto, sendo 0 se o resto for 0 ou 1,
garantindo a integridade da chave.
*/

/// Erro no Dígito Verificador
#[derive(Debug, PartialEq, Eq)]
pub enum DVError {
    FormatoInvalido,
    CaractereInvalido,
    DigitoVerificadorIncorreto,
    TamanhoInvalido,
}

/// Calcula o Dígito Verificador (DV) para o corpo de uma chave (43 dígitos).
///
/// Implementação funcional de alta performance:
/// - Zero alocação de memória (não cria Vec ou Strings temporárias).
/// - Short-circuiting: para no primeiro erro encontrado.
pub fn calcular_dv(corpo: &str) -> Result<u32, DVError> {
    if corpo.len() != 43 {
        return Err(DVError::TamanhoInvalido);
    }

    let soma = corpo
        .bytes()
        .rev()
        .enumerate()
        .try_fold(0u32, |acc, (i, b)| {
            if !b.is_ascii_digit() {
                return Err(DVError::CaractereInvalido);
            }
            let digito = u32::from(b - b'0');
            let peso = (i as u32 % 8) + 2;
            Ok(acc + (digito * peso))
        })?;

    let resto = soma % 11;
    Ok(if resto < 2 { 0 } else { 11 - resto })
}

/// Valida a integridade de uma Chave de Acesso de NFe ou CTe (44 dígitos).
pub fn validar_chave_acesso(chave: &str) -> Result<(), DVError> {
    if chave.len() != 44 || !chave.bytes().all(|b| b.is_ascii_digit()) {
        return Err(DVError::FormatoInvalido);
    }

    let Some((corpo, dv_str)) = chave.split_at_checked(43) else {
        return Err(DVError::TamanhoInvalido);
    };

    let dv_informado = u32::from(dv_str.as_bytes()[0] - b'0');
    let dv_calculado = calcular_dv(corpo)?;

    if dv_calculado == dv_informado {
        Ok(())
    } else {
        Err(DVError::DigitoVerificadorIncorreto)
    }
}

//----------------------------------------------------------------------------//
//                                   Tests                                    //
//----------------------------------------------------------------------------//
//
// cargo test -- --help
// cargo test -- --nocapture
// cargo test -- --show-output

/// Run tests with:
/// cargo test -- --show-output tests_digito_verificador
#[cfg(test)]
mod tests_digito_verificador {
    use super::*;

    // Chave de exemplo (NFe real fictícia para teste)
    const CHAVE_NFE_VALIDA: &str = "35170112345678000190550010000000011000000017";

    #[test]
    fn test_verificar_chave() -> Result<(), DVError> {
        // Exemplo de chave (NFe ou CTe fictícia)
        let chave = CHAVE_NFE_VALIDA;
        println!("chave: {chave}");

        // Calcula o DV esperado com base nos primeiros 43 dígitos
        let corpo = &CHAVE_NFE_VALIDA[..43];
        let dv_calculado = calcular_dv(corpo)?;

        println!("dv_calculado: {dv_calculado}");

        match validar_chave_acesso(chave) {
            Ok(_) => println!("✅ Chave válida!"),
            Err(e) => println!("❌ Chave inválida: {:?}", e),
        }

        assert_eq!(dv_calculado, 7);

        Ok(())
    }

    #[test]
    fn test_calculo_dv_sucesso() {
        let corpo = &CHAVE_NFE_VALIDA[..43];
        assert_eq!(calcular_dv(corpo), Ok(7));
    }

    #[test]
    fn test_chave_valida_completa() {
        assert!(validar_chave_acesso(CHAVE_NFE_VALIDA).is_ok());
    }

    #[test]
    fn test_chave_tamanho_errado() {
        assert_eq!(validar_chave_acesso("123"), Err(DVError::FormatoInvalido));
    }

    #[test]
    fn test_chave_com_letras() {
        // Substituindo um dígito por 'A'
        let chave_invalida = "3517011234567800019055001000000001100000001A";
        assert_eq!(
            validar_chave_acesso(chave_invalida),
            Err(DVError::FormatoInvalido)
        );
    }

    #[test]
    fn test_dv_incorreto() {
        // Chave com o último dígito alterado propositalmente de 7 para 5
        let chave_corrompida = "35170112345678000190550010000000011000000015";
        assert_eq!(
            validar_chave_acesso(chave_corrompida),
            Err(DVError::DigitoVerificadorIncorreto)
        );
    }

    #[test]
    fn test_rejeita_utf8_multibyte() {
        let corpo_multibyte = format!("{}é", &CHAVE_NFE_VALIDA[..41]);
        assert_eq!(
            calcular_dv(&corpo_multibyte),
            Err(DVError::CaractereInvalido)
        );
        let chave_multibyte = format!("{}é", &CHAVE_NFE_VALIDA[..42]);
        assert_eq!(
            validar_chave_acesso(&chave_multibyte),
            Err(DVError::FormatoInvalido)
        );
    }
}
