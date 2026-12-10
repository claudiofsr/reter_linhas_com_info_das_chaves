mod args;
mod chave;
mod digito_verificador;
mod docs_fiscais;
mod error;
mod graph;
mod metadata;
mod sped_efd;
mod utils;

pub use self::{
    args::*, chave::*, digito_verificador::*, docs_fiscais::*, error::*, graph::*, metadata::*,
    sped_efd::*, utils::*,
};

#[cfg(test)]
#[path = "tests/common.rs"]
mod test_common;

#[cfg(test)]
#[path = "tests/layouts_reais_tests.rs"]
mod layouts_reais_tests;
