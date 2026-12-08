mod args;
mod digito_verificador;
mod docs_fiscais;
mod error;
mod graph;
mod metadata;
mod regex;
mod sped_efd;
mod utils;

pub use self::{
    args::*, digito_verificador::*, docs_fiscais::*, error::*, graph::*, metadata::*, regex::*,
    sped_efd::*, utils::*,
};

#[cfg(test)]
#[path = "tests/common.rs"]
mod test_common;

#[cfg(test)]
#[path = "tests/layouts_reais_tests.rs"]
mod layouts_reais_tests;
