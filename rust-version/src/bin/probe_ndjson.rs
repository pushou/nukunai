//! Sonde API : vérifier que `LazyJsonLineReader` compile et se termine en `LazyFrame`.
use polars::prelude::*;
use polars::lazy::frame::LazyJsonLineReader;

fn main() -> PolarsResult<()> {
    let path = std::env::args().nth(1).unwrap_or_default();
    let lf = LazyJsonLineReader::new(PlRefPath::new(path)).finish()?;
    let df = lf.first().collect()?;
    println!("{}", df);
    Ok(())
}