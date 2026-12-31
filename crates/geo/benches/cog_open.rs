//! One-shot benchmark for opening a local COG without reading its pixel data.
//! Run with `cargo bench -p geo --bench cog_open -- path/to/shifted.tif`.
//! For process peak RSS, build with `--no-run` and run the executable under GNU time (`-v`).

use std::{env, hint::black_box, path::PathBuf, time::Instant};

use geo::{Result, cog::WebTilesReader, geotiff::GeoTiffMetadata};

fn main() -> Result<()> {
    let Some(path) = env::args_os().skip(1).find(|arg| arg != "--bench").map(PathBuf::from) else {
        return Ok(());
    };

    let start = Instant::now();
    let reader = WebTilesReader::new(GeoTiffMetadata::from_file(&path)?)?;
    println!("{}: {:?}", path.display(), start.elapsed());
    black_box(reader);
    Ok(())
}
