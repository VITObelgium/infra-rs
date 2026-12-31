use geo::{ZoomLevelStrategy, raster::formats::RasterFileFormat};

use std::path::Path;

#[cfg(any(feature = "gdal", feature = "terrio"))]
use crate::{DirectoryTileProvider, WarpingTileProvider};
use crate::{Error, Result, TileProvider};
#[cfg(any(feature = "gdal", feature = "terrio"))]
use crate::{cogtileprovider::CogTileProvider, mbtilestileprovider::MbtilesTileProvider};

#[derive(Clone, Default)]
pub struct TileProviderOptions {
    pub calculate_stats: bool,
    // when calculating the max zoom levelm prefer the higher value when the cellsize is between two zoom levels
    pub zoom_level_strategy: ZoomLevelStrategy,
}

/// Create a tile provider for a single file using the configured raster backend.
pub fn create_single_file_tile_provider(path: &Path, opts: &TileProviderOptions) -> Result<Box<dyn TileProvider + Send + Sync>> {
    let raster_type = RasterFileFormat::guess_from_path(path);

    #[cfg(any(feature = "gdal", feature = "terrio"))]
    {
        if raster_type == RasterFileFormat::MBTiles {
            return Ok(Box::new(MbtilesTileProvider::new(path)?));
        }
        if raster_type == RasterFileFormat::GeoTiff && CogTileProvider::tiff_is_cog(path) {
            // The signature describes file layout, not XYZ or decoder compatibility.
            match CogTileProvider::new(path, opts) {
                Ok(provider) => return Ok(Box::new(provider)),
                Err(error) => log::debug!("Using raster backend for {}: {error}", path.display()),
            }
        }
        if WarpingTileProvider::supports_raster_type(raster_type) {
            return Ok(Box::new(WarpingTileProvider::new(path, opts)?));
        }
    }

    #[cfg(not(any(feature = "gdal", feature = "terrio")))]
    let _ = (raster_type, opts);
    Err(Error::Runtime(format!("No raster provider available for: {}", path.display())))
}

/// Create a suitable tile provider for hosting a file or directory.
/// With either raster backend, a directory hosts its supported files as separate layers.
/// A raster file can expose multiple layers, one per band.
pub fn create_tile_provider(path: &Path, opts: &TileProviderOptions) -> Result<Box<dyn TileProvider + Send + Sync>> {
    if path.is_file() {
        if let Ok(provider) = create_single_file_tile_provider(path, opts) {
            return Ok(provider);
        }

        return Err(Error::Runtime(format!("Not a supported file: {}", path.to_string_lossy())));
    }
    #[cfg(any(feature = "gdal", feature = "terrio"))]
    if path.is_dir() {
        return Ok(Box::new(DirectoryTileProvider::new(path, opts.clone())?));
    }

    Err(Error::Runtime(format!("Invalid location provided: {}", path.to_string_lossy())))
}
