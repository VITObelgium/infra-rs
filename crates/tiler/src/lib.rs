#![warn(clippy::unwrap_used)]

#[cfg(all(feature = "gdal", feature = "terrio"))]
compile_error!("Features `gdal` and `terrio` are mutually exclusive");

mod layermetadata;
mod pixelformat;
mod tiledata;
#[cfg(any(feature = "gdal", feature = "terrio"))]
mod tilediff;
mod tileformat;
#[cfg(feature = "gdal")]
mod tileio;
mod tileprovider;
pub mod tileproviderfactory;

#[cfg(any(feature = "gdal", feature = "terrio"))]
mod cogtileprovider;
#[cfg(any(feature = "gdal", feature = "terrio"))]
mod directorytileprovider;
#[cfg(any(feature = "gdal", feature = "terrio"))]
mod dynamictileprovider;
#[cfg(any(feature = "gdal", feature = "terrio"))]
mod imageprocessing;
#[cfg(any(feature = "gdal", feature = "terrio"))]
mod mbtilestileprovider;
#[cfg(any(feature = "gdal", feature = "terrio"))]
mod rasterprocessing;
#[cfg(any(feature = "gdal", feature = "terrio"))]
mod requestlimits;
#[cfg(any(feature = "gdal", feature = "terrio"))]
#[cfg_attr(feature = "terrio", path = "warpingtileprovider_terrio.rs")]
mod warpingtileprovider;

#[cfg(any(feature = "gdal", feature = "terrio"))]
pub use directorytileprovider::DirectoryTileProvider;
#[cfg(any(feature = "gdal", feature = "terrio"))]
pub use dynamictileprovider::DynamicTileProvider;
pub use layermetadata::LayerId;
pub use layermetadata::LayerMetadata;
pub use layermetadata::LayerSourceType;
pub use layermetadata::TileJson;
pub use pixelformat::PixelFormat;
use thiserror::Error;
pub use tiledata::TileData;
pub use tileformat::TileFormat;
pub use tileprovider::ColorMappedTileRequest;
pub use tileprovider::TileProvider;
pub use tileprovider::TileRequest;

#[cfg(any(feature = "gdal", feature = "terrio"))]
pub use warpingtileprovider::WarpingTileProvider;

#[derive(Error, Debug)]
pub enum Error {
    #[error("Runtime error: {0}")]
    Runtime(String),
    #[error("Invalid argument: {0}")]
    InvalidArgument(String),
    #[error("Geo error: {0}")]
    GeoError(#[from] geo::Error),
    #[error("Error: {0}")]
    InfError(#[from] inf::Error),
    #[cfg(any(feature = "gdal", feature = "terrio"))]
    #[error("Sqlite error: {0}")]
    SqliteError(#[from] sqlite::Error),
    #[cfg(feature = "gdal")]
    #[error("GDAL error: {0}")]
    GdalError(#[from] gdal::errors::GdalError),
    #[cfg(feature = "terrio")]
    #[error("Terrio error: {0}")]
    TerrioError(#[from] terrio::Error),
    #[error("System time error")]
    TimeError(#[from] std::time::SystemTimeError),
    #[error("IO error: {0}")]
    IOError(#[from] std::io::Error),
    #[cfg(feature = "vector-tiles")]
    #[error("MVT error: {0}")]
    MvtError(#[from] mvt::Error),
    #[error("Raster tile error: {0}")]
    RasterTileError(#[from] raster_tile::Error),
}

pub type Result<T> = std::result::Result<T, Error>;
