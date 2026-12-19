//! Raster data structures, algorithms, and I/O operations.

pub mod algo;
mod denseraster;
mod denserasterconversions;
pub mod formats;
pub mod intersection;
pub mod io;
pub(crate) mod utils;

use std::path::Path;

use crate::GeoReference;

// pub mod warp;
use super::Result;

#[cfg(all(feature = "python", feature = "arrow"))]
#[cfg_attr(docsrs, doc(cfg(all(feature = "python", feature = "arrow"))))]
pub mod arrow {
    // pub(super) mod arrowraster;
    // #[cfg(feature = "gdal")]
    // mod arrowrasterio;
    // mod arrowrasterops;
    pub(super) mod arrowutil;
}

// #[cfg(feature = "arrow")]
// pub use arrow::arrowraster::ArrowRaster;
// #[cfg(feature = "arrow")]
// pub use arrow::arrowraster::ArrowRasterNum;
#[doc(inline)]
pub use denseraster::DenseRaster;

#[cfg(feature = "python")]
#[cfg_attr(docsrs, doc(cfg(feature = "python")))]
mod python;

#[cfg(feature = "python")]
#[cfg_attr(docsrs, doc(cfg(feature = "python")))]
pub use python::pyraster::PyRaster;

#[cfg(feature = "python")]
#[cfg_attr(docsrs, doc(cfg(feature = "python")))]
pub use python::pyraster::PyRasterMetadata;

#[derive(Debug, Default, Clone, Copy, PartialEq, Eq)]
pub enum TiffChunkType {
    #[default]
    Striped,
    Tiled,
}

#[derive(Debug, Copy, Clone, PartialEq, Eq)]
pub enum Compression {
    Lzw,
    Zstd,
    Deflate,
    Lerc,
    LercDeflate,
    LercZstd,
}

#[derive(Debug, Copy, Clone, PartialEq, Eq)]
pub enum Predictor {
    Horizontal,
    FloatingPoint,
}

#[derive(Debug, Default, Clone, PartialEq, Eq)]
pub struct GeoTiffWriteOptions {
    /// data layout of the raster (in tiles or strips)
    pub chunk_type: TiffChunkType,
    /// The compression type to use for writing the raster
    pub compression: Option<Compression>,
    /// The predictor selection to use for writing the raster (only relevant when compression is used)
    pub predictor: Option<Predictor>,
    /// Sparse files have 0 tile/strip offsets for blocks that contain only nodata  and save space
    pub sparse_ok: bool,
}

#[cfg(any(feature = "gdal", feature = "terrio"))]
impl GeoTiffWriteOptions {
    fn creation_options(&self) -> [(&'static str, &'static str); 4] {
        let compression = match self.compression {
            Some(Compression::Lzw) => "LZW",
            Some(Compression::Zstd) => "ZSTD",
            Some(Compression::Deflate) => "DEFLATE",
            Some(Compression::Lerc) => "LERC",
            Some(Compression::LercDeflate) => "LERC_DEFLATE",
            Some(Compression::LercZstd) => "LERC_ZSTD",
            None => "NONE",
        };
        let predictor = match self.predictor {
            None => "1",
            Some(Predictor::Horizontal) => "2",
            Some(Predictor::FloatingPoint) => "3",
        };
        [
            ("TILED", if self.chunk_type == TiffChunkType::Tiled { "YES" } else { "NO" }),
            ("COMPRESS", compression),
            ("PREDICTOR", predictor),
            ("SPARSE_OK", if self.sparse_ok { "TRUE" } else { "FALSE" }),
        ]
    }
}

#[derive(Debug, Default, Clone, PartialEq, Eq)]
pub struct NetcdfWriteOptions {
    /// Store rows bottom-up when true; defaults to false for top-down storage.
    pub write_bottom_up: bool,
}

pub enum WriteRasterOptions {
    /// Write the raster with the default options
    Default,
    /// Write the raster with the provided options
    GeoTiff(GeoTiffWriteOptions),
    /// Write `NetCDF` with explicit row storage order. Terrio only supports bottom-up storage.
    NetCdf(NetcdfWriteOptions),
}

/// Raster read/write operations trait
pub trait RasterReadWrite
where
    Self: Sized,
{
    /// Reads the full raster from disk
    /// No processing (cutting, resampling) is done on the raster data, the original data is returned
    fn read_band(path: impl AsRef<Path>, band_index: usize) -> Result<Self>;
    /// Same as `read_band_from_disk` but reads the first band
    fn read(path: impl AsRef<Path>) -> Result<Self>;

    /// Reads a subset of the raster from disk
    /// The provided extent does not have to be contained within the raster
    /// Areas outside of the original raster will be filled with the nodata value
    fn read_bounds(path: impl AsRef<Path>, region: &GeoReference, band_index: usize) -> Result<Self>;

    /// Write the full raster to disk (raster type is detected based on the file extension, default options are used)
    fn write(&mut self, path: impl AsRef<Path>) -> Result;

    /// Write the full raster to disk (raster type is detected based on the file extension, default options are used)
    fn into_write(self, path: impl AsRef<Path>) -> Result;

    /// Write the full raster to disk
    fn write_with_options(&mut self, path: impl AsRef<Path>, options: WriteRasterOptions) -> Result;
}

/// Trait for raster types that can handle nodata values and need te exchanged with external code
/// that does not use the default nodata value for the type.
pub trait RasterNodataCompatibility {
    /// Initialize the value with the nodata value if it matches the nodata condition
    fn init_nodata();
    /// Restore the original metadata nodata value from the metadata
    fn restore_nodata();
}
