use std::fs::File;
use std::io::Seek;
use std::path::Path;

use crate::geotiff::{
    ChunkDataLayout, TiffStats, decoder,
    gdalghostdata::GdalGhostData,
    gdalmetadata::BandMetadata,
    io::{self, CogHeaderReader},
    reader::TiffOverview,
};
use crate::raster::{Compression, Predictor};
use crate::{ArrayDataType, Error, GeoReference, Result};

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Interleave {
    /// One tiff chunk/strip contains the data for one band, chunks of band 1 are followed by the chunks of band 2 etc.
    Band,
    /// One tiff chunk/strip contains data for all bands interleaved per pixel
    Pixel,
    /// One tiff chunk/tile contains data for a single band but they are interleaved per band.
    /// So with one read the chunks for all the bands can be loaded
    Tile,
}

#[derive(Debug, Clone)]
pub struct GeoTiffMetadata {
    pub data_layout: ChunkDataLayout,
    pub band_count: u32,
    pub data_type: ArrayDataType,
    pub compression: Option<Compression>,
    pub predictor: Option<Predictor>,
    pub statistics: Option<TiffStats>,
    pub geo_reference: GeoReference,
    pub overviews: Vec<TiffOverview>,
    pub interleave: Interleave,
    pub gdal_ghost_data: Option<GdalGhostData>, // Additional GDAL ghost metadata if the file was created with GDAL
    /// Per-band metadata (description, scale, offset) from GDAL metadata XML.
    /// Always contains one entry per band; vector position is the zero-based band index, with defaults for missing metadata.
    pub band_metadata: Vec<BandMetadata>,
    /// Valid-data AABB in WGS84: `[west, south, east, north]`.
    pub data_bounds: Option<[f64; 4]>,
}

pub enum ParseFromBufferError {
    BufferTooSmall(Vec<u8>),
    Error(crate::Error),
}

impl GeoTiffMetadata {
    /// Appends defaults for missing bands, preserving existing entries at their zero-based band positions.
    ///
    /// # Errors
    /// Returns [`Error::InvalidArgument`] without modifying metadata if the number of entries exceeds `band_count`.
    pub(crate) fn normalize_band_metadata(&mut self) -> Result<()> {
        let band_count = self.band_count as usize;
        if self.band_metadata.len() > band_count {
            return Err(Error::InvalidArgument(format!(
                "Band metadata has {} entries, exceeding band count {}",
                self.band_metadata.len(),
                self.band_count
            )));
        }

        self.band_metadata.resize_with(band_count, BandMetadata::default);
        Ok(())
    }

    pub fn from_file(path: &Path) -> Result<Self> {
        let mut file_reader = File::open(path)?;

        let mut buffer = Vec::with_capacity(io::COG_HEADER_SIZE);
        io::append_from_stream_to_buffer(&mut buffer, &mut file_reader, io::COG_HEADER_SIZE)?;
        let ghost_data = GdalGhostData::from_tiff_header_buffer(&buffer);
        file_reader.seek(std::io::SeekFrom::Start(0))?;

        let mut cog_buffer_reader = CogHeaderReader::from_stream(&mut file_reader, io::COG_HEADER_SIZE)?;
        if ghost_data.as_ref().is_some_and(|ghost| ghost.is_cog()) {
            cog_buffer_reader.seek(std::io::SeekFrom::Start(0))?;

            // This is a COG, try to read the tiff metadata with as litte io calls as possible by using the `CogHeaderReader`.
            // This errors however if a read occurs that is larger than the default header size.
            // In that case we will increase the buffer size until we can read the header successfully.

            loop {
                let res = decoder::parse_geotiff_metadata(&mut cog_buffer_reader);

                match res {
                    Err(Error::IOError(io_err) | Error::TiffError(tiff::TiffError::IoError(io_err)))
                        if io_err.kind() == std::io::ErrorKind::UnexpectedEof =>
                    {
                        // If the error is an EOF, we need more data to parse the header
                        let previous_size = cog_buffer_reader.cog_header().len();
                        cog_buffer_reader.increase_buffer_size(&mut file_reader)?;
                        if cog_buffer_reader.cog_header().len() == previous_size {
                            return Err(Error::IOError(io_err));
                        }
                        log::debug!("Cog header dit not fit in default header size, retry with increased buffer size");
                    }
                    Ok(mut meta) => {
                        meta.gdal_ghost_data = ghost_data;
                        return Ok(meta);
                    }
                    Err(e) => return Err(e),
                }
            }
        } else {
            file_reader.seek(std::io::SeekFrom::Start(0))?;
            decoder::parse_geotiff_metadata(&mut file_reader)
        }
    }

    pub fn from_buffer(buf: Vec<u8>) -> std::result::Result<Self, ParseFromBufferError> {
        let mut reader = CogHeaderReader::from_buffer(buf);
        match decoder::parse_geotiff_metadata(&mut reader) {
            Ok(meta) => Ok(meta),
            Err(Error::IOError(io_err) | Error::TiffError(tiff::TiffError::IoError(io_err)))
                if io_err.kind() == std::io::ErrorKind::UnexpectedEof =>
            {
                Err(ParseFromBufferError::BufferTooSmall(reader.into_buffer()))
            }

            Err(e) => Err(ParseFromBufferError::Error(e)),
        }
    }

    pub fn chunk_row_length(&self) -> u32 {
        match self.data_layout {
            ChunkDataLayout::Tiled(size) => size,
            ChunkDataLayout::Striped(_) => self.geo_reference.columns().count() as u32,
        }
    }

    pub(crate) fn supports_native_tile_decoding(&self) -> bool {
        self.is_tiled()
            && (self.band_count == 1 || self.interleave != Interleave::Pixel)
            && (cfg!(feature = "deflate") || !matches!(self.compression, Some(Compression::Deflate | Compression::LercDeflate)))
    }

    pub fn is_tiled(&self) -> bool {
        matches!(self.data_layout, ChunkDataLayout::Tiled(_))
    }
}

#[cfg(test)]
mod band_metadata_tests {
    use super::*;
    use crate::{RasterScale, RasterSize};

    fn metadata(band_count: u32, band_metadata: Vec<BandMetadata>) -> GeoTiffMetadata {
        GeoTiffMetadata {
            data_layout: ChunkDataLayout::Tiled(1),
            band_count,
            data_type: ArrayDataType::Uint8,
            compression: None,
            predictor: None,
            statistics: None,
            geo_reference: GeoReference::without_spatial_reference(RasterSize::square(1), None),
            overviews: Vec::new(),
            interleave: Interleave::Band,
            gdal_ghost_data: None,
            band_metadata,
            data_bounds: None,
        }
    }

    fn band_values(bands: &[BandMetadata]) -> Vec<(Option<&str>, Option<RasterScale>)> {
        bands.iter().map(|band| (band.description.as_deref(), band.scale)).collect()
    }

    #[test]
    fn empty_source_gets_defaults_for_every_band() -> Result<()> {
        for band_count in [0, 3] {
            let mut meta = metadata(band_count, Vec::new());
            meta.normalize_band_metadata()?;
            assert_eq!(band_values(&meta.band_metadata), vec![(None, None); band_count as usize]);
        }
        Ok(())
    }

    #[test]
    fn shorter_metadata_preserves_entries_and_interior_default_gaps() -> Result<()> {
        let scale = RasterScale { scale: 0.5, offset: -10.0 };
        let mut meta = metadata(
            4,
            vec![
                BandMetadata {
                    description: Some("Red".into()),
                    ..Default::default()
                },
                BandMetadata::default(),
                BandMetadata {
                    description: Some("Infrared".into()),
                    scale: Some(scale),
                },
            ],
        );
        meta.normalize_band_metadata()?;
        assert_eq!(
            band_values(&meta.band_metadata),
            vec![(Some("Red"), None), (None, None), (Some("Infrared"), Some(scale)), (None, None)]
        );
        Ok(())
    }

    #[test]
    fn already_dense_metadata_is_unchanged_without_reallocation() -> Result<()> {
        let bands = vec![
            BandMetadata {
                description: Some("Red".into()),
                scale: Some(RasterScale { scale: 2.0, offset: 1.0 }),
            },
            BandMetadata::default(),
        ];
        let mut meta = metadata(2, bands.clone());
        let pointer = meta.band_metadata.as_ptr();
        let capacity = meta.band_metadata.capacity();
        meta.normalize_band_metadata()?;
        assert_eq!(meta.band_metadata.as_ptr(), pointer);
        assert_eq!(meta.band_metadata.capacity(), capacity);
        assert_eq!(band_values(&meta.band_metadata), band_values(&bands));
        Ok(())
    }

    #[test]
    fn oversized_metadata_is_rejected_without_mutation() {
        for band_count in [0, 1] {
            let bands = vec![
                BandMetadata {
                    description: Some("Keep me".into()),
                    scale: Some(RasterScale { scale: 0.5, offset: -2.0 }),
                },
                BandMetadata::default(),
            ];
            let mut meta = metadata(band_count, bands.clone());
            let pointer = meta.band_metadata.as_ptr();
            let capacity = meta.band_metadata.capacity();
            let error = meta.normalize_band_metadata().expect_err("oversized metadata must be rejected");
            assert!(matches!(
                error,
                Error::InvalidArgument(message)
                    if message.contains("2 entries") && message.contains(&format!("count {band_count}"))
            ));
            assert_eq!(meta.band_metadata.as_ptr(), pointer);
            assert_eq!(meta.band_metadata.capacity(), capacity);
            assert_eq!(band_values(&meta.band_metadata), band_values(&bands));
        }
    }
}

#[cfg(test)]
mod safety_tests {
    use super::*;

    #[test]
    fn from_file_rejects_short_headers() -> Result<()> {
        let file = tempfile::NamedTempFile::new()?;
        for header in [b"II*\0\0\0\0\0".as_slice(), b"II+\0\x08\0\0\0\0\0\0\0\0\0\0\0".as_slice()] {
            for length in 0..header.len() {
                std::fs::write(file.path(), &header[..length])?;
                assert!(
                    GeoTiffMetadata::from_file(file.path()).is_err(),
                    "Expected truncated TIFF header of length {length} to be rejected"
                );
            }
        }
        Ok(())
    }

    #[test]
    fn from_file_rejects_truncated_metadata_with_recognized_ghost() -> Result<()> {
        let ghost = "LAYOUT=IFDS_BEFORE_DATA\nBLOCK_ORDER=ROW_MAJOR\nBLOCK_LEADER=SIZE_AS_UINT4\nBLOCK_TRAILER=LAST_4_BYTES_REPEATED\nKNOWN_INCOMPATIBLE_EDITION=NO\n";
        let mut header = b"II*\0".to_vec();
        let ifd_offset = u32::try_from(2 * io::COG_HEADER_SIZE).expect("test IFD offset fits in u32");
        header.extend_from_slice(&ifd_offset.to_le_bytes());
        header.extend_from_slice(format!("GDAL_STRUCTURAL_METADATA_SIZE={:06} bytes\n", ghost.len()).as_bytes());
        header.extend_from_slice(ghost.as_bytes());
        assert!(GdalGhostData::from_tiff_header_buffer(&header).is_some_and(|ghost| ghost.is_cog()));

        let file = tempfile::NamedTempFile::new()?;
        for file_size in [header.len(), io::COG_HEADER_SIZE + 1] {
            let mut contents = header.clone();
            contents.resize(file_size, 0);
            std::fs::write(file.path(), contents)?;

            let error = GeoTiffMetadata::from_file(file.path()).expect_err("IFD beyond EOF must be rejected");
            assert!(
                matches!(
                    &error,
                    Error::IOError(io_err) | Error::TiffError(tiff::TiffError::IoError(io_err))
                        if io_err.kind() == std::io::ErrorKind::UnexpectedEof
                ),
                "Expected UnexpectedEof for file size {file_size}, got {error:?}"
            );
        }
        Ok(())
    }
}

#[cfg(test)]
#[cfg(feature = "gdal")]
mod tests {

    use crate::{
        Tile, ZoomLevelStrategy,
        cog::{CogCreationOptions, PredictorSelection, create_cog_tiles},
        crs,
        raster::{self, formats},
        testutils,
    };

    use super::*;

    fn create_test_cog(
        input_tif: &Path,
        output_tif: &Path,
        tile_size: u32,
        compression: Option<Compression>,
        predictor: Option<PredictorSelection>,
        output_type: Option<ArrayDataType>,
        allow_sparse: bool,
    ) -> Result<()> {
        let opts = CogCreationOptions {
            min_zoom: Some(7),
            zoom_level_strategy: ZoomLevelStrategy::Closest,
            tile_size,
            allow_sparse,
            compression,
            predictor,
            output_data_type: output_type,
            aligned_levels: None,
            scale: false,
        };
        create_cog_tiles(input_tif, output_tif, opts)?;

        Ok(())
    }

    #[test_log::test]
    fn cog_metadata() -> Result<()> {
        let tmp = tempfile::tempdir().expect("Failed to create temporary directory");

        let input = testutils::workspace_test_data_dir().join("landusebyte.tif");
        let output = tmp.path().join("cog.tif");

        create_test_cog(&input, &output, Tile::TILE_SIZE, None, None, None, true)?;

        let meta = GeoTiffMetadata::from_file(&output)?;
        assert_eq!(meta.data_layout, ChunkDataLayout::Tiled(Tile::TILE_SIZE));
        assert_eq!(meta.data_type, ArrayDataType::Uint8);
        assert_eq!(meta.compression, None);
        assert_eq!(meta.predictor, None);
        assert_eq!(meta.geo_reference.nodata(), Some(255.0));
        assert_eq!(meta.geo_reference.projected_epsg(), Some(crs::epsg::WGS84_WEB_MERCATOR));
        assert_eq!(meta.overviews.len(), 4); // zoom levels 7 to 10

        Ok(())
    }

    #[test_log::test]
    fn cog_metadata_larger_then_default_header_size() -> Result<()> {
        let tmp = tempfile::tempdir().expect("Failed to create temporary directory");

        let input = testutils::workspace_test_data_dir().join("landusebyte.tif");
        let output = tmp.path().join("cog.tif");

        let opts = CogCreationOptions {
            min_zoom: Some(4),
            zoom_level_strategy: ZoomLevelStrategy::PreferHigher,
            tile_size: Tile::TILE_SIZE,
            allow_sparse: false,
            compression: None,
            predictor: None,
            output_data_type: Some(ArrayDataType::Uint8),
            aligned_levels: None,
            scale: false,
        };
        create_cog_tiles(&input, &output, opts)?;

        let meta = GeoTiffMetadata::from_file(&output)?;
        assert_eq!(meta.data_layout, ChunkDataLayout::Tiled(opts.tile_size));
        assert_eq!(meta.data_type, opts.output_data_type.unwrap());
        assert_eq!(meta.compression, None);
        assert_eq!(meta.predictor, None);
        assert_eq!(meta.geo_reference.nodata(), Some(255.0));
        assert_eq!(meta.geo_reference.projected_epsg(), Some(crs::epsg::WGS84_WEB_MERCATOR));
        assert_eq!(meta.overviews.len(), 7); // zoom levels 4 to 10

        Ok(())
    }

    #[test_log::test]
    fn geotiff_non_cog() -> Result<()> {
        let tmp = tempfile::tempdir().expect("Failed to create temporary directory");

        let input = testutils::workspace_test_data_dir().join("landusebyte.tif");
        let output = tmp.path().join("cog.tif");

        let options = vec![
            "-f".to_string(),
            "GTiff".to_string(),
            "-co".to_string(),
            "NUM_THREADS=ALL_CPUS".to_string(),
        ];

        let creation_options: Vec<(String, String)> = vec![];

        let src_ds = formats::gdal::open_dataset_read_only(input)?;
        raster::algo::gdal::warp_to_disk_cli(&src_ds, &output, &options, &creation_options, None)?;

        let meta = GeoTiffMetadata::from_file(&output)?;
        assert_eq!(meta.data_layout, ChunkDataLayout::Striped(3));
        assert_eq!(meta.data_type, ArrayDataType::Uint8);
        assert_eq!(meta.compression, None);
        assert_eq!(meta.predictor, None);
        assert_eq!(meta.geo_reference.nodata(), Some(255.0));
        assert_eq!(meta.geo_reference.projected_epsg(), Some(crs::epsg::BELGIAN_LAMBERT72));
        assert_eq!(meta.overviews.len(), 1);

        Ok(())
    }
}
