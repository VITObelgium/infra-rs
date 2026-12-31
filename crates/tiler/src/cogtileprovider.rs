use std::{
    collections::HashMap,
    f32,
    ops::Range,
    path::{Path, PathBuf},
    sync::Arc,
};

use geo::{Array as _, ArrayNum, Coordinate, DenseArray, LatLonBounds, Tile, crs, geotiff};
use geo::{cog::WebTilesReader, geotiff::GeoTiffMetadata};
use inf::Legend;
use raster_tile::{CompressionAlgorithm, RasterTileIO};

use crate::{
    Error, PixelFormat, Result, TileProvider, WarpingTileProvider, imageprocessing,
    layermetadata::{LayerId, LayerMetadata, LayerSourceType},
    tiledata::TileData,
    tileformat::TileFormat,
    tileprovider::{ColorMappedTileRequest, TileRequest, unique_layer_id},
    tileproviderfactory::TileProviderOptions,
};

fn check_cancelled(cancelled: &impl Fn() -> bool) -> Result<()> {
    if cancelled() { Err(geo::Error::Cancelled.into()) } else { Ok(()) }
}

pub struct CogTileProvider {
    meta: Vec<LayerMetadata>,
}

impl CogTileProvider {
    pub fn new(path: &Path, _opts: &TileProviderOptions) -> Result<Self> {
        let cog = Arc::new(WebTilesReader::new(GeoTiffMetadata::from_file(path)?)?);
        let meta = cog.cog_metadata();
        let tile_info = cog.tile_info();
        let bounds = crate::rasterprocessing::metadata_bounds_wgs84(meta.geo_reference.clone())?;

        let base_meta = LayerMetadata {
            id: unique_layer_id(),
            path: PathBuf::from(path),
            min_zoom: tile_info.min_zoom,
            max_zoom: tile_info.max_zoom,
            tile_size: Some(meta.chunk_row_length()),
            tile_format: TileFormat::RasterTile,
            name: path
                .file_name()
                .map_or("COG".to_string(), |name| name.to_string_lossy().into_owned()),
            description: String::default(),
            epsg: Some(crs::epsg::WGS84_WEB_MERCATOR),
            bounds: bounds.array(),
            url: "".to_string(),
            source_is_web_mercator: true,
            supports_dpi_ratio: false,
            nodata: meta.geo_reference.nodata(),
            scale: meta.geo_reference.scale(),
            min_value: meta.statistics.as_ref().map_or(f64::NAN, |stat| stat.minimum_value) as f32,
            max_value: meta.statistics.as_ref().map_or(f64::NAN, |stat| stat.maximum_value) as f32,
            data_type: meta.data_type,
            source_format: LayerSourceType::CloudOptimizedGeoTiff,
            scheme: "xyz".into(),
            additional_data: HashMap::new(),
            band_nr: Some(1),
            geo_reference: Some(Arc::new(meta.geo_reference.clone())),
            tileprovider_data: Some(Box::new(cog.clone())),
        };

        log::info!(
            "[TILE] Serving {} [{}] ({})",
            base_meta.name,
            base_meta.tile_format,
            path.file_name().unwrap_or_default().to_string_lossy()
        );

        let meta = tile_info
            .band_metadata
            .iter()
            .enumerate()
            .map(|(index, band)| {
                let mut meta = base_meta.clone();
                meta.id = unique_layer_id();
                meta.band_nr = Some(index + 1);
                meta.description = band.description.clone().unwrap_or_default();
                meta.scale = band.scale;
                if tile_info.band_count > 1 {
                    meta.name = format!("{} Band {}", meta.name, index + 1);
                }
                meta
            })
            .collect();
        Ok(CogTileProvider { meta })
    }

    pub fn tiff_is_cog(path: &Path) -> bool {
        geotiff::io::file_is_cog(path)
    }

    fn read_tile_data<T: ArrayNum>(meta: &LayerMetadata, tile: &Tile, tile_size: u32) -> Result<DenseArray<T>> {
        if Some(tile_size) != meta.tile_size {
            return Err(Error::InvalidArgument("Invalid COG tile size requested".to_string()));
        }

        crate::requestlimits::checked_side(*tile, tile_size, 1, 1, size_of::<T>())?;
        let band = Self::band_index(meta)?;
        Ok(Self::reader(meta)?
            .read_tile_data_as::<T>(tile, band, &mut std::fs::File::open(&meta.path)?)?
            .unwrap_or_else(DenseArray::empty))
    }

    fn reader(meta: &LayerMetadata) -> Result<&WebTilesReader> {
        meta.tileprovider_data
            .as_deref()
            .and_then(|data| data.as_ref().downcast_ref::<WebTilesReader>())
            .ok_or_else(|| Error::InvalidArgument("Missing COG reader in layer metadata".into()))
    }

    pub fn multiband_tile_cancellable(
        meta: &LayerMetadata,
        req: &TileRequest,
        bands: Range<usize>,
        cancelled: impl Fn() -> bool,
    ) -> Result<Vec<DenseArray<f32>>> {
        let cog = Self::reader(meta)?;
        Self::validate_multiband_request(cog, req, &bands)?;
        check_cancelled(&cancelled)?;

        if req.tile.z() < cog.tile_info().min_zoom {
            // Below the min zoom level requires a warp instead of direct tile read
            let arrays = WarpingTileProvider::read_multiband_cog_tile_warped(&meta.path, req, bands)?;
            check_cancelled(&cancelled)?;
            return Ok(arrays);
        }

        let band_count = bands.len();
        let arrays = cog.read_multi_band_tile_data_cancellable(&req.tile, bands, &mut std::fs::File::open(&meta.path)?, &cancelled)?;
        let Some(arrays) = arrays else {
            return Ok((0..band_count).map(|_| DenseArray::empty()).collect());
        };
        Self::convert_multiband_arrays(arrays, &cancelled)
    }

    fn convert_multiband_arrays(arrays: Vec<geo::AnyDenseArray>, cancelled: &impl Fn() -> bool) -> Result<Vec<DenseArray<f32>>> {
        let arrays = arrays
            .into_iter()
            .map(|array| {
                check_cancelled(cancelled)?;
                let array = array.cast_into_dense_array::<f32>();
                Ok(if array.contains_data() { array } else { DenseArray::empty() })
            })
            .collect::<Result<Vec<_>>>()?;
        check_cancelled(cancelled)?;
        Ok(arrays)
    }

    fn validate_multiband_request(cog: &WebTilesReader, req: &TileRequest, bands: &Range<usize>) -> Result<()> {
        if bands.start == 0 || bands.is_empty() || bands.end - 1 > cog.cog_metadata().band_count as usize {
            return Err(Error::InvalidArgument(format!("Invalid 1-based COG band range: {bands:?}")));
        }
        if req.tile_size != cog.cog_metadata().chunk_row_length() || req.dpi_ratio != 1 {
            return Err(Error::InvalidArgument("COG tiles require native tile size and DPI ratio 1".into()));
        }
        let sample_bytes = usize::from(cog.cog_metadata().data_type.bytes()).max(size_of::<f32>());
        crate::requestlimits::checked_side(req.tile, req.tile_size, req.dpi_ratio, bands.len(), sample_bytes)?;
        Ok(())
    }

    fn layer_ref(&self, id: LayerId) -> Result<&LayerMetadata> {
        self.meta
            .iter()
            .find(|meta| meta.id == id)
            .ok_or_else(|| Error::InvalidArgument(format!("Invalid layer id: {id}")))
    }

    fn read_vrt_tile<T: ArrayNum>(meta: &LayerMetadata, tile: &Tile, tile_size: u32) -> Result<TileData> {
        let tile_data = Self::read_tile_data::<T>(meta, tile, tile_size)?;
        if tile_data.is_empty() {
            return Ok(TileData::default());
        }

        let raster_tile = tile_data.encode_raster_tile(CompressionAlgorithm::Lz4Block)?;
        Ok(TileData::new(meta.tile_format, PixelFormat::Native, raster_tile))
    }

    fn read_png_tile<T: ArrayNum>(meta: &LayerMetadata, tile: &Tile, tile_size: u32, dpi_ratio: u8) -> Result<TileData> {
        let raw_tile_data = Self::read_tile_data::<T>(meta, tile, tile_size)?;
        if raw_tile_data.is_empty() {
            return Ok(TileData::default());
        }

        // The default legend is with grayscale colors in range 0-255
        imageprocessing::raw_tile_to_png_color_mapped::<T>(
            raw_tile_data.as_ref(),
            (tile_size * dpi_ratio as u32) as usize,
            (tile_size * dpi_ratio as u32) as usize,
            Some(T::NODATA),
            &Legend::default(),
        )
    }

    fn read_tile_data_color_mappped<T: ArrayNum>(meta: &LayerMetadata, tile_req: &ColorMappedTileRequest) -> Result<TileData> {
        log::debug!(
            "COG color map tile: {}@{}x {}px {}",
            tile_req.tile,
            tile_req.dpi_ratio,
            tile_req.tile_size,
            meta.data_type
        );

        if tile_req.dpi_ratio != 1 {
            return Err(Error::InvalidArgument("DPI ratio is not supported for COG tiles".to_string()));
        }

        if Some(tile_req.tile_size) != meta.tile_size {
            return Err(Error::InvalidArgument("Invalid COG tile size requested".to_string()));
        }

        let tile_data = Self::read_tile_data::<T>(meta, &tile_req.tile, tile_req.tile_size)?;
        if tile_data.is_empty() {
            return Ok(TileData::default());
        }

        imageprocessing::raw_tile_to_png_color_mapped::<T>(
            tile_data.as_slice(),
            tile_req.tile_size as usize,
            tile_req.tile_size as usize,
            Some(T::NODATA),
            tile_req.legend,
        )
    }

    pub fn tile(meta: &LayerMetadata, req: &TileRequest) -> Result<TileData> {
        if Some(req.tile_size) != meta.tile_size {
            return Err(Error::InvalidArgument("Invalid COG tile size requested".to_string()));
        }

        if req.dpi_ratio != 1 {
            return Err(Error::InvalidArgument("DPI ratio is not supported for COG tiles".to_string()));
        }

        match req.tile_format {
            TileFormat::Png => match meta.data_type {
                geo::ArrayDataType::Int8 => Self::read_png_tile::<i8>(meta, &req.tile, req.tile_size, req.dpi_ratio),
                geo::ArrayDataType::Uint8 => Self::read_png_tile::<u8>(meta, &req.tile, req.tile_size, req.dpi_ratio),
                geo::ArrayDataType::Int16 => Self::read_png_tile::<i16>(meta, &req.tile, req.tile_size, req.dpi_ratio),
                geo::ArrayDataType::Uint16 => Self::read_png_tile::<u16>(meta, &req.tile, req.tile_size, req.dpi_ratio),
                geo::ArrayDataType::Int32 => Self::read_png_tile::<i32>(meta, &req.tile, req.tile_size, req.dpi_ratio),
                geo::ArrayDataType::Uint32 => Self::read_png_tile::<u32>(meta, &req.tile, req.tile_size, req.dpi_ratio),
                geo::ArrayDataType::Int64 => Self::read_png_tile::<i64>(meta, &req.tile, req.tile_size, req.dpi_ratio),
                geo::ArrayDataType::Uint64 => Self::read_png_tile::<u64>(meta, &req.tile, req.tile_size, req.dpi_ratio),
                geo::ArrayDataType::Float32 => Self::read_png_tile::<f32>(meta, &req.tile, req.tile_size, req.dpi_ratio),
                geo::ArrayDataType::Float64 => Self::read_png_tile::<f64>(meta, &req.tile, req.tile_size, req.dpi_ratio),
            },
            TileFormat::RasterTile => match meta.data_type {
                geo::ArrayDataType::Int8 => Self::read_vrt_tile::<i8>(meta, &req.tile, req.tile_size),
                geo::ArrayDataType::Uint8 => Self::read_vrt_tile::<u8>(meta, &req.tile, req.tile_size),
                geo::ArrayDataType::Int16 => Self::read_vrt_tile::<i16>(meta, &req.tile, req.tile_size),
                geo::ArrayDataType::Uint16 => Self::read_vrt_tile::<u16>(meta, &req.tile, req.tile_size),
                geo::ArrayDataType::Int32 => Self::read_vrt_tile::<i32>(meta, &req.tile, req.tile_size),
                geo::ArrayDataType::Uint32 => Self::read_vrt_tile::<u32>(meta, &req.tile, req.tile_size),
                geo::ArrayDataType::Int64 => Self::read_vrt_tile::<i64>(meta, &req.tile, req.tile_size),
                geo::ArrayDataType::Uint64 => Self::read_vrt_tile::<u64>(meta, &req.tile, req.tile_size),
                geo::ArrayDataType::Float32 => Self::read_vrt_tile::<f32>(meta, &req.tile, req.tile_size),
                geo::ArrayDataType::Float64 => Self::read_vrt_tile::<f64>(meta, &req.tile, req.tile_size),
            },
            _ => Err(Error::InvalidArgument("Invalid pixel format".to_string())),
        }
    }

    pub fn tile_color_mapped(meta: &LayerMetadata, tile_req: &ColorMappedTileRequest) -> Result<TileData> {
        match meta.data_type {
            geo::ArrayDataType::Int8 => Self::read_tile_data_color_mappped::<i8>(meta, tile_req),
            geo::ArrayDataType::Uint8 => Self::read_tile_data_color_mappped::<u8>(meta, tile_req),
            geo::ArrayDataType::Int16 => Self::read_tile_data_color_mappped::<i16>(meta, tile_req),
            geo::ArrayDataType::Uint16 => Self::read_tile_data_color_mappped::<u16>(meta, tile_req),
            geo::ArrayDataType::Int32 => Self::read_tile_data_color_mappped::<i32>(meta, tile_req),
            geo::ArrayDataType::Uint32 => Self::read_tile_data_color_mappped::<u32>(meta, tile_req),
            geo::ArrayDataType::Int64 => Self::read_tile_data_color_mappped::<i64>(meta, tile_req),
            geo::ArrayDataType::Uint64 => Self::read_tile_data_color_mappped::<u64>(meta, tile_req),
            geo::ArrayDataType::Float32 => Self::read_tile_data_color_mappped::<f32>(meta, tile_req),
            geo::ArrayDataType::Float64 => Self::read_tile_data_color_mappped::<f64>(meta, tile_req),
        }
    }

    // pub fn value_range_for_extent(_meta: &LayerMetadata, _extent: LatLonBounds, _zoom: Option<i32>) -> Result<std::ops::Range<f64>> {
    //     Err(Error::Runtime("Extent value range not supported for vector tiles".to_string()))
    // }

    fn band_index(meta: &LayerMetadata) -> Result<geotiff::BandIndex> {
        geotiff::BandIndex::new(meta.band_nr.unwrap_or(1))
            .ok_or_else(|| Error::InvalidArgument("Band index is 1-based and must be >= 1".to_string()))
    }

    pub(crate) fn raster_pixel(meta: &LayerMetadata, coord: Coordinate, dpi_ratio: u8) -> Result<Option<f32>> {
        if dpi_ratio != 1 {
            return Err(Error::InvalidArgument("DPI ratio is not supported for COG tiles".to_string()));
        }

        let reader = Self::reader(meta)?;
        let tile = crate::requestlimits::pixel_tile(coord, meta.max_zoom)?;
        let side = reader.cog_metadata().chunk_row_length();
        crate::requestlimits::checked_side(tile, side, dpi_ratio, 1, reader.cog_metadata().data_type.bytes().into())?;
        let Some((x, y)) = tile.coordinate_pixel_offset(coord, side) else {
            return Ok(None);
        };
        let data = reader.read_tile_data(&tile, Self::band_index(meta)?, std::fs::File::open(&meta.path)?)?;
        // Sparse chunks decode to empty arrays. cell_value checks native nodata before casting.
        Ok(data
            .filter(|array| !array.is_empty())
            .and_then(|array| array.cell_value::<f32>(geo::Cell::from_row_col(y as i32, x as i32))))
    }
}

impl TileProvider for CogTileProvider {
    fn extent_value_range(&self, layer_id: LayerId, extent: LatLonBounds, zoom: Option<i32>) -> Result<Range<f64>> {
        WarpingTileProvider::value_range_for_extent(self.layer_ref(layer_id)?, extent, zoom)
    }

    fn get_raster_value(&self, layer_id: LayerId, coord: Coordinate, dpi_ratio: u8) -> Result<Option<f32>> {
        Self::raster_pixel(self.layer_ref(layer_id)?, coord, dpi_ratio)
    }

    fn get_tile(&self, layer_id: LayerId, req: &TileRequest) -> Result<TileData> {
        Self::tile(self.layer_ref(layer_id)?, req)
    }

    fn get_tile_color_mapped(&self, layer_id: LayerId, req: &ColorMappedTileRequest) -> Result<TileData> {
        Self::tile_color_mapped(self.layer_ref(layer_id)?, req)
    }

    fn layers(&self) -> Vec<LayerMetadata> {
        self.meta.clone()
    }

    fn layer(&self, id: LayerId) -> Result<LayerMetadata> {
        Ok(self.layer_ref(id)?.clone())
    }
}

#[cfg(all(test, feature = "gdal"))]
mod tests {
    use super::*;

    use crate::{TileProvider, tileproviderfactory::TileProviderOptions};
    use geo::raster::formats;
    use inf::{
        Legend,
        colormap::{ColorMap, ColorMapDirection, ColorMapPreset},
    };
    use path_macro::path;

    fn test_raster() -> std::path::PathBuf {
        path!(env!("CARGO_MANIFEST_DIR") / ".." / ".." / "tests" / "data" / "landusebyte.tif")
    }

    fn create_test_cog(input_tif: &Path, output_tif: &Path, tile_size: u32, compress: &str) -> Result<()> {
        let src_ds = formats::gdal::open_dataset_read_only(input_tif).expect("Failed to open test COG input file");
        let options = vec![
            "-f".to_string(),
            "COG".to_string(),
            "-co".to_string(),
            format!("BLOCKSIZE={tile_size}"),
            "-co".to_string(),
            "TILING_SCHEME=GoogleMapsCompatible".to_string(),
            "-co".to_string(),
            format!("COMPRESS={compress}"),
            "-co".to_string(),
            "ADD_ALPHA=NO".to_string(),
            "-co".to_string(),
            "STATISTICS=YES".to_string(),
            "-co".to_string(),
            "OVERVIEWS=IGNORE_EXISTING".to_string(),
            "-co".to_string(),
            "RESAMPLING=NEAREST".to_string(),
            "-co".to_string(),
            "OVERVIEW_RESAMPLING=NEAREST".to_string(),
            "-co".to_string(),
            "NUM_THREADS=ALL_CPUS".to_string(),
        ];

        geo::raster::algo::gdal::warp_to_disk_cli(&src_ds, output_tif, &options, &vec![], None).expect("Failed to create test COG file");

        Ok(())
    }

    #[test]
    fn test_cog_tile_decompression() -> Result<()> {
        const COG_TILE_SIZE: u32 = 256;
        let tmp = tempfile::tempdir().expect("Failed to create temporary directory");

        let no_compression_output = tmp.path().join("cog_no_compression.tif");
        create_test_cog(&test_raster(), &no_compression_output, COG_TILE_SIZE, "NONE")?;

        let lzw_compression_output = tmp.path().join("cog_lzw_compression.tif");
        create_test_cog(&test_raster(), &lzw_compression_output, COG_TILE_SIZE, "LZW")?;

        let cog_tiler_uncompressed = CogTileProvider::new(&no_compression_output, &TileProviderOptions::default())?;
        let cog_tiler_lzw = CogTileProvider::new(&lzw_compression_output, &TileProviderOptions::default())?;

        let layerid_uncompressed = cog_tiler_uncompressed.layers().first().unwrap().id;
        let layerid_lzw = cog_tiler_lzw.layers().first().unwrap().id;

        let tile = Tile { z: 10, x: 524, y: 341 };
        let request = TileRequest {
            tile,
            dpi_ratio: 1,
            tile_size: COG_TILE_SIZE,
            tile_format: TileFormat::RasterTile,
        };

        let uncompressed_tile = cog_tiler_uncompressed.get_tile(layerid_uncompressed, &request)?;
        let lzw_tile = cog_tiler_lzw.get_tile(layerid_lzw, &request)?;
        assert_eq!(uncompressed_tile.data, lzw_tile.data);

        let legend = Legend::linear(
            &ColorMap::Preset(ColorMapPreset::Greys, ColorMapDirection::Regular),
            0.0..254.0,
            None,
        )?;

        let request = ColorMappedTileRequest {
            tile,
            dpi_ratio: 1,
            tile_size: COG_TILE_SIZE,
            legend: &legend,
        };

        let uncompressed_tile = cog_tiler_uncompressed.get_tile_color_mapped(layerid_uncompressed, &request)?;
        let lzw_tile = cog_tiler_lzw.get_tile_color_mapped(layerid_lzw, &request)?;

        assert_eq!(uncompressed_tile.data, lzw_tile.data);

        Ok(())
    }
}
