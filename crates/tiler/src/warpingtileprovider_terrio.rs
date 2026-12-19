use std::{ops::Range, path::Path, sync::Arc};

use geo::{
    Array, ArrayDataType, ArrayMetadata, ArrayNum, Coordinate, DenseArray, GeoTransform, LatLonBounds, RasterMetadata, RasterSize, Tile,
    crs,
    raster::formats::{RasterFileFormat, RasterFormat, RasterFormatDyn, terrio::TerrioRasterIO},
};
use inf::{Legend, allocate::aligned_vec_from_iter};
use terrio::{
    DataType, LazyRaster, RasterDataset, Window, WindowOptions,
    crs::{SpatialRef, Transformer},
    ops::warp::{AlphaBand, Nodata as WarpNodata, WarpOptions, WarpSource, WarpSourceInfo, suggested_grid, warp_sources},
    raster::RasterData,
};

use crate::{
    ColorMappedTileRequest, Error, LayerId, LayerMetadata, Result, TileData, TileFormat, TileProvider, TileRequest, imageprocessing,
    tileprovider::unique_layer_id, tileproviderfactory::TileProviderOptions,
};

/// Serves georeferenced GeoTIFF, VRT and `NetCDF` rasters as Web Mercator XYZ tiles using Terrio.
///
/// Each raster band is a layer. Build `tiler` with `default-features = false, features = ["terrio"]`
/// to use this provider without linking GDAL or PROJ.
pub struct WarpingTileProvider {
    layers: Vec<LayerMetadata>,
}

impl WarpingTileProvider {
    /// Opens a raster, reads its layer metadata and optionally computes statistics on raw values.
    pub fn new(path: &Path, opts: &TileProviderOptions) -> Result<Self> {
        let format = RasterFileFormat::guess_from_path(path);
        if !Self::supports_raster_type(format) {
            return Err(Error::InvalidArgument(format!("Unsupported Terrio raster: {}", path.display())));
        }

        let raster = TerrioRasterIO::open_read_only(path)?;
        let web_mercator = SpatialRef::from_epsg(crs::epsg::WGS84_WEB_MERCATOR.code().into())?;
        let subdatasets = if format == RasterFileFormat::Netcdf {
            raster.inner().subdatasets()
        } else {
            Vec::new()
        };

        let layers = if subdatasets.is_empty() {
            Self::read_layers(path, raster, opts, &web_mercator)?
        } else {
            let mut layers = Vec::new();
            let mut last_error = None;
            for subdataset in subdatasets {
                let path = Path::new(&subdataset.name);
                match TerrioRasterIO::open_read_only(path)
                    .map_err(Error::from)
                    .and_then(|raster| Self::read_layers(path, raster, opts, &web_mercator))
                {
                    Ok(bands) => layers.extend(bands),
                    Err(error) => {
                        log::warn!("Failed to read subdataset {}: {error}", subdataset.name);
                        last_error = Some(error);
                    }
                }
            }

            if layers.is_empty()
                && let Some(error) = last_error
            {
                return Err(error);
            }
            layers
        };

        Ok(Self { layers })
    }

    fn read_layers(
        path: &Path,
        mut reader: TerrioRasterIO,
        opts: &TileProviderOptions,
        web_mercator: &SpatialRef,
    ) -> Result<Vec<LayerMetadata>> {
        let raster = reader.inner();
        let header = raster.header();
        let source_crs = header.crs();
        let width = raster.width();
        let height = raster.height();
        let transform = GeoTransform::new(header.geo_transform());
        if source_crs.is_unknown() || header.geotransform_present == Some(false) || width == 0 || height == 0 || raster.band_count() == 0 {
            return Err(Error::InvalidArgument(format!(
                "Raster requires an affine grid and CRS: {}",
                path.display()
            )));
        }

        let corners = [
            transform.apply(0.0, 0.0),
            transform.apply(width as f64, 0.0),
            transform.apply(0.0, height as f64),
            transform.apply(width as f64, height as f64),
        ];

        let source_bounds = corners.into_iter().fold(Bounds::empty(), |bounds, p| bounds.include(p.x(), p.y()));
        let bounds = Transformer::new(&source_crs, &SpatialRef::from_epsg(crs::epsg::WGS84.code().into())?)?
            .transform_bounds(source_bounds.tuple())?;
        let pixel_size = if source_crs.is_geographic() {
            let [_, dx, _, _, dy, _] = transform.coefficients();
            dx.hypot(dy) * geo::constants::EARTH_CIRCUMFERENCE_M / 360.0
        } else {
            let (mercator_grid, _, _) = suggested_grid(width, height, transform.into(), &source_crs, web_mercator)?;
            mercator_grid[1]
        };

        let max_zoom = Tile::zoom_level_for_pixel_size(pixel_size, opts.zoom_level_strategy, Tile::TILE_SIZE).clamp(0, 31);
        let overview_count = raster.overviews().len();
        let min_zoom = if overview_count == 0 {
            0
        } else {
            (max_zoom - overview_count as i32).max(0)
        };
        let epsg = source_crs.authority().and_then(|(authority, code)| match authority {
            "EPSG" => u16::try_from(code).ok().map(crs::Epsg::new),
            _ => None,
        });
        let source_format = crate::rasterprocessing::source_type_for_path(path);
        let name = path.file_stem().unwrap_or_default().to_string_lossy();
        let name = match path.to_str().and_then(|path| path.split_once("\":")) {
            Some((_, variable)) if source_format == crate::LayerSourceType::Netcdf => format!("{name} - {}", variable.trim_matches('"')),
            _ => name.into_owned(),
        };
        let band_count = raster.band_count();
        let mut layers = Vec::with_capacity(band_count);
        for band in 1..=band_count {
            let georef = reader.georeference(band)?;
            let band_meta = header.band_metadata.get(band - 1);
            let stats = if opts.calculate_stats {
                window_range(reader.inner_mut(), band, Window::full(width, height))?
            } else {
                None
            };
            layers.push(LayerMetadata {
                id: unique_layer_id(),
                path: path.to_path_buf(),
                name: if band_count == 1 {
                    name.clone()
                } else {
                    format!("{name} - Band {band:05}")
                },
                description: band_meta.and_then(|m| m.description.clone()).unwrap_or_default(),
                url: String::new(),
                source_is_web_mercator: epsg == Some(crs::epsg::WGS84_WEB_MERCATOR),
                min_value: stats.as_ref().map_or(f32::NAN, |r| r.start as f32),
                max_value: stats.as_ref().map_or(f32::NAN, |r| r.end as f32),
                scale: georef.scale(),
                min_zoom,
                max_zoom,
                nodata: georef.nodata(),
                bounds: [bounds.0, bounds.1, bounds.2, bounds.3],
                data_type: reader.data_type(band)?,
                epsg,
                tile_format: TileFormat::Png,
                tile_size: None,
                supports_dpi_ratio: true,
                source_format,
                scheme: "xyz".into(),
                additional_data: Default::default(),
                band_nr: Some(band),
                geo_reference: Some(Arc::new(georef)),
                tileprovider_data: None,
            });
        }

        Ok(layers)
    }

    /// Returns whether Terrio is used for this raster format.
    pub fn supports_raster_type(format: RasterFileFormat) -> bool {
        matches!(format, RasterFileFormat::GeoTiff | RasterFileFormat::Vrt | RasterFileFormat::Netcdf)
    }

    fn layer_ref(&self, id: LayerId) -> Result<&LayerMetadata> {
        self.layers
            .iter()
            .find(|layer| layer.id == id)
            .ok_or_else(|| Error::InvalidArgument(format!("Invalid layer id: {id}")))
    }

    fn warp_tile(path: &Path, band: usize, output_type: Option<DataType>, tile: Tile, size: usize) -> Result<RasterDataset> {
        let bounds = tile.web_mercator_bounds();
        let mut raster = TerrioRasterIO::open_read_only(path)?.into_inner();
        let data_type = output_type.unwrap_or_else(|| raster.band_data_type(band));
        let options = WarpOptions {
            dst_srs: Some(SpatialRef::from_epsg(crs::epsg::WGS84_WEB_MERCATOR.code().into())?),
            extent: Some((
                bounds.bottom_left().x(),
                bounds.bottom_left().y(),
                bounds.top_right().x(),
                bounds.top_right().y(),
            )),
            size: Some((size, size)),
            output_type: Some(data_type),
            dst_nodata: WarpNodata::Values(vec![ArrayDataType::from(data_type).default_nodata_value()]),
            src_alpha: AlphaBand::None,
            dst_alpha: AlphaBand::None,
            error_threshold: 0.0,
            ..Default::default()
        };

        Ok(warp_sources(&mut [&mut RasterBand { raster: &mut raster, band }], &options)?)
    }

    pub(crate) fn read_multiband_cog_tile_warped(path: &Path, req: &TileRequest, bands: Range<usize>) -> Result<Vec<DenseArray<f32>>> {
        let size = scaled_tile_size(req.tile_size, req.dpi_ratio)?;
        bands
            .map(|band| {
                let warped = Self::warp_tile(path, band, Some(DataType::F32), req.tile, size)?;
                let RasterData::F32(values) = warped.raster.data else {
                    return Err(Error::Runtime("Expected Float32 output from COG warp".into()));
                };
                if values.iter().all(|v| v.is_nan()) {
                    return Ok(DenseArray::empty());
                }
                Ok(DenseArray::new(
                    RasterMetadata::sized_for_type::<f32>(RasterSize::square(size as i32)),
                    aligned_vec_from_iter(values),
                )?)
            })
            .collect()
    }

    fn render(layer: &LayerMetadata, req: &TileRequest, legend: &Legend) -> Result<TileData> {
        let size = scaled_tile_size(req.tile_size, req.dpi_ratio)?;
        if !(layer.min_zoom..=layer.max_zoom).contains(&req.tile.z()) {
            return Ok(TileData::default());
        }
        let warped = Self::warp_tile(&layer.path, layer.band_nr.unwrap_or(1), None, req.tile, size)?;
        macro_rules! encode {
            ($values:expr) => {
                encode_tile($values, size as i32, req.tile_format, legend)
            };
        }
        match warped.raster.data {
            RasterData::U8(values) => encode!(values),
            RasterData::I8(values) => encode!(values),
            RasterData::U16(values) => encode!(values),
            RasterData::I16(values) => encode!(values),
            RasterData::U32(values) => encode!(values),
            RasterData::I32(values) => encode!(values),
            RasterData::U64(values) => encode!(values),
            RasterData::I64(values) => encode!(values),
            RasterData::F32(values) => encode!(values),
            RasterData::F64(values) => encode!(values),
        }
    }

    pub fn value_range_for_extent(layer: &LayerMetadata, extent: LatLonBounds, _zoom: Option<i32>) -> Result<Range<f64>> {
        let mut raster = TerrioRasterIO::open_read_only(&layer.path)?.into_inner();
        let window = extent_window(&raster, extent, layer.bounds)?;
        match window {
            Some(window) => window_range(&mut raster, layer.band_nr.unwrap_or(1), window)?,
            None => None,
        }
        .ok_or_else(|| Error::Runtime(format!("No raster data in extent: {} - {}", extent.northwest(), extent.southeast())))
    }

    pub fn raster_pixel(layer: &LayerMetadata, coord: Coordinate, dpi_ratio: u8) -> Result<Option<f32>> {
        let size = scaled_tile_size(Tile::TILE_SIZE, dpi_ratio)?;
        if !coord.is_valid() {
            return Err(Error::InvalidArgument(format!("Invalid coordinate: {coord}")));
        }
        let point = crs::lat_lon_to_web_mercator(coord);
        if !point.x().is_finite() || !point.y().is_finite() {
            return Ok(None);
        }
        let tile = Tile::for_coordinate(coord, layer.max_zoom);
        let warped = Self::warp_tile(&layer.path, layer.band_nr.unwrap_or(1), None, tile, size)?;
        let inverse = GeoTransform::new(warped.geo_transform()).invert()?;
        let pixel = inverse.apply(point.x(), point.y());
        let nodata = warped.band_nodata(1);
        Ok(warped
            .raster
            .get_raw(0, pixel.y().floor() as isize, pixel.x().floor() as isize)
            .filter(|&value| valid_value(value, nodata))
            .map(|value| value as f32))
    }

    pub fn tile(layer: &LayerMetadata, req: &TileRequest) -> Result<TileData> {
        Self::render(layer, req, &Legend::default())
    }

    pub fn color_mapped_tile(layer: &LayerMetadata, req: &ColorMappedTileRequest) -> Result<TileData> {
        Self::render(
            layer,
            &TileRequest {
                tile: req.tile,
                tile_size: req.tile_size,
                dpi_ratio: req.dpi_ratio,
                tile_format: TileFormat::Png,
            },
            req.legend,
        )
    }
}

impl TileProvider for WarpingTileProvider {
    fn layers(&self) -> Vec<LayerMetadata> {
        self.layers.clone()
    }

    fn layer(&self, id: LayerId) -> Result<LayerMetadata> {
        self.layer_ref(id).cloned()
    }

    fn extent_value_range(&self, id: LayerId, extent: LatLonBounds, zoom: Option<i32>) -> Result<Range<f64>> {
        Self::value_range_for_extent(self.layer_ref(id)?, extent, zoom)
    }

    fn get_raster_value(&self, id: LayerId, coord: Coordinate, dpi_ratio: u8) -> Result<Option<f32>> {
        Self::raster_pixel(self.layer_ref(id)?, coord, dpi_ratio)
    }

    fn get_tile(&self, id: LayerId, req: &TileRequest) -> Result<TileData> {
        Self::tile(self.layer_ref(id)?, req)
    }

    fn get_tile_color_mapped(&self, id: LayerId, req: &ColorMappedTileRequest) -> Result<TileData> {
        Self::color_mapped_tile(self.layer_ref(id)?, req)
    }
}

fn scaled_tile_size(size: u32, dpi_ratio: u8) -> Result<usize> {
    if !(1..10).contains(&dpi_ratio) {
        return Err(Error::InvalidArgument(format!("Invalid dpi ratio {dpi_ratio}")));
    }
    // RasterTile headers store dimensions as u16.
    size.checked_mul(u32::from(dpi_ratio))
        .and_then(|size| u16::try_from(size).ok())
        .filter(|&size| size > 0)
        .map(usize::from)
        .ok_or_else(|| Error::InvalidArgument(format!("Invalid tile size {size} at dpi ratio {dpi_ratio}")))
}

fn encode_tile<T: ArrayNum>(values: Vec<T>, size: i32, format: TileFormat, legend: &Legend) -> Result<TileData> {
    if values.iter().all(|value| value.is_nodata()) {
        return Ok(TileData::default());
    }
    let tile = DenseArray::new(
        RasterMetadata::sized_for_type::<T>(RasterSize::square(size)),
        aligned_vec_from_iter(values),
    )?;
    imageprocessing::encode_warped_tile(&tile, format, legend)
}

/// Exposes just one band to the warper so requests for a single layer only decode that band.
struct RasterBand<'a> {
    raster: &'a mut LazyRaster,
    band: usize,
}

impl WarpSource for RasterBand<'_> {
    fn info(&mut self) -> terrio::Result<WarpSourceInfo> {
        let mut header = self.raster.header();
        let nodata = header.band_nodata(self.band);
        header.raster.bands = 1;
        header.raster.data_type = self.raster.band_data_type(self.band);
        header.raster.nodata = nodata.unwrap_or(f64::NAN);
        header.has_nodata = nodata.is_some();
        header.band_nodata = vec![nodata];
        header.band_metadata = header.band_metadata.get(self.band - 1).cloned().into_iter().collect();
        Ok(WarpSourceInfo {
            raster: header,
            overviews: self.raster.overviews(),
        })
    }

    fn read_window(&mut self, window: Window, options: &WindowOptions) -> terrio::Result<RasterDataset> {
        self.raster.read_window(
            window,
            &WindowOptions {
                bands: vec![self.band],
                overview: options.overview,
            },
        )
    }

    fn has_mask(&mut self) -> terrio::Result<bool> {
        Ok(LazyRaster::has_mask(self.raster))
    }

    fn read_mask(&mut self, window: Window, overview: Option<usize>) -> terrio::Result<Option<Vec<u8>>> {
        self.raster.read_mask(window, overview)
    }

    fn overview_geo_transform(&mut self, overview: usize) -> Option<[f64; 6]> {
        WarpSource::overview_geo_transform(self.raster, overview)
    }
}

fn valid_value(value: f64, nodata: Option<f64>) -> bool {
    value.is_finite() && Some(value) != nodata
}

fn window_range(raster: &mut LazyRaster, band: usize, region: Window) -> Result<Option<Range<f64>>> {
    const CHUNK_SIZE: usize = 1024;
    let options = WindowOptions {
        bands: vec![band],
        overview: None,
    };
    let mut min = f64::INFINITY;
    let mut max = f64::NEG_INFINITY;
    for row in (0..region.height).step_by(CHUNK_SIZE) {
        for col in (0..region.width).step_by(CHUNK_SIZE) {
            let window = Window::new(
                region.x + col,
                region.y + row,
                CHUNK_SIZE.min(region.width - col),
                CHUNK_SIZE.min(region.height - row),
            );
            let data = raster.read_window(window, &options)?;
            let mask = raster.read_mask(window, None)?;
            let nodata = data.band_nodata(1);
            for (index, value) in data.raster.data.iter_f64().enumerate() {
                if valid_value(value, nodata) && mask.as_ref().is_none_or(|mask| mask[index] != 0) {
                    min = min.min(value);
                    max = max.max(value);
                }
            }
        }
    }
    Ok((min <= max).then_some(min..max))
}

fn extent_window(raster: &LazyRaster, extent: LatLonBounds, bounds: [f64; 4]) -> Result<Option<Window>> {
    let [west, south, east, north] = extent.array();
    let [left, bottom, right, top] = bounds;
    if west <= left && south <= bottom && east >= right && north >= top {
        return Ok(Some(Window::full(raster.width(), raster.height())));
    }
    let (west, south, east, north) = (west.max(left), south.max(bottom), east.min(right), north.min(top));
    if west >= east || south >= north {
        return Ok(None);
    }
    let header = raster.header();
    let (left, bottom, right, top) = Transformer::new(&SpatialRef::from_epsg(crs::epsg::WGS84.code().into())?, &header.crs())?
        .transform_bounds((west, south, east, north))?;
    let inverse = GeoTransform::new(header.geo_transform()).invert()?;
    let pixels = [(left, bottom), (left, top), (right, bottom), (right, top)]
        .into_iter()
        .fold(Bounds::empty(), |bounds, (x, y)| {
            let p = inverse.apply(x, y);
            bounds.include(p.x(), p.y())
        });
    let (left, top, right, bottom) = pixels.tuple();
    let (x0, x1) = (
        (left.floor() as usize).min(raster.width()),
        (right.ceil() as usize).min(raster.width()),
    );
    let (y0, y1) = (
        (top.floor() as usize).min(raster.height()),
        (bottom.ceil() as usize).min(raster.height()),
    );
    Ok((x0 < x1 && y0 < y1).then(|| Window::new(x0, y0, x1 - x0, y1 - y0)))
}

struct Bounds {
    min_x: f64,
    min_y: f64,
    max_x: f64,
    max_y: f64,
}

impl Bounds {
    fn empty() -> Self {
        Self {
            min_x: f64::INFINITY,
            min_y: f64::INFINITY,
            max_x: f64::NEG_INFINITY,
            max_y: f64::NEG_INFINITY,
        }
    }

    fn include(self, x: f64, y: f64) -> Self {
        Self {
            min_x: self.min_x.min(x),
            min_y: self.min_y.min(y),
            max_x: self.max_x.max(x),
            max_y: self.max_y.max(y),
        }
    }

    fn tuple(self) -> (f64, f64, f64, f64) {
        (self.min_x, self.min_y, self.max_x, self.max_y)
    }
}

#[cfg(test)]
mod tests {
    use std::path::PathBuf;

    use geo::{Columns, Nodata, Rows, ZoomLevelStrategy};
    use raster_tile::RasterTileIO;

    use super::*;

    fn fixture(name: &str) -> PathBuf {
        Path::new(env!("CARGO_MANIFEST_DIR")).join("../../tests/data").join(name)
    }

    #[test]
    fn projected_geotiff_warps_to_the_requested_dpi_and_preserves_nodata() -> Result<()> {
        let provider = WarpingTileProvider::new(&fixture("landusebyte.tif"), &TileProviderOptions::default())?;
        let layer = &provider.layers()[0];
        let request = TileRequest {
            tile: Tile { x: 264, y: 171, z: 9 },
            tile_size: 128,
            dpi_ratio: 2,
            tile_format: TileFormat::RasterTile,
        };
        let tile = provider.get_tile(layer.id, &request)?;
        let raster = DenseArray::<u8>::from_raster_tile_bytes(&tile.data)?;
        assert_eq!((raster.rows(), raster.columns()), (Rows(256), Columns(256)));
        assert!(raster.contains_data());
        assert!(raster.as_slice().contains(&u8::NODATA));
        assert!(
            provider
                .get_tile(
                    layer.id,
                    &TileRequest {
                        tile: Tile { x: 0, y: 0, z: 9 },
                        ..request
                    }
                )?
                .data
                .is_empty()
        );
        Ok(())
    }

    #[test]
    fn pixel_and_extent_requests_use_the_selected_band() -> Result<()> {
        let dir = tempfile::tempdir()?;
        let path = dir.path().join("bands.vrt");
        let source = fixture("landusebyte.tif");
        let source = source.canonicalize()?;
        // Two constant bands rendered on a geographic grid, with distinct types and nodata.
        let band = |number, dtype, nodata, value| {
            format!(
                r#"<VRTRasterBand dataType="{dtype}" band="{number}"><NoDataValue>{nodata}</NoDataValue>
              <ComplexSource><SourceFilename>{}</SourceFilename><SourceBand>1</SourceBand>
              <SrcRect xOff="0" yOff="0" xSize="4" ySize="4"/><DstRect xOff="0" yOff="0" xSize="4" ySize="4"/>
              <ScaleOffset>{value}</ScaleOffset><ScaleRatio>0</ScaleRatio></ComplexSource></VRTRasterBand>"#,
                source.display()
            )
        };
        std::fs::write(
            &path,
            format!(
                r#"<VRTDataset rasterXSize="4" rasterYSize="4"><SRS>EPSG:4326</SRS><GeoTransform>0,1,0,4,0,-1</GeoTransform>{}{}</VRTDataset>"#,
                band(1, "Byte", 255, 7),
                band(2, "Float32", -9999, 42),
            ),
        )?;

        let opts = TileProviderOptions {
            calculate_stats: true,
            zoom_level_strategy: ZoomLevelStrategy::Manual(4),
        };
        let (provider, layers) = {
            let mut provider = crate::DynamicTileProvider::new(opts);
            let layers = provider.add_file(&path)?;
            (provider, layers)
        };
        let extent = LatLonBounds::hull(Coordinate::latlon(1.0, 1.0), Coordinate::latlon(3.0, 3.0));
        for (layer, value) in layers.iter().zip([7.0, 42.0]) {
            assert_eq!(provider.get_raster_value(layer.id, Coordinate::latlon(2.0, 2.0), 2)?, Some(value));
            assert_eq!(
                provider.extent_value_range(layer.id, extent, None)?,
                f64::from(value)..f64::from(value)
            );
            assert_eq!((layer.min_value, layer.max_value), (value, value));
        }
        assert_eq!(layers.len(), 2);
        assert_eq!(layers[1].data_type, ArrayDataType::Float32);
        Ok(())
    }

    #[test]
    fn netcdf_float_band_renders_a_tile() -> Result<()> {
        let provider = WarpingTileProvider::new(&fixture("winddata.nc"), &TileProviderOptions::default())?;
        let layer = &provider.layers()[0];
        let tile = provider.get_tile(
            layer.id,
            &TileRequest {
                tile: Tile::default(),
                tile_size: 256,
                dpi_ratio: 1,
                tile_format: TileFormat::FloatEncodedPng,
            },
        )?;
        assert!(!tile.data.is_empty());
        Ok(())
    }

    #[test]
    fn single_file_factory_serves_color_mapped_tiles_without_gdal() -> Result<()> {
        let provider =
            crate::tileproviderfactory::create_single_file_tile_provider(&fixture("landusebyte.tif"), &TileProviderOptions::default())?;
        let layer = &provider.layers()[0];
        let tile = provider.get_tile_color_mapped(
            layer.id,
            &ColorMappedTileRequest {
                tile: Tile { x: 264, y: 171, z: 9 },
                tile_size: 128,
                dpi_ratio: 2,
                legend: &Legend::default(),
            },
        )?;
        assert_eq!((tile.format, tile.pixel_format), (TileFormat::Png, crate::PixelFormat::Rgba));
        Ok(())
    }
}
