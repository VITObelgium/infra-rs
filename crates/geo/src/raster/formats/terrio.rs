//! Terrio raster I/O. Reads one native band at a time and writes band-major native samples.
use std::{mem::MaybeUninit, path::Path};

use terrio::{
    BandMetadata, DataType, LazyRaster, Raster, RasterConfig, RasterDataset, RasterWriteOptions, Window, WindowOptions, crs::SpatialRef,
    formats::RasterDriver, raster::RasterData,
};

use super::{RasterFormat, RasterFormatDyn, RasterOpenOptions};
use crate::{
    ArrayDataType, ArrayNum, Columns, Error, GeoReference, GeoTransform, RasterScale, RasterSize, Result, Rows,
    raster::{
        WriteRasterOptions,
        intersection::{CutOut, intersect_georeference},
    },
};

pub struct TerrioRasterIO {
    raster: LazyRaster,
    size: RasterSize,
}

impl From<DataType> for ArrayDataType {
    fn from(value: DataType) -> Self {
        match value {
            DataType::U8 => Self::Uint8,
            DataType::I8 => Self::Int8,
            DataType::U16 => Self::Uint16,
            DataType::I16 => Self::Int16,
            DataType::U32 => Self::Uint32,
            DataType::I32 => Self::Int32,
            DataType::U64 => Self::Uint64,
            DataType::I64 => Self::Int64,
            DataType::F32 => Self::Float32,
            DataType::F64 => Self::Float64,
        }
    }
}

impl RasterFormat for TerrioRasterIO {
    fn open_read_only(path: impl AsRef<Path>) -> Result<Self> {
        let path = path.as_ref();
        let raster = terrio::open_raster_lazy(path.to_str().ok_or_else(|| Error::InvalidPath(path.to_owned()))?)?;
        if raster.is_complex() {
            return Err(Error::InvalidArgument("Complex Terrio raster bands are not supported".into()));
        }

        let dimension = |n| i32::try_from(n).map_err(|_| Error::InvalidArgument("Raster dimension exceeds i32".into()));
        let size = RasterSize::with_rows_cols(Rows(dimension(raster.height())?), Columns(dimension(raster.width())?));
        Ok(Self { raster, size })
    }

    fn open_read_only_with_options(path: impl AsRef<Path>, options: &RasterOpenOptions) -> Result<Self> {
        if options.driver_specific_options.as_ref().is_some_and(|opts| !opts.is_empty()) {
            return Err(Error::InvalidArgument(
                "Terrio does not support driver-specific open options".into(),
            ));
        }

        Self::open_read_only(path)
    }

    fn write_band<T: ArrayNum>(path: impl AsRef<Path>, meta: &GeoReference, data: &[T], options: WriteRasterOptions) -> Result<()> {
        let bands = [(meta, data)];
        crate::raster::io::validate_bands(&bands)?;
        write_raster_bands(path.as_ref(), &bands, options)
    }
}

// Terrio owns a single band-major buffer. Copy directly into its native type to avoid
// rounding 64-bit integer samples through f64.
fn native_samples<T: ArrayNum>(bands: &[(&GeoReference, &[T])]) -> Result<RasterData> {
    let count = bands
        .len()
        .checked_mul(bands[0].1.len())
        .ok_or_else(|| Error::InvalidArgument("Raster too large".into()))?;
    macro_rules! planes {
        ($variant:ident) => {{
            let mut values = Vec::with_capacity(count);
            for &(_, band) in bands {
                values.extend_from_slice(bytemuck::cast_slice(band));
            }
            RasterData::$variant(values)
        }};
    }

    Ok(match T::TYPE {
        ArrayDataType::Uint8 => planes!(U8),
        ArrayDataType::Int8 => planes!(I8),
        ArrayDataType::Uint16 => planes!(U16),
        ArrayDataType::Int16 => planes!(I16),
        ArrayDataType::Uint32 => planes!(U32),
        ArrayDataType::Int32 => planes!(I32),
        ArrayDataType::Uint64 => planes!(U64),
        ArrayDataType::Int64 => planes!(I64),
        ArrayDataType::Float32 => planes!(F32),
        ArrayDataType::Float64 => planes!(F64),
    })
}

pub(crate) fn write_raster_bands<T: ArrayNum>(path: &Path, bands: &[(&GeoReference, &[T])], options: WriteRasterOptions) -> Result<()> {
    let name = path.to_str().ok_or_else(|| Error::InvalidPath(path.to_owned()))?;
    let first = bands[0].0;
    let mut output = RasterWriteOptions::default();
    match options {
        WriteRasterOptions::Default => {
            output.driver = RasterDriver::for_extension(name);
            if output.driver == Some(RasterDriver::GTiff) {
                output.compression = Some("LZW".into());
            }
        }
        WriteRasterOptions::GeoTiff(opts) => {
            output.driver = Some(RasterDriver::GTiff);
            output.creation_options = opts
                .creation_options()
                .into_iter()
                .map(|(key, value)| (key.into(), value.into()))
                .collect();
        }
        WriteRasterOptions::NetCdf(opts) => {
            if !opts.write_bottom_up {
                return Err(Error::InvalidArgument("Terrio NetCDF only supports bottom-up row storage".into()));
            }
            output.driver = Some(RasterDriver::NetCDF);
        }
    }
    let nodata = first.nodata();
    let shared_nodata = bands
        .iter()
        .all(|(meta, _)| meta.nodata() == nodata || (meta.nodata().is_some_and(f64::is_nan) && nodata.is_some_and(f64::is_nan)));
    if output.driver == Some(RasterDriver::NetCDF) {
        if !shared_nodata || bands.iter().any(|(meta, _)| meta.scale().is_some()) {
            return Err(Error::InvalidArgument(
                "Terrio NetCDF requires shared nodata and cannot store band scale/offset".into(),
            ));
        }
        if matches!(T::TYPE, ArrayDataType::Uint32 | ArrayDataType::Uint64 | ArrayDataType::Int64) {
            output.creation_options.push(("FORMAT".into(), "NC4".into()));
        }
    }
    let data = native_samples(bands)?;
    let size = first.raster_size();
    let config = RasterConfig {
        cols: size.cols.count() as usize,
        rows: size.rows.count() as usize,
        bands: bands.len(),
        data_type: data.data_type(),
        nodata: nodata.unwrap_or_else(|| T::TYPE.default_nodata_value()),
        ..Default::default()
    };
    let raster = Raster::from_data_native(config, data).map_err(terrio::Error::from)?;
    let mut dataset = RasterDataset::new(raster, nodata.is_some());
    dataset.set_geo_transform(first.geo_transform().coefficients());
    if !first.projection().is_empty() {
        dataset.raster.crs = SpatialRef::parse_literal(first.projection())?.to_crs_info();
    }
    if dataset.affine.is_some() && output.driver == Some(RasterDriver::NetCDF) {
        return Err(Error::InvalidArgument("Terrio NetCDF requires a north-up raster".into()));
    }
    if !shared_nodata {
        dataset.band_nodata = bands.iter().map(|(meta, _)| meta.nodata()).collect();
    }
    dataset.band_metadata = bands
        .iter()
        .map(|(meta, _)| BandMetadata {
            scale: meta.scale().map(|s| s.scale),
            offset: meta.scale().map(|s| s.offset),
            ..Default::default()
        })
        .collect();
    if let Some(parent) = path.parent().filter(|parent| !parent.as_os_str().is_empty()) {
        std::fs::create_dir_all(parent)?;
    }
    terrio::write_raster_dataset(&dataset, name, &output)?;
    Ok(())
}

impl TerrioRasterIO {
    pub fn inner(&self) -> &LazyRaster {
        &self.raster
    }

    pub fn inner_mut(&mut self) -> &mut LazyRaster {
        &mut self.raster
    }

    pub fn into_inner(self) -> LazyRaster {
        self.raster
    }

    fn validate_band(&self, band: usize) -> Result<()> {
        if !(1..=self.raster.band_count()).contains(&band) {
            return Err(Error::InvalidArgument(format!("Invalid raster band: {band}")));
        }
        Ok(())
    }

    fn read_window(
        &mut self,
        band: usize,
        dtype: ArrayDataType,
        dst: &mut [MaybeUninit<u8>],
        mut meta: GeoReference,
        area: CutOut,
    ) -> Result<GeoReference> {
        let size = meta.raster_size();
        let bytes = usize::from(dtype.bytes());
        if dtype != self.data_type(band)? || size.cell_count().checked_mul(bytes) != Some(dst.len()) {
            return Err(Error::InvalidArgument("Invalid Terrio destination type or buffer size".into()));
        }
        if area.rows != size.rows.count() || area.cols != size.cols.count() {
            let nodata = meta.nodata().unwrap_or_else(|| dtype.default_nodata_value());
            meta.set_nodata(Some(nodata));
            macro_rules! fill {
                ($ty:ty) => {{
                    let value = (nodata as $ty).to_ne_bytes();
                    for cell in dst.chunks_exact_mut(bytes) {
                        cell.write_copy_of_slice(&value);
                    }
                }};
            }
            match dtype {
                ArrayDataType::Uint8 => fill!(u8),
                ArrayDataType::Int8 => fill!(i8),
                ArrayDataType::Uint16 => fill!(u16),
                ArrayDataType::Int16 => fill!(i16),
                ArrayDataType::Uint32 => fill!(u32),
                ArrayDataType::Int32 => fill!(i32),
                ArrayDataType::Uint64 => fill!(u64),
                ArrayDataType::Int64 => fill!(i64),
                ArrayDataType::Float32 => fill!(f32),
                ArrayDataType::Float64 => fill!(f64),
            }
        }
        if area.rows == 0 || area.cols == 0 {
            return Ok(meta);
        }

        let window = Window::new(
            area.src_col_offset as usize,
            area.src_row_offset as usize,
            area.cols as usize,
            area.rows as usize,
        );

        let data = self.raster.read_window(
            window,
            &WindowOptions {
                bands: vec![band],
                overview: None,
            },
        )?;

        let src: &[u8] = match &data.raster.data {
            RasterData::U8(v) => v,
            RasterData::I8(v) => bytemuck::cast_slice(v),
            RasterData::U16(v) => bytemuck::cast_slice(v),
            RasterData::I16(v) => bytemuck::cast_slice(v),
            RasterData::U32(v) => bytemuck::cast_slice(v),
            RasterData::I32(v) => bytemuck::cast_slice(v),
            RasterData::U64(v) => bytemuck::cast_slice(v),
            RasterData::I64(v) => bytemuck::cast_slice(v),
            RasterData::F32(v) => bytemuck::cast_slice(v),
            RasterData::F64(v) => bytemuck::cast_slice(v),
        };

        let row_bytes = window.width * bytes;
        if src.len() != row_bytes * window.height || ArrayDataType::from(data.raster.data.data_type()) != dtype {
            return Err(Error::Runtime("Unexpected Terrio window layout".into()));
        }

        for (row, source) in src.chunks_exact(row_bytes).enumerate() {
            let start = ((area.dst_row_offset as usize + row) * size.cols.count() as usize + area.dst_col_offset as usize) * bytes;
            dst[start..start + row_bytes].write_copy_of_slice(source);
        }

        Ok(meta)
    }
}

impl RasterFormatDyn for TerrioRasterIO {
    fn band_count(&self) -> Result<usize> {
        Ok(self.raster.band_count())
    }
    fn raster_size(&self) -> Result<RasterSize> {
        Ok(self.size)
    }

    fn georeference(&mut self, band: usize) -> Result<GeoReference> {
        self.validate_band(band)?;
        let header = self.raster.header();
        let crs = header.crs();
        let projection = crs.authority_code().or_else(|| crs.to_wkt()).unwrap_or_default();
        let info = header.band_metadata.get(band - 1);
        let scale = match (info.and_then(|m| m.scale), info.and_then(|m| m.offset)) {
            (None, None) => None,
            (scale, offset) => Some(RasterScale {
                scale: scale.unwrap_or(1.0),
                offset: offset.unwrap_or(0.0),
            }),
        };
        Ok(GeoReference::new(
            projection,
            self.size,
            GeoTransform::new(header.geo_transform()),
            header.band_nodata(band),
            scale,
        ))
    }

    fn data_type(&self, band: usize) -> Result<ArrayDataType> {
        self.validate_band(band)?;
        Ok(self.raster.band_data_type(band).into())
    }

    fn overview_count(&self, band: usize) -> Result<usize> {
        self.validate_band(band)?;
        Ok(self.raster.overviews().len())
    }

    fn read_band_into_byte_buffer(&mut self, band: usize, dtype: ArrayDataType, dst: &mut [MaybeUninit<u8>]) -> Result<GeoReference> {
        let meta = self.georeference(band)?;
        let area = CutOut {
            rows: self.size.rows.count(),
            cols: self.size.cols.count(),
            ..Default::default()
        };
        self.read_window(band, dtype, dst, meta, area)
    }

    fn read_band_region_into_byte_buffer(
        &mut self,
        band: usize,
        region: &GeoReference,
        dtype: ArrayDataType,
        dst: &mut [MaybeUninit<u8>],
    ) -> Result<GeoReference> {
        let source = self.georeference(band)?;
        let area = intersect_georeference(&source, region)?;
        let mut meta = region.clone();
        meta.set_nodata(source.nodata().or(region.nodata()));
        meta.set_scale(source.scale());
        self.read_window(band, dtype, dst, meta, area)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::{
        Cell,
        raster::{formats::FormatProvider, io::RasterIO},
        testutils::workspace_test_data_dir,
    };

    #[test]
    fn full_band_and_converted_window_agree() -> Result<()> {
        let path = workspace_test_data_dir().join("landusebyte.tif");
        let mut reader = RasterIO::open_read_only_force_format(&path, FormatProvider::Terrio)?;
        assert_eq!(reader.band_count()?, 1);
        assert_eq!(reader.data_type(1)?, ArrayDataType::Uint8);
        let (meta, data) = reader.read_raster_band::<u8>(1)?;
        let size = reader.raster_size()?;
        assert_eq!(size.cell_count(), data.len());
        let index = data.iter().position(|&v| Some(f64::from(v)) != meta.nodata() && v != 0).unwrap();
        let mut window = meta.clone();
        window.set_extent(
            meta.cell_lower_left(meta.cell_at_index(index)),
            RasterSize::square(1),
            meta.cell_size(),
        );
        let (_, pixel) = reader.read_raster_band_region::<f32>(1, &window)?;
        assert_eq!(pixel[0], f32::from(data[index]));
        Ok(())
    }

    #[test]
    fn pads_outside_cells_and_rejects_invalid_bands() -> Result<()> {
        let path = workspace_test_data_dir().join("multiband_cog_interleave_tile_google_maps_compatible.tif");
        let mut reader = RasterIO::open_read_only_force_format(path, FormatProvider::Terrio)?;
        assert!(reader.georeference(0).is_err());
        assert!(reader.data_type(reader.band_count()? + 1).is_err());
        assert!(reader.overview_count(2)? > 0);
        let mut region = reader.georeference(2)?;
        region.set_extent(
            region.cell_lower_left(Cell { row: 0, col: -1 }),
            RasterSize::square(2),
            region.cell_size(),
        );
        let (meta, values) = reader.read_raster_band_region::<u8>(2, &region)?;
        assert_eq!(values.len(), 4);
        assert!(values[..3].iter().all(|&v| Some(f64::from(v)) == meta.nodata()));
        Ok(())
    }
}
