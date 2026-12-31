use gdal::{Metadata as _, cpl::CslStringList, errors::GdalError, raster::GdalType};

use num::NumCast;
use std::{
    ffi::{CString, c_void},
    marker::PhantomData,
    mem::MaybeUninit,
    path::{Path, PathBuf},
};

use crate::{
    ArrayDataType, ArrayNum, Columns, Error, GeoReference, RasterScale, RasterSize, Result, Rows,
    gdalinterop::{FALSE, check_pointer, check_rc, create_output_directory_if_needed},
    raster::{
        WriteRasterOptions,
        formats::{RasterFileFormat, RasterFormat, RasterFormatDyn, RasterOpenOptions},
        intersection::{CutOut, intersect_georeference},
        utils::{cast_uninit_byte_slice_mut, cast_uninit_slice_to_byte},
    },
};

pub struct GdalRasterIO {
    ds: gdal::Dataset,
}

impl RasterFileFormat {
    pub fn gdal_driver_name(&self) -> &str {
        match self {
            RasterFileFormat::Memory => "MEM",
            RasterFileFormat::ArcAscii => "AAIGrid",
            RasterFileFormat::GeoTiff => "GTiff",
            RasterFileFormat::Gif => "GIF",
            RasterFileFormat::Png => "PNG",
            RasterFileFormat::PcRaster => "PCRaster",
            RasterFileFormat::Netcdf => "netCDF",
            RasterFileFormat::MBTiles => "MBTiles",
            RasterFileFormat::GeoPackage => "GPKG",
            RasterFileFormat::Grib => "GRIB",
            RasterFileFormat::Postgis => "PostGISRaster",
            RasterFileFormat::Vrt => "VRT",
            RasterFileFormat::Unknown => "Unknown",
        }
    }
}

impl GdalRasterIO {
    pub fn read_raster_band_as<T: ArrayNum>(&mut self, band_index: usize, dst_data: &mut [MaybeUninit<T>]) -> Result<GeoReference> {
        let data_type = T::TYPE;
        let meta = self.georeference(band_index)?;

        if size_of_val(dst_data) != meta.raster_size().checked_buffer_len(size_of::<T>())? {
            return Err(Error::InvalidArgument("Incorrect GDAL band buffer length".into()));
        }
        check_if_metadata_fits(meta.nodata(), self.data_type(band_index)?, data_type)?;

        let cut_out = CutOut {
            rows: meta.rows().count(),
            cols: meta.columns().count(),
            ..Default::default()
        };

        let dst_data = unsafe {
            std::slice::from_raw_parts_mut(
                dst_data.as_mut_ptr().cast::<MaybeUninit<u8>>(),
                dst_data.len() * std::mem::size_of::<T>(),
            )
        };
        read_region_from_dataset(band_index, &cut_out, &self.ds, dst_data, meta.columns().count(), data_type)?;

        Ok(meta)
    }

    pub fn read_raster_band_region_as<T: ArrayNum>(
        &mut self,
        band_index: usize,
        region: &GeoReference,
        dst_data: &mut [MaybeUninit<T>],
    ) -> Result<GeoReference> {
        let data_type = T::TYPE;
        let meta = self.georeference(band_index)?;
        let expected_buffer_size = region.raster_size().checked_buffer_len(size_of::<T>())? / size_of::<T>();
        let cut_out = intersect_georeference(&meta, region)?;

        // Error if the requeated data type can not hold the nodata value of the raster
        check_if_metadata_fits(meta.nodata(), self.data_type(band_index)?, data_type)?;

        let cut_out_smaller_than_extent = region.rows().count() != cut_out.rows || region.columns().count() != cut_out.cols;
        let mut dst_meta = region.clone();
        if let Some(nodata) = meta.nodata() {
            dst_meta.set_nodata(Some(nodata));
        }

        if cut_out_smaller_than_extent && dst_meta.nodata().is_none() {
            dst_meta.set_nodata(Some(NumCast::from(data_type.default_nodata_value()).unwrap_or(-9999.0)));
        }

        if dst_data.len() != expected_buffer_size {
            return Err(Error::InvalidArgument(format!(
                "Invalid data buffer provided: incorrect size (got {} pixels but should be {expected_buffer_size} pixels)",
                dst_data.len(),
            )));
        }

        if cut_out_smaller_than_extent && let Some(nodata) = dst_meta.nodata() {
            let nodata = NumCast::from(nodata).unwrap_or(T::NODATA);
            for dst_data in dst_data.iter_mut() {
                let _ = *dst_data.write(nodata);
            }
        }

        if cut_out.cols > 0 && cut_out.rows > 0 {
            read_region_from_dataset(
                band_index,
                &cut_out,
                &self.ds,
                cast_uninit_slice_to_byte(dst_data),
                dst_meta.columns().count(),
                data_type,
            )?;
        }

        Ok(dst_meta)
    }
}

fn open_with_options(path: impl AsRef<Path>, options: gdal::DatasetOptions) -> Result<gdal::Dataset> {
    let path = path.as_ref();
    gdal::Dataset::open_ex(path, options).map_err(|err| match err {
        // Match on the error to give a cleaner error message when the file does not exist
        GdalError::NullPointer { method_name: _, msg: _ } => {
            if !path.exists() {
                Error::InvalidPath(PathBuf::from(path))
            } else {
                let ras_type = RasterFileFormat::guess_from_path(path);
                if ras_type != RasterFileFormat::Unknown && gdal::DriverManager::get_driver_by_name(ras_type.gdal_driver_name()).is_err() {
                    return Error::Runtime(format!("Gdal driver not supported: {}", ras_type.gdal_driver_name()));
                }

                Error::Runtime(format!(
                    "Failed to open raster dataset ({}), check file correctness or driver configuration ({})",
                    path.to_string_lossy(),
                    err
                ))
            }
        }
        _ => Error::Runtime(format!("Failed to open raster dataset: {} ({})", path.to_string_lossy(), err)),
    })
}

impl GdalRasterIO {
    pub fn from_dataset(ds: gdal::Dataset) -> Self {
        Self { ds }
    }
}

impl RasterFormatDyn for GdalRasterIO {
    fn band_count(&self) -> Result<usize> {
        Ok(self.ds.raster_count())
    }

    fn raster_size(&self) -> Result<RasterSize> {
        let (width, height) = self.ds.raster_size();
        Ok(RasterSize {
            rows: Rows(height as i32),
            cols: Columns(width as i32),
        })
    }

    fn georeference(&mut self, band_index: usize) -> Result<GeoReference> {
        read_band_metadata(&self.ds, band_index)
    }

    fn data_type(&self, band_index: usize) -> Result<crate::ArrayDataType> {
        self.ds.rasterband(band_index)?.band_type().try_into()
    }

    fn overview_count(&self, band_index: usize) -> Result<usize> {
        Ok(self.ds.rasterband(band_index)?.overview_count()? as usize)
    }

    fn read_band_into_byte_buffer(
        &mut self,
        band: usize,
        data_type: crate::ArrayDataType,
        data: &mut [std::mem::MaybeUninit<u8>],
    ) -> Result<GeoReference> {
        match data_type {
            ArrayDataType::Uint8 => self.read_raster_band_as::<u8>(band, cast_uninit_byte_slice_mut(data)),
            ArrayDataType::Uint16 => self.read_raster_band_as::<u16>(band, cast_uninit_byte_slice_mut(data)),
            ArrayDataType::Uint32 => self.read_raster_band_as::<u32>(band, cast_uninit_byte_slice_mut(data)),
            ArrayDataType::Uint64 => self.read_raster_band_as::<u64>(band, cast_uninit_byte_slice_mut(data)),
            ArrayDataType::Int8 => self.read_raster_band_as::<i8>(band, cast_uninit_byte_slice_mut(data)),
            ArrayDataType::Int16 => self.read_raster_band_as::<i16>(band, cast_uninit_byte_slice_mut(data)),
            ArrayDataType::Int32 => self.read_raster_band_as::<i32>(band, cast_uninit_byte_slice_mut(data)),
            ArrayDataType::Int64 => self.read_raster_band_as::<i64>(band, cast_uninit_byte_slice_mut(data)),
            ArrayDataType::Float32 => self.read_raster_band_as::<f32>(band, cast_uninit_byte_slice_mut(data)),
            ArrayDataType::Float64 => self.read_raster_band_as::<f64>(band, cast_uninit_byte_slice_mut(data)),
        }
    }

    fn read_band_region_into_byte_buffer(
        &mut self,
        band: usize,
        region: &GeoReference,
        data_type: ArrayDataType,
        data: &mut [MaybeUninit<u8>],
    ) -> Result<GeoReference> {
        match data_type {
            ArrayDataType::Uint8 => self.read_raster_band_region_as::<u8>(band, region, cast_uninit_byte_slice_mut(data)),
            ArrayDataType::Uint16 => self.read_raster_band_region_as::<u16>(band, region, cast_uninit_byte_slice_mut(data)),
            ArrayDataType::Uint32 => self.read_raster_band_region_as::<u32>(band, region, cast_uninit_byte_slice_mut(data)),
            ArrayDataType::Uint64 => self.read_raster_band_region_as::<u64>(band, region, cast_uninit_byte_slice_mut(data)),
            ArrayDataType::Int8 => self.read_raster_band_region_as::<i8>(band, region, cast_uninit_byte_slice_mut(data)),
            ArrayDataType::Int16 => self.read_raster_band_region_as::<i16>(band, region, cast_uninit_byte_slice_mut(data)),
            ArrayDataType::Int32 => self.read_raster_band_region_as::<i32>(band, region, cast_uninit_byte_slice_mut(data)),
            ArrayDataType::Int64 => self.read_raster_band_region_as::<i64>(band, region, cast_uninit_byte_slice_mut(data)),
            ArrayDataType::Float32 => self.read_raster_band_region_as::<f32>(band, region, cast_uninit_byte_slice_mut(data)),
            ArrayDataType::Float64 => self.read_raster_band_region_as::<f64>(band, region, cast_uninit_byte_slice_mut(data)),
        }
    }
}

impl RasterFormat for GdalRasterIO {
    /// Open a GDAL raster dataset for reading
    fn open_read_only(path: impl AsRef<Path>) -> Result<Self> {
        Ok(Self {
            ds: open_dataset_read_only(path)?,
        })
    }

    /// Open a GDAL raster dataset for reading with driver open options
    fn open_read_only_with_options(path: impl AsRef<Path>, options: &RasterOpenOptions) -> Result<Self> {
        Ok(Self {
            ds: open_dataset_read_only_with_options(path, options)?,
        })
    }

    fn write_band<T: ArrayNum>(
        path: impl AsRef<Path>,
        geo_reference: &GeoReference,
        data: &[T],
        options: crate::raster::WriteRasterOptions,
    ) -> Result<()> {
        BorrowedMemDataset::from_slice(geo_reference, data)?.write_to_disk(path, options)
    }
}

pub(crate) fn write_raster_bands<T: ArrayNum>(
    path: impl AsRef<Path>,
    bands: &[(&GeoReference, &[T])],
    options: WriteRasterOptions,
) -> Result<()> {
    BorrowedMemDataset::from_bands(bands)?.write_to_disk(path, options)
}

/// Open a GDAL raster dataset for reading
pub fn open_dataset_read_only(path: impl AsRef<Path>) -> Result<gdal::Dataset> {
    let options = gdal::DatasetOptions {
        open_flags: gdal::GdalOpenFlags::GDAL_OF_READONLY | gdal::GdalOpenFlags::GDAL_OF_RASTER,
        ..Default::default()
    };

    open_with_options(path, options)
}

fn write_raster_options_to_gdal(options: WriteRasterOptions) -> Vec<String> {
    match options {
        WriteRasterOptions::Default => Vec::default(),
        WriteRasterOptions::NetCdf(netcdf_opts) => {
            vec![format!("WRITE_BOTTOMUP={}", if netcdf_opts.write_bottom_up { "YES" } else { "NO" })]
        }
        WriteRasterOptions::GeoTiff(opts) => opts
            .creation_options()
            .into_iter()
            .map(|(key, value)| format!("{key}={value}"))
            .collect(),
    }
}

/// Open a GDAL raster dataset for reading with driver open options
pub fn open_dataset_read_only_with_options(path: impl AsRef<Path>, open_options: &RasterOpenOptions) -> Result<gdal::Dataset> {
    let raster_format = RasterFileFormat::guess_from_path(path.as_ref());
    let open_options = create_gdal_open_options(raster_format, open_options);
    let open_options = open_options.iter().map(|s| s.as_str()).collect::<Vec<_>>();

    let options = gdal::DatasetOptions {
        open_flags: gdal::GdalOpenFlags::GDAL_OF_READONLY | gdal::GdalOpenFlags::GDAL_OF_RASTER,
        open_options: Some(&open_options),
        ..Default::default()
    };

    open_with_options(path, options)
}

/// Reads the [`crate::GeoReference`] from the provided band of a raster file
/// The band index is 1-based
pub fn read_band_metadata(ds: &gdal::Dataset, band_index: usize) -> Result<GeoReference> {
    let rasterband = ds.rasterband(band_index)?;

    let offset = rasterband.offset();
    let scale = rasterband.scale();
    let raster_scale = match (offset, scale) {
        (Some(offset), Some(scale)) => Some(RasterScale { offset, scale }),
        (Some(offset), None) => Some(RasterScale { offset, scale: 1.0 }),
        (None, Some(scale)) => Some(RasterScale { offset: 0.0, scale }),
        _ => None,
    };

    let (width, height) = ds.raster_size();
    Ok(GeoReference::new(
        ds.projection(),
        RasterSize {
            rows: Rows(height as i32),
            cols: Columns(width as i32),
        },
        ds.geo_transform()?.into(),
        rasterband.no_data_value(),
        raster_scale,
    ))
}

/// Creates an in-memory dataset without any bands
pub fn create_in_memory_dataset(size: RasterSize) -> Result<gdal::Dataset> {
    let mem_driver = gdal::DriverManager::get_driver_by_name("MEM")?;
    Ok(mem_driver.create(PathBuf::from("in_mem"), size.cols.count() as usize, size.rows.count() as usize, 0)?)
}

/// A zero-copy GDAL MEM dataset. Use `from_slice` or `from_bands` for sources
/// and `from_mut_slice` for destinations. Only destinations support pixel writes.
///
/// ```compile_fail,E0499
/// use geo::{GeoReference, RasterSize, raster::formats::gdal::BorrowedMemDataset};
/// let meta = GeoReference::without_spatial_reference(RasterSize::square(2), None);
/// let mut pixels = [0_u8; 4];
/// let _ds = BorrowedMemDataset::from_mut_slice(&meta, &mut pixels).unwrap();
/// pixels.fill(1); // The implicit dataset close may still write to pixels.
/// ```
///
/// ```compile_fail,E0597
/// use geo::{GeoReference, RasterSize, raster::formats::gdal::BorrowedMemDataset};
/// let meta = GeoReference::without_spatial_reference(RasterSize::square(2), None);
/// let _ds = {
///     let pixels = vec![0_u8; 4];
///     BorrowedMemDataset::from_slice(&meta, &pixels).unwrap()
/// };
/// ```
///
/// ```compile_fail,E0599
/// use geo::{GeoReference, RasterSize, raster::formats::gdal::BorrowedMemDataset};
/// let meta = GeoReference::without_spatial_reference(RasterSize::square(2), None);
/// let mut ds = BorrowedMemDataset::from_slice(&meta, &[0_u8; 4]).unwrap();
/// let source = ds.to_owned_dataset().unwrap();
/// ds.warp_cli(&source, &[], &vec![]).unwrap();
/// ```
pub struct BorrowedMemDataset<'a, T, const WRITABLE: bool = true> {
    ds: gdal::Dataset,
    _pixels: PixelBorrow<'a, T>,
}

struct PixelBorrow<'a, T>(PhantomData<&'a [T]>);

// Keep the borrow alive through the dataset field's destructor, even after last use.
impl<T> Drop for PixelBorrow<'_, T> {
    fn drop(&mut self) {}
}

impl<'a, T: ArrayNum> BorrowedMemDataset<'a, T, true> {
    /// Equivalent to [`Self::from_mut_slice`].
    pub fn new(meta: &GeoReference, pixels: &'a mut [T]) -> Result<Self> {
        Self::from_mut_slice(meta, pixels)
    }

    /// Borrows an initialized row-major band exclusively until close or drop.
    pub fn from_mut_slice(meta: &GeoReference, pixels: &'a mut [T]) -> Result<Self> {
        // SAFETY: ArrayNum permits arbitrary pixel writes and the borrow is exclusive for 'a.
        unsafe { Self::build(meta, [(meta, std::ptr::from_mut(pixels).cast_const())]) }
    }

    /// Warps into the borrowed pixels, preserving initial values in skipped regions.
    pub fn warp_cli(&mut self, source: &gdal::Dataset, options: &[String], key_value_options: &Vec<(String, String)>) -> Result<()> {
        crate::raster::algo::gdal::warp_cli(source, &mut self.ds, options, key_value_options)
    }
}

impl<'a, T: GdalType + bytemuck::NoUninit> BorrowedMemDataset<'a, T, false> {
    /// Borrows a single contiguous row-major band for reading.
    pub fn from_slice(meta: &GeoReference, pixels: &'a [T]) -> Result<Self> {
        Self::from_bands(&[(meta, pixels)])
    }

    /// Borrows bands with a common grid, retaining only the pixel borrows.
    pub fn from_bands(bands: &[(&GeoReference, &'a [T])]) -> Result<Self> {
        let &(first, _) = bands
            .first()
            .ok_or_else(|| Error::InvalidArgument("At least one raster band is required".into()))?;
        // SAFETY: All slices live for 'a. The read-only mode exposes no pixel writes.
        unsafe { Self::build(first, bands.iter().map(|&(meta, pixels)| (meta, std::ptr::from_ref(pixels)))) }
    }
}

impl<'a, T: GdalType + bytemuck::NoUninit, const WRITABLE: bool> BorrowedMemDataset<'a, T, WRITABLE> {
    // SAFETY: Each slice must remain valid for 'a, with exclusive writable access if WRITABLE.
    unsafe fn build<'m>(first: &GeoReference, bands: impl IntoIterator<Item = (&'m GeoReference, *const [T])>) -> Result<Self> {
        let (cols, rows) = (first.columns().count(), first.rows().count());
        if cols <= 0 || rows <= 0 {
            return Err(Error::InvalidArgument("Raster dimensions must be positive".into()));
        }
        let count = (cols as usize).checked_mul(rows as usize);
        let data_type = T::gdal_ordinal();
        let pixel_bytes = unsafe { gdal_sys::GDALGetDataTypeSizeBytes(data_type) } as usize;
        let mut ds = create_in_memory_dataset(first.raster_size())?;
        for (index, (meta, pixels)) in bands.into_iter().enumerate() {
            if meta.raster_size() != first.raster_size() || count != Some(pixels.len()) {
                return Err(Error::InvalidArgument("Band data does not match raster dimensions".into()));
            }
            if index != 0 && (meta.projection() != first.projection() || meta.geo_transform() != first.geo_transform()) {
                return Err(Error::InvalidArgument(
                    "Band projection and geotransform must match the first band".into(),
                ));
            }
            let address = pixels.cast::<T>().expose_provenance();
            if pixel_bytes == 0 || pixel_bytes != size_of::<T>() || !address.is_multiple_of(pixel_bytes) {
                return Err(Error::InvalidArgument("Buffer does not match the GDAL pixel layout".into()));
            }
            let mut options = CslStringList::new();
            options.add_string(&format!("DATAPOINTER=0x{address:x}"))?;
            // SAFETY: The checked layout fits the live slice. The wrapper never transfers the handle.
            check_rc(unsafe { gdal_sys::GDALAddBand(ds.c_dataset(), data_type, options.as_ptr()) })?;
            metadata_to_dataset_band(&mut ds, meta, index + 1)?;
        }
        Ok(Self {
            ds,
            _pixels: PixelBorrow(PhantomData),
        })
    }

    // Even &Dataset allows pixel writes. Keep this internal to audited GDAL operations.
    pub(crate) fn dataset(&self) -> &gdal::Dataset {
        &self.ds
    }

    /// Copies the bands into independent GDAL storage for unrestricted dataset access.
    pub fn to_owned_dataset(&self) -> Result<gdal::Dataset> {
        let driver = gdal::DriverManager::get_driver_by_name("MEM")?;
        Ok(self.ds.create_copy(&driver, "", &Default::default())?)
    }

    /// Writes directly from the borrowed bands without staging a second raster.
    pub fn write_to_disk(&self, path: impl AsRef<Path>, options: WriteRasterOptions) -> Result<()> {
        let path = path.as_ref();
        create_output_directory_if_needed(path)?;
        write_to_disk(&self.ds, path, &write_raster_options_to_gdal(options))
    }

    /// Flushes pending writes and releases the pixel borrow, reporting GDAL errors.
    pub fn close(self) -> Result<()> {
        Ok(self.ds.close()?)
    }
}

pub(crate) fn metadata_to_dataset_band(ds: &mut gdal::Dataset, meta: &GeoReference, band_index: usize) -> Result<()> {
    ds.set_geo_transform(&meta.geo_transform().into())?;
    ds.set_projection(meta.projection())?;
    let mut band = ds.rasterband(band_index)?;
    band.set_no_data_value(meta.nodata())?;
    if let Some(scale) = meta.scale() {
        band.set_offset(scale.offset)?;
        band.set_scale(scale.scale)?;
    }

    Ok(())
}

fn create_raster_driver_for_path(path: impl AsRef<Path>) -> Result<gdal::Driver> {
    let path = path.as_ref();
    let raster_format = RasterFileFormat::guess_from_path(path);
    if raster_format == RasterFileFormat::Unknown {
        return Err(Error::Runtime(format!(
            "Could not detect raster type from filename: {}",
            path.to_string_lossy()
        )));
    }

    Ok(gdal::DriverManager::get_driver_by_name(raster_format.gdal_driver_name())?)
}

// Write dataset to disk using the Drivers CreateCopy method
fn write_to_disk(ds: &gdal::Dataset, path: &Path, driver_options: &[String]) -> Result<()> {
    let driver = create_raster_driver_for_path(path)?;

    let mut c_opts = CslStringList::new();
    for opt in driver_options {
        c_opts.add_string(opt)?;
    }

    if driver_options.is_empty() && driver.description().unwrap_or_default() == RasterFileFormat::GeoTiff.gdal_driver_name() {
        // Provide sane default for GeoTIFF files
        c_opts.add_string("COMPRESS=LZW")?;
        c_opts.add_string("NUM_THREADS=ALL_CPUS")?;
    }

    let path_str = path.to_string_lossy();
    let path_str = CString::new(path_str.to_string())?;

    let ds_handle = check_pointer(
        unsafe {
            gdal_sys::GDALCreateCopy(
                driver.c_driver(),
                path_str.as_ptr(),
                ds.c_dataset(),
                FALSE,
                c_opts.as_ptr(),
                Some(gdal_sys::GDALDummyProgress),
                std::ptr::null_mut(),
            )
        },
        "GDALCreateCopy",
    )
    .map_err(|err| Error::Runtime(format!("Failed to write raster to disk: {err}")))?;

    unsafe { gdal_sys::GDALClose(ds_handle) };

    Ok(())
}

fn create_gdal_open_options(raster_format: RasterFileFormat, open_options: &RasterOpenOptions) -> Vec<String> {
    let mut options = Vec::new();

    if let Some(layer_name) = &open_options.layer_name
        && raster_format == RasterFileFormat::GeoPackage
    {
        options.push(format!("TABLE={}", layer_name));
    }

    options
}

fn check_if_metadata_fits(nodata: Option<f64>, source_data_type: ArrayDataType, target_data_type: ArrayDataType) -> Result {
    if nodata.is_some_and(|nod| !fits_in_type(target_data_type, nod)) {
        return Err(Error::InvalidArgument(format!(
            "Trying to read a raster with native data type {} into a buffer with data type {}, but the rasters nodata value {} does not fit",
            source_data_type,
            target_data_type,
            nodata.unwrap_or_default()
        )));
    }
    Ok(())
}

/// Read a subregion into the provided data buffer.
/// The buffer should be allocated and have the correct size.
/// The band index is 1-based.
fn read_region_from_dataset(
    band_nr: usize,
    cut: &CutOut,
    ds: &gdal::Dataset,
    data: &mut [MaybeUninit<u8>],
    data_cols: i32,
    data_type: ArrayDataType,
) -> Result<()> {
    let range = window_bytes(cut, ds.raster_size(), data_cols, data_type.bytes() as usize, data.len())
        .ok_or_else(|| Error::InvalidArgument("Raster window exceeds source or destination".into()))?;
    let data_ptr = data[range].as_mut_ptr();

    let raster_band = ds.rasterband(band_nr)?;
    let window = (cut.src_col_offset, cut.src_row_offset);
    let window_size = (cut.cols, cut.rows);
    let size = window_size;

    // SAFETY: window_bytes checks both rectangles and the last byte reached
    // with this line stride. GDAL writes only during the call.
    unsafe {
        check_rc(gdal_sys::GDALRasterIOEx(
            raster_band.c_rasterband(),
            gdal_sys::GDALRWFlag::GF_Read,
            window.0,
            window.1,
            window_size.0,
            window_size.1,
            data_ptr.cast::<c_void>(),
            size.0,
            size.1,
            crate::gdalinterop::gdal_ordinal_for_data_type(data_type),
            0,
            data_cols as gdal_sys::GSpacing * data_type.bytes() as gdal_sys::GSpacing,
            core::ptr::null_mut(),
        ))?;
    }

    Ok(())
}

fn window_bytes(cut: &CutOut, source: (usize, usize), stride: i32, bytes: usize, len: usize) -> Option<std::ops::Range<usize>> {
    let rows = usize::try_from(cut.rows).ok()?;
    let cols = usize::try_from(cut.cols).ok()?;
    let row = usize::try_from(cut.dst_row_offset).ok()?;
    let col = usize::try_from(cut.dst_col_offset).ok()?;
    let stride = usize::try_from(stride).ok()?;
    if rows == 0
        || cols == 0
        || col.checked_add(cols)? > stride
        || usize::try_from(cut.src_col_offset).ok()?.checked_add(cols)? > source.0
        || usize::try_from(cut.src_row_offset).ok()?.checked_add(rows)? > source.1
    {
        return None;
    }
    let start = row.checked_mul(stride)?.checked_add(col)?;
    let end = start
        .checked_add((rows - 1).checked_mul(stride)?)?
        .checked_add(cols)?
        .checked_mul(bytes)?;
    (end <= len).then_some(start.checked_mul(bytes)?..end)
}

#[cfg(test)]
mod window_tests {
    use super::*;

    #[test]
    fn large_windows_include_the_last_pixel() {
        for side in [46_341, 50_000] {
            let n = side as usize;
            let len = n * n;
            let full = CutOut {
                rows: side,
                cols: side,
                ..Default::default()
            };
            assert_eq!(window_bytes(&full, (n, n), side, 1, len), Some(0..len));
            let last = CutOut {
                rows: 1,
                cols: 1,
                dst_row_offset: side - 1,
                dst_col_offset: side - 1,
                ..Default::default()
            };
            assert_eq!(window_bytes(&last, (n, n), side, 1, len), Some(len - 1..len));
            assert_eq!(window_bytes(&last, (n, n), side, 1, len - 1), None);
        }
    }

    #[test]
    fn rejects_invalid_buffer_dimensions() {
        assert!(RasterSize::with_rows_cols(Rows(-1), Columns(0)).checked_buffer_len(1).is_err());
        assert!(RasterSize::square(i32::MAX).checked_buffer_len(8).is_err());
    }

    #[test]
    fn bounds_include_final_strided_row() {
        let mut cut = CutOut {
            rows: 2,
            cols: 2,
            dst_row_offset: 1,
            dst_col_offset: 1,
            ..Default::default()
        };
        assert_eq!(window_bytes(&cut, (2, 2), 3, 4, 36), Some(16..36));
        assert_eq!(window_bytes(&cut, (2, 2), 3, 4, 35), None);
        assert_eq!(window_bytes(&cut, (2, 2), 2, 4, 36), None);
        cut.src_col_offset = 1;
        assert_eq!(window_bytes(&cut, (2, 2), 3, 4, 36), None);
    }
}

fn fits_in_type(data_type: ArrayDataType, value: f64) -> bool {
    match data_type {
        ArrayDataType::Uint8 => inf::cast::fits_in_type::<u8>(value),
        ArrayDataType::Uint16 => inf::cast::fits_in_type::<u16>(value),
        ArrayDataType::Uint32 => inf::cast::fits_in_type::<u32>(value),
        ArrayDataType::Uint64 => inf::cast::fits_in_type::<u64>(value),
        ArrayDataType::Int8 => inf::cast::fits_in_type::<i8>(value),
        ArrayDataType::Int16 => inf::cast::fits_in_type::<i16>(value),
        ArrayDataType::Int32 => inf::cast::fits_in_type::<i32>(value),
        ArrayDataType::Int64 => inf::cast::fits_in_type::<i64>(value),
        ArrayDataType::Float32 => inf::cast::fits_in_type::<f32>(value),
        ArrayDataType::Float64 => inf::cast::fits_in_type::<f64>(value),
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn borrowed_band_rejects_mismatched_storage() {
        let meta = GeoReference::without_spatial_reference(RasterSize::square(2), None);
        for len in [0, 3, 5] {
            let mut pixels = vec![0_u8; len];
            assert!(matches!(
                BorrowedMemDataset::new(&meta, &mut pixels),
                Err(Error::InvalidArgument(_))
            ));
        }
    }

    #[test]
    fn borrowed_sources_validate_every_band() {
        let meta = GeoReference::without_spatial_reference(RasterSize::square(2), None);
        let other = GeoReference::without_spatial_reference(RasterSize::square(1), None);
        assert!(BorrowedMemDataset::<u8, false>::from_bands(&[]).is_err());
        assert!(BorrowedMemDataset::from_slice(&meta, &[0_u8; 3]).is_err());
        assert!(BorrowedMemDataset::from_bands(&[(&meta, &[0_u8; 4]), (&meta, &[1; 5])]).is_err());
        assert!(BorrowedMemDataset::from_bands(&[(&meta, &[0_u8; 4]), (&other, &[1])]).is_err());
    }

    #[test]
    fn owned_copy_is_independent_of_borrowed_bands() -> Result<()> {
        let meta = GeoReference::without_spatial_reference(RasterSize::square(2), None);
        let mut pixels = vec![1_i16, 2, 3, 4];
        let ds = BorrowedMemDataset::from_bands(&[(&meta, &pixels), (&meta, &[5, 6, 7, 8])])?.to_owned_dataset()?;
        pixels.fill(0);
        assert_eq!(ds.rasterband(1)?.read_band_as::<i16>()?.data(), &[1, 2, 3, 4]);
        assert_eq!(ds.rasterband(2)?.read_band_as::<i16>()?.data(), &[5, 6, 7, 8]);
        Ok(())
    }

    #[test]
    fn open_read_only_invalid_path() {
        let path = PathBuf::from("/this/does/not/exist.tif");
        let res = open_dataset_read_only(path.as_path());
        assert!(res.is_err());
        assert!(matches!(res.err().unwrap(), Error::InvalidPath(p) if p == path));
    }
}
