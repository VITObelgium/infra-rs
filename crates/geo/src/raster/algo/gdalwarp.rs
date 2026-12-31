use std::{
    ffi::{CString, c_char, c_int, c_void},
    path::Path,
};

use crate::{
    Columns, Error, GeoReference, RasterSize, Result, Rows,
    gdalinterop::{self, check_rc},
    raster::algo::{TargetSrs, WarpOptions},
    srs::SpatialReference,
};
use gdal::cpl::CslStringList;

pub struct GdalWarpOptions {
    pub resample_algo: gdal::raster::ResampleAlg,
    pub clip_polygon: Option<gdal::vector::Geometry>,
    pub clip_blend_distance: Option<f64>,
    pub additional_options: Option<Vec<String>>,
    pub all_cpus: bool,
}

impl Default for GdalWarpOptions {
    fn default() -> Self {
        GdalWarpOptions {
            resample_algo: gdal::raster::ResampleAlg::NearestNeighbour,
            clip_polygon: None,
            clip_blend_distance: None,
            additional_options: None,
            all_cpus: true,
        }
    }
}

struct WarpOptionsHandle(*mut gdal_sys::GDALWarpOptions);

impl Drop for WarpOptionsHandle {
    fn drop(&mut self) {
        // SAFETY: GDAL owns the option list, band mappings, nodata arrays and cloned cutline.
        unsafe { gdal_sys::GDALDestroyWarpOptions(self.0) };
    }
}

struct WarpOperation(gdal_sys::GDALWarpOperationH);

impl Drop for WarpOperation {
    fn drop(&mut self) {
        // SAFETY: This guard owns one successful GDALCreateWarpOperation result.
        unsafe { gdal_sys::GDALDestroyWarpOperation(self.0) };
    }
}

pub fn warp(src_ds: &gdal::Dataset, dst_ds: &gdal::Dataset, options: &GdalWarpOptions) -> Result<()> {
    if let Some(poly) = &options.clip_polygon
        && poly.geometry_type() != gdal_sys::OGRwkbGeometryType::wkbPolygon
    {
        return Err(Error::InvalidArgument(
            "Warp clip polygon geometry type must be a polygon".to_string(),
        ));
    }

    let src_nodata = src_ds.rasterband(1)?.no_data_value();
    let dst_band = dst_ds.rasterband(1)?;
    let dst_nodata = dst_band.no_data_value();

    let mut str_options = CslStringList::new();
    if options.all_cpus {
        str_options.add_string("NUM_THREADS=ALL_CPUS")?;
    }

    if let Some(opts) = &options.additional_options {
        for opt in opts {
            str_options.add_string(opt)?;
        }
    }

    // SAFETY: Both datasets outlive the synchronous warp. Declare the operation last
    // so it is destroyed before the transformer and options on every exit path.
    unsafe {
        let warp_options = WarpOptionsHandle(gdalinterop::check_pointer(
            gdal_sys::GDALCreateWarpOptions(),
            "GDALCreateWarpOptions",
        )?);
        let opts = warp_options.0;
        (*opts).papszWarpOptions = str_options.into_ptr();
        (*opts).hSrcDS = src_ds.c_dataset();
        (*opts).hDstDS = dst_ds.c_dataset();
        gdal_sys::GDALWarpInitDefaultBandMapping(opts, 1);
        (*opts).pfnTransformer = Some(gdal_sys::GDALGenImgProjTransform);
        (*opts).eResampleAlg = options.resample_algo.to_gdal();

        if let Some(poly) = &options.clip_polygon {
            (*opts).hCutline = gdalinterop::check_pointer(gdal_sys::OGR_G_Clone(poly.c_geometry()), "OGR_G_Clone")?;
        }
        if let Some(clip_dist) = options.clip_blend_distance {
            (*opts).dfCutlineBlendDist = clip_dist;
        }
        if let Some(value) = src_nodata {
            gdal_sys::GDALWarpInitSrcNoDataReal(opts, value);
        }
        if let Some(value) = dst_nodata {
            gdal_sys::GDALWarpInitDstNoDataReal(opts, value);
        }

        let transformer = ImageTransformer(gdalinterop::check_pointer(
            gdal_sys::GDALCreateGenImgProjTransformer(
                src_ds.c_dataset(),
                std::ptr::null(),
                dst_ds.c_dataset(),
                std::ptr::null(),
                0,
                0.0,
                0,
            ),
            "GDALCreateGenImgProjTransformer",
        )?);
        (*opts).pTransformerArg = transformer.0;
        let operation = WarpOperation(gdalinterop::check_pointer(
            gdal_sys::GDALCreateWarpOperation(opts),
            "GDALCreateWarpOperation",
        )?);
        check_rc(gdal_sys::GDALChunkAndWarpImage(
            operation.0,
            0,
            0,
            dst_band.x_size() as i32,
            dst_band.y_size() as i32,
        ))?;
    }

    Ok(())
}

struct WarpAppOptionsWrapper {
    options: *mut gdal_sys::GDALWarpAppOptions,
}

impl WarpAppOptionsWrapper {
    fn new(opts: &[String]) -> Result<Self> {
        let mut c_opts = CslStringList::new();
        for opt in opts {
            c_opts.add_string(opt)?;
        }

        Ok(WarpAppOptionsWrapper {
            options: unsafe { gdal_sys::GDALWarpAppOptionsNew(c_opts.as_ptr(), core::ptr::null_mut()) },
        })
    }

    fn set_warp_options(&mut self, key_value_options: &Vec<(String, String)>) -> Result<()> {
        for (key, value) in key_value_options {
            self.set_warp_option(key, value)?;
        }

        Ok(())
    }

    fn set_warp_option(&mut self, key: &str, value: &str) -> Result<()> {
        let key = CString::new(key)?;
        let val = CString::new(value)?;
        unsafe {
            gdal_sys::GDALWarpAppOptionsSetWarpOption(self.options, key.as_ptr(), val.as_ptr());
        }

        Ok(())
    }
}

impl Drop for WarpAppOptionsWrapper {
    fn drop(&mut self) {
        unsafe {
            gdal_sys::GDALWarpAppOptionsFree(self.options);
        }
    }
}

unsafe extern "C" fn gdal_progress_trampoline(df_complete: f64, _psz_message: *const c_char, p_progress_arg: *mut c_void) -> c_int {
    if p_progress_arg.is_null() {
        return 1;
    }
    let cb = unsafe { &mut *(p_progress_arg.cast::<Box<dyn FnMut(f64)>>()) };
    cb(df_complete);
    1
}

pub fn warp_to_disk_cli(
    src_ds: &gdal::Dataset,
    dest_path: &Path,
    options: &[String],
    key_value_options: &Vec<(String, String)>,
    progress: Option<&mut dyn FnMut(f64)>,
) -> Result<()> {
    let mut warp_options = WarpAppOptionsWrapper::new(options)?;
    warp_options.set_warp_options(key_value_options)?;

    gdalinterop::create_output_directory_if_needed(dest_path)?;

    let path_str = CString::new(dest_path.to_string_lossy().to_string())?;

    // Box the callback behind a trait object pointer so the trampoline can reach it.
    // The double-box is necessary: the outer Box<dyn FnMut> is the fat pointer we erase
    // to *mut c_void, and the trampoline casts it back.
    let mut boxed: Option<Box<dyn FnMut(f64)>> = progress.map(|cb| -> Box<dyn FnMut(f64)> { Box::new(cb) });

    unsafe {
        if let Some(ref mut cb) = boxed {
            let cb_ptr = (cb as *mut Box<dyn FnMut(f64)>).cast::<c_void>();
            gdal_sys::GDALWarpAppOptionsSetProgress(warp_options.options, Some(gdal_progress_trampoline), cb_ptr);
        }

        let mut user_error: c_int = 0;
        let handle = gdal_sys::GDALWarp(
            path_str.as_ptr(),
            std::ptr::null_mut(),
            1,
            &mut src_ds.c_dataset(),
            warp_options.options,
            &mut user_error,
        );

        if user_error != 0 {
            return Err(Error::Runtime("GDAL Warp: invalid arguments".to_string()));
        }

        gdal::Dataset::from_c_dataset(gdalinterop::check_pointer(handle, "GDALWarp")?).close()?;
    }

    Ok(())
}

pub fn warp_cli(
    src_ds: &gdal::Dataset,
    dst_ds: &mut gdal::Dataset,
    options: &[String],
    key_value_options: &Vec<(String, String)>,
) -> Result<()> {
    let mut warp_options = WarpAppOptionsWrapper::new(options)?;
    warp_options.set_warp_options(key_value_options)?;

    unsafe {
        let mut user_error: c_int = 0;
        gdal_sys::GDALWarp(
            std::ptr::null(),
            dst_ds.c_dataset(),
            1,
            &mut src_ds.c_dataset(),
            warp_options.options,
            &mut user_error,
        );

        if user_error != 0 {
            return Err(Error::Runtime("GDAL Warp: invalid arguments".to_string()));
        }
    }

    Ok(())
}

struct ImageTransformer(*mut c_void);

impl Drop for ImageTransformer {
    fn drop(&mut self) {
        // SAFETY: this guard owns a checked GDALCreateGenImgProjTransformer
        // result; the warp and suggested-output APIs only borrow it.
        unsafe { gdal_sys::GDALDestroyGenImgProjTransformer(self.0) };
    }
}

pub fn warp_georeference(georef: &GeoReference, opts: &WarpOptions) -> Result<GeoReference> {
    if georef.projection().is_empty() {
        return Err(Error::InvalidArgument(
            "Cannot warp metadata without projection information".to_string(),
        ));
    }

    let target_projection = match &opts.target_srs {
        TargetSrs::Epsg(epsg) => SpatialReference::from_epsg(*epsg)?.to_wkt()?,
        TargetSrs::Proj4(proj4) => proj4.clone(),
    };

    let mem_driver = gdal::DriverManager::get_driver_by_name("MEM")?;
    let mut src_ds = mem_driver.create("in-mem", georef.columns().count() as usize, georef.rows().count() as usize, 0)?;
    src_ds.set_geo_transform(&georef.geo_transform().into())?;
    src_ds.set_projection(georef.projection())?;

    // Create a transformer that maps from source pixel/line coordinates
    // to destination georeferenced coordinates (not destination pixel line).
    // We do that by omitting the destination dataset handle (setting it to nullptr).
    unsafe {
        let target_srs = std::ffi::CString::new(target_projection.clone())?;
        let transformer = ImageTransformer(gdalinterop::check_pointer(
            gdal_sys::GDALCreateGenImgProjTransformer(
                src_ds.c_dataset(),
                std::ptr::null_mut(),
                std::ptr::null_mut(),
                target_srs.as_ptr(),
                gdalinterop::FALSE,
                0.0,
                0,
            ),
            "Failed to create projection transformer",
        )?);

        let mut target_transform: gdal::GeoTransform = [0.0; 6];
        let mut rows: std::ffi::c_int = 0;
        let mut cols: std::ffi::c_int = 0;

        let warp_rc = gdal_sys::GDALSuggestedWarpOutput(
            src_ds.c_dataset(),
            Some(gdal_sys::GDALGenImgProjTransform),
            transformer.0,
            target_transform.as_mut_ptr(),
            &mut cols,
            &mut rows,
        );

        check_rc(warp_rc)?;
        Ok(GeoReference::new(
            target_projection,
            RasterSize::with_rows_cols(Rows(rows), Columns(cols)),
            target_transform.into(),
            georef.nodata(),
            None,
        ))
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn warp_reuses_cutline_after_success_and_failure() -> Result<()> {
        let driver = gdal::DriverManager::get_driver_by_name("MEM")?;
        let transform = [0., 1., 0., 2., 0., -1.];
        let mut src = driver.create("", 2, 2, 1)?;
        src.set_geo_transform(&transform)?;
        src.rasterband(1)?.set_no_data_value(Some(255.))?;
        src.rasterband(1)?.fill(7., None)?;
        let mut dst = driver.create("", 2, 2, 1)?;
        dst.set_geo_transform(&transform)?;
        dst.rasterband(1)?.set_no_data_value(Some(0.))?;
        let options = GdalWarpOptions {
            clip_polygon: Some(gdal::vector::Geometry::from_wkt("POLYGON ((0 0,1 0,1 2,0 2,0 0))")?),
            all_cpus: false,
            ..Default::default()
        };

        // The VRT opens successfully but fails on the first read, after operation creation.
        let dir = tempfile::tempdir()?;
        let path = dir.path().join("broken.vrt");
        std::fs::write(
            &path,
            r#"<VRTDataset rasterXSize="2" rasterYSize="2">
            <GeoTransform>0,1,0,2,0,-1</GeoTransform>
            <VRTRasterBand dataType="Byte" band="1"><SimpleSource>
                <SourceFilename relativeToVRT="1">missing.tif</SourceFilename><SourceBand>1</SourceBand>
                <SrcRect xOff="0" yOff="0" xSize="2" ySize="2"/>
                <DstRect xOff="0" yOff="0" xSize="2" ySize="2"/>
            </SimpleSource></VRTRasterBand></VRTDataset>"#,
        )?;
        let broken = gdal::Dataset::open(&path)?;
        for _ in 0..3 {
            unsafe { gdal_sys::CPLPushErrorHandler(Some(gdal_sys::CPLQuietErrorHandler)) };
            let failed = warp(&broken, &dst, &options);
            unsafe { gdal_sys::CPLPopErrorHandler() };
            assert!(failed.is_err());
            dst.rasterband(1)?.fill(0., None)?;
            warp(&src, &dst, &options)?;
            assert_eq!(dst.rasterband(1)?.read_band_as::<u8>()?.data(), &[7, 0, 7, 0]);
        }
        Ok(())
    }

    #[test]
    fn suggested_output_failure_leaves_transformer_cleanup_to_guard() -> Result<()> {
        let grid = |latitude| {
            GeoReference::new(
                "EPSG:4326",
                RasterSize::square(2),
                [0., 1., 0., latitude, 0., -1.].into(),
                None,
                None,
            )
        };
        let opts = WarpOptions::default();
        // Both CRS definitions are valid. Only sampling the grid fails because
        // the entire footprint lies beyond the north pole.
        // Avoid emitting a warning for every sampled point. GDAL's handler
        // stack is thread-local and the callback has static lifetime.
        unsafe { gdal_sys::CPLPushErrorHandler(Some(gdal_sys::CPLQuietErrorHandler)) };
        let failed = warp_georeference(&grid(120.), &opts);
        unsafe { gdal_sys::CPLPopErrorHandler() };
        assert!(failed.is_err());
        assert!(!warp_georeference(&grid(50.), &opts)?.raster_size().is_empty());
        Ok(())
    }
}
