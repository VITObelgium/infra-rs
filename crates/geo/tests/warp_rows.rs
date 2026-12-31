#![cfg(any(feature = "gdal", feature = "proj4rs"))]

use geo::{
    Array, Columns, GeoReference, GeoTransform, RasterSize, Result, Rows, crs,
    raster::{
        DenseRaster,
        algo::{NumThreads, WarpOptions, WarpTargetSize, warp},
    },
};

#[test]
fn identity_warp_preserves_values_for_every_thread_mode() -> Result<()> {
    let size = RasterSize::with_rows_cols(Rows(3), Columns(4));
    let grid = GeoTransform::new([100., 10., 0., 200., 0., -10.]);
    let meta = GeoReference::new(crs::epsg::WGS84_WEB_MERCATOR.to_string(), size, grid, None, None);
    let src = DenseRaster::<i32>::from_iter_opt(meta, (1..=12).map(Some))?;
    for error_threshold in [0.0, 0.125] {
        for num_threads in [NumThreads::Count(1), NumThreads::Count(2), NumThreads::AllCpus] {
            let opts = WarpOptions {
                target_size: WarpTargetSize::Exact(grid, size),
                error_threshold,
                num_threads,
                ..Default::default()
            };
            assert_eq!(warp(&src, &opts)?.as_slice(), src.as_slice(), "{opts:?}");
        }
    }
    Ok(())
}
