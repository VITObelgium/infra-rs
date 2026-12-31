#![cfg(any(feature = "gdal", feature = "proj4rs"))]

use geo::{
    Array, Columns, GeoReference, GeoTransform, RasterSize, Result, Rows, crs,
    raster::{
        DenseRaster,
        algo::{NumThreads, TargetSrs, WarpOptions, WarpTargetSize, warp},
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

#[test]
fn interpolation_matches_exact_across_geographic_and_projected_grids() -> Result<()> {
    use crs::epsg::{WGS84, WGS84_WEB_MERCATOR};

    // Sloping target rows make the Mercator latitude transform nonlinear along each row.
    for (source, target, source_grid, target_grid) in [
        (
            WGS84,
            WGS84_WEB_MERCATOR,
            [-10., 2., 0., 80., 0., -0.25],
            [0., 100000., 0., 4000000., 700000., -100000.],
        ),
        (
            WGS84_WEB_MERCATOR,
            WGS84,
            [-1000000., 200000., 0., 14000000., 0., -40000.],
            [0., 1., 0., 30., 4., -1.],
        ),
    ] {
        let size = RasterSize::with_rows_cols(Rows(350), Columns(16));
        let meta = GeoReference::new(source.to_string(), size, source_grid.into(), None, None);
        let src = DenseRaster::<i32>::from_iter_opt(meta, (1..=5600).map(Some))?;
        for width in [8, 9] {
            let mut opts = WarpOptions {
                target_size: WarpTargetSize::Exact(target_grid.into(), RasterSize::with_rows_cols(Rows(2), Columns(width))),
                target_srs: TargetSrs::Epsg(target),
                error_threshold: 0.,
                num_threads: NumThreads::Count(2),
            };
            let exact = warp(&src, &opts)?;
            assert!(exact.as_slice().iter().all(|v| (1..=5600).contains(v)), "{opts:?}");
            assert_ne!(exact.as_slice()[0], exact.as_slice()[width as usize - 1]);
            opts.error_threshold = 0.001;
            assert_eq!(warp(&src, &opts)?.as_slice(), exact.as_slice(), "{opts:?}");
        }
    }
    Ok(())
}
