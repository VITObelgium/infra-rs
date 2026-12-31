use geo::{
    ArrayNum, Columns, Error, GeoReference, RasterSize, Rows,
    raster::{
        WriteRasterOptions,
        io::{write_raster_band, write_raster_bands},
    },
};

fn georeference(rows: i32, cols: i32) -> GeoReference {
    GeoReference::new(
        "",
        RasterSize::with_rows_cols(Rows(rows), Columns(cols)),
        [0.0, 10.0, 0.0, 0.0, 0.0, -10.0].into(),
        None,
        None,
    )
}

fn assert_rejected<T: ArrayNum>(bands: &[(&GeoReference, &[T])], message: &str) {
    let directory = tempfile::tempdir().unwrap();
    let path = directory.path().join("invalid.tif");
    let error = write_raster_bands(&path, bands, WriteRasterOptions::Default).unwrap_err();
    assert!(matches!(&error, Error::InvalidArgument(_)), "{error}");
    assert!(error.to_string().contains(message), "{error}");
    assert!(!path.exists(), "Validation must finish before creating output");
}

#[test]
fn rejects_empty_bands() {
    assert_rejected::<f32>(&[], "At least one raster band");
}

#[test]
fn rejects_nonpositive_dimensions() {
    for (rows, cols) in [(0, 2), (2, 0), (-1, 2), (2, -1)] {
        assert_rejected::<f32>(&[(&georeference(rows, cols), &[])], "dimensions must be positive");
    }
}

#[test]
fn rejects_mismatched_grids() {
    let first = georeference(2, 2);
    let mut projection = first.clone();
    projection.set_projection("EPSG:3857".into());
    let transform = GeoReference::new("", first.raster_size(), [1.0, 10.0, 0.0, 0.0, 0.0, -10.0].into(), None, None);
    for second in [georeference(1, 4), projection, transform] {
        assert_rejected(
            &[(&first, &[0.0_f32; 4]), (&second, &[1.0; 4])],
            "Band 2: raster size, projection and geotransform",
        );
    }
}

#[test]
fn rejects_incorrect_buffer_lengths_in_any_band() {
    let meta = georeference(2, 2);
    for invalid in [&[1.0_f32; 3][..], &[1.0_f32; 5][..]] {
        assert_rejected(&[(&meta, invalid)], "Band 1: expected 4 samples");
        assert_rejected(&[(&meta, &[0.0; 4]), (&meta, invalid)], "Band 2: expected 4 samples");
    }
}

#[test]
fn rejects_negative_nodata_for_unsigned_bands() {
    fn check<T: ArrayNum>(data: &[T]) {
        let first = georeference(2, 2);
        let second = first.copy_with_nodata(Some(-1.0));
        assert_rejected(&[(&first, data), (&second, data)], "Band 2: cannot store negative nodata");
    }

    check(&[0_u8; 4]);
    check(&[0_u16; 4]);
    check(&[0_u32; 4]);
    check(&[0_u64; 4]);
}

#[test]
fn single_band_writer_rejects_negative_nodata_for_unsigned_types() {
    fn check<T: ArrayNum>(data: &[T]) {
        let directory = tempfile::tempdir().unwrap();
        let path = directory.path().join("invalid.tif");
        let meta = georeference(2, 2).copy_with_nodata(Some(-1.0));
        let error = write_raster_band(&path, &meta, data, WriteRasterOptions::Default).unwrap_err();
        assert!(matches!(&error, Error::InvalidArgument(_)), "{error}");
        assert!(error.to_string().contains("cannot store negative nodata"), "{error}");
        assert!(!path.exists(), "Validation must finish before creating output");
    }

    check(&[0_u8; 4]);
    check(&[0_u16; 4]);
    check(&[0_u32; 4]);
    check(&[0_u64; 4]);
}

#[cfg(feature = "gdal")]
mod storage_conversion {
    use super::*;
    use geo::raster::io::write_raster_band_as;

    #[test]
    fn byte_output_reserves_only_declared_nodata() {
        let dir = tempfile::tempdir().unwrap();
        for nodata in [Some(0.0), None] {
            let path = dir.path().join(format!("byte-{nodata:?}.tif"));
            let meta = georeference(1, 3).with_nodata(nodata);
            write_raster_band_as::<u8, _>(&path, &meta, &[0_u16, 255, 7], WriteRasterOptions::Default).unwrap();
            let ds = gdal::Dataset::open(path).unwrap();
            let band = ds.rasterband(1).unwrap();
            assert_eq!(band.band_type(), gdal::raster::GdalDataType::UInt8);
            assert_eq!(band.read_band_as::<u8>().unwrap().data(), &[0, 255, 7]);
            assert_eq!(band.no_data_value(), nodata);
        }
    }

    #[test]
    fn converted_marker_matches_raw_samples() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("marker.tif");
        let meta = georeference(1, 2).with_nodata(Some(1.75));
        write_raster_band_as::<u8, _>(&path, &meta, &[1.75, 255.0], WriteRasterOptions::Default).unwrap();
        let ds = gdal::Dataset::open(path).unwrap();
        let band = ds.rasterband(1).unwrap();
        assert_eq!(band.read_band_as::<u8>().unwrap().data(), &[1, 255]);
        assert_eq!(band.no_data_value(), Some(1.0));
    }

    #[test]
    fn float_conversion_preserves_nan_nodata_but_rejects_overflow() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("float.tif");
        let meta = georeference(1, 2).with_nodata(Some(f64::NAN));
        let result = write_raster_band_as::<f32, _>(&path, &meta, &[f64::NAN, f64::MAX], WriteRasterOptions::Default);
        assert!(matches!(result, Err(Error::InvalidArgument(_))));
        assert!(!path.exists());

        write_raster_band_as::<f32, _>(&path, &meta, &[f64::NAN, 1.0], WriteRasterOptions::Default).unwrap();
        let ds = gdal::Dataset::open(path).unwrap();
        let band = ds.rasterband(1).unwrap();
        let samples = band.read_band_as::<f32>().unwrap();
        assert!(samples.data()[0].is_nan());
        assert_eq!(samples.data()[1], 1.0);
        assert!(band.no_data_value().unwrap().is_nan());
    }

    #[test]
    fn conversion_errors_precede_file_creation() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("invalid.tif");
        for (nodata, value) in [(Some(0.0), 300.0), (None, 300.0), (Some(0.0), 0.5), (Some(-9999.0), 7.0)] {
            let meta = georeference(1, 2).with_nodata(nodata);
            let result = write_raster_band_as::<u8, _>(&path, &meta, &[255.0, value], WriteRasterOptions::Default);
            assert!(matches!(result, Err(Error::InvalidArgument(_))), "{result:?}");
            assert!(!path.exists());
        }
    }
}

#[cfg(not(any(feature = "gdal", feature = "terrio")))]
#[test]
fn multiband_writing_requires_a_backend() {
    let meta = georeference(2, 2);
    let directory = tempfile::tempdir().unwrap();
    let path = directory.path().join("unsupported.tif");
    let error = write_raster_bands(&path, &[(&meta, &[0.0_f32; 4]), (&meta, &[1.0; 4])], WriteRasterOptions::Default).unwrap_err();
    assert!(matches!(&error, Error::Runtime(_)), "{error}");
    assert!(error.to_string().contains("requires the gdal or terrio feature"), "{error}");
    assert!(!path.exists());
}

#[cfg(any(feature = "gdal", feature = "terrio"))]
mod round_trip {
    use super::*;
    #[cfg(any(feature = "gdal", feature = "proj4rs"))]
    use geo::crs::epsg::WGS84_WEB_MERCATOR;

    use geo::{
        RasterScale, Result,
        raster::{GeoTiffWriteOptions, io::RasterIO},
    };

    fn check_round_trip<T: ArrayNum + From<f32>>() -> Result<()> {
        let directory = tempfile::tempdir()?;
        for nodata in [None, Some(-9999.0), Some(f64::NAN)] {
            let mut first = georeference(2, 2).copy_with_nodata(nodata);
            #[cfg(feature = "gdal")]
            first.set_projection_from_epsg(WGS84_WEB_MERCATOR)?;
            #[cfg(not(feature = "gdal"))]
            first.set_projection("EPSG:3857".into());
            first.set_scale(Some(RasterScale { scale: 0.5, offset: -7.0 }));
            let mut second = first.clone();
            second.set_scale(Some(RasterScale {
                scale: -0.25,
                offset: 100.0,
            }));
            let missing = nodata.unwrap_or(42.0) as f32;
            let first_data = [-20.0, missing, 4.0, 8.0].map(<T as From<f32>>::from);
            let second_data = [100.0, 108.0, missing, 124.0].map(<T as From<f32>>::from);
            let bands = [(&first, first_data.as_slice()), (&second, second_data.as_slice())];

            for band_count in [1, 2] {
                for options in [
                    WriteRasterOptions::Default,
                    WriteRasterOptions::GeoTiff(GeoTiffWriteOptions::default()),
                ] {
                    let path = directory.path().join("round-trip.tif");
                    write_raster_bands(&path, &bands[..band_count], options)?;
                    let mut reader = RasterIO::open_read_only(&path)?;
                    assert_eq!(reader.band_count()?, band_count);
                    for (index, &(expected_meta, expected_data)) in bands[..band_count].iter().enumerate() {
                        assert_eq!(reader.data_type(index + 1)?, T::TYPE);
                        let (meta, data) = reader.read_raster_band::<T>(index + 1)?;
                        assert_eq!(meta.raster_size(), expected_meta.raster_size());
                        assert_eq!(meta.geo_transform(), expected_meta.geo_transform());
                        #[cfg(any(feature = "gdal", feature = "proj4rs"))]
                        assert_eq!(meta.projected_epsg(), Some(WGS84_WEB_MERCATOR));
                        assert_eq!(meta.scale(), expected_meta.scale());
                        match nodata {
                            Some(value) if value.is_nan() => assert!(meta.nodata().is_some_and(f64::is_nan)),
                            _ => assert_eq!(meta.nodata(), nodata),
                        }
                        for (&actual, &expected) in data.iter().zip(expected_data) {
                            assert!(
                                actual == expected || (actual.is_nan() && expected.is_nan()),
                                "{actual:?} != {expected:?}"
                            );
                        }
                    }
                }
            }
        }
        Ok(())
    }

    #[test]
    #[cfg(feature = "gdal")]
    fn netcdf_preserves_raw_rows_and_per_band_metadata() -> Result<()> {
        use geo::raster::NetcdfWriteOptions;
        let directory = tempfile::tempdir()?;
        let path = directory.path().join("round-trip.nc");
        let mut first = georeference(4, 2).copy_with_nodata(Some(-9999.0));
        first.set_projection_from_epsg(WGS84_WEB_MERCATOR)?;
        first.set_scale(Some(RasterScale { scale: 0.5, offset: -7.0 }));
        let mut second = first.copy_with_nodata(Some(f64::NAN));
        second.set_scale(Some(RasterScale {
            scale: -0.25,
            offset: 100.0,
        }));
        let first_data = [-20.0_f32, -9999.0, 4.0, 8.0, 12.0, 16.0, 20.0, 24.0];
        let second_data = [100.0_f32, 108.0, 116.0, 124.0, f32::NAN, 140.0, 148.0, 156.0];
        let bands = [(&first, first_data.as_slice()), (&second, second_data.as_slice())];

        for write_bottom_up in [false, true] {
            write_raster_bands(&path, &bands, WriteRasterOptions::NetCdf(NetcdfWriteOptions { write_bottom_up }))?;

            let dataset = gdal::Dataset::open_ex(
                &path,
                gdal::DatasetOptions {
                    open_flags: gdal::GdalOpenFlags::GDAL_OF_MULTIDIM_RASTER,
                    allowed_drivers: Some(&["netCDF"]),
                    ..Default::default()
                },
            )?;
            let root_group = dataset.root_group()?;

            for (index, &(expected_meta, expected_data)) in bands.iter().enumerate() {
                let variable = format!("NETCDF:\"{}\":Band{}", path.display(), index + 1);
                let mut reader = RasterIO::open_read_only(variable)?;
                assert_eq!(reader.band_count()?, 1);
                assert_eq!(reader.data_type(1)?, <f32 as ArrayNum>::TYPE);
                let meta = reader.georeference(1)?;
                assert_eq!(meta.raster_size(), expected_meta.raster_size());
                assert_eq!(meta.geo_transform(), expected_meta.geo_transform());
                assert_eq!(meta.projected_epsg(), Some(WGS84_WEB_MERCATOR));
                assert_eq!(meta.scale(), expected_meta.scale());
                if index == 0 {
                    assert_eq!(meta.nodata(), Some(-9999.0));
                } else {
                    assert!(meta.nodata().is_some_and(f64::is_nan));
                }
                // The classic reader's automatic row orientation varies across GDAL
                // versions and configuration. Inspect native storage to test WRITE_BOTTOMUP.
                let rows = expected_meta.rows().count() as usize;
                let cols = expected_meta.columns().count() as usize;
                let array = root_group.open_md_array(&format!("Band{}", index + 1), Default::default())?;
                let dimensions = array.dimensions()?;
                assert_eq!(dimensions.iter().map(|dim| dim.size()).collect::<Vec<_>>(), [rows, cols]);
                let data = array.read_as::<f32>(vec![0, 0], vec![rows, cols])?;
                assert_eq!(data.len(), expected_data.len());
                for (row, actual_row) in data.chunks_exact(cols).enumerate() {
                    let source_row = if write_bottom_up { rows - 1 - row } else { row };
                    let expected_row = &expected_data[source_row * cols..(source_row + 1) * cols];
                    for (&actual, &expected) in actual_row.iter().zip(expected_row) {
                        assert!(
                            actual == expected || (actual.is_nan() && expected.is_nan()),
                            "write_bottom_up={write_bottom_up}, band {}: {actual:?} != {expected:?}",
                            index + 1
                        );
                    }
                }
            }
        }
        Ok(())
    }

    #[test]
    fn float32_preserves_raw_samples_and_band_metadata() -> Result<()> {
        check_round_trip::<f32>()
    }

    #[test]
    fn float64_preserves_raw_samples_and_band_metadata() -> Result<()> {
        check_round_trip::<f64>()
    }
}

#[cfg(all(feature = "terrio", not(feature = "gdal")))]
mod terrio_writes {
    use super::*;
    use geo::{
        Result,
        raster::{
            Compression, GeoTiffWriteOptions, NetcdfWriteOptions, Predictor, TiffChunkType,
            io::{RasterIO, write_raster_band_as},
        },
    };

    #[test]
    fn tiled_geotiff_preserves_native_integers_and_affine_transform() -> Result<()> {
        let dir = tempfile::tempdir()?;
        let path = dir.path().join("nested/rotated.tif");
        let meta = GeoReference::new("EPSG:3857", RasterSize::square(2), [5., 10., 1., 50., 2., -10.].into(), None, None);
        let data = [1_u64, 2, (1 << 54) + 1, 4];
        let options = GeoTiffWriteOptions {
            chunk_type: TiffChunkType::Tiled,
            compression: Some(Compression::Deflate),
            predictor: Some(Predictor::Horizontal),
            sparse_ok: true,
        };
        write_raster_band(&path, &meta, &data, WriteRasterOptions::GeoTiff(options))?;
        #[cfg(feature = "raster-io-geotiff")]
        {
            use geo::geotiff::{ChunkDataLayout, GeoTiffMetadata};
            let tags = GeoTiffMetadata::from_file(&path)?;
            assert!(matches!(tags.data_layout, ChunkDataLayout::Tiled(_)));
            assert_eq!(tags.compression, Some(Compression::Deflate));
            assert_eq!(tags.predictor, Some(Predictor::Horizontal));
        }
        let (actual, values) = RasterIO::open_read_only(path)?.read_raster_band::<u64>(1)?;
        assert_eq!(actual.geo_transform(), meta.geo_transform());
        assert_eq!(actual.projection(), "EPSG:3857");
        assert_eq!(values.as_slice(), data);
        Ok(())
    }

    #[test]
    fn netcdf_round_trip_preserves_row_order_and_nodata() -> Result<()> {
        let dir = tempfile::tempdir()?;
        let path = dir.path().join("rows.nc");
        let meta = georeference(2, 2).copy_with_nodata(Some(-9999.));
        let data = [1_i16, 2, -9999, 4];
        let top_down = WriteRasterOptions::NetCdf(NetcdfWriteOptions { write_bottom_up: false });
        assert!(write_raster_band(&path, &meta, &data, top_down).is_err());
        assert!(!path.exists());
        let bottom_up = WriteRasterOptions::NetCdf(NetcdfWriteOptions { write_bottom_up: true });
        write_raster_band_as::<f32, _>(&path, &meta, &data, bottom_up)?;
        let (actual, values) = RasterIO::open_read_only(path)?.read_raster_band::<f32>(1)?;
        assert_eq!(actual.nodata(), meta.nodata());
        assert_eq!(values.as_slice(), data.map(f32::from));
        Ok(())
    }
}
