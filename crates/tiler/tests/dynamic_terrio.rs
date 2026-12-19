#![cfg(feature = "terrio")]

use std::path::Path;

use geo::{Array, DenseArray, Tile};
use inf::Legend;
use raster_tile::RasterTileIO;
use tiler::{
    ColorMappedTileRequest, DirectoryTileProvider, DynamicTileProvider, PixelFormat, Result, TileFormat, TileProvider, TileRequest,
    tileproviderfactory::{TileProviderOptions, create_tile_provider},
};

fn raster_directory() -> Result<(tempfile::TempDir, std::path::PathBuf)> {
    let source = Path::new(env!("CARGO_MANIFEST_DIR")).join("../../tests/data/landusebyte.tif");
    let dir = tempfile::tempdir()?;
    std::fs::copy(&source, dir.path().join("landusebyte.tif"))?;
    Ok((dir, source))
}

fn raster_tile_request() -> TileRequest {
    TileRequest {
        tile: Tile { x: 264, y: 171, z: 9 },
        tile_size: 128,
        dpi_ratio: 2,
        tile_format: TileFormat::RasterTile,
    }
}

#[test]
fn dynamic_provider_serves_terrio_layers_added_from_files_and_directories() -> Result<()> {
    let (dir, source) = raster_directory()?;

    let mut provider = DynamicTileProvider::default();
    let file_layers = provider.add_file(&source)?;
    let dir_layers = provider.add_dir(dir.path())?;
    assert_eq!((file_layers.len(), dir_layers.len()), (1, 1));
    let file = &file_layers[0];
    let dir_layer = &dir_layers[0];

    let request = raster_tile_request();
    let tile = provider.get_tile(file.id, &request)?;
    assert_eq!(tile.data, provider.get_tile(dir_layer.id, &request)?.data);
    assert!(DenseArray::<u8>::from_raster_tile_bytes(&tile.data)?.contains_data());

    let color_tile = provider.get_tile_color_mapped(
        file.id,
        &ColorMappedTileRequest {
            tile: request.tile,
            tile_size: request.tile_size,
            dpi_ratio: request.dpi_ratio,
            legend: &Legend::default(),
        },
    )?;
    assert_eq!((color_tile.format, color_tile.pixel_format), (TileFormat::Png, PixelFormat::Rgba));

    let diff = provider.get_diff_tile(file.id, dir_layer.id, &request)?;
    let raster = DenseArray::<f32>::from_raster_tile_bytes(&diff.data)?;
    assert!(raster.contains_data());
    assert!(raster.as_slice().iter().all(|value| *value == 0.0 || value.is_nan()));
    Ok(())
}

#[test]
fn directory_factory_serves_terrio_tiles() -> Result<()> {
    let (dir, _) = raster_directory()?;
    let provider = create_tile_provider(dir.path(), &TileProviderOptions::default())?;
    let layers = provider.layers();
    assert_eq!(layers.len(), 1);
    let tile = provider.get_tile(layers[0].id, &raster_tile_request())?;
    assert!(DenseArray::<u8>::from_raster_tile_bytes(&tile.data)?.contains_data());
    Ok(())
}

#[test]
fn directory_diff_uses_the_requested_format_not_the_layer_default() -> Result<()> {
    let (dir, _) = raster_directory()?;
    let provider = DirectoryTileProvider::new(dir.path(), TileProviderOptions::default())?;
    let layers = provider.layers();
    assert_eq!(layers.len(), 1);
    let layer = &layers[0];
    assert_eq!(layer.tile_format, TileFormat::Png);
    let diff = DirectoryTileProvider::diff_tile(layer, layer, &raster_tile_request())?;
    assert_eq!(diff.format, TileFormat::RasterTile);
    assert!(DenseArray::<f32>::from_raster_tile_bytes(&diff.data)?.contains_data());
    Ok(())
}

#[test]
fn dynamic_provider_reads_mbtiles_without_gdal() -> Result<()> {
    let path = Path::new(env!("CARGO_MANIFEST_DIR")).join("test/data/gem_limburg.mbtiles");
    let mut provider = DynamicTileProvider::default();
    let layer = &provider.add_file(&path)?[0];
    assert_eq!(layer.source_format, tiler::LayerSourceType::Mbtiles);
    let request = TileRequest {
        tile: Tile { z: 11, x: 1052, y: 1364 },
        tile_size: 256,
        dpi_ratio: 1,
        tile_format: TileFormat::Png,
    };
    assert!(!provider.get_tile(layer.id, &request)?.data.is_empty());
    let pixel = provider.get_raster_value(layer.id, layer.bounds().center(), 1)?;
    assert!(pixel.is_some());
    Ok(())
}

#[test]
fn dynamic_provider_reads_native_and_warped_cog_bands_without_gdal() -> Result<()> {
    let path = Path::new(env!("CARGO_MANIFEST_DIR")).join("../../tests/data/multiband_cog_interleave_tile_google_maps_compatible.tif");
    let mut provider = DynamicTileProvider::default();
    let layer = &provider.add_file(&path)?[0];
    assert_eq!(layer.source_format, tiler::LayerSourceType::CloudOptimizedGeoTiff);
    let native = Tile { x: 66098, y: 49050, z: 17 };
    for tile in [native, Tile::for_coordinate(native.upper_left(), layer.min_zoom - 1)] {
        let request = TileRequest {
            tile,
            tile_size: layer.tile_size.unwrap(),
            dpi_ratio: 1,
            tile_format: TileFormat::RasterTile,
        };
        let bands = DynamicTileProvider::get_multiband_tile_for_layer(layer, &request, 1..3)?;
        assert_eq!(bands.len(), 2);
        assert!(bands.iter().all(|band| band.contains_data()), "{tile:?}");
    }
    Ok(())
}
