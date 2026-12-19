use geo::DenseArray;
use geo::raster::formats::RasterFileFormat;
use geo::{Coordinate, LatLonBounds};
use raster_tile::RasterTileCastIO;

use crate::layermetadata::{LayerId, LayerMetadata};
use crate::tiledata::TileData;
use crate::tileprovider::{ColorMappedTileRequest, TileRequest};
use crate::tileproviderfactory::{TileProviderOptions, create_single_file_tile_provider};
use crate::{DynamicTileProvider, Error, Result, TileFormat, TileProvider, tilediff};
use std::collections::HashMap;
use std::ops::Range;

/// Scans a directory non-recursively and exposes supported raster files as layers.
#[derive(Clone)]
pub struct DirectoryTileProvider {
    layers: HashMap<LayerId, LayerMetadata>,
}

impl DirectoryTileProvider {
    pub fn new(input_path: &std::path::Path, opts: TileProviderOptions) -> Result<Self> {
        Ok(DirectoryTileProvider {
            layers: DirectoryTileProvider::build_metadata_list(input_path, &opts)?,
        })
    }

    fn layer_data(&self, id: LayerId) -> Result<&LayerMetadata> {
        self.layers
            .get(&id)
            .ok_or(Error::InvalidArgument(format!("Invalid layer id: {id}")))
    }

    fn build_metadata_list(input_dir: &std::path::Path, opts: &TileProviderOptions) -> Result<HashMap<LayerId, LayerMetadata>> {
        let mut layers = HashMap::new();

        for file_entry in std::fs::read_dir(input_dir)?.flatten() {
            if !file_entry.file_type()?.is_file() || RasterFileFormat::guess_from_path(file_entry.path()) == RasterFileFormat::Unknown {
                continue;
            }

            match create_single_file_tile_provider(&file_entry.path(), opts) {
                Ok(provider) => {
                    let file_layers = provider.layers();
                    let layer_count = file_layers.len();
                    if layer_count == 0 {
                        log::warn!("No layer found in file: {}", file_entry.path().to_string_lossy());
                    } else {
                        for layer in file_layers {
                            layers.insert(layer.id, layer);
                        }

                        log::info!("Serving {}, layer count: {}", file_entry.path().to_string_lossy(), layer_count);
                    }
                }
                Err(e) => {
                    log::warn!("Error serving {}: {}", file_entry.path().to_string_lossy(), e);
                }
            }
        }

        Ok(layers)
    }

    pub fn extent_value_range_for_layer(layer: &LayerMetadata, extent: LatLonBounds, zoom: Option<i32>) -> Result<Range<f64>> {
        DynamicTileProvider::extent_value_range_for_layer(layer, extent, zoom)
    }

    pub fn get_raster_value_for_layer(layer: &LayerMetadata, coord: Coordinate, dpi_ratio: u8) -> Result<Option<f32>> {
        DynamicTileProvider::get_raster_value_for_layer(layer, coord, dpi_ratio)
    }

    pub fn get_tile_for_layer(layer: &LayerMetadata, tile_req: &TileRequest) -> Result<TileData> {
        DynamicTileProvider::get_tile_for_layer(layer, tile_req)
    }

    pub fn get_tile_color_mapped_for_layer(layer: &LayerMetadata, tile_req: &ColorMappedTileRequest) -> Result<TileData> {
        DynamicTileProvider::get_tile_color_mapped_for_layer(layer, tile_req)
    }

    pub fn diff_tile(layer1: &LayerMetadata, layer2: &LayerMetadata, tile_req: &TileRequest) -> Result<TileData> {
        let mut raster_req = tile_req.clone();
        raster_req.tile_format = TileFormat::RasterTile;

        let tile1 = DenseArray::<f32>::from_raster_tile_bytes_with_cast(&Self::get_tile_for_layer(layer1, &raster_req)?.data)?;
        let tile2 = DenseArray::<f32>::from_raster_tile_bytes_with_cast(&Self::get_tile_for_layer(layer2, &raster_req)?.data)?;

        tilediff::diff_tiles(&tile1, &tile2, tile_req.tile_format)
    }
}

impl TileProvider for DirectoryTileProvider {
    fn layers(&self) -> Vec<LayerMetadata> {
        self.layers.values().cloned().collect()
    }

    fn layer(&self, id: LayerId) -> Result<LayerMetadata> {
        Ok(self.layer_data(id)?.clone())
    }

    fn extent_value_range(&self, id: LayerId, extent: LatLonBounds, zoom: Option<i32>) -> Result<Range<f64>> {
        Self::extent_value_range_for_layer(self.layer_data(id)?, extent, zoom)
    }

    fn get_raster_value(&self, id: LayerId, coord: Coordinate, dpi_ratio: u8) -> Result<Option<f32>> {
        Self::get_raster_value_for_layer(self.layer_data(id)?, coord, dpi_ratio)
    }

    fn get_tile(&self, id: LayerId, tile_req: &TileRequest) -> Result<TileData> {
        Self::get_tile_for_layer(self.layer_data(id)?, tile_req)
    }

    fn get_tile_color_mapped(&self, id: LayerId, tile_req: &ColorMappedTileRequest) -> Result<TileData> {
        Self::get_tile_color_mapped_for_layer(self.layer_data(id)?, tile_req)
    }
}
