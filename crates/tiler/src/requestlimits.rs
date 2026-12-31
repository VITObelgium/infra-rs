use geo::{Coordinate, Tile, constants};

use crate::{Error, Result};

// Bound the output grid and the raw samples across all requested bands, not backend scratch space.
const MAX_SIDE: usize = 4096;
const MAX_PIXELS: usize = 16 * 1024 * 1024;
const MAX_BYTES: usize = 64 * 1024 * 1024;

pub(crate) fn checked_side(tile: Tile, size: u32, dpi: u8, bands: usize, sample_bytes: usize) -> Result<usize> {
    // Tile bounds also need to represent x + 1 and y + 1 as i32.
    if !(0..=30).contains(&tile.z) || !(0..1 << tile.z).contains(&tile.x) || !(0..1 << tile.z).contains(&tile.y) {
        return Err(Error::InvalidArgument(format!("Invalid XYZ tile: {tile:?}")));
    }
    if !(1..10).contains(&dpi) {
        return Err(Error::InvalidArgument(format!("Invalid dpi ratio {dpi}")));
    }
    let side = size
        .checked_mul(u32::from(dpi))
        .and_then(|side| usize::try_from(side).ok())
        .filter(|side| (1..=MAX_SIDE).contains(side))
        .ok_or_else(|| Error::InvalidArgument(format!("Invalid tile size {size} at dpi ratio {dpi}")))?;
    let bytes = side
        .checked_mul(side)
        .filter(|&pixels| pixels <= MAX_PIXELS)
        .and_then(|pixels| pixels.checked_mul(bands))
        .and_then(|samples| samples.checked_mul(sample_bytes));
    if !matches!(bytes, Some(1..=MAX_BYTES)) {
        return Err(Error::InvalidArgument(format!(
            "Invalid tile payload: {side}x{side}, {bands} bands of {sample_bytes} bytes"
        )));
    }
    Ok(side)
}

pub(crate) fn pixel_tile(coord: Coordinate, zoom: i32) -> Result<Tile> {
    if !coord.is_valid() || coord.longitude.abs() > 180.0 || coord.latitude.abs() > constants::LATITUDE_MAX || !(0..=30).contains(&zoom) {
        return Err(Error::InvalidArgument(format!("Invalid pixel coordinate {coord} at zoom {zoom}")));
    }
    Ok(Tile::for_coordinate(coord, zoom))
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::{
        ColorMappedTileRequest, TileFormat, TileProvider, TileRequest, WarpingTileProvider, tileproviderfactory::TileProviderOptions,
    };
    use std::path::Path;

    #[test]
    fn scaled_grid_must_fit_before_allocating() -> Result<()> {
        let tile = Tile::default();
        assert_eq!(checked_side(tile, 2048, 2, 1, 4)?, MAX_SIDE);
        assert_eq!(checked_side(tile, 256, 9, 1, 8)?, 2304);
        for (size, dpi) in [(0, 1), (256, 0), (256, 10), (4097, 1), (2049, 2), (65535, 1), (u32::MAX / 2 + 2, 2)] {
            assert!(
                matches!(checked_side(tile, size, dpi, 1, 1), Err(Error::InvalidArgument(_))),
                "{size} at {dpi}x"
            );
        }
        Ok(())
    }

    #[test]
    fn byte_budget_includes_sample_width_and_all_bands() -> Result<()> {
        let tile = Tile::default();
        assert_eq!(checked_side(tile, 2048, 1, 4, 4)?, 2048);
        for (bands, width) in [(0, 4), (5, 4), (3, 8), (usize::MAX, 4)] {
            assert!(matches!(checked_side(tile, 2048, 1, bands, width), Err(Error::InvalidArgument(_))));
        }
        assert!(checked_side(tile, 2896, 1, 1, 8).is_ok());
        assert!(checked_side(tile, 2897, 1, 1, 8).is_err());
        Ok(())
    }

    #[test]
    fn xyz_must_be_inside_the_zoom_grid() {
        for (x, y, z) in [
            (-1, 0, 1),
            (0, -1, 1),
            (2, 0, 1),
            (0, 2, 1),
            (0, 0, -1),
            (0, 0, 31),
            (0, 0, i32::MAX),
        ] {
            assert!(matches!(
                checked_side(Tile { x, y, z }, 256, 1, 1, 4),
                Err(Error::InvalidArgument(_))
            ));
        }
        assert!(checked_side(Tile { x: 1, y: 1, z: 1 }, 256, 1, 1, 4).is_ok());
    }

    #[test]
    fn invalid_requests_fail_before_raster_io() -> Result<()> {
        let path = Path::new(env!("CARGO_MANIFEST_DIR")).join("../../tests/data/landusebyte.tif");
        let provider = WarpingTileProvider::new(&path, &TileProviderOptions::default())?;
        let mut layer = provider.layers().remove(0);
        layer.path = path.with_extension("missing");
        let tile = Tile { x: 264, y: 171, z: 9 };
        let req = TileRequest {
            tile,
            tile_size: 2048,
            dpi_ratio: 1,
            tile_format: TileFormat::RasterTile,
        };
        assert!(matches!(
            WarpingTileProvider::read_multiband_cog_tile_warped(&layer.path, &req, 1..6),
            Err(Error::InvalidArgument(_))
        ));
        let mapped = ColorMappedTileRequest {
            tile,
            tile_size: 0,
            dpi_ratio: 1,
            legend: &inf::Legend::default(),
        };
        assert!(matches!(
            WarpingTileProvider::color_mapped_tile(&layer, &mapped),
            Err(Error::InvalidArgument(_))
        ));
        for mercator in [true, false] {
            layer.source_is_web_mercator = mercator;
            let invalid = TileRequest {
                tile: Tile { x: 512, ..tile },
                ..req
            };
            assert!(matches!(
                WarpingTileProvider::tile(&layer, &invalid),
                Err(Error::InvalidArgument(_))
            ));
            for (lat, lon, dpi) in [(0., 0., 0), (0., 0., 10), (0., 181., 1), (86., 0., 1), (f64::NAN, 0., 1)] {
                assert!(matches!(
                    WarpingTileProvider::raster_pixel(&layer, Coordinate::latlon(lat, lon), dpi),
                    Err(Error::InvalidArgument(_))
                ));
            }
        }
        Ok(())
    }
}
