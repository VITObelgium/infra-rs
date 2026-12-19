use crate::{Error, PixelFormat, Result, tiledata::TileData, tileformat::TileFormat};
use geo::{Array, ArrayMetadata, ArrayNum, DenseArray};
use inf::{Color, Legend};
use num::NumCast;
use raster_tile::{CompressionAlgorithm, RasterTileIO};
use std::io::BufWriter;

pub fn encode_warped_tile<T: ArrayNum>(tile: &DenseArray<T>, format: TileFormat, legend: &Legend) -> Result<TileData> {
    if tile.is_empty() {
        return Ok(TileData::default());
    }

    let size = tile.metadata().size();
    let (width, height) = (size.cols.count() as usize, size.rows.count() as usize);
    match format {
        TileFormat::Png => raw_tile_to_png_color_mapped(tile.as_ref(), width, height, Some(T::NODATA), legend),
        TileFormat::FloatEncodedPng => raw_tile_to_float_encoded_png(tile.as_ref(), width, height, Some(T::NODATA)),
        TileFormat::RasterTile => Ok(TileData::new(
            TileFormat::RasterTile,
            PixelFormat::Native,
            tile.encode_raster_tile(CompressionAlgorithm::Lz4Block)?,
        )),
        _ => Err(Error::InvalidArgument("Invalid pixel format".to_string())),
    }
}

/// Return a u8 slice to a vec of any type, only use this for structs that are #[repr(C)]
/// Otherwise the slice will contain (uninitialized) padding bytes
unsafe fn vec_as_u8_slice<T: Sized>(data: &[T]) -> &[u8] {
    unsafe { ::core::slice::from_raw_parts((&data[0] as *const T).cast::<u8>(), std::mem::size_of_val(data)) }
}

fn encode_png(colors: &[Color], width: u32, height: u32) -> Result<Vec<u8>> {
    let mut data: Vec<u8> = Vec::new();

    {
        let w = BufWriter::new(&mut data);
        let mut encoder = png::Encoder::new(w, width, height);

        encoder.set_color(png::ColorType::Rgba);
        encoder.set_depth(png::BitDepth::Eight);
        encoder.set_compression(png::Compression::Fastest);
        encoder.set_filter(png::Filter::Adaptive);

        let mut writer = encoder
            .write_header()
            .map_err(|e| Error::Runtime(format!("Failed to write Png header: {e}")))?;

        writer
            .write_image_data(unsafe { vec_as_u8_slice(colors) })
            .map_err(|e| Error::Runtime(format!("Failed to write Png data: {e}")))?;
        writer
            .finish()
            .map_err(|e| Error::Runtime(format!("Failed to finish Png writer: {e}")))?;
    }

    Ok(data)
}

fn float_as_color(val: f32) -> Color {
    match val.to_le_bytes() {
        [r, g, b, a] => Color::rgba(r, g, b, a),
    }
}

pub fn raw_tile_to_float_encoded_png<T: ArrayNum>(raw_data: &[T], width: usize, height: usize, nodata: Option<T>) -> Result<TileData> {
    let raw_colors = raw_data
        .iter()
        .map(|&v| {
            if v.is_nan() || Some(v) == nodata {
                // Absolute white is used as nodata color, otherwise zero values would be invisible
                Color::rgba(255, 255, 255, 255)
            } else {
                float_as_color(NumCast::from(v).unwrap_or(0.0))
            }
        })
        .collect::<Vec<Color>>();

    Ok(TileData::new(
        TileFormat::Png,
        PixelFormat::RawFloat,
        encode_png(&raw_colors, width as u32, height as u32)?,
    ))
}

pub fn raw_tile_to_png_color_mapped<T: ArrayNum>(
    raw_data: &[T],
    width: usize,
    height: usize,
    nodata: Option<T>,
    legend: &Legend,
) -> Result<TileData> {
    Ok(TileData::new(
        TileFormat::Png,
        PixelFormat::Rgba,
        encode_png(&legend.apply_scalar(raw_data, nodata), width as u32, height as u32)?,
    ))
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::Result;
    use inf::colormap::{ColorMapDirection, ColorMapPreset, ProcessedColorMap};

    fn reference_image() -> std::path::PathBuf {
        [env!("CARGO_MANIFEST_DIR"), "test", "data", "ref_encoded.png"].iter().collect()
    }

    /// Decode PNG bytes into RGBA pixel data
    fn decode_png(data: &[u8]) -> Result<(u32, u32, Vec<u8>)> {
        let decoder = png::Decoder::new(std::io::Cursor::new(data));
        let mut reader = decoder
            .read_info()
            .map_err(|e| Error::Runtime(format!("Failed to read PNG info: {e}")))?;
        let buf_size = reader
            .output_buffer_size()
            .ok_or_else(|| Error::Runtime("Failed to get PNG output buffer size".to_string()))?;
        let mut buf = vec![0; buf_size];
        let info = reader
            .next_frame(&mut buf)
            .map_err(|e| Error::Runtime(format!("Failed to decode PNG frame: {e}")))?;
        buf.truncate(info.buffer_size());
        Ok((info.width, info.height, buf))
    }

    #[test_log::test]
    fn test_encode_png() -> Result<()> {
        const WIDTH: usize = 32;
        const HEIGHT: usize = 16;

        let cmap = ProcessedColorMap::<256>::create_for_preset(ColorMapPreset::Jet, ColorMapDirection::Regular);

        let mut data = Vec::new();
        for _r in 0..HEIGHT {
            for c in 0..WIDTH {
                data.push(cmap.get_color(c as f32 / WIDTH as f32));
            }
        }

        let result = encode_png(&data, WIDTH as u32, HEIGHT as u32)?;
        let reference = std::fs::read(reference_image())?;

        // Decode both PNGs and compare pixel data instead of raw bytes
        // This makes the test robust against compression algorithm changes
        let (result_width, result_height, result_pixels) = decode_png(&result)?;
        let (ref_width, ref_height, ref_pixels) = decode_png(&reference)?;

        assert_eq!(result_width, ref_width, "Width mismatch");
        assert_eq!(result_height, ref_height, "Height mismatch");
        assert_eq!(result_pixels, ref_pixels, "Decoded pixel data does not match reference");
        Ok(())
    }
}
