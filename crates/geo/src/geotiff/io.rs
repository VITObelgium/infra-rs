/// Low level tiff chunk reading functions
/// Should only be needed for specific use cases.
/// Normal clients should use higher-level functions in `cog` module for reading COGs.
use crate::{
    ArrayDataType, ArrayMetadata, ArrayNum,
    geotiff::{
        BandIndex, GeoTiffMetadata, TiffChunkLocation, TiffOverview,
        gdalghostdata::{GdalGhostData, Interleave},
        utils,
    },
    raster::{Compression, Predictor},
};
#[cfg(feature = "deflate")]
use flate2::read::ZlibDecoder;
use inf::cast;
use ruzstd::decoding::StreamingDecoder;
use weezl::{BitOrder, decode::Decoder};

use crate::{Error, Result};
use std::{
    fs::File,
    io::{BufWriter, Read, Seek, SeekFrom},
    path::Path,
};

pub const COG_HEADER_SIZE: usize = 16 * 1024; // 16 KiB, which is usually sufficient for the COG header

/// Maximum retained compressed payload per request, including coalesced gaps.
pub const MAX_COMPRESSED_BYTES: usize = 64 * 1024 * 1024;
/// Maximum decoded pixel storage per request, including native tile scratch space.
pub const MAX_DECODED_BYTES: usize = 256 * 1024 * 1024;

pub(crate) fn compressed_size(total: usize, additional: u64) -> Result<usize> {
    usize::try_from(additional)
        .ok()
        .and_then(|n| total.checked_add(n))
        .filter(|&n| n <= MAX_COMPRESSED_BYTES)
        .ok_or_else(|| Error::InvalidArgument("TIFF compressed data exceeds 64 MiB budget".into()))
}

pub(crate) fn decoded_cells(rows: usize, cols: usize, bytes: usize, copies: usize, extra_cells: usize) -> Result<usize> {
    rows.checked_mul(cols)
        .filter(|&cells| {
            cells > 0
                && cells
                    .checked_mul(copies)
                    .and_then(|n| n.checked_add(extra_cells))
                    .and_then(|n| n.checked_mul(bytes))
                    .is_some_and(|n| n <= MAX_DECODED_BYTES)
        })
        .ok_or_else(|| Error::InvalidArgument("Invalid TIFF dimensions or decoded data exceeds 256 MiB budget".into()))
}

pub(crate) fn tile_cells<T>(side: u32) -> Result<usize> {
    decoded_cells(side as usize, side as usize, size_of::<T>(), 1, 0)
}

pub(crate) fn raster_cells<T>(size: crate::RasterSize, scratch: usize) -> Result<usize> {
    decoded_cells(size.rows.count() as usize, size.cols.count() as usize, size_of::<T>(), 1, scratch)
}

pub(crate) fn chunk_end(chunk: &TiffChunkLocation) -> Result<u64> {
    compressed_size(0, chunk.size)?;
    chunk
        .offset
        .checked_add(chunk.size)
        .ok_or_else(|| Error::InvalidArgument("TIFF chunk range overflows u64".into()))
}

pub(crate) fn check_end(end: u64, length: u64) -> Result<()> {
    if end > length {
        return Err(std::io::Error::new(std::io::ErrorKind::UnexpectedEof, "TIFF chunk extends beyond source").into());
    }
    Ok(())
}

pub(crate) fn read_payload(chunk: &TiffChunkLocation, reader: &mut (impl Read + Seek)) -> Result<Vec<u8>> {
    let end = chunk_end(chunk)?;
    check_end(end, reader.seek(SeekFrom::End(0))?)?;
    let mut data = vec![0; compressed_size(0, chunk.size)?];
    read_chunk(chunk, reader, &mut data)?;
    Ok(data)
}

// Detect if the file at the given path is a Cloud Optimized GeoTIFF (COG).
/// Detection is done based on the presence of the Gdal Ghost Data in the TIFF header,
pub fn file_is_cog(path: &Path) -> bool {
    File::open(path).is_ok_and(|mut f| stream_is_cog(&mut f))
}

pub fn stream_is_cog(stream: &mut impl Read) -> bool {
    let mut header = vec![0u8; COG_HEADER_SIZE];
    if stream.read_exact(&mut header).is_err() {
        return false;
    }

    GdalGhostData::from_tiff_header_buffer(&header).is_some_and(|ghost| ghost.is_cog())
}

pub fn append_from_stream_to_buffer(buffer: &mut Vec<u8>, stream: &mut impl Read, size: usize) -> Result<()> {
    let initial_buf_len = buffer.len();
    let len = initial_buf_len
        .checked_add(size)
        .filter(|&n| n <= MAX_COMPRESSED_BYTES)
        .ok_or_else(|| Error::InvalidArgument("TIFF header buffer exceeds 64 MiB".into()))?;
    buffer.try_reserve_exact(size).map_err(|err| Error::Runtime(err.to_string()))?;
    buffer.resize(len, 0);

    let mut total_bytes_read = 0;

    while total_bytes_read < size {
        let bytes_read = stream.read(&mut buffer[initial_buf_len + total_bytes_read..])?;
        if bytes_read == 0 {
            // EOF reached before filling the buffer
            break;
        }

        total_bytes_read += bytes_read;
    }

    buffer.truncate(initial_buf_len + total_bytes_read);

    Ok(())
}

/// This reader buffers the first x bytes of the source stream, which is usually sufficient for reading the COG header.
/// This way multiple io calls are avoided when reading the header.
/// Read operations outside of the header will cause `UnexpectedEof` error.
pub struct CogHeaderReader {
    buffer: Vec<u8>,
    pos: usize,
}

impl CogHeaderReader {
    pub fn from_stream(stream: &mut impl Read, header_size: usize) -> Result<Self> {
        // Read up to header_size bytes, handling partial reads
        let mut buffer = Vec::default();
        append_from_stream_to_buffer(&mut buffer, stream, header_size)?;
        Ok(Self::from_buffer(buffer))
    }

    /// Increases the current buffer size by a factor of 2, resets the read position to 0,
    pub fn increase_buffer_size(&mut self, stream: &mut (impl Read + Seek)) -> Result<()> {
        let current_size = self.buffer.len();
        stream.seek(SeekFrom::Start(current_size as u64))?;
        append_from_stream_to_buffer(&mut self.buffer, stream, current_size)?;

        // Reset position to the start of the buffer
        self.pos = 0;

        Ok(())
    }

    pub fn from_buffer(buffer: Vec<u8>) -> Self {
        Self { buffer, pos: 0 }
    }

    pub fn into_buffer(self) -> Vec<u8> {
        self.buffer
    }

    pub fn cog_header(&self) -> &[u8] {
        &self.buffer
    }
}

impl Read for CogHeaderReader {
    fn read(&mut self, buf: &mut [u8]) -> std::io::Result<usize> {
        if buf.len() > self.buffer.len() - self.pos {
            return Err(std::io::Error::new(
                std::io::ErrorKind::UnexpectedEof,
                format!(
                    "Read outside of the COG header buffer (current position: {}, buffer size: {})",
                    self.pos,
                    self.buffer.len()
                ),
            ));
        }

        buf.copy_from_slice(&self.buffer[self.pos..self.pos + buf.len()]);
        self.pos += buf.len();
        Ok(buf.len())
    }
}

impl Seek for CogHeaderReader {
    fn seek(&mut self, pos: std::io::SeekFrom) -> std::io::Result<u64> {
        let seek_pos = match pos {
            SeekFrom::Start(offset) => usize::try_from(offset).map_err(|_| std::io::ErrorKind::UnexpectedEof)?,
            SeekFrom::End(_) => {
                return Err(std::io::Error::new(
                    std::io::ErrorKind::UnexpectedEof,
                    "Seek from end is not supported for BufferedReader",
                ));
            }
            SeekFrom::Current(offset) => {
                let offset = isize::try_from(offset).map_err(|_| std::io::ErrorKind::InvalidInput)?;
                self.pos.checked_add_signed(offset).ok_or(std::io::ErrorKind::InvalidInput)?
            }
        };

        if seek_pos >= self.buffer.len() {
            return Err(std::io::Error::new(
                std::io::ErrorKind::UnexpectedEof,
                "Seek outside of the COG header buffer",
            ));
        }

        self.pos = seek_pos;
        Ok(seek_pos as u64)
    }
}

/// Reads exactly one nonempty raw TIFF chunk into a matching-size buffer.
///
/// Returns an error for an empty chunk, a mismatched buffer, an overflowing
/// source range, or a seek/read failure. Sparse chunks must be handled by the caller.
pub fn read_chunk(cog_location: &TiffChunkLocation, reader: &mut (impl Read + Seek), buf: &mut [u8]) -> Result<()> {
    if cog_location.size == 0 {
        return Err(Error::InvalidArgument("Cannot read an empty TIFF chunk".into()));
    }
    if cog_location.size != buf.len() as u64 {
        return Err(Error::InvalidArgument(format!(
            "Buffer size {} does not match TIFF chunk size {}",
            buf.len(),
            cog_location.size
        )));
    }
    chunk_end(cog_location)?;

    reader.seek(SeekFrom::Start(cog_location.offset))?;
    reader.read_exact(buf)?;

    Ok(())
}

pub fn read_chunk_data_into_buffer<T: ArrayNum>(
    chunk: &TiffChunkLocation,
    row_length: u32,
    nodata: Option<f64>,
    compression: Option<Compression>,
    predictor: Option<Predictor>,
    reader: &mut (impl Read + Seek),
    tile_data: &mut [T],
) -> Result<()> {
    read_chunk_data_into_buffer_cb(
        chunk,
        row_length,
        nodata,
        compression,
        predictor,
        |chunk_loc| read_payload(&chunk_loc, reader),
        tile_data,
    )
}

pub fn read_chunk_data_into_buffer_cb<T: ArrayNum>(
    chunk: &TiffChunkLocation,
    row_length: u32,
    nodata: Option<f64>,
    compression: Option<Compression>,
    predictor: Option<Predictor>,
    mut read_chunk_cb: impl FnMut(TiffChunkLocation) -> Result<Vec<u8>>,
    tile_data: &mut [T],
) -> Result<()> {
    decoded_cells(1, tile_data.len(), size_of::<T>(), 1, 0)?;
    chunk_end(chunk)?;
    if chunk.is_sparse() {
        tile_data.fill(cast::option(nodata).ok_or_else(|| Error::Runtime("Invalid nodata value".into()))?);
    } else {
        let cog_chunk = read_chunk_cb(*chunk)?;
        parse_chunk_data_into_buffer(row_length, nodata, compression, predictor, &cog_chunk, tile_data)?;
    }

    Ok(())
}

pub fn parse_chunk_data_into_buffer<T: ArrayNum>(
    row_length: u32,
    nodata: Option<f64>,
    compression: Option<Compression>,
    predictor: Option<Predictor>,
    chunk_data: &[u8],
    decoded_chunk_data: &mut [T],
) -> Result<()> {
    compressed_size(0, chunk_data.len() as u64)?;
    decoded_cells(1, decoded_chunk_data.len(), size_of::<T>(), 1, 0)?;
    match compression {
        Some(Compression::Lzw) => lzw_decompress_to::<T>(chunk_data, decoded_chunk_data)?,
        Some(Compression::Zstd) => zstd_decompress_to::<T>(chunk_data, decoded_chunk_data)?,
        Some(Compression::Lerc) => lerc_decompress_to::<T>(row_length, nodata, chunk_data, decoded_chunk_data)?,
        Some(Compression::LercDeflate) => {
            cfg_if::cfg_if! {
                if #[cfg(feature = "deflate")] {
                    let lerc_data = deflate_decompress_lerc_blob(chunk_data, decoded_chunk_data)?;
                    lerc_decompress_to::<T>(row_length, nodata, &lerc_data, decoded_chunk_data)?;
                } else {
                    return Err(Error::Runtime(
                        "LERC_DEFLATE decompression requires the 'deflate' feature to be enabled".into(),
                    ));
                }
            }
        }
        Some(Compression::LercZstd) => {
            let lerc_data = zstd_decompress_lerc_blob(chunk_data, decoded_chunk_data)?;
            lerc_decompress_to::<T>(row_length, nodata, &lerc_data, decoded_chunk_data)?;
        }
        Some(Compression::Deflate) => {
            cfg_if::cfg_if! {
                if #[cfg(feature = "deflate")] {
                    deflate_decompress_to::<T>(chunk_data, decoded_chunk_data)?;
                } else {
                    return Err(Error::Runtime(
                        "Deflate decompression requires the 'deflate' feature to be enabled".into(),
                    ));
                }
            }
        }
        None => {
            if chunk_data.len() != std::mem::size_of_val(decoded_chunk_data) {
                return Err(Error::Runtime(format!(
                    "Uncompressed tile data size ({}) does not match the expected size {}",
                    chunk_data.len(),
                    std::mem::size_of_val(decoded_chunk_data)
                )));
            }

            decoded_chunk_data.copy_from_slice(bytemuck::cast_slice(chunk_data));
        }
    };

    match predictor {
        None => {}
        Some(Predictor::Horizontal) => {
            utils::unpredict_horizontal(decoded_chunk_data, row_length);
        }
        Some(Predictor::FloatingPoint) => match T::TYPE {
            ArrayDataType::Float32 => {
                utils::unpredict_fp32(bytemuck::cast_slice_mut(decoded_chunk_data), row_length);
            }
            ArrayDataType::Float64 => {
                utils::unpredict_fp64(bytemuck::cast_slice_mut(decoded_chunk_data), row_length);
            }
            _ => return Err(Error::Runtime("Floating point predictor only supported for f32 and f64".into())),
        },
    }

    Ok(())
}

fn read_chunk_data_into_buffer_cb_as<T: ArrayNum>(
    meta: &GeoTiffMetadata,
    chunk: &TiffChunkLocation,
    read_chunk_cb: impl FnMut(TiffChunkLocation) -> Result<Vec<u8>>,
    chunk_data: &mut [T],
) -> Result<()> {
    let row_length = meta.chunk_row_length();

    if T::TYPE != meta.data_type {
        return Err(Error::InvalidArgument(format!(
            "Tile data type mismatch: expected {:?}, got {:?}",
            meta.data_type,
            T::TYPE
        )));
    }

    // io function handles the sparse check
    read_chunk_data_into_buffer_cb(
        chunk,
        row_length,
        meta.geo_reference.nodata(),
        meta.compression,
        meta.predictor,
        read_chunk_cb,
        chunk_data,
    )?;

    Ok(())
}

/// The band is streamed one chunk at a time, so only the largest individual
/// payload needs to fit. Check every selected range before allocating pixels.
pub(crate) fn overview_cells<T>(overview: &TiffOverview, band: BandIndex, side: u32, file_len: Option<u64>) -> Result<usize> {
    let cells = raster_cells::<T>(overview.raster_size, tile_cells::<T>(side)?)?;
    let across = (overview.raster_size.cols.count() as usize).div_ceil(side as usize);
    let down = (overview.raster_size.rows.count() as usize).div_ceil(side as usize);
    let count = across * down;
    let start = (band.get() - 1)
        .checked_mul(count)
        .ok_or_else(|| Error::InvalidArgument("TIFF band offset overflow".into()))?;
    for chunk in overview.chunk_locations.iter().skip(start).take(count) {
        let end = chunk_end(chunk)?;
        if let Some(len) = file_len {
            check_end(end, len)?;
        }
    }
    Ok(cells)
}

pub(crate) fn native_tile_grid_size(overview: &TiffOverview, tile_size: u32, band_count: u32) -> Result<(usize, usize)> {
    if tile_size == 0 || tile_size > i32::MAX as u32 || band_count == 0 {
        return Err(Error::InvalidArgument(
            "TIFF tile size and band count must be positive and tile size must fit in i32".into(),
        ));
    }
    let rows = overview.raster_size.rows.count();
    let cols = overview.raster_size.cols.count();
    if rows <= 0 || cols <= 0 {
        return Err(Error::InvalidArgument(format!("Invalid TIFF overview dimensions {cols}x{rows}")));
    }
    let tiles_wide = (cols as u32).div_ceil(tile_size) as usize;
    let tiles_high = (rows as u32).div_ceil(tile_size) as usize;
    let expected_chunks = tiles_wide
        .checked_mul(tiles_high)
        .and_then(|count| count.checked_mul(band_count as usize))
        .ok_or_else(|| Error::InvalidArgument("TIFF overview chunk count overflows usize".into()))?;
    if overview.chunk_locations.len() != expected_chunks {
        return Err(Error::InvalidArgument(format!(
            "Expected {expected_chunks} chunks for {tiles_wide}x{tiles_high} tiles and {band_count} bands, got {}",
            overview.chunk_locations.len()
        )));
    }
    Ok((tiles_wide, tiles_high))
}

pub fn merge_overview_into_buffer<T: ArrayNum, M: ArrayMetadata>(
    meta: &GeoTiffMetadata,
    overview: &TiffOverview,
    band_index: BandIndex,
    tile_size: u32,
    buffer: &mut [T],
    mut read_chunk_cb: impl FnMut(TiffChunkLocation) -> Result<Vec<u8>>,
) -> Result<M> {
    if band_index.get() > meta.band_count as usize {
        return Err(Error::InvalidArgument(format!(
            "Band index {} exceeds band count {}",
            band_index.get(),
            meta.band_count
        )));
    }
    let (tiles_per_row, tiles_per_column) = native_tile_grid_size(overview, tile_size, meta.band_count)?;
    let scratch = tile_cells::<T>(tile_size)?;
    if buffer.len() != overview_cells::<T>(overview, band_index, tile_size, None)? {
        return Err(Error::InvalidArgument("TIFF overview buffer size mismatch".into()));
    }
    let raster_size = &overview.raster_size;
    let mut geo_reference = overview.geo_reference(&meta.geo_reference)?;
    let nodata = cast::option::<T>(geo_reference.nodata()).unwrap_or(T::NODATA);

    let right_edge_cols = match raster_size.cols.count() as usize % tile_size as usize {
        0 => tile_size as usize, // Exact fit, so use full tile size
        cols => cols,
    };

    let tile_count = tiles_per_row * tiles_per_column;

    // The orderinge of the chunks does not depend on the interleave, they are always stored in row-major order
    let chunks = &overview.chunk_locations;
    if meta.interleave == Interleave::Pixel {
        return Err(Error::Runtime("Pixel interleave tiff reading not supported".into()));
    }

    // BAND Interleave
    // - **Physical layout**: `[Band0_Tile0, Band0_Tile1, Band0_Tile2, ..., Band1_Tile0, Band1_Tile1, ...]`
    // - **TileOffsets array**: `[Band0_Tile0_offset, Band0_Tile1_offset, ..., Band1_Tile0_offset, ...]` (sequential offsets within each band)
    // - **Optimized for**: Reading one band at a time (sequential I/O for single band)
    // - **Use case**: When you typically analyze one band independently (e.g., reading just the Red channel)

    // ### TILE Interleave
    // - **Physical layout**: `[Tile0_Band0, Tile0_Band1, Tile0_Band2, ..., Tile1_Band0, Tile1_Band1, ...]`
    // - **TileOffsets array**: Still indexed as `[Band0_tiles..., Band1_tiles...]` BUT the offsets jump around
    // - **Optimized for**: Reading all bands for a spatial region (sequential I/O for multi-band tile)
    // - **Use case**: When you typically need RGB data together (e.g., displaying true color images)

    // The **TileOffsets array is always logically organized in BAND order** in both modes. The TIFF format allows the TileOffsets array to point to any physical locations in the file. So:

    // - The `chunk_locations` array (which comes from TileOffsets) is always indexed as: `[Band0_tiles..., Band1_tiles..., Band2_tiles...]`
    // - The current code using `.skip(band_index * tile_count).take(tile_count)` is correct for BOTH interleave modes
    // - The INTERLEAVE metadata tells you about file I/O performance characteristics, not about how to index the arrays

    let band_index0 = band_index.get() - 1; // to 0-based index

    let band_scale = meta.band_metadata.get(band_index0).and_then(|band| band.scale);
    geo_reference.set_scale(band_scale);

    let chunk_iter = chunks.iter().skip(band_index0 * tile_count).take(tile_count).enumerate();

    let mut tile_buf = vec![nodata; scratch];
    for (chunk_index, chunk_offset) in chunk_iter {
        let col_index = (chunk_index % tiles_per_row) * tile_size as usize;
        let chunk_row_index = chunk_index / tiles_per_row;
        let is_right_edge = (chunk_index + 1) % tiles_per_row == 0;
        let row_size = if is_right_edge { right_edge_cols } else { tile_size as usize };

        read_chunk_data_into_buffer_cb_as(meta, chunk_offset, &mut read_chunk_cb, &mut tile_buf)?;
        for (tile_row_index, tile_row_data) in tile_buf.chunks_mut(tile_size as usize).enumerate() {
            let start_row = chunk_row_index * tile_size as usize + tile_row_index;
            if start_row >= raster_size.rows.count() as usize {
                break; // Skip rows that are outside the raster bounds
            }

            let index_start = (start_row * raster_size.cols.count() as usize) + col_index;
            let data_slice = &mut buffer[index_start..index_start + row_size];
            data_slice.copy_from_slice(&tile_row_data[0..row_size]);
        }
    }

    Ok(M::with_geo_reference(geo_reference))
}

fn lerc_blob_size_limit<T>(decode_buf: &[T]) -> Result<usize> {
    let pixel_data_size = std::mem::size_of_val(decode_buf);
    pixel_data_size
        .checked_add(pixel_data_size / 3)
        .and_then(|size| size.checked_add(256))
        .map(|size| size.min(MAX_COMPRESSED_BYTES))
        .ok_or_else(|| Error::Runtime("LERC decompression buffer size overflow".into()))
}

fn read_lerc_blob(mut decoder: impl Read, size_limit: usize) -> Result<Vec<u8>> {
    let read_limit = size_limit
        .checked_add(1)
        .ok_or_else(|| Error::Runtime("LERC decompression buffer size overflow".into()))?;
    let mut lerc_data = Vec::with_capacity(read_limit);
    decoder.by_ref().take(read_limit as u64).read_to_end(&mut lerc_data)?;
    if lerc_data.len() > size_limit {
        return Err(Error::Runtime(format!(
            "Decompressed LERC blob exceeds the maximum expected size of {size_limit} bytes"
        )));
    }

    Ok(lerc_data)
}

fn zstd_decompress_lerc_blob<T>(data: &[u8], decode_buf: &[T]) -> Result<Vec<u8>> {
    let decoder = StreamingDecoder::new(data).map_err(|_| Error::Runtime("Failed to create Zstd decoder for LERC blob".into()))?;
    read_lerc_blob(decoder, lerc_blob_size_limit(decode_buf)?)
}

#[cfg(feature = "deflate")]
fn deflate_decompress_lerc_blob<T>(data: &[u8], decode_buf: &[T]) -> Result<Vec<u8>> {
    read_lerc_blob(ZlibDecoder::new(data), lerc_blob_size_limit(decode_buf)?)
}

fn lerc_decompress_to<T: ArrayNum>(row_length: u32, nodata: Option<f64>, data: &[u8], decode_buf: &mut [T]) -> Result<()> {
    macro_rules! decode_lerc_into {
        ($type:ty) => {{
            let output = bytemuck::try_cast_slice_mut::<T, $type>(decode_buf)
                .map_err(|err| Error::Runtime(format!("Invalid LERC output buffer: {err}")))?;
            let nodata = cast::option_or::<$type>(nodata, <$type as crate::Nodata>::NODATA);
            lerc::decode_into_with_nodata::<$type>(data, output, nodata)
                .map_err(|err| Error::Runtime(format!("LERC decompression failed: {err}")))?
        }};
    }

    let decoded = match T::TYPE {
        ArrayDataType::Int8 => decode_lerc_into!(i8),
        ArrayDataType::Uint8 => decode_lerc_into!(u8),
        ArrayDataType::Int16 => decode_lerc_into!(i16),
        ArrayDataType::Uint16 => decode_lerc_into!(u16),
        ArrayDataType::Int32 => decode_lerc_into!(i32),
        ArrayDataType::Uint32 => decode_lerc_into!(u32),
        ArrayDataType::Float32 => decode_lerc_into!(f32),
        ArrayDataType::Float64 => decode_lerc_into!(f64),
        ArrayDataType::Int64 | ArrayDataType::Uint64 => {
            return Err(Error::Runtime(format!("LERC does not support {} data", T::TYPE)));
        }
    };

    let expected_height = decode_buf
        .len()
        .checked_div(row_length as usize)
        .filter(|_| decode_buf.len().is_multiple_of(row_length as usize))
        .ok_or_else(|| Error::Runtime("Invalid LERC output dimensions".into()))?;
    if decoded.width != row_length || decoded.height as usize != expected_height || decoded.depth != 1 || decoded.bands != 1 {
        return Err(Error::Runtime(format!(
            "LERC dimensions ({}x{}, depth {}, bands {}) do not match the expected dimensions ({row_length}x{expected_height}, depth 1, bands 1)",
            decoded.width, decoded.height, decoded.depth, decoded.bands
        )));
    }

    Ok(())
}

fn lzw_decompress_to<T: ArrayNum>(data: &[u8], decode_buf: &mut [T]) -> Result<()> {
    let decode_buf_byte_length = std::mem::size_of_val(decode_buf);

    {
        let mut stream = BufWriter::new(bytemuck::cast_slice_mut(decode_buf));

        // Use MSB bit order and 8 as the initial code size, which is standard for TIFF LZW
        let decode_result = Decoder::with_tiff_size_switch(BitOrder::Msb, 8)
            .into_stream(&mut stream)
            .decode(data);

        if decode_result.bytes_read != data.len() {
            return Err(Error::Runtime("LZW decompression did not read all input bytes".into()));
        }

        if decode_result.bytes_written != decode_buf_byte_length {
            return Err(Error::Runtime("LZW decompression did not write all tile pixels".into()));
        }

        decode_result.status?;
    };

    Ok(())
}

fn zstd_decompress_to<T: ArrayNum>(data: &[u8], decode_buf: &mut [T]) -> Result<()> {
    let decode_buf_byte: &mut [u8] = bytemuck::cast_slice_mut(decode_buf);

    if let Ok(mut decoder) = StreamingDecoder::new(data) {
        decoder.read_exact(decode_buf_byte)?;
    } else {
        return Err(Error::Runtime("Failed to create Zstd decoder".into()));
    }

    Ok(())
}

#[cfg(feature = "deflate")]
fn deflate_decompress_to<T: ArrayNum>(data: &[u8], decode_buf: &mut [T]) -> Result<()> {
    use std::io::Read;

    let decode_buf_byte: &mut [u8] = bytemuck::cast_slice_mut(decode_buf);

    // TIFF deflate uses zlib wrapper (RFC 1950), not raw deflate (RFC 1951)
    let mut decoder = ZlibDecoder::new(data);
    decoder.read_exact(decode_buf_byte)?;

    Ok(())
}

#[cfg(test)]
mod tests {
    use std::io::{Cursor, ErrorKind};

    use crate::{
        GeoReference, RasterScale, RasterSize,
        geotiff::{BandMetadata, ChunkDataLayout},
    };

    use super::*;

    #[test]
    fn parse_chunk_accepts_a_single_uncompressed_byte() -> Result<()> {
        let mut pixels = [0u8];
        parse_chunk_data_into_buffer(1, None, None, None, &[42], &mut pixels)?;
        assert_eq!(pixels, [42]);
        Ok(())
    }

    #[test]
    fn merge_overview_uses_scale_for_requested_band() -> Result<()> {
        let first_scale = RasterScale { scale: 0.5, offset: 10.0 };
        let third_scale = RasterScale { scale: 2.0, offset: -5.0 };
        let raster_size = RasterSize::square(1);
        let mut geo_reference = GeoReference::without_spatial_reference(raster_size, Some(255.0));
        geo_reference.set_scale(Some(first_scale));
        let overview = TiffOverview {
            raster_size,
            chunk_locations: vec![TiffChunkLocation { offset: 0, size: 0 }; 4],
        };
        let meta = GeoTiffMetadata {
            data_layout: ChunkDataLayout::Tiled(1),
            band_count: 4,
            data_type: ArrayDataType::Uint8,
            compression: None,
            predictor: None,
            statistics: None,
            geo_reference,
            overviews: vec![overview.clone()],
            interleave: Interleave::Band,
            gdal_ghost_data: None,
            band_metadata: vec![
                BandMetadata {
                    description: None,
                    scale: Some(first_scale),
                },
                BandMetadata::default(),
                BandMetadata {
                    description: None,
                    scale: Some(third_scale),
                },
                BandMetadata {
                    description: Some("Unscaled".into()),
                    scale: None,
                },
            ],
            data_bounds: None,
        };

        for (sample, expected) in [Some(first_scale), None, Some(third_scale), None].into_iter().enumerate() {
            let georef =
                merge_overview_into_buffer::<u8, GeoReference>(&meta, &overview, BandIndex::new(sample + 1).unwrap(), 1, &mut [0], |_| {
                    panic!("Sparse chunks must not require I/O")
                })?;
            assert_eq!(georef.scale(), expected, "sample {sample}");
        }
        Ok(())
    }

    #[test]
    fn budget_boundaries_and_overflows_are_checked_without_allocating() -> Result<()> {
        assert_eq!(compressed_size(MAX_COMPRESSED_BYTES - 1, 1)?, MAX_COMPRESSED_BYTES);
        assert!(compressed_size(MAX_COMPRESSED_BYTES, 1).is_err());
        assert!(compressed_size(1, u64::MAX).is_err());
        assert_eq!(tile_cells::<u32>(8192)?, MAX_DECODED_BYTES / 4);
        assert!(tile_cells::<u32>(8193).is_err());
        assert!(tile_cells::<u64>(u32::MAX).is_err());
        assert!(raster_cells::<u32>(crate::RasterSize::square(8192), 1).is_err());
        let mut header = vec![1];
        assert!(append_from_stream_to_buffer(&mut header, &mut Cursor::new([]), usize::MAX).is_err());
        assert_eq!(header, [1]);
        Ok(())
    }

    #[test]
    fn budget_rejects_chunk_before_callback_and_tile_before_seek() {
        let chunk = TiffChunkLocation {
            offset: 1,
            size: MAX_COMPRESSED_BYTES as u64 + 1,
        };
        let result = read_chunk_data_into_buffer_cb(&chunk, 1, None, None, None, |_| panic!("unexpected fetch"), &mut [0_u8]);
        assert!(matches!(result, Err(Error::InvalidArgument(_))));
        let mut reader = Cursor::new([1]);
        let tiny = TiffChunkLocation { offset: 0, size: 1 };
        assert!(crate::geotiff::tileio::read_tile_data::<u64>(&tiny, u32::MAX, None, None, None, &mut reader).is_err());
        assert_eq!(reader.position(), 0);
        assert!(crate::geotiff::tileio::parse_tile_data::<u64>(u32::MAX, None, None, None, None, &[1]).is_err());
        let past_end = TiffChunkLocation {
            offset: 123,
            size: MAX_COMPRESSED_BYTES as u64,
        };
        assert!(matches!(read_payload(&past_end, &mut reader), Err(Error::IOError(err)) if err.kind() == ErrorKind::UnexpectedEof));
        assert_eq!(reader.position(), 1);
    }

    #[test]
    fn read_chunk_reads_exact_payload_at_offset() -> Result<()> {
        let mut reader = Cursor::new([10, 11, 12, 13, 14, 15]);
        let mut payload = [0; 3];
        read_chunk(&TiffChunkLocation { offset: 2, size: 3 }, &mut reader, &mut payload)?;
        assert_eq!(payload, [12, 13, 14]);
        assert_eq!(reader.position(), 5);
        Ok(())
    }

    #[test]
    fn read_chunk_rejects_buffer_size_mismatch_before_io() {
        let chunk = TiffChunkLocation { offset: 2, size: 2 };
        for size in [1, 3] {
            let mut reader = Cursor::new([10, 11, 12, 13, 14, 15]);
            reader.set_position(1);
            let error = read_chunk(&chunk, &mut reader, &mut vec![0; size]).unwrap_err();
            assert!(matches!(error, Error::InvalidArgument(_)));
            assert_eq!(reader.position(), 1);
        }
    }

    #[test]
    fn read_chunk_rejects_empty_chunks_before_io() {
        for offset in [0, 2] {
            let mut reader = Cursor::new([10, 11]);
            reader.set_position(1);
            let error = read_chunk(&TiffChunkLocation { offset, size: 0 }, &mut reader, &mut []).unwrap_err();
            assert!(matches!(error, Error::InvalidArgument(_)));
            assert_eq!(reader.position(), 1);
        }
    }

    #[test]
    fn read_chunk_rejects_overflowing_range_before_io() {
        let mut reader = Cursor::new([10, 11]);
        reader.set_position(1);
        let error = read_chunk(&TiffChunkLocation { offset: u64::MAX, size: 1 }, &mut reader, &mut [0]).unwrap_err();
        assert!(matches!(error, Error::InvalidArgument(message) if message.contains("overflows")));
        assert_eq!(reader.position(), 1);
    }

    #[test]
    fn read_chunk_propagates_unexpected_eof() {
        let mut reader = Cursor::new([10, 11, 12]);
        let error = read_chunk(&TiffChunkLocation { offset: 2, size: 3 }, &mut reader, &mut [0; 3]).unwrap_err();
        assert!(matches!(error, Error::IOError(error) if error.kind() == ErrorKind::UnexpectedEof));
    }

    #[test]
    fn lerc_decompress_uses_metadata_nodata() {
        let pixels = [1.0_f32, 2.0, 3.0, 4.0];
        let mut mask = lerc::bitmask::BitMask::all_valid(pixels.len());
        mask.set_invalid(1);
        let encoded = lerc::encode_slice_masked(2, 2, &pixels, &mask, lerc::Precision::Lossless).expect("encode LERC test data");

        let mut decoded = [0.0_f32; 4];
        lerc_decompress_to(2, Some(-9999.0), &encoded, &mut decoded).expect("decode LERC test data");

        assert_eq!(decoded, [1.0, -9999.0, 3.0, 4.0]);
    }
}
