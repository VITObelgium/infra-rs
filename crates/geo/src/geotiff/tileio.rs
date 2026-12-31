/// Low level tile reading functions for Cloud Optimized GeoTIFFs (COGs).
/// Use for reading or parsing single cog tiles to `DenseArray<T>`
/// Clients should use higher-level functions in `cog` module for reading COGs.
use std::io::{Read, Seek};

use inf::allocate::{self, AlignedVecUnderConstruction};

use crate::{
    Array as _, ArrayInterop as _, ArrayMetadata as _, ArrayNum, Cell, Columns, DenseArray, RasterMetadata, RasterSize, RasterWindow,
    Result, Rows,
    geotiff::{
        TiffChunkLocation,
        io::{self, parse_chunk_data_into_buffer},
    },
    raster::{Compression, Predictor, intersection::CutOut},
};

pub fn read_tile_data<T: ArrayNum>(
    cog_location: &TiffChunkLocation,
    tile_size: u32,
    nodata: Option<f64>,
    compression: Option<Compression>,
    predictor: Option<Predictor>,
    reader: &mut (impl Read + Seek),
) -> Result<DenseArray<T>> {
    io::tile_cells::<T>(tile_size)?;
    if cog_location.size == 0 {
        return Ok(DenseArray::empty());
    }

    let cog_chunk = io::read_payload(cog_location, reader)?;
    parse_tile_data(tile_size, nodata, compression, predictor, None, &cog_chunk)
}

pub fn parse_tile_data<T: ArrayNum>(
    tile_size: u32,
    nodata: Option<f64>,
    compression: Option<Compression>,
    predictor: Option<Predictor>,
    cutout: Option<&CutOut>,
    chunk_data: &[u8],
) -> Result<DenseArray<T>> {
    io::compressed_size(0, chunk_data.len() as u64)?;
    let cells = io::tile_cells::<T>(tile_size)?;
    if let Some(window) = cutout {
        io::decoded_cells(window.rows as usize, window.cols as usize, size_of::<T>(), 1, cells)?;
    }
    let raster_size = RasterSize::square(tile_size as i32);
    let mut meta = RasterMetadata::sized_with_nodata(raster_size, nodata);
    let mut tile_data = AlignedVecUnderConstruction::new(cells);

    parse_tile_data_into_slice(tile_size, nodata, compression, predictor, chunk_data, unsafe {
        tile_data.as_slice_mut()
    })?;

    let mut arr = DenseArray::<T>::new_init_nodata(meta, unsafe { tile_data.assume_init() })?;
    if let Some(cutout) = cutout {
        let size = RasterSize::with_rows_cols(Rows(cutout.rows), Columns(cutout.cols));
        let window = RasterWindow::new(Cell::from_row_col(cutout.src_row_offset, cutout.src_col_offset), size);
        let cutout_data = allocate::aligned_vec_from_iter(arr.iter_window(window));

        meta = RasterMetadata::sized_with_nodata(size, nodata);
        arr = DenseArray::<T>::new(meta, cutout_data)?;
    }

    Ok(arr)
}

pub fn parse_tile_data_into_slice<T: ArrayNum>(
    tile_size: u32,
    nodata: Option<f64>,
    compression: Option<Compression>,
    predictor: Option<Predictor>,
    chunk_data: &[u8],
    tile_data: &mut [T],
) -> Result<()> {
    if tile_data.len() != io::tile_cells::<T>(tile_size)? {
        return Err(crate::Error::InvalidArgument("TIFF tile buffer size mismatch".into()));
    }
    parse_chunk_data_into_buffer(tile_size, nodata, compression, predictor, chunk_data, tile_data)?;
    Ok(())
}
