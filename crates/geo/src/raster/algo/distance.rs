use crate::raster::algo::clusterutils::handle_time_cell;
use crate::{
    Array, ArrayCopy, Cell, DenseArray, Error, GeoReference, Result,
    raster::{
        DenseRaster,
        algo::clusterutils::{MARK_DONE, visit_neighbour_cells, visit_neighbour_diag_cells},
    },
};
use crate::{ArrayNum, array};
use num::{NumCast, Zero};

use super::clusterutils::{FiLo, MARK_BORDER, MARK_TODO};

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum BarrierDiagonals {
    /// Allow traversal through diagonal barriers
    Include,
    /// Don't allow traversal through diagonal barriers
    Exclude,
}

fn handle_cell_closest_target(
    delta_d: f32,
    cell: Cell,
    new_cell: Cell,
    distance_to_target: &mut impl Array<Pixel = f32>,
    closest_target: &mut impl Array,
    mark: &mut impl Array<Pixel = u8>,
    border: &mut FiLo<Cell>,
) {
    if distance_to_target[new_cell] > distance_to_target[cell] + delta_d {
        distance_to_target[new_cell] = distance_to_target[cell] + delta_d;
        closest_target[new_cell] = closest_target[cell];
        if mark[new_cell] != MARK_BORDER {
            mark[new_cell] = MARK_BORDER;
            border.push_back(new_cell);
        }
    }
}

#[allow(clippy::too_many_arguments)]
fn handle_sum_le_time_distance_cell(
    delta_d: f32,
    cell: Cell,
    new_cell: Cell,
    distance_to_target: &mut impl Array<Pixel = f32>,
    mark: &mut impl Array<Pixel = u8>,
    travel_time: &impl Array,
    border: &mut FiLo<Cell>,
    cells: &mut Vec<Cell>,
) {
    if travel_time.cell_is_nodata(new_cell) {
        return;
    }

    let cell_travel_time: f32 = NumCast::from(travel_time[cell]).expect("Failed to cast travel time to f32");
    let new_cell_travel_time: f32 = NumCast::from(travel_time[new_cell]).expect("Failed to cast travel time to f32");

    let alternative_dist = distance_to_target[cell] + delta_d * (0.5 * cell_travel_time + 0.5 * new_cell_travel_time);
    let d = &mut distance_to_target[new_cell];
    if *d > alternative_dist {
        *d = alternative_dist;
        let m = &mut mark[new_cell];
        if *m != MARK_BORDER {
            if *m == MARK_TODO {
                cells.push(new_cell);
            }
            *m = MARK_BORDER;
            border.push_back(new_cell);
        }
    }
}

fn handle_cell_value_at_closest_target(
    delta_d: f32,
    cell: Cell,
    new_cell: Cell,
    distance_to_target: &mut impl Array<Pixel = f32>,
    mark: &mut impl Array<Pixel = u8>,
    value_at_closest_target: &mut impl Array,
    border: &mut FiLo<Cell>,
) {
    if distance_to_target[new_cell] > distance_to_target[cell] + delta_d {
        distance_to_target[new_cell] = distance_to_target[cell] + delta_d;
        value_at_closest_target[new_cell] = value_at_closest_target[cell];
        if mark[new_cell] != MARK_BORDER {
            mark[new_cell] = MARK_BORDER;
            border.push_back(new_cell);
        }
    }
}

#[allow(clippy::too_many_arguments)]
fn handle_cell_value_at_closest_travel_target(
    delta_d: f32,
    cell: Cell,
    new_cell: Cell,
    distance_to_target: &mut impl Array<Pixel = f32>,
    value_at_closest_target: &mut impl Array,
    travel_time: &impl Array,
    mark: &mut impl Array<Pixel = u8>,
    border: &mut FiLo<Cell>,
) {
    if distance_to_target.cell_is_nodata(new_cell) {
        return;
    }

    let new_cell_travel_time: f32 = NumCast::from(travel_time[new_cell]).expect("Failed to cast travel time to f32");

    let alternative_dist = distance_to_target[cell] + delta_d * new_cell_travel_time;
    if distance_to_target[new_cell] > alternative_dist {
        distance_to_target[new_cell] = alternative_dist;
        value_at_closest_target[new_cell] = value_at_closest_target[cell];
        if mark[new_cell] != MARK_BORDER {
            mark[new_cell] = MARK_BORDER;
            border.push_back(new_cell);
        }
    }
}

fn handle_cell(
    delta_d: f32,
    cell: Cell,
    new_cell: Cell,
    distance_to_target: &mut impl Array<Pixel = f32>,
    mark: &mut impl Array<Pixel = u8>,
    border: &mut FiLo<Cell>,
) {
    if distance_to_target[new_cell] > distance_to_target[cell] + delta_d {
        distance_to_target[new_cell] = distance_to_target[cell] + delta_d;
        if mark[new_cell] != MARK_BORDER {
            mark[new_cell] = MARK_BORDER;
            border.push_back(new_cell);
        }
    }
}

fn handle_cell_with_obstacles(
    delta_d: f32,
    cell: Cell,
    new_cell: Cell,
    obstacles: &impl Array<Pixel = u8>,
    distance_to_target: &mut impl Array<Pixel = f32>,
    mark: &mut impl Array<Pixel = u8>,
    border: &mut FiLo<Cell>,
) {
    if !obstacles.cell_is_nodata(new_cell) && obstacles[new_cell] == 0 && distance_to_target[new_cell] > distance_to_target[cell] + delta_d
    {
        distance_to_target[new_cell] = distance_to_target[cell] + delta_d;
        if mark[new_cell] != MARK_BORDER {
            mark[new_cell] = MARK_BORDER;
            border.push_back(new_cell);
        }
    }
}

fn handle_cell_with_obstacles_diag(
    delta_d: f32,
    cell: Cell,
    new_cell: Cell,
    obstacles: &impl Array<Pixel = u8>,
    distance_to_target: &mut impl Array<Pixel = f32>,
    mark: &mut impl Array<Pixel = u8>,
    border: &mut FiLo<Cell>,
) {
    if obstacles.cell_is_nodata(new_cell)
        || obstacles.cell_is_nodata(Cell::from_row_col(cell.row, new_cell.col))
        || obstacles.cell_is_nodata(Cell::from_row_col(new_cell.row, cell.col))
    {
        return;
    }

    if obstacles[new_cell] == 0
        && !(obstacles[Cell::from_row_col(cell.row, new_cell.col)] != 0 && obstacles[Cell::from_row_col(new_cell.row, cell.col)] != 0)
        && distance_to_target[new_cell] > distance_to_target[cell] + delta_d
    {
        distance_to_target[new_cell] = distance_to_target[cell] + delta_d;
        if mark[new_cell] != MARK_BORDER {
            mark[new_cell] = MARK_BORDER;
            border.push_back(new_cell);
        }
    }
}

struct GridSteps {
    horizontal: f32,
    vertical: f32,
    down_right: f32,
    down_left: f32,
}

impl GridSteps {
    fn new(meta: &GeoReference) -> Self {
        let grid = meta.geo_transform();
        Self {
            horizontal: grid.offset_length(1.0, 0.0) as f32,
            vertical: grid.offset_length(0.0, 1.0) as f32,
            down_right: grid.offset_length(1.0, 1.0) as f32,
            down_left: grid.offset_length(-1.0, 1.0) as f32,
        }
    }

    fn axial(&self, from: Cell, to: Cell) -> f32 {
        if from.row == to.row { self.horizontal } else { self.vertical }
    }

    fn diagonal(&self, from: Cell, to: Cell) -> f32 {
        if (from.row < to.row) == (from.col < to.col) {
            self.down_right
        } else {
            self.down_left
        }
    }
}

/// Like [`distance`], capped at `unreachable` horizontal cell widths for compatibility.
pub fn distances_up_to<RasterType>(target: &RasterType, unreachable: f32) -> RasterType::WithPixelType<f32>
where
    RasterType: Array<Pixel = u8, Metadata = GeoReference>,
    RasterType::WithPixelType<f32>: ArrayCopy<f32, RasterType>,
{
    let steps = GridSteps::new(target.metadata());
    let rows = target.rows();
    let cols = target.columns();

    let mut distance_to_target = RasterType::WithPixelType::<f32>::new_with_dimensions_of(target, unreachable * steps.horizontal);
    let mut mark = DenseRaster::<u8>::new_with_dimensions_of(target, MARK_TODO);

    let mut border = FiLo::new(rows, cols);

    for r in 0..rows.count() {
        for c in 0..cols.count() {
            let cell = Cell::from_row_col(r, c);
            if target.cell_is_nodata(cell) {
                distance_to_target.set_cell_value(cell, None);
            } else if target[cell] != 0 {
                distance_to_target[cell] = 0.0;
                mark[cell] = MARK_BORDER;
                border.push_back(cell);
            }
        }
    }

    while !border.is_empty() {
        let cell = border.pop_head();
        assert_eq!(mark[cell], MARK_BORDER);
        mark[cell] = MARK_DONE;

        visit_neighbour_cells(cell, rows, cols, |neighbour| {
            handle_cell(
                steps.axial(cell, neighbour),
                cell,
                neighbour,
                &mut distance_to_target,
                &mut mark,
                &mut border,
            );
        });

        visit_neighbour_diag_cells(cell, rows, cols, |neighbour| {
            handle_cell(
                steps.diagonal(cell, neighbour),
                cell,
                neighbour,
                &mut distance_to_target,
                &mut mark,
                &mut border,
            );
        });
    }

    distance_to_target
}

/// Shortest eight-neighbour path in planar CRS units, not exact Euclidean distance.
/// Geographic grids yield degrees; reproject to a metric grid for metres.
pub fn distance<RasterType>(target: &RasterType) -> RasterType::WithPixelType<f32>
where
    RasterType: Array<Pixel = u8, Metadata = GeoReference>,
    RasterType::WithPixelType<f32>: ArrayCopy<f32, RasterType>,
{
    let unreachable = f32::INFINITY;
    distances_up_to(target, unreachable)
}

/// As [`distance`], in the target grid's planar units, respecting obstacle barriers.
pub fn distance_with_obstacles<RasTarget, RasObstacles>(
    target: &RasTarget,
    obstacles: &RasObstacles,
    diagonals: BarrierDiagonals,
) -> Result<RasTarget::WithPixelType<f32>>
where
    RasTarget: Array<Metadata = GeoReference>,
    RasObstacles: Array,
    RasTarget::WithPixelType<f32>: ArrayCopy<f32, RasTarget>,
{
    array::check_dimensions(target, obstacles)?;

    let unreachable = f32::INFINITY;

    let mut distance_to_target = RasTarget::WithPixelType::<f32>::new_with_dimensions_of(target, unreachable);
    let mut mark = DenseArray::<u8, _>::new_with_dimensions_of(target, MARK_TODO);

    let mut byte_target = DenseArray::<u8, _>::new_with_dimensions_of(target, 0);
    let mut byte_obstacles = DenseArray::<u8, _>::new_with_dimensions_of(target, 0);

    let steps = GridSteps::new(target.metadata());
    let rows = target.rows();
    let cols = target.columns();
    let mut border = FiLo::new(rows, cols);

    for r in 0..rows.count() {
        for c in 0..cols.count() {
            let cell = Cell::from_row_col(r, c);
            if target.cell_has_data(cell) && target[cell] != RasTarget::Pixel::zero() {
                byte_target[cell] = 1;
            }

            if obstacles.cell_is_nodata(cell) || obstacles[cell] != RasObstacles::Pixel::zero() {
                byte_obstacles[cell] = 1;
            }
        }
    }

    for r in 0..rows.count() {
        for c in 0..cols.count() {
            let cell = Cell::from_row_col(r, c);
            if byte_target.cell_is_nodata(cell) {
                distance_to_target[cell] = 0.0;
            } else if byte_target[cell] != 0 {
                distance_to_target[cell] = 0.0;
                mark[cell] = MARK_BORDER;
                border.push_back(cell);
            }
        }
    }

    while !border.is_empty() {
        let cell = border.pop_head();
        assert_eq!(mark[cell], MARK_BORDER);
        mark[cell] = MARK_DONE;

        visit_neighbour_cells(cell, rows, cols, |neighbour| {
            handle_cell_with_obstacles(
                steps.axial(cell, neighbour),
                cell,
                neighbour,
                &byte_obstacles,
                &mut distance_to_target,
                &mut mark,
                &mut border,
            );
        });

        match diagonals {
            BarrierDiagonals::Include => {
                visit_neighbour_diag_cells(cell, rows, cols, |neighbour| {
                    handle_cell_with_obstacles(
                        steps.diagonal(cell, neighbour),
                        cell,
                        neighbour,
                        &byte_obstacles,
                        &mut distance_to_target,
                        &mut mark,
                        &mut border,
                    );
                });
            }
            BarrierDiagonals::Exclude => {
                visit_neighbour_diag_cells(cell, rows, cols, |neighbour| {
                    handle_cell_with_obstacles_diag(
                        steps.diagonal(cell, neighbour),
                        cell,
                        neighbour,
                        &byte_obstacles,
                        &mut distance_to_target,
                        &mut mark,
                        &mut border,
                    );
                });
            }
        }
    }

    Ok(distance_to_target)
}

fn validate_travel_costs<R: Array>(costs: &R) -> Result<()> {
    for cost in costs.iter_values() {
        if cost < R::Pixel::zero() || !<f32 as NumCast>::from(cost).is_some_and(f32::is_finite) {
            return Err(Error::InvalidArgument("Travel costs must be nonnegative and finite as f32".into()));
        }
    }
    Ok(())
}

/// Missing targets or costs are nodata barriers. Data costs must be finite and nonnegative.
pub fn travel_distances_up_to<TargetRaster, RasterType>(
    target: &TargetRaster,
    travel_time: &RasterType,
    unreachable: f32,
) -> Result<RasterType::WithPixelType<f32>>
where
    TargetRaster: Array<Pixel = u8>,
    RasterType: Array,
    RasterType::WithPixelType<f32>: ArrayCopy<f32, RasterType>,
{
    if target.size() != travel_time.size() {
        return Err(Error::InvalidArgument(
            "Target raster dimensions should match travel time raster dimensions".into(),
        ));
    }

    validate_travel_costs(travel_time)?;

    let rows = target.rows();
    let cols = target.columns();

    let mut distance_to_target = RasterType::WithPixelType::<f32>::new_with_dimensions_of(travel_time, unreachable);
    let mut mark = DenseArray::<u8, TargetRaster::Metadata>::new_with_dimensions_of(target, MARK_TODO);

    let mut border = FiLo::new(rows, cols);

    for r in 0..rows.count() {
        for c in 0..cols.count() {
            let cell = Cell::from_row_col(r, c);
            if target.cell_is_nodata(cell) || travel_time.cell_is_nodata(cell) {
                distance_to_target.set_cell_value(cell, None);
            } else if target[cell] != 0 {
                distance_to_target[cell] = 0.0;
                mark[cell] = MARK_BORDER;
                border.push_back(cell);
            }
        }
    }

    let sqrt2 = 2.0_f32.sqrt();
    while !border.is_empty() {
        let cell = border.pop_head();
        assert_eq!(mark[cell], MARK_BORDER);
        mark[cell] = MARK_DONE;

        visit_neighbour_cells(cell, rows, cols, |neighbour| {
            handle_sum_le_time_distance_cell(
                1.0,
                cell,
                neighbour,
                &mut distance_to_target,
                &mut mark,
                travel_time,
                &mut border,
                &mut Vec::new(),
            );
        });

        visit_neighbour_diag_cells(cell, rows, cols, |neighbour| {
            handle_sum_le_time_distance_cell(
                sqrt2,
                cell,
                neighbour,
                &mut distance_to_target,
                &mut mark,
                travel_time,
                &mut border,
                &mut Vec::new(),
            );
        });
    }

    Ok(distance_to_target)
}

/// Unbounded [`travel_distances_up_to`]; unreachable cells have infinite distance.
pub fn travel_distance<TargetRaster, RasterType>(target: &TargetRaster, travel_time: &RasterType) -> Result<RasterType::WithPixelType<f32>>
where
    TargetRaster: Array<Pixel = u8>,
    RasterType: Array,
    RasterType::WithPixelType<f32>: ArrayCopy<f32, RasterType>,
{
    let unreachable = f32::INFINITY;
    travel_distances_up_to(target, travel_time, unreachable)
}

pub fn closest_target<T, RasterType>(target: &RasterType) -> RasterType::WithPixelType<T>
where
    RasterType: Array,
    RasterType::WithPixelType<f32>: ArrayCopy<f32, RasterType>,
    RasterType::WithPixelType<T>: ArrayCopy<T, RasterType>,
    T: ArrayNum,
{
    let rows = target.rows();
    let cols = target.columns();
    let unreachable = f32::INFINITY;

    let mut distance_to_target = RasterType::WithPixelType::<f32>::new_with_dimensions_of(target, unreachable);
    let mut closest_target = RasterType::WithPixelType::<T>::new_with_dimensions_of(target, T::zero());
    let mut mark = DenseArray::<u8, RasterType::Metadata>::new_with_dimensions_of(target, MARK_TODO);

    let mut border = FiLo::new(rows, cols);

    for r in 0..rows.count() {
        for c in 0..cols.count() {
            let cell = Cell::from_row_col(r, c);
            if target.cell_is_nodata(cell) {
                continue;
            }

            if target[cell] != RasterType::Pixel::zero() {
                distance_to_target[cell] = 0.0;
                closest_target[cell] = NumCast::from(target[cell]).expect("Failed to cast target to T");
                mark[cell] = MARK_BORDER;
                border.push_back(cell);
            }
        }
    }

    let sqrt2 = 2.0_f32.sqrt();
    while !border.is_empty() {
        let cell = border.pop_head();
        assert_eq!(mark[cell], MARK_BORDER);
        mark[cell] = MARK_DONE;

        visit_neighbour_cells(cell, rows, cols, |neighbour| {
            handle_cell_closest_target(
                1.0,
                cell,
                neighbour,
                &mut distance_to_target,
                &mut closest_target,
                &mut mark,
                &mut border,
            );
        });

        visit_neighbour_diag_cells(cell, rows, cols, |neighbour| {
            handle_cell_closest_target(
                sqrt2,
                cell,
                neighbour,
                &mut distance_to_target,
                &mut closest_target,
                &mut mark,
                &mut border,
            );
        });
    }

    closest_target
}

pub fn value_at_closest_target<TResult, TargetRaster, ValueRaster>(
    target: &TargetRaster,
    value: &ValueRaster,
) -> Result<ValueRaster::WithPixelType<TResult>>
where
    TResult: ArrayNum,
    ValueRaster: Array,
    TargetRaster: Array,
    ValueRaster::WithPixelType<TResult>: ArrayCopy<TResult, ValueRaster>,
    ValueRaster::WithPixelType<f32>: ArrayCopy<f32, ValueRaster>,
{
    if target.size() != value.size() {
        return Err(Error::InvalidArgument(
            "Target raster dimensions should match value raster dimensions".into(),
        ));
    }

    let rows = target.rows();
    let cols = target.columns();
    let unreachable = (rows.count() * cols.count() + 1) as f32;

    let mut value_at_closest_target = ValueRaster::WithPixelType::<TResult>::new_with_dimensions_of(value, TResult::zero());
    let mut distance_to_target = ValueRaster::WithPixelType::<f32>::new_with_dimensions_of(value, unreachable);

    let mut mark = DenseArray::<u8, TargetRaster::Metadata>::new_with_dimensions_of(target, MARK_TODO);
    let mut border = FiLo::new(rows, cols);

    for r in 0..rows.count() {
        for c in 0..cols.count() {
            let cell = Cell::from_row_col(r, c);
            if target.cell_is_nodata(cell) {
                continue;
            }

            if target[cell] != TargetRaster::Pixel::zero() {
                distance_to_target[cell] = 0.0;

                if value.cell_is_nodata(cell) {
                    value_at_closest_target.set_cell_value(cell, None);
                } else {
                    value_at_closest_target[cell] = NumCast::from(value[cell]).expect("Failed to cast value to TResult");
                }

                mark[cell] = MARK_BORDER;
                border.push_back(cell);
            }
        }
    }

    let sqrt2 = 2.0_f32.sqrt();
    while !border.is_empty() {
        let cell = border.pop_head();
        assert_eq!(mark[cell], MARK_BORDER);
        mark[cell] = MARK_DONE;

        visit_neighbour_cells(cell, rows, cols, |neighbour| {
            handle_cell_value_at_closest_target(
                1.0,
                cell,
                neighbour,
                &mut distance_to_target,
                &mut mark,
                &mut value_at_closest_target,
                &mut border,
            );
        });

        visit_neighbour_diag_cells(cell, rows, cols, |neighbour| {
            handle_cell_value_at_closest_target(
                sqrt2,
                cell,
                neighbour,
                &mut distance_to_target,
                &mut mark,
                &mut value_at_closest_target,
                &mut border,
            );
        });
    }

    Ok(value_at_closest_target)
}

/// Propagate values from nonzero targets. Missing targets, costs or values are
/// nodata barriers; unreachable data cells retain zero. Costs must be finite and nonnegative.
pub fn value_at_closest_travel_target<TResult, TargetRaster, TravelRaster, ValueRaster>(
    target: &TargetRaster,
    travel_times: &TravelRaster,
    value: &ValueRaster,
) -> Result<ValueRaster::WithPixelType<TResult>>
where
    TResult: ArrayNum,
    TargetRaster: Array,
    TravelRaster: Array,
    ValueRaster: Array,
    ValueRaster::WithPixelType<TResult>: ArrayCopy<TResult, ValueRaster>,
    ValueRaster::WithPixelType<f32>: ArrayCopy<f32, ValueRaster>,
{
    value_at_closest_less_than_travel_target(target, travel_times, f32::INFINITY, value)
}

/// Like [`value_at_closest_travel_target`], with an exclusive travel-time limit for propagation.
pub fn value_at_closest_less_than_travel_target<TResult, TargetRaster, TravelRaster, ValueRaster>(
    target: &TargetRaster,
    travel_times: &TravelRaster,
    max_travel_time: f32,
    value: &ValueRaster,
) -> Result<ValueRaster::WithPixelType<TResult>>
where
    TResult: ArrayNum,
    TargetRaster: Array,
    TravelRaster: Array,
    ValueRaster: Array,
    ValueRaster::WithPixelType<TResult>: ArrayCopy<TResult, ValueRaster>,
    ValueRaster::WithPixelType<f32>: ArrayCopy<f32, ValueRaster>,
{
    if target.size() != value.size() || target.size() != travel_times.size() {
        return Err(Error::InvalidArgument(
            "Target, travel times, and value map dimensions should be the same".into(),
        ));
    }

    validate_travel_costs(travel_times)?;

    let rows = target.rows();
    let cols = target.columns();
    let unreachable = max_travel_time;

    let mut value_at_closest_target = ValueRaster::WithPixelType::<TResult>::new_with_dimensions_of(value, TResult::zero());
    let mut distance_to_target = ValueRaster::WithPixelType::<f32>::new_with_dimensions_of(value, unreachable);

    let mut mark = DenseArray::<u8, TargetRaster::Metadata>::new_with_dimensions_of(target, MARK_TODO);
    let mut border = FiLo::new(rows, cols);

    for r in 0..rows.count() {
        for c in 0..cols.count() {
            let cell = Cell::from_row_col(r, c);
            if target.cell_is_nodata(cell) || travel_times.cell_is_nodata(cell) || value.cell_is_nodata(cell) {
                value_at_closest_target.set_cell_value(cell, None);
                distance_to_target.set_cell_value(cell, None);
            } else if target[cell] != TargetRaster::Pixel::zero() {
                distance_to_target[cell] = 0.0;
                value_at_closest_target[cell] = NumCast::from(value[cell]).expect("Failed to cast value to TResult");
                mark[cell] = MARK_BORDER;
                border.push_back(cell);
            }
        }
    }

    let sqrt2 = 2.0_f32.sqrt();
    while !border.is_empty() {
        let cell = border.pop_head();
        assert_eq!(mark[cell], MARK_BORDER);
        mark[cell] = MARK_DONE;

        visit_neighbour_cells(cell, rows, cols, |neighbour| {
            handle_cell_value_at_closest_travel_target(
                1.0,
                cell,
                neighbour,
                &mut distance_to_target,
                &mut value_at_closest_target,
                travel_times,
                &mut mark,
                &mut border,
            );
        });

        visit_neighbour_diag_cells(cell, rows, cols, |neighbour| {
            handle_cell_value_at_closest_travel_target(
                sqrt2,
                cell,
                neighbour,
                &mut distance_to_target,
                &mut value_at_closest_target,
                travel_times,
                &mut mark,
                &mut border,
            );
        });
    }

    Ok(value_at_closest_target)
}

// computes the sum of the valueToSum that is within the distance via lowest travelTime
#[allow(clippy::too_many_arguments)]
fn compute_sum_le_time_distance<TResult, TValue, TTravel>(
    target_cell: Cell,
    travel_time: &impl Array<Pixel = TTravel>,
    max_travel_time: f32,
    unreachable: f32,
    value_to_sum: &impl Array<Pixel = TValue>,
    incl_adjacent: bool,
    distance_to_target: &mut impl Array<Pixel = f32>,
    mark: &mut impl Array<Pixel = u8>,
    border: &mut FiLo<Cell>,
    cells: &mut Vec<Cell>,
    adjacent_cells: &mut Vec<Cell>,
) -> TResult
where
    TValue: ArrayNum,
    TResult: ArrayNum,
    TTravel: ArrayNum,
{
    let mut sum = TResult::zero();

    let rows = mark.rows();
    let cols = mark.columns();

    let cell = target_cell;
    distance_to_target[cell] = 0.0;
    if !travel_time.cell_is_nodata(cell) {
        border.push_back(cell);
        mark[cell] = MARK_BORDER;
    } else {
        mark[cell] = MARK_DONE;
    }
    cells.push(cell);

    let sqrt2 = 2.0_f32.sqrt();
    while !border.is_empty() {
        let cur_cell = border.pop_head();
        assert_eq!(mark[cur_cell], MARK_BORDER);
        mark[cur_cell] = MARK_DONE;

        visit_neighbour_cells(cur_cell, rows, cols, |neighbour| {
            handle_sum_le_time_distance_cell(1.0, cur_cell, neighbour, distance_to_target, mark, travel_time, border, cells);
        });

        visit_neighbour_diag_cells(cur_cell, rows, cols, |neighbour| {
            handle_sum_le_time_distance_cell(sqrt2, cur_cell, neighbour, distance_to_target, mark, travel_time, border, cells);
        });
    }

    for &cell in cells.iter() {
        assert!(distance_to_target[cell] <= max_travel_time);
        if !value_to_sum.cell_is_nodata(cell) {
            let value: TResult = NumCast::from(value_to_sum[cell]).expect("Failed to cast value to TResult");
            sum += value;
        }
        assert_eq!(mark[cell], MARK_DONE);
        mark[cell] = MARK_TODO;
    }

    if incl_adjacent {
        assert!(adjacent_cells.is_empty());
        let mut handle_adjacent = |cell: Cell| {
            if cell.row >= 0
                && cell.row < rows.count()
                && cell.col >= 0
                && cell.col < cols.count()
                && distance_to_target[cell] > max_travel_time
                && mark[cell] == MARK_TODO
            {
                if !value_to_sum.cell_is_nodata(cell) {
                    let value: TResult = NumCast::from(value_to_sum[cell]).expect("Failed to cast value to TResult");
                    sum += value;
                }
                mark[cell] = MARK_DONE;
                adjacent_cells.push(cell);
            }
        };
        for cell in cells.iter() {
            handle_adjacent(cell.above());
            handle_adjacent(cell.below());
            handle_adjacent(cell.left());
            handle_adjacent(cell.right());
        }
    }

    for cell in cells.iter() {
        distance_to_target[*cell] = unreachable;
    }
    for cell in adjacent_cells.iter() {
        mark[*cell] = MARK_TODO;
    }

    cells.clear();
    adjacent_cells.clear();
    sum
}

pub fn sum_within_travel_distance<TResult, MaskRaster, ResistanceRaster, ValueRaster>(
    mask: &MaskRaster,
    resistance_map: &ResistanceRaster,
    value_map: &ValueRaster,
    max_resistance: f32,
    include_adjacent: bool,
) -> Result<impl Array<Pixel = TResult>>
where
    TResult: ArrayNum,
    MaskRaster: Array,
    ResistanceRaster: Array,
    ValueRaster: Array,
    ValueRaster::WithPixelType<TResult>: ArrayCopy<TResult, ValueRaster>,
    ResistanceRaster::WithPixelType<f32>: ArrayCopy<f32, ResistanceRaster>,
{
    if mask.size() != resistance_map.size() || mask.size() != value_map.size() {
        return Err(Error::InvalidArgument(
            "Mask, resistance, and value map dimensions should be the same".into(),
        ));
    }

    if max_resistance <= 0.0 {
        return Err(Error::InvalidArgument("max_resistance should be positive".into()));
    }

    validate_travel_costs(resistance_map)?;

    let rows = mask.rows();
    let cols = mask.columns();

    let mut result = ValueRaster::WithPixelType::<TResult>::new_with_dimensions_of(value_map, TResult::zero());
    let unreachable = f32::INFINITY;

    let mut distance_to_target = ResistanceRaster::WithPixelType::<f32>::new_with_dimensions_of(resistance_map, unreachable);
    let mut mark = DenseArray::<u8, MaskRaster::Metadata>::new_with_dimensions_of(mask, MARK_TODO);
    let mut border = FiLo::new(rows, cols);
    let mut cells = Vec::new();
    let mut adjacent_cells = Vec::new();

    for r in 0..rows.count() {
        for c in 0..cols.count() {
            let cell = Cell::from_row_col(r, c);
            if mask.cell_has_data(cell) && mask[cell] != MaskRaster::Pixel::zero() {
                result[cell] = compute_sum_le_time_distance::<TResult, _, _>(
                    cell,
                    resistance_map,
                    max_resistance,
                    unreachable,
                    value_map,
                    include_adjacent,
                    &mut distance_to_target,
                    &mut mark,
                    &mut border,
                    &mut cells,
                    &mut adjacent_cells,
                );
            }
        }
    }

    Ok(result)
}

pub fn sum_targets_within_travel_distance<TResult, TargetRaster, ResistanceRaster>(
    targets: &TargetRaster,
    resistance_map: &ResistanceRaster,
    max_resistance: f32,
) -> Result<impl Array<Pixel = TResult>>
where
    TResult: ArrayNum,
    TargetRaster: Array,
    ResistanceRaster: Array,
    TargetRaster::WithPixelType<TResult>: ArrayCopy<TResult, TargetRaster>,
    TargetRaster::WithPixelType<f32>: ArrayCopy<f32, TargetRaster>,
{
    if targets.size() != resistance_map.size() {
        return Err(Error::InvalidArgument(
            "Targets and resistance map dimensions should be the same".into(),
        ));
    }

    if max_resistance <= 0.0 {
        return Err(Error::InvalidArgument("maxResistance should be positive".into()));
    }

    validate_travel_costs(resistance_map)?;

    let rows = targets.rows();
    let cols = targets.columns();
    let unreachable = max_resistance + 1.0;
    let sqrt2 = 2.0_f32.sqrt();

    let mut result = TargetRaster::WithPixelType::<TResult>::new_with_dimensions_of(targets, TResult::zero());
    let mut distance_to_target = TargetRaster::WithPixelType::<f32>::new_with_dimensions_of(targets, unreachable);
    let mut mark = DenseArray::<u8, _>::new_with_dimensions_of(targets, MARK_TODO);
    let mut added = DenseArray::<u8, _>::new_with_dimensions_of(targets, 0);
    let mut border = FiLo::new(rows, cols);

    for r in 0..rows.count() {
        for c in 0..cols.count() {
            let cell = Cell::from_row_col(r, c);
            if targets.cell_is_nodata(cell) || targets[cell] == TargetRaster::Pixel::zero() {
                continue;
            }

            distance_to_target.fill(unreachable);
            mark.fill(MARK_TODO);
            added.fill(0);
            assert!(border.is_empty());

            distance_to_target[cell] = 0.0;
            if !resistance_map.cell_is_nodata(cell) {
                border.push_back(cell);
                mark[cell] = MARK_BORDER;
            } else {
                mark[cell] = MARK_DONE;
            }

            while !border.is_empty() {
                let cur_cell = border.pop_head();
                assert_eq!(mark[cur_cell], MARK_BORDER);
                mark[cur_cell] = MARK_DONE;
                if distance_to_target[cur_cell] <= max_resistance && added[cur_cell] == 0 {
                    // we can get here via different routes within the maxTravelTime.  But count only once.
                    result[cur_cell] += <TResult as NumCast>::from(targets[cell]).expect("Failed to cast target to TResult");
                    added[cur_cell] = 1;
                }

                visit_neighbour_cells(cur_cell, rows, cols, |neighbour| {
                    handle_time_cell(
                        1.0,
                        cur_cell,
                        neighbour,
                        &mut distance_to_target,
                        &mut mark,
                        resistance_map,
                        &mut border,
                    );
                });

                visit_neighbour_diag_cells(cur_cell, rows, cols, |neighbour| {
                    handle_time_cell(
                        sqrt2,
                        cur_cell,
                        neighbour,
                        &mut distance_to_target,
                        &mut mark,
                        resistance_map,
                        &mut border,
                    );
                });
            }
        }
    }

    Ok(result)
}

#[cfg(test)]
mod grid_tests {
    use super::*;
    use crate::{
        GeoTransform, RasterSize,
        array::{Columns, Rows},
    };
    use inf::allocate::aligned_vec_from_slice;

    fn target(projection: &str, transform: [f64; 6], data: &[u8]) -> DenseRaster<u8> {
        let size = RasterSize::with_rows_cols(Rows(2), Columns(2));
        let meta = GeoReference::new(projection, size, GeoTransform::new(transform), None, None);
        DenseRaster::new(meta, aligned_vec_from_slice(data)).unwrap()
    }

    #[test]
    fn rectangular_steps_and_cutoff() -> Result<()> {
        let raster = target("", [0., 10., 0., 0., 0., -30.], &[1, 0, 0, 0]);
        let expected = [0., 10., 30., 10f32.hypot(30.)];
        assert_eq!(distance(&raster).iter_values().collect::<Vec<_>>(), expected);
        assert_eq!(distances_up_to(&raster, 2.).value(2), Some(20.));
        let obstacles = DenseRaster::<u8>::filled_with(Some(0), raster.metadata().clone());
        for mode in [BarrierDiagonals::Include, BarrierDiagonals::Exclude] {
            let result = distance_with_obstacles(&raster, &obstacles, mode)?;
            assert_eq!(result.iter_values().collect::<Vec<_>>(), expected);
        }
        Ok(())
    }

    #[test]
    fn skew_distinguishes_diagonals() {
        let transform = [0., 3., 1., 0., 4., -2.];
        let left = distance(&target("", transform, &[1, 0, 0, 0]));
        let right = distance(&target("", transform, &[0, 1, 0, 0]));
        assert_eq!(left.value(1), Some(5.));
        assert_eq!(left.value(3), Some(4f32.hypot(2.)));
        assert_eq!(right.value(2), Some(2f32.hypot(6.)));
    }

    #[test]
    fn geographic_distances_stay_in_degrees() {
        let raster = target("EPSG:4326", [0., 0.25, 0., 0., 0., -0.5], &[1, 0, 0, 0]);
        assert_eq!(distance(&raster).value(2), Some(0.5));
    }
}

#[cfg(test)]
mod travel_tests {
    use super::*;
    use crate::{
        RasterSize,
        array::{Columns, Rows},
    };
    use inf::allocate::aligned_vec_from_slice;

    fn row<T: ArrayNum>(values: &[T]) -> DenseRaster<T> {
        let size = RasterSize::with_rows_cols(Rows(1), Columns(values.len() as i32));
        DenseRaster::new(GeoReference::without_spatial_reference(size, None), aligned_vec_from_slice(values)).unwrap()
    }

    #[test]
    fn invalid_costs_are_rejected_before_relaxation() {
        let targets = row(&[1u8, 0]);
        for bad in [-2.0, f64::INFINITY, f64::NEG_INFINITY, f64::MAX, -f64::MIN_POSITIVE] {
            let costs = row(&[1.0, bad]);
            assert!(matches!(travel_distance(&targets, &costs), Err(Error::InvalidArgument(_))));
            assert!(value_at_closest_travel_target::<u8, _, _, _>(&targets, &costs, &targets).is_err());
            assert!(sum_within_travel_distance::<u32, _, _, _>(&targets, &costs, &targets, 5.0, false).is_err());
            assert!(sum_targets_within_travel_distance::<u32, _, _>(&targets, &costs, 5.0).is_err());
        }
    }

    #[test]
    fn missing_cells_cannot_seed_or_pass_values() -> Result<()> {
        let targets = row(&[u8::MAX, 0, 1, 0, 1, 0]);
        let costs = row(&[0u8, 0, u8::MAX, 0, 1, 1]);
        let values = row(&[9u8, 0, 8, 0, u8::MAX, 0]);
        let result = value_at_closest_less_than_travel_target::<u8, _, _, _>(&targets, &costs, 10.0, &values)?;
        assert_eq!(result.iter_opt().collect::<Vec<_>>(), [None, Some(0), None, Some(0), None, Some(0)]);
        Ok(())
    }

    #[test]
    fn missing_cost_strip_blocks_even_large_budgets() -> Result<()> {
        let targets = row(&[1u8, 0, 0, 0]);
        let costs = row(&[0u8, 0, u8::MAX, 1]);
        let distance = travel_distance(&targets, &costs)?;
        assert_eq!(
            distance.iter_opt().collect::<Vec<_>>(),
            [Some(0.0), Some(0.0), None, Some(f32::INFINITY)]
        );
        let values = value_at_closest_travel_target::<u8, _, _, _>(&targets, &costs, &targets)?;
        assert_eq!(values.iter_opt().collect::<Vec<_>>(), [Some(1), Some(1), None, Some(0)]);
        let sums = sum_targets_within_travel_distance::<u32, _, _>(&targets, &costs, 500.0)?;
        assert_eq!(sums.value(3), Some(0));
        Ok(())
    }
}

#[cfg(test)]
#[generic_tests::define]
mod unspecialized_generictests {
    use approx::{RelativeEq, assert_abs_diff_eq, assert_relative_eq};
    use inf::allocate;

    use crate::{
        CellSize, Point, RasterSize,
        array::{Columns, Rows},
        testutils::NOD,
    };

    use super::*;

    #[test]
    fn distance<R: Array<Pixel = u8, Metadata = GeoReference, WithPixelType<u8> = R>>() -> Result<()>
    where
        R::WithPixelType<f32>: ArrayCopy<f32, R::WithPixelType<u8>>,
    {
        let meta = GeoReference::with_bottom_left_origin(
            "",
            RasterSize::with_rows_cols(Rows(5), Columns(10)),
            Point::new(0.0, 0.0),
            CellSize::square(100.0),
            Some(NOD),
        );

        #[rustfmt::skip]
        let raster = R::WithPixelType::<u8>::new(
            meta.clone(),
            allocate::aligned_vec_from_slice(&[
                0, 0, 0, 0, 0, 0, 0, 0, 0, 0,
                0, 0, 0, 0, 0, 0, 0, 0, 0, 0,
                1, 2, 0, 0, 0, 0, 0, 0, 0, 0,
                3, 0, 0, 1, 0, 0, 0, 0, 0, 0,
                0, 0, 0, 0, 0, 0, 0, 0, 0, 0,
            ]),
        )?;

        #[rustfmt::skip]
        let expected = R::WithPixelType::<f32>::new(
            meta,
            allocate::aligned_vec_from_slice(&[
                200.0, 200.000, 241.421, 282.843, 341.421, 382.843, 424.264, 524.264, 624.264, 724.264,
                100.0, 100.000, 141.421, 200.000, 241.421, 282.843, 382.843, 482.843, 582.843, 682.843,
                  0.0,   0.000, 100.000, 100.000, 141.421, 241.421, 341.421, 441.421, 541.421, 641.421,
                  0.0, 100.000, 100.000,   0.000, 100.000, 200.000, 300.000, 400.000, 500.000, 600.000,
                100.0, 141.421, 141.421, 100.000, 141.421, 241.421, 341.421, 441.421, 541.421, 641.421,
            ])
        )?;

        assert_abs_diff_eq!(expected, &super::distance(&raster), epsilon = 0.001);

        Ok(())
    }

    #[test]
    fn distance_all_ones<R>() -> Result<()>
    where
        R: Array<Pixel = u8, Metadata = GeoReference, WithPixelType<u8> = R>,
        R::WithPixelType<f32>: ArrayCopy<f32, R::WithPixelType<u8>>,
    {
        let meta = GeoReference::with_bottom_left_origin(
            "",
            RasterSize::with_rows_cols(Rows(5), Columns(10)),
            Point::new(0.0, 0.0),
            CellSize::square(100.0),
            Some(NOD),
        );

        #[rustfmt::skip]
        let raster = R::WithPixelType::<u8>::new(
            meta.clone(),
            allocate::aligned_vec_from_slice(&[
                1, 1, 1, 1, 1, 1, 1, 1, 1, 1,
                1, 1, 1, 1, 1, 1, 1, 1, 1, 1,
                1, 1, 1, 1, 1, 1, 1, 1, 1, 1,
                1, 1, 1, 1, 1, 1, 1, 1, 1, 1,
                1, 1, 1, 1, 1, 1, 1, 1, 1, 1,
            ]),
        )?;

        #[rustfmt::skip]
        let expected = R::WithPixelType::<f32>::new(
            meta,
            allocate::aligned_vec_from_slice(&[
                0.0, 0.0, 0.0, 0.0, 0.0, 0.0, 0.0, 0.0, 0.0, 0.0,
                0.0, 0.0, 0.0, 0.0, 0.0, 0.0, 0.0, 0.0, 0.0, 0.0,
                0.0, 0.0, 0.0, 0.0, 0.0, 0.0, 0.0, 0.0, 0.0, 0.0,
                0.0, 0.0, 0.0, 0.0, 0.0, 0.0, 0.0, 0.0, 0.0, 0.0,
                0.0, 0.0, 0.0, 0.0, 0.0, 0.0, 0.0, 0.0, 0.0, 0.0,
            ])
        )?;

        assert_abs_diff_eq!(expected, &super::distance(&raster));

        Ok(())
    }

    #[test]
    fn distance_with_obstacles<R>() -> Result<()>
    where
        R: Array<Pixel = u8, Metadata = GeoReference, WithPixelType<u8> = R>,
        R::WithPixelType<f32>: ArrayCopy<f32, R::WithPixelType<u8>> + RelativeEq,
    {
        let meta = GeoReference::with_bottom_left_origin(
            "",
            RasterSize::with_rows_cols(Rows(5), Columns(10)),
            Point::new(0.0, 0.0),
            CellSize::square(100.0),
            Some(NOD),
        );

        #[rustfmt::skip]
        let targets = R::WithPixelType::<u8>::new(
            meta.clone(),
            allocate::aligned_vec_from_slice(&[
                0, 0, 0, 0, 0, 0, 0, 0, 0, 0,
                0, 0, 0, 0, 0, 0, 0, 0, 0, 0,
                1, 2, 0, 0, 0, 0, 0, 0, 0, 0,
                3, 0, 0, 1, 0, 0, 0, 0, 0, 0,
                0, 0, 0, 0, 0, 0, 0, 0, 0, 0,
            ]),
        )?;

        #[rustfmt::skip]
        let barrier = R::WithPixelType::<u8>::new(
            meta.clone(),
            allocate::aligned_vec_from_slice(&[
                0, 0, 0, 0, 0, 0, 1, 0, 0, 0,
                1, 1, 1, 0, 0, 0, 1, 0, 0, 0,
                0, 0, 0, 0, 0, 0, 1, 0, 0, 0,
                0, 0, 0, 1, 0, 0, 1, 0, 0, 0,
                0, 0, 0, 0, 0, 0, 0, 0, 0, 0,
            ]),
        )?;

        const INF: f32 = f32::INFINITY;

        #[rustfmt::skip]
        let expected = R::WithPixelType::<f32>::new(
            meta,
            allocate::aligned_vec_from_slice(&[
                541.421, 441.421, 341.421, 300.0, 341.421, 382.843,     INF, 782.843, 824.264, 865.685,
                    INF,     INF,     INF, 200.0, 241.421, 282.843,     INF, 682.843, 724.264, 765.685,
                    0.0,     0.0, 100.000, 100.0, 141.421, 241.421,     INF, 582.843, 624.264, 724.264,
                    0.0,   100.0, 100.000,   0.0, 100.000, 200.000,     INF, 482.843, 582.843, 682.843,
                  100.0, 141.421, 141.421, 100.0, 141.421, 241.421, 341.421, 441.421, 541.421, 641.421,
            ])
        )?;

        assert_relative_eq!(
            expected,
            &super::distance_with_obstacles(&targets, &barrier, BarrierDiagonals::Exclude)?,
            epsilon = 0.001
        );

        Ok(())
    }

    #[test]
    fn distance_with_obstacles_only_diagonal_path<R>() -> Result<()>
    where
        R: Array<Pixel = u8, Metadata = GeoReference, WithPixelType<u8> = R>,
        R::WithPixelType<f32>: ArrayCopy<f32, R::WithPixelType<u8>> + RelativeEq,
    {
        let meta = GeoReference::with_bottom_left_origin(
            "",
            RasterSize::with_rows_cols(Rows(5), Columns(10)),
            Point::new(0.0, 0.0),
            CellSize::square(100.0),
            Some(NOD),
        );

        #[rustfmt::skip]
        let targets = R::WithPixelType::<u8>::new(
            meta.clone(),
            allocate::aligned_vec_from_slice(&[
                0, 0, 0, 0, 0, 0, 0, 0, 0, 0,
                0, 0, 0, 0, 0, 0, 0, 0, 0, 0,
                0, 0, 0, 0, 0, 0, 0, 0, 0, 0,
                0, 0, 0, 0, 1, 1, 0, 0, 0, 0,
                0, 0, 0, 0, 1, 1, 0, 0, 0, 0,
            ]),
        )?;

        #[rustfmt::skip]
        let barrier = R::WithPixelType::<u8>::new(
            meta.clone(),
            allocate::aligned_vec_from_slice(&[
                0, 1, 1, 1, 1, 1, 1, 1, 1, 0,
                1, 0, 1, 1, 1, 1, 1, 1, 0, 1,
                1, 1, 0, 1, 1, 1, 1, 0, 1, 1,
                1, 1, 1, 0, 1, 1, 0, 1, 1, 1,
                1, 1, 1, 1, 0, 0, 1, 1, 1, 1,
            ]),
        )?;

        const INF: f32 = f32::INFINITY;

        {
            // Allow diagonals
            #[rustfmt::skip]
            let expected = R::WithPixelType::<f32>::new(
                meta.clone(),
                allocate::aligned_vec_from_slice(&[
                  524.26401,       INF,       INF,   INF, INF, INF,   INF,       INF,       INF,  524.2641,
                        INF, 382.84273,       INF,   INF, INF, INF,   INF,       INF, 382.84273,       INF,
                        INF,       INF, 241.42136,   INF, INF, INF,   INF, 241.42137,       INF,       INF,
                        INF,       INF,       INF, 100.0, 0.0, 0.0, 100.0,       INF,       INF,       INF,
                        INF,       INF,       INF,   INF, 0.0, 0.0,   INF,       INF,       INF,       INF,
                ])
            )?;

            assert_relative_eq!(
                expected,
                &super::distance_with_obstacles(&targets, &barrier, BarrierDiagonals::Include)?,
                epsilon = 0.0001
            );
        }

        {
            // Don't allow diagonals
            #[rustfmt::skip]
            let expected = R::WithPixelType::<f32>::new(
                meta.clone(),
                allocate::aligned_vec_from_slice(&[
                    INF, INF, INF,   INF, INF, INF,   INF, INF, INF, INF,
                    INF, INF, INF,   INF, INF, INF,   INF, INF, INF, INF,
                    INF, INF, INF,   INF, INF, INF,   INF, INF, INF, INF,
                    INF, INF, INF, 100.0, 0.0, 0.0, 100.0, INF, INF, INF,
                    INF, INF, INF,   INF, 0.0, 0.0,   INF, INF, INF, INF,
                ])
            )?;

            assert_relative_eq!(
                expected,
                &super::distance_with_obstacles(&targets, &barrier, BarrierDiagonals::Exclude)?,
                epsilon = 0.0001
            );
        }

        Ok(())
    }

    #[test]
    fn distance_with_obstacles_only_diagonal_barrier<R>() -> Result<()>
    where
        R: Array<Pixel = u8, Metadata = GeoReference, WithPixelType<u8> = R>,
        R::WithPixelType<f32>: ArrayCopy<f32, R::WithPixelType<u8>> + RelativeEq,
    {
        let meta = GeoReference::with_bottom_left_origin(
            "",
            RasterSize::with_rows_cols(Rows(5), Columns(10)),
            Point::new(0.0, 0.0),
            CellSize::square(100.0),
            Some(NOD),
        );

        #[rustfmt::skip]
        let targets = R::WithPixelType::<u8>::new(
            meta.clone(),
            allocate::aligned_vec_from_slice(&[
                0, 0, 0, 0, 0, 0, 0, 0, 0, 0,
                0, 0, 0, 0, 0, 0, 0, 0, 0, 0,
                0, 0, 0, 0, 0, 0, 0, 0, 0, 0,
                0, 0, 0, 0, 0, 0, 0, 0, 0, 0,
                0, 0, 0, 0, 1, 1, 0, 0, 0, 0,
            ]),
        )?;

        #[rustfmt::skip]
        let barrier = R::WithPixelType::<u8>::new(
            meta.clone(),
            allocate::aligned_vec_from_slice(&[
                1, 0, 0, 0, 0, 0, 0, 0, 0, 1,
                0, 1, 0, 0, 0, 0, 0, 0, 1, 0,
                0, 0, 1, 0, 0, 0, 0, 1, 0, 0,
                0, 0, 0, 1, 0, 0, 1, 0, 0, 0,
                0, 0, 0, 1, 0, 0, 1, 0, 0, 0,
            ]),
        )?;

        const INF: f32 = f32::INFINITY;

        {
            // Allow diagonals
            #[rustfmt::skip]
            let expected = R::WithPixelType::<f32>::new(
                meta.clone(),
                allocate::aligned_vec_from_slice(&[
                        INF, 524.264, 482.843, 441.421, 400.0, 400.0, 441.421, 482.843, 524.264,     INF,
                    665.685,     INF, 382.843, 341.421, 300.0, 300.0, 341.421, 382.843,     INF, 665.685,
                    624.264, 524.264,     INF, 241.421, 200.0, 200.0, 241.421,     INF, 524.264, 624.264,
                    582.843, 482.843, 382.843,     INF, 100.0, 100.0,     INF, 382.843, 482.843, 582.843,
                    624.264, 524.264, 482.843,     INF,   0.0,   0.0,     INF, 482.843, 524.264, 624.264,
                ])
            )?;

            assert_relative_eq!(
                expected,
                &super::distance_with_obstacles(&targets, &barrier, BarrierDiagonals::Include)?,
                epsilon = 0.001
            );
        }

        {
            // Don't allow diagonals
            #[rustfmt::skip]
            let expected = R::WithPixelType::<f32>::new(
                meta.clone(),
                allocate::aligned_vec_from_slice(&[
                    INF, 524.264, 482.843, 441.421, 400.0, 400.0, 441.421, 482.843, 524.264, INF,
                    INF,     INF, 382.843, 341.421, 300.0, 300.0, 341.421, 382.843,     INF, INF,
                    INF,     INF,     INF, 241.421, 200.0, 200.0, 241.421,     INF,     INF, INF,
                    INF,     INF,     INF,     INF, 100.0, 100.0,     INF,     INF,     INF, INF,
                    INF,     INF,     INF,     INF,   0.0,   0.0,     INF,     INF,     INF, INF,
                ])
            )?;

            assert_relative_eq!(
                expected,
                &super::distance_with_obstacles(&targets, &barrier, BarrierDiagonals::Exclude)?,
                epsilon = 0.001
            );
        }

        Ok(())
    }

    #[instantiate_tests(<DenseRaster<u8>>)]
    mod denseraster {}
}
