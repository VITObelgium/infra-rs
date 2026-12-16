use fearless_simd::Simd;

use crate::{
    Error, Result,
    color::{self, Color, ColorSimd},
};
use std::str::FromStr;

#[cfg(feature = "serde")]
use crate::bigarray::BigArray;

#[derive(Clone, Copy, Debug, PartialEq, Eq, Default)]
#[cfg_attr(target_arch = "wasm32", derive(tsify::Tsify), tsify(from_wasm_abi))]
#[cfg_attr(any(feature = "serde", target_arch = "wasm32"), derive(serde::Serialize, serde::Deserialize))]
pub enum ColorMapDirection {
    #[cfg_attr(target_arch = "wasm32", tsify(from_wasm_abi))]
    #[default]
    Regular,
    Reversed,
}

struct ColorDictEntry {
    pub x: f64,
    pub y0: f64,
    pub y1: f64,
}

struct ColorDict {
    pub red: Vec<ColorDictEntry>,
    pub green: Vec<ColorDictEntry>,
    pub blue: Vec<ColorDictEntry>,
}

struct ColorMapper {
    pub red: fn(f64) -> u8,
    pub green: fn(f64) -> u8,
    pub blue: fn(f64) -> u8,
}

struct ColorInfo {
    pub start: f64,
    pub color: Color,
}

impl ColorInfo {
    pub const fn new(start: f64, color: Color) -> ColorInfo {
        ColorInfo { start, color }
    }
}

#[derive(Clone, Debug)]
pub struct ProcessedColorMap<const N: usize = 256> {
    cmap: [Color; N],
}

#[cfg(feature = "serde")]
struct BigArrayColor<const N: usize>([Color; N]);

#[cfg(feature = "serde")]
impl<const N: usize> serde::Serialize for BigArrayColor<N>
where
    [Color; N]: BigArray<'static>,
{
    fn serialize<S>(&self, serializer: S) -> std::result::Result<S::Ok, S::Error>
    where
        S: serde::Serializer,
    {
        <[Color; N] as BigArray<'static>>::serialize(&self.0, serializer)
    }
}

#[cfg(feature = "serde")]
impl<'de, const N: usize> serde::Deserialize<'de> for BigArrayColor<N>
where
    [Color; N]: BigArray<'de>,
{
    fn deserialize<D>(deserializer: D) -> std::result::Result<Self, D::Error>
    where
        D: serde::Deserializer<'de>,
    {
        <[Color; N] as BigArray<'de>>::deserialize(deserializer).map(Self)
    }
}

#[cfg(feature = "serde")]
impl<const N: usize> serde::Serialize for ProcessedColorMap<N>
where
    [Color; N]: BigArray<'static>,
{
    fn serialize<S>(&self, serializer: S) -> std::result::Result<S::Ok, S::Error>
    where
        S: serde::Serializer,
    {
        use serde::ser::SerializeStruct;

        let mut s = serializer.serialize_struct("ProcessedColorMap", 1)?;
        s.serialize_field("cmap", &BigArrayColor::<N>(self.cmap))?;
        s.end()
    }
}

#[cfg(feature = "serde")]
impl<'de, const N: usize> serde::Deserialize<'de> for ProcessedColorMap<N>
where
    [Color; N]: BigArray<'de>,
{
    fn deserialize<D>(deserializer: D) -> std::result::Result<Self, D::Error>
    where
        D: serde::Deserializer<'de>,
    {
        use serde::de::{self, MapAccess, SeqAccess, Visitor};

        #[derive(serde::Deserialize)]
        #[serde(field_identifier, rename_all = "lowercase")]
        enum Field {
            Cmap,
        }

        struct ProcessedColorMapVisitor<const N: usize>;

        impl<'de, const N: usize> Visitor<'de> for ProcessedColorMapVisitor<N>
        where
            [Color; N]: BigArray<'de>,
        {
            type Value = ProcessedColorMap<N>;

            fn expecting(&self, formatter: &mut std::fmt::Formatter) -> std::fmt::Result {
                formatter.write_str("struct ProcessedColorMap")
            }

            fn visit_seq<A>(self, mut seq: A) -> std::result::Result<Self::Value, A::Error>
            where
                A: SeqAccess<'de>,
            {
                let cmap: BigArrayColor<N> = seq.next_element()?.ok_or_else(|| de::Error::invalid_length(0, &self))?;
                Ok(ProcessedColorMap { cmap: cmap.0 })
            }

            fn visit_map<A>(self, mut map: A) -> std::result::Result<Self::Value, A::Error>
            where
                A: MapAccess<'de>,
            {
                let mut cmap: Option<BigArrayColor<N>> = None;
                while let Some(key) = map.next_key()? {
                    match key {
                        Field::Cmap => {
                            if cmap.is_some() {
                                return Err(de::Error::duplicate_field("cmap"));
                            }
                            cmap = Some(map.next_value()?);
                        }
                    }
                }

                let cmap = cmap.ok_or_else(|| de::Error::missing_field("cmap"))?;
                Ok(ProcessedColorMap { cmap: cmap.0 })
            }
        }

        const FIELDS: &[&str] = &["cmap"];
        deserializer.deserialize_struct("ProcessedColorMap", FIELDS, ProcessedColorMapVisitor::<N>)
    }
}

impl<const N: usize> Default for ProcessedColorMap<N> {
    fn default() -> ProcessedColorMap<N> {
        ProcessedColorMap {
            cmap: [Color::default(); N],
        }
    }
}

#[derive(Debug, Clone, Copy, PartialEq, strum::EnumString, strum::Display)]
#[strum(serialize_all = "lowercase")]
#[cfg_attr(target_arch = "wasm32", derive(tsify::Tsify), tsify(from_wasm_abi))]
#[cfg_attr(feature = "specta", derive(specta::Type))]
#[cfg_attr(any(feature = "serde", target_arch = "wasm32"), derive(serde::Serialize, serde::Deserialize))]
pub enum ColorMapPreset {
    Bone,
    Cool,
    Copper,
    Gray,
    Hot,
    Hsv,
    Pink,
    Jet,
    Spring,
    Summer,
    Autumn,
    Winter,
    Wistia,
    NipySpectral,
    GistEarth,
    GistNcar,
    GistStern,
    Terrain,
    Rainbow,
    Blues,
    BrBg,
    BuGn,
    BuPu,
    GnBu,
    Greens,
    Greys,
    Oranges,
    OrRd,
    PiYg,
    PrGn,
    PuBu,
    PuBuGn,
    PuOr,
    PuRd,
    Purples,
    RdBu,
    RdGy,
    RdPu,
    RdYlBu,
    RdYlGn,
    Reds,
    Spectral,
    YlGn,
    YlGnBu,
    YlOrBr,
    YlOrRd,
    Turbo,
    Viridis,
    Plasma,
    Inferno,
    Magma,
    Cividis,
    Accent,
    Dark2,
    Paired,
    Pastel1,
    Pastel2,
    Set1,
    Set2,
    Set3,
    Tab10,
    Tab20,
    Tab20B,
    Tab20C,
    Binary,
}

pub enum ColorMap {
    Named(String),
    Preset(ColorMapPreset, ColorMapDirection),
    ColorList(Vec<Color>),
}

impl ColorMap {
    pub fn name(&self) -> String {
        match self {
            ColorMap::Named(name) => name.clone(),
            ColorMap::Preset(preset, direction) => match direction {
                ColorMapDirection::Regular => format!("{preset}"),
                ColorMapDirection::Reversed => format!("{preset}_r"),
            },
            ColorMap::ColorList(_) => "Custom".to_string(),
        }
    }
}

impl<const N: usize> ProcessedColorMap<N> {
    #[inline(always)]
    fn assert_n_gt_1() {
        const { assert!(N > 1, "ProcessedColorMap requires N > 1") }
    }

    fn new(cdict: &ColorDict, direction: ColorMapDirection) -> ProcessedColorMap<N> {
        Self::assert_n_gt_1();

        let map_value = |index: usize| -> Color {
            let value = index as f64 / (N - 1) as f64;
            Color::rgb(
                ProcessedColorMap::<N>::process_band(value, &cdict.red),
                ProcessedColorMap::<N>::process_band(value, &cdict.green),
                ProcessedColorMap::<N>::process_band(value, &cdict.blue),
            )
        };

        let mut cmap = [Color::default(); N];
        let mut index = 0;
        match direction {
            ColorMapDirection::Regular => {
                for iter in cmap.iter_mut() {
                    *iter = map_value(index);
                    index += 1;
                }
            }
            ColorMapDirection::Reversed => {
                for iter in cmap.iter_mut().rev() {
                    *iter = map_value(index);
                    index += 1;
                }
            }
        }

        ProcessedColorMap { cmap }
    }

    pub fn from_color_list(clist: &[Color], direction: ColorMapDirection) -> ProcessedColorMap<N> {
        let cdict = color_list_to_dict(clist);
        ProcessedColorMap::<N>::new(&cdict, direction)
    }

    fn from_color_info_list(clist: &[ColorInfo], direction: ColorMapDirection) -> ProcessedColorMap<N> {
        let cdict = colorinfo_list_to_dict(clist);
        ProcessedColorMap::<N>::new(&cdict, direction)
    }

    pub fn from_color_array(mut cmap: [Color; N], direction: ColorMapDirection) -> ProcessedColorMap<N> {
        Self::assert_n_gt_1();

        if direction == ColorMapDirection::Reversed {
            cmap.reverse();
        }

        ProcessedColorMap { cmap }
    }

    fn from_color_mapper(cmap: &ColorMapper, direction: ColorMapDirection) -> ProcessedColorMap<N> {
        Self::assert_n_gt_1();

        let mut cmap_values = [Color::default(); N];
        for (i, cmap_value) in cmap_values.iter_mut().enumerate() {
            let map_val = i as f64 / (N - 1) as f64;
            *cmap_value = Color::rgb((cmap.red)(map_val), (cmap.green)(map_val), (cmap.blue)(map_val));
        }

        if direction == ColorMapDirection::Reversed {
            cmap_values.reverse();
        }

        ProcessedColorMap { cmap: cmap_values }
    }

    pub fn qualitative(clist: &[Color]) -> ProcessedColorMap<N> {
        Self::assert_n_gt_1();

        let mut cmap = [Color::default(); N];
        for (i, color) in cmap.iter_mut().enumerate() {
            let index = (i as f64 / (N - 1) as f64 * (clist.len() - 1) as f64) as usize;
            *color = clist[index];
        }

        ProcessedColorMap { cmap }
    }

    pub fn create(cmap: &ColorMap) -> Result<ProcessedColorMap<N>> {
        match cmap {
            ColorMap::Named(name) => ProcessedColorMap::<N>::create_by_name(name),
            ColorMap::Preset(preset, direction) => Ok(ProcessedColorMap::<N>::create_for_preset(*preset, *direction)),
            ColorMap::ColorList(clist) => {
                if clist.len() < 2 {
                    return Err(Error::InvalidArgument("Color list must contain at least 2 colors".to_string()));
                }
                Ok(ProcessedColorMap::<N>::from_color_list(clist, ColorMapDirection::Regular))
            }
        }
    }

    pub fn create_for_preset(preset: ColorMapPreset, direction: ColorMapDirection) -> ProcessedColorMap<N> {
        match preset {
            ColorMapPreset::Bone => ProcessedColorMap::<N>::new(&cmap::bone(), direction),
            ColorMapPreset::Cool => ProcessedColorMap::<N>::new(&cmap::cool(), direction),
            ColorMapPreset::Copper => ProcessedColorMap::<N>::new(&cmap::copper(), direction),
            ColorMapPreset::Gray => ProcessedColorMap::<N>::new(&cmap::gray(), direction),
            ColorMapPreset::Hot => ProcessedColorMap::<N>::new(&cmap::hot(), direction),
            ColorMapPreset::Hsv => ProcessedColorMap::<N>::new(&cmap::hsv(), direction),
            ColorMapPreset::Pink => ProcessedColorMap::<N>::new(&cmap::pink(), direction),
            ColorMapPreset::Jet => ProcessedColorMap::<N>::new(&cmap::jet(), direction),
            ColorMapPreset::Spring => ProcessedColorMap::<N>::new(&cmap::spring(), direction),
            ColorMapPreset::Summer => ProcessedColorMap::<N>::new(&cmap::summer(), direction),
            ColorMapPreset::Autumn => ProcessedColorMap::<N>::new(&cmap::autumn(), direction),
            ColorMapPreset::Winter => ProcessedColorMap::<N>::new(&cmap::winter(), direction),
            ColorMapPreset::Wistia => ProcessedColorMap::<N>::new(&cmap::wistia(), direction),
            ColorMapPreset::Binary => ProcessedColorMap::<N>::new(&cmap::binary(), direction),
            ColorMapPreset::NipySpectral => ProcessedColorMap::<N>::new(&cmap::nipy_spectral(), direction),
            ColorMapPreset::GistEarth => ProcessedColorMap::<N>::new(&cmap::gist_earth(), direction),
            ColorMapPreset::GistNcar => ProcessedColorMap::<N>::new(&cmap::gist_ncar(), direction),
            ColorMapPreset::GistStern => ProcessedColorMap::<N>::new(&cmap::gist_stern(), direction),
            ColorMapPreset::Terrain => ProcessedColorMap::<N>::from_color_info_list(&cmap::TERRAIN, direction),
            ColorMapPreset::Rainbow => ProcessedColorMap::<N>::from_color_mapper(&cmap::RAINBOW, direction),
            ColorMapPreset::Blues => ProcessedColorMap::<N>::from_color_list(&cmap::BLUES, direction),
            ColorMapPreset::BrBg => ProcessedColorMap::<N>::from_color_list(&cmap::BR_BG, direction),
            ColorMapPreset::BuGn => ProcessedColorMap::<N>::from_color_list(&cmap::BU_GN, direction),
            ColorMapPreset::BuPu => ProcessedColorMap::<N>::from_color_list(&cmap::BU_PU, direction),
            ColorMapPreset::GnBu => ProcessedColorMap::<N>::from_color_list(&cmap::GN_BU, direction),
            ColorMapPreset::Greens => ProcessedColorMap::<N>::from_color_list(&cmap::GREENS, direction),
            ColorMapPreset::Greys => ProcessedColorMap::<N>::from_color_list(&cmap::GREYS, direction),
            ColorMapPreset::Oranges => ProcessedColorMap::<N>::from_color_list(&cmap::ORANGES, direction),
            ColorMapPreset::OrRd => ProcessedColorMap::<N>::from_color_list(&cmap::OR_RD, direction),
            ColorMapPreset::PiYg => ProcessedColorMap::<N>::from_color_list(&cmap::PI_YG, direction),
            ColorMapPreset::PrGn => ProcessedColorMap::<N>::from_color_list(&cmap::PR_GN, direction),
            ColorMapPreset::PuBu => ProcessedColorMap::<N>::from_color_list(&cmap::PU_BU, direction),
            ColorMapPreset::PuBuGn => ProcessedColorMap::<N>::from_color_list(&cmap::PU_BU_GN, direction),
            ColorMapPreset::PuOr => ProcessedColorMap::<N>::from_color_list(&cmap::PU_OR, direction),
            ColorMapPreset::PuRd => ProcessedColorMap::<N>::from_color_list(&cmap::PU_RD, direction),
            ColorMapPreset::Purples => ProcessedColorMap::<N>::from_color_list(&cmap::PURPLES, direction),
            ColorMapPreset::RdBu => ProcessedColorMap::<N>::from_color_list(&cmap::RD_BU, direction),
            ColorMapPreset::RdGy => ProcessedColorMap::<N>::from_color_list(&cmap::RD_GY, direction),
            ColorMapPreset::RdPu => ProcessedColorMap::<N>::from_color_list(&cmap::RD_PU, direction),
            ColorMapPreset::RdYlBu => ProcessedColorMap::<N>::from_color_list(&cmap::RD_YL_BU, direction),
            ColorMapPreset::RdYlGn => ProcessedColorMap::<N>::from_color_list(&cmap::RD_YL_GN, direction),
            ColorMapPreset::Reds => ProcessedColorMap::<N>::from_color_list(&cmap::REDS, direction),
            ColorMapPreset::Spectral => ProcessedColorMap::<N>::from_color_list(&cmap::SPECTRAL, direction),
            ColorMapPreset::YlGn => ProcessedColorMap::<N>::from_color_list(&cmap::YL_GN, direction),
            ColorMapPreset::YlGnBu => ProcessedColorMap::<N>::from_color_list(&cmap::YL_GN_BU, direction),
            ColorMapPreset::YlOrBr => ProcessedColorMap::<N>::from_color_list(&cmap::YL_OR_BR, direction),
            ColorMapPreset::YlOrRd => ProcessedColorMap::<N>::from_color_list(&cmap::YL_OR_RD, direction),
            ColorMapPreset::Turbo => ProcessedColorMap::<N>::from_color_list(&cmap::TURBO, direction),
            ColorMapPreset::Viridis => ProcessedColorMap::<N>::from_color_list(&cmap::VIRIDIS, direction),
            ColorMapPreset::Plasma => ProcessedColorMap::<N>::from_color_list(&cmap::PLASMA, direction),
            ColorMapPreset::Inferno => ProcessedColorMap::<N>::from_color_list(&cmap::INFERNO, direction),
            ColorMapPreset::Magma => ProcessedColorMap::<N>::from_color_list(&cmap::MAGMA, direction),
            ColorMapPreset::Cividis => ProcessedColorMap::<N>::from_color_list(&cmap::CIVIDIS, direction),
            ColorMapPreset::Accent => ProcessedColorMap::<N>::from_color_list(&cmap::ACCENT, direction),
            ColorMapPreset::Dark2 => ProcessedColorMap::<N>::from_color_list(&cmap::DARK2, direction),
            ColorMapPreset::Paired => ProcessedColorMap::<N>::from_color_list(&cmap::PAIRED, direction),
            ColorMapPreset::Pastel1 => ProcessedColorMap::<N>::from_color_list(&cmap::PASTEL1, direction),
            ColorMapPreset::Pastel2 => ProcessedColorMap::<N>::from_color_list(&cmap::PASTEL2, direction),
            ColorMapPreset::Set1 => ProcessedColorMap::<N>::from_color_list(&cmap::SET1, direction),
            ColorMapPreset::Set2 => ProcessedColorMap::<N>::from_color_list(&cmap::SET2, direction),
            ColorMapPreset::Set3 => ProcessedColorMap::<N>::from_color_list(&cmap::SET3, direction),
            ColorMapPreset::Tab10 => ProcessedColorMap::<N>::from_color_list(&cmap::TAB10, direction),
            ColorMapPreset::Tab20 => ProcessedColorMap::<N>::from_color_list(&cmap::TAB20, direction),
            ColorMapPreset::Tab20B => ProcessedColorMap::<N>::from_color_list(&cmap::TAB20B, direction),
            ColorMapPreset::Tab20C => ProcessedColorMap::<N>::from_color_list(&cmap::TAB20C, direction),
        }
    }

    pub fn create_by_name(name: &str) -> Result<ProcessedColorMap<N>> {
        let mut direction = ColorMapDirection::Regular;
        let mut lowername = name.to_lowercase();
        if lowername.ends_with("_r") {
            direction = ColorMapDirection::Reversed;
            lowername.truncate(lowername.len() - 2);
        }

        if let Ok(preset) = ColorMapPreset::from_str(&lowername) {
            Ok(ProcessedColorMap::<N>::create_for_preset(preset, direction))
        } else {
            Err(Error::InvalidArgument(format!("Unsupported color map name: {name}")))
        }
    }

    #[inline]
    pub fn get_color(&self, value: f32) -> Color {
        Self::assert_n_gt_1();

        if !(0.0..=1.0).contains(&value) {
            return color::TRANSPARENT;
        }

        self.cmap[(value * (N - 1) as f32).round() as usize]
    }

    #[inline(always)]
    pub fn get_color_simd<S: Simd>(&self, simd: S, value: S::f32s) -> S::u32s {
        use fearless_simd::*;

        Self::assert_n_gt_1();

        let cmap: &[u32] = bytemuck::cast_slice(&self.cmap);
        let scale = (cmap.len() - 1) as f32;
        let last = cmap.len() - 1;

        // Values outside [0, 1] (including NaN) are not mappable and become transparent.
        let mappable = value.simd_ge(0.0f32) & value.simd_le(1.0f32);
        // Saturating conversion: negative values and NaN map to 0.
        let indices: S::u32s = (value * scale + 0.5f32).floor().to_int_precise();

        let gathered = S::u32s::from_fn(simd, |i| cmap[(indices[i] as usize).min(last)]);
        let transparent = color::TRANSPARENT.splat(simd);
        mappable.select(gathered, transparent)
    }

    pub fn get_color_by_value(&self, value: u8) -> Color {
        Self::assert_n_gt_1();

        self.cmap[(value as usize).min(N - 1)]
    }

    pub fn apply_opacity_fade_in(&mut self, fade_stop: f64) {
        let end_index = (self.cmap.len() as f64 * fade_stop) as usize;
        let transparency_increment = 1.0 / end_index as f64;
        let mut alpha = 0.0;
        for i in 0..end_index {
            self.cmap[i].a = (alpha * 255.0) as u8;
            alpha += transparency_increment;
        }
    }

    pub fn apply_opacity_fade_out(&mut self, fade_start: f64) {
        let start_index = (self.cmap.len() as f64 * fade_start) as usize;
        let transparency_increment = 1.0 / start_index as f64;
        let mut alpha = 1.0;
        for i in start_index..self.cmap.len() {
            self.cmap[i].a = (alpha * 255.0) as u8;
            alpha -= transparency_increment;
        }
    }

    fn process_band(value: f64, dict: &[ColorDictEntry]) -> u8 {
        assert!(dict.len() >= 2);

        for i in 0..dict.len() - 1 {
            if value >= dict[i].x && value < dict[i + 1].x {
                return remap(dict[i].x, dict[i + 1].x, dict[i].y1, dict[i + 1].y0, value);
            }
        }

        if let Some(entry) = dict.last()
            && entry.x == value
        {
            let i = dict.len() - 2;
            return remap(dict[i].x, dict[i + 1].x, dict[i].y1, dict[i + 1].y0, value);
        }

        0
    }
}

fn color_list_to_dict(clist: &[Color]) -> ColorDict {
    assert!(clist.len() > 1);

    let mut cdict = ColorDict {
        red: Vec::with_capacity(clist.len()),
        green: Vec::with_capacity(clist.len()),
        blue: Vec::with_capacity(clist.len()),
    };
    let band_width = 1.0 / (clist.len() - 1) as f64;
    let mut val = 0.0;

    let mut map_value = |val: f64, color: Color| {
        let r = color.r as f64 / 255.0;
        let g = color.g as f64 / 255.0;
        let b = color.b as f64 / 255.0;

        cdict.red.push(ColorDictEntry { x: val, y0: r, y1: r });
        cdict.green.push(ColorDictEntry { x: val, y0: g, y1: g });
        cdict.blue.push(ColorDictEntry { x: val, y0: b, y1: b });
    };

    // Process all colors except the last one
    for color in clist.iter().take(clist.len() - 1) {
        map_value(val, *color);
        val += band_width;
    }

    // Make sure the last color is called with the exact value of 1.0, to avoid floating point errors
    for color in clist.iter().rev().take(1) {
        map_value(1.0, *color);
    }

    cdict
}

fn colorinfo_list_to_dict(clist: &[ColorInfo]) -> ColorDict {
    assert!(clist.len() > 1);

    let mut cdict = ColorDict {
        red: Vec::new(),
        green: Vec::new(),
        blue: Vec::new(),
    };
    for color_info in clist {
        let r = color_info.color.r as f64 / 255.0;
        let g = color_info.color.g as f64 / 255.0;
        let b = color_info.color.b as f64 / 255.0;
        cdict.red.push(ColorDictEntry {
            x: color_info.start,
            y0: r,
            y1: r,
        });
        cdict.green.push(ColorDictEntry {
            x: color_info.start,
            y0: g,
            y1: g,
        });
        cdict.blue.push(ColorDictEntry {
            x: color_info.start,
            y0: b,
            y1: b,
        });
    }

    cdict
}

fn remap(start: f64, end: f64, map_start: f64, map_end: f64, value: f64) -> u8 {
    assert!(start < end);
    assert!((0.0..=1.0).contains(&map_start));
    assert!((0.0..=1.0).contains(&map_end));

    if map_start == map_end {
        return (map_start * 255.0) as u8;
    }

    let range_width = end - start;
    let pos = (value - start) / range_width;

    let map_width = map_end - map_start;
    ((map_start + (map_width * pos)) * 255.0).round() as u8
}

mod cmap {

    use crate::color::Color;

    use super::{ColorDict, ColorDictEntry, ColorInfo, ColorMapper};

    pub fn bone() -> ColorDict {
        ColorDict {
            red: vec![
                ColorDictEntry { x: 0.0, y0: 0.0, y1: 0.0 },
                ColorDictEntry {
                    x: 0.746032,
                    y0: 0.652778,
                    y1: 0.652778,
                },
                ColorDictEntry { x: 1.0, y0: 1.0, y1: 1.0 },
            ],
            green: vec![
                ColorDictEntry { x: 0.0, y0: 0.0, y1: 0.0 },
                ColorDictEntry {
                    x: 0.365079,
                    y0: 0.319444,
                    y1: 0.319444,
                },
                ColorDictEntry {
                    x: 0.746032,
                    y0: 0.777778,
                    y1: 0.777778,
                },
                ColorDictEntry { x: 1.0, y0: 1.0, y1: 1.0 },
            ],
            blue: vec![
                ColorDictEntry { x: 0.0, y0: 0.0, y1: 0.0 },
                ColorDictEntry {
                    x: 0.365079,
                    y0: 0.444444,
                    y1: 0.444444,
                },
                ColorDictEntry { x: 1.0, y0: 1.0, y1: 1.0 },
            ],
        }
    }

    pub fn cool() -> ColorDict {
        ColorDict {
            red: vec![
                ColorDictEntry { x: 0.0, y0: 0.0, y1: 0.0 },
                ColorDictEntry { x: 1.0, y0: 1.0, y1: 1.0 },
            ],
            green: vec![
                ColorDictEntry { x: 0.0, y0: 1.0, y1: 1.0 },
                ColorDictEntry { x: 1.0, y0: 0.0, y1: 0.0 },
            ],
            blue: vec![
                ColorDictEntry { x: 0.0, y0: 1.0, y1: 1.0 },
                ColorDictEntry { x: 1.0, y0: 1.0, y1: 1.0 },
            ],
        }
    }

    pub fn copper() -> ColorDict {
        ColorDict {
            red: vec![
                ColorDictEntry { x: 0.0, y0: 0.0, y1: 0.0 },
                ColorDictEntry {
                    x: 0.809524,
                    y0: 1.0,
                    y1: 1.0,
                },
                ColorDictEntry { x: 1.0, y0: 1.0, y1: 1.0 },
            ],
            green: vec![
                ColorDictEntry { x: 0.0, y0: 0.0, y1: 0.0 },
                ColorDictEntry {
                    x: 1.0,
                    y0: 0.7812,
                    y1: 0.7812,
                },
            ],
            blue: vec![
                ColorDictEntry { x: 0.0, y0: 0.0, y1: 0.0 },
                ColorDictEntry {
                    x: 1.0,
                    y0: 0.4975,
                    y1: 0.4975,
                },
            ],
        }
    }

    pub fn gray() -> ColorDict {
        ColorDict {
            red: vec![
                ColorDictEntry { x: 0.0, y0: 0.0, y1: 0.0 },
                ColorDictEntry { x: 1.0, y0: 1.0, y1: 1.0 },
            ],
            green: vec![
                ColorDictEntry { x: 0.0, y0: 0.0, y1: 0.0 },
                ColorDictEntry { x: 1.0, y0: 1.0, y1: 1.0 },
            ],
            blue: vec![
                ColorDictEntry { x: 0.0, y0: 0.0, y1: 0.0 },
                ColorDictEntry { x: 1.0, y0: 1.0, y1: 1.0 },
            ],
        }
    }

    pub fn hot() -> ColorDict {
        ColorDict {
            red: vec![
                ColorDictEntry {
                    x: 0.0,
                    y0: 0.0416,
                    y1: 0.0416,
                },
                ColorDictEntry {
                    x: 0.365079,
                    y0: 1.0,
                    y1: 1.0,
                },
                ColorDictEntry { x: 1.0, y0: 1.0, y1: 1.0 },
            ],
            green: vec![
                ColorDictEntry { x: 0.0, y0: 0.0, y1: 0.0 },
                ColorDictEntry {
                    x: 0.365079,
                    y0: 0.0,
                    y1: 0.0,
                },
                ColorDictEntry {
                    x: 0.746032,
                    y0: 1.0,
                    y1: 1.0,
                },
                ColorDictEntry { x: 1.0, y0: 1.0, y1: 1.0 },
            ],
            blue: vec![
                ColorDictEntry { x: 0.0, y0: 0.0, y1: 0.0 },
                ColorDictEntry {
                    x: 0.746032,
                    y0: 0.0,
                    y1: 0.0,
                },
                ColorDictEntry { x: 1.0, y0: 1.0, y1: 1.0 },
            ],
        }
    }

    pub fn hsv() -> ColorDict {
        ColorDict {
            red: vec![
                ColorDictEntry { x: 0.0, y0: 1.0, y1: 1.0 },
                ColorDictEntry {
                    x: 0.158730,
                    y0: 1.000000,
                    y1: 1.000000,
                },
                ColorDictEntry {
                    x: 0.174603,
                    y0: 0.968750,
                    y1: 0.968750,
                },
                ColorDictEntry {
                    x: 0.333333,
                    y0: 0.031250,
                    y1: 0.031250,
                },
                ColorDictEntry {
                    x: 0.349206,
                    y0: 0.000000,
                    y1: 0.000000,
                },
                ColorDictEntry {
                    x: 0.666667,
                    y0: 0.000000,
                    y1: 0.000000,
                },
                ColorDictEntry {
                    x: 0.682540,
                    y0: 0.031250,
                    y1: 0.031250,
                },
                ColorDictEntry {
                    x: 0.841270,
                    y0: 0.968750,
                    y1: 0.968750,
                },
                ColorDictEntry {
                    x: 0.857143,
                    y0: 1.000000,
                    y1: 1.000000,
                },
                ColorDictEntry { x: 1.0, y0: 1.0, y1: 1.0 },
            ],
            green: vec![
                ColorDictEntry { x: 0.0, y0: 0.0, y1: 0.0 },
                ColorDictEntry {
                    x: 0.158730,
                    y0: 0.937500,
                    y1: 0.937500,
                },
                ColorDictEntry {
                    x: 0.174603,
                    y0: 1.000000,
                    y1: 1.000000,
                },
                ColorDictEntry {
                    x: 0.507937,
                    y0: 1.000000,
                    y1: 1.000000,
                },
                ColorDictEntry {
                    x: 0.666667,
                    y0: 0.062500,
                    y1: 0.062500,
                },
                ColorDictEntry {
                    x: 0.682540,
                    y0: 0.000000,
                    y1: 0.000000,
                },
                ColorDictEntry { x: 1.0, y0: 0.0, y1: 0.0 },
            ],
            blue: vec![
                ColorDictEntry { x: 0.0, y0: 0.0, y1: 0.0 },
                ColorDictEntry {
                    x: 0.333333,
                    y0: 0.000000,
                    y1: 0.000000,
                },
                ColorDictEntry {
                    x: 0.349206,
                    y0: 0.062500,
                    y1: 0.062500,
                },
                ColorDictEntry {
                    x: 0.507937,
                    y0: 1.000000,
                    y1: 1.000000,
                },
                ColorDictEntry {
                    x: 0.841270,
                    y0: 1.000000,
                    y1: 1.000000,
                },
                ColorDictEntry {
                    x: 0.857143,
                    y0: 0.937500,
                    y1: 0.937500,
                },
                ColorDictEntry {
                    x: 1.0,
                    y0: 0.09375,
                    y1: 0.09375,
                },
            ],
        }
    }

    pub fn pink() -> ColorDict {
        ColorDict {
            red: vec![
                ColorDictEntry {
                    x: 0.0,
                    y0: 0.1178,
                    y1: 0.1178,
                },
                ColorDictEntry {
                    x: 0.015873,
                    y0: 0.195857,
                    y1: 0.195857,
                },
                ColorDictEntry {
                    x: 0.031746,
                    y0: 0.250661,
                    y1: 0.250661,
                },
                ColorDictEntry {
                    x: 0.047619,
                    y0: 0.295468,
                    y1: 0.295468,
                },
                ColorDictEntry {
                    x: 0.063492,
                    y0: 0.334324,
                    y1: 0.334324,
                },
                ColorDictEntry {
                    x: 0.079365,
                    y0: 0.369112,
                    y1: 0.369112,
                },
                ColorDictEntry {
                    x: 0.095238,
                    y0: 0.400892,
                    y1: 0.400892,
                },
                ColorDictEntry {
                    x: 0.111111,
                    y0: 0.430331,
                    y1: 0.430331,
                },
                ColorDictEntry {
                    x: 0.126984,
                    y0: 0.457882,
                    y1: 0.457882,
                },
                ColorDictEntry {
                    x: 0.142857,
                    y0: 0.483867,
                    y1: 0.483867,
                },
                ColorDictEntry {
                    x: 0.158730,
                    y0: 0.508525,
                    y1: 0.508525,
                },
                ColorDictEntry {
                    x: 0.174603,
                    y0: 0.532042,
                    y1: 0.532042,
                },
                ColorDictEntry {
                    x: 0.190476,
                    y0: 0.554563,
                    y1: 0.554563,
                },
                ColorDictEntry {
                    x: 0.206349,
                    y0: 0.576204,
                    y1: 0.576204,
                },
                ColorDictEntry {
                    x: 0.222222,
                    y0: 0.597061,
                    y1: 0.597061,
                },
                ColorDictEntry {
                    x: 0.238095,
                    y0: 0.617213,
                    y1: 0.617213,
                },
                ColorDictEntry {
                    x: 0.253968,
                    y0: 0.636729,
                    y1: 0.636729,
                },
                ColorDictEntry {
                    x: 0.269841,
                    y0: 0.655663,
                    y1: 0.655663,
                },
                ColorDictEntry {
                    x: 0.285714,
                    y0: 0.674066,
                    y1: 0.674066,
                },
                ColorDictEntry {
                    x: 0.301587,
                    y0: 0.691980,
                    y1: 0.691980,
                },
                ColorDictEntry {
                    x: 0.317460,
                    y0: 0.709441,
                    y1: 0.709441,
                },
                ColorDictEntry {
                    x: 0.333333,
                    y0: 0.726483,
                    y1: 0.726483,
                },
                ColorDictEntry {
                    x: 0.349206,
                    y0: 0.743134,
                    y1: 0.743134,
                },
                ColorDictEntry {
                    x: 0.365079,
                    y0: 0.759421,
                    y1: 0.759421,
                },
                ColorDictEntry {
                    x: 0.380952,
                    y0: 0.766356,
                    y1: 0.766356,
                },
                ColorDictEntry {
                    x: 0.396825,
                    y0: 0.773229,
                    y1: 0.773229,
                },
                ColorDictEntry {
                    x: 0.412698,
                    y0: 0.780042,
                    y1: 0.780042,
                },
                ColorDictEntry {
                    x: 0.428571,
                    y0: 0.786796,
                    y1: 0.786796,
                },
                ColorDictEntry {
                    x: 0.444444,
                    y0: 0.793492,
                    y1: 0.793492,
                },
                ColorDictEntry {
                    x: 0.460317,
                    y0: 0.800132,
                    y1: 0.800132,
                },
                ColorDictEntry {
                    x: 0.476190,
                    y0: 0.806718,
                    y1: 0.806718,
                },
                ColorDictEntry {
                    x: 0.492063,
                    y0: 0.813250,
                    y1: 0.813250,
                },
                ColorDictEntry {
                    x: 0.507937,
                    y0: 0.819730,
                    y1: 0.819730,
                },
                ColorDictEntry {
                    x: 0.523810,
                    y0: 0.826160,
                    y1: 0.826160,
                },
                ColorDictEntry {
                    x: 0.539683,
                    y0: 0.832539,
                    y1: 0.832539,
                },
                ColorDictEntry {
                    x: 0.555556,
                    y0: 0.838870,
                    y1: 0.838870,
                },
                ColorDictEntry {
                    x: 0.571429,
                    y0: 0.845154,
                    y1: 0.845154,
                },
                ColorDictEntry {
                    x: 0.587302,
                    y0: 0.851392,
                    y1: 0.851392,
                },
                ColorDictEntry {
                    x: 0.603175,
                    y0: 0.857584,
                    y1: 0.857584,
                },
                ColorDictEntry {
                    x: 0.619048,
                    y0: 0.863731,
                    y1: 0.863731,
                },
                ColorDictEntry {
                    x: 0.634921,
                    y0: 0.869835,
                    y1: 0.869835,
                },
                ColorDictEntry {
                    x: 0.650794,
                    y0: 0.875897,
                    y1: 0.875897,
                },
                ColorDictEntry {
                    x: 0.666667,
                    y0: 0.881917,
                    y1: 0.881917,
                },
                ColorDictEntry {
                    x: 0.682540,
                    y0: 0.887896,
                    y1: 0.887896,
                },
                ColorDictEntry {
                    x: 0.698413,
                    y0: 0.893835,
                    y1: 0.893835,
                },
                ColorDictEntry {
                    x: 0.714286,
                    y0: 0.899735,
                    y1: 0.899735,
                },
                ColorDictEntry {
                    x: 0.730159,
                    y0: 0.905597,
                    y1: 0.905597,
                },
                ColorDictEntry {
                    x: 0.746032,
                    y0: 0.911421,
                    y1: 0.911421,
                },
                ColorDictEntry {
                    x: 0.761905,
                    y0: 0.917208,
                    y1: 0.917208,
                },
                ColorDictEntry {
                    x: 0.777778,
                    y0: 0.922958,
                    y1: 0.922958,
                },
                ColorDictEntry {
                    x: 0.793651,
                    y0: 0.928673,
                    y1: 0.928673,
                },
                ColorDictEntry {
                    x: 0.809524,
                    y0: 0.934353,
                    y1: 0.934353,
                },
                ColorDictEntry {
                    x: 0.825397,
                    y0: 0.939999,
                    y1: 0.939999,
                },
                ColorDictEntry {
                    x: 0.841270,
                    y0: 0.945611,
                    y1: 0.945611,
                },
                ColorDictEntry {
                    x: 0.857143,
                    y0: 0.951190,
                    y1: 0.951190,
                },
                ColorDictEntry {
                    x: 0.873016,
                    y0: 0.956736,
                    y1: 0.956736,
                },
                ColorDictEntry {
                    x: 0.888889,
                    y0: 0.962250,
                    y1: 0.962250,
                },
                ColorDictEntry {
                    x: 0.904762,
                    y0: 0.967733,
                    y1: 0.967733,
                },
                ColorDictEntry {
                    x: 0.920635,
                    y0: 0.973185,
                    y1: 0.973185,
                },
                ColorDictEntry {
                    x: 0.936508,
                    y0: 0.978607,
                    y1: 0.978607,
                },
                ColorDictEntry {
                    x: 0.952381,
                    y0: 0.983999,
                    y1: 0.983999,
                },
                ColorDictEntry {
                    x: 0.968254,
                    y0: 0.989361,
                    y1: 0.989361,
                },
                ColorDictEntry {
                    x: 0.984127,
                    y0: 0.994695,
                    y1: 0.994695,
                },
                ColorDictEntry { x: 1.0, y0: 1.0, y1: 1.0 },
            ],
            green: vec![
                ColorDictEntry { x: 0.0, y0: 0.0, y1: 0.0 },
                ColorDictEntry {
                    x: 0.015873,
                    y0: 0.102869,
                    y1: 0.102869,
                },
                ColorDictEntry {
                    x: 0.031746,
                    y0: 0.145479,
                    y1: 0.145479,
                },
                ColorDictEntry {
                    x: 0.047619,
                    y0: 0.178174,
                    y1: 0.178174,
                },
                ColorDictEntry {
                    x: 0.063492,
                    y0: 0.205738,
                    y1: 0.205738,
                },
                ColorDictEntry {
                    x: 0.079365,
                    y0: 0.230022,
                    y1: 0.230022,
                },
                ColorDictEntry {
                    x: 0.095238,
                    y0: 0.251976,
                    y1: 0.251976,
                },
                ColorDictEntry {
                    x: 0.111111,
                    y0: 0.272166,
                    y1: 0.272166,
                },
                ColorDictEntry {
                    x: 0.126984,
                    y0: 0.290957,
                    y1: 0.290957,
                },
                ColorDictEntry {
                    x: 0.142857,
                    y0: 0.308607,
                    y1: 0.308607,
                },
                ColorDictEntry {
                    x: 0.158730,
                    y0: 0.325300,
                    y1: 0.325300,
                },
                ColorDictEntry {
                    x: 0.174603,
                    y0: 0.341178,
                    y1: 0.341178,
                },
                ColorDictEntry {
                    x: 0.190476,
                    y0: 0.356348,
                    y1: 0.356348,
                },
                ColorDictEntry {
                    x: 0.206349,
                    y0: 0.370899,
                    y1: 0.370899,
                },
                ColorDictEntry {
                    x: 0.222222,
                    y0: 0.384900,
                    y1: 0.384900,
                },
                ColorDictEntry {
                    x: 0.238095,
                    y0: 0.398410,
                    y1: 0.398410,
                },
                ColorDictEntry {
                    x: 0.253968,
                    y0: 0.411476,
                    y1: 0.411476,
                },
                ColorDictEntry {
                    x: 0.269841,
                    y0: 0.424139,
                    y1: 0.424139,
                },
                ColorDictEntry {
                    x: 0.285714,
                    y0: 0.436436,
                    y1: 0.436436,
                },
                ColorDictEntry {
                    x: 0.301587,
                    y0: 0.448395,
                    y1: 0.448395,
                },
                ColorDictEntry {
                    x: 0.317460,
                    y0: 0.460044,
                    y1: 0.460044,
                },
                ColorDictEntry {
                    x: 0.333333,
                    y0: 0.471405,
                    y1: 0.471405,
                },
                ColorDictEntry {
                    x: 0.349206,
                    y0: 0.482498,
                    y1: 0.482498,
                },
                ColorDictEntry {
                    x: 0.365079,
                    y0: 0.493342,
                    y1: 0.493342,
                },
                ColorDictEntry {
                    x: 0.380952,
                    y0: 0.503953,
                    y1: 0.503953,
                },
                ColorDictEntry {
                    x: 0.396825,
                    y0: 0.514344,
                    y1: 0.514344,
                },
                ColorDictEntry {
                    x: 0.412698,
                    y0: 0.524531,
                    y1: 0.524531,
                },
                ColorDictEntry {
                    x: 0.428571,
                    y0: 0.534522,
                    y1: 0.534522,
                },
                ColorDictEntry {
                    x: 0.444444,
                    y0: 0.544331,
                    y1: 0.544331,
                },
                ColorDictEntry {
                    x: 0.460317,
                    y0: 0.553966,
                    y1: 0.553966,
                },
                ColorDictEntry {
                    x: 0.476190,
                    y0: 0.563436,
                    y1: 0.563436,
                },
                ColorDictEntry {
                    x: 0.492063,
                    y0: 0.572750,
                    y1: 0.572750,
                },
                ColorDictEntry {
                    x: 0.507937,
                    y0: 0.581914,
                    y1: 0.581914,
                },
                ColorDictEntry {
                    x: 0.523810,
                    y0: 0.590937,
                    y1: 0.590937,
                },
                ColorDictEntry {
                    x: 0.539683,
                    y0: 0.599824,
                    y1: 0.599824,
                },
                ColorDictEntry {
                    x: 0.555556,
                    y0: 0.608581,
                    y1: 0.608581,
                },
                ColorDictEntry {
                    x: 0.571429,
                    y0: 0.617213,
                    y1: 0.617213,
                },
                ColorDictEntry {
                    x: 0.587302,
                    y0: 0.625727,
                    y1: 0.625727,
                },
                ColorDictEntry {
                    x: 0.603175,
                    y0: 0.634126,
                    y1: 0.634126,
                },
                ColorDictEntry {
                    x: 0.619048,
                    y0: 0.642416,
                    y1: 0.642416,
                },
                ColorDictEntry {
                    x: 0.634921,
                    y0: 0.650600,
                    y1: 0.650600,
                },
                ColorDictEntry {
                    x: 0.650794,
                    y0: 0.658682,
                    y1: 0.658682,
                },
                ColorDictEntry {
                    x: 0.666667,
                    y0: 0.666667,
                    y1: 0.666667,
                },
                ColorDictEntry {
                    x: 0.682540,
                    y0: 0.674556,
                    y1: 0.674556,
                },
                ColorDictEntry {
                    x: 0.698413,
                    y0: 0.682355,
                    y1: 0.682355,
                },
                ColorDictEntry {
                    x: 0.714286,
                    y0: 0.690066,
                    y1: 0.690066,
                },
                ColorDictEntry {
                    x: 0.730159,
                    y0: 0.697691,
                    y1: 0.697691,
                },
                ColorDictEntry {
                    x: 0.746032,
                    y0: 0.705234,
                    y1: 0.705234,
                },
                ColorDictEntry {
                    x: 0.761905,
                    y0: 0.727166,
                    y1: 0.727166,
                },
                ColorDictEntry {
                    x: 0.777778,
                    y0: 0.748455,
                    y1: 0.748455,
                },
                ColorDictEntry {
                    x: 0.793651,
                    y0: 0.769156,
                    y1: 0.769156,
                },
                ColorDictEntry {
                    x: 0.809524,
                    y0: 0.789314,
                    y1: 0.789314,
                },
                ColorDictEntry {
                    x: 0.825397,
                    y0: 0.808969,
                    y1: 0.808969,
                },
                ColorDictEntry {
                    x: 0.841270,
                    y0: 0.828159,
                    y1: 0.828159,
                },
                ColorDictEntry {
                    x: 0.857143,
                    y0: 0.846913,
                    y1: 0.846913,
                },
                ColorDictEntry {
                    x: 0.873016,
                    y0: 0.865261,
                    y1: 0.865261,
                },
                ColorDictEntry {
                    x: 0.888889,
                    y0: 0.883229,
                    y1: 0.883229,
                },
                ColorDictEntry {
                    x: 0.904762,
                    y0: 0.900837,
                    y1: 0.900837,
                },
                ColorDictEntry {
                    x: 0.920635,
                    y0: 0.918109,
                    y1: 0.918109,
                },
                ColorDictEntry {
                    x: 0.936508,
                    y0: 0.935061,
                    y1: 0.935061,
                },
                ColorDictEntry {
                    x: 0.952381,
                    y0: 0.951711,
                    y1: 0.951711,
                },
                ColorDictEntry {
                    x: 0.968254,
                    y0: 0.968075,
                    y1: 0.968075,
                },
                ColorDictEntry {
                    x: 0.984127,
                    y0: 0.984167,
                    y1: 0.984167,
                },
                ColorDictEntry { x: 1.0, y0: 1.0, y1: 1.0 },
            ],
            blue: vec![
                ColorDictEntry { x: 0.0, y0: 0.0, y1: 0.0 },
                ColorDictEntry {
                    x: 0.015873,
                    y0: 0.102869,
                    y1: 0.102869,
                },
                ColorDictEntry {
                    x: 0.031746,
                    y0: 0.145479,
                    y1: 0.145479,
                },
                ColorDictEntry {
                    x: 0.047619,
                    y0: 0.178174,
                    y1: 0.178174,
                },
                ColorDictEntry {
                    x: 0.063492,
                    y0: 0.205738,
                    y1: 0.205738,
                },
                ColorDictEntry {
                    x: 0.079365,
                    y0: 0.230022,
                    y1: 0.230022,
                },
                ColorDictEntry {
                    x: 0.095238,
                    y0: 0.251976,
                    y1: 0.251976,
                },
                ColorDictEntry {
                    x: 0.111111,
                    y0: 0.272166,
                    y1: 0.272166,
                },
                ColorDictEntry {
                    x: 0.126984,
                    y0: 0.290957,
                    y1: 0.290957,
                },
                ColorDictEntry {
                    x: 0.142857,
                    y0: 0.308607,
                    y1: 0.308607,
                },
                ColorDictEntry {
                    x: 0.158730,
                    y0: 0.325300,
                    y1: 0.325300,
                },
                ColorDictEntry {
                    x: 0.174603,
                    y0: 0.341178,
                    y1: 0.341178,
                },
                ColorDictEntry {
                    x: 0.190476,
                    y0: 0.356348,
                    y1: 0.356348,
                },
                ColorDictEntry {
                    x: 0.206349,
                    y0: 0.370899,
                    y1: 0.370899,
                },
                ColorDictEntry {
                    x: 0.222222,
                    y0: 0.384900,
                    y1: 0.384900,
                },
                ColorDictEntry {
                    x: 0.238095,
                    y0: 0.398410,
                    y1: 0.398410,
                },
                ColorDictEntry {
                    x: 0.253968,
                    y0: 0.411476,
                    y1: 0.411476,
                },
                ColorDictEntry {
                    x: 0.269841,
                    y0: 0.424139,
                    y1: 0.424139,
                },
                ColorDictEntry {
                    x: 0.285714,
                    y0: 0.436436,
                    y1: 0.436436,
                },
                ColorDictEntry {
                    x: 0.301587,
                    y0: 0.448395,
                    y1: 0.448395,
                },
                ColorDictEntry {
                    x: 0.317460,
                    y0: 0.460044,
                    y1: 0.460044,
                },
                ColorDictEntry {
                    x: 0.333333,
                    y0: 0.471405,
                    y1: 0.471405,
                },
                ColorDictEntry {
                    x: 0.349206,
                    y0: 0.482498,
                    y1: 0.482498,
                },
                ColorDictEntry {
                    x: 0.365079,
                    y0: 0.493342,
                    y1: 0.493342,
                },
                ColorDictEntry {
                    x: 0.380952,
                    y0: 0.503953,
                    y1: 0.503953,
                },
                ColorDictEntry {
                    x: 0.396825,
                    y0: 0.514344,
                    y1: 0.514344,
                },
                ColorDictEntry {
                    x: 0.412698,
                    y0: 0.524531,
                    y1: 0.524531,
                },
                ColorDictEntry {
                    x: 0.428571,
                    y0: 0.534522,
                    y1: 0.534522,
                },
                ColorDictEntry {
                    x: 0.444444,
                    y0: 0.544331,
                    y1: 0.544331,
                },
                ColorDictEntry {
                    x: 0.460317,
                    y0: 0.553966,
                    y1: 0.553966,
                },
                ColorDictEntry {
                    x: 0.476190,
                    y0: 0.563436,
                    y1: 0.563436,
                },
                ColorDictEntry {
                    x: 0.492063,
                    y0: 0.572750,
                    y1: 0.572750,
                },
                ColorDictEntry {
                    x: 0.507937,
                    y0: 0.581914,
                    y1: 0.581914,
                },
                ColorDictEntry {
                    x: 0.523810,
                    y0: 0.590937,
                    y1: 0.590937,
                },
                ColorDictEntry {
                    x: 0.539683,
                    y0: 0.599824,
                    y1: 0.599824,
                },
                ColorDictEntry {
                    x: 0.555556,
                    y0: 0.608581,
                    y1: 0.608581,
                },
                ColorDictEntry {
                    x: 0.571429,
                    y0: 0.617213,
                    y1: 0.617213,
                },
                ColorDictEntry {
                    x: 0.587302,
                    y0: 0.625727,
                    y1: 0.625727,
                },
                ColorDictEntry {
                    x: 0.603175,
                    y0: 0.634126,
                    y1: 0.634126,
                },
                ColorDictEntry {
                    x: 0.619048,
                    y0: 0.642416,
                    y1: 0.642416,
                },
                ColorDictEntry {
                    x: 0.634921,
                    y0: 0.650600,
                    y1: 0.650600,
                },
                ColorDictEntry {
                    x: 0.650794,
                    y0: 0.658682,
                    y1: 0.658682,
                },
                ColorDictEntry {
                    x: 0.666667,
                    y0: 0.666667,
                    y1: 0.666667,
                },
                ColorDictEntry {
                    x: 0.682540,
                    y0: 0.674556,
                    y1: 0.674556,
                },
                ColorDictEntry {
                    x: 0.698413,
                    y0: 0.682355,
                    y1: 0.682355,
                },
                ColorDictEntry {
                    x: 0.714286,
                    y0: 0.690066,
                    y1: 0.690066,
                },
                ColorDictEntry {
                    x: 0.730159,
                    y0: 0.697691,
                    y1: 0.697691,
                },
                ColorDictEntry {
                    x: 0.746032,
                    y0: 0.705234,
                    y1: 0.705234,
                },
                ColorDictEntry {
                    x: 0.761905,
                    y0: 0.727166,
                    y1: 0.727166,
                },
                ColorDictEntry {
                    x: 0.777778,
                    y0: 0.748455,
                    y1: 0.748455,
                },
                ColorDictEntry {
                    x: 0.793651,
                    y0: 0.769156,
                    y1: 0.769156,
                },
                ColorDictEntry {
                    x: 0.809524,
                    y0: 0.789314,
                    y1: 0.789314,
                },
                ColorDictEntry {
                    x: 0.825397,
                    y0: 0.808969,
                    y1: 0.808969,
                },
                ColorDictEntry {
                    x: 0.841270,
                    y0: 0.828159,
                    y1: 0.828159,
                },
                ColorDictEntry {
                    x: 0.857143,
                    y0: 0.846913,
                    y1: 0.846913,
                },
                ColorDictEntry {
                    x: 0.873016,
                    y0: 0.865261,
                    y1: 0.865261,
                },
                ColorDictEntry {
                    x: 0.888889,
                    y0: 0.883229,
                    y1: 0.883229,
                },
                ColorDictEntry {
                    x: 0.904762,
                    y0: 0.900837,
                    y1: 0.900837,
                },
                ColorDictEntry {
                    x: 0.920635,
                    y0: 0.918109,
                    y1: 0.918109,
                },
                ColorDictEntry {
                    x: 0.936508,
                    y0: 0.935061,
                    y1: 0.935061,
                },
                ColorDictEntry {
                    x: 0.952381,
                    y0: 0.951711,
                    y1: 0.951711,
                },
                ColorDictEntry {
                    x: 0.968254,
                    y0: 0.968075,
                    y1: 0.968075,
                },
                ColorDictEntry {
                    x: 0.984127,
                    y0: 0.984167,
                    y1: 0.984167,
                },
                ColorDictEntry { x: 1.0, y0: 1.0, y1: 1.0 },
            ],
        }
    }

    pub fn jet() -> ColorDict {
        ColorDict {
            red: vec![
                ColorDictEntry { x: 0.0, y0: 0.0, y1: 0.0 },
                ColorDictEntry { x: 0.35, y0: 0.0, y1: 0.0 },
                ColorDictEntry { x: 0.66, y0: 1.0, y1: 1.0 },
                ColorDictEntry { x: 0.89, y0: 1.0, y1: 1.0 },
                ColorDictEntry { x: 1.0, y0: 0.5, y1: 0.5 },
            ],
            green: vec![
                ColorDictEntry { x: 0.0, y0: 0.0, y1: 0.0 },
                ColorDictEntry {
                    x: 0.125,
                    y0: 0.0,
                    y1: 0.0,
                },
                ColorDictEntry {
                    x: 0.375,
                    y0: 1.0,
                    y1: 1.0,
                },
                ColorDictEntry { x: 0.64, y0: 1.0, y1: 1.0 },
                ColorDictEntry { x: 0.91, y0: 0.0, y1: 0.0 },
                ColorDictEntry { x: 1.0, y0: 0.0, y1: 0.0 },
            ],
            blue: vec![
                ColorDictEntry { x: 0.0, y0: 0.5, y1: 0.5 },
                ColorDictEntry { x: 0.11, y0: 1.0, y1: 1.0 },
                ColorDictEntry { x: 0.34, y0: 1.0, y1: 1.0 },
                ColorDictEntry { x: 0.65, y0: 0.0, y1: 0.0 },
                ColorDictEntry { x: 1.0, y0: 0.0, y1: 0.0 },
            ],
        }
    }

    pub fn spring() -> ColorDict {
        ColorDict {
            red: vec![
                ColorDictEntry { x: 0.0, y0: 1.0, y1: 1.0 },
                ColorDictEntry { x: 1.0, y0: 1.0, y1: 1.0 },
            ],
            green: vec![
                ColorDictEntry { x: 0.0, y0: 0.0, y1: 0.0 },
                ColorDictEntry { x: 1.0, y0: 1.0, y1: 1.0 },
            ],
            blue: vec![
                ColorDictEntry { x: 0.0, y0: 1.0, y1: 1.0 },
                ColorDictEntry { x: 1.0, y0: 0.0, y1: 0.0 },
            ],
        }
    }

    pub fn summer() -> ColorDict {
        ColorDict {
            red: vec![
                ColorDictEntry { x: 0.0, y0: 0.0, y1: 0.0 },
                ColorDictEntry { x: 1.0, y0: 1.0, y1: 1.0 },
            ],
            green: vec![
                ColorDictEntry { x: 0.0, y0: 0.5, y1: 0.5 },
                ColorDictEntry { x: 1.0, y0: 1.0, y1: 1.0 },
            ],
            blue: vec![
                ColorDictEntry { x: 0.0, y0: 0.4, y1: 0.4 },
                ColorDictEntry { x: 1.0, y0: 0.4, y1: 0.4 },
            ],
        }
    }

    pub fn binary() -> ColorDict {
        ColorDict {
            red: vec![
                ColorDictEntry { x: 0.0, y0: 1.0, y1: 1.0 },
                ColorDictEntry { x: 1.0, y0: 0.0, y1: 0.0 },
            ],
            green: vec![
                ColorDictEntry { x: 0.0, y0: 1.0, y1: 1.0 },
                ColorDictEntry { x: 1.0, y0: 0.0, y1: 0.0 },
            ],
            blue: vec![
                ColorDictEntry { x: 0.0, y0: 1.0, y1: 1.0 },
                ColorDictEntry { x: 1.0, y0: 0.0, y1: 0.0 },
            ],
        }
    }

    pub fn autumn() -> ColorDict {
        ColorDict {
            red: vec![
                ColorDictEntry { x: 0.0, y0: 1.0, y1: 1.0 },
                ColorDictEntry { x: 1.0, y0: 1.0, y1: 1.0 },
            ],
            green: vec![
                ColorDictEntry { x: 0.0, y0: 0.0, y1: 0.0 },
                ColorDictEntry { x: 1.0, y0: 1.0, y1: 1.0 },
            ],
            blue: vec![
                ColorDictEntry { x: 0.0, y0: 0.0, y1: 0.0 },
                ColorDictEntry { x: 1.0, y0: 0.0, y1: 0.0 },
            ],
        }
    }

    pub fn winter() -> ColorDict {
        ColorDict {
            red: vec![
                ColorDictEntry { x: 0.0, y0: 0.0, y1: 0.0 },
                ColorDictEntry { x: 1.0, y0: 0.0, y1: 0.0 },
            ],
            green: vec![
                ColorDictEntry { x: 0.0, y0: 0.0, y1: 0.0 },
                ColorDictEntry { x: 1.0, y0: 1.0, y1: 1.0 },
            ],
            blue: vec![
                ColorDictEntry { x: 0.0, y0: 1.0, y1: 1.0 },
                ColorDictEntry { x: 1.0, y0: 0.5, y1: 0.5 },
            ],
        }
    }

    pub fn wistia() -> ColorDict {
        ColorDict {
            red: vec![
                ColorDictEntry { x: 0.0, y0: 0.0, y1: 0.0 },
                ColorDictEntry { x: 0.5, y0: 1.0, y1: 1.0 },
                ColorDictEntry { x: 0.75, y0: 1.0, y1: 1.0 },
                ColorDictEntry {
                    x: 1.0,
                    y0: 0.9882352941176471,
                    y1: 0.9882352941176471,
                },
            ],
            green: vec![
                ColorDictEntry { x: 0.0, y0: 1.0, y1: 1.0 },
                ColorDictEntry {
                    x: 0.25,
                    y0: 0.9098039215686274,
                    y1: 0.9098039215686274,
                },
                ColorDictEntry {
                    x: 0.5,
                    y0: 0.7411764705882353,
                    y1: 0.7411764705882353,
                },
                ColorDictEntry {
                    x: 0.75,
                    y0: 0.6274509803921569,
                    y1: 0.6274509803921569,
                },
                ColorDictEntry {
                    x: 1.0,
                    y0: 0.4980392156862745,
                    y1: 0.4980392156862745,
                },
            ],
            blue: vec![
                ColorDictEntry {
                    x: 0.0,
                    y0: 0.47843137254901963,
                    y1: 0.47843137254901963,
                },
                ColorDictEntry {
                    x: 0.25,
                    y0: 0.10196078431372549,
                    y1: 0.10196078431372549,
                },
                ColorDictEntry { x: 0.5, y0: 0.0, y1: 0.0 },
                ColorDictEntry { x: 0.75, y0: 0.0, y1: 0.0 },
                ColorDictEntry { x: 1.0, y0: 0.0, y1: 0.0 },
            ],
        }
    }

    pub fn nipy_spectral() -> ColorDict {
        ColorDict {
            red: vec![
                ColorDictEntry { x: 0.0, y0: 0.0, y1: 0.0 },
                ColorDictEntry {
                    x: 0.05,
                    y0: 0.4667,
                    y1: 0.4667,
                },
                ColorDictEntry {
                    x: 0.10,
                    y0: 0.5333,
                    y1: 0.5333,
                },
                ColorDictEntry { x: 0.15, y0: 0.0, y1: 0.0 },
                ColorDictEntry { x: 0.20, y0: 0.0, y1: 0.0 },
                ColorDictEntry { x: 0.25, y0: 0.0, y1: 0.0 },
                ColorDictEntry { x: 0.30, y0: 0.0, y1: 0.0 },
                ColorDictEntry { x: 0.35, y0: 0.0, y1: 0.0 },
                ColorDictEntry { x: 0.40, y0: 0.0, y1: 0.0 },
                ColorDictEntry { x: 0.45, y0: 0.0, y1: 0.0 },
                ColorDictEntry { x: 0.50, y0: 0.0, y1: 0.0 },
                ColorDictEntry { x: 0.55, y0: 0.0, y1: 0.0 },
                ColorDictEntry { x: 0.60, y0: 0.0, y1: 0.0 },
                ColorDictEntry {
                    x: 0.65,
                    y0: 0.7333,
                    y1: 0.7333,
                },
                ColorDictEntry {
                    x: 0.70,
                    y0: 0.9333,
                    y1: 0.9333,
                },
                ColorDictEntry { x: 0.75, y0: 1.0, y1: 1.0 },
                ColorDictEntry { x: 0.80, y0: 1.0, y1: 1.0 },
                ColorDictEntry { x: 0.85, y0: 1.0, y1: 1.0 },
                ColorDictEntry {
                    x: 0.90,
                    y0: 0.8667,
                    y1: 0.8667,
                },
                ColorDictEntry {
                    x: 0.95,
                    y0: 0.80,
                    y1: 0.80,
                },
                ColorDictEntry {
                    x: 1.0,
                    y0: 0.80,
                    y1: 0.80,
                },
            ],
            green: vec![
                ColorDictEntry { x: 0.0, y0: 0.0, y1: 0.0 },
                ColorDictEntry { x: 0.05, y0: 0.0, y1: 0.0 },
                ColorDictEntry { x: 0.10, y0: 0.0, y1: 0.0 },
                ColorDictEntry { x: 0.15, y0: 0.0, y1: 0.0 },
                ColorDictEntry { x: 0.20, y0: 0.0, y1: 0.0 },
                ColorDictEntry {
                    x: 0.25,
                    y0: 0.4667,
                    y1: 0.4667,
                },
                ColorDictEntry {
                    x: 0.30,
                    y0: 0.6000,
                    y1: 0.6000,
                },
                ColorDictEntry {
                    x: 0.35,
                    y0: 0.6667,
                    y1: 0.6667,
                },
                ColorDictEntry {
                    x: 0.40,
                    y0: 0.6667,
                    y1: 0.6667,
                },
                ColorDictEntry {
                    x: 0.45,
                    y0: 0.6000,
                    y1: 0.6000,
                },
                ColorDictEntry {
                    x: 0.50,
                    y0: 0.7333,
                    y1: 0.7333,
                },
                ColorDictEntry {
                    x: 0.55,
                    y0: 0.8667,
                    y1: 0.8667,
                },
                ColorDictEntry { x: 0.60, y0: 1.0, y1: 1.0 },
                ColorDictEntry { x: 0.65, y0: 1.0, y1: 1.0 },
                ColorDictEntry {
                    x: 0.70,
                    y0: 0.9333,
                    y1: 0.9333,
                },
                ColorDictEntry {
                    x: 0.75,
                    y0: 0.8000,
                    y1: 0.8000,
                },
                ColorDictEntry {
                    x: 0.80,
                    y0: 0.6000,
                    y1: 0.6000,
                },
                ColorDictEntry { x: 0.85, y0: 0.0, y1: 0.0 },
                ColorDictEntry { x: 0.90, y0: 0.0, y1: 0.0 },
                ColorDictEntry { x: 0.95, y0: 0.0, y1: 0.0 },
                ColorDictEntry {
                    x: 1.0,
                    y0: 0.80,
                    y1: 0.80,
                },
            ],
            blue: vec![
                ColorDictEntry { x: 0.0, y0: 0.0, y1: 0.0 },
                ColorDictEntry {
                    x: 0.05,
                    y0: 0.5333,
                    y1: 0.5333,
                },
                ColorDictEntry {
                    x: 0.10,
                    y0: 0.6000,
                    y1: 0.6000,
                },
                ColorDictEntry {
                    x: 0.15,
                    y0: 0.6667,
                    y1: 0.6667,
                },
                ColorDictEntry {
                    x: 0.20,
                    y0: 0.8667,
                    y1: 0.8667,
                },
                ColorDictEntry {
                    x: 0.25,
                    y0: 0.8667,
                    y1: 0.8667,
                },
                ColorDictEntry {
                    x: 0.30,
                    y0: 0.8667,
                    y1: 0.8667,
                },
                ColorDictEntry {
                    x: 0.35,
                    y0: 0.6667,
                    y1: 0.6667,
                },
                ColorDictEntry {
                    x: 0.40,
                    y0: 0.5333,
                    y1: 0.5333,
                },
                ColorDictEntry { x: 0.45, y0: 0.0, y1: 0.0 },
                ColorDictEntry { x: 0.50, y0: 0.0, y1: 0.0 },
                ColorDictEntry { x: 0.55, y0: 0.0, y1: 0.0 },
                ColorDictEntry { x: 0.60, y0: 0.0, y1: 0.0 },
                ColorDictEntry { x: 0.65, y0: 0.0, y1: 0.0 },
                ColorDictEntry { x: 0.70, y0: 0.0, y1: 0.0 },
                ColorDictEntry { x: 0.75, y0: 0.0, y1: 0.0 },
                ColorDictEntry { x: 0.80, y0: 0.0, y1: 0.0 },
                ColorDictEntry { x: 0.85, y0: 0.0, y1: 0.0 },
                ColorDictEntry { x: 0.90, y0: 0.0, y1: 0.0 },
                ColorDictEntry { x: 0.95, y0: 0.0, y1: 0.0 },
                ColorDictEntry {
                    x: 1.0,
                    y0: 0.80,
                    y1: 0.80,
                },
            ],
        }
    }

    pub fn gist_earth() -> ColorDict {
        ColorDict {
            red: vec![
                ColorDictEntry {
                    x: 0.0,
                    y0: 0.0,
                    y1: 0.0000,
                },
                ColorDictEntry {
                    x: 0.2824,
                    y0: 0.1882,
                    y1: 0.1882,
                },
                ColorDictEntry {
                    x: 0.4588,
                    y0: 0.2714,
                    y1: 0.2714,
                },
                ColorDictEntry {
                    x: 0.5490,
                    y0: 0.4719,
                    y1: 0.4719,
                },
                ColorDictEntry {
                    x: 0.6980,
                    y0: 0.7176,
                    y1: 0.7176,
                },
                ColorDictEntry {
                    x: 0.7882,
                    y0: 0.7553,
                    y1: 0.7553,
                },
                ColorDictEntry {
                    x: 1.0000,
                    y0: 0.9922,
                    y1: 0.9922,
                },
            ],
            green: vec![
                ColorDictEntry {
                    x: 0.0,
                    y0: 0.0,
                    y1: 0.0000,
                },
                ColorDictEntry {
                    x: 0.0275,
                    y0: 0.0000,
                    y1: 0.0000,
                },
                ColorDictEntry {
                    x: 0.1098,
                    y0: 0.1893,
                    y1: 0.1893,
                },
                ColorDictEntry {
                    x: 0.1647,
                    y0: 0.3035,
                    y1: 0.3035,
                },
                ColorDictEntry {
                    x: 0.2078,
                    y0: 0.3841,
                    y1: 0.3841,
                },
                ColorDictEntry {
                    x: 0.2824,
                    y0: 0.5020,
                    y1: 0.5020,
                },
                ColorDictEntry {
                    x: 0.5216,
                    y0: 0.6397,
                    y1: 0.6397,
                },
                ColorDictEntry {
                    x: 0.6980,
                    y0: 0.7171,
                    y1: 0.7171,
                },
                ColorDictEntry {
                    x: 0.7882,
                    y0: 0.6392,
                    y1: 0.6392,
                },
                ColorDictEntry {
                    x: 0.7922,
                    y0: 0.6413,
                    y1: 0.6413,
                },
                ColorDictEntry {
                    x: 0.8000,
                    y0: 0.6447,
                    y1: 0.6447,
                },
                ColorDictEntry {
                    x: 0.8078,
                    y0: 0.6481,
                    y1: 0.6481,
                },
                ColorDictEntry {
                    x: 0.8157,
                    y0: 0.6549,
                    y1: 0.6549,
                },
                ColorDictEntry {
                    x: 0.8667,
                    y0: 0.6991,
                    y1: 0.6991,
                },
                ColorDictEntry {
                    x: 0.8745,
                    y0: 0.7103,
                    y1: 0.7103,
                },
                ColorDictEntry {
                    x: 0.8824,
                    y0: 0.7216,
                    y1: 0.7216,
                },
                ColorDictEntry {
                    x: 0.8902,
                    y0: 0.7323,
                    y1: 0.7323,
                },
                ColorDictEntry {
                    x: 0.8980,
                    y0: 0.7430,
                    y1: 0.7430,
                },
                ColorDictEntry {
                    x: 0.9412,
                    y0: 0.8275,
                    y1: 0.8275,
                },
                ColorDictEntry {
                    x: 0.9569,
                    y0: 0.8635,
                    y1: 0.8635,
                },
                ColorDictEntry {
                    x: 0.9647,
                    y0: 0.8816,
                    y1: 0.8816,
                },
                ColorDictEntry {
                    x: 0.9961,
                    y0: 0.9733,
                    y1: 0.9733,
                },
                ColorDictEntry {
                    x: 1.0000,
                    y0: 0.9843,
                    y1: 0.9843,
                },
            ],
            blue: vec![
                ColorDictEntry {
                    x: 0.0039,
                    y0: 0.1684,
                    y1: 0.1684,
                },
                ColorDictEntry {
                    x: 0.0078,
                    y0: 0.2212,
                    y1: 0.2212,
                },
                ColorDictEntry {
                    x: 0.0275,
                    y0: 0.4329,
                    y1: 0.4329,
                },
                ColorDictEntry {
                    x: 0.0314,
                    y0: 0.4549,
                    y1: 0.4549,
                },
                ColorDictEntry {
                    x: 0.2824,
                    y0: 0.5004,
                    y1: 0.5004,
                },
                ColorDictEntry {
                    x: 0.4667,
                    y0: 0.2748,
                    y1: 0.2748,
                },
                ColorDictEntry {
                    x: 0.5451,
                    y0: 0.3205,
                    y1: 0.3205,
                },
                ColorDictEntry {
                    x: 0.7843,
                    y0: 0.3961,
                    y1: 0.3961,
                },
                ColorDictEntry {
                    x: 0.8941,
                    y0: 0.6651,
                    y1: 0.6651,
                },
                ColorDictEntry {
                    x: 1.0000,
                    y0: 0.9843,
                    y1: 0.9843,
                },
            ],
        }
    }

    pub fn gist_ncar() -> ColorDict {
        ColorDict {
            red: vec![
                ColorDictEntry {
                    x: 0.0,
                    y0: 0.0,
                    y1: 0.0000,
                },
                ColorDictEntry {
                    x: 0.3098,
                    y0: 0.0000,
                    y1: 0.0000,
                },
                ColorDictEntry {
                    x: 0.3725,
                    y0: 0.3993,
                    y1: 0.3993,
                },
                ColorDictEntry {
                    x: 0.4235,
                    y0: 0.5003,
                    y1: 0.5003,
                },
                ColorDictEntry {
                    x: 0.5333,
                    y0: 1.0000,
                    y1: 1.0000,
                },
                ColorDictEntry {
                    x: 0.7922,
                    y0: 1.0000,
                    y1: 1.0000,
                },
                ColorDictEntry {
                    x: 0.8471,
                    y0: 0.6218,
                    y1: 0.6218,
                },
                ColorDictEntry {
                    x: 0.8980,
                    y0: 0.9235,
                    y1: 0.9235,
                },
                ColorDictEntry {
                    x: 1.0000,
                    y0: 0.9961,
                    y1: 0.9961,
                },
            ],
            green: vec![
                ColorDictEntry {
                    x: 0.0,
                    y0: 0.0,
                    y1: 0.0000,
                },
                ColorDictEntry {
                    x: 0.0510,
                    y0: 0.3722,
                    y1: 0.3722,
                },
                ColorDictEntry {
                    x: 0.1059,
                    y0: 0.0000,
                    y1: 0.0000,
                },
                ColorDictEntry {
                    x: 0.1569,
                    y0: 0.7202,
                    y1: 0.7202,
                },
                ColorDictEntry {
                    x: 0.1608,
                    y0: 0.7537,
                    y1: 0.7537,
                },
                ColorDictEntry {
                    x: 0.1647,
                    y0: 0.7752,
                    y1: 0.7752,
                },
                ColorDictEntry {
                    x: 0.2157,
                    y0: 1.0000,
                    y1: 1.0000,
                },
                ColorDictEntry {
                    x: 0.2588,
                    y0: 0.9804,
                    y1: 0.9804,
                },
                ColorDictEntry {
                    x: 0.2706,
                    y0: 0.9804,
                    y1: 0.9804,
                },
                ColorDictEntry {
                    x: 0.3176,
                    y0: 1.0000,
                    y1: 1.0000,
                },
                ColorDictEntry {
                    x: 0.3686,
                    y0: 0.8081,
                    y1: 0.8081,
                },
                ColorDictEntry {
                    x: 0.4275,
                    y0: 1.0000,
                    y1: 1.0000,
                },
                ColorDictEntry {
                    x: 0.5216,
                    y0: 1.0000,
                    y1: 1.0000,
                },
                ColorDictEntry {
                    x: 0.6314,
                    y0: 0.7292,
                    y1: 0.7292,
                },
                ColorDictEntry {
                    x: 0.6863,
                    y0: 0.2796,
                    y1: 0.2796,
                },
                ColorDictEntry {
                    x: 0.7451,
                    y0: 0.0000,
                    y1: 0.0000,
                },
                ColorDictEntry {
                    x: 0.7922,
                    y0: 0.0000,
                    y1: 0.0000,
                },
                ColorDictEntry {
                    x: 0.8431,
                    y0: 0.1753,
                    y1: 0.1753,
                },
                ColorDictEntry {
                    x: 0.8980,
                    y0: 0.5000,
                    y1: 0.5000,
                },
                ColorDictEntry {
                    x: 1.0000,
                    y0: 0.9725,
                    y1: 0.9725,
                },
            ],
            blue: vec![
                ColorDictEntry {
                    x: 0.0,
                    y0: 0.5020,
                    y1: 0.5020,
                },
                ColorDictEntry {
                    x: 0.0510,
                    y0: 0.0222,
                    y1: 0.0222,
                },
                ColorDictEntry {
                    x: 0.1098,
                    y0: 1.0000,
                    y1: 1.0000,
                },
                ColorDictEntry {
                    x: 0.2039,
                    y0: 1.0000,
                    y1: 1.0000,
                },
                ColorDictEntry {
                    x: 0.2627,
                    y0: 0.6145,
                    y1: 0.6145,
                },
                ColorDictEntry {
                    x: 0.3216,
                    y0: 0.0000,
                    y1: 0.0000,
                },
                ColorDictEntry {
                    x: 0.4157,
                    y0: 0.0000,
                    y1: 0.0000,
                },
                ColorDictEntry {
                    x: 0.4745,
                    y0: 0.2342,
                    y1: 0.2342,
                },
                ColorDictEntry {
                    x: 0.5333,
                    y0: 0.0000,
                    y1: 0.0000,
                },
                ColorDictEntry {
                    x: 0.5804,
                    y0: 0.0000,
                    y1: 0.0000,
                },
                ColorDictEntry {
                    x: 0.6314,
                    y0: 0.0549,
                    y1: 0.0549,
                },
                ColorDictEntry {
                    x: 0.6902,
                    y0: 0.0000,
                    y1: 0.0000,
                },
                ColorDictEntry {
                    x: 0.7373,
                    y0: 0.0000,
                    y1: 0.0000,
                },
                ColorDictEntry {
                    x: 0.7922,
                    y0: 0.9738,
                    y1: 0.9738,
                },
                ColorDictEntry {
                    x: 0.8000,
                    y0: 1.0000,
                    y1: 1.0000,
                },
                ColorDictEntry {
                    x: 0.8431,
                    y0: 1.0000,
                    y1: 1.0000,
                },
                ColorDictEntry {
                    x: 0.8980,
                    y0: 0.9341,
                    y1: 0.9341,
                },
                ColorDictEntry {
                    x: 1.0000,
                    y0: 0.9961,
                    y1: 0.9961,
                },
            ],
        }
    }

    pub fn gist_stern() -> ColorDict {
        ColorDict {
            red: vec![
                ColorDictEntry {
                    x: 0.000,
                    y0: 0.000,
                    y1: 0.000,
                },
                ColorDictEntry {
                    x: 0.0547,
                    y0: 1.000,
                    y1: 1.000,
                },
                ColorDictEntry {
                    x: 0.250,
                    y0: 0.027,
                    y1: 0.250,
                },
                ColorDictEntry {
                    x: 1.000,
                    y0: 1.000,
                    y1: 1.000,
                },
            ],
            green: vec![
                ColorDictEntry { x: 0.0, y0: 0.0, y1: 0.0 },
                ColorDictEntry { x: 1.0, y0: 1.0, y1: 1.0 },
            ],
            blue: vec![
                ColorDictEntry {
                    x: 0.000,
                    y0: 0.000,
                    y1: 0.000,
                },
                ColorDictEntry {
                    x: 0.500,
                    y0: 1.000,
                    y1: 1.000,
                },
                ColorDictEntry {
                    x: 0.735,
                    y0: 0.000,
                    y1: 0.000,
                },
                ColorDictEntry {
                    x: 1.000,
                    y0: 1.000,
                    y1: 1.000,
                },
            ],
        }
    }

    pub const BLUES: [Color; 9] = [
        Color::rgb(247, 251, 255),
        Color::rgb(222, 235, 247),
        Color::rgb(198, 219, 239),
        Color::rgb(158, 202, 225),
        Color::rgb(107, 174, 214),
        Color::rgb(66, 146, 198),
        Color::rgb(33, 113, 181),
        Color::rgb(8, 81, 156),
        Color::rgb(8, 48, 107),
    ];

    pub const BR_BG: [Color; 11] = [
        Color::rgb(84, 48, 5),
        Color::rgb(140, 81, 10),
        Color::rgb(191, 129, 45),
        Color::rgb(223, 194, 125),
        Color::rgb(246, 232, 195),
        Color::rgb(245, 245, 245),
        Color::rgb(199, 234, 229),
        Color::rgb(128, 205, 193),
        Color::rgb(53, 151, 143),
        Color::rgb(1, 102, 94),
        Color::rgb(0, 60, 48),
    ];

    pub const BU_GN: [Color; 9] = [
        Color::rgb(247, 252, 253),
        Color::rgb(229, 245, 249),
        Color::rgb(204, 236, 230),
        Color::rgb(153, 216, 201),
        Color::rgb(102, 194, 164),
        Color::rgb(65, 174, 118),
        Color::rgb(35, 139, 69),
        Color::rgb(0, 109, 44),
        Color::rgb(0, 68, 27),
    ];

    pub const BU_PU: [Color; 9] = [
        Color::rgb(247, 252, 253),
        Color::rgb(224, 236, 244),
        Color::rgb(191, 211, 230),
        Color::rgb(158, 188, 218),
        Color::rgb(140, 150, 198),
        Color::rgb(140, 107, 177),
        Color::rgb(136, 65, 157),
        Color::rgb(129, 15, 124),
        Color::rgb(77, 0, 75),
    ];

    pub const GN_BU: [Color; 9] = [
        Color::rgb(247, 252, 240),
        Color::rgb(224, 243, 219),
        Color::rgb(204, 235, 197),
        Color::rgb(168, 221, 181),
        Color::rgb(123, 204, 196),
        Color::rgb(78, 179, 211),
        Color::rgb(43, 140, 190),
        Color::rgb(8, 104, 172),
        Color::rgb(8, 64, 129),
    ];

    pub const GREENS: [Color; 9] = [
        Color::rgb(247, 252, 245),
        Color::rgb(229, 245, 224),
        Color::rgb(199, 233, 192),
        Color::rgb(161, 217, 155),
        Color::rgb(116, 196, 118),
        Color::rgb(65, 171, 93),
        Color::rgb(35, 139, 69),
        Color::rgb(0, 109, 44),
        Color::rgb(0, 68, 27),
    ];

    pub const GREYS: [Color; 9] = [
        Color::rgb(255, 255, 255),
        Color::rgb(240, 240, 240),
        Color::rgb(217, 217, 217),
        Color::rgb(189, 189, 189),
        Color::rgb(150, 150, 150),
        Color::rgb(115, 115, 115),
        Color::rgb(82, 82, 82),
        Color::rgb(37, 37, 37),
        Color::rgb(0, 0, 0),
    ];

    pub const ORANGES: [Color; 9] = [
        Color::rgb(255, 245, 235),
        Color::rgb(254, 230, 206),
        Color::rgb(253, 208, 162),
        Color::rgb(253, 174, 107),
        Color::rgb(253, 141, 60),
        Color::rgb(241, 105, 19),
        Color::rgb(217, 72, 1),
        Color::rgb(166, 54, 3),
        Color::rgb(127, 39, 4),
    ];

    pub const OR_RD: [Color; 9] = [
        Color::rgb(255, 247, 236),
        Color::rgb(254, 232, 200),
        Color::rgb(253, 212, 158),
        Color::rgb(253, 187, 132),
        Color::rgb(252, 141, 89),
        Color::rgb(239, 101, 72),
        Color::rgb(215, 48, 31),
        Color::rgb(179, 0, 0),
        Color::rgb(127, 0, 0),
    ];

    pub const PI_YG: [Color; 11] = [
        Color::rgb(142, 1, 82),
        Color::rgb(197, 27, 125),
        Color::rgb(222, 119, 174),
        Color::rgb(241, 182, 218),
        Color::rgb(253, 224, 239),
        Color::rgb(247, 247, 247),
        Color::rgb(230, 245, 208),
        Color::rgb(184, 225, 134),
        Color::rgb(127, 188, 65),
        Color::rgb(77, 146, 33),
        Color::rgb(39, 100, 25),
    ];

    pub const PR_GN: [Color; 11] = [
        Color::rgb(64, 0, 75),
        Color::rgb(118, 42, 131),
        Color::rgb(153, 112, 171),
        Color::rgb(194, 165, 207),
        Color::rgb(231, 212, 232),
        Color::rgb(247, 247, 247),
        Color::rgb(217, 240, 211),
        Color::rgb(166, 219, 160),
        Color::rgb(90, 174, 97),
        Color::rgb(27, 120, 55),
        Color::rgb(0, 68, 27),
    ];

    pub const PU_BU: [Color; 9] = [
        Color::rgb(255, 247, 251),
        Color::rgb(236, 231, 242),
        Color::rgb(208, 209, 230),
        Color::rgb(166, 189, 219),
        Color::rgb(116, 169, 207),
        Color::rgb(54, 144, 192),
        Color::rgb(5, 112, 176),
        Color::rgb(4, 90, 141),
        Color::rgb(2, 56, 88),
    ];

    pub const PU_BU_GN: [Color; 9] = [
        Color::rgb(255, 247, 251),
        Color::rgb(236, 226, 240),
        Color::rgb(208, 209, 230),
        Color::rgb(166, 189, 219),
        Color::rgb(103, 169, 207),
        Color::rgb(54, 144, 192),
        Color::rgb(2, 129, 138),
        Color::rgb(1, 108, 89),
        Color::rgb(1, 70, 54),
    ];

    pub const PU_OR: [Color; 11] = [
        Color::rgb(127, 59, 8),
        Color::rgb(179, 88, 6),
        Color::rgb(224, 130, 20),
        Color::rgb(253, 184, 99),
        Color::rgb(254, 224, 182),
        Color::rgb(247, 247, 247),
        Color::rgb(216, 218, 235),
        Color::rgb(178, 171, 210),
        Color::rgb(128, 115, 172),
        Color::rgb(84, 39, 136),
        Color::rgb(45, 0, 75),
    ];

    pub const PU_RD: [Color; 9] = [
        Color::rgb(247, 244, 249),
        Color::rgb(231, 225, 239),
        Color::rgb(212, 185, 218),
        Color::rgb(201, 148, 199),
        Color::rgb(223, 101, 176),
        Color::rgb(231, 41, 138),
        Color::rgb(206, 18, 86),
        Color::rgb(152, 0, 67),
        Color::rgb(103, 0, 31),
    ];

    pub const PURPLES: [Color; 9] = [
        Color::rgb(252, 251, 253),
        Color::rgb(239, 237, 245),
        Color::rgb(218, 218, 235),
        Color::rgb(188, 189, 220),
        Color::rgb(158, 154, 200),
        Color::rgb(128, 125, 186),
        Color::rgb(106, 81, 163),
        Color::rgb(84, 39, 143),
        Color::rgb(63, 0, 125),
    ];

    pub const RD_BU: [Color; 9] = [
        Color::rgb(252, 251, 253),
        Color::rgb(239, 237, 245),
        Color::rgb(218, 218, 235),
        Color::rgb(188, 189, 220),
        Color::rgb(158, 154, 200),
        Color::rgb(128, 125, 186),
        Color::rgb(106, 81, 163),
        Color::rgb(84, 39, 143),
        Color::rgb(63, 0, 125),
    ];

    pub const RD_GY: [Color; 11] = [
        Color::rgb(103, 0, 31),
        Color::rgb(178, 24, 43),
        Color::rgb(214, 96, 77),
        Color::rgb(244, 165, 130),
        Color::rgb(253, 219, 199),
        Color::rgb(255, 255, 255),
        Color::rgb(224, 224, 224),
        Color::rgb(186, 186, 186),
        Color::rgb(135, 135, 135),
        Color::rgb(77, 77, 77),
        Color::rgb(26, 26, 26),
    ];

    pub const RD_PU: [Color; 9] = [
        Color::rgb(255, 247, 243),
        Color::rgb(253, 224, 221),
        Color::rgb(252, 197, 192),
        Color::rgb(250, 159, 181),
        Color::rgb(247, 104, 161),
        Color::rgb(221, 52, 151),
        Color::rgb(174, 1, 126),
        Color::rgb(122, 1, 119),
        Color::rgb(73, 0, 106),
    ];

    pub const RD_YL_BU: [Color; 11] = [
        Color::rgb(165, 0, 38),
        Color::rgb(215, 48, 39),
        Color::rgb(244, 109, 67),
        Color::rgb(253, 174, 97),
        Color::rgb(254, 224, 144),
        Color::rgb(255, 255, 191),
        Color::rgb(224, 243, 248),
        Color::rgb(171, 217, 233),
        Color::rgb(116, 173, 209),
        Color::rgb(69, 117, 180),
        Color::rgb(49, 54, 149),
    ];

    pub const RD_YL_GN: [Color; 11] = [
        Color::rgb(165, 0, 38),
        Color::rgb(215, 48, 39),
        Color::rgb(244, 109, 67),
        Color::rgb(253, 174, 97),
        Color::rgb(254, 224, 139),
        Color::rgb(255, 255, 191),
        Color::rgb(217, 239, 139),
        Color::rgb(166, 217, 106),
        Color::rgb(102, 189, 99),
        Color::rgb(26, 152, 80),
        Color::rgb(0, 104, 55),
    ];

    pub const REDS: [Color; 9] = [
        Color::rgb(255, 245, 240),
        Color::rgb(254, 224, 210),
        Color::rgb(252, 187, 161),
        Color::rgb(252, 146, 114),
        Color::rgb(251, 106, 74),
        Color::rgb(239, 59, 44),
        Color::rgb(203, 24, 29),
        Color::rgb(165, 15, 21),
        Color::rgb(103, 0, 13),
    ];

    pub const SPECTRAL: [Color; 11] = [
        Color::rgb(158, 1, 66),
        Color::rgb(213, 62, 79),
        Color::rgb(244, 109, 67),
        Color::rgb(253, 174, 97),
        Color::rgb(254, 224, 139),
        Color::rgb(255, 255, 191),
        Color::rgb(230, 245, 152),
        Color::rgb(171, 221, 164),
        Color::rgb(102, 194, 165),
        Color::rgb(50, 136, 189),
        Color::rgb(94, 79, 162),
    ];

    pub const YL_GN: [Color; 9] = [
        Color::rgb(255, 255, 229),
        Color::rgb(247, 252, 185),
        Color::rgb(217, 240, 163),
        Color::rgb(173, 221, 142),
        Color::rgb(120, 198, 121),
        Color::rgb(65, 171, 93),
        Color::rgb(35, 132, 67),
        Color::rgb(0, 104, 55),
        Color::rgb(0, 69, 41),
    ];

    pub const YL_GN_BU: [Color; 9] = [
        Color::rgb(255, 255, 217),
        Color::rgb(237, 248, 177),
        Color::rgb(199, 233, 180),
        Color::rgb(127, 205, 187),
        Color::rgb(65, 182, 196),
        Color::rgb(29, 145, 192),
        Color::rgb(34, 94, 168),
        Color::rgb(37, 52, 148),
        Color::rgb(8, 29, 88),
    ];

    pub const YL_OR_BR: [Color; 9] = [
        Color::rgb(255, 255, 229),
        Color::rgb(255, 247, 188),
        Color::rgb(254, 227, 145),
        Color::rgb(254, 196, 79),
        Color::rgb(254, 153, 41),
        Color::rgb(236, 112, 20),
        Color::rgb(204, 76, 2),
        Color::rgb(153, 52, 4),
        Color::rgb(102, 37, 6),
    ];

    pub const YL_OR_RD: [Color; 9] = [
        Color::rgb(255, 255, 204),
        Color::rgb(255, 237, 160),
        Color::rgb(254, 217, 118),
        Color::rgb(254, 178, 76),
        Color::rgb(253, 141, 60),
        Color::rgb(252, 78, 42),
        Color::rgb(227, 26, 28),
        Color::rgb(189, 0, 38),
        Color::rgb(128, 0, 38),
    ];

    // Qualitative maps
    pub const ACCENT: [Color; 8] = [
        Color::rgb(127, 201, 127),
        Color::rgb(190, 174, 212),
        Color::rgb(253, 192, 134),
        Color::rgb(255, 255, 153),
        Color::rgb(56, 108, 176),
        Color::rgb(240, 2, 127),
        Color::rgb(191, 91, 23),
        Color::rgb(102, 102, 102),
    ];

    pub const DARK2: [Color; 8] = [
        Color::rgb(27, 158, 119),
        Color::rgb(217, 95, 2),
        Color::rgb(117, 112, 179),
        Color::rgb(231, 41, 138),
        Color::rgb(102, 166, 30),
        Color::rgb(230, 171, 2),
        Color::rgb(166, 118, 29),
        Color::rgb(102, 102, 102),
    ];

    pub const PAIRED: [Color; 12] = [
        Color::rgb(166, 206, 227),
        Color::rgb(31, 120, 180),
        Color::rgb(178, 223, 138),
        Color::rgb(51, 160, 44),
        Color::rgb(251, 154, 153),
        Color::rgb(227, 26, 28),
        Color::rgb(253, 191, 111),
        Color::rgb(255, 127, 0),
        Color::rgb(202, 178, 214),
        Color::rgb(106, 61, 154),
        Color::rgb(255, 255, 153),
        Color::rgb(177, 89, 40),
    ];

    pub const PASTEL1: [Color; 9] = [
        Color::rgb(251, 180, 174),
        Color::rgb(179, 205, 227),
        Color::rgb(204, 235, 197),
        Color::rgb(222, 203, 228),
        Color::rgb(254, 217, 166),
        Color::rgb(255, 255, 204),
        Color::rgb(229, 216, 189),
        Color::rgb(253, 218, 236),
        Color::rgb(242, 242, 242),
    ];

    pub const PASTEL2: [Color; 8] = [
        Color::rgb(179, 226, 205),
        Color::rgb(253, 205, 172),
        Color::rgb(203, 213, 232),
        Color::rgb(244, 202, 228),
        Color::rgb(230, 245, 201),
        Color::rgb(255, 242, 174),
        Color::rgb(241, 226, 204),
        Color::rgb(204, 204, 204),
    ];

    pub const SET1: [Color; 9] = [
        Color::rgb(228, 26, 28),
        Color::rgb(55, 126, 184),
        Color::rgb(77, 175, 74),
        Color::rgb(152, 78, 163),
        Color::rgb(255, 127, 0),
        Color::rgb(255, 255, 51),
        Color::rgb(166, 86, 40),
        Color::rgb(247, 129, 191),
        Color::rgb(153, 153, 153),
    ];

    pub const SET2: [Color; 8] = [
        Color::rgb(102, 194, 165),
        Color::rgb(252, 141, 98),
        Color::rgb(141, 160, 203),
        Color::rgb(231, 138, 195),
        Color::rgb(166, 216, 84),
        Color::rgb(255, 217, 47),
        Color::rgb(229, 196, 148),
        Color::rgb(179, 179, 179),
    ];

    pub const SET3: [Color; 12] = [
        Color::rgb(141, 211, 199),
        Color::rgb(255, 255, 179),
        Color::rgb(190, 186, 218),
        Color::rgb(251, 128, 114),
        Color::rgb(128, 177, 211),
        Color::rgb(253, 180, 98),
        Color::rgb(179, 222, 105),
        Color::rgb(252, 205, 229),
        Color::rgb(217, 217, 217),
        Color::rgb(188, 128, 189),
        Color::rgb(204, 235, 197),
        Color::rgb(255, 237, 111),
    ];

    // Qualitative maps from https://github.com/vega/vega/wiki/Scales
    pub const TAB10: [Color; 10] = [
        Color::rgb(31, 119, 180),  // #1f77b4
        Color::rgb(255, 127, 14),  // #ff7f0e
        Color::rgb(44, 160, 44),   // #2ca02c
        Color::rgb(214, 39, 40),   // #d62728
        Color::rgb(148, 103, 189), // #9467bd
        Color::rgb(140, 86, 75),   // #8c564b
        Color::rgb(227, 119, 194), // #e377c2
        Color::rgb(127, 127, 127), // #7f7f7f
        Color::rgb(188, 189, 34),  // #bcbd22
        Color::rgb(23, 190, 207),  // #17becf
    ];

    pub const TAB20: [Color; 20] = [
        Color::rgb(31, 119, 180),  // #1f77b4
        Color::rgb(174, 199, 232), // #aec7e8
        Color::rgb(255, 127, 14),  // #ff7f0e
        Color::rgb(255, 187, 120), // #ffbb78
        Color::rgb(44, 160, 44),   // #2ca02c
        Color::rgb(152, 223, 138), // #98df8a
        Color::rgb(214, 39, 40),   // #d62728
        Color::rgb(255, 152, 150), // #ff9896
        Color::rgb(148, 103, 189), // #9467bd
        Color::rgb(197, 176, 213), // #c5b0d5
        Color::rgb(140, 86, 75),   // #8c564b
        Color::rgb(196, 156, 148), // #c49c94
        Color::rgb(227, 119, 194), // #e377c2
        Color::rgb(247, 182, 210), // #f7b6d2
        Color::rgb(127, 127, 127), // #7f7f7f
        Color::rgb(199, 199, 199), // #c7c7c7
        Color::rgb(188, 189, 34),  // #bcbd22
        Color::rgb(219, 219, 141), // #dbdb8d
        Color::rgb(23, 190, 207),  // #17becf
        Color::rgb(158, 218, 229), // #9edae5
    ];

    pub const TAB20B: [Color; 20] = [
        Color::rgb(57, 59, 121),   // #393b79
        Color::rgb(82, 84, 163),   // #5254a3
        Color::rgb(107, 110, 207), // #6b6ecf
        Color::rgb(156, 158, 222), // #9c9ede
        Color::rgb(99, 121, 57),   // #637939
        Color::rgb(140, 162, 82),  // #8ca252
        Color::rgb(181, 207, 107), // #b5cf6b
        Color::rgb(206, 219, 156), // #cedb9c
        Color::rgb(140, 109, 49),  // #8c6d31
        Color::rgb(189, 158, 57),  // #bd9e39
        Color::rgb(231, 186, 82),  // #e7ba52
        Color::rgb(231, 203, 148), // #e7cb94
        Color::rgb(132, 60, 57),   // #843c39
        Color::rgb(173, 73, 74),   // #ad494a
        Color::rgb(214, 97, 107),  // #d6616b
        Color::rgb(231, 150, 156), // #e7969c
        Color::rgb(123, 65, 115),  // #7b4173
        Color::rgb(165, 81, 148),  // #a55194
        Color::rgb(206, 109, 189), // #ce6dbd
        Color::rgb(222, 158, 214), // #de9ed6
    ];

    pub const TAB20C: [Color; 20] = [
        Color::rgb(49, 130, 189),  // #3182bd
        Color::rgb(107, 174, 214), // #6baed6
        Color::rgb(158, 202, 225), // #9ecae1
        Color::rgb(198, 219, 239), // #c6dbef
        Color::rgb(230, 85, 13),   // #e6550d
        Color::rgb(253, 141, 60),  // #fd8d3c
        Color::rgb(253, 174, 107), // #fdae6b
        Color::rgb(253, 208, 162), // #fdd0a2
        Color::rgb(49, 163, 84),   // #31a354
        Color::rgb(116, 196, 118), // #74c476
        Color::rgb(161, 217, 155), // #a1d99b
        Color::rgb(199, 233, 192), // #c7e9c0
        Color::rgb(117, 107, 177), // #756bb1
        Color::rgb(158, 154, 200), // #9e9ac8
        Color::rgb(188, 189, 220), // #bcbddc
        Color::rgb(218, 218, 235), // #dadaeb
        Color::rgb(99, 99, 99),    // #636363
        Color::rgb(150, 150, 150), // #969696
        Color::rgb(189, 189, 189), // #bdbdbd
        Color::rgb(217, 217, 217), // #d9d9d9
    ];

    pub const TURBO: [Color; 256] = [
        Color::rgb(48, 18, 59),
        Color::rgb(50, 21, 67),
        Color::rgb(51, 24, 74),
        Color::rgb(52, 27, 81),
        Color::rgb(53, 30, 88),
        Color::rgb(54, 33, 95),
        Color::rgb(55, 36, 102),
        Color::rgb(56, 39, 109),
        Color::rgb(57, 42, 115),
        Color::rgb(58, 45, 121),
        Color::rgb(59, 47, 128),
        Color::rgb(60, 50, 134),
        Color::rgb(61, 53, 139),
        Color::rgb(62, 56, 145),
        Color::rgb(63, 59, 151),
        Color::rgb(63, 62, 156),
        Color::rgb(64, 64, 162),
        Color::rgb(65, 67, 167),
        Color::rgb(65, 70, 172),
        Color::rgb(66, 73, 177),
        Color::rgb(66, 75, 181),
        Color::rgb(67, 78, 186),
        Color::rgb(68, 81, 191),
        Color::rgb(68, 84, 195),
        Color::rgb(68, 86, 199),
        Color::rgb(69, 89, 203),
        Color::rgb(69, 92, 207),
        Color::rgb(69, 94, 211),
        Color::rgb(70, 97, 214),
        Color::rgb(70, 100, 218),
        Color::rgb(70, 102, 221),
        Color::rgb(70, 105, 224),
        Color::rgb(70, 107, 227),
        Color::rgb(71, 110, 230),
        Color::rgb(71, 113, 233),
        Color::rgb(71, 115, 235),
        Color::rgb(71, 118, 238),
        Color::rgb(71, 120, 240),
        Color::rgb(71, 123, 242),
        Color::rgb(70, 125, 244),
        Color::rgb(70, 128, 246),
        Color::rgb(70, 130, 248),
        Color::rgb(70, 133, 250),
        Color::rgb(70, 135, 251),
        Color::rgb(69, 138, 252),
        Color::rgb(69, 140, 253),
        Color::rgb(68, 143, 254),
        Color::rgb(67, 145, 254),
        Color::rgb(66, 148, 255),
        Color::rgb(65, 150, 255),
        Color::rgb(64, 153, 255),
        Color::rgb(62, 155, 254),
        Color::rgb(61, 158, 254),
        Color::rgb(59, 160, 253),
        Color::rgb(58, 163, 252),
        Color::rgb(56, 165, 251),
        Color::rgb(55, 168, 250),
        Color::rgb(53, 171, 248),
        Color::rgb(51, 173, 247),
        Color::rgb(49, 175, 245),
        Color::rgb(47, 178, 244),
        Color::rgb(46, 180, 242),
        Color::rgb(44, 183, 240),
        Color::rgb(42, 185, 238),
        Color::rgb(40, 188, 235),
        Color::rgb(39, 190, 233),
        Color::rgb(37, 192, 231),
        Color::rgb(35, 195, 228),
        Color::rgb(34, 197, 226),
        Color::rgb(32, 199, 223),
        Color::rgb(31, 201, 221),
        Color::rgb(30, 203, 218),
        Color::rgb(28, 205, 216),
        Color::rgb(27, 208, 213),
        Color::rgb(26, 210, 210),
        Color::rgb(26, 212, 208),
        Color::rgb(25, 213, 205),
        Color::rgb(24, 215, 202),
        Color::rgb(24, 217, 200),
        Color::rgb(24, 219, 197),
        Color::rgb(24, 221, 194),
        Color::rgb(24, 222, 192),
        Color::rgb(24, 224, 189),
        Color::rgb(25, 226, 187),
        Color::rgb(25, 227, 185),
        Color::rgb(26, 228, 182),
        Color::rgb(28, 230, 180),
        Color::rgb(29, 231, 178),
        Color::rgb(31, 233, 175),
        Color::rgb(32, 234, 172),
        Color::rgb(34, 235, 170),
        Color::rgb(37, 236, 167),
        Color::rgb(39, 238, 164),
        Color::rgb(42, 239, 161),
        Color::rgb(44, 240, 158),
        Color::rgb(47, 241, 155),
        Color::rgb(50, 242, 152),
        Color::rgb(53, 243, 148),
        Color::rgb(56, 244, 145),
        Color::rgb(60, 245, 142),
        Color::rgb(63, 246, 138),
        Color::rgb(67, 247, 135),
        Color::rgb(70, 248, 132),
        Color::rgb(74, 248, 128),
        Color::rgb(78, 249, 125),
        Color::rgb(82, 250, 122),
        Color::rgb(85, 250, 118),
        Color::rgb(89, 251, 115),
        Color::rgb(93, 252, 111),
        Color::rgb(97, 252, 108),
        Color::rgb(101, 253, 105),
        Color::rgb(105, 253, 102),
        Color::rgb(109, 254, 98),
        Color::rgb(113, 254, 95),
        Color::rgb(117, 254, 92),
        Color::rgb(121, 254, 89),
        Color::rgb(125, 255, 86),
        Color::rgb(128, 255, 83),
        Color::rgb(132, 255, 81),
        Color::rgb(136, 255, 78),
        Color::rgb(139, 255, 75),
        Color::rgb(143, 255, 73),
        Color::rgb(146, 255, 71),
        Color::rgb(150, 254, 68),
        Color::rgb(153, 254, 66),
        Color::rgb(156, 254, 64),
        Color::rgb(159, 253, 63),
        Color::rgb(161, 253, 61),
        Color::rgb(164, 252, 60),
        Color::rgb(167, 252, 58),
        Color::rgb(169, 251, 57),
        Color::rgb(172, 251, 56),
        Color::rgb(175, 250, 55),
        Color::rgb(177, 249, 54),
        Color::rgb(180, 248, 54),
        Color::rgb(183, 247, 53),
        Color::rgb(185, 246, 53),
        Color::rgb(188, 245, 52),
        Color::rgb(190, 244, 52),
        Color::rgb(193, 243, 52),
        Color::rgb(195, 241, 52),
        Color::rgb(198, 240, 52),
        Color::rgb(200, 239, 52),
        Color::rgb(203, 237, 52),
        Color::rgb(205, 236, 52),
        Color::rgb(208, 234, 52),
        Color::rgb(210, 233, 53),
        Color::rgb(212, 231, 53),
        Color::rgb(215, 229, 53),
        Color::rgb(217, 228, 54),
        Color::rgb(219, 226, 54),
        Color::rgb(221, 224, 55),
        Color::rgb(223, 223, 55),
        Color::rgb(225, 221, 55),
        Color::rgb(227, 219, 56),
        Color::rgb(229, 217, 56),
        Color::rgb(231, 215, 57),
        Color::rgb(233, 213, 57),
        Color::rgb(235, 211, 57),
        Color::rgb(236, 209, 58),
        Color::rgb(238, 207, 58),
        Color::rgb(239, 205, 58),
        Color::rgb(241, 203, 58),
        Color::rgb(242, 201, 58),
        Color::rgb(244, 199, 58),
        Color::rgb(245, 197, 58),
        Color::rgb(246, 195, 58),
        Color::rgb(247, 193, 58),
        Color::rgb(248, 190, 57),
        Color::rgb(249, 188, 57),
        Color::rgb(250, 186, 57),
        Color::rgb(251, 184, 56),
        Color::rgb(251, 182, 55),
        Color::rgb(252, 179, 54),
        Color::rgb(252, 177, 54),
        Color::rgb(253, 174, 53),
        Color::rgb(253, 172, 52),
        Color::rgb(254, 169, 51),
        Color::rgb(254, 167, 50),
        Color::rgb(254, 164, 49),
        Color::rgb(254, 161, 48),
        Color::rgb(254, 158, 47),
        Color::rgb(254, 155, 45),
        Color::rgb(254, 153, 44),
        Color::rgb(254, 150, 43),
        Color::rgb(254, 147, 42),
        Color::rgb(254, 144, 41),
        Color::rgb(253, 141, 39),
        Color::rgb(253, 138, 38),
        Color::rgb(252, 135, 37),
        Color::rgb(252, 132, 35),
        Color::rgb(251, 129, 34),
        Color::rgb(251, 126, 33),
        Color::rgb(250, 123, 31),
        Color::rgb(249, 120, 30),
        Color::rgb(249, 117, 29),
        Color::rgb(248, 114, 28),
        Color::rgb(247, 111, 26),
        Color::rgb(246, 108, 25),
        Color::rgb(245, 105, 24),
        Color::rgb(244, 102, 23),
        Color::rgb(243, 99, 21),
        Color::rgb(242, 96, 20),
        Color::rgb(241, 93, 19),
        Color::rgb(240, 91, 18),
        Color::rgb(239, 88, 17),
        Color::rgb(237, 85, 16),
        Color::rgb(236, 83, 15),
        Color::rgb(235, 80, 14),
        Color::rgb(234, 78, 13),
        Color::rgb(232, 75, 12),
        Color::rgb(231, 73, 12),
        Color::rgb(229, 71, 11),
        Color::rgb(228, 69, 10),
        Color::rgb(226, 67, 10),
        Color::rgb(225, 65, 9),
        Color::rgb(223, 63, 8),
        Color::rgb(221, 61, 8),
        Color::rgb(220, 59, 7),
        Color::rgb(218, 57, 7),
        Color::rgb(216, 55, 6),
        Color::rgb(214, 53, 6),
        Color::rgb(212, 51, 5),
        Color::rgb(210, 49, 5),
        Color::rgb(208, 47, 5),
        Color::rgb(206, 45, 4),
        Color::rgb(204, 43, 4),
        Color::rgb(202, 42, 4),
        Color::rgb(200, 40, 3),
        Color::rgb(197, 38, 3),
        Color::rgb(195, 37, 3),
        Color::rgb(193, 35, 2),
        Color::rgb(190, 33, 2),
        Color::rgb(188, 32, 2),
        Color::rgb(185, 30, 2),
        Color::rgb(183, 29, 2),
        Color::rgb(180, 27, 1),
        Color::rgb(178, 26, 1),
        Color::rgb(175, 24, 1),
        Color::rgb(172, 23, 1),
        Color::rgb(169, 22, 1),
        Color::rgb(167, 20, 1),
        Color::rgb(164, 19, 1),
        Color::rgb(161, 18, 1),
        Color::rgb(158, 16, 1),
        Color::rgb(155, 15, 1),
        Color::rgb(152, 14, 1),
        Color::rgb(149, 13, 1),
        Color::rgb(146, 11, 1),
        Color::rgb(142, 10, 1),
        Color::rgb(139, 9, 2),
        Color::rgb(136, 8, 2),
        Color::rgb(133, 7, 2),
        Color::rgb(129, 6, 2),
        Color::rgb(126, 5, 2),
        Color::rgb(122, 4, 3),
    ];

    // matplotlib viridis, 256 entries.
    pub const VIRIDIS: [Color; 256] = [
        Color::rgb(68, 1, 84),
        Color::rgb(68, 2, 86),
        Color::rgb(69, 4, 87),
        Color::rgb(69, 5, 89),
        Color::rgb(70, 7, 90),
        Color::rgb(70, 8, 92),
        Color::rgb(70, 10, 93),
        Color::rgb(70, 11, 94),
        Color::rgb(71, 13, 96),
        Color::rgb(71, 14, 97),
        Color::rgb(71, 16, 99),
        Color::rgb(71, 17, 100),
        Color::rgb(71, 19, 101),
        Color::rgb(72, 20, 103),
        Color::rgb(72, 22, 104),
        Color::rgb(72, 23, 105),
        Color::rgb(72, 24, 106),
        Color::rgb(72, 26, 108),
        Color::rgb(72, 27, 109),
        Color::rgb(72, 28, 110),
        Color::rgb(72, 29, 111),
        Color::rgb(72, 31, 112),
        Color::rgb(72, 32, 113),
        Color::rgb(72, 33, 115),
        Color::rgb(72, 35, 116),
        Color::rgb(72, 36, 117),
        Color::rgb(72, 37, 118),
        Color::rgb(72, 38, 119),
        Color::rgb(72, 40, 120),
        Color::rgb(72, 41, 121),
        Color::rgb(71, 42, 122),
        Color::rgb(71, 44, 122),
        Color::rgb(71, 45, 123),
        Color::rgb(71, 46, 124),
        Color::rgb(71, 47, 125),
        Color::rgb(70, 48, 126),
        Color::rgb(70, 50, 126),
        Color::rgb(70, 51, 127),
        Color::rgb(70, 52, 128),
        Color::rgb(69, 53, 129),
        Color::rgb(69, 55, 129),
        Color::rgb(69, 56, 130),
        Color::rgb(68, 57, 131),
        Color::rgb(68, 58, 131),
        Color::rgb(68, 59, 132),
        Color::rgb(67, 61, 132),
        Color::rgb(67, 62, 133),
        Color::rgb(66, 63, 133),
        Color::rgb(66, 64, 134),
        Color::rgb(66, 65, 134),
        Color::rgb(65, 66, 135),
        Color::rgb(65, 68, 135),
        Color::rgb(64, 69, 136),
        Color::rgb(64, 70, 136),
        Color::rgb(63, 71, 136),
        Color::rgb(63, 72, 137),
        Color::rgb(62, 73, 137),
        Color::rgb(62, 74, 137),
        Color::rgb(62, 76, 138),
        Color::rgb(61, 77, 138),
        Color::rgb(61, 78, 138),
        Color::rgb(60, 79, 138),
        Color::rgb(60, 80, 139),
        Color::rgb(59, 81, 139),
        Color::rgb(59, 82, 139),
        Color::rgb(58, 83, 139),
        Color::rgb(58, 84, 140),
        Color::rgb(57, 85, 140),
        Color::rgb(57, 86, 140),
        Color::rgb(56, 88, 140),
        Color::rgb(56, 89, 140),
        Color::rgb(55, 90, 140),
        Color::rgb(55, 91, 141),
        Color::rgb(54, 92, 141),
        Color::rgb(54, 93, 141),
        Color::rgb(53, 94, 141),
        Color::rgb(53, 95, 141),
        Color::rgb(52, 96, 141),
        Color::rgb(52, 97, 141),
        Color::rgb(51, 98, 141),
        Color::rgb(51, 99, 141),
        Color::rgb(50, 100, 142),
        Color::rgb(50, 101, 142),
        Color::rgb(49, 102, 142),
        Color::rgb(49, 103, 142),
        Color::rgb(49, 104, 142),
        Color::rgb(48, 105, 142),
        Color::rgb(48, 106, 142),
        Color::rgb(47, 107, 142),
        Color::rgb(47, 108, 142),
        Color::rgb(46, 109, 142),
        Color::rgb(46, 110, 142),
        Color::rgb(46, 111, 142),
        Color::rgb(45, 112, 142),
        Color::rgb(45, 113, 142),
        Color::rgb(44, 113, 142),
        Color::rgb(44, 114, 142),
        Color::rgb(44, 115, 142),
        Color::rgb(43, 116, 142),
        Color::rgb(43, 117, 142),
        Color::rgb(42, 118, 142),
        Color::rgb(42, 119, 142),
        Color::rgb(42, 120, 142),
        Color::rgb(41, 121, 142),
        Color::rgb(41, 122, 142),
        Color::rgb(41, 123, 142),
        Color::rgb(40, 124, 142),
        Color::rgb(40, 125, 142),
        Color::rgb(39, 126, 142),
        Color::rgb(39, 127, 142),
        Color::rgb(39, 128, 142),
        Color::rgb(38, 129, 142),
        Color::rgb(38, 130, 142),
        Color::rgb(38, 130, 142),
        Color::rgb(37, 131, 142),
        Color::rgb(37, 132, 142),
        Color::rgb(37, 133, 142),
        Color::rgb(36, 134, 142),
        Color::rgb(36, 135, 142),
        Color::rgb(35, 136, 142),
        Color::rgb(35, 137, 142),
        Color::rgb(35, 138, 141),
        Color::rgb(34, 139, 141),
        Color::rgb(34, 140, 141),
        Color::rgb(34, 141, 141),
        Color::rgb(33, 142, 141),
        Color::rgb(33, 143, 141),
        Color::rgb(33, 144, 141),
        Color::rgb(33, 145, 140),
        Color::rgb(32, 146, 140),
        Color::rgb(32, 146, 140),
        Color::rgb(32, 147, 140),
        Color::rgb(31, 148, 140),
        Color::rgb(31, 149, 139),
        Color::rgb(31, 150, 139),
        Color::rgb(31, 151, 139),
        Color::rgb(31, 152, 139),
        Color::rgb(31, 153, 138),
        Color::rgb(31, 154, 138),
        Color::rgb(30, 155, 138),
        Color::rgb(30, 156, 137),
        Color::rgb(30, 157, 137),
        Color::rgb(31, 158, 137),
        Color::rgb(31, 159, 136),
        Color::rgb(31, 160, 136),
        Color::rgb(31, 161, 136),
        Color::rgb(31, 161, 135),
        Color::rgb(31, 162, 135),
        Color::rgb(32, 163, 134),
        Color::rgb(32, 164, 134),
        Color::rgb(33, 165, 133),
        Color::rgb(33, 166, 133),
        Color::rgb(34, 167, 133),
        Color::rgb(34, 168, 132),
        Color::rgb(35, 169, 131),
        Color::rgb(36, 170, 131),
        Color::rgb(37, 171, 130),
        Color::rgb(37, 172, 130),
        Color::rgb(38, 173, 129),
        Color::rgb(39, 173, 129),
        Color::rgb(40, 174, 128),
        Color::rgb(41, 175, 127),
        Color::rgb(42, 176, 127),
        Color::rgb(44, 177, 126),
        Color::rgb(45, 178, 125),
        Color::rgb(46, 179, 124),
        Color::rgb(47, 180, 124),
        Color::rgb(49, 181, 123),
        Color::rgb(50, 182, 122),
        Color::rgb(52, 182, 121),
        Color::rgb(53, 183, 121),
        Color::rgb(55, 184, 120),
        Color::rgb(56, 185, 119),
        Color::rgb(58, 186, 118),
        Color::rgb(59, 187, 117),
        Color::rgb(61, 188, 116),
        Color::rgb(63, 188, 115),
        Color::rgb(64, 189, 114),
        Color::rgb(66, 190, 113),
        Color::rgb(68, 191, 112),
        Color::rgb(70, 192, 111),
        Color::rgb(72, 193, 110),
        Color::rgb(74, 193, 109),
        Color::rgb(76, 194, 108),
        Color::rgb(78, 195, 107),
        Color::rgb(80, 196, 106),
        Color::rgb(82, 197, 105),
        Color::rgb(84, 197, 104),
        Color::rgb(86, 198, 103),
        Color::rgb(88, 199, 101),
        Color::rgb(90, 200, 100),
        Color::rgb(92, 200, 99),
        Color::rgb(94, 201, 98),
        Color::rgb(96, 202, 96),
        Color::rgb(99, 203, 95),
        Color::rgb(101, 203, 94),
        Color::rgb(103, 204, 92),
        Color::rgb(105, 205, 91),
        Color::rgb(108, 205, 90),
        Color::rgb(110, 206, 88),
        Color::rgb(112, 207, 87),
        Color::rgb(115, 208, 86),
        Color::rgb(117, 208, 84),
        Color::rgb(119, 209, 83),
        Color::rgb(122, 209, 81),
        Color::rgb(124, 210, 80),
        Color::rgb(127, 211, 78),
        Color::rgb(129, 211, 77),
        Color::rgb(132, 212, 75),
        Color::rgb(134, 213, 73),
        Color::rgb(137, 213, 72),
        Color::rgb(139, 214, 70),
        Color::rgb(142, 214, 69),
        Color::rgb(144, 215, 67),
        Color::rgb(147, 215, 65),
        Color::rgb(149, 216, 64),
        Color::rgb(152, 216, 62),
        Color::rgb(155, 217, 60),
        Color::rgb(157, 217, 59),
        Color::rgb(160, 218, 57),
        Color::rgb(162, 218, 55),
        Color::rgb(165, 219, 54),
        Color::rgb(168, 219, 52),
        Color::rgb(170, 220, 50),
        Color::rgb(173, 220, 48),
        Color::rgb(176, 221, 47),
        Color::rgb(178, 221, 45),
        Color::rgb(181, 222, 43),
        Color::rgb(184, 222, 41),
        Color::rgb(186, 222, 40),
        Color::rgb(189, 223, 38),
        Color::rgb(192, 223, 37),
        Color::rgb(194, 223, 35),
        Color::rgb(197, 224, 33),
        Color::rgb(200, 224, 32),
        Color::rgb(202, 225, 31),
        Color::rgb(205, 225, 29),
        Color::rgb(208, 225, 28),
        Color::rgb(210, 226, 27),
        Color::rgb(213, 226, 26),
        Color::rgb(216, 226, 25),
        Color::rgb(218, 227, 25),
        Color::rgb(221, 227, 24),
        Color::rgb(223, 227, 24),
        Color::rgb(226, 228, 24),
        Color::rgb(229, 228, 25),
        Color::rgb(231, 228, 25),
        Color::rgb(234, 229, 26),
        Color::rgb(236, 229, 27),
        Color::rgb(239, 229, 28),
        Color::rgb(241, 229, 29),
        Color::rgb(244, 230, 30),
        Color::rgb(246, 230, 32),
        Color::rgb(248, 230, 33),
        Color::rgb(251, 231, 35),
        Color::rgb(253, 231, 37),
    ];

    // matplotlib plasma, 256 entries.
    pub const PLASMA: [Color; 256] = [
        Color::rgb(13, 8, 135),
        Color::rgb(16, 7, 136),
        Color::rgb(19, 7, 137),
        Color::rgb(22, 7, 138),
        Color::rgb(25, 6, 140),
        Color::rgb(27, 6, 141),
        Color::rgb(29, 6, 142),
        Color::rgb(32, 6, 143),
        Color::rgb(34, 6, 144),
        Color::rgb(36, 6, 145),
        Color::rgb(38, 5, 145),
        Color::rgb(40, 5, 146),
        Color::rgb(42, 5, 147),
        Color::rgb(44, 5, 148),
        Color::rgb(46, 5, 149),
        Color::rgb(47, 5, 150),
        Color::rgb(49, 5, 151),
        Color::rgb(51, 5, 151),
        Color::rgb(53, 4, 152),
        Color::rgb(55, 4, 153),
        Color::rgb(56, 4, 154),
        Color::rgb(58, 4, 154),
        Color::rgb(60, 4, 155),
        Color::rgb(62, 4, 156),
        Color::rgb(63, 4, 156),
        Color::rgb(65, 4, 157),
        Color::rgb(67, 3, 158),
        Color::rgb(68, 3, 158),
        Color::rgb(70, 3, 159),
        Color::rgb(72, 3, 159),
        Color::rgb(73, 3, 160),
        Color::rgb(75, 3, 161),
        Color::rgb(76, 2, 161),
        Color::rgb(78, 2, 162),
        Color::rgb(80, 2, 162),
        Color::rgb(81, 2, 163),
        Color::rgb(83, 2, 163),
        Color::rgb(85, 2, 164),
        Color::rgb(86, 1, 164),
        Color::rgb(88, 1, 164),
        Color::rgb(89, 1, 165),
        Color::rgb(91, 1, 165),
        Color::rgb(92, 1, 166),
        Color::rgb(94, 1, 166),
        Color::rgb(96, 1, 166),
        Color::rgb(97, 0, 167),
        Color::rgb(99, 0, 167),
        Color::rgb(100, 0, 167),
        Color::rgb(102, 0, 167),
        Color::rgb(103, 0, 168),
        Color::rgb(105, 0, 168),
        Color::rgb(106, 0, 168),
        Color::rgb(108, 0, 168),
        Color::rgb(110, 0, 168),
        Color::rgb(111, 0, 168),
        Color::rgb(113, 0, 168),
        Color::rgb(114, 1, 168),
        Color::rgb(116, 1, 168),
        Color::rgb(117, 1, 168),
        Color::rgb(119, 1, 168),
        Color::rgb(120, 1, 168),
        Color::rgb(122, 2, 168),
        Color::rgb(123, 2, 168),
        Color::rgb(125, 3, 168),
        Color::rgb(126, 3, 168),
        Color::rgb(128, 4, 168),
        Color::rgb(129, 4, 167),
        Color::rgb(131, 5, 167),
        Color::rgb(132, 5, 167),
        Color::rgb(134, 6, 166),
        Color::rgb(135, 7, 166),
        Color::rgb(136, 8, 166),
        Color::rgb(138, 9, 165),
        Color::rgb(139, 10, 165),
        Color::rgb(141, 11, 165),
        Color::rgb(142, 12, 164),
        Color::rgb(143, 13, 164),
        Color::rgb(145, 14, 163),
        Color::rgb(146, 15, 163),
        Color::rgb(148, 16, 162),
        Color::rgb(149, 17, 161),
        Color::rgb(150, 19, 161),
        Color::rgb(152, 20, 160),
        Color::rgb(153, 21, 159),
        Color::rgb(154, 22, 159),
        Color::rgb(156, 23, 158),
        Color::rgb(157, 24, 157),
        Color::rgb(158, 25, 157),
        Color::rgb(160, 26, 156),
        Color::rgb(161, 27, 155),
        Color::rgb(162, 29, 154),
        Color::rgb(163, 30, 154),
        Color::rgb(165, 31, 153),
        Color::rgb(166, 32, 152),
        Color::rgb(167, 33, 151),
        Color::rgb(168, 34, 150),
        Color::rgb(170, 35, 149),
        Color::rgb(171, 36, 148),
        Color::rgb(172, 38, 148),
        Color::rgb(173, 39, 147),
        Color::rgb(174, 40, 146),
        Color::rgb(176, 41, 145),
        Color::rgb(177, 42, 144),
        Color::rgb(178, 43, 143),
        Color::rgb(179, 44, 142),
        Color::rgb(180, 46, 141),
        Color::rgb(181, 47, 140),
        Color::rgb(182, 48, 139),
        Color::rgb(183, 49, 138),
        Color::rgb(184, 50, 137),
        Color::rgb(186, 51, 136),
        Color::rgb(187, 52, 136),
        Color::rgb(188, 53, 135),
        Color::rgb(189, 55, 134),
        Color::rgb(190, 56, 133),
        Color::rgb(191, 57, 132),
        Color::rgb(192, 58, 131),
        Color::rgb(193, 59, 130),
        Color::rgb(194, 60, 129),
        Color::rgb(195, 61, 128),
        Color::rgb(196, 62, 127),
        Color::rgb(197, 64, 126),
        Color::rgb(198, 65, 125),
        Color::rgb(199, 66, 124),
        Color::rgb(200, 67, 123),
        Color::rgb(201, 68, 122),
        Color::rgb(202, 69, 122),
        Color::rgb(203, 70, 121),
        Color::rgb(204, 71, 120),
        Color::rgb(204, 73, 119),
        Color::rgb(205, 74, 118),
        Color::rgb(206, 75, 117),
        Color::rgb(207, 76, 116),
        Color::rgb(208, 77, 115),
        Color::rgb(209, 78, 114),
        Color::rgb(210, 79, 113),
        Color::rgb(211, 81, 113),
        Color::rgb(212, 82, 112),
        Color::rgb(213, 83, 111),
        Color::rgb(213, 84, 110),
        Color::rgb(214, 85, 109),
        Color::rgb(215, 86, 108),
        Color::rgb(216, 87, 107),
        Color::rgb(217, 88, 106),
        Color::rgb(218, 90, 106),
        Color::rgb(218, 91, 105),
        Color::rgb(219, 92, 104),
        Color::rgb(220, 93, 103),
        Color::rgb(221, 94, 102),
        Color::rgb(222, 95, 101),
        Color::rgb(222, 97, 100),
        Color::rgb(223, 98, 99),
        Color::rgb(224, 99, 99),
        Color::rgb(225, 100, 98),
        Color::rgb(226, 101, 97),
        Color::rgb(226, 102, 96),
        Color::rgb(227, 104, 95),
        Color::rgb(228, 105, 94),
        Color::rgb(229, 106, 93),
        Color::rgb(229, 107, 93),
        Color::rgb(230, 108, 92),
        Color::rgb(231, 110, 91),
        Color::rgb(231, 111, 90),
        Color::rgb(232, 112, 89),
        Color::rgb(233, 113, 88),
        Color::rgb(233, 114, 87),
        Color::rgb(234, 116, 87),
        Color::rgb(235, 117, 86),
        Color::rgb(235, 118, 85),
        Color::rgb(236, 119, 84),
        Color::rgb(237, 121, 83),
        Color::rgb(237, 122, 82),
        Color::rgb(238, 123, 81),
        Color::rgb(239, 124, 81),
        Color::rgb(239, 126, 80),
        Color::rgb(240, 127, 79),
        Color::rgb(240, 128, 78),
        Color::rgb(241, 129, 77),
        Color::rgb(241, 131, 76),
        Color::rgb(242, 132, 75),
        Color::rgb(243, 133, 75),
        Color::rgb(243, 135, 74),
        Color::rgb(244, 136, 73),
        Color::rgb(244, 137, 72),
        Color::rgb(245, 139, 71),
        Color::rgb(245, 140, 70),
        Color::rgb(246, 141, 69),
        Color::rgb(246, 143, 68),
        Color::rgb(247, 144, 68),
        Color::rgb(247, 145, 67),
        Color::rgb(247, 147, 66),
        Color::rgb(248, 148, 65),
        Color::rgb(248, 149, 64),
        Color::rgb(249, 151, 63),
        Color::rgb(249, 152, 62),
        Color::rgb(249, 154, 62),
        Color::rgb(250, 155, 61),
        Color::rgb(250, 156, 60),
        Color::rgb(250, 158, 59),
        Color::rgb(251, 159, 58),
        Color::rgb(251, 161, 57),
        Color::rgb(251, 162, 56),
        Color::rgb(252, 163, 56),
        Color::rgb(252, 165, 55),
        Color::rgb(252, 166, 54),
        Color::rgb(252, 168, 53),
        Color::rgb(252, 169, 52),
        Color::rgb(253, 171, 51),
        Color::rgb(253, 172, 51),
        Color::rgb(253, 174, 50),
        Color::rgb(253, 175, 49),
        Color::rgb(253, 177, 48),
        Color::rgb(253, 178, 47),
        Color::rgb(253, 180, 47),
        Color::rgb(253, 181, 46),
        Color::rgb(254, 183, 45),
        Color::rgb(254, 184, 44),
        Color::rgb(254, 186, 44),
        Color::rgb(254, 187, 43),
        Color::rgb(254, 189, 42),
        Color::rgb(254, 190, 42),
        Color::rgb(254, 192, 41),
        Color::rgb(253, 194, 41),
        Color::rgb(253, 195, 40),
        Color::rgb(253, 197, 39),
        Color::rgb(253, 198, 39),
        Color::rgb(253, 200, 39),
        Color::rgb(253, 202, 38),
        Color::rgb(253, 203, 38),
        Color::rgb(252, 205, 37),
        Color::rgb(252, 206, 37),
        Color::rgb(252, 208, 37),
        Color::rgb(252, 210, 37),
        Color::rgb(251, 211, 36),
        Color::rgb(251, 213, 36),
        Color::rgb(251, 215, 36),
        Color::rgb(250, 216, 36),
        Color::rgb(250, 218, 36),
        Color::rgb(249, 220, 36),
        Color::rgb(249, 221, 37),
        Color::rgb(248, 223, 37),
        Color::rgb(248, 225, 37),
        Color::rgb(247, 226, 37),
        Color::rgb(247, 228, 37),
        Color::rgb(246, 230, 38),
        Color::rgb(246, 232, 38),
        Color::rgb(245, 233, 38),
        Color::rgb(245, 235, 39),
        Color::rgb(244, 237, 39),
        Color::rgb(243, 238, 39),
        Color::rgb(243, 240, 39),
        Color::rgb(242, 242, 39),
        Color::rgb(241, 244, 38),
        Color::rgb(241, 245, 37),
        Color::rgb(240, 247, 36),
        Color::rgb(240, 249, 33),
    ];

    // matplotlib inferno, 256 entries.
    pub const INFERNO: [Color; 256] = [
        Color::rgb(0, 0, 4),
        Color::rgb(1, 0, 5),
        Color::rgb(1, 1, 6),
        Color::rgb(1, 1, 8),
        Color::rgb(2, 1, 10),
        Color::rgb(2, 2, 12),
        Color::rgb(2, 2, 14),
        Color::rgb(3, 2, 16),
        Color::rgb(4, 3, 18),
        Color::rgb(4, 3, 20),
        Color::rgb(5, 4, 23),
        Color::rgb(6, 4, 25),
        Color::rgb(7, 5, 27),
        Color::rgb(8, 5, 29),
        Color::rgb(9, 6, 31),
        Color::rgb(10, 7, 34),
        Color::rgb(11, 7, 36),
        Color::rgb(12, 8, 38),
        Color::rgb(13, 8, 41),
        Color::rgb(14, 9, 43),
        Color::rgb(16, 9, 45),
        Color::rgb(17, 10, 48),
        Color::rgb(18, 10, 50),
        Color::rgb(20, 11, 52),
        Color::rgb(21, 11, 55),
        Color::rgb(22, 11, 57),
        Color::rgb(24, 12, 60),
        Color::rgb(25, 12, 62),
        Color::rgb(27, 12, 65),
        Color::rgb(28, 12, 67),
        Color::rgb(30, 12, 69),
        Color::rgb(31, 12, 72),
        Color::rgb(33, 12, 74),
        Color::rgb(35, 12, 76),
        Color::rgb(36, 12, 79),
        Color::rgb(38, 12, 81),
        Color::rgb(40, 11, 83),
        Color::rgb(41, 11, 85),
        Color::rgb(43, 11, 87),
        Color::rgb(45, 11, 89),
        Color::rgb(47, 10, 91),
        Color::rgb(49, 10, 92),
        Color::rgb(50, 10, 94),
        Color::rgb(52, 10, 95),
        Color::rgb(54, 9, 97),
        Color::rgb(56, 9, 98),
        Color::rgb(57, 9, 99),
        Color::rgb(59, 9, 100),
        Color::rgb(61, 9, 101),
        Color::rgb(62, 9, 102),
        Color::rgb(64, 10, 103),
        Color::rgb(66, 10, 104),
        Color::rgb(68, 10, 104),
        Color::rgb(69, 10, 105),
        Color::rgb(71, 11, 106),
        Color::rgb(73, 11, 106),
        Color::rgb(74, 12, 107),
        Color::rgb(76, 12, 107),
        Color::rgb(77, 13, 108),
        Color::rgb(79, 13, 108),
        Color::rgb(81, 14, 108),
        Color::rgb(82, 14, 109),
        Color::rgb(84, 15, 109),
        Color::rgb(85, 15, 109),
        Color::rgb(87, 16, 110),
        Color::rgb(89, 16, 110),
        Color::rgb(90, 17, 110),
        Color::rgb(92, 18, 110),
        Color::rgb(93, 18, 110),
        Color::rgb(95, 19, 110),
        Color::rgb(97, 19, 110),
        Color::rgb(98, 20, 110),
        Color::rgb(100, 21, 110),
        Color::rgb(101, 21, 110),
        Color::rgb(103, 22, 110),
        Color::rgb(105, 22, 110),
        Color::rgb(106, 23, 110),
        Color::rgb(108, 24, 110),
        Color::rgb(109, 24, 110),
        Color::rgb(111, 25, 110),
        Color::rgb(113, 25, 110),
        Color::rgb(114, 26, 110),
        Color::rgb(116, 26, 110),
        Color::rgb(117, 27, 110),
        Color::rgb(119, 28, 109),
        Color::rgb(120, 28, 109),
        Color::rgb(122, 29, 109),
        Color::rgb(124, 29, 109),
        Color::rgb(125, 30, 109),
        Color::rgb(127, 30, 108),
        Color::rgb(128, 31, 108),
        Color::rgb(130, 32, 108),
        Color::rgb(132, 32, 107),
        Color::rgb(133, 33, 107),
        Color::rgb(135, 33, 107),
        Color::rgb(136, 34, 106),
        Color::rgb(138, 34, 106),
        Color::rgb(140, 35, 105),
        Color::rgb(141, 35, 105),
        Color::rgb(143, 36, 105),
        Color::rgb(144, 37, 104),
        Color::rgb(146, 37, 104),
        Color::rgb(147, 38, 103),
        Color::rgb(149, 38, 103),
        Color::rgb(151, 39, 102),
        Color::rgb(152, 39, 102),
        Color::rgb(154, 40, 101),
        Color::rgb(155, 41, 100),
        Color::rgb(157, 41, 100),
        Color::rgb(159, 42, 99),
        Color::rgb(160, 42, 99),
        Color::rgb(162, 43, 98),
        Color::rgb(163, 44, 97),
        Color::rgb(165, 44, 96),
        Color::rgb(166, 45, 96),
        Color::rgb(168, 46, 95),
        Color::rgb(169, 46, 94),
        Color::rgb(171, 47, 94),
        Color::rgb(173, 48, 93),
        Color::rgb(174, 48, 92),
        Color::rgb(176, 49, 91),
        Color::rgb(177, 50, 90),
        Color::rgb(179, 50, 90),
        Color::rgb(180, 51, 89),
        Color::rgb(182, 52, 88),
        Color::rgb(183, 53, 87),
        Color::rgb(185, 53, 86),
        Color::rgb(186, 54, 85),
        Color::rgb(188, 55, 84),
        Color::rgb(189, 56, 83),
        Color::rgb(191, 57, 82),
        Color::rgb(192, 58, 81),
        Color::rgb(193, 58, 80),
        Color::rgb(195, 59, 79),
        Color::rgb(196, 60, 78),
        Color::rgb(198, 61, 77),
        Color::rgb(199, 62, 76),
        Color::rgb(200, 63, 75),
        Color::rgb(202, 64, 74),
        Color::rgb(203, 65, 73),
        Color::rgb(204, 66, 72),
        Color::rgb(206, 67, 71),
        Color::rgb(207, 68, 70),
        Color::rgb(208, 69, 69),
        Color::rgb(210, 70, 68),
        Color::rgb(211, 71, 67),
        Color::rgb(212, 72, 66),
        Color::rgb(213, 74, 65),
        Color::rgb(215, 75, 63),
        Color::rgb(216, 76, 62),
        Color::rgb(217, 77, 61),
        Color::rgb(218, 78, 60),
        Color::rgb(219, 80, 59),
        Color::rgb(221, 81, 58),
        Color::rgb(222, 82, 56),
        Color::rgb(223, 83, 55),
        Color::rgb(224, 85, 54),
        Color::rgb(225, 86, 53),
        Color::rgb(226, 87, 52),
        Color::rgb(227, 89, 51),
        Color::rgb(228, 90, 49),
        Color::rgb(229, 92, 48),
        Color::rgb(230, 93, 47),
        Color::rgb(231, 94, 46),
        Color::rgb(232, 96, 45),
        Color::rgb(233, 97, 43),
        Color::rgb(234, 99, 42),
        Color::rgb(235, 100, 41),
        Color::rgb(235, 102, 40),
        Color::rgb(236, 103, 38),
        Color::rgb(237, 105, 37),
        Color::rgb(238, 106, 36),
        Color::rgb(239, 108, 35),
        Color::rgb(239, 110, 33),
        Color::rgb(240, 111, 32),
        Color::rgb(241, 113, 31),
        Color::rgb(241, 115, 29),
        Color::rgb(242, 116, 28),
        Color::rgb(243, 118, 27),
        Color::rgb(243, 120, 25),
        Color::rgb(244, 121, 24),
        Color::rgb(245, 123, 23),
        Color::rgb(245, 125, 21),
        Color::rgb(246, 126, 20),
        Color::rgb(246, 128, 19),
        Color::rgb(247, 130, 18),
        Color::rgb(247, 132, 16),
        Color::rgb(248, 133, 15),
        Color::rgb(248, 135, 14),
        Color::rgb(248, 137, 12),
        Color::rgb(249, 139, 11),
        Color::rgb(249, 140, 10),
        Color::rgb(249, 142, 9),
        Color::rgb(250, 144, 8),
        Color::rgb(250, 146, 7),
        Color::rgb(250, 148, 7),
        Color::rgb(251, 150, 6),
        Color::rgb(251, 151, 6),
        Color::rgb(251, 153, 6),
        Color::rgb(251, 155, 6),
        Color::rgb(251, 157, 7),
        Color::rgb(252, 159, 7),
        Color::rgb(252, 161, 8),
        Color::rgb(252, 163, 9),
        Color::rgb(252, 165, 10),
        Color::rgb(252, 166, 12),
        Color::rgb(252, 168, 13),
        Color::rgb(252, 170, 15),
        Color::rgb(252, 172, 17),
        Color::rgb(252, 174, 18),
        Color::rgb(252, 176, 20),
        Color::rgb(252, 178, 22),
        Color::rgb(252, 180, 24),
        Color::rgb(251, 182, 26),
        Color::rgb(251, 184, 29),
        Color::rgb(251, 186, 31),
        Color::rgb(251, 188, 33),
        Color::rgb(251, 190, 35),
        Color::rgb(250, 192, 38),
        Color::rgb(250, 194, 40),
        Color::rgb(250, 196, 42),
        Color::rgb(250, 198, 45),
        Color::rgb(249, 199, 47),
        Color::rgb(249, 201, 50),
        Color::rgb(249, 203, 53),
        Color::rgb(248, 205, 55),
        Color::rgb(248, 207, 58),
        Color::rgb(247, 209, 61),
        Color::rgb(247, 211, 64),
        Color::rgb(246, 213, 67),
        Color::rgb(246, 215, 70),
        Color::rgb(245, 217, 73),
        Color::rgb(245, 219, 76),
        Color::rgb(244, 221, 79),
        Color::rgb(244, 223, 83),
        Color::rgb(244, 225, 86),
        Color::rgb(243, 227, 90),
        Color::rgb(243, 229, 93),
        Color::rgb(242, 230, 97),
        Color::rgb(242, 232, 101),
        Color::rgb(242, 234, 105),
        Color::rgb(241, 236, 109),
        Color::rgb(241, 237, 113),
        Color::rgb(241, 239, 117),
        Color::rgb(241, 241, 121),
        Color::rgb(242, 242, 125),
        Color::rgb(242, 244, 130),
        Color::rgb(243, 245, 134),
        Color::rgb(243, 246, 138),
        Color::rgb(244, 248, 142),
        Color::rgb(245, 249, 146),
        Color::rgb(246, 250, 150),
        Color::rgb(248, 251, 154),
        Color::rgb(249, 252, 157),
        Color::rgb(250, 253, 161),
        Color::rgb(252, 255, 164),
    ];

    // matplotlib magma, 256 entries.
    pub const MAGMA: [Color; 256] = [
        Color::rgb(0, 0, 4),
        Color::rgb(1, 0, 5),
        Color::rgb(1, 1, 6),
        Color::rgb(1, 1, 8),
        Color::rgb(2, 1, 9),
        Color::rgb(2, 2, 11),
        Color::rgb(2, 2, 13),
        Color::rgb(3, 3, 15),
        Color::rgb(3, 3, 18),
        Color::rgb(4, 4, 20),
        Color::rgb(5, 4, 22),
        Color::rgb(6, 5, 24),
        Color::rgb(6, 5, 26),
        Color::rgb(7, 6, 28),
        Color::rgb(8, 7, 30),
        Color::rgb(9, 7, 32),
        Color::rgb(10, 8, 34),
        Color::rgb(11, 9, 36),
        Color::rgb(12, 9, 38),
        Color::rgb(13, 10, 41),
        Color::rgb(14, 11, 43),
        Color::rgb(16, 11, 45),
        Color::rgb(17, 12, 47),
        Color::rgb(18, 13, 49),
        Color::rgb(19, 13, 52),
        Color::rgb(20, 14, 54),
        Color::rgb(21, 14, 56),
        Color::rgb(22, 15, 59),
        Color::rgb(24, 15, 61),
        Color::rgb(25, 16, 63),
        Color::rgb(26, 16, 66),
        Color::rgb(28, 16, 68),
        Color::rgb(29, 17, 71),
        Color::rgb(30, 17, 73),
        Color::rgb(32, 17, 75),
        Color::rgb(33, 17, 78),
        Color::rgb(34, 17, 80),
        Color::rgb(36, 18, 83),
        Color::rgb(37, 18, 85),
        Color::rgb(39, 18, 88),
        Color::rgb(41, 17, 90),
        Color::rgb(42, 17, 92),
        Color::rgb(44, 17, 95),
        Color::rgb(45, 17, 97),
        Color::rgb(47, 17, 99),
        Color::rgb(49, 17, 101),
        Color::rgb(51, 16, 103),
        Color::rgb(52, 16, 105),
        Color::rgb(54, 16, 107),
        Color::rgb(56, 16, 108),
        Color::rgb(57, 15, 110),
        Color::rgb(59, 15, 112),
        Color::rgb(61, 15, 113),
        Color::rgb(63, 15, 114),
        Color::rgb(64, 15, 116),
        Color::rgb(66, 15, 117),
        Color::rgb(68, 15, 118),
        Color::rgb(69, 16, 119),
        Color::rgb(71, 16, 120),
        Color::rgb(73, 16, 120),
        Color::rgb(74, 16, 121),
        Color::rgb(76, 17, 122),
        Color::rgb(78, 17, 123),
        Color::rgb(79, 18, 123),
        Color::rgb(81, 18, 124),
        Color::rgb(82, 19, 124),
        Color::rgb(84, 19, 125),
        Color::rgb(86, 20, 125),
        Color::rgb(87, 21, 126),
        Color::rgb(89, 21, 126),
        Color::rgb(90, 22, 126),
        Color::rgb(92, 22, 127),
        Color::rgb(93, 23, 127),
        Color::rgb(95, 24, 127),
        Color::rgb(96, 24, 128),
        Color::rgb(98, 25, 128),
        Color::rgb(100, 26, 128),
        Color::rgb(101, 26, 128),
        Color::rgb(103, 27, 128),
        Color::rgb(104, 28, 129),
        Color::rgb(106, 28, 129),
        Color::rgb(107, 29, 129),
        Color::rgb(109, 29, 129),
        Color::rgb(110, 30, 129),
        Color::rgb(112, 31, 129),
        Color::rgb(114, 31, 129),
        Color::rgb(115, 32, 129),
        Color::rgb(117, 33, 129),
        Color::rgb(118, 33, 129),
        Color::rgb(120, 34, 129),
        Color::rgb(121, 34, 130),
        Color::rgb(123, 35, 130),
        Color::rgb(124, 35, 130),
        Color::rgb(126, 36, 130),
        Color::rgb(128, 37, 130),
        Color::rgb(129, 37, 129),
        Color::rgb(131, 38, 129),
        Color::rgb(132, 38, 129),
        Color::rgb(134, 39, 129),
        Color::rgb(136, 39, 129),
        Color::rgb(137, 40, 129),
        Color::rgb(139, 41, 129),
        Color::rgb(140, 41, 129),
        Color::rgb(142, 42, 129),
        Color::rgb(144, 42, 129),
        Color::rgb(145, 43, 129),
        Color::rgb(147, 43, 128),
        Color::rgb(148, 44, 128),
        Color::rgb(150, 44, 128),
        Color::rgb(152, 45, 128),
        Color::rgb(153, 45, 128),
        Color::rgb(155, 46, 127),
        Color::rgb(156, 46, 127),
        Color::rgb(158, 47, 127),
        Color::rgb(160, 47, 127),
        Color::rgb(161, 48, 126),
        Color::rgb(163, 48, 126),
        Color::rgb(165, 49, 126),
        Color::rgb(166, 49, 125),
        Color::rgb(168, 50, 125),
        Color::rgb(170, 51, 125),
        Color::rgb(171, 51, 124),
        Color::rgb(173, 52, 124),
        Color::rgb(174, 52, 123),
        Color::rgb(176, 53, 123),
        Color::rgb(178, 53, 123),
        Color::rgb(179, 54, 122),
        Color::rgb(181, 54, 122),
        Color::rgb(183, 55, 121),
        Color::rgb(184, 55, 121),
        Color::rgb(186, 56, 120),
        Color::rgb(188, 57, 120),
        Color::rgb(189, 57, 119),
        Color::rgb(191, 58, 119),
        Color::rgb(192, 58, 118),
        Color::rgb(194, 59, 117),
        Color::rgb(196, 60, 117),
        Color::rgb(197, 60, 116),
        Color::rgb(199, 61, 115),
        Color::rgb(200, 62, 115),
        Color::rgb(202, 62, 114),
        Color::rgb(204, 63, 113),
        Color::rgb(205, 64, 113),
        Color::rgb(207, 64, 112),
        Color::rgb(208, 65, 111),
        Color::rgb(210, 66, 111),
        Color::rgb(211, 67, 110),
        Color::rgb(213, 68, 109),
        Color::rgb(214, 69, 108),
        Color::rgb(216, 69, 108),
        Color::rgb(217, 70, 107),
        Color::rgb(219, 71, 106),
        Color::rgb(220, 72, 105),
        Color::rgb(222, 73, 104),
        Color::rgb(223, 74, 104),
        Color::rgb(224, 76, 103),
        Color::rgb(226, 77, 102),
        Color::rgb(227, 78, 101),
        Color::rgb(228, 79, 100),
        Color::rgb(229, 80, 100),
        Color::rgb(231, 82, 99),
        Color::rgb(232, 83, 98),
        Color::rgb(233, 84, 98),
        Color::rgb(234, 86, 97),
        Color::rgb(235, 87, 96),
        Color::rgb(236, 88, 96),
        Color::rgb(237, 90, 95),
        Color::rgb(238, 91, 94),
        Color::rgb(239, 93, 94),
        Color::rgb(240, 95, 94),
        Color::rgb(241, 96, 93),
        Color::rgb(242, 98, 93),
        Color::rgb(242, 100, 92),
        Color::rgb(243, 101, 92),
        Color::rgb(244, 103, 92),
        Color::rgb(244, 105, 92),
        Color::rgb(245, 107, 92),
        Color::rgb(246, 108, 92),
        Color::rgb(246, 110, 92),
        Color::rgb(247, 112, 92),
        Color::rgb(247, 114, 92),
        Color::rgb(248, 116, 92),
        Color::rgb(248, 118, 92),
        Color::rgb(249, 120, 93),
        Color::rgb(249, 121, 93),
        Color::rgb(249, 123, 93),
        Color::rgb(250, 125, 94),
        Color::rgb(250, 127, 94),
        Color::rgb(250, 129, 95),
        Color::rgb(251, 131, 95),
        Color::rgb(251, 133, 96),
        Color::rgb(251, 135, 97),
        Color::rgb(252, 137, 97),
        Color::rgb(252, 138, 98),
        Color::rgb(252, 140, 99),
        Color::rgb(252, 142, 100),
        Color::rgb(252, 144, 101),
        Color::rgb(253, 146, 102),
        Color::rgb(253, 148, 103),
        Color::rgb(253, 150, 104),
        Color::rgb(253, 152, 105),
        Color::rgb(253, 154, 106),
        Color::rgb(253, 155, 107),
        Color::rgb(254, 157, 108),
        Color::rgb(254, 159, 109),
        Color::rgb(254, 161, 110),
        Color::rgb(254, 163, 111),
        Color::rgb(254, 165, 113),
        Color::rgb(254, 167, 114),
        Color::rgb(254, 169, 115),
        Color::rgb(254, 170, 116),
        Color::rgb(254, 172, 118),
        Color::rgb(254, 174, 119),
        Color::rgb(254, 176, 120),
        Color::rgb(254, 178, 122),
        Color::rgb(254, 180, 123),
        Color::rgb(254, 182, 124),
        Color::rgb(254, 183, 126),
        Color::rgb(254, 185, 127),
        Color::rgb(254, 187, 129),
        Color::rgb(254, 189, 130),
        Color::rgb(254, 191, 132),
        Color::rgb(254, 193, 133),
        Color::rgb(254, 194, 135),
        Color::rgb(254, 196, 136),
        Color::rgb(254, 198, 138),
        Color::rgb(254, 200, 140),
        Color::rgb(254, 202, 141),
        Color::rgb(254, 204, 143),
        Color::rgb(254, 205, 144),
        Color::rgb(254, 207, 146),
        Color::rgb(254, 209, 148),
        Color::rgb(254, 211, 149),
        Color::rgb(254, 213, 151),
        Color::rgb(254, 215, 153),
        Color::rgb(254, 216, 154),
        Color::rgb(253, 218, 156),
        Color::rgb(253, 220, 158),
        Color::rgb(253, 222, 160),
        Color::rgb(253, 224, 161),
        Color::rgb(253, 226, 163),
        Color::rgb(253, 227, 165),
        Color::rgb(253, 229, 167),
        Color::rgb(253, 231, 169),
        Color::rgb(253, 233, 170),
        Color::rgb(253, 235, 172),
        Color::rgb(252, 236, 174),
        Color::rgb(252, 238, 176),
        Color::rgb(252, 240, 178),
        Color::rgb(252, 242, 180),
        Color::rgb(252, 244, 182),
        Color::rgb(252, 246, 184),
        Color::rgb(252, 247, 185),
        Color::rgb(252, 249, 187),
        Color::rgb(252, 251, 189),
        Color::rgb(252, 253, 191),
    ];

    // matplotlib cividis, 256 entries.
    pub const CIVIDIS: [Color; 256] = [
        Color::rgb(0, 34, 78),
        Color::rgb(0, 35, 79),
        Color::rgb(0, 36, 81),
        Color::rgb(0, 37, 83),
        Color::rgb(0, 37, 84),
        Color::rgb(0, 38, 86),
        Color::rgb(0, 39, 88),
        Color::rgb(0, 40, 89),
        Color::rgb(0, 40, 91),
        Color::rgb(0, 41, 93),
        Color::rgb(0, 42, 95),
        Color::rgb(0, 42, 97),
        Color::rgb(0, 43, 98),
        Color::rgb(0, 44, 100),
        Color::rgb(0, 44, 102),
        Color::rgb(0, 45, 104),
        Color::rgb(0, 46, 106),
        Color::rgb(0, 46, 108),
        Color::rgb(0, 47, 109),
        Color::rgb(0, 48, 111),
        Color::rgb(0, 48, 112),
        Color::rgb(0, 49, 112),
        Color::rgb(0, 49, 113),
        Color::rgb(1, 50, 113),
        Color::rgb(5, 51, 113),
        Color::rgb(8, 51, 112),
        Color::rgb(12, 52, 112),
        Color::rgb(15, 53, 112),
        Color::rgb(18, 53, 112),
        Color::rgb(20, 54, 112),
        Color::rgb(22, 55, 112),
        Color::rgb(24, 55, 111),
        Color::rgb(26, 56, 111),
        Color::rgb(28, 57, 111),
        Color::rgb(30, 58, 111),
        Color::rgb(32, 58, 111),
        Color::rgb(33, 59, 110),
        Color::rgb(35, 60, 110),
        Color::rgb(36, 60, 110),
        Color::rgb(38, 61, 110),
        Color::rgb(39, 62, 110),
        Color::rgb(41, 63, 110),
        Color::rgb(42, 63, 109),
        Color::rgb(43, 64, 109),
        Color::rgb(45, 65, 109),
        Color::rgb(46, 65, 109),
        Color::rgb(47, 66, 109),
        Color::rgb(49, 67, 109),
        Color::rgb(50, 67, 109),
        Color::rgb(51, 68, 109),
        Color::rgb(52, 69, 108),
        Color::rgb(53, 69, 108),
        Color::rgb(54, 70, 108),
        Color::rgb(56, 71, 108),
        Color::rgb(57, 72, 108),
        Color::rgb(58, 72, 108),
        Color::rgb(59, 73, 108),
        Color::rgb(60, 74, 108),
        Color::rgb(61, 74, 108),
        Color::rgb(62, 75, 108),
        Color::rgb(63, 76, 108),
        Color::rgb(64, 76, 108),
        Color::rgb(65, 77, 108),
        Color::rgb(66, 78, 108),
        Color::rgb(67, 78, 108),
        Color::rgb(68, 79, 108),
        Color::rgb(69, 80, 108),
        Color::rgb(70, 81, 108),
        Color::rgb(71, 81, 108),
        Color::rgb(72, 82, 108),
        Color::rgb(73, 83, 108),
        Color::rgb(74, 83, 108),
        Color::rgb(75, 84, 108),
        Color::rgb(76, 85, 108),
        Color::rgb(77, 85, 108),
        Color::rgb(78, 86, 108),
        Color::rgb(79, 87, 108),
        Color::rgb(80, 87, 108),
        Color::rgb(81, 88, 109),
        Color::rgb(82, 89, 109),
        Color::rgb(83, 90, 109),
        Color::rgb(84, 90, 109),
        Color::rgb(85, 91, 109),
        Color::rgb(85, 92, 109),
        Color::rgb(86, 92, 109),
        Color::rgb(87, 93, 109),
        Color::rgb(88, 94, 109),
        Color::rgb(89, 94, 110),
        Color::rgb(90, 95, 110),
        Color::rgb(91, 96, 110),
        Color::rgb(92, 97, 110),
        Color::rgb(93, 97, 110),
        Color::rgb(94, 98, 110),
        Color::rgb(94, 99, 111),
        Color::rgb(95, 99, 111),
        Color::rgb(96, 100, 111),
        Color::rgb(97, 101, 111),
        Color::rgb(98, 101, 111),
        Color::rgb(99, 102, 112),
        Color::rgb(100, 103, 112),
        Color::rgb(101, 104, 112),
        Color::rgb(101, 104, 112),
        Color::rgb(102, 105, 112),
        Color::rgb(103, 106, 113),
        Color::rgb(104, 106, 113),
        Color::rgb(105, 107, 113),
        Color::rgb(106, 108, 113),
        Color::rgb(107, 109, 114),
        Color::rgb(108, 109, 114),
        Color::rgb(108, 110, 114),
        Color::rgb(109, 111, 114),
        Color::rgb(110, 111, 115),
        Color::rgb(111, 112, 115),
        Color::rgb(112, 113, 115),
        Color::rgb(113, 114, 116),
        Color::rgb(114, 114, 116),
        Color::rgb(114, 115, 116),
        Color::rgb(115, 116, 117),
        Color::rgb(116, 116, 117),
        Color::rgb(117, 117, 117),
        Color::rgb(118, 118, 118),
        Color::rgb(119, 119, 118),
        Color::rgb(119, 119, 119),
        Color::rgb(120, 120, 119),
        Color::rgb(121, 121, 119),
        Color::rgb(122, 122, 120),
        Color::rgb(123, 122, 120),
        Color::rgb(124, 123, 120),
        Color::rgb(125, 124, 120),
        Color::rgb(126, 124, 120),
        Color::rgb(126, 125, 120),
        Color::rgb(127, 126, 120),
        Color::rgb(128, 127, 120),
        Color::rgb(129, 127, 120),
        Color::rgb(130, 128, 121),
        Color::rgb(131, 129, 121),
        Color::rgb(132, 130, 121),
        Color::rgb(133, 130, 121),
        Color::rgb(134, 131, 121),
        Color::rgb(135, 132, 120),
        Color::rgb(136, 133, 120),
        Color::rgb(137, 133, 120),
        Color::rgb(138, 134, 120),
        Color::rgb(139, 135, 120),
        Color::rgb(140, 136, 120),
        Color::rgb(141, 136, 120),
        Color::rgb(142, 137, 120),
        Color::rgb(143, 138, 120),
        Color::rgb(144, 139, 120),
        Color::rgb(145, 139, 120),
        Color::rgb(146, 140, 120),
        Color::rgb(146, 141, 120),
        Color::rgb(147, 142, 120),
        Color::rgb(148, 142, 119),
        Color::rgb(149, 143, 119),
        Color::rgb(150, 144, 119),
        Color::rgb(151, 145, 119),
        Color::rgb(152, 146, 119),
        Color::rgb(153, 146, 119),
        Color::rgb(154, 147, 118),
        Color::rgb(155, 148, 118),
        Color::rgb(156, 149, 118),
        Color::rgb(157, 149, 118),
        Color::rgb(158, 150, 118),
        Color::rgb(159, 151, 117),
        Color::rgb(160, 152, 117),
        Color::rgb(161, 153, 117),
        Color::rgb(162, 153, 117),
        Color::rgb(163, 154, 116),
        Color::rgb(164, 155, 116),
        Color::rgb(165, 156, 116),
        Color::rgb(166, 156, 116),
        Color::rgb(167, 157, 115),
        Color::rgb(168, 158, 115),
        Color::rgb(169, 159, 115),
        Color::rgb(170, 160, 115),
        Color::rgb(171, 160, 114),
        Color::rgb(172, 161, 114),
        Color::rgb(173, 162, 114),
        Color::rgb(174, 163, 113),
        Color::rgb(175, 164, 113),
        Color::rgb(176, 165, 113),
        Color::rgb(177, 165, 112),
        Color::rgb(179, 166, 112),
        Color::rgb(180, 167, 111),
        Color::rgb(181, 168, 111),
        Color::rgb(182, 169, 111),
        Color::rgb(183, 169, 110),
        Color::rgb(184, 170, 110),
        Color::rgb(185, 171, 109),
        Color::rgb(186, 172, 109),
        Color::rgb(187, 173, 109),
        Color::rgb(188, 174, 108),
        Color::rgb(189, 174, 108),
        Color::rgb(190, 175, 107),
        Color::rgb(191, 176, 107),
        Color::rgb(192, 177, 106),
        Color::rgb(193, 178, 106),
        Color::rgb(194, 179, 105),
        Color::rgb(195, 179, 105),
        Color::rgb(196, 180, 104),
        Color::rgb(197, 181, 104),
        Color::rgb(198, 182, 103),
        Color::rgb(199, 183, 103),
        Color::rgb(200, 184, 102),
        Color::rgb(201, 185, 101),
        Color::rgb(203, 185, 101),
        Color::rgb(204, 186, 100),
        Color::rgb(205, 187, 99),
        Color::rgb(206, 188, 99),
        Color::rgb(207, 189, 98),
        Color::rgb(208, 190, 98),
        Color::rgb(209, 191, 97),
        Color::rgb(210, 192, 96),
        Color::rgb(211, 192, 95),
        Color::rgb(212, 193, 95),
        Color::rgb(213, 194, 94),
        Color::rgb(214, 195, 93),
        Color::rgb(215, 196, 92),
        Color::rgb(217, 197, 92),
        Color::rgb(218, 198, 91),
        Color::rgb(219, 199, 90),
        Color::rgb(220, 200, 89),
        Color::rgb(221, 200, 88),
        Color::rgb(222, 201, 88),
        Color::rgb(223, 202, 87),
        Color::rgb(224, 203, 86),
        Color::rgb(225, 204, 85),
        Color::rgb(226, 205, 84),
        Color::rgb(228, 206, 83),
        Color::rgb(229, 207, 82),
        Color::rgb(230, 208, 81),
        Color::rgb(231, 209, 80),
        Color::rgb(232, 210, 79),
        Color::rgb(233, 211, 78),
        Color::rgb(234, 211, 76),
        Color::rgb(235, 212, 75),
        Color::rgb(237, 213, 74),
        Color::rgb(238, 214, 73),
        Color::rgb(239, 215, 72),
        Color::rgb(240, 216, 70),
        Color::rgb(241, 217, 69),
        Color::rgb(242, 218, 68),
        Color::rgb(243, 219, 66),
        Color::rgb(245, 220, 65),
        Color::rgb(246, 221, 63),
        Color::rgb(247, 222, 62),
        Color::rgb(248, 223, 60),
        Color::rgb(249, 224, 58),
        Color::rgb(251, 225, 56),
        Color::rgb(252, 226, 54),
        Color::rgb(253, 227, 52),
        Color::rgb(254, 228, 52),
        Color::rgb(254, 229, 53),
        Color::rgb(254, 230, 54),
        Color::rgb(254, 232, 56),
    ];

    pub const TERRAIN: [ColorInfo; 6] = [
        ColorInfo::new(0.00, Color::rgb(51, 51, 154)),
        ColorInfo::new(0.15, Color::rgb(0, 154, 255)),
        ColorInfo::new(0.25, Color::rgb(0, 204, 102)),
        ColorInfo::new(0.50, Color::rgb(255, 255, 93)),
        ColorInfo::new(0.75, Color::rgb(128, 92, 84)),
        ColorInfo::new(1.00, Color::rgb(255, 255, 255)),
    ];

    const MAPPER33: fn(f64) -> u8 = |x: f64| {
        let val = ((2.0 * x - 0.5).abs() * 255.0).round() as i32;
        val.clamp(0, 255) as u8
    };

    const MAPPER13: fn(f64) -> u8 = |x| {
        let val = ((x * std::f64::consts::PI).sin() * 255.0).round() as i32;
        val.clamp(0, 255) as u8
    };

    const MAPPER10: fn(f64) -> u8 = |x| {
        let val = ((x * std::f64::consts::PI / 2.0).cos() * 255.0).round() as i32;
        val.clamp(0, 255) as u8
    };

    pub const RAINBOW: ColorMapper = ColorMapper {
        red: MAPPER33,
        green: MAPPER13,
        blue: MAPPER10,
    };
}

#[cfg(test)]
mod tests {

    use super::*;

    #[test]
    fn map_color() {
        let cmap = ProcessedColorMap::<256>::create(&ColorMap::Preset(ColorMapPreset::Turbo, ColorMapDirection::Regular)).unwrap();
        assert_eq!(cmap.get_color(1.0), cmap::TURBO[255]);
    }

    #[test]
    fn perceptually_uniform_presets_match_matplotlib_endpoints() {
        let endpoints = [
            ("viridis", Color::rgb(68, 1, 84), Color::rgb(253, 231, 37)),
            ("plasma", Color::rgb(13, 8, 135), Color::rgb(240, 249, 33)),
            ("inferno", Color::rgb(0, 0, 4), Color::rgb(252, 255, 164)),
            ("magma", Color::rgb(0, 0, 4), Color::rgb(252, 253, 191)),
            ("cividis", Color::rgb(0, 34, 78), Color::rgb(254, 232, 56)),
        ];
        for (name, first, last) in endpoints {
            let regular = ProcessedColorMap::<256>::create_by_name(name).unwrap();
            assert_eq!((regular.get_color(0.0), regular.get_color(1.0)), (first, last), "{name}");
            let reversed = ProcessedColorMap::<256>::create_by_name(&format!("{name}_r")).unwrap();
            assert_eq!((reversed.get_color(0.0), reversed.get_color(1.0)), (last, first), "{name}_r");
        }
    }

    #[test]
    fn get_color_simd_matches_scalar() {
        use fearless_simd::*;

        let cmap = ProcessedColorMap::<256>::create(&ColorMap::Preset(ColorMapPreset::Turbo, ColorMapDirection::Regular)).unwrap();

        // Mix of in-range values, out-of-range values and NaN. Out-of-range and NaN lanes must map
        // to the transparent color, just like the scalar `get_color`.
        let inputs = [0.0, 0.25, 0.5, 0.75, 1.0, -1.0, 2.0, f32::NAN];
        let expected: Vec<Color> = inputs.iter().map(|&v| cmap.get_color(v)).collect();

        // The native lane count depends on the detected SIMD level (up to 16 for AVX-512), so pad the
        // input to the widest supported width.
        let mut values = [0.0f32; 16];
        values[..inputs.len()].copy_from_slice(&inputs);

        #[inline(always)]
        fn run<S: Simd>(simd: S, cmap: &ProcessedColorMap, values: &[f32; 16]) -> ([u32; 16], usize) {
            let lane_count = <S::u32s as SimdBase<S>>::LEN;
            let v = S::f32s::from_fn(simd, |i| values[i]);
            let colors = cmap.get_color_simd(simd, v);
            let mut out = [0u32; 16];
            colors.store_slice(&mut out[..lane_count]);
            (out, lane_count)
        }

        let level = Level::new();
        let (out, lane_count) = dispatch!(level, simd => run(simd, &cmap, &values));

        for (i, expected_color) in expected.iter().take(lane_count).enumerate() {
            assert_eq!(Color::from(out[i]), *expected_color, "lane {i} (input {})", inputs[i]);
        }
    }
}
