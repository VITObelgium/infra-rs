use std::mem::MaybeUninit;

#[allow(unused)]
pub fn cast_uninit_byte_slice_mut<T>(data: &mut [MaybeUninit<u8>]) -> crate::Result<&mut [MaybeUninit<T>]> {
    if size_of::<T>() == 0 || !data.len().is_multiple_of(size_of::<T>()) || !data.as_ptr().cast::<T>().is_aligned() {
        return Err(crate::Error::InvalidArgument("Invalid pixel buffer length or alignment".into()));
    }
    // SAFETY: the aligned region contains whole slots and remains uninitialized.
    Ok(unsafe { std::slice::from_raw_parts_mut(data.as_mut_ptr().cast(), data.len() / size_of::<T>()) })
}

pub fn cast_uninit_slice_to_byte<T>(data: &mut [MaybeUninit<T>]) -> &mut [MaybeUninit<u8>] {
    unsafe { std::slice::from_raw_parts_mut(data.as_mut_ptr().cast::<MaybeUninit<u8>>(), data.len() * std::mem::size_of::<T>()) }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn rejects_misaligned_and_incomplete_pixels() {
        let mut pixels = [MaybeUninit::<u32>::uninit(); 2];
        let bytes = cast_uninit_slice_to_byte(&mut pixels);
        assert!(cast_uninit_byte_slice_mut::<u32>(&mut bytes[1..5]).is_err());
        assert!(cast_uninit_byte_slice_mut::<u32>(&mut bytes[..7]).is_err());
        assert_eq!(cast_uninit_byte_slice_mut::<u32>(bytes).unwrap().len(), 2);
    }
}
