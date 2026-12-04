use std::mem::MaybeUninit;

pub type AlignedVec<T> = Vec<T, allocator::CacheAligned>;

/// Helper struct to create an aligned vec while avoiding unnecessary memory initializaton while constructing.
pub struct AlignedVecUnderConstruction<T: bytemuck::AnyBitPattern> {
    vec: AlignedVec<MaybeUninit<T>>,
}

impl<T: bytemuck::AnyBitPattern> AlignedVecUnderConstruction<T> {
    /// Create a new aligned vec under construction with the given length.
    pub fn new(len: usize) -> Self {
        Self {
            vec: aligned_vec_uninit(len),
        }
    }

    pub fn from_vec(vec: AlignedVec<T>) -> Self
    where
        T: bytemuck::NoUninit,
        MaybeUninit<T>: bytemuck::AnyBitPattern,
    {
        Self {
            vec: cast_aligned_vec(vec),
        }
    }

    /// Obtain the underlying buffer as a mutable byte slice
    /// # Safety
    /// The caller must ensure that the buffer is used correctly and that the data is not accessed in an invalid way.
    pub unsafe fn as_byte_slice_mut(&mut self) -> &mut [u8] {
        unsafe {
            // Safety: The buffer is allocated with enough capacity to hold the decoded data
            std::slice::from_raw_parts_mut(self.vec.as_mut_ptr().cast::<u8>(), self.vec.capacity() * std::mem::size_of::<T>())
        }
    }

    /// Obtain the underlying buffer as a mutable slice of type T
    /// # Safety
    /// The caller must ensure that the buffer is used correctly and that the data is not accessed in an invalid way.
    pub unsafe fn as_slice_mut(&mut self) -> &mut [T] {
        unsafe {
            // Safety: The buffer is allocated with enough capacity to hold the decoded data
            std::slice::from_raw_parts_mut(self.vec.as_mut_ptr().cast::<T>(), self.vec.capacity())
        }
    }

    /// Obtain the underlying buffer as a mutable byte slice
    /// # Safety
    /// The caller must ensure that the buffer is used correctly and that the data is not accessed in an invalid way.
    pub unsafe fn as_slice(&mut self) -> &[T] {
        unsafe {
            // Safety: The buffer is allocated with enough capacity to hold the decoded data
            std::slice::from_raw_parts(self.vec.as_ptr().cast::<T>(), self.vec.capacity())
        }
    }

    /// Obtain the underlying buffer as a mutable slice of `MaybeUninit<T>`.
    /// This allows the caller to initialize the elements of the vec.
    pub fn as_uninit_slice_mut(&mut self) -> &mut [MaybeUninit<T>] {
        &mut self.vec
    }

    /// Obtain the underlying buffer as a mutable slice of `MaybeUninit<u8>`.
    /// This allows the caller to initialize the elements of the vec.
    pub fn as_uninit_byte_slice_mut(&mut self) -> &mut [MaybeUninit<u8>] {
        unsafe {
            std::slice::from_raw_parts_mut(
                self.vec.as_mut_ptr().cast::<MaybeUninit<u8>>(),
                self.vec.capacity() * std::mem::size_of::<T>(),
            )
        }
    }

    /// Convert the aligned vec under construction to an aligned vec of initialized elements.
    /// # Safety
    /// The caller must ensure that all elements of the `AlignedVec<MaybeUninit<T>>` are initialized before calling this function.
    pub unsafe fn assume_init(self) -> AlignedVec<T> {
        unsafe { aligned_vec_assume_init(self.vec) }
    }
}

/// Create an empty vector that uses cache-line-aligned allocations.
pub fn new_aligned_vec<T>() -> AlignedVec<T> {
    Vec::new_in(allocator::CacheAligned)
}

/// Create an empty cache-line-aligned vector with space for at least `capacity` elements.
pub fn aligned_vec_with_capacity<T>(capacity: usize) -> AlignedVec<T> {
    Vec::with_capacity_in(capacity, allocator::CacheAligned)
}

/// Create a cache-line-aligned vector of `len` uninitialized elements.
pub fn aligned_vec_uninit<T>(len: usize) -> AlignedVec<MaybeUninit<T>> {
    let mut vec = aligned_vec_with_capacity(len);

    unsafe {
        vec.set_len(len);
    }

    vec
}

/// # Safety
///
/// The caller must ensure that all elements of the `AlignedVec<MaybeUninit<T>>` are initialized before calling this function.
pub unsafe fn aligned_vec_assume_init<T>(vec: AlignedVec<MaybeUninit<T>>) -> AlignedVec<T> {
    unsafe { std::mem::transmute::<AlignedVec<MaybeUninit<T>>, AlignedVec<T>>(vec) }
}

/// Collect an iterator into a cache-line-aligned vector.
pub fn aligned_vec_from_iter<T, I: IntoIterator<Item = T>>(iter: I) -> AlignedVec<T> {
    let mut vec = new_aligned_vec();
    vec.extend(iter);
    vec
}

/// Copy a slice into a cache-line-aligned vector.
pub fn aligned_vec_from_slice<T: Copy>(slice: &[T]) -> AlignedVec<T> {
    let mut vec = aligned_vec_with_capacity(slice.len());
    vec.extend_from_slice(slice);
    vec
}

/// Create a cache-line-aligned vector containing `len` copies of `val`.
pub fn aligned_vec_filled_with<T: Copy>(val: T, len: usize) -> AlignedVec<T> {
    let mut vec = aligned_vec_with_capacity(len);
    vec.resize(len, val);
    vec
}

/// Reinterpret the vector's elements as another type of the same size.
pub fn cast_aligned_vec<T: bytemuck::NoUninit, TDest: bytemuck::AnyBitPattern>(data: AlignedVec<T>) -> AlignedVec<TDest> {
    assert!(
        std::mem::size_of::<T>() == std::mem::size_of::<TDest>(),
        "Cannot reinterpret AlignedVec<T> to AlignedVec<TDest> because their sizes do not match"
    );

    if align_of::<T>() != align_of::<TDest>() {
        return aligned_vec_from_iter(data.iter().copied().map(bytemuck::cast));
    }

    let (ptr, len, cap, alloc) = data.into_parts_with_allocator();
    // SAFETY: The element layouts match and every destination bit pattern is valid.
    unsafe { Vec::from_raw_parts_in(ptr.cast::<TDest>().as_ptr(), len, cap, alloc) }
}

pub mod allocator {
    use std::{
        alloc::{AllocError, Allocator, Global, Layout},
        ptr::NonNull,
    };

    const CACHELINE_ALIGN: usize = 64;

    #[derive(Clone)]
    pub struct CacheAligned;

    unsafe impl Allocator for CacheAligned {
        fn allocate(&self, layout: Layout) -> Result<NonNull<[u8]>, AllocError> {
            Global.allocate(layout.align_to(CACHELINE_ALIGN).map_err(|_| AllocError)?)
        }

        unsafe fn deallocate(&self, ptr: NonNull<u8>, layout: Layout) {
            let aligned_layout = layout.align_to(CACHELINE_ALIGN).expect("Layout fit a cache-aligned allocation");
            // SAFETY: The caller supplies a fitting layout, and this is the alignment used by Global.
            unsafe { Global.deallocate(ptr, aligned_layout) };
        }

        unsafe fn shrink(&self, ptr: NonNull<u8>, old_layout: Layout, new_layout: Layout) -> Result<NonNull<[u8]>, AllocError> {
            let old_aligned = old_layout.align_to(CACHELINE_ALIGN).map_err(|_| AllocError)?;
            let new_aligned = new_layout.align_to(CACHELINE_ALIGN).map_err(|_| AllocError)?;
            // A change in the requested alignment can leave the actual allocation layout unchanged.
            if old_aligned == new_aligned {
                return Ok(NonNull::slice_from_raw_parts(ptr, new_layout.size()));
            }

            // SAFETY: Both layouts use the alignment required by Global and their sizes are unchanged.
            unsafe { Global.shrink(ptr, old_aligned, new_aligned) }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn aligned_vec_uses_cache_line_alignment_without_features() {
        let values = aligned_vec_from_slice(&[1_u8, 2, 3]);
        assert_eq!(values.as_ptr().addr() % 64, 0);
    }

    #[test]
    fn aligned_vec_honors_alignment_larger_than_a_cache_line() {
        #[repr(align(128))]
        struct OverAligned {
            _value: u8,
        }

        let mut values = new_aligned_vec();
        values.push(OverAligned { _value: 1 });
        assert!(values.as_ptr().is_aligned());
    }
}
