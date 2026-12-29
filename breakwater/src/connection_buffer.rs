use std::{
    alloc::{self, LayoutError},
    cell::RefCell,
};

use memadvise::{Advice, MemAdviseError};
use tracing::instrument;

thread_local! {
    static SHARED_BUFFER: RefCell<Option<ConnectionBuffer>> = const { RefCell::new(None) };
}

#[derive(Debug, thiserror::Error)]
pub enum Error {
    #[error(
        "failed to create memory layout for {buffer_size} bytes with a page size of {page_size}"
    )]
    CreateMemoryLayout {
        source: LayoutError,
        buffer_size: usize,
        page_size: usize,
    },

    #[error("allocation failed (alloc::alloc returned null ptr) for layout {layout:?}")]
    AllocationFailed { layout: alloc::Layout },
}

pub struct ConnectionBuffer {
    ptr: *mut u8,
    layout: alloc::Layout,
}

/// Safety:
/// - `ConnectionBuffer` has exclusive ownership of the memory behind `ptr`
/// - safe access through `ConnectionBuffer::as_slice_mut()`
unsafe impl Send for ConnectionBuffer {}

/// Allocates a memory slice with the specified size, which can be used for client connections.
///
/// It takes care of de-allocating the memory slice on [`Drop`].
/// It also `memadvise`s the memory slice, so that the Kernel is aware that we are going to
/// sequentially read it.
impl ConnectionBuffer {
    #[instrument(level = "debug", err)]
    pub fn new(buffer_size: usize) -> Result<Self, Error> {
        let page_size = page_size::get();
        let layout = alloc::Layout::from_size_align(buffer_size, page_size).map_err(|source| {
            Error::CreateMemoryLayout {
                source,
                buffer_size,
                page_size,
            }
        })?;

        let ptr = unsafe { alloc::alloc(layout) };

        if ptr.is_null() {
            return Err(Error::AllocationFailed { layout });
        }

        if let Err(err) = memadvise::advise(ptr as _, layout.size(), Advice::Sequential) {
            // [`MemAdviseError`] does not implement Debug...
            let err = match err {
                MemAdviseError::NullAddress => "NullAddress",
                MemAdviseError::InvalidLength => "InvalidLength",
                MemAdviseError::UnalignedAddress => "UnalignedAddress",
                MemAdviseError::InvalidRange => "InvalidRange",
            };
            tracing::warn!(
                ?err,
                "Failed to memadvise sequential read access for buffer to kernel. This should not effect any client connections, but might having some minor performance degration"
            );
        }

        Ok(Self { ptr, layout })
    }

    pub fn len(&self) -> usize {
        self.layout.size()
    }

    pub fn is_empty(&self) -> bool {
        self.layout.size() == 0
    }

    pub fn as_slice_mut(&mut self) -> &mut [u8] {
        unsafe { std::slice::from_raw_parts_mut(self.ptr, self.layout.size()) }
    }

    pub fn with_thread_local<R>(
        buffer_size: usize,
        f: impl FnOnce(&mut [u8]) -> R,
    ) -> Result<R, Error> {
        SHARED_BUFFER.with(|cell| {
            let mut slot = cell.borrow_mut();
            if slot.as_ref().is_none_or(|buf| buf.len() < buffer_size) {
                *slot = Some(Self::new(buffer_size)?);
            }
            let buf = slot.as_mut().expect("buffer was just initialized");
            Ok(f(&mut buf.as_slice_mut()[..buffer_size]))
        })
    }
}

impl Drop for ConnectionBuffer {
    fn drop(&mut self) {
        unsafe {
            alloc::dealloc(self.ptr, self.layout);
        }
    }
}
