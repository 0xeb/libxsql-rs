// Copyright (c) 2024-2026 Elias Bachaalany
// SPDX-License-Identifier: LicenseRef-Human-Origin-Source-1.0
//
// This file is licensed under the Human-Origin Source License v1.0.
// See LICENSE.

//! Put text on the system clipboard (Windows), with a process-wide override.
//! What to copy is the caller's business.

use std::sync::{Arc, Mutex};

type ClipboardCopyFn = dyn Fn(&str) -> bool + Send + Sync + 'static;

static CLIPBOARD_COPY_OVERRIDE: Mutex<Option<Arc<ClipboardCopyFn>>> = Mutex::new(None);

/// Install a process-wide clipboard copy function used by
/// [`try_copy_text_to_clipboard_windows`] instead of the OS clipboard, e.g. to
/// capture or redirect copied text in a headless environment.
pub fn set_clipboard_copy_override<F>(copy: F)
where
    F: Fn(&str) -> bool + Send + Sync + 'static,
{
    let mut slot = CLIPBOARD_COPY_OVERRIDE
        .lock()
        .expect("clipboard override lock poisoned");
    *slot = Some(Arc::new(copy));
}

/// Remove any installed clipboard copy override.
pub fn clear_clipboard_copy_override() {
    let mut slot = CLIPBOARD_COPY_OVERRIDE
        .lock()
        .expect("clipboard override lock poisoned");
    *slot = None;
}

/// Copy `text` to the clipboard, using the installed override if any and
/// otherwise the Windows clipboard; returns whether the copy succeeded.
pub fn try_copy_text_to_clipboard_windows(text: &str) -> bool {
    if let Some(copy) = CLIPBOARD_COPY_OVERRIDE
        .lock()
        .expect("clipboard override lock poisoned")
        .as_ref()
        .cloned()
    {
        return copy(text);
    }
    copy_text_to_windows_clipboard(text)
}

#[cfg(not(windows))]
fn copy_text_to_windows_clipboard(_text: &str) -> bool {
    false
}

#[cfg(windows)]
fn copy_text_to_windows_clipboard(text: &str) -> bool {
    use std::ffi::c_void;

    const CF_UNICODETEXT: u32 = 13;
    const GMEM_MOVEABLE: u32 = 0x0002;

    #[link(name = "user32")]
    unsafe extern "system" {
        fn OpenClipboard(hwnd_new_owner: *mut c_void) -> i32;
        fn EmptyClipboard() -> i32;
        fn SetClipboardData(format: u32, mem: *mut c_void) -> *mut c_void;
        fn CloseClipboard() -> i32;
    }

    #[link(name = "kernel32")]
    unsafe extern "system" {
        fn GlobalAlloc(flags: u32, bytes: usize) -> *mut c_void;
        fn GlobalLock(mem: *mut c_void) -> *mut c_void;
        fn GlobalUnlock(mem: *mut c_void) -> i32;
        fn GlobalFree(mem: *mut c_void) -> *mut c_void;
    }

    let wide = text
        .encode_utf16()
        .chain(std::iter::once(0))
        .collect::<Vec<_>>();
    let bytes = wide.len() * std::mem::size_of::<u16>();

    unsafe {
        if OpenClipboard(std::ptr::null_mut()) == 0 {
            return false;
        }
        let mut copied = false;
        if EmptyClipboard() != 0 {
            let handle = GlobalAlloc(GMEM_MOVEABLE, bytes);
            if !handle.is_null() {
                let locked = GlobalLock(handle).cast::<u16>();
                if locked.is_null() {
                    let _ = GlobalFree(handle);
                } else {
                    std::ptr::copy_nonoverlapping(wide.as_ptr(), locked, wide.len());
                    let _ = GlobalUnlock(handle);
                    if !SetClipboardData(CF_UNICODETEXT, handle).is_null() {
                        copied = true;
                    } else {
                        let _ = GlobalFree(handle);
                    }
                }
            }
        }
        let _ = CloseClipboard();
        copied
    }
}
