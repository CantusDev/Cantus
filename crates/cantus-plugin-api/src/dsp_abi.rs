use std::ffi::{c_char, c_void};

pub const CANTUS_DSP_ABI_VERSION: u32 = 1;
pub const CANTUS_DSP_SYMBOL: &[u8] = b"cantus_dsp_plugin_v1\0";

#[repr(C)]
pub struct CantusDspVTable {
    pub abi_version: u32,
    pub name: unsafe extern "C" fn() -> *const c_char,
    pub create: unsafe extern "C" fn(config_json: *const c_char) -> *mut c_void,
    pub process:
        unsafe extern "C" fn(inst: *mut c_void, left: *mut f32, right: *mut f32, len: usize),
    pub reset: unsafe extern "C" fn(inst: *mut c_void),
    pub destroy: unsafe extern "C" fn(inst: *mut c_void),
}

pub type CantusDspEntryFn = unsafe extern "C" fn() -> *const CantusDspVTable;
