use crate::ipc_client::PluginHostError;
use cantus_audio::{DspPluginFactory, PcmFilter};
use cantus_plugin_api::{
    CANTUS_DSP_ABI_VERSION, CANTUS_DSP_SYMBOL, CantusDspEntryFn, CantusDspVTable,
};
use libloading::{Library, Symbol};
use std::ffi::{CStr, CString, c_void};
use std::path::Path;
use std::sync::Arc;

pub struct CdylibDspFactory {
    name: String,
    vtable: *const CantusDspVTable,
    lib: Arc<Library>,
}

unsafe impl Send for CdylibDspFactory {}
unsafe impl Sync for CdylibDspFactory {}

impl CdylibDspFactory {
    /// Loads a native DSP plugin shared library from `path`.
    ///
    /// # Errors
    /// Returns [`PluginHostError::Dsp`] if loading the library or resolving the ABI symbol fails.
    pub fn load(path: &Path) -> Result<Self, PluginHostError> {
        unsafe {
            let lib = Library::new(path).map_err(|e| PluginHostError::Dsp(e.to_string()))?;
            let entry: Symbol<CantusDspEntryFn> = lib
                .get(CANTUS_DSP_SYMBOL)
                .map_err(|e| PluginHostError::Dsp(e.to_string()))?;
            let vtable = entry();
            if vtable.is_null() {
                return Err(PluginHostError::Dsp(
                    "cantus_dsp_plugin_v1 returned null".into(),
                ));
            }
            let vt = &*vtable;
            if vt.abi_version != CANTUS_DSP_ABI_VERSION {
                return Err(PluginHostError::Dsp(format!(
                    "ABI mismatch: expected {}, got {}",
                    CANTUS_DSP_ABI_VERSION, vt.abi_version
                )));
            }
            let name_ptr = (vt.name)();
            let name = CStr::from_ptr(name_ptr).to_string_lossy().into_owned();
            Ok(Self {
                name,
                vtable,
                lib: Arc::new(lib),
            })
        }
    }
}

struct CdylibDspInstance {
    instance: *mut c_void,
    vtable: *const CantusDspVTable,
    lib: Arc<Library>,
}

unsafe impl Send for CdylibDspInstance {}
unsafe impl Sync for CdylibDspInstance {}

impl PcmFilter for CdylibDspInstance {
    fn process(&mut self, channels: &mut [Vec<f32>; 2], offset: usize, len: usize) {
        unsafe {
            let vt = &*self.vtable;
            let (left, right) = channels.split_at_mut(1);
            let l_ptr = left[0][offset..offset + len].as_mut_ptr();
            let r_ptr = right[0][offset..offset + len].as_mut_ptr();
            (vt.process)(self.instance, l_ptr, r_ptr, len);
        }
    }

    fn reset(&mut self) {
        unsafe {
            let vt = &*self.vtable;
            (vt.reset)(self.instance);
        }
    }
}

impl Drop for CdylibDspInstance {
    fn drop(&mut self) {
        unsafe {
            let vt = &*self.vtable;
            (vt.destroy)(self.instance);
        }
        std::hint::black_box(&self.lib);
    }
}

impl DspPluginFactory for CdylibDspFactory {
    fn name(&self) -> &str {
        &self.name
    }

    fn build(&self, config: &serde_json::Value) -> Option<Box<dyn PcmFilter>> {
        let cfg_str = CString::new(config.to_string()).ok()?;
        unsafe {
            let vt = &*self.vtable;
            let instance = (vt.create)(cfg_str.as_ptr());
            if instance.is_null() {
                return None;
            }
            Some(Box::new(CdylibDspInstance {
                instance,
                vtable: self.vtable,
                lib: Arc::clone(&self.lib),
            }))
        }
    }
}
