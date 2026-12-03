pub use self::capturer::Capturer;
pub use self::config::Config;
pub use self::display::{
    clear_target_resolution, clear_target_resolutions, hidpi_capture_mode, set_hidpi_capture_mode, set_target_resolution,
    Display, HIDPI_CAPTURE_2K, HIDPI_CAPTURE_LOGICAL, HIDPI_CAPTURE_NATIVE,
};
pub use self::ffi::{CGError, PixelFormat};
pub use self::frame::{Frame, RawSurface};

mod capturer;
mod config;
mod display;
pub mod ffi;
mod frame;

use std::sync::{Arc, Mutex};

lazy_static::lazy_static! {
    pub static ref ENABLE_RETINA: Arc<Mutex<bool>> = Arc::new(Mutex::new(true));
}
