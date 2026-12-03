use std::collections::HashMap;
use std::mem;
use std::sync::atomic::{AtomicU32, Ordering};
use std::sync::Mutex;

use super::ffi::*;

/// PocketDesk v4.4: macOS HiDPI default capture resolution mode (when controller has not
/// explicitly sent `ChangeResolution`):
/// - `0` (`native`, default): capture native Retina backing pixels (capped at 4K 3840x2160 long edge)
///   so ScreenCaptureKit never falls into the 3840x2160 -> 1920x1080 bilinear "Downscaling Trap".
/// - `1` (`2k`): cap default HiDPI capture at 2560x1440.
/// - `2` (`logical`): capture at 1x logical points (1920x1080).
pub const HIDPI_CAPTURE_NATIVE: u32 = 0;
pub const HIDPI_CAPTURE_2K: u32 = 1;
pub const HIDPI_CAPTURE_LOGICAL: u32 = 2;

static MACOS_HIDPI_CAPTURE_MODE: AtomicU32 = AtomicU32::new(HIDPI_CAPTURE_NATIVE);

pub fn set_hidpi_capture_mode(mode: u32) {
    MACOS_HIDPI_CAPTURE_MODE.store(mode.min(HIDPI_CAPTURE_LOGICAL), Ordering::Relaxed);
}

pub fn hidpi_capture_mode() -> u32 {
    MACOS_HIDPI_CAPTURE_MODE.load(Ordering::Relaxed)
}

lazy_static::lazy_static! {
    /// Dynamic controller-requested target viewport (width, height) per CGDirectDisplayID.
    /// When set, macOS HiDPI capture picks the optimal integer divisor of the native
    /// Retina backing store without modifying the local macOS display mode.
    static ref TARGET_RESOLUTIONS: Mutex<HashMap<u32, (usize, usize)>> = Mutex::new(HashMap::new());
}

/// Set or clear the remote capture target viewport for a macOS display.
pub fn set_target_resolution(display_id: u32, width: usize, height: usize) {
    let mut map = TARGET_RESOLUTIONS.lock().unwrap();
    if width == 0 || height == 0 {
        map.remove(&display_id);
    } else {
        map.insert(display_id, (width, height));
    }
}

/// Clear all dynamic capture target overrides (called when the last peer disconnects).
pub fn clear_target_resolution(display_id: u32) {
    TARGET_RESOLUTIONS.lock().unwrap().remove(&display_id);
}

pub fn clear_target_resolutions() {
    TARGET_RESOLUTIONS.lock().unwrap().clear();
}

#[inline]
fn round_even_min2(v: f64) -> usize {
    (((v * 0.5).round() as usize) * 2).max(2)
}

/// Compute the exact aspect-preserving capture resolution for a Retina backing store
/// `(raw_w, raw_h)` given an optional controller target `(req_w, req_h)`.
///
/// Design rules (for e.g. 4K HiDPI 3840x2160 @ 2x):
/// - `target = None` (initial connect before controller sends ChangeResolution):
///   default to logical `1920x1080` (exact 2:1 downscale, fast & crisp).
/// - `target = Some((req_w, req_h))`:
///   match the controller's exact resolution (via ScreenCaptureKit hardware GPU scaler),
///   preserving Mac aspect ratio, never upscaling beyond native `(raw_w, raw_h)`, and
///   keeping even dimensions >= 640x360:
///   - 1080p controller (1920x1080 or windowed 1920x1010) -> 1920x1080
///   - 2K controller (2560x1440 / 2560x1600) -> 2560x1440 (2.25x lighter than 4K!)
///   - 4K controller (3840x2160) -> 3840x2160 (full native 4K)
fn compute_exact_fit(
    raw_w: usize,
    raw_h: usize,
    req_w: usize,
    req_h: usize,
) -> (usize, usize) {
    let raw_long = raw_w.max(raw_h).max(2) as f64;
    let raw_short = raw_w.min(raw_h).max(2) as f64;
    let req_long = req_w.max(req_h).max(2) as f64;

    // Fit by long edge so windowed taskbars (e.g. 1920x1010 on a 1080p screen)
    // still map cleanly to exact 1920x1080, while never upscaling above native raw_w x raw_h.
    let mut scale = (req_long / raw_long).min(1.0);
    // Keep usable floor >= 640x360.
    let min_scale = (640.0 / raw_long).max(360.0 / raw_short).min(1.0);
    if scale < min_scale {
        scale = min_scale;
    }

    let out_w = round_even_min2((raw_w as f64) * scale).min(raw_w);
    let out_h = round_even_min2((raw_h as f64) * scale).min(raw_h);
    (out_w, out_h)
}

pub(crate) fn compute_stream_geometry(
    logical_w: usize,
    logical_h: usize,
    backing_scale: f64,
    enable_retina: bool,
    target: Option<(usize, usize)>,
) -> (usize, usize, f64) {
    compute_stream_geometry_with_mode(
        logical_w,
        logical_h,
        backing_scale,
        enable_retina,
        target,
        hidpi_capture_mode(),
    )
}

pub(crate) fn compute_stream_geometry_with_mode(
    logical_w: usize,
    logical_h: usize,
    backing_scale: f64,
    enable_retina: bool,
    target: Option<(usize, usize)>,
    hidpi_mode: u32,
) -> (usize, usize, f64) {
    let lw = logical_w.max(2);
    let lh = logical_h.max(2);
    if enable_retina && backing_scale > 1.0 {
        let raw_w = round_even_min2((lw as f64) * backing_scale);
        let raw_h = round_even_min2((lh as f64) * backing_scale);
        let (out_w, out_h) = match target {
            Some((req_w, req_h)) if req_w > 0 && req_h > 0 => {
                compute_exact_fit(raw_w, raw_h, req_w, req_h)
            }
            _ => match hidpi_mode {
                HIDPI_CAPTURE_LOGICAL => (round_even_min2(lw as f64), round_even_min2(lh as f64)),
                HIDPI_CAPTURE_2K => compute_exact_fit(raw_w, raw_h, 2560, 1440),
                // Native Retina (default): 1:1 physical pixels capped at 4K (3840x2160) so 4K HiDPI
                // (1920x1080 @ 2x) captures exact 3840x2160 with ZERO SCK downscaling blur and full
                // 1920x1080 NV12 chroma (4:4:4 equivalent on 1080p viewers, native 4K on 4K viewers).
                _ => compute_exact_fit(raw_w, raw_h, 3840, 2160),
            },
        };
        let effective_scale = (out_w as f64) / (lw as f64);
        (out_w, out_h, effective_scale)
    } else if let Some((req_w, req_h)) = target {
        if req_w > 0 && req_h > 0 {
            let raw_w = round_even_min2(lw as f64);
            let raw_h = round_even_min2(lh as f64);
            let (out_w, out_h) = compute_exact_fit(raw_w, raw_h, req_w, req_h);
            let effective_scale = (out_w as f64) / (lw as f64);
            (out_w, out_h, effective_scale)
        } else {
            let out_w = (lw & !1).max(2);
            let out_h = (lh & !1).max(2);
            (out_w, out_h, 1.0)
        }
    } else {
        let out_w = (lw & !1).max(2);
        let out_h = (lh & !1).max(2);
        (out_w, out_h, 1.0)
    }
}

#[derive(PartialEq, Eq, Debug, Clone, Copy)]
#[repr(C)]
pub struct Display(u32);

impl Display {
    pub fn primary() -> Display {
        Display(unsafe { CGMainDisplayID() })
    }

    pub fn online() -> Result<Vec<Display>, CGError> {
        unsafe {
            #[allow(invalid_value)]
            let mut arr: [u32; 16] = mem::MaybeUninit::uninit().assume_init();
            let mut len: u32 = 0;

            match CGGetOnlineDisplayList(16, arr.as_mut_ptr(), &mut len) {
                CGError::Success => (),
                x => return Err(x),
            }

            let mut res = Vec::with_capacity(16);
            for i in 0..len as usize {
                res.push(Display(*arr.get_unchecked(i)));
            }
            Ok(res)
        }
    }

    pub fn id(self) -> u32 {
        self.0
    }

    #[inline]
    fn stream_geometry(self) -> (usize, usize, f64) {
        let logical_w = unsafe { CGDisplayPixelsWide(self.0) };
        let logical_h = unsafe { CGDisplayPixelsHigh(self.0) };
        let backing_scale = unsafe { BackingScaleFactor(self.0) as f64 };
        let enable_retina = if backing_scale > 1.0 {
            *super::ENABLE_RETINA.lock().unwrap()
        } else {
            false
        };
        let target = TARGET_RESOLUTIONS.lock().unwrap().get(&self.0).copied();
        compute_stream_geometry(logical_w, logical_h, backing_scale, enable_retina, target)
    }

    pub fn width(self) -> usize {
        self.stream_geometry().0
    }

    pub fn height(self) -> usize {
        self.stream_geometry().1
    }

    pub fn is_builtin(self) -> bool {
        unsafe { CGDisplayIsBuiltin(self.0) != 0 }
    }

    pub fn is_primary(self) -> bool {
        unsafe { CGDisplayIsMain(self.0) != 0 }
    }

    pub fn is_active(self) -> bool {
        unsafe { CGDisplayIsActive(self.0) != 0 }
    }

    pub fn is_online(self) -> bool {
        unsafe { CGDisplayIsOnline(self.0) != 0 }
    }

    pub fn scale(self) -> f64 {
        self.stream_geometry().2
    }

    /// PocketDesk v4.3: True whenever a HiDPI display (`backing_scale > 1.0`) is being downscaled
    /// (`effective_scale + 0.01 < backing_scale`), INCLUDING exact 2:1 integer scale
    /// (`1920x1080` on a `3840x2160` 2x HiDPI monitor where `effective_scale == 1.0`).
    /// ScreenCaptureKit's 2:1 box filter + 4:2:0 NV12 subsampling visibly softens small UI text;
    /// with v4.3's ARM64 NEON SIMD `sharpen_y` (< 1 ms/frame), restoring crisp text costs < 2% CPU.
    pub fn is_hidpi_downscaled(self) -> bool {
        let backing_scale = unsafe { BackingScaleFactor(self.0) as f64 };
        is_hidpi_downscaled_scale(backing_scale, self.stream_geometry().2)
    }

    pub fn bounds(self) -> CGRect {
        unsafe { CGDisplayBounds(self.0) }
    }
}

#[inline]
pub(crate) fn is_hidpi_downscaled_scale(backing_scale: f64, effective_scale: f64) -> bool {
    backing_scale > 1.01 && effective_scale + 0.01 < backing_scale
}

#[cfg(test)]
mod tests {
    use super::{
        compute_stream_geometry, compute_stream_geometry_with_mode, is_hidpi_downscaled_scale,
        HIDPI_CAPTURE_2K, HIDPI_CAPTURE_LOGICAL, HIDPI_CAPTURE_NATIVE,
    };

    #[test]
    fn hidpi_downscaled_includes_2_to_1_integer_scale() {
        // 1920x1080 @ 2x HiDPI (3840x2160 backing -> 1920x1080 capture, effective_scale = 1.0)
        assert!(is_hidpi_downscaled_scale(2.0, 1.0));
        // Fractional downscale (3840x2160 -> 2560x1440, effective_scale = 1.333)
        assert!(is_hidpi_downscaled_scale(2.0, 2560.0 / 1920.0));
        // Native 4K 1:1 capture (effective_scale = 2.0 == backing_scale) -> no sharpen needed
        assert!(!is_hidpi_downscaled_scale(2.0, 2.0));
        // Non-HiDPI 1x display -> no sharpen needed
        assert!(!is_hidpi_downscaled_scale(1.0, 1.0));
    }

    #[test]
    fn hidpi_integer_divisor_adaptive_capture() {
        // Default (native mode, no controller request yet): 4K HiDPI (1920x1080 @ 2x) -> exact 1:1 3840x2160!
        let (w, h, s) =
            compute_stream_geometry_with_mode(1920, 1080, 2.0, true, None, HIDPI_CAPTURE_NATIVE);
        assert_eq!((w, h), (3840, 2160));
        assert!((s - 2.0).abs() < 1e-9);
        assert!(!is_hidpi_downscaled_scale(2.0, s));

        // 2K mode: 4K HiDPI -> 2560x1440 (scale 4/3)
        let (w, h, s) =
            compute_stream_geometry_with_mode(1920, 1080, 2.0, true, None, HIDPI_CAPTURE_2K);
        assert_eq!((w, h), (2560, 1440));
        assert!((s - 2560.0 / 1920.0).abs() < 1e-9);

        // Logical mode: 4K HiDPI -> 1920x1080 (scale 1.0)
        let (w, h, s) =
            compute_stream_geometry_with_mode(1920, 1080, 2.0, true, None, HIDPI_CAPTURE_LOGICAL);
        assert_eq!((w, h), (1920, 1080));
        assert!((s - 1.0).abs() < 1e-9);

        // 5K HiDPI (2560x1440 @ 2x = 5120x2880) in native mode caps cleanly at 4K 3840x2160
        let (w, h, s) =
            compute_stream_geometry_with_mode(2560, 1440, 2.0, true, None, HIDPI_CAPTURE_NATIVE);
        assert_eq!((w, h), (3840, 2160));
        assert!((s - 1.5).abs() < 1e-9);

        // 4K controller -> divisor 1 -> native 3840x2160, scale 2.0
        let (w, h, s) = compute_stream_geometry(1920, 1080, 2.0, true, Some((3840, 2160)));
        assert_eq!((w, h), (3840, 2160));
        assert!((s - 2.0).abs() < 1e-9);

        // 2K controller (2560x1440 / 2560x1600) -> exact 2K 2560x1440 (2.25x lighter than 4K)
        let (w, h, s) = compute_stream_geometry(1920, 1080, 2.0, true, Some((2560, 1440)));
        assert_eq!((w, h), (2560, 1440));
        assert!((s - 2560.0 / 1920.0).abs() < 1e-9);
        let (w, h, _) = compute_stream_geometry(1920, 1080, 2.0, true, Some((2560, 1600)));
        assert_eq!((w, h), (2560, 1440));

        // 1080p controller (fullscreen or windowed with taskbar) -> divisor 2 -> exact 1920x1080
        let (w, h, s) = compute_stream_geometry(1920, 1080, 2.0, true, Some((1920, 1080)));
        assert_eq!((w, h), (1920, 1080));
        assert!((s - 1.0).abs() < 1e-9);

        let (w, h, s) = compute_stream_geometry(1920, 1080, 2.0, true, Some((1920, 1010)));
        assert_eq!((w, h), (1920, 1080));
        assert!((s - 1.0).abs() < 1e-9);

        // 720p controller -> divisor 3 -> exact 1280x720, scale 2/3
        let (w, h, s) = compute_stream_geometry(1920, 1080, 2.0, true, Some((1280, 720)));
        assert_eq!((w, h), (1280, 720));
        assert!((s - 1280.0 / 1920.0).abs() < 1e-9);
        assert_eq!(((w as f64) / s).round() as usize, 1920);
        assert_eq!(((h as f64) / s).round() as usize, 1080);

        // 540p / small window -> divisor 4 -> exact 960x540, scale 0.5
        let (w, h, s) = compute_stream_geometry(1920, 1080, 2.0, true, Some((960, 540)));
        assert_eq!((w, h), (960, 540));
        assert!((s - 0.5).abs() < 1e-9);

        // 5K HiDPI (2560x1440 @ 2x = 5120x2880) default native mode caps cleanly at 4K 3840x2160
        let (w, h, s) = compute_stream_geometry(2560, 1440, 2.0, true, None);
        assert_eq!((w, h), (3840, 2160));
        assert!((s - 1.5).abs() < 1e-9);

        // Non-HiDPI 1x with no target stays untouched
        let (w, h, s) = compute_stream_geometry(3840, 2160, 1.0, true, None);
        assert_eq!((w, h), (3840, 2160));
        assert_eq!(s, 1.0);
    }
}
