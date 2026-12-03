use crate::{
    codec::{base_bitrate, codec_thread_num, enable_hwcodec_option, EncoderApi, EncoderCfg},
    convert::*,
    CodecFormat, EncodeInput, ImageFormat, ImageRgb, Pixfmt, HW_STRIDE_ALIGN,
};
use base::message_proto::{EncodedVideoFrame, EncodedVideoFrames, VideoFrame};
use hbb_common::{
    anyhow::{anyhow, bail, Context},
    bytes::Bytes,
    log,
    serde_derive::{Deserialize, Serialize},
    serde_json, ResultType,
};
use hwcodec::{
    common::{
        DataFormat, HwcodecErrno,
        Quality::{self, *},
        RateControl::{self, *},
    },
    ffmpeg::AVPixelFormat,
    ffmpeg_ram::{
        decode::{DecodeContext, DecodeFrame, Decoder},
        encode::{EncodeContext, EncodeFrame, Encoder},
        ffmpeg_linesize_offset_length, CodecInfo,
    },
};

#[cfg(all(test, windows, feature = "vram"))]
mod tests;

const DEFAULT_PIXFMT: AVPixelFormat = AVPixelFormat::AV_PIX_FMT_NV12;
pub const DEFAULT_FPS: i32 = 30;

static TARGET_FPS: std::sync::atomic::AtomicU32 =
    std::sync::atomic::AtomicU32::new(DEFAULT_FPS as u32);
static MACOS_H265_MAX_KBS: std::sync::atomic::AtomicU32 =
    std::sync::atomic::AtomicU32::new(24_000);
static MACOS_DIRECT_PATH: std::sync::atomic::AtomicBool =
    std::sync::atomic::AtomicBool::new(true);

#[inline]
pub fn set_macos_direct_path(is_direct: bool) {
    MACOS_DIRECT_PATH.store(is_direct, std::sync::atomic::Ordering::Relaxed);
}

#[inline]
pub fn macos_direct_path() -> bool {
    MACOS_DIRECT_PATH.load(std::sync::atomic::Ordering::Relaxed)
}

#[inline]
pub fn macos_desktop_bitrate_multiplier(is_direct: bool) -> f32 {
    if is_direct {
        1.55
    } else {
        // PocketDesk v4.3: healthy UDP-KCP relay sustains 5.5-8 Mbps cleanly; lift relay
        // multiplier from 1.15 -> 1.45 so 1080p60 HiDPI text stays crisp without starving VT.
        1.45
    }
}

#[inline]
pub fn macos_vt_max_qp(ratio: f32) -> i32 {
    if ratio >= 1.0 {
        24
    } else if ratio >= 0.65 {
        26
    } else if ratio >= 0.45 {
        32
    } else {
        38
    }
}

/// Resolution-aware MaxAllowedFrameQP for VideoToolbox: at 4K (>2560x1440), give 4 QP points of
/// headroom so Apple Silicon LowLatencyRateControl absorbs 4K IDR bursts without skipping frames
/// while 2x Retina subpixels keep text edges razor-sharp.
#[inline]
pub fn macos_vt_max_qp_for_res(ratio: f32, width: usize, height: usize) -> i32 {
    let base = macos_vt_max_qp(ratio);
    if width.saturating_mul(height) > 2560 * 1440 {
        (base + 4).clamp(24, 42)
    } else {
        base
    }
}

/// Adaptive MaxAllowedFrameQP booster for VideoToolbox when rate control encounters a
/// complex frame skip (`kVTEncodeInfo_FrameDropped`): relaxes QP smoothly instead of dropping
/// consecutive frames, then recovers back to sharp text QP after steady frames.
#[derive(Debug, Default, Clone, Copy)]
pub struct VtAdaptiveQp {
    pub qp_boost: i32,
    pub clean_streak: u32,
}

impl VtAdaptiveQp {
    pub fn effective_qp(&self, base_qp: i32) -> i32 {
        (base_qp + self.qp_boost).clamp(18, 44)
    }

    /// Returns `true` if effective QP changed and should be pushed to VTCompressionSession.
    pub fn on_frame_skipped(&mut self) -> bool {
        self.clean_streak = 0;
        let next = (self.qp_boost + 6).min(18);
        if next != self.qp_boost {
            self.qp_boost = next;
            true
        } else {
            false
        }
    }

    /// Returns `true` if QP tightened after a streak of clean frames.
    pub fn on_frame_encoded(&mut self) -> bool {
        if self.qp_boost == 0 {
            return false;
        }
        self.clean_streak = self.clean_streak.saturating_add(1);
        if self.clean_streak >= 30 {
            self.clean_streak = 0;
            self.qp_boost = (self.qp_boost - 2).max(0);
            true
        } else {
            false
        }
    }
}

pub fn set_target_fps(fps: u32) {
    TARGET_FPS.store(fps.clamp(10, 120), std::sync::atomic::Ordering::Relaxed);
}

pub fn target_fps() -> u32 {
    TARGET_FPS.load(std::sync::atomic::Ordering::Relaxed).clamp(10, 120)
}

pub fn set_macos_h265_max_kbs(kbs: u32) {
    MACOS_H265_MAX_KBS.store(kbs.clamp(6_000, 42_000), std::sync::atomic::Ordering::Relaxed);
}

pub fn macos_h265_max_kbs() -> u32 {
    MACOS_H265_MAX_KBS
        .load(std::sync::atomic::Ordering::Relaxed)
        .clamp(6_000, 42_000)
}
const DEFAULT_GOP: i32 = i32::MAX;
const DEFAULT_HW_QUALITY: Quality = Quality_Default;
pub const ERR_HEVC_POC: i32 = HwcodecErrno::HWCODEC_ERR_HEVC_COULD_NOT_FIND_POC as i32;

crate::generate_call_macro!(call_yuv, false);

#[cfg(not(target_os = "android"))]
lazy_static::lazy_static! {
    static ref CONFIG: std::sync::Arc<std::sync::Mutex<Option<HwCodecConfig>>> = Default::default();
    static ref CONFIG_SET_BY_IPC: std::sync::Arc<std::sync::Mutex<bool>> = Default::default();
}

#[derive(Debug, Clone)]
pub struct HwRamEncoderConfig {
    pub name: String,
    pub mc_name: Option<String>,
    pub width: usize,
    pub height: usize,
    pub quality: f32,
    pub keyframe_interval: Option<usize>,
}

#[cfg(target_os = "macos")]
struct NativeVtHevc {
    handle: *mut hbb_common::libc::c_void,
    width: usize,
    height: usize,
    y_stride: usize,
    uv_stride: usize,
    uv_offset: usize,
    first_frame: bool,
    pending_keyframe: bool,
    low_latency_rc: bool,
    last_kbs: u32,
    last_fps: u32,
    base_max_qp: i32,
    adaptive_qp: VtAdaptiveQp,
    telemetry_at: std::time::Instant,
    submitted: u64,
    submit_us: u64,
    poll_us: u64,
    capacity_skips: u64,
    output_frames: u64,
    last_input: Option<(i64, std::time::Instant)>,
}

#[cfg(target_os = "macos")]
unsafe impl Send for NativeVtHevc {}

#[cfg(target_os = "macos")]
unsafe extern "C" fn vt_hevc_output_trampoline(
    user_data: *mut hbb_common::libc::c_void,
    data: *const u8,
    len: usize,
    pts_ms: i64,
    is_key: i32,
) {
    if user_data.is_null() || data.is_null() || len == 0 {
        return;
    }
    let frames = &mut *(user_data as *mut Vec<EncodeFrame>);
    let slice = std::slice::from_raw_parts(data, len);
    frames.push(EncodeFrame {
        data: slice.to_vec(),
        pts: pts_ms,
        key: is_key,
    });
}

#[cfg(target_os = "macos")]
impl NativeVtHevc {
    fn new(width: usize, height: usize, kbs: u32, fps: u32, gop: i32, max_qp: i32) -> Option<Self> {
        let mut llrc = false;
        let handle = unsafe {
            crate::quartz::ffi::rustdesk_vt_hevc_create(
                width as i32,
                height as i32,
                kbs as i32,
                fps as i32,
                gop,
                max_qp,
                &mut llrc as *mut bool,
            )
        };
        if handle.is_null() {
            return None;
        }
        let align = HW_STRIDE_ALIGN.max(1);
        let y_stride = if align > 1 {
            (width + align - 1) & !(align - 1)
        } else {
            width
        };
        let uv_stride = y_stride;
        let uv_offset = y_stride * height;
        Some(Self {
            handle,
            width,
            height,
            y_stride,
            uv_stride,
            uv_offset,
            first_frame: true,
            pending_keyframe: false,
            low_latency_rc: llrc,
            last_kbs: kbs,
            last_fps: fps,
            base_max_qp: max_qp,
            adaptive_qp: VtAdaptiveQp::default(),
            telemetry_at: std::time::Instant::now(),
            submitted: 0, submit_us: 0, poll_us: 0, capacity_skips: 0, output_frames: 0, last_input: None,
        })
    }

    fn request_keyframe(&mut self) -> bool {
        self.pending_keyframe = true;
        true
    }

    fn update(&mut self, kbs: u32, fps: u32, max_qp: i32) -> ResultType<()> {
        let eff_qp = self.adaptive_qp.effective_qp(max_qp);
        let result = unsafe {
            crate::quartz::ffi::rustdesk_vt_hevc_update(self.handle, kbs as i32, fps as i32, eff_qp)
        };
        if result != 0 { bail!("Native VT property update failed: {result}"); }
        self.last_kbs = kbs;
        self.last_fps = fps;
        self.base_max_qp = max_qp;
        Ok(())
    }

    fn collect(&mut self, idle: bool) -> ResultType<Vec<EncodeFrame>> {
        let mut frames = Vec::<EncodeFrame>::with_capacity(2);
        let mut dropped = 0u32;
        let poll_started = std::time::Instant::now();
        // The trampoline runs synchronously inside poll, never on a VT callback.
        let result = unsafe {
            crate::quartz::ffi::rustdesk_vt_hevc_poll(
                self.handle, idle, vt_hevc_output_trampoline,
                &mut frames as *mut Vec<EncodeFrame> as *mut hbb_common::libc::c_void,
                &mut dropped,
            )
        };
        self.poll_us = self.poll_us.saturating_add(poll_started.elapsed().as_micros() as u64);
        if result < 0 {
            log::error!("Native VT instance failed irrecoverably: {result}");
            bail!(crate::codec::ENCODE_NEED_SWITCH);
        }
        self.output_frames = self.output_frames.saturating_add(frames.len() as u64);
        if frames.iter().any(|frame| frame.key == 1) {
            self.first_frame = false;
            self.pending_keyframe = false;
        }
        let changed = if dropped > 0 {
            self.adaptive_qp.on_frame_skipped()
        } else if !frames.is_empty() {
            self.adaptive_qp.on_frame_encoded()
        } else { false };
        if changed {
            self.update(self.last_kbs, self.last_fps, self.base_max_qp)?;
        }
        if idle && (self.pending_keyframe || self.first_frame) {
            if let Some((ms, at)) = self.last_input {
                let pts = ms.saturating_add(at.elapsed().as_millis().min(i64::MAX as u128) as i64);
                let begin = std::time::Instant::now();
                let result = unsafe { crate::quartz::ffi::rustdesk_vt_hevc_repeat(self.handle, pts) };
                self.submit_us = self.submit_us.saturating_add(begin.elapsed().as_micros() as u64);
                if result < 0 {
            log::error!("Native VT instance failed irrecoverably: {result}");
            bail!(crate::codec::ENCODE_NEED_SWITCH);
        }
                if result == 0 { self.submitted = self.submitted.saturating_add(1); }
                if result == 2 { self.capacity_skips = self.capacity_skips.saturating_add(1); }
            }
        }
        if self.telemetry_at.elapsed() >= std::time::Duration::from_secs(10) {
            let mut metrics = [0u64; 6];
            unsafe { crate::quartz::ffi::rustdesk_vt_hevc_metrics(self.handle, metrics.as_mut_ptr()); }
            log::info!("VT_PIPELINE_STATS submitted={} output={} capacity_skips={} submit_attempt_avg_us={} poll_total_us={} completed={} completion_avg_us={} completion_max_us={} rate_control_drops={} in_flight={} output_queue={}",
                self.submitted, self.output_frames, self.capacity_skips, self.submit_us / self.submitted.saturating_add(self.capacity_skips).max(1),
                self.poll_us, metrics[0], metrics[1] / metrics[0].max(1), metrics[2], metrics[3], metrics[4], metrics[5]);
            self.telemetry_at = std::time::Instant::now();
        }
        Ok(frames)
    }

    fn encode_input(&mut self, input: EncodeInput, ms: i64) -> ResultType<Vec<EncodeFrame>> {
        let mut frames = self.collect(false)?;
        let force_key = self.first_frame || self.pending_keyframe;
        let submit_started = std::time::Instant::now();
        let result = unsafe {
            match input {
                EncodeInput::Nv12Surface(surface) => crate::quartz::ffi::rustdesk_vt_hevc_submit_surface(
                    self.handle, surface, ms, force_key,
                ),
                EncodeInput::YUV(yuv) => crate::quartz::ffi::rustdesk_vt_hevc_submit(
                    self.handle, yuv.as_ptr(), yuv.len(), self.y_stride,
                    self.uv_offset, self.uv_stride, ms, force_key,
                ),
                _ => bail!("unsupported native VT input"),
            }
        };
        self.submit_us = self.submit_us.saturating_add(submit_started.elapsed().as_micros() as u64);
        if result < 0 {
            log::error!("Native VT instance failed irrecoverably: {result}");
            bail!(crate::codec::ENCODE_NEED_SWITCH);
        }
        if result == 0 {
            self.submitted = self.submitted.saturating_add(1);
            self.last_input = Some((ms, submit_started));
        }
        if result == 2 { self.capacity_skips = self.capacity_skips.saturating_add(1); }
        // result==2 is a pre-submit capacity skip, not a rate-control drop.
        // It must not relax QP or invalidate reference frames.
        frames.extend(self.collect(false)?);
        if frames.is_empty() {
            Err(hbb_common::anyhow::Error::new(crate::VpxNoOutput))
        } else { Ok(frames) }
    }

    fn encode(&mut self, yuv: &[u8], ms: i64) -> ResultType<Vec<EncodeFrame>> {
        self.encode_input(EncodeInput::YUV(yuv), ms)
    }

    fn yuvfmt(&self) -> crate::EncodeYuvFormat {
        crate::EncodeYuvFormat {
            pixfmt: Pixfmt::NV12,
            w: self.width,
            h: self.height,
            stride: vec![self.y_stride, self.uv_stride],
            u: self.uv_offset,
            v: 0,
        }
    }
}

#[cfg(target_os = "macos")]
impl Drop for NativeVtHevc {
    fn drop(&mut self) {
        if !self.handle.is_null() {
            unsafe {
                crate::quartz::ffi::rustdesk_vt_hevc_destroy(self.handle);
            }
            self.handle = std::ptr::null_mut();
        }
    }
}

enum HwEncoderBackend {
    Ffmpeg(Encoder),
    #[cfg(target_os = "macos")]
    NativeVt(NativeVtHevc),
}

pub struct HwRamEncoder {
    encoder: HwEncoderBackend,
    pub format: DataFormat,
    pub pixfmt: AVPixelFormat,
    bitrate: u32, //kbs
    fps: u32,
    applied_fps: u32,
    last_reconfig: Option<std::time::Instant>,
    config: HwRamEncoderConfig,
}

impl EncoderApi for HwRamEncoder {
    fn new(cfg: EncoderCfg, _i444: bool) -> ResultType<Self>
    where
        Self: Sized,
    {
        match cfg {
            EncoderCfg::HWRAM(config) => {
                let is_vt = cfg!(target_os = "macos") && config.name.contains("videotoolbox");
                let fps = if is_vt {
                    target_fps()
                } else {
                    DEFAULT_FPS as u32
                };
                let bitrate = Self::calc_bitrate_for_config(&config, config.quality, fps);
                let gop = config.keyframe_interval.unwrap_or(DEFAULT_GOP as _) as i32;
                let format = match Encoder::format_from_name(config.name.clone()) {
                    Ok(format) => format,
                    Err(_) => {
                        return Err(anyhow!(format!(
                            "failed to get format from name:{}",
                            config.name
                        )))
                    }
                };
                #[cfg(target_os = "macos")]
                if config.name == "hevc_videotoolbox" {
                    let max_qp = macos_vt_max_qp_for_res(config.quality, config.width, config.height);
                    if let Some(vt) = NativeVtHevc::new(
                        config.width,
                        config.height,
                        bitrate,
                        fps,
                        gop,
                        max_qp,
                    ) {
                        log::info!(
                            "macOS native VTCompressionSession HEVC encoder started: {}x{}, fps={}, bitrate={} kbps (quality={:.2}, max_qp={}, low_latency_rc={}, profile=see_native_property_log, bounded_async_slots=2)",
                            config.width,
                            config.height,
                            fps,
                            bitrate,
                            config.quality,
                            max_qp,
                            vt.low_latency_rc
                        );
                        return Ok(HwRamEncoder {
                            encoder: HwEncoderBackend::NativeVt(vt),
                            format,
                            pixfmt: DEFAULT_PIXFMT,
                            bitrate,
                            fps,
                            applied_fps: fps,
                            last_reconfig: None,
                            config,
                        });
                    }
                    log::warn!("macOS native VTCompressionSession HEVC unavailable, falling back to FFmpeg hwcodec");
                }
                let ctx = Self::build_encode_context(&config, bitrate, fps);
                match Encoder::new(ctx.clone()) {
                    Ok(encoder) => {
                        if is_vt {
                            log::info!(
                                "macOS FFmpeg videotoolbox encoder started: {} {}x{}, fps={}, bitrate={} kbps (quality={:.2}, rc=VBR)",
                                config.name,
                                config.width,
                                config.height,
                                fps,
                                bitrate,
                                config.quality
                            );
                        }
                        Ok(HwRamEncoder {
                            encoder: HwEncoderBackend::Ffmpeg(encoder),
                            format,
                            pixfmt: ctx.pixfmt,
                            bitrate,
                            fps,
                            applied_fps: fps,
                            last_reconfig: None,
                            config,
                        })
                    }
                    Err(_) => Err(anyhow!(format!("Failed to create encoder"))),
                }
            }
            _ => Err(anyhow!("encoder type mismatch")),
        }
    }

    fn encode_to_message(&mut self, input: EncodeInput, ms: i64) -> ResultType<VideoFrame> {
        #[cfg(target_os = "macos")]
        let encoded = if let HwEncoderBackend::NativeVt(vt) = &mut self.encoder {
            vt.encode_input(input, ms)?
        } else { self.encode(input.yuv()?, ms)? };
        #[cfg(not(target_os = "macos"))]
        let encoded = self.encode(input.yuv()?, ms)?;
        Self::frames_to_message(self.format, encoded)
    }

    fn drain_to_message(&mut self, _idle: bool) -> ResultType<Option<VideoFrame>> {
        #[cfg(target_os = "macos")]
        if let HwEncoderBackend::NativeVt(vt) = &mut self.encoder {
            let frames = vt.collect(_idle)?;
            if !frames.is_empty() { return Self::frames_to_message(self.format, frames).map(Some); }
        }
        Ok(None)
    }

    #[cfg(target_os = "macos")]
    fn accepts_nv12_surface(&self) -> bool {
        matches!(self.encoder, HwEncoderBackend::NativeVt(_))
    }

    fn yuvfmt(&self) -> crate::EncodeYuvFormat {
        match &self.encoder {
            #[cfg(target_os = "macos")]
            HwEncoderBackend::NativeVt(vt) => vt.yuvfmt(),
            HwEncoderBackend::Ffmpeg(enc) => {
                let pixfmt = if self.pixfmt == AVPixelFormat::AV_PIX_FMT_NV12 {
                    Pixfmt::NV12
                } else {
                    Pixfmt::I420
                };
                let stride = enc
                    .linesize
                    .clone()
                    .drain(..)
                    .map(|i| i as usize)
                    .collect();
                crate::EncodeYuvFormat {
                    pixfmt,
                    w: enc.ctx.width as _,
                    h: enc.ctx.height as _,
                    stride,
                    u: enc.offset[0] as _,
                    v: if pixfmt == Pixfmt::NV12 {
                        0
                    } else {
                        enc.offset[1] as _
                    },
                }
            }
        }
    }

    #[cfg(feature = "vram")]
    fn input_texture(&self) -> bool {
        false
    }

    fn set_quality(&mut self, ratio: f32) -> ResultType<()> {
        self.config.quality = ratio;
        if cfg!(target_os = "macos") && self.config.name.contains("videotoolbox") {
            self.maybe_reconfigure_videotoolbox("quality")?;
            return Ok(());
        }
        let mut bitrate = Self::bitrate(
            &self.config.name,
            self.config.width,
            self.config.height,
            ratio,
        );
        if bitrate > 0 {
            bitrate = Self::check_bitrate_range(&self.config, bitrate);
            if let HwEncoderBackend::Ffmpeg(enc) = &mut self.encoder {
                enc.set_bitrate(bitrate as _).ok();
            }
            self.bitrate = bitrate;
        }
        Ok(())
    }

    fn set_fps(&mut self, fps: u32) -> ResultType<()> {
        let clamped = fps.clamp(10, 120);
        set_target_fps(clamped);
        if cfg!(target_os = "macos") && self.config.name.contains("videotoolbox") {
            self.fps = clamped;
            self.maybe_reconfigure_videotoolbox("fps")?;
        }
        Ok(())
    }

    fn set_max_bitrate_kbs(&mut self, kbs: u32) -> ResultType<()> {
        set_macos_h265_max_kbs(kbs);
        if cfg!(target_os = "macos") && self.config.name.contains("videotoolbox") {
            self.maybe_reconfigure_videotoolbox("max_bitrate")?;
        }
        Ok(())
    }

    fn request_keyframe(&mut self) -> bool {
        #[cfg(target_os = "macos")]
        if let HwEncoderBackend::NativeVt(vt) = &mut self.encoder {
            return vt.request_keyframe();
        }
        false
    }

    fn bitrate(&self) -> u32 {
        self.bitrate
    }

    fn support_changing_quality(&self) -> bool {
        ["vaapi"].iter().all(|&x| !self.config.name.contains(x))
    }

    fn latency_free(&self) -> bool {
        #[cfg(target_os = "macos")]
        if matches!(self.encoder, HwEncoderBackend::NativeVt(_)) {
            return true;
        }
        ["mediacodec", "videotoolbox"]
            .iter()
            .all(|&x| !self.config.name.contains(x))
    }

    fn is_hardware(&self) -> bool {
        true
    }

    fn disable(&self) {
        HwCodecConfig::clear(false, true);
    }
}

impl HwRamEncoder {
    fn frames_to_message(format: DataFormat, encoded: Vec<EncodeFrame>) -> ResultType<VideoFrame> {
        if encoded.is_empty() { return Err(hbb_common::anyhow::Error::new(crate::VpxNoOutput)); }
        let frames = EncodedVideoFrames {
            frames: encoded.into_iter().map(|frame| EncodedVideoFrame {
                data: Bytes::from(frame.data), pts: frame.pts, key: frame.key == 1,
                ..Default::default()
            }).collect::<Vec<_>>().into(),
            ..Default::default()
        };
        let mut vf = VideoFrame::new();
        match format {
            DataFormat::H264 => vf.set_h264s(frames),
            DataFormat::H265 => vf.set_h265s(frames),
            _ => bail!("unsupported format: {format:?}"),
        }
        Ok(vf)
    }

    pub fn try_get(format: CodecFormat) -> Option<CodecInfo> {
        let mut info = None;
        let best = CodecInfo::prioritized(HwCodecConfig::get().ram_encode);
        match format {
            CodecFormat::H264 => {
                if let Some(v) = best.h264 {
                    info = Some(v);
                }
            }
            CodecFormat::H265 => {
                if let Some(v) = best.h265 {
                    info = Some(v);
                }
            }
            _ => {}
        }
        info
    }

    pub fn encode(&mut self, yuv: &[u8], ms: i64) -> ResultType<Vec<EncodeFrame>> {
        match &mut self.encoder {
            #[cfg(target_os = "macos")]
            HwEncoderBackend::NativeVt(vt) => vt.encode(yuv, ms),
            HwEncoderBackend::Ffmpeg(enc) => match enc.encode(yuv, ms) {
                Ok(v) => {
                    let mut data = Vec::<EncodeFrame>::new();
                    data.append(v);
                    Ok(data)
                }
                Err(code) => Err(anyhow!("RAM encode failed: {}", code)),
            },
        }
    }

    fn build_encode_context(config: &HwRamEncoderConfig, bitrate: u32, fps: u32) -> EncodeContext {
        let rc = Self::rate_control(config);
        let gop = config.keyframe_interval.unwrap_or(DEFAULT_GOP as _) as i32;
        EncodeContext {
            name: config.name.clone(),
            mc_name: config.mc_name.clone(),
            width: config.width as _,
            height: config.height as _,
            pixfmt: DEFAULT_PIXFMT,
            align: HW_STRIDE_ALIGN as _,
            kbs: bitrate as i32,
            fps: fps.clamp(10, 120) as i32,
            gop,
            quality: DEFAULT_HW_QUALITY,
            rc,
            q: -1,
            thread_count: codec_thread_num(16) as _, // ffmpeg's thread_count is used for cpu
        }
    }

    fn calc_bitrate_for_config(config: &HwRamEncoderConfig, ratio: f32, fps: u32) -> u32 {
        let mut bitrate = Self::bitrate(&config.name, config.width, config.height, ratio);
        #[cfg(target_os = "macos")]
        if config.name.contains("videotoolbox") && bitrate > 0 {
            // PocketDesk v4.0: Link-aware macOS desktop bitrate baseline (1.55x on direct/WG
            // vs smoother 1.15x on WAN relay) + FPS compensation (0.45 exponent), bounded by
            // macos_h265_max_kbs and 1.6x VT DataRateLimits smoothing.
            let mult = macos_desktop_bitrate_multiplier(macos_direct_path());
            let fps_scale = (fps.clamp(15, 120) as f32 / 30.0).powf(0.45);
            bitrate = ((bitrate as f32) * mult * fps_scale).round() as u32;
        }
        Self::check_bitrate_range(config, bitrate)
    }

    fn maybe_reconfigure_videotoolbox(&mut self, reason: &str) -> ResultType<()> {
        let new_bitrate = Self::calc_bitrate_for_config(&self.config, self.config.quality, self.fps);
        if new_bitrate == 0 {
            return Ok(());
        }
        let old_bitrate = self.bitrate.max(1);
        let old_fps = self.applied_fps.max(1);

        // Native Apple VTCompressionSession updates AverageBitRate, ExpectedFrameRate, and
        // MaxAllowedFrameQP live via VTSessionSetProperty with zero session recreation.
        #[cfg(target_os = "macos")]
        if let HwEncoderBackend::NativeVt(vt) = &mut self.encoder {
            if new_bitrate == old_bitrate && self.fps == old_fps {
                return Ok(());
            }
            let max_qp = macos_vt_max_qp_for_res(self.config.quality, self.config.width, self.config.height);
            vt.update(new_bitrate, self.fps, max_qp)?;
            if reason == "max_bitrate"
                || new_bitrate.abs_diff(old_bitrate) * 20 >= old_bitrate
                || self.fps.abs_diff(old_fps) >= 5
            {
                log::info!(
                    "macOS native VT HEVC live-updated ({reason}): {}x{}, fps={}->{}, bitrate={}->{} kbps (quality={:.2}, max_qp={})",
                    self.config.width,
                    self.config.height,
                    old_fps,
                    self.fps,
                    old_bitrate,
                    new_bitrate,
                    self.config.quality,
                    max_qp
                );
            }
            self.bitrate = new_bitrate;
            self.applied_fps = self.fps;
            return Ok(());
        }

        // Fallback FFmpeg hwcodec path: only rebuild on large changes with cooldown.
        let bitrate_rel = new_bitrate.abs_diff(old_bitrate) as f32 / old_bitrate as f32;
        let fps_diff = self.fps.abs_diff(old_fps);
        let fps_rel = fps_diff as f32 / old_fps as f32;

        let bitrate_changed = bitrate_rel >= 0.18;
        let fps_changed = fps_diff >= 8 && fps_rel >= 0.18;
        if !bitrate_changed && !fps_changed {
            return Ok(());
        }

        let major_jump = new_bitrate >= old_bitrate.saturating_mul(2)
            || old_bitrate >= new_bitrate.saturating_mul(2)
            || self.fps >= old_fps.saturating_mul(2)
            || old_fps >= self.fps.saturating_mul(2);
        if !major_jump {
            if let Some(last) = self.last_reconfig {
                if last.elapsed() < std::time::Duration::from_millis(2500) {
                    return Ok(());
                }
            }
        }

        let ctx = Self::build_encode_context(&self.config, new_bitrate, self.fps);
        match Encoder::new(ctx) {
            Ok(new_encoder) => {
                self.encoder = HwEncoderBackend::Ffmpeg(new_encoder);
                log::info!(
                    "macOS FFmpeg videotoolbox reconfigured ({reason}): {}x{}, fps={}->{}, bitrate={}->{} kbps (quality={:.2})",
                    self.config.width,
                    self.config.height,
                    old_fps,
                    self.fps,
                    old_bitrate,
                    new_bitrate,
                    self.config.quality
                );
                self.bitrate = new_bitrate;
                self.applied_fps = self.fps;
                self.last_reconfig = Some(std::time::Instant::now());
            }
            Err(_) => {
                log::warn!(
                    "macOS FFmpeg videotoolbox reconfigure ({reason}) failed for fps={}, bitrate={} kbps; keeping active encoder",
                    self.fps,
                    new_bitrate
                );
            }
        }
        Ok(())
    }

    fn rate_control(_config: &HwRamEncoderConfig) -> RateControl {
        #[cfg(target_os = "android")]
        if _config.name.contains("mediacodec") {
            return RC_VBR;
        }
        #[cfg(target_os = "macos")]
        if _config.name.contains("videotoolbox") {
            return RC_VBR;
        }
        RC_CBR
    }

    pub fn bitrate(name: &str, width: usize, height: usize, ratio: f32) -> u32 {
        Self::calc_bitrate(width, height, ratio, name.contains("h264"))
    }

    pub fn calc_bitrate(width: usize, height: usize, ratio: f32, h264: bool) -> u32 {
        let base = base_bitrate(width as _, height as _) as f32 * ratio;
        let threshold = 2000.0;
        let decay_rate = 0.001; // 1000 * 0.001 = 1
        let factor: f32 = if cfg!(target_os = "android") {
            // https://stackoverflow.com/questions/26110337/what-are-valid-bit-rates-to-set-for-mediacodec?rq=3
            if base > threshold {
                1.0 + 4.0 / (1.0 + (base - threshold) * decay_rate)
            } else {
                5.0
            }
        } else if h264 {
            if base > threshold {
                1.0 + 1.0 / (1.0 + (base - threshold) * decay_rate)
            } else {
                2.0
            }
        } else {
            if base > threshold {
                1.0 + 0.5 / (1.0 + (base - threshold) * decay_rate)
            } else {
                1.5
            }
        };
        (base * factor) as u32
    }

    pub fn check_bitrate_range(_config: &HwRamEncoderConfig, bitrate: u32) -> u32 {
        #[cfg(target_os = "android")]
        if _config.name.contains("mediacodec") {
            let info = crate::android::ffi::get_codec_info();
            if let Some(info) = info {
                if let Some(codec) = info
                    .codecs
                    .iter()
                    .find(|c| Some(c.name.clone()) == _config.mc_name && c.is_encoder)
                {
                    if codec.max_bitrate > codec.min_bitrate {
                        if bitrate > codec.max_bitrate {
                            return codec.max_bitrate;
                        }
                        if bitrate < codec.min_bitrate {
                            return codec.min_bitrate;
                        }
                    }
                }
            }
        }
        #[cfg(target_os = "macos")]
        if _config.name.contains("videotoolbox") {
            // Respect the user's H.265 bitrate cap slider at ALL resolutions (1080p, 2K, 4K),
            // AND apply a smooth WAN-relay guardrail (R3.1: 8 Mbps for <=1080p, 12 Mbps for >1080p
            // Retina) so 10 Mbps+ 1080p bursts never trip cross-ISP UDP shapers.
            let mut max_kbs = macos_h265_max_kbs();
            if !macos_direct_path() {
                let relay_cap = if _config.width.saturating_mul(_config.height) <= 1920 * 1080 {
                    8_000
                } else {
                    16_000
                };
                max_kbs = max_kbs.min(relay_cap);
            }
            if bitrate > max_kbs {
                return max_kbs;
            }
        }
        bitrate
    }
}

pub struct HwRamDecoder {
    decoder: Decoder,
    pub info: CodecInfo,
}

impl HwRamDecoder {
    pub fn try_get(format: CodecFormat) -> Option<CodecInfo> {
        let mut info = None;
        let soft = CodecInfo::soft();
        match format {
            CodecFormat::H264 => {
                if let Some(v) = soft.h264 {
                    info = Some(v);
                }
            }
            CodecFormat::H265 => {
                if let Some(v) = soft.h265 {
                    info = Some(v);
                }
            }
            _ => {}
        }
        if enable_hwcodec_option() {
            let best = CodecInfo::prioritized(HwCodecConfig::get().ram_decode);
            match format {
                CodecFormat::H264 => {
                    if let Some(v) = best.h264 {
                        info = Some(v);
                    }
                }
                CodecFormat::H265 => {
                    if let Some(v) = best.h265 {
                        info = Some(v);
                    }
                }
                _ => {}
            }
        }
        info
    }

    pub fn new(format: CodecFormat) -> ResultType<Self> {
        let info = HwRamDecoder::try_get(format);
        log::info!("try create {info:?} ram decoder");
        let Some(info) = info else {
            bail!("unsupported format: {:?}", format);
        };
        let ctx = DecodeContext {
            name: info.name.clone(),
            device_type: info.hwdevice.clone(),
            thread_count: codec_thread_num(16) as _,
        };
        match Decoder::new(ctx) {
            Ok(decoder) => Ok(HwRamDecoder { decoder, info }),
            Err(_) => {
                HwCodecConfig::clear(false, false);
                Err(anyhow!(format!("Failed to create decoder")))
            }
        }
    }
    /// Decode every packet to preserve references, but convert only the latest
    /// available picture. DecodeFrame owns its planes, so taking it out of the
    /// decoder's scratch Vec is safe across subsequent calls (no plane copy).
    pub fn decode_latest_to_rgb(
        &mut self,
        frames: &EncodedVideoFrames,
        rgb: &mut ImageRgb,
        i420: &mut Vec<u8>,
        present: bool,
        decode_us: &mut u64,
    ) -> ResultType<bool> {
        let mut latest = None;
        for packet in frames.frames.iter() {
            let started = std::time::Instant::now();
            let decoded = self.decoder.decode(&packet.data).map_err(|e| anyhow!(e))?;
            *decode_us = decode_us.saturating_add(started.elapsed().as_micros() as u64);
            if let Some(frame) = decoded.pop() {
                latest = Some(frame);
            }
        }
        if let Some(frame) = latest {
            if present { HwRamDecoderImage { frame: &frame }.to_fmt(rgb, i420)?; }
            Ok(true)
        } else {
            Ok(false)
        }
    }

    pub fn decode<'a>(&'a mut self, data: &[u8]) -> ResultType<Vec<HwRamDecoderImage<'a>>> {
        match self.decoder.decode(data) {
            Ok(v) => Ok(v.iter().map(|f| HwRamDecoderImage { frame: f }).collect()),
            Err(e) => Err(anyhow!(e)),
        }
    }
}

pub struct HwRamDecoderImage<'a> {
    frame: &'a DecodeFrame,
}

impl HwRamDecoderImage<'_> {
    // rgb [in/out] fmt and stride must be set in ImageRgb
    pub fn to_fmt(&self, rgb: &mut ImageRgb, i420: &mut Vec<u8>) -> ResultType<()> {
        let frame = self.frame;
        let width = frame.width;
        let height = frame.height;
        rgb.w = width as _;
        rgb.h = height as _;
        let dst_align = rgb.align();
        let bytes_per_row = (rgb.w * 4 + dst_align - 1) & !(dst_align - 1);
        rgb.raw.resize(rgb.h * bytes_per_row, 0);
        match frame.pixfmt {
            AVPixelFormat::AV_PIX_FMT_NV12 => {
                // I420ToARGB is much faster than NV12ToARGB in tests on Windows
                if cfg!(windows) {
                    let Ok((linesize_i420, offset_i420, len_i420)) = ffmpeg_linesize_offset_length(
                        AVPixelFormat::AV_PIX_FMT_YUV420P,
                        width as _,
                        height as _,
                        HW_STRIDE_ALIGN,
                    ) else {
                        bail!("failed to get i420 linesize, offset, length");
                    };
                    i420.resize(len_i420 as _, 0);
                    let i420_offset_y = unsafe { i420.as_ptr().add(0) as _ };
                    let i420_offset_u = unsafe { i420.as_ptr().add(offset_i420[0] as _) as _ };
                    let i420_offset_v = unsafe { i420.as_ptr().add(offset_i420[1] as _) as _ };
                    call_yuv!(NV12ToI420(
                        frame.data[0].as_ptr(),
                        frame.linesize[0],
                        frame.data[1].as_ptr(),
                        frame.linesize[1],
                        i420_offset_y,
                        linesize_i420[0],
                        i420_offset_u,
                        linesize_i420[1],
                        i420_offset_v,
                        linesize_i420[2],
                        width,
                        height,
                    ));
                    let f = match rgb.fmt() {
                        ImageFormat::ARGB => I420ToARGB,
                        ImageFormat::ABGR => I420ToABGR,
                        _ => bail!("unsupported format: {:?} -> {:?}", frame.pixfmt, rgb.fmt()),
                    };
                    call_yuv!(f(
                        i420_offset_y,
                        linesize_i420[0],
                        i420_offset_u,
                        linesize_i420[1],
                        i420_offset_v,
                        linesize_i420[2],
                        rgb.raw.as_mut_ptr(),
                        bytes_per_row as _,
                        width,
                        height,
                    ));
                } else {
                    let f = match rgb.fmt() {
                        ImageFormat::ARGB => NV12ToARGB,
                        ImageFormat::ABGR => NV12ToABGR,
                        _ => bail!("unsupported format: {:?} -> {:?}", frame.pixfmt, rgb.fmt()),
                    };
                    call_yuv!(f(
                        frame.data[0].as_ptr(),
                        frame.linesize[0],
                        frame.data[1].as_ptr(),
                        frame.linesize[1],
                        rgb.raw.as_mut_ptr(),
                        bytes_per_row as _,
                        width,
                        height,
                    ));
                }
            }
            AVPixelFormat::AV_PIX_FMT_YUV420P => {
                let f = match rgb.fmt() {
                    ImageFormat::ARGB => I420ToARGB,
                    ImageFormat::ABGR => I420ToABGR,
                    _ => bail!("unsupported format: {:?} -> {:?}", frame.pixfmt, rgb.fmt()),
                };
                call_yuv!(f(
                    frame.data[0].as_ptr(),
                    frame.linesize[0],
                    frame.data[1].as_ptr(),
                    frame.linesize[1],
                    frame.data[2].as_ptr(),
                    frame.linesize[2],
                    rgb.raw.as_mut_ptr(),
                    bytes_per_row as _,
                    width,
                    height,
                ));
            }
        }
        Ok(())
    }
}

#[cfg(target_os = "android")]
fn get_mime_type(codec: DataFormat) -> &'static str {
    match codec {
        DataFormat::VP8 => "video/x-vnd.on2.vp8",
        DataFormat::VP9 => "video/x-vnd.on2.vp9",
        DataFormat::AV1 => "video/av01",
        DataFormat::H264 => "video/avc",
        DataFormat::H265 => "video/hevc",
    }
}

#[derive(Debug, Default, Serialize, Deserialize, Clone)]
pub struct HwCodecConfig {
    #[serde(default)]
    pub signature: u64,
    #[serde(default)]
    pub ram_encode: Vec<CodecInfo>,
    #[serde(default)]
    pub ram_decode: Vec<CodecInfo>,
    #[cfg(feature = "vram")]
    #[serde(default)]
    pub vram_encode: Vec<hwcodec::vram::FeatureContext>,
    #[cfg(feature = "vram")]
    #[serde(default)]
    pub vram_decode: Vec<hwcodec::vram::DecodeContext>,
}

// HwCodecConfig2 is used to store the config in json format,
// confy can't serde HwCodecConfig successfully if the non-first struct Vec is empty due to old toml version.
// struct T { a: Vec<A>, b: Vec<String>} will fail if b is empty, but struct T { a: Vec<String>, b: Vec<String>} is ok.
#[derive(Debug, Default, Serialize, Deserialize, Clone)]
struct HwCodecConfig2 {
    #[serde(default)]
    pub config: String,
}

// ipc server process start check process once, other process get from ipc server once
// install: --server start check process, check process send to --server,  ui get from --server
// portable: ui start check process, check process send to ui
// sciter and unilink: get from ipc server
impl HwCodecConfig {
    #[cfg(not(any(target_os = "android", target_os = "ios")))]
    pub fn set(config: String) {
        let config = serde_json::from_str(&config).unwrap_or_default();
        log::info!("set hwcodec config");
        log::debug!("{config:?}");
        #[cfg(any(windows, target_os = "macos"))]
        hbb_common::config::common_store(
            &HwCodecConfig2 {
                config: serde_json::to_string_pretty(&config).unwrap_or_default(),
            },
            "_hwcodec",
        );
        *CONFIG.lock().unwrap() = Some(config);
        *CONFIG_SET_BY_IPC.lock().unwrap() = true;
    }

    pub fn get() -> HwCodecConfig {
        #[cfg(target_os = "android")]
        {
            let info = crate::android::ffi::get_codec_info();
            log::info!("all codec info: {info:?}");
            struct T {
                name_prefix: &'static str,
                data_format: DataFormat,
            }
            let ts = vec![
                T {
                    name_prefix: "h264",
                    data_format: DataFormat::H264,
                },
                T {
                    name_prefix: "hevc",
                    data_format: DataFormat::H265,
                },
            ];
            let mut e = vec![];
            if let Some(info) = info {
                ts.iter().for_each(|t| {
                    let codecs: Vec<_> = info
                        .codecs
                        .iter()
                        .filter(|c| {
                            c.is_encoder
                                && c.mime_type.as_str() == get_mime_type(t.data_format)
                                && c.nv12
                                && c.hw == Some(true) //only use hardware codec
                        })
                        .collect();
                    let screen_wh = std::cmp::max(info.w, info.h);
                    let mut best = None;
                    if let Some(codec) = codecs
                        .iter()
                        .find(|c| c.max_width >= screen_wh && c.max_height >= screen_wh)
                    {
                        best = Some(codec.name.clone());
                    } else {
                        // find the max resolution
                        let mut max_area = 0;
                        for codec in codecs.iter() {
                            if codec.max_width * codec.max_height > max_area {
                                best = Some(codec.name.clone());
                                max_area = codec.max_width * codec.max_height;
                            }
                        }
                    }
                    if let Some(best) = best {
                        e.push(CodecInfo {
                            name: format!("{}_mediacodec", t.name_prefix),
                            mc_name: Some(best),
                            format: t.data_format,
                            hwdevice: hwcodec::ffmpeg::AVHWDeviceType::AV_HWDEVICE_TYPE_NONE,
                            priority: 0,
                        });
                    }
                });
            }
            log::debug!("e: {e:?}");
            HwCodecConfig {
                ram_encode: e,
                ..Default::default()
            }
        }
        #[cfg(any(windows, target_os = "macos"))]
        {
            let config = CONFIG.lock().unwrap().clone();
            match config {
                Some(c) => c,
                None => {
                    log::info!("try load cached hwcodec config");
                    let c = hbb_common::config::common_load::<HwCodecConfig2>("_hwcodec");
                    let c: HwCodecConfig = serde_json::from_str(&c.config).unwrap_or_default();
                    let new_signature = hwcodec::common::get_gpu_signature();
                    if c.signature == new_signature {
                        log::debug!("load cached hwcodec config: {c:?}");
                        *CONFIG.lock().unwrap() = Some(c.clone());
                        c
                    } else {
                        log::info!(
                            "gpu signature changed, {} -> {}",
                            c.signature,
                            new_signature
                        );
                        HwCodecConfig::default()
                    }
                }
            }
        }
        #[cfg(target_os = "linux")]
        {
            CONFIG.lock().unwrap().clone().unwrap_or_default()
        }
        #[cfg(target_os = "ios")]
        {
            HwCodecConfig::default()
        }
    }

    #[cfg(not(any(target_os = "android", target_os = "ios")))]
    pub fn get_set_value() -> Option<HwCodecConfig> {
        let set = CONFIG_SET_BY_IPC.lock().unwrap().clone();
        if set {
            CONFIG.lock().unwrap().clone()
        } else {
            None
        }
    }

    #[cfg(not(any(target_os = "android", target_os = "ios")))]
    pub fn already_set() -> bool {
        CONFIG_SET_BY_IPC.lock().unwrap().clone()
    }

    pub fn clear(vram: bool, encode: bool) {
        log::info!("clear hwcodec config, vram: {vram}, encode: {encode}");
        #[cfg(target_os = "android")]
        crate::android::ffi::clear_codec_info();
        #[cfg(not(target_os = "android"))]
        {
            let mut c = CONFIG.lock().unwrap();
            if let Some(c) = c.as_mut() {
                if vram {
                    #[cfg(feature = "vram")]
                    if encode {
                        c.vram_encode = vec![];
                    } else {
                        c.vram_decode = vec![];
                    }
                } else {
                    if encode {
                        c.ram_encode = vec![];
                    } else {
                        c.ram_decode = vec![];
                    }
                }
            }
        }
        crate::codec::Encoder::update(crate::codec::EncodingUpdate::Check);
    }
}

pub fn check_available_hwcodec() -> String {
    #[cfg(any(target_os = "linux", target_os = "macos"))]
    hwcodec::common::setup_parent_death_signal();
    let ctx = EncodeContext {
        name: String::from(""),
        mc_name: None,
        width: 1280,
        height: 720,
        pixfmt: DEFAULT_PIXFMT,
        align: HW_STRIDE_ALIGN as _,
        kbs: 1000,
        fps: DEFAULT_FPS,
        gop: DEFAULT_GOP,
        quality: DEFAULT_HW_QUALITY,
        rc: RC_CBR,
        q: -1,
        thread_count: 4,
    };
    #[cfg(feature = "vram")]
    let vram = crate::vram::check_available_vram();
    #[cfg(feature = "vram")]
    let vram_string = vram.2;
    #[cfg(not(feature = "vram"))]
    let vram_string = "".to_owned();
    let c = HwCodecConfig {
        ram_encode: Encoder::available_encoders(ctx, Some(vram_string)),
        ram_decode: Decoder::available_decoders(),
        #[cfg(feature = "vram")]
        vram_encode: vram.0,
        #[cfg(feature = "vram")]
        vram_decode: vram.1,
        signature: hwcodec::common::get_gpu_signature(),
    };
    log::debug!("{c:?}");
    serde_json::to_string(&c).unwrap_or_default()
}

#[cfg(not(any(target_os = "android", target_os = "ios")))]
pub fn start_check_process() {
    if !enable_hwcodec_option() || HwCodecConfig::already_set() {
        return;
    }
    use hbb_common::allow_err;
    use std::sync::Once;
    let f = || {
        if let Ok(exe) = std::env::current_exe() {
            if let Some(_) = exe.file_name().to_owned() {
                let arg = "--check-hwcodec-config";
                if let Ok(mut child) = std::process::Command::new(exe).arg(arg).spawn() {
                    #[cfg(windows)]
                    hwcodec::common::child_exit_when_parent_exit(child.id());
                    // wait up to 30 seconds, it maybe slow on windows startup for poorly performing machines
                    for _ in 0..30 {
                        std::thread::sleep(std::time::Duration::from_secs(1));
                        if let Ok(Some(_)) = child.try_wait() {
                            break;
                        }
                    }
                    allow_err!(child.kill());
                    std::thread::sleep(std::time::Duration::from_millis(30));
                    match child.try_wait() {
                        Ok(Some(status)) => {
                            log::info!("Check hwcodec config, exit with: {status}")
                        }
                        Ok(None) => {
                            log::info!(
                                "Check hwcodec config, status not ready yet, let's really wait"
                            );
                            let res = child.wait();
                            log::info!("Check hwcodec config, wait result: {res:?}");
                        }
                        Err(e) => {
                            log::error!("Check hwcodec config, error attempting to wait: {e}")
                        }
                    }
                }
            }
        };
    };
    static ONCE: Once = Once::new();
    ONCE.call_once(|| {
        std::thread::spawn(f);
    });
}

#[cfg(test)]
mod vt_v40_tuning_tests {
    use super::*;

    #[test]
    fn test_vt_adaptive_qp_and_direct_relay_multiplier() {
        assert!((macos_desktop_bitrate_multiplier(true) - 1.55).abs() < 1e-4);
        assert!((macos_desktop_bitrate_multiplier(false) - 1.45).abs() < 1e-4);
        assert_eq!(macos_vt_max_qp(1.0), 24);
        assert_eq!(macos_vt_max_qp(0.67), 26);
        assert_eq!(macos_vt_max_qp(0.50), 32);
        assert_eq!(macos_vt_max_qp(0.30), 38);
        assert_eq!(macos_vt_max_qp_for_res(1.0, 1920, 1080), 24);
        assert_eq!(macos_vt_max_qp_for_res(1.0, 2560, 1440), 24);
        assert_eq!(macos_vt_max_qp_for_res(1.0, 3840, 2160), 28);

        let mut aq = VtAdaptiveQp::default();
        assert_eq!(aq.effective_qp(24), 24);
        // Frame skip relaxes QP smoothly by +6 (clamped <= 42)
        assert!(aq.on_frame_skipped());
        assert_eq!(aq.effective_qp(24), 30);
        assert!(aq.on_frame_skipped());
        assert_eq!(aq.effective_qp(24), 36);
        // 30 clean frames tighten back by -2
        for _ in 0..29 {
            assert!(!aq.on_frame_encoded());
        }
        assert!(aq.on_frame_encoded());
        assert_eq!(aq.effective_qp(24), 34);
    }
}
