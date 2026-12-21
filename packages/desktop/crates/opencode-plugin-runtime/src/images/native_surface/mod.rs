//! Cross-process GPU `NativeSurface` endpoint (`Images.CreateNativeSurface`).

#[cfg(target_os = "linux")]
mod linux;
#[cfg(target_os = "linux")]
mod wire;

#[cfg(target_os = "linux")]
pub use linux::{NativeSurfaceEndpoint, spawn_endpoint};

#[cfg(target_os = "linux")]
pub(super) const MAX_DIM: u32 = 16_384;

/// Snaps a logical edge coordinate onto Rune's 1/64 px quantized device-pixel grid.
#[cfg(target_os = "linux")]
#[inline]
fn snap_edge(v_pt: f32, scale: f32) -> f32 {
    let px = v_pt * scale;
    let q = if px.abs() < 131_072.0 { (px * 64.0).round() / 64.0 } else { px };
    (q + 0.5).floor()
}

/// Clamped physical pixel dimensions `[w, h]` for laid-out rect `[x, y, w, h]` at `scale`,
/// matching Rune's edge snapping on integer and fractional scales.
#[cfg(target_os = "linux")]
#[inline]
pub(super) fn physical_size(rect: [f32; 4], scale: f32) -> Option<[u32; 2]> {
    let [x, y, w, h] = rect;
    if !x.is_finite()
        || !y.is_finite()
        || !w.is_finite()
        || !h.is_finite()
        || !scale.is_finite()
        || w <= 0.0
        || h <= 0.0
        || scale <= 0.0
    {
        return None;
    }
    let pw = (snap_edge(x + w, scale) - snap_edge(x, scale)).clamp(1.0, MAX_DIM as f32) as u32;
    let ph = (snap_edge(y + h, scale) - snap_edge(y, scale)).clamp(1.0, MAX_DIM as f32) as u32;
    Some([pw, ph])
}

#[cfg(not(target_os = "linux"))]
mod stub {
    use std::path::PathBuf;
    use std::sync::Arc;
    use std::sync::atomic::AtomicBool;

    use rune::NativeSurface;

    pub struct NativeSurfaceEndpoint(NativeSurface);

    impl NativeSurfaceEndpoint {
        #[inline]
        pub fn surface(&self) -> &NativeSurface {
            &self.0
        }

        #[inline]
        pub fn size(&self) -> Option<[u32; 2]> {
            None
        }

        #[inline]
        pub fn size_packed(&self) -> u64 {
            0
        }

        #[inline]
        pub fn notify_layout(&self, _rect: [f32; 4], _scale: f32) {}

        #[inline]
        pub fn close(&self) {}

        #[inline]
        pub fn retained_bytes(&self) -> usize {
            0
        }
    }

    pub fn spawn_endpoint(
        _temp_dir: PathBuf,
        _size_dirty: Arc<AtomicBool>,
        _waker: rune::Waker,
    ) -> Option<(Arc<NativeSurfaceEndpoint>, String, String)> {
        None
    }
}

#[cfg(not(target_os = "linux"))]
pub use stub::{NativeSurfaceEndpoint, spawn_endpoint};
