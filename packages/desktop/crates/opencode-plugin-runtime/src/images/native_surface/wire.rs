//! Wire protocol types for Linux native surfaces.

use std::borrow::Cow;
use std::sync::mpsc::SyncSender;

use rune::native_surface::Orient;
use serde::{Deserialize, Serialize};

pub(super) const MAX_LINE_BYTES: usize = 1 << 20;

pub(super) enum WriterCmd {
    Msg(HostMsg),
    Close,
}

#[derive(Deserialize)]
pub(super) struct DmabufAdd {
    pub(super) pool: u64,
    pub(super) slot: u32,
    pub(super) w: u32,
    pub(super) h: u32,
    #[serde(default)]
    pub(super) fourcc: u32,
    pub(super) offsets: Vec<u32>,
    pub(super) strides: Vec<u32>,
    pub(super) modifiers: Vec<u64>,
}

#[derive(Deserialize)]
pub(super) struct DmabufPresent {
    pub(super) pool: u64,
    pub(super) slot: u32,
    pub(super) seq: u64,
    #[serde(default)]
    pub(super) acquire_fence: bool,
    #[serde(default)]
    pub(super) flip_y: bool,
}

#[derive(Deserialize)]
#[serde(tag = "type", rename_all = "snake_case")]
pub(super) enum WireMsg {
    Auth { token: String },
    DmabufAdd(DmabufAdd),
    DmabufPresent(DmabufPresent),
    Clear,
}

#[derive(Serialize)]
#[serde(tag = "type", rename_all = "snake_case")]
pub(super) enum HostMsg {
    Hello {
        version: u32,
        auth: bool,
        transports: &'static [&'static str],
        #[serde(skip_serializing_if = "Option::is_none")]
        render_node: Option<String>,
        #[serde(skip_serializing_if = "Option::is_none")]
        formats: Option<Vec<(u32, u64)>>,
    },
    Auth {
        ok: bool,
    },
    Layout {
        w: u32,
        h: u32,
        phys_w: u32,
        phys_h: u32,
        scale: f32,
    },
    PoolOk {
        pool: u64,
        slot: u32,
    },
    Release {
        pool: u64,
        slot: u32,
        seq: u64,
    },
    Error {
        #[serde(skip_serializing_if = "Option::is_none")]
        seq: Option<u64>,
        #[serde(skip_serializing_if = "Option::is_none")]
        pool: Option<u64>,
        #[serde(skip_serializing_if = "Option::is_none")]
        slot: Option<u32>,
        message: Cow<'static, str>,
    },
}

impl HostMsg {
    pub(super) fn hello() -> Self {
        let (transports, render_node, formats) = match rune::native_surface::linux::import_target() {
            Some(target) => {
                let fmts = rune::native_surface::linux::import_formats();
                (&["dmabuf"][..], target.render_node, (!fmts.is_empty()).then_some(fmts))
            }
            None => (&[][..], None, None),
        };
        Self::Hello { version: 1, auth: true, transports, render_node, formats }
    }
}

#[inline]
pub(super) fn orient(flip_y: bool) -> Orient {
    if flip_y { Orient::FLIP_V } else { Orient::UP }
}

pub(super) fn send_msg(tx: &SyncSender<WriterCmd>, msg: HostMsg) {
    drop(tx.try_send(WriterCmd::Msg(msg)));
}

pub(super) fn send_error(
    tx: &SyncSender<WriterCmd>,
    seq: Option<u64>,
    pool: Option<u64>,
    slot: Option<u32>,
    message: impl Into<Cow<'static, str>>,
) {
    send_msg(tx, HostMsg::Error { seq, pool, slot, message: message.into() });
}

pub(super) fn ct_eq(a: &[u8], b: &[u8]) -> bool {
    if a.len() != b.len() {
        return false;
    }
    a.iter().zip(b.iter()).fold(0u8, |acc, (&x, &y)| acc | (x ^ y)) == 0
}
