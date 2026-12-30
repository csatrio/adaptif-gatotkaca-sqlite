//! Sending on a gatotkaca channel whose messages are `Option<T>`: a value, or `None` for the end.

// ============================================================================
// Import Definition
// ============================================================================

use adaptif_gatotkaca_utils::GkSender;

// ============================================================================
// Sending Definition
// ============================================================================

pub(crate) fn send_end_marker<T: Send>(closer: &mut GkSender<Option<T>>) {
    // Everything the handles sent happens before this send, so the receiver that gets the marker sees it all.
    // `Err`: the receiver is gone, so there is nobody to tell.
    let _ = closer.send(None);
}

/// Sends the value in `slot`. When the receiver is gone, the value is back in `slot`.
#[inline(always)]
pub(crate) fn send_slot<T: Send + 'static>(sender: &mut GkSender<Option<T>>, slot: &mut Option<T>) {
    // BRANCH: the receiver is gone, take the value back
    if let Some(value) = slot.take()
        && let Err(back) = sender.send(Some(value))
    {
        *slot = back;
    }
}
