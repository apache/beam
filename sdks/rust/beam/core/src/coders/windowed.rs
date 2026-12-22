/*
 * Licensed to the Apache Software Foundation (ASF) under one
 * or more contributor license agreements.  See the NOTICE file
 * distributed with this work for additional information
 * regarding copyright ownership.  The ASF licenses this file
 * to you under the Apache License, Version 2.0 (the
 * "License"); you may not use this file except in compliance
 * with the License.  You may obtain a copy of the License at
 *
 *   http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing,
 * software distributed under the License is distributed on an
 * "AS IS" BASIS, WITHOUT WARRANTIES OR CONDITIONS OF ANY
 * KIND, either express or implied.  See the License for the
 * specific language governing permissions and limitations
 * under the License.
 */

//! Window types and coders for the global window, interval windows and windowed values.

use std::fmt;
use std::io::Write;
use std::marker::PhantomData;
use std::time::Duration;

use crate::Instant;

use super::composite::encode_iterable_elements;
use super::metadata::ElementMetadata;
use super::pane::PaneInfo;
use super::standard::{VarIntCoder, decode_iterable, encode_timestamp, read_timestamp};
use super::traits::{Coder, CoderError, Context};
use super::{URN_GLOBAL_WINDOW, URN_INTERVAL_WINDOW, URN_PARAM_WINDOWED_VALUE, URN_WINDOWED_VALUE};

/// An interval window `[start, end)`.
#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub struct IntervalWindow {
    /// Inclusive window start timestamp.
    pub start: Instant,
    /// Exclusive window end timestamp.
    pub end: Instant,
}

impl IntervalWindow {
    /// Creates an interval window `[start, end)`.
    #[must_use]
    pub fn new(start: Instant, end: Instant) -> Self {
        Self { start, end }
    }

    /// Returns the length of the window, or zero when `end < start`.
    pub fn duration(&self) -> Duration {
        if self.end >= self.start {
            Duration::from_millis(self.end.as_millis().abs_diff(self.start.as_millis()))
        } else {
            Duration::ZERO
        }
    }

    /// Returns the last timestamp inside the window, one millisecond before `end` (saturating
    /// at `i64::MIN`).
    pub fn max_timestamp(&self) -> Instant {
        Instant::from_millis(self.end.as_millis().saturating_sub(1))
    }

    /// Returns true if `timestamp` falls inside `[start, end)`.
    pub fn contains(&self, timestamp: Instant) -> bool {
        self.start <= timestamp && timestamp < self.end
    }

    /// Returns true if this window overlaps `other`. Empty or inverted windows (`start >= end`)
    /// never overlap.
    pub fn intersects(&self, other: &IntervalWindow) -> bool {
        self.start < self.end
            && other.start < other.end
            && self.start < other.end
            && other.start < self.end
    }

    /// Returns the minimal window that spans both `self` and `other`.
    #[must_use]
    pub fn span(&self, other: &IntervalWindow) -> IntervalWindow {
        IntervalWindow::new(self.start.min(other.start), self.end.max(other.end))
    }
}

/// Formats as `[start..end)`.
impl fmt::Display for IntervalWindow {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "[{}..{})", self.start, self.end)
    }
}

/// Coder for [`IntervalWindow`]: `end` as an 8-byte Beam timestamp, then the span in
/// milliseconds as a varint.
#[derive(Clone, Debug, Default)]
pub struct IntervalWindowCoder;

/// Writes an interval window: the end timestamp, then the span as a varint.
fn write_interval_window(
    value: &IntervalWindow,
    writer: &mut impl Write,
) -> Result<(), CoderError> {
    let end = value.end.as_millis();
    let span = end
        .checked_sub(value.start.as_millis())
        .ok_or_else(|| CoderError::Format(format!("interval window span overflows: {value:?}")))?;
    writer.write_all(&encode_timestamp(end))?;
    VarIntCoder::encode_varint(span, writer)?;
    Ok(())
}

impl Coder<IntervalWindow> for IntervalWindowCoder {
    fn urn(&self) -> &'static str {
        URN_INTERVAL_WINDOW
    }

    fn encode(
        &self,
        value: &IntervalWindow,
        output: &mut Vec<u8>,
        _context: Context,
    ) -> Result<(), CoderError> {
        write_interval_window(value, output)
    }

    fn decode(&self, input: &mut &[u8], _context: Context) -> Result<IntervalWindow, CoderError> {
        let end = read_timestamp(input)?;
        let span = VarIntCoder::decode_varint(input)?;
        let start = end.checked_sub(span).ok_or_else(|| {
            CoderError::Format(format!("interval window span {span} overflows end {end}"))
        })?;
        Ok(IntervalWindow::new(
            Instant::from_millis(start),
            Instant::from_millis(end),
        ))
    }
}

/// The global window. Its coder writes 0 bytes.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub struct GlobalWindow;

/// Coder for [`GlobalWindow`]. Writes and reads 0 bytes.
#[derive(Clone, Debug, Default)]
pub struct GlobalWindowCoder;

impl Coder<GlobalWindow> for GlobalWindowCoder {
    fn urn(&self) -> &'static str {
        URN_GLOBAL_WINDOW
    }

    fn encode(
        &self,
        _value: &GlobalWindow,
        _output: &mut Vec<u8>,
        _context: Context,
    ) -> Result<(), CoderError> {
        Ok(())
    }

    fn decode(&self, _input: &mut &[u8], _context: Context) -> Result<GlobalWindow, CoderError> {
        Ok(GlobalWindow)
    }
}

/// A value with its timestamp, windows, pane and element metadata.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct WindowedValue<T, W = GlobalWindow> {
    /// The wrapped element value.
    pub value: T,
    /// Event timestamp in milliseconds since the Unix epoch.
    pub timestamp_millis: i64,
    /// Windows that contain this element.
    pub windows: Vec<W>,
    /// Trigger firing metadata for this element.
    pub pane: PaneInfo,
    /// Per-element metadata carried after the pane when enabled and non-default.
    pub metadata: ElementMetadata,
}

impl<T> WindowedValue<T, GlobalWindow> {
    /// Creates a value in the global window at `timestamp_millis` with [`PaneInfo::NO_FIRING`].
    #[must_use]
    pub fn global(value: T, timestamp_millis: i64) -> Self {
        Self::new(
            value,
            timestamp_millis,
            vec![GlobalWindow],
            PaneInfo::NO_FIRING,
        )
    }

    /// Creates a value in the global window at `timestamp` with [`PaneInfo::NO_FIRING`].
    #[must_use]
    pub fn global_at(value: T, timestamp: Instant) -> Self {
        Self::global(value, timestamp.as_millis())
    }
}

impl<T, W> WindowedValue<T, W> {
    /// Creates a windowed value with default element metadata.
    #[must_use]
    pub fn new(value: T, timestamp_millis: i64, windows: Vec<W>, pane: PaneInfo) -> Self {
        Self {
            value,
            timestamp_millis,
            windows,
            pane,
            metadata: ElementMetadata::default(),
        }
    }

    /// Returns the event timestamp as an [`Instant`].
    pub fn timestamp(&self) -> Instant {
        Instant::from_millis(self.timestamp_millis)
    }

    /// Sets per-element metadata on this windowed value.
    #[must_use]
    pub fn with_metadata(mut self, metadata: ElementMetadata) -> Self {
        self.metadata = metadata;
        self
    }

    /// Copies this value's windowing and metadata onto a different value.
    #[must_use]
    pub fn with_value<U>(&self, value: U) -> WindowedValue<U, W>
    where
        W: Clone,
    {
        WindowedValue {
            value,
            timestamp_millis: self.timestamp_millis,
            windows: self.windows.clone(),
            pane: self.pane,
            metadata: self.metadata.clone(),
        }
    }

    /// Moves this value's windows, timestamp, pane, and metadata onto a new value.
    #[must_use]
    pub fn into_value<U>(self, value: U) -> WindowedValue<U, W> {
        WindowedValue {
            value,
            timestamp_millis: self.timestamp_millis,
            windows: self.windows,
            pane: self.pane,
            metadata: self.metadata,
        }
    }

    /// Writes timestamp, windows, pane, and non-default element metadata when `write_metadata`
    /// is true.
    fn encode_header<WC: Coder<W>>(
        &self,
        window_coder: &WC,
        write_metadata: bool,
        output: &mut Vec<u8>,
    ) -> Result<(), CoderError> {
        output.write_all(&encode_timestamp(self.timestamp_millis))?;
        encode_iterable_elements(&self.windows, output, |w, out| {
            window_coder.encode(w, out, Context::Nested)
        })?;

        let has_metadata = write_metadata && !self.metadata.is_default();
        self.pane.encode(has_metadata, output)?;
        if has_metadata {
            self.metadata.encode(output)?;
        }
        Ok(())
    }
}

impl<W> WindowedValue<(), W> {
    /// Reads all fields before the value, and leaves `input` at the start of the value.
    fn decode_header<WC: Coder<W>>(
        input: &mut &[u8],
        window_coder: &WC,
    ) -> Result<Self, CoderError> {
        let timestamp_millis = read_timestamp(input)?;
        let windows = decode_iterable(input, |i| window_coder.decode(i, Context::Nested))?;

        let (pane, has_metadata) = PaneInfo::decode(input)?;
        let metadata = has_metadata
            .then(|| ElementMetadata::decode(input))
            .transpose()?
            .unwrap_or_default();

        Ok(Self {
            value: (),
            timestamp_millis,
            windows,
            pane,
            metadata,
        })
    }
}

/// Coder for [`WindowedValue`], with an element coder and a window coder.
///
/// Writes strict `beam:coder:windowed_value:v1` bytes by default, omitting the `0x80` pane flag
/// and [`ElementMetadata`]. Call [`Self::with_element_metadata`] to write non-default metadata
/// when the peer supports `beam:protocol:element_metadata:v1`. Decoding always reads `0x80`
/// metadata frames when present on the wire.
pub struct WindowedValueCoder<T, C, W = GlobalWindow, WC = GlobalWindowCoder> {
    element_coder: C,
    window_coder: WC,
    element_metadata: bool,
    _marker: PhantomData<(T, W)>,
}

// Manual Clone avoids adding T: Clone and W: Clone bounds from PhantomData<(T, W)>.
impl<T, C: Clone, W, WC: Clone> Clone for WindowedValueCoder<T, C, W, WC> {
    fn clone(&self) -> Self {
        Self {
            element_coder: self.element_coder.clone(),
            window_coder: self.window_coder.clone(),
            element_metadata: self.element_metadata,
            _marker: PhantomData,
        }
    }
}

// Manual Debug avoids adding T: Debug and W: Debug bounds from PhantomData<(T, W)>.
impl<T, C: fmt::Debug, W, WC: fmt::Debug> fmt::Debug for WindowedValueCoder<T, C, W, WC> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("WindowedValueCoder")
            .field("element_coder", &self.element_coder)
            .field("window_coder", &self.window_coder)
            .field("element_metadata", &self.element_metadata)
            .finish()
    }
}

impl<T, C: Coder<T>> WindowedValueCoder<T, C, GlobalWindow, GlobalWindowCoder> {
    /// Creates a windowed value coder using [`GlobalWindowCoder`].
    #[must_use]
    pub fn new(element_coder: C) -> Self {
        Self {
            element_coder,
            window_coder: GlobalWindowCoder,
            element_metadata: false,
            _marker: PhantomData,
        }
    }
}

impl<T, C: Coder<T>, W, WC: Coder<W>> WindowedValueCoder<T, C, W, WC> {
    /// Creates a windowed value coder with an explicit window coder.
    #[must_use]
    pub fn with_window_coder(element_coder: C, window_coder: WC) -> Self {
        Self {
            element_coder,
            window_coder,
            element_metadata: false,
            _marker: PhantomData,
        }
    }

    /// Enables writing the `0x80` pane flag and [`ElementMetadata`] payload for non-default
    /// metadata when the peer supports `beam:protocol:element_metadata:v1`.
    #[must_use]
    pub fn with_element_metadata(mut self) -> Self {
        self.element_metadata = true;
        self
    }
}

impl<T: Send + Sync + 'static, C: Coder<T>, W: Send + Sync + 'static, WC: Coder<W>>
    Coder<WindowedValue<T, W>> for WindowedValueCoder<T, C, W, WC>
{
    fn urn(&self) -> &'static str {
        URN_WINDOWED_VALUE
    }

    fn encode(
        &self,
        value: &WindowedValue<T, W>,
        output: &mut Vec<u8>,
        context: Context,
    ) -> Result<(), CoderError> {
        let start = output.len();
        let result = value
            .encode_header(&self.window_coder, self.element_metadata, output)
            .and_then(|()| self.element_coder.encode(&value.value, output, context));
        if result.is_err() {
            output.truncate(start);
        }
        result
    }

    fn decode(
        &self,
        input: &mut &[u8],
        context: Context,
    ) -> Result<WindowedValue<T, W>, CoderError> {
        let header = WindowedValue::decode_header(input, &self.window_coder)?;
        let value = self.element_coder.decode(input, context)?;
        Ok(header.into_value(value))
    }
}

/// Coder for windowed values whose header metadata is constant across elements.
///
/// Only the element is on the wire. The payload holds the constants as a
/// `beam:coder:windowed_value:v1` encoding with a bytes element and this coder's window coder.
pub struct ParamWindowedValueCoder<T, C, W = GlobalWindow> {
    element_coder: C,
    constants: WindowedValue<(), W>,
    payload: Option<Vec<u8>>,
    _marker: PhantomData<T>,
}

// Manual Clone avoids adding a T: Clone bound from PhantomData<T>.
impl<T, C: Clone, W: Clone> Clone for ParamWindowedValueCoder<T, C, W> {
    fn clone(&self) -> Self {
        Self {
            element_coder: self.element_coder.clone(),
            constants: self.constants.clone(),
            payload: self.payload.clone(),
            _marker: PhantomData,
        }
    }
}

// Manual Debug avoids adding a T: Debug bound from PhantomData<T>.
impl<T, C: fmt::Debug, W: fmt::Debug> fmt::Debug for ParamWindowedValueCoder<T, C, W> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("ParamWindowedValueCoder")
            .field("element_coder", &self.element_coder)
            .field("constants", &self.constants)
            .field("payload", &self.payload)
            .finish()
    }
}

impl<T, C: Coder<T>, W> ParamWindowedValueCoder<T, C, W> {
    /// Builds the coder from the given constants, without a payload.
    #[must_use]
    pub fn new(element_coder: C, constants: WindowedValue<(), W>) -> Self {
        Self {
            element_coder,
            constants,
            payload: None,
            _marker: PhantomData,
        }
    }

    /// Builds the coder from a `beam:coder:param_windowed_value:v1` payload.
    ///
    /// Reads the placeholder `bytes` element in [`Context::WholeStream`], so both Python
    /// (empty or raw remainder) and Java (nested length-prefixed) payloads parse.
    pub fn from_payload<WC: Coder<W>>(
        element_coder: C,
        window_coder: &WC,
        payload: &[u8],
    ) -> Result<Self, CoderError> {
        let mut cursor = payload;
        let constants = WindowedValue::decode_header(&mut cursor, window_coder)?;
        // Ignore the remaining bytes, which hold the WholeStream placeholder bytes element.

        Ok(Self {
            element_coder,
            constants,
            payload: Some(payload.to_vec()),
            _marker: PhantomData,
        })
    }

    /// Returns the timestamp, windows, pane and metadata that every decoded element gets.
    pub fn constants(&self) -> &WindowedValue<(), W> {
        &self.constants
    }

    /// Returns the parsed payload to re-emit the proto byte for byte, or `None` when built from
    /// constants.
    pub fn payload(&self) -> Option<&[u8]> {
        self.payload.as_deref()
    }
}

impl<T: Send + Sync + 'static, C: Coder<T>, W: Clone + Send + Sync + 'static>
    Coder<WindowedValue<T, W>> for ParamWindowedValueCoder<T, C, W>
{
    fn urn(&self) -> &'static str {
        URN_PARAM_WINDOWED_VALUE
    }

    fn encode(
        &self,
        value: &WindowedValue<T, W>,
        output: &mut Vec<u8>,
        context: Context,
    ) -> Result<(), CoderError> {
        // Do not write the header. The coder payload holds it.
        self.element_coder.encode(&value.value, output, context)
    }

    fn decode(
        &self,
        input: &mut &[u8],
        context: Context,
    ) -> Result<WindowedValue<T, W>, CoderError> {
        let value = self.element_coder.decode(input, context)?;
        // Clone shared constants so each decoded element owns its windows and metadata.
        Ok(self.constants.with_value(value))
    }
}
