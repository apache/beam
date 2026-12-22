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

//! `PaneInfo`: the variable-length pane descriptor carried by windowed values and timers.

use std::io::{Error, ErrorKind, Write};

use super::standard::{VarIntCoder, read_array};

/// When a pane fired relative to the watermark of its window.
///
/// The discriminants are the wire encoding that all SDKs decode: do not change them.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, PartialOrd, Ord, Hash)]
#[repr(u8)]
pub enum Timing {
    /// Fired before the input watermark passed the end of the window.
    Early = 0,
    /// Fired because the input watermark passed the end of the window.
    OnTime = 1,
    /// Fired for late data after the input watermark passed the end of the window.
    Late = 2,
    /// Not from a trigger firing. Every element has this timing before its first `GroupByKey`.
    #[default]
    Unknown = 3,
}

impl Timing {
    /// Maps the two-bit timing field of a pane's leading byte.
    fn from_ordinal(ordinal: u8) -> Self {
        match ordinal {
            0 => Self::Early,
            1 => Self::OnTime,
            2 => Self::Late,
            _ => Self::Unknown,
        }
    }
}

/// The trigger firing that produced an element, and its position among the window's firings.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash)]
pub struct PaneInfo {
    is_first: bool,
    is_last: bool,
    timing: Timing,
    /// `-1` on the wire when unknown.
    index: i64,
    /// `-1` on the wire when there is none.
    on_time_index: i64,
}

impl Default for PaneInfo {
    fn default() -> Self {
        Self::NO_FIRING
    }
}

impl PaneInfo {
    /// The pane for elements that did not pass through a trigger, such as source reads.
    pub const NO_FIRING: Self = Self {
        is_first: true,
        is_last: true,
        timing: Timing::Unknown,
        index: 0,
        on_time_index: 0,
    };

    /// The pane for a window that fires exactly once, on time.
    pub const ON_TIME_AND_ONLY_FIRING: Self = Self {
        is_first: true,
        is_last: true,
        timing: Timing::OnTime,
        index: 0,
        on_time_index: 0,
    };

    /// Flag in the leading byte that marks a length-prefixed element metadata blob after the
    /// pane. It is not part of the encoding tag. Mask it off before you read the tag.
    const ELEMENT_METADATA_MASK: u8 = 0x80;
    /// The pane is only the leading byte.
    const TAG_FIRST: u8 = 0x00;
    /// One varint index follows. The decoder derives the on-time index.
    const TAG_ONE_INDEX: u8 = 0x10;
    /// Both indices follow as varints.
    const TAG_TWO_INDICES: u8 = 0x20;

    /// Builds a pane from its flags, timing, and firing indices.
    ///
    /// `index` is the position among all firings of the window, and `on_time_index` is the
    /// position among non-early firings. `None` means unknown. Values above `i64::MAX` clamp to
    /// `i64::MAX`. [`Timing::Early`] sets `on_time_index` to `None`. [`Timing::Unknown`] sets
    /// `index` to `Some(0)` if `is_first` else `None`, and sets `on_time_index` to `Some(0)`.
    #[must_use]
    pub fn new(
        is_first: bool,
        is_last: bool,
        timing: Timing,
        index: Option<u64>,
        on_time_index: Option<u64>,
    ) -> Self {
        let wire = |i: Option<u64>| i.map_or(-1, |v| i64::try_from(v).unwrap_or(i64::MAX));
        let (index, on_time_index) = match timing {
            Timing::Early => (wire(index), -1),
            Timing::Unknown => (if is_first { 0 } else { -1 }, 0),
            Timing::OnTime | Timing::Late => (wire(index), wire(on_time_index)),
        };
        Self {
            is_first,
            is_last,
            timing,
            index,
            on_time_index,
        }
    }

    /// Whether this is the first pane of the window.
    pub fn is_first(&self) -> bool {
        self.is_first
    }

    /// Whether this is the last pane of the window.
    pub fn is_last(&self) -> bool {
        self.is_last
    }

    /// When the pane fired relative to the watermark.
    pub fn timing(&self) -> Timing {
        self.timing
    }

    /// The position of this firing among all firings of the window, if known.
    pub fn index(&self) -> Option<u64> {
        u64::try_from(self.index).ok()
    }

    /// Returns the position among non-early firings, or `None` for an early pane or when unknown.
    pub fn on_time_index(&self) -> Option<u64> {
        u64::try_from(self.on_time_index).ok()
    }

    /// Returns the low nibble of the leading byte: the two flags and the timing ordinal.
    const fn flags(&self) -> u8 {
        let first = if self.is_first { 1 } else { 0 };
        let last = if self.is_last { 2 } else { 0 };
        first | last | ((self.timing as u8) << 2)
    }

    /// Picks the wire encoding tag. A [`Timing::Unknown`] pane always uses [`Self::TAG_FIRST`],
    /// which drops its indices and matches the wire encoding of Java, Python, and Go.
    fn encoding_tag(&self) -> u8 {
        if (self.is_first && self.index == 0 && self.on_time_index == 0)
            || self.timing == Timing::Unknown
        {
            Self::TAG_FIRST
        } else if self.index == self.on_time_index || self.timing == Timing::Early {
            Self::TAG_ONE_INDEX
        } else {
            Self::TAG_TWO_INDICES
        }
    }

    /// Writes the pane. Set `element_metadata` if a metadata blob follows the pane.
    ///
    /// Panes with [`Timing::Unknown`] always write one byte and drop their indices to match the
    /// Beam wire encoding.
    pub fn encode(&self, element_metadata: bool, writer: &mut impl Write) -> Result<(), Error> {
        let tag = self.encoding_tag();
        let metadata_bit = if element_metadata {
            Self::ELEMENT_METADATA_MASK
        } else {
            0
        };
        writer.write_all(&[self.flags() | tag | metadata_bit])?;
        if tag != Self::TAG_FIRST {
            VarIntCoder::encode_varint(self.index, writer)?;
        }
        if tag == Self::TAG_TWO_INDICES {
            VarIntCoder::encode_varint(self.on_time_index, writer)?;
        }
        Ok(())
    }

    /// Reads a pane and returns whether a length-prefixed element metadata blob follows.
    ///
    /// # Errors
    ///
    /// Returns [`ErrorKind::UnexpectedEof`] on truncated input, and [`ErrorKind::InvalidData`]
    /// for an unknown encoding tag, an index below `-1`, or an early pane with an on-time index.
    pub fn decode(input: &mut &[u8]) -> Result<(Self, bool), Error> {
        let [byte] = read_array(input)?;
        let element_metadata = byte & Self::ELEMENT_METADATA_MASK != 0;
        let is_first = byte & 0x01 != 0;
        let is_last = byte & 0x02 != 0;
        let timing = Timing::from_ordinal((byte & 0x0C) >> 2);

        // Derive the indices that the encoding omits. `-1` means "no such position". A
        // non-first pane has no known index, and an early pane has no on-time index.
        let (index, on_time_index) = match byte & !Self::ELEMENT_METADATA_MASK & 0xF0 {
            Self::TAG_FIRST => (
                if is_first { 0 } else { -1 },
                if timing == Timing::Early { -1 } else { 0 },
            ),
            Self::TAG_ONE_INDEX => {
                let index = VarIntCoder::decode_varint(input)?;
                (index, if timing == Timing::Early { -1 } else { index })
            }
            Self::TAG_TWO_INDICES => (
                VarIntCoder::decode_varint(input)?,
                VarIntCoder::decode_varint(input)?,
            ),
            tag => {
                return Err(Error::new(
                    ErrorKind::InvalidData,
                    format!("Invalid pane encoding {}", tag >> 4),
                ));
            }
        };

        // `-1` is the only valid negative wire sentinel, and early panes have no on-time index.
        if index < -1 || on_time_index < -1 || (timing == Timing::Early && on_time_index != -1) {
            return Err(Error::new(
                ErrorKind::InvalidData,
                format!("Invalid pane index ({index}, {on_time_index}) for {timing:?}"),
            ));
        }

        Ok((
            Self {
                is_first,
                is_last,
                timing,
                index,
                on_time_index,
            },
            element_metadata,
        ))
    }
}
