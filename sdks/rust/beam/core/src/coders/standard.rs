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

//! Standard primitive Beam coders and the wire helpers that the other coders share.

use std::io::Write;

use super::traits::{Coder, CoderError, CoderRegistry, Context, DefaultCoder};
use super::{URN_BOOL, URN_BYTES, URN_DOUBLE, URN_STRING_UTF8, URN_VARINT};

fn unexpected_eof(wanted: usize, left: usize) -> std::io::Error {
    std::io::Error::new(
        std::io::ErrorKind::UnexpectedEof,
        format!("expected {wanted} bytes, {left} left"),
    )
}

/// Splits the next `len` bytes off `input` and returns them, borrowed.
#[doc(hidden)]
pub fn take_bytes<'a>(input: &mut &'a [u8], len: usize) -> Result<&'a [u8], std::io::Error> {
    if input.len() < len {
        return Err(unexpected_eof(len, input.len()));
    }
    let (head, rest) = input.split_at(len);
    *input = rest;
    Ok(head)
}

pub(super) fn read_array<const N: usize>(input: &mut &[u8]) -> Result<[u8; N], std::io::Error> {
    let bytes = take_bytes(input, N)?;
    let mut buf = [0u8; N];
    buf.copy_from_slice(bytes);
    Ok(buf)
}

/// Reads `len` bytes into a new buffer. The length is checked against the input first, so a
/// corrupt length cannot allocate more than the input holds.
pub(super) fn read_exact_vec(input: &mut &[u8], len: usize) -> Result<Vec<u8>, std::io::Error> {
    take_bytes(input, len).map(<[u8]>::to_vec)
}

pub(super) fn read_be_i32(input: &mut &[u8]) -> Result<i32, std::io::Error> {
    Ok(i32::from_be_bytes(read_array(input)?))
}

/// Writes a collection length as the 32-bit big-endian count of the wire format.
pub(super) fn write_count(len: usize, output: &mut Vec<u8>) -> Result<(), CoderError> {
    let count = i32::try_from(len)
        .map_err(|_| CoderError::Format(format!("length {len} exceeds the i32 wire limit")))?;
    Ok(output.write_all(&count.to_be_bytes())?)
}

/// Reads a varint length prefix. A negative length is an error, not a huge `usize`.
pub(super) fn read_varint_len(input: &mut &[u8]) -> Result<usize, CoderError> {
    let len = VarIntCoder::decode_varint(input)?;
    usize::try_from(len).map_err(|_| CoderError::Format(format!("Negative length: {len}")))
}

/// Converts `len` to the signed 64-bit varint wire length, returning a format error on overflow.
pub(super) fn checked_wire_len_i64(len: usize) -> Result<i64, CoderError> {
    i64::try_from(len).map_err(|_| wire_len_i64_error(len))
}

fn wire_len_i64_error(len: usize) -> CoderError {
    CoderError::Format(format!("length {len} exceeds the i64 wire limit"))
}

/// Writes a byte payload, with a varint length prefix in `Nested` context.
fn write_bytes(value: &[u8], output: &mut Vec<u8>, context: Context) -> Result<(), CoderError> {
    if context == Context::Nested {
        VarIntCoder::encode_varint(checked_wire_len_i64(value.len())?, output)?;
    }
    output.write_all(value)?;
    Ok(())
}

/// Reads a byte payload: varint length-prefixed in `Nested` context, else the rest of the stream.
fn read_bytes(input: &mut &[u8], context: Context) -> Result<Vec<u8>, CoderError> {
    match context {
        Context::Nested => {
            let len = read_varint_len(input)?;
            Ok(read_exact_vec(input, len)?)
        }
        Context::WholeStream => Ok(std::mem::take(input).to_vec()),
    }
}

/// Decodes an iterable without a state channel.
pub(super) fn decode_iterable<T>(
    input: &mut &[u8],
    decode_element: impl FnMut(&mut &[u8]) -> Result<T, CoderError>,
) -> Result<Vec<T>, CoderError> {
    super::iterable::decode_inline_iterable(input, decode_element)
}

/// Coder for UTF-8 strings (`beam:coder:string_utf8:v1`).
#[derive(Clone, Debug, Default)]
pub struct StringUtf8Coder;

impl Coder<String> for StringUtf8Coder {
    fn urn(&self) -> &'static str {
        URN_STRING_UTF8
    }

    fn encode(
        &self,
        value: &String,
        output: &mut Vec<u8>,
        context: Context,
    ) -> Result<(), CoderError> {
        write_bytes(value.as_bytes(), output, context)
    }

    fn decode(&self, input: &mut &[u8], context: Context) -> Result<String, CoderError> {
        let bytes = read_bytes(input, context)?;
        Ok(String::from_utf8(bytes)?)
    }
}

impl DefaultCoder for String {
    type Coder = StringUtf8Coder;
    const CANONICAL_BYTES: bool = true;
    fn coder() -> Self::Coder {
        StringUtf8Coder
    }

    fn encode_element(&self, output: &mut Vec<u8>) -> Result<(), CoderError> {
        StringUtf8Coder.encode(self, output, Context::Nested)
    }

    fn decode_element(input: &mut &[u8]) -> Result<Self, CoderError> {
        StringUtf8Coder.decode(input, Context::Nested)
    }

    fn skip_nested(input: &mut &[u8]) -> Result<(), CoderError> {
        let len = read_varint_len(input)?;
        take_bytes(input, len)?;
        Ok(())
    }

    fn register_coder<R: CoderRegistry + ?Sized>(registry: &R) -> String {
        registry.register_coder(URN_STRING_UTF8, Vec::new())
    }
}

/// Coder for raw byte vectors (`beam:coder:bytes:v1`).
#[derive(Clone, Debug, Default)]
pub struct BytesCoder;

impl Coder<Vec<u8>> for BytesCoder {
    fn urn(&self) -> &'static str {
        URN_BYTES
    }

    fn encode(
        &self,
        value: &Vec<u8>,
        output: &mut Vec<u8>,
        context: Context,
    ) -> Result<(), CoderError> {
        write_bytes(value, output, context)
    }

    fn decode(&self, input: &mut &[u8], context: Context) -> Result<Vec<u8>, CoderError> {
        read_bytes(input, context)
    }
}

impl DefaultCoder for Vec<u8> {
    type Coder = BytesCoder;
    const CANONICAL_BYTES: bool = true;
    fn coder() -> Self::Coder {
        BytesCoder
    }

    fn encode_element(&self, output: &mut Vec<u8>) -> Result<(), CoderError> {
        BytesCoder.encode(self, output, Context::Nested)
    }

    fn decode_element(input: &mut &[u8]) -> Result<Self, CoderError> {
        BytesCoder.decode(input, Context::Nested)
    }

    fn skip_nested(input: &mut &[u8]) -> Result<(), CoderError> {
        let len = read_varint_len(input)?;
        take_bytes(input, len)?;
        Ok(())
    }

    fn register_coder<R: CoderRegistry + ?Sized>(registry: &R) -> String {
        registry.register_coder(URN_BYTES, Vec::new())
    }
}

/// Coder for booleans (`beam:coder:bool:v1`), as one byte: 0 is false and 1 is true. Other
/// values are an error.
#[derive(Clone, Debug, Default)]
pub struct BoolCoder;

impl Coder<bool> for BoolCoder {
    fn urn(&self) -> &'static str {
        URN_BOOL
    }

    fn encode(
        &self,
        value: &bool,
        output: &mut Vec<u8>,
        _context: Context,
    ) -> Result<(), CoderError> {
        output.write_all(&[u8::from(*value)])?;
        Ok(())
    }

    fn decode(&self, input: &mut &[u8], _context: Context) -> Result<bool, CoderError> {
        let [byte] = read_array(input)?;
        match byte {
            0 => Ok(false),
            1 => Ok(true),
            other => Err(CoderError::Format(format!("Invalid boolean byte: {other}"))),
        }
    }
}

impl DefaultCoder for bool {
    type Coder = BoolCoder;
    const CANONICAL_BYTES: bool = true;
    fn coder() -> Self::Coder {
        BoolCoder
    }

    fn encode_element(&self, output: &mut Vec<u8>) -> Result<(), CoderError> {
        BoolCoder.encode(self, output, Context::WholeStream)
    }

    fn decode_element(input: &mut &[u8]) -> Result<Self, CoderError> {
        BoolCoder.decode(input, Context::WholeStream)
    }

    fn skip_nested(input: &mut &[u8]) -> Result<(), CoderError> {
        BoolCoder.decode(input, Context::WholeStream).map(|_| ())
    }

    fn register_coder<R: CoderRegistry + ?Sized>(registry: &R) -> String {
        registry.register_coder(URN_BOOL, Vec::new())
    }
}

/// Coder for 64-bit IEEE 754 floating-point values, big-endian (`beam:coder:double:v1`).
#[derive(Clone, Debug, Default)]
pub struct DoubleCoder;

impl Coder<f64> for DoubleCoder {
    fn urn(&self) -> &'static str {
        URN_DOUBLE
    }

    fn encode(
        &self,
        value: &f64,
        output: &mut Vec<u8>,
        _context: Context,
    ) -> Result<(), CoderError> {
        output.write_all(&value.to_be_bytes())?;
        Ok(())
    }

    fn decode(&self, input: &mut &[u8], _context: Context) -> Result<f64, CoderError> {
        Ok(f64::from_be_bytes(read_array(input)?))
    }
}

impl DefaultCoder for f64 {
    type Coder = DoubleCoder;
    fn coder() -> Self::Coder {
        DoubleCoder
    }

    fn encode_element(&self, output: &mut Vec<u8>) -> Result<(), CoderError> {
        DoubleCoder.encode(self, output, Context::WholeStream)
    }

    fn decode_element(input: &mut &[u8]) -> Result<Self, CoderError> {
        DoubleCoder.decode(input, Context::WholeStream)
    }

    fn register_coder<R: CoderRegistry + ?Sized>(registry: &R) -> String {
        registry.register_coder(URN_DOUBLE, Vec::new())
    }
}

/// Coder for 32-bit floats, in the format of `beam:coder:double:v1`, so other SDKs read a
/// double. A double outside the `f32` range decodes as an infinity.
#[derive(Clone, Debug, Default)]
pub struct FloatCoder;

impl Coder<f32> for FloatCoder {
    fn urn(&self) -> &'static str {
        URN_DOUBLE
    }

    fn encode(
        &self,
        value: &f32,
        output: &mut Vec<u8>,
        context: Context,
    ) -> Result<(), CoderError> {
        DoubleCoder.encode(&f64::from(*value), output, context)
    }

    fn decode(&self, input: &mut &[u8], context: Context) -> Result<f32, CoderError> {
        #[expect(
            clippy::cast_possible_truncation,
            reason = "FloatCoder encodes f32 as f64; f32 values round-trip and out-of-range f64 values narrow to infinity"
        )]
        DoubleCoder.decode(input, context).map(|value| value as f32)
    }
}

impl DefaultCoder for f32 {
    type Coder = FloatCoder;
    fn coder() -> Self::Coder {
        FloatCoder
    }

    fn encode_element(&self, output: &mut Vec<u8>) -> Result<(), CoderError> {
        FloatCoder.encode(self, output, Context::WholeStream)
    }

    fn decode_element(input: &mut &[u8]) -> Result<Self, CoderError> {
        FloatCoder.decode(input, Context::WholeStream)
    }

    fn register_coder<R: CoderRegistry + ?Sized>(registry: &R) -> String {
        registry.register_coder(URN_DOUBLE, Vec::new())
    }
}

/// Coder for 64-bit varints (`beam:coder:varint:v1`). A negative value encodes as its
/// two's-complement `u64` (10 bytes).
///
/// For `i32`, this coder encodes standalone `PCollection<i32>` elements under
/// `beam:coder:varint:v1` (sign-extended to 64 bits). Beam Row `INT32` fields use a separate
/// 32-bit zero-extended varint format inside `RowCoder`.
#[derive(Clone, Debug, Default)]
pub struct VarIntCoder;

impl VarIntCoder {
    pub(crate) fn encode_varint_bytes(value: i64, buf: &mut [u8; 10]) -> usize {
        let mut v = value.cast_unsigned();
        let mut len = 0;
        loop {
            if (v & !0x7F) == 0 {
                buf[len] = (v & 0x7F) as u8;
                return len + 1;
            }
            buf[len] = ((v & 0x7F) as u8) | 0x80;
            len += 1;
            v >>= 7;
        }
    }

    /// Writes the 64-bit varint encoding of `value` to `writer`.
    pub fn encode_varint(value: i64, writer: &mut impl Write) -> Result<(), std::io::Error> {
        let mut buf = [0u8; 10];
        let len = Self::encode_varint_bytes(value, &mut buf);
        writer.write_all(&buf[..len])
    }

    /// Appends the 64-bit varint encoding of `value` to `output`.
    #[doc(hidden)]
    pub fn encode_varint_to_vec(value: i64, output: &mut Vec<u8>) {
        let mut buf = [0u8; 10];
        let len = Self::encode_varint_bytes(value, &mut buf);
        output.extend_from_slice(&buf[..len]);
    }

    /// Reads a 64-bit varint from `input`. Returns an error if the varint is longer than 64 bits.
    pub fn decode_varint(input: &mut &[u8]) -> Result<i64, std::io::Error> {
        let mut result: u64 = 0;
        let mut shift = 0;
        loop {
            let (&byte, rest) = input.split_first().ok_or_else(|| unexpected_eof(1, 0))?;
            *input = rest;
            // The 10th byte holds only bit 63, so any value above 1 (including continuation bit
            // 0x80) overflows 64 bits and cannot be completed by more bytes.
            if shift == 63 && byte > 1 {
                return Err(std::io::Error::new(
                    std::io::ErrorKind::InvalidData,
                    "varint too long or out of range",
                ));
            }
            let bits = u64::from(byte & 0x7F);
            result |= bits << shift;
            if (byte & 0x80) == 0 {
                break;
            }
            shift += 7;
        }
        Ok(result.cast_signed())
    }
}

impl Coder<i64> for VarIntCoder {
    fn urn(&self) -> &'static str {
        URN_VARINT
    }

    fn encode(
        &self,
        value: &i64,
        output: &mut Vec<u8>,
        _context: Context,
    ) -> Result<(), CoderError> {
        Self::encode_varint(*value, output)?;
        Ok(())
    }

    fn decode(&self, input: &mut &[u8], _context: Context) -> Result<i64, CoderError> {
        let v = Self::decode_varint(input)?;
        Ok(v)
    }
}

impl DefaultCoder for i64 {
    type Coder = VarIntCoder;
    const CANONICAL_BYTES: bool = true;
    fn coder() -> Self::Coder {
        VarIntCoder
    }

    fn encode_element(&self, output: &mut Vec<u8>) -> Result<(), CoderError> {
        Coder::<i64>::encode(&VarIntCoder, self, output, Context::WholeStream)
    }

    fn decode_element(input: &mut &[u8]) -> Result<Self, CoderError> {
        Coder::<i64>::decode(&VarIntCoder, input, Context::WholeStream)
    }

    fn skip_nested(input: &mut &[u8]) -> Result<(), CoderError> {
        VarIntCoder::decode_varint(input)?;
        Ok(())
    }

    fn register_coder<R: CoderRegistry + ?Sized>(registry: &R) -> String {
        registry.register_coder(URN_VARINT, Vec::new())
    }
}

impl Coder<i32> for VarIntCoder {
    fn urn(&self) -> &'static str {
        URN_VARINT
    }

    fn encode(
        &self,
        value: &i32,
        output: &mut Vec<u8>,
        _context: Context,
    ) -> Result<(), CoderError> {
        Self::encode_varint(i64::from(*value), output)?;
        Ok(())
    }

    fn decode(&self, input: &mut &[u8], _context: Context) -> Result<i32, CoderError> {
        let v = Self::decode_varint(input)?;
        i32::try_from(v)
            .map_err(|_| CoderError::Format(format!("varint {v} is outside the i32 range")))
    }
}

impl DefaultCoder for i32 {
    type Coder = VarIntCoder;
    const CANONICAL_BYTES: bool = true;
    fn coder() -> Self::Coder {
        VarIntCoder
    }

    fn encode_element(&self, output: &mut Vec<u8>) -> Result<(), CoderError> {
        Coder::<i32>::encode(&VarIntCoder, self, output, Context::WholeStream)
    }

    fn decode_element(input: &mut &[u8]) -> Result<Self, CoderError> {
        Coder::<i32>::decode(&VarIntCoder, input, Context::WholeStream)
    }

    fn skip_nested(input: &mut &[u8]) -> Result<(), CoderError> {
        Self::decode_element(input).map(|_| ())
    }

    fn register_coder<R: CoderRegistry + ?Sized>(registry: &R) -> String {
        registry.register_coder(URN_VARINT, Vec::new())
    }
}

/// Coder for the unit type `()`. It uses the bytes coder URN and encodes an empty payload.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct UnitCoder;

impl Coder<()> for UnitCoder {
    fn urn(&self) -> &'static str {
        URN_BYTES
    }

    fn encode(
        &self,
        _value: &(),
        output: &mut Vec<u8>,
        context: Context,
    ) -> Result<(), CoderError> {
        write_bytes(&[], output, context)
    }

    fn decode(&self, input: &mut &[u8], context: Context) -> Result<(), CoderError> {
        let _ = read_bytes(input, context)?;
        Ok(())
    }
}

impl DefaultCoder for () {
    type Coder = UnitCoder;
    const CANONICAL_BYTES: bool = true;

    fn coder() -> Self::Coder {
        UnitCoder
    }

    fn encode_element(&self, output: &mut Vec<u8>) -> Result<(), CoderError> {
        UnitCoder.encode(self, output, Context::Nested)
    }

    fn decode_element(input: &mut &[u8]) -> Result<Self, CoderError> {
        UnitCoder.decode(input, Context::Nested)
    }

    fn skip_nested(input: &mut &[u8]) -> Result<(), CoderError> {
        let len = read_varint_len(input)?;
        take_bytes(input, len)?;
        Ok(())
    }

    fn register_coder<R: CoderRegistry + ?Sized>(registry: &R) -> String {
        registry.register_coder(URN_BYTES, Vec::new())
    }
}
