//! Hand-rolled JVM `.class` file reader, tailored to the subset we need
//! for BD-J label extraction (Deluxe / dbp / similar frameworks).
//!
//! Spec: JVMS §4 (class file format) and §6 (bytecode). Exposes: constant
//! pool, methods, the `Code` attribute, and a non-allocating bytecode
//! iterator.
//!
//! No external deps beyond `std`. No `unsafe`. No panics on malformed input — every parse fault
//! is a typed [`Error`].

use crate::bytes::{be16_at, be32_at};

const CLASS_MAGIC: u32 = 0xCAFEBABE;

// ---------------------------------------------------------------------------
// Error type
// ---------------------------------------------------------------------------

#[derive(Debug)]
#[expect(
    dead_code,
    reason = "payloads are fault detail for Debug; callers match the variant"
)]
pub enum Error {
    UnexpectedEof { needed: &'static str },
    BadMagic(u32),
    BadCpTag { index: u16, tag: u8 },
    BadUtf8 { index: u16 },
    BadCodeAttribute,
    // NOTE: no `BadInstruction` variant. The bytecode iterator STOPS at the
    // first malformed instruction (returns `None`) rather than surfacing a
    // typed error, so nothing ever constructed one — it was dead and removed.
}

// No Display/std::error::Error impl: crate-internal typed error for `match`/`?`
// within label parsers. Per the zero-English rule there is no user-facing
// text; variant fields carry the structured detail.

pub type Result<T> = std::result::Result<T, Error>;

// ---------------------------------------------------------------------------
// Constant pool
// ---------------------------------------------------------------------------

#[derive(Debug, Clone)]
#[expect(
    dead_code,
    reason = "every JVMS 4.4 tag is decoded; label parsers read only some payloads"
)]
pub(crate) enum CpInfo {
    /// Index 0 is unused per spec; the slot after Long/Double is also unused.
    Empty,
    Utf8(String),
    Integer(i32),
    Float(f32),
    Long(i64),
    Double(f64),
    Class {
        name_index: u16,
    },
    String {
        string_index: u16,
    },
    Fieldref {
        class_index: u16,
        name_and_type_index: u16,
    },
    Methodref {
        class_index: u16,
        name_and_type_index: u16,
    },
    InterfaceMethodref {
        class_index: u16,
        name_and_type_index: u16,
    },
    NameAndType {
        name_index: u16,
        descriptor_index: u16,
    },
    MethodHandle {
        reference_kind: u8,
        reference_index: u16,
    },
    MethodType {
        descriptor_index: u16,
    },
    Dynamic {
        bootstrap_method_attr_index: u16,
        name_and_type_index: u16,
    },
    InvokeDynamic {
        bootstrap_method_attr_index: u16,
        name_and_type_index: u16,
    },
    Module {
        name_index: u16,
    },
    Package {
        name_index: u16,
    },
}

pub(crate) struct ConstantPool {
    entries: Vec<CpInfo>,
}

impl ConstantPool {
    // Test-only: build a pool directly from entries (real code goes through ClassFile::parse).
    // Caller must prepend CpInfo::Empty at index 0 and after each Long/Double entry (2-slot
    // quirk).
    #[cfg(test)]
    pub(crate) fn from_entries(entries: Vec<CpInfo>) -> Self {
        ConstantPool { entries }
    }

    #[inline]
    pub fn get(&self, index: u16) -> Option<&CpInfo> {
        self.entries.get(index as usize)
    }

    /// Resolve `index` to its UTF-8 string content. Returns None unless
    /// the entry is `CpInfo::Utf8`.
    pub fn utf8(&self, index: u16) -> Option<&str> {
        match self.get(index)? {
            CpInfo::Utf8(s) => Some(s.as_str()),
            _ => None,
        }
    }

    /// Resolve a `CONSTANT_Class` entry to the class's binary name.
    pub fn class_name(&self, index: u16) -> Option<&str> {
        match self.get(index)? {
            CpInfo::Class { name_index } => self.utf8(*name_index),
            _ => None,
        }
    }

    #[cfg(test)]
    /// Resolve a `CONSTANT_String` entry to its underlying UTF-8.
    pub fn string(&self, index: u16) -> Option<&str> {
        match self.get(index)? {
            CpInfo::String { string_index } => self.utf8(*string_index),
            _ => None,
        }
    }

    #[cfg(test)]
    pub fn integer(&self, index: u16) -> Option<i32> {
        match self.get(index)? {
            CpInfo::Integer(v) => Some(*v),
            _ => None,
        }
    }

    #[cfg(test)]
    /// For `ldc` / `ldc_w` operands: resolve a constant-pool index to a
    /// best-effort string. Supports Utf8, String, Integer, Float, Long,
    /// Double, and Class.
    pub(crate) fn load_constant_display(&self, index: u16) -> Option<String> {
        Some(match self.get(index)? {
            CpInfo::Utf8(s) => format!("utf8:{:?}", s),
            CpInfo::String { string_index } => {
                format!("str:{:?}", self.utf8(*string_index).unwrap_or("<?>"))
            }
            CpInfo::Integer(i) => format!("int:{}", i),
            CpInfo::Float(v) => format!("float:{}", v),
            CpInfo::Long(v) => format!("long:{}", v),
            CpInfo::Double(v) => format!("double:{}", v),
            CpInfo::Class { name_index } => {
                format!("class:{:?}", self.utf8(*name_index).unwrap_or("<?>"))
            }
            _ => return None,
        })
    }

    /// Resolve a `CONSTANT_Fieldref` / `Methodref` / `InterfaceMethodref`
    /// to (owning_class_name, member_name, descriptor).
    pub(crate) fn member_ref(&self, index: u16) -> Option<MemberRef<'_>> {
        let (class_index, nt_index) = match self.get(index)? {
            CpInfo::Fieldref {
                class_index,
                name_and_type_index,
            }
            | CpInfo::Methodref {
                class_index,
                name_and_type_index,
            }
            | CpInfo::InterfaceMethodref {
                class_index,
                name_and_type_index,
            } => (*class_index, *name_and_type_index),
            _ => return None,
        };
        let class_name = self.class_name(class_index)?;
        let (name, descriptor) = match self.get(nt_index)? {
            CpInfo::NameAndType {
                name_index,
                descriptor_index,
            } => (self.utf8(*name_index)?, self.utf8(*descriptor_index)?),
            _ => return None,
        };
        Some(MemberRef {
            class_name,
            name,
            descriptor,
        })
    }

    #[cfg(test)]
    pub fn len(&self) -> usize {
        self.entries.len()
    }

    #[cfg(test)]
    pub fn is_empty(&self) -> bool {
        self.entries.is_empty()
    }

    pub fn iter(&self) -> impl Iterator<Item = (u16, &CpInfo)> {
        self.entries.iter().enumerate().map(|(i, e)| (i as u16, e))
    }
}

#[derive(Debug, Clone, Copy)]
pub(crate) struct MemberRef<'a> {
    pub class_name: &'a str,
    pub name: &'a str,
    pub descriptor: &'a str,
}

// ---------------------------------------------------------------------------
// ClassFile + Member + Attribute
// ---------------------------------------------------------------------------

#[expect(
    dead_code,
    reason = "walked in full per JVMS 4.1; label parsers read the pool and methods"
)]
pub(crate) struct ClassFile {
    pub minor_version: u16,
    pub major_version: u16,
    pub constant_pool: ConstantPool,
    pub access_flags: u16,
    pub this_class: u16,
    pub super_class: u16,
    pub interfaces: Vec<u16>,
    pub fields: Vec<Member>,
    pub methods: Vec<Member>,
    pub attributes: Vec<Attribute>,
}

#[expect(
    dead_code,
    reason = "walked in full per JVMS 4.5/4.6; of the attributes only `Code` is kept"
)]
pub(crate) struct Member {
    pub access_flags: u16,
    pub name_index: u16,
    pub descriptor_index: u16,
    pub attributes: Vec<Attribute>,
}

pub(crate) struct Attribute {
    pub name_index: u16,
    pub info: Vec<u8>,
}

impl ClassFile {
    pub fn parse(bytes: &[u8]) -> Result<Self> {
        let mut r = Reader::new(bytes);
        let magic = r.u32("magic")?;
        if magic != CLASS_MAGIC {
            return Err(Error::BadMagic(magic));
        }
        let minor_version = r.u16("minor_version")?;
        let major_version = r.u16("major_version")?;
        let constant_pool = read_constant_pool(&mut r)?;
        let access_flags = r.u16("access_flags")?;
        let this_class = r.u16("this_class")?;
        let super_class = r.u16("super_class")?;
        let interfaces_count = r.u16("interfaces_count")? as usize;
        let mut interfaces = Vec::with_capacity(interfaces_count);
        for _ in 0..interfaces_count {
            interfaces.push(r.u16("interface")?);
        }
        let fields = read_members(&mut r, &constant_pool)?;
        let methods = read_members(&mut r, &constant_pool)?;
        let attributes = read_attributes(&mut r, &constant_pool)?;
        Ok(ClassFile {
            minor_version,
            major_version,
            constant_pool,
            access_flags,
            this_class,
            super_class,
            interfaces,
            fields,
            methods,
            attributes,
        })
    }

    /// Heap bytes this class holds, an allocator header per block included (an estimate).
    pub(crate) fn heap_bytes(&self) -> usize {
        fn block(bytes: usize) -> usize {
            const HEADER: usize = 16;
            if bytes == 0 { 0 } else { bytes + HEADER }
        }
        fn attributes(list: &[Attribute]) -> usize {
            block(size_of_val(list)) + list.iter().map(|a| block(a.info.len())).sum::<usize>()
        }
        fn members(list: &[Member]) -> usize {
            let nested = list.iter().map(|m| attributes(&m.attributes));
            block(size_of_val(list)) + nested.sum::<usize>()
        }
        let pool = &self.constant_pool.entries;
        let text = pool.iter().map(|e| match e {
            CpInfo::Utf8(s) => block(s.capacity()),
            _ => 0,
        });
        block(pool.capacity() * size_of::<CpInfo>())
            + text.sum::<usize>()
            + block(size_of_val(&self.interfaces[..]))
            + members(&self.fields)
            + members(&self.methods)
            + attributes(&self.attributes)
    }

    pub(crate) fn this_class_name(&self) -> Option<&str> {
        self.constant_pool.class_name(self.this_class)
    }

    #[cfg(test)]
    pub(crate) fn super_class_name(&self) -> Option<&str> {
        self.constant_pool.class_name(self.super_class)
    }

    /// Convenience: name of a `Member` belonging to this class.
    pub fn member_name<'a>(&'a self, m: &Member) -> Option<&'a str> {
        self.constant_pool.utf8(m.name_index)
    }

    #[cfg(test)]
    pub(crate) fn member_descriptor<'a>(&'a self, m: &Member) -> Option<&'a str> {
        self.constant_pool.utf8(m.descriptor_index)
    }
}

impl Member {
    /// Locate the `Code` attribute on this member (only methods have one).
    /// Returns the parsed [`CodeAttribute`] for direct bytecode iteration.
    pub fn code<'a>(&'a self, pool: &'a ConstantPool) -> Option<CodeAttribute<'a>> {
        for attr in &self.attributes {
            if pool.utf8(attr.name_index) == Some("Code") {
                return parse_code_attribute(&attr.info).ok();
            }
        }
        None
    }
}

pub(crate) struct CodeAttribute<'a> {
    pub max_stack: u16,
    #[expect(
        dead_code,
        reason = "parsed per JVMS 4.7.3; the decoder tracks only the stack"
    )]
    pub max_locals: u16,
    pub code: &'a [u8],
}

impl<'a> CodeAttribute<'a> {
    /// Iterate instructions in this method's bytecode. The iterator
    /// stops at the first malformed instruction, which is the safe
    /// behavior for label extraction (we read straight-line `<clinit>`).
    pub fn instructions(&self) -> Instructions<'a> {
        Instructions {
            code: self.code,
            pos: 0,
        }
    }
}

fn parse_code_attribute(info: &[u8]) -> Result<CodeAttribute<'_>> {
    if info.len() < 8 {
        return Err(Error::BadCodeAttribute);
    }
    let mut r = Reader::new(info);
    let max_stack = r.u16("max_stack")?;
    let max_locals = r.u16("max_locals")?;
    let code_length = r.u32("code_length")? as usize;
    // JVMS §4.7.3: code_length must be less than 65536.
    if code_length > 65_535 {
        return Err(Error::BadCodeAttribute);
    }
    let code = r.slice(code_length, "code bytes")?;
    Ok(CodeAttribute {
        max_stack,
        max_locals,
        code,
    })
}

// ---------------------------------------------------------------------------
// Constant pool reader
// ---------------------------------------------------------------------------

fn read_constant_pool(r: &mut Reader<'_>) -> Result<ConstantPool> {
    let count = r.u16("constant_pool_count")? as usize;
    let mut entries: Vec<CpInfo> = Vec::with_capacity(count);
    entries.push(CpInfo::Empty); // index 0 unused per spec
    let mut i = 1usize;
    while i < count {
        let tag = r.u8("cp tag")?;
        let entry = match tag {
            1 => {
                // CONSTANT_Utf8
                let length = r.u16("utf8 length")? as usize;
                let bytes = r.slice(length, "utf8 bytes")?;
                let s =
                    decode_modified_utf8(bytes).map_err(|_| Error::BadUtf8 { index: i as u16 })?;
                CpInfo::Utf8(s)
            }
            3 => CpInfo::Integer(r.i32("integer")?),
            4 => CpInfo::Float(f32::from_bits(r.u32("float")?)),
            5 => CpInfo::Long(r.i64("long")?),
            6 => CpInfo::Double(f64::from_bits(r.u64("double")?)),
            7 => CpInfo::Class {
                name_index: r.u16("class name_index")?,
            },
            8 => CpInfo::String {
                string_index: r.u16("string_index")?,
            },
            9 => CpInfo::Fieldref {
                class_index: r.u16("fieldref class")?,
                name_and_type_index: r.u16("fieldref nat")?,
            },
            10 => CpInfo::Methodref {
                class_index: r.u16("methodref class")?,
                name_and_type_index: r.u16("methodref nat")?,
            },
            11 => CpInfo::InterfaceMethodref {
                class_index: r.u16("imethodref class")?,
                name_and_type_index: r.u16("imethodref nat")?,
            },
            12 => CpInfo::NameAndType {
                name_index: r.u16("nat name")?,
                descriptor_index: r.u16("nat descriptor")?,
            },
            15 => CpInfo::MethodHandle {
                reference_kind: r.u8("mh kind")?,
                reference_index: r.u16("mh index")?,
            },
            16 => CpInfo::MethodType {
                descriptor_index: r.u16("mt descriptor")?,
            },
            17 => CpInfo::Dynamic {
                bootstrap_method_attr_index: r.u16("dynamic bootstrap")?,
                name_and_type_index: r.u16("dynamic nat")?,
            },
            18 => CpInfo::InvokeDynamic {
                bootstrap_method_attr_index: r.u16("invokedynamic bootstrap")?,
                name_and_type_index: r.u16("invokedynamic nat")?,
            },
            19 => CpInfo::Module {
                name_index: r.u16("module name")?,
            },
            20 => CpInfo::Package {
                name_index: r.u16("package name")?,
            },
            other => {
                return Err(Error::BadCpTag {
                    index: i as u16,
                    tag: other,
                });
            }
        };
        let is_long_or_double = matches!(entry, CpInfo::Long(_) | CpInfo::Double(_));
        entries.push(entry);
        i += 1;
        if is_long_or_double {
            // JVMS §4.4.5: Long and Double occupy TWO slots; the slot
            // immediately following must be skipped.
            entries.push(CpInfo::Empty);
            i += 1;
        }
    }
    Ok(ConstantPool { entries })
}

// Decode JVM "modified UTF-8" (JVMS §4.4.7): like UTF-8 but U+0000 is 0xC0 0x80, and
// supplementary chars are two 3-byte surrogate halves, combined here into one char.
fn decode_modified_utf8(bytes: &[u8]) -> std::result::Result<String, ()> {
    let low6 = |b: u8| u32::from(b & 0x3F);
    let mut out = String::with_capacity(bytes.len());
    let mut rest = bytes;
    while !rest.is_empty() {
        let (cp, len) = match *rest {
            // A raw 0x00 is not allowed: it falls to the last arm.
            [b @ 0x01..=0x7F, ..] => (u32::from(b), 1),
            // U+0000 is 0xC0 0x80.
            [b0 @ 0xC0..=0xDF, b1 @ 0x80..=0xBF, ..] => ((u32::from(b0 & 0x1F) << 6) | low6(b1), 2),
            // A high surrogate followed by a low one is one supplementary char.
            [
                0xED,
                h1 @ 0xA0..=0xAF,
                h2 @ 0x80..=0xBF,
                0xED,
                l1 @ 0xB0..=0xBF,
                l2 @ 0x80..=0xBF,
                ..,
            ] => {
                let high = (u32::from(h1 & 0x0F) << 6) | low6(h2);
                let low = (u32::from(l1 & 0x0F) << 6) | low6(l2);
                (0x10000 + ((high << 10) | low), 6)
            }
            [b0 @ 0xE0..=0xEF, b1 @ 0x80..=0xBF, b2 @ 0x80..=0xBF, ..] => {
                ((u32::from(b0 & 0x0F) << 12) | (low6(b1) << 6) | low6(b2), 3)
            }
            // Cut short, a bad continuation byte, or a lead byte modified UTF-8 does not have.
            _ => return Err(()),
        };
        // A lone surrogate is invalid in Rust: replacement char, not an error.
        out.push(char::from_u32(cp).unwrap_or('\u{FFFD}'));
        rest = &rest[len..];
    }
    Ok(out)
}

// ---------------------------------------------------------------------------
// Fields, methods, attributes
// ---------------------------------------------------------------------------

fn read_members(r: &mut Reader<'_>, pool: &ConstantPool) -> Result<Vec<Member>> {
    let count = r.u16("members_count")? as usize;
    let mut out = Vec::with_capacity(count);
    for _ in 0..count {
        let access_flags = r.u16("member access")?;
        let name_index = r.u16("member name")?;
        let descriptor_index = r.u16("member descriptor")?;
        let attributes = read_attributes(r, pool)?;
        out.push(Member {
            access_flags,
            name_index,
            descriptor_index,
            attributes,
        });
    }
    Ok(out)
}

// The attributes of one member or of the class. All are walked, but only the first `Code`, the
// one `Member::code` reads, is kept: a crafted class can list millions of others.
fn read_attributes(r: &mut Reader<'_>, pool: &ConstantPool) -> Result<Vec<Attribute>> {
    let count = r.u16("attributes_count")? as usize;
    let mut code = None;
    for _ in 0..count {
        let name_index = r.u16("attribute name")?;
        let length = r.u32("attribute length")? as usize;
        let info = r.slice(length, "attribute info")?;
        if code.is_none() && pool.utf8(name_index) == Some("Code") {
            let info = info.to_vec();
            code = Some(Attribute { name_index, info });
        }
    }
    Ok(code.into_iter().collect())
}

// ---------------------------------------------------------------------------
// Bytecode iterator
// ---------------------------------------------------------------------------

pub(crate) struct Instructions<'a> {
    code: &'a [u8],
    pos: usize,
}

#[derive(Debug, Clone, Copy)]
pub(crate) struct Instruction<'a> {
    pub pc: usize,
    pub opcode: u8,
    pub operands: &'a [u8],
}

impl Instruction<'_> {
    #[cfg(test)]
    /// Mnemonic for the opcodes this reader models (e.g. "ldc"); "?" for others.
    pub fn name(&self) -> &'static str {
        opcode_name(self.opcode)
    }

    /// Operand as a single u8 (e.g. ldc cp index, bipush value).
    pub(crate) fn operand_u8(&self) -> Option<u8> {
        self.operands.first().copied()
    }

    /// Operand as a big-endian u16 (e.g. ldc_w/new/getstatic cp index,
    /// branch offset for if*/goto).
    pub(crate) fn operand_u16(&self) -> Option<u16> {
        be16_at(self.operands, 0)
    }

    /// For instructions whose operand is a constant-pool index — ldc,
    /// ldc_w, ldc2_w, new, getstatic, putstatic, getfield, putfield,
    /// invokevirtual, invokespecial, invokestatic, invokeinterface,
    /// invokedynamic, checkcast, instanceof, anewarray, multianewarray,
    /// ldc with cp index in `operands[0]` — return the index. Returns
    /// None for opcodes whose operand is not a CP index.
    pub(crate) fn cp_index(&self) -> Option<u16> {
        match self.opcode {
            // ldc: 1-byte cp index, zero-extended
            LDC => self.operand_u8().map(u16::from),
            LDC_W | LDC2_W | NEW | GETSTATIC | PUTSTATIC | GETFIELD | PUTFIELD | INVOKEVIRTUAL
            | INVOKESPECIAL | INVOKESTATIC | INVOKEINTERFACE | INVOKEDYNAMIC | CHECKCAST
            | INSTANCEOF | ANEWARRAY | MULTIANEWARRAY => self.operand_u16(),
            _ => None,
        }
    }
}

impl<'a> Iterator for Instructions<'a> {
    type Item = Instruction<'a>;

    fn next(&mut self) -> Option<Self::Item> {
        if self.pos >= self.code.len() {
            return None;
        }
        let pc = self.pos;
        let opcode = self.code[pc];
        let size = instruction_size(self.code, pc)?;
        // Defence in depth: a wrapped `end` would pass the bounds check below.
        let end = pc.checked_add(size)?;
        if end > self.code.len() {
            return None;
        }
        let operands = &self.code[pc + 1..end];
        self.pos = end;
        Some(Instruction {
            pc,
            opcode,
            operands,
        })
    }
}

/// Total size of the instruction at `pc` (opcode + operands). Returns
/// None on malformed input. Handles all JVMS §6 opcodes including
/// the variable-length `tableswitch`, `lookupswitch`, and `wide`.
fn instruction_size(code: &[u8], pc: usize) -> Option<usize> {
    let op = *code.get(pc)?;
    Some(match op {
        // Constants, one-byte loads and stores, array access, stack, math, conversions,
        // comparisons, returns.
        NOP..=DCONST_1 | 0x1A..=SALOAD | 0x3B..=LXOR | I2L..=DCMPG | IRETURN..=RETURN => 1,
        ARRAYLENGTH | ATHROW | MONITORENTER | MONITOREXIT => 1,
        // Reserved: breakpoint, impdep1, impdep2.
        0xCA | 0xFE | 0xFF => 1,
        BIPUSH | LDC | ILOAD..=ALOAD | ISTORE..=ASTORE | RET | NEWARRAY => 2,
        SIPUSH | LDC_W | LDC2_W | IINC | NEW | ANEWARRAY | CHECKCAST | INSTANCEOF => 3,
        // Branches with a 2-byte offset (0xA8 is jsr), then field access and the 3-byte invokes.
        IFEQ..=0xA8 | IFNULL | IFNONNULL | GETSTATIC..=INVOKESTATIC => 3,
        // 2-byte cp index, 1 byte of dimensions.
        MULTIANEWARRAY => 4,
        // 2-byte cp index and two more bytes; 0xC9 is jsr_w.
        INVOKEINTERFACE | INVOKEDYNAMIC | GOTO_W | 0xC9 => 5,
        TABLESWITCH | LOOKUPSWITCH => {
            // 0..3 padding bytes align the operands to 4 from the start of the method. First
            // comes the default offset (word 0).
            let start = (pc + 4) & !3;
            let word = |n: usize| be32_at(code, start + 4 * n).map(|w| i64::from(w as i32));
            // The words before the table, and in it: `high - low + 1` offsets, or `npairs`
            // pairs. Both counts come from the disc; neither can overflow an i64.
            let (head, table) = if op == TABLESWITCH {
                let (high, low) = (word(2)?, word(1)?);
                (3, (high >= low).then_some(high - low + 1)?)
            } else {
                (2, 2 * word(1)?)
            };
            let table = usize::try_from(table).ok()?.checked_mul(4)?;
            (start - pc + 4 * head).checked_add(table)?
        }
        // `wide` prefixes a load, a store or `ret` (4 bytes in all), or `iinc` (6).
        WIDE => match *code.get(pc + 1)? {
            IINC => 6,
            ILOAD..=ALOAD | ISTORE..=ASTORE | RET => 4,
            _ => return None,
        },
        _ => return None, // unknown opcode → halt iteration
    })
}

// Opcode table: named opcode constants for the ones we walk in the parser.
pub const NOP: u8 = 0x00;
pub(crate) const ACONST_NULL: u8 = 0x01;
pub(crate) const ICONST_M1: u8 = 0x02;
pub(crate) const ICONST_0: u8 = 0x03;
pub(crate) const ICONST_1: u8 = 0x04;
pub(crate) const ICONST_2: u8 = 0x05;
pub(crate) const ICONST_3: u8 = 0x06;
pub(crate) const ICONST_4: u8 = 0x07;
pub(crate) const ICONST_5: u8 = 0x08;
pub(crate) const BIPUSH: u8 = 0x10;
pub(crate) const SIPUSH: u8 = 0x11;
pub(crate) const LDC: u8 = 0x12;
pub(crate) const LDC_W: u8 = 0x13;
pub(crate) const LDC2_W: u8 = 0x14;
pub(crate) const ILOAD: u8 = 0x15;
pub(crate) const LLOAD: u8 = 0x16;
pub(crate) const FLOAD: u8 = 0x17;
pub(crate) const DLOAD: u8 = 0x18;
pub(crate) const ALOAD: u8 = 0x19;
pub(crate) const ISTORE: u8 = 0x36;
pub(crate) const ASTORE: u8 = 0x3A;
pub(crate) const IASTORE: u8 = 0x4F;
pub(crate) const AASTORE: u8 = 0x53;
pub(crate) const SASTORE: u8 = 0x56;
pub(crate) const FCONST_0: u8 = 0x0B;
pub(crate) const FCONST_2: u8 = 0x0D;
pub(crate) const DCONST_1: u8 = 0x0F;
pub const POP: u8 = 0x57;
pub(crate) const POP2: u8 = 0x58;
pub const DUP: u8 = 0x59;
pub(crate) const GOTO: u8 = 0xA7;
pub const RETURN: u8 = 0xB1;
pub(crate) const IINC: u8 = 0x84;
pub(crate) const RET: u8 = 0xA9;
pub(crate) const TABLESWITCH: u8 = 0xAA;
pub(crate) const LOOKUPSWITCH: u8 = 0xAB;
pub(crate) const GETSTATIC: u8 = 0xB2;
pub(crate) const PUTSTATIC: u8 = 0xB3;
pub(crate) const GETFIELD: u8 = 0xB4;
pub(crate) const PUTFIELD: u8 = 0xB5;
pub(crate) const INVOKEVIRTUAL: u8 = 0xB6;
pub(crate) const INVOKESPECIAL: u8 = 0xB7;
pub(crate) const INVOKESTATIC: u8 = 0xB8;
pub(crate) const INVOKEINTERFACE: u8 = 0xB9;
pub(crate) const INVOKEDYNAMIC: u8 = 0xBA;
pub const NEW: u8 = 0xBB;
pub(crate) const NEWARRAY: u8 = 0xBC;
pub(crate) const ANEWARRAY: u8 = 0xBD;
pub(crate) const CHECKCAST: u8 = 0xC0;
pub(crate) const INSTANCEOF: u8 = 0xC1;
pub(crate) const WIDE: u8 = 0xC4;
pub(crate) const MULTIANEWARRAY: u8 = 0xC5;
pub(crate) const LCONST_0: u8 = 0x09;
pub(crate) const LCONST_1: u8 = 0x0A;
pub(crate) const DCONST_0: u8 = 0x0E;
pub(crate) const LLOAD_0: u8 = 0x1E;
pub(crate) const LLOAD_3: u8 = 0x21;
pub(crate) const DLOAD_0: u8 = 0x26;
pub(crate) const DLOAD_3: u8 = 0x29;
pub(crate) const ALOAD_3: u8 = 0x2D;
pub(crate) const IALOAD: u8 = 0x2E;
pub(crate) const LALOAD: u8 = 0x2F;
pub(crate) const DALOAD: u8 = 0x31;
pub(crate) const SALOAD: u8 = 0x35;
pub(crate) const ASTORE_3: u8 = 0x4E;
pub(crate) const DUP_X1: u8 = 0x5A;
pub(crate) const DUP_X2: u8 = 0x5B;
pub(crate) const DUP2: u8 = 0x5C;
pub(crate) const DUP2_X1: u8 = 0x5D;
pub(crate) const DUP2_X2: u8 = 0x5E;
pub(crate) const SWAP: u8 = 0x5F;
pub(crate) const IADD: u8 = 0x60;
pub(crate) const DREM: u8 = 0x73;
pub(crate) const INEG: u8 = 0x74;
pub(crate) const DNEG: u8 = 0x77;
pub(crate) const ISHL: u8 = 0x78;
pub(crate) const LXOR: u8 = 0x83;
pub(crate) const I2L: u8 = 0x85;
pub(crate) const I2D: u8 = 0x87;
pub(crate) const L2D: u8 = 0x8A;
pub(crate) const F2L: u8 = 0x8C;
pub(crate) const F2D: u8 = 0x8D;
pub(crate) const D2L: u8 = 0x8F;
pub(crate) const I2S: u8 = 0x93;
pub(crate) const LCMP: u8 = 0x94;
pub(crate) const DCMPG: u8 = 0x98;
pub(crate) const IFEQ: u8 = 0x99;
pub(crate) const IFLE: u8 = 0x9E;
pub(crate) const IF_ICMPEQ: u8 = 0x9F;
pub(crate) const IF_ACMPNE: u8 = 0xA6;
pub(crate) const IRETURN: u8 = 0xAC;
pub(crate) const ARRAYLENGTH: u8 = 0xBE;
pub(crate) const ATHROW: u8 = 0xBF;
pub(crate) const MONITORENTER: u8 = 0xC2;
pub(crate) const MONITOREXIT: u8 = 0xC3;
pub(crate) const IFNULL: u8 = 0xC6;
pub(crate) const IFNONNULL: u8 = 0xC7;
pub(crate) const GOTO_W: u8 = 0xC8;

#[cfg(test)]
fn opcode_name(op: u8) -> &'static str {
    match op {
        0x00 => "nop",
        0x01 => "aconst_null",
        0x02 => "iconst_m1",
        0x03 => "iconst_0",
        0x04 => "iconst_1",
        0x05 => "iconst_2",
        0x06 => "iconst_3",
        0x07 => "iconst_4",
        0x08 => "iconst_5",
        0x09 => "lconst_0",
        0x0A => "lconst_1",
        0x0B => "fconst_0",
        0x0C => "fconst_1",
        0x0D => "fconst_2",
        0x0E => "dconst_0",
        0x0F => "dconst_1",
        0x10 => "bipush",
        0x11 => "sipush",
        0x12 => "ldc",
        0x13 => "ldc_w",
        0x14 => "ldc2_w",
        0x15 => "iload",
        0x16 => "lload",
        0x17 => "fload",
        0x18 => "dload",
        0x19 => "aload",
        0x36 => "istore",
        0x37 => "lstore",
        0x38 => "fstore",
        0x39 => "dstore",
        0x3A => "astore",
        0x53 => "aastore",
        0x57 => "pop",
        0x58 => "pop2",
        0x59 => "dup",
        0x84 => "iinc",
        0xA7 => "goto",
        0xAA => "tableswitch",
        0xAB => "lookupswitch",
        0xAC => "ireturn",
        0xAD => "lreturn",
        0xAE => "freturn",
        0xAF => "dreturn",
        0xB0 => "areturn",
        0xB1 => "return",
        0xB2 => "getstatic",
        0xB3 => "putstatic",
        0xB4 => "getfield",
        0xB5 => "putfield",
        0xB6 => "invokevirtual",
        0xB7 => "invokespecial",
        0xB8 => "invokestatic",
        0xB9 => "invokeinterface",
        0xBA => "invokedynamic",
        0xBB => "new",
        0xBC => "newarray",
        0xBD => "anewarray",
        0xBE => "arraylength",
        0xBF => "athrow",
        0xC0 => "checkcast",
        0xC1 => "instanceof",
        0xC4 => "wide",
        0xC5 => "multianewarray",
        _ => "?",
    }
}

// ---------------------------------------------------------------------------
// Internal cursor reader
// ---------------------------------------------------------------------------

struct Reader<'a> {
    data: &'a [u8],
    pos: usize,
}

impl<'a> Reader<'a> {
    fn new(data: &'a [u8]) -> Self {
        Reader { data, pos: 0 }
    }

    fn u8(&mut self, needed: &'static str) -> Result<u8> {
        self.take(needed).map(u8::from_be_bytes)
    }

    fn take<const N: usize>(&mut self, needed: &'static str) -> Result<[u8; N]> {
        let rest = self.data.get(self.pos..).and_then(|d| d.first_chunk());
        let b = *rest.ok_or(Error::UnexpectedEof { needed })?;
        self.pos += N;
        Ok(b)
    }

    fn u16(&mut self, needed: &'static str) -> Result<u16> {
        self.take(needed).map(u16::from_be_bytes)
    }

    fn u32(&mut self, needed: &'static str) -> Result<u32> {
        self.take(needed).map(u32::from_be_bytes)
    }

    fn i32(&mut self, needed: &'static str) -> Result<i32> {
        self.u32(needed).map(|v| v as i32)
    }

    fn u64(&mut self, needed: &'static str) -> Result<u64> {
        self.take(needed).map(u64::from_be_bytes)
    }

    fn i64(&mut self, needed: &'static str) -> Result<i64> {
        self.u64(needed).map(|v| v as i64)
    }

    // `n` is attacker-supplied (a JVMS u4/u2 length): `pos + n`, which can wrap on a 32-bit
    // target, is never formed before `n` bytes are known to be there.
    fn slice(&mut self, n: usize, needed: &'static str) -> Result<&'a [u8]> {
        let s = self.data.get(self.pos..).and_then(|rest| rest.get(..n));
        let s = s.ok_or(Error::UnexpectedEof { needed })?;
        self.pos += n;
        Ok(s)
    }
}

// ---------------------------------------------------------------------------
// Tests
// ---------------------------------------------------------------------------

#[cfg(test)]
#[path = "class_reader_tests.rs"]
mod tests;
