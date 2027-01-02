//! A reader for the JVM `.class` files of a disc's menu programs: what the label parsers need of
//! the constant pool, the methods and their bytecode (JVMS §4 and §6).
//!
//! No `unsafe`, and no panic on malformed input: a class that does not parse is `None`.

use crate::bytes::{be16_at, be32_at};

const CLASS_MAGIC: u32 = 0xCAFEBABE;

#[derive(Debug, Clone)]
pub enum CpInfo {
    /// Index 0, the slot after a long or double, and every entry no label reads.
    Empty,
    Utf8(String),
    Integer(i32),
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
    /// A method of a class or of an interface.
    Methodref {
        class_index: u16,
        name_and_type_index: u16,
    },
    NameAndType {
        name_index: u16,
        descriptor_index: u16,
    },
}

pub struct ConstantPool {
    entries: Vec<CpInfo>,
}

impl ConstantPool {
    #[inline]
    pub fn get(&self, index: u16) -> Option<&CpInfo> {
        self.entries.get(index as usize)
    }

    /// The text of a `Utf8` entry.
    pub fn utf8(&self, index: u16) -> Option<&str> {
        match self.get(index)? {
            CpInfo::Utf8(s) => Some(s.as_str()),
            _ => None,
        }
    }

    /// The binary name of a `Class` entry.
    pub fn class_name(&self, index: u16) -> Option<&str> {
        match self.get(index)? {
            CpInfo::Class { name_index } => self.utf8(*name_index),
            _ => None,
        }
    }

    /// The field or method a `Fieldref` or `Methodref` entry names.
    pub fn member_ref(&self, index: u16) -> Option<MemberRef<'_>> {
        let (CpInfo::Fieldref {
            class_index,
            name_and_type_index,
        }
        | CpInfo::Methodref {
            class_index,
            name_and_type_index,
        }) = self.get(index)?
        else {
            return None;
        };
        let class_name = self.class_name(*class_index)?;
        let CpInfo::NameAndType {
            name_index,
            descriptor_index,
        } = self.get(*name_and_type_index)?
        else {
            return None;
        };
        Some(MemberRef {
            class_name,
            name: self.utf8(*name_index)?,
            descriptor: self.utf8(*descriptor_index)?,
        })
    }

    pub fn iter(&self) -> impl Iterator<Item = (u16, &CpInfo)> {
        self.entries.iter().enumerate().map(|(i, e)| (i as u16, e))
    }
}

#[derive(Debug, Clone, Copy)]
pub struct MemberRef<'a> {
    pub class_name: &'a str,
    pub name: &'a str,
    pub descriptor: &'a str,
}

pub struct ClassFile {
    pub constant_pool: ConstantPool,
    pub this_class: u16,
    pub methods: Vec<Member>,
}

/// A field or method.
pub struct Member {
    pub name_index: u16,
    /// The body of its first `Code` attribute.
    pub code: Option<Vec<u8>>,
}

impl ClassFile {
    /// Walks the whole class: one that is damaged anywhere is refused.
    pub fn parse(bytes: &[u8]) -> Option<Self> {
        let mut r = Reader(bytes);
        if r.u32()? != CLASS_MAGIC {
            return None;
        }
        r.slice(4)?; // minor and major version
        let constant_pool = read_constant_pool(&mut r)?;
        r.u16()?; // access flags
        let this_class = r.u16()?;
        r.u16()?; // super class
        let interfaces = usize::from(r.u16()?);
        r.slice(2 * interfaces)?;
        read_members(&mut r, &constant_pool)?; // fields
        let methods = read_members(&mut r, &constant_pool)?;
        read_attributes(&mut r, &constant_pool)?;
        Some(ClassFile {
            constant_pool,
            this_class,
            methods,
        })
    }

    /// Heap bytes this class holds, an allocator header per block included (an estimate).
    pub(crate) fn heap_bytes(&self) -> usize {
        fn block(bytes: usize) -> usize {
            const HEADER: usize = 16;
            if bytes == 0 { 0 } else { bytes + HEADER }
        }
        let pool = &self.constant_pool.entries;
        let text = pool.iter().map(|e| match e {
            CpInfo::Utf8(s) => block(s.capacity()),
            _ => 0,
        });
        let code = self.methods.iter().flat_map(|m| &m.code);
        block(pool.capacity() * size_of::<CpInfo>())
            + text.sum::<usize>()
            + block(size_of_val(&self.methods[..]))
            + code.map(|c| block(c.len())).sum::<usize>()
    }

    pub fn this_class_name(&self) -> Option<&str> {
        self.constant_pool.class_name(self.this_class)
    }

    /// The name of a `Member` of this class.
    pub fn member_name<'a>(&'a self, m: &Member) -> Option<&'a str> {
        self.constant_pool.utf8(m.name_index)
    }
}

impl Member {
    /// The method's bytecode, if it has any that is well formed.
    pub fn code(&self) -> Option<CodeAttribute<'_>> {
        let mut r = Reader(self.code.as_deref()?);
        let max_stack = r.u16()?;
        r.u16()?; // max_locals
        // JVMS §4.7.3: code_length is less than 65536.
        let length = u16::try_from(r.u32()?).ok()?;
        let code = r.slice(length.into())?;
        Some(CodeAttribute { max_stack, code })
    }
}

pub struct CodeAttribute<'a> {
    pub max_stack: u16,
    pub code: &'a [u8],
}

impl<'a> CodeAttribute<'a> {
    /// The instructions in order, up to the first malformed one.
    pub fn instructions(&self) -> Instructions<'a> {
        Instructions {
            code: self.code,
            pos: 0,
        }
    }
}

fn read_constant_pool(r: &mut Reader<'_>) -> Option<ConstantPool> {
    let count = usize::from(r.u16()?);
    let mut entries = Vec::with_capacity(count);
    entries.push(CpInfo::Empty);
    while entries.len() < count {
        let [tag] = r.array()?;
        let entry = match tag {
            1 => {
                let length = r.u16()?;
                CpInfo::Utf8(decode_modified_utf8(r.slice(length.into())?)?)
            }
            3 => CpInfo::Integer(r.u32()? as i32),
            7 => CpInfo::Class {
                name_index: r.u16()?,
            },
            8 => CpInfo::String {
                string_index: r.u16()?,
            },
            9 => CpInfo::Fieldref {
                class_index: r.u16()?,
                name_and_type_index: r.u16()?,
            },
            10 | 11 => CpInfo::Methodref {
                class_index: r.u16()?,
                name_and_type_index: r.u16()?,
            },
            12 => CpInfo::NameAndType {
                name_index: r.u16()?,
                descriptor_index: r.u16()?,
            },
            // Long and double: two slots (JVMS §4.4.5).
            5 | 6 => {
                r.slice(8)?;
                entries.push(CpInfo::Empty);
                CpInfo::Empty
            }
            // Float, method handle, method type, dynamic, invokedynamic, module and package.
            4 | 15..=20 => {
                let size = match tag {
                    15 => 3,
                    16 | 19 | 20 => 2,
                    _ => 4,
                };
                r.slice(size)?;
                CpInfo::Empty
            }
            _ => return None,
        };
        entries.push(entry);
    }
    Some(ConstantPool { entries })
}

// Decode JVM "modified UTF-8" (JVMS §4.4.7): like UTF-8 but U+0000 is 0xC0 0x80, and
// supplementary chars are two 3-byte surrogate halves, combined here into one char.
fn decode_modified_utf8(bytes: &[u8]) -> Option<String> {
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
            _ => return None,
        };
        // A lone surrogate is invalid in Rust: replacement char, not an error.
        out.push(char::from_u32(cp).unwrap_or('\u{FFFD}'));
        rest = &rest[len..];
    }
    Some(out)
}

fn read_members(r: &mut Reader<'_>, pool: &ConstantPool) -> Option<Vec<Member>> {
    let count = usize::from(r.u16()?);
    let mut out = Vec::with_capacity(count);
    for _ in 0..count {
        r.u16()?; // access flags
        let name_index = r.u16()?;
        r.u16()?; // descriptor
        let code = read_attributes(r, pool)?.map(<[u8]>::to_vec);
        out.push(Member { name_index, code });
    }
    Some(out)
}

// Walks the attributes of one member or of the class, for the body of the first `Code`. No
// other is kept: a crafted class can list millions of them.
fn read_attributes<'a>(r: &mut Reader<'a>, pool: &ConstantPool) -> Option<Option<&'a [u8]>> {
    let mut code = None;
    for _ in 0..r.u16()? {
        let name = r.u16()?;
        let length = usize::try_from(r.u32()?).ok()?;
        let body = r.slice(length)?;
        if code.is_none() && pool.utf8(name) == Some("Code") {
            code = Some(body);
        }
    }
    Some(code)
}

pub struct Instructions<'a> {
    code: &'a [u8],
    pos: usize,
}

#[derive(Debug, Clone, Copy)]
pub struct Instruction<'a> {
    pub pc: usize,
    pub opcode: u8,
    pub operands: &'a [u8],
}

impl Instruction<'_> {
    /// Operand as a single u8 (e.g. ldc cp index, bipush value).
    pub fn operand_u8(&self) -> Option<u8> {
        self.operands.first().copied()
    }

    /// Operand as a big-endian u16 (e.g. ldc_w/new/getstatic cp index,
    /// branch offset for if*/goto).
    pub fn operand_u16(&self) -> Option<u16> {
        be16_at(self.operands, 0)
    }

    /// The constant-pool index of an instruction that has one as its operand.
    /// None for opcodes whose operand is not a CP index.
    pub fn cp_index(&self) -> Option<u16> {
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
        let pc = self.pos;
        let opcode = *self.code.get(pc)?;
        let end = pc.checked_add(instruction_size(self.code, pc)?)?;
        let operands = self.code.get(pc + 1..end)?;
        self.pos = end;
        Some(Instruction {
            pc,
            opcode,
            operands,
        })
    }
}

/// Size of the instruction at `pc` (JVMS §6), opcode included. None on malformed input.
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
        _ => return None,
    })
}

// The opcodes named here and in the decoder of `deluxe`.
pub(super) const NOP: u8 = 0x00;
pub(super) const ACONST_NULL: u8 = 0x01;
pub(super) const ICONST_M1: u8 = 0x02;
pub(super) const ICONST_0: u8 = 0x03;
pub(super) const ICONST_5: u8 = 0x08;
pub(super) const BIPUSH: u8 = 0x10;
pub(super) const SIPUSH: u8 = 0x11;
pub(super) const LDC: u8 = 0x12;
pub(super) const LDC_W: u8 = 0x13;
pub(super) const LDC2_W: u8 = 0x14;
pub(super) const ILOAD: u8 = 0x15;
pub(super) const LLOAD: u8 = 0x16;
pub(super) const FLOAD: u8 = 0x17;
pub(super) const DLOAD: u8 = 0x18;
pub(super) const ALOAD: u8 = 0x19;
pub(super) const ISTORE: u8 = 0x36;
pub(super) const ASTORE: u8 = 0x3A;
pub(super) const IASTORE: u8 = 0x4F;
pub(super) const AASTORE: u8 = 0x53;
pub(super) const SASTORE: u8 = 0x56;
pub(super) const FCONST_0: u8 = 0x0B;
pub(super) const FCONST_2: u8 = 0x0D;
pub(super) const DCONST_1: u8 = 0x0F;
pub(super) const POP: u8 = 0x57;
pub(super) const POP2: u8 = 0x58;
pub(super) const DUP: u8 = 0x59;
pub(super) const GOTO: u8 = 0xA7;
pub(super) const RETURN: u8 = 0xB1;
pub(super) const IINC: u8 = 0x84;
pub(super) const RET: u8 = 0xA9;
pub(super) const TABLESWITCH: u8 = 0xAA;
pub(super) const LOOKUPSWITCH: u8 = 0xAB;
pub(super) const GETSTATIC: u8 = 0xB2;
pub(super) const PUTSTATIC: u8 = 0xB3;
pub(super) const GETFIELD: u8 = 0xB4;
pub(super) const PUTFIELD: u8 = 0xB5;
pub(super) const INVOKEVIRTUAL: u8 = 0xB6;
pub(super) const INVOKESPECIAL: u8 = 0xB7;
pub(super) const INVOKESTATIC: u8 = 0xB8;
pub(super) const INVOKEINTERFACE: u8 = 0xB9;
pub(super) const INVOKEDYNAMIC: u8 = 0xBA;
pub(super) const NEW: u8 = 0xBB;
pub(super) const NEWARRAY: u8 = 0xBC;
pub(super) const ANEWARRAY: u8 = 0xBD;
pub(super) const CHECKCAST: u8 = 0xC0;
pub(super) const INSTANCEOF: u8 = 0xC1;
pub(super) const WIDE: u8 = 0xC4;
pub(super) const MULTIANEWARRAY: u8 = 0xC5;
pub(super) const LCONST_0: u8 = 0x09;
pub(super) const LCONST_1: u8 = 0x0A;
pub(super) const DCONST_0: u8 = 0x0E;
pub(super) const LLOAD_0: u8 = 0x1E;
pub(super) const LLOAD_3: u8 = 0x21;
pub(super) const DLOAD_0: u8 = 0x26;
pub(super) const DLOAD_3: u8 = 0x29;
pub(super) const ALOAD_3: u8 = 0x2D;
pub(super) const IALOAD: u8 = 0x2E;
pub(super) const LALOAD: u8 = 0x2F;
pub(super) const DALOAD: u8 = 0x31;
pub(super) const SALOAD: u8 = 0x35;
pub(super) const ASTORE_3: u8 = 0x4E;
pub(super) const DUP_X1: u8 = 0x5A;
pub(super) const DUP_X2: u8 = 0x5B;
pub(super) const DUP2: u8 = 0x5C;
pub(super) const DUP2_X1: u8 = 0x5D;
pub(super) const DUP2_X2: u8 = 0x5E;
pub(super) const SWAP: u8 = 0x5F;
pub(super) const IADD: u8 = 0x60;
pub(super) const DREM: u8 = 0x73;
pub(super) const INEG: u8 = 0x74;
pub(super) const DNEG: u8 = 0x77;
pub(super) const ISHL: u8 = 0x78;
pub(super) const LXOR: u8 = 0x83;
pub(super) const I2L: u8 = 0x85;
pub(super) const I2D: u8 = 0x87;
pub(super) const L2D: u8 = 0x8A;
pub(super) const F2L: u8 = 0x8C;
pub(super) const F2D: u8 = 0x8D;
pub(super) const D2L: u8 = 0x8F;
pub(super) const I2S: u8 = 0x93;
pub(super) const LCMP: u8 = 0x94;
pub(super) const DCMPG: u8 = 0x98;
pub(super) const IFEQ: u8 = 0x99;
pub(super) const IFLE: u8 = 0x9E;
pub(super) const IF_ICMPEQ: u8 = 0x9F;
pub(super) const IF_ACMPNE: u8 = 0xA6;
pub(super) const IRETURN: u8 = 0xAC;
pub(super) const ARRAYLENGTH: u8 = 0xBE;
pub(super) const ATHROW: u8 = 0xBF;
pub(super) const MONITORENTER: u8 = 0xC2;
pub(super) const MONITOREXIT: u8 = 0xC3;
pub(super) const IFNULL: u8 = 0xC6;
pub(super) const IFNONNULL: u8 = 0xC7;
pub(super) const GOTO_W: u8 = 0xC8;

// What is left of the bytes being read.
struct Reader<'a>(&'a [u8]);

impl<'a> Reader<'a> {
    fn array<const N: usize>(&mut self) -> Option<[u8; N]> {
        let (head, rest) = self.0.split_first_chunk()?;
        self.0 = rest;
        Some(*head)
    }

    fn u16(&mut self) -> Option<u16> {
        self.array().map(u16::from_be_bytes)
    }

    fn u32(&mut self) -> Option<u32> {
        self.array().map(u32::from_be_bytes)
    }

    fn slice(&mut self, n: usize) -> Option<&'a [u8]> {
        let (head, rest) = self.0.split_at_checked(n)?;
        self.0 = rest;
        Some(head)
    }
}

#[cfg(test)]
#[path = "class_reader_tests.rs"]
mod tests;
