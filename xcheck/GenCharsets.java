import recordprocessor.mysql.JDKEncodingMapper;

import java.io.DataOutputStream;
import java.io.FileOutputStream;
import java.nio.charset.Charset;
import java.util.ArrayList;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Set;

/**
 * Generates src/charsets.bin: decode tables taken from the JDK itself, so the Rust port
 * decodes legacy charsets exactly like `new String(bytes, charset)` (including how many
 * bytes each malformed/unmappable sequence swallows).
 *
 *   javac -cp $JAR -d out xcheck/GenCharsets.java && java -cp out:$JAR GenCharsets src/charsets.bin
 *
 * Format (big-endian, DataOutputStream):
 *   "JCS1"
 *   u16 nCharsets, then per charset:
 *     UTF name, u8 kind (0 = table only, 1 = GB18030 4-byte, 2 = EUC-JP 3-byte),
 *     u16 single[256]          decode of the 1-byte input (0xFFFD = malformed)
 *     u16 nRows, per row: u8 lead, u16 pair[256]
 *        pair = char | 0xFFFF (one U+FFFD, both bytes consumed)
 *                    | 0xFFFE (one U+FFFD, only the lead consumed)
 *        leads without a row behave as 0xFFFE for every second byte.
 *     kind 1 (GB18030): u16 four[4*10*126*10]  4-byte forms 81-84 30-39 81-FE 30-39 (BMP part);
 *                       the generator asserts 85-8F are unmapped and 90-E3 are linear supplementary.
 *     kind 2 (EUC-JP):  u16 jis0212[128*128]   decode of 8F b2 b3 for b2,b3 in 80-FF
 *   u16 nAliases, per alias: UTF mysqlName, UTF canonical  (resolution done by FieldValue)
 */
public class GenCharsets {
    static final String[] MYSQL = {
        "armscii8", "ascii", "big5", "binary", "cp1250", "cp1251", "cp1256", "cp1257", "cp850", "cp852",
        "cp866", "cp932", "dec8", "eucjpms", "euckr", "gb2312", "gbk", "gb18030", "geostd8", "greek",
        "hebrew", "hp8", "keybcs2", "koi8r", "koi8u", "latin1", "latin2", "latin5", "latin7", "macce",
        "macroman", "sjis", "swe7", "tis620", "ujis", "utf16", "utf16le", "utf32", "utf8", "utf8mb4", "ucs2",
    };
    // Charsets the Rust port decodes natively (exactly); everything else gets a table.
    static final Set<String> NATIVE = new LinkedHashSet<>(java.util.Arrays.asList(
        "UTF-8", "US-ASCII", "ISO-8859-1", "UTF-16", "UTF-16BE", "UTF-16LE", "UTF-32", "UTF-32BE", "UTF-32LE"));
    // Extra charsets reachable through Java aliases even if no MySQL name resolves to them.
    static final String[] EXTRA = {
        "GBK", "GB2312", "GB18030", "Big5", "Shift_JIS", "windows-31j", "EUC-KR", "EUC-JP", "x-eucJP-Open",
        "ISO-8859-2", "ISO-8859-7", "ISO-8859-8", "ISO-8859-9", "ISO-8859-13", "windows-1250", "windows-1251",
        "windows-1252", "windows-1253", "windows-1254", "windows-1255", "windows-1256", "windows-1257",
        "windows-1258", "IBM866", "IBM850", "IBM852", "KOI8-R", "KOI8-U", "TIS-620", "x-MacRoman",
        "x-MacCentralEurope",
    };

    /** Same resolution as FieldValue#toString. */
    static Charset resolve(String encoding) {
        String enc = "utf8mb4".equals(encoding) ? "utf8" : encoding;
        try {
            return Charset.forName(enc);
        } catch (Exception e) {
            String mapped = JDKEncodingMapper.getJDKEncoding(encoding);
            return mapped == null ? null : Charset.forName(mapped);
        }
    }

    static void writeGb18030Four(Charset cs, DataOutputStream out) throws Exception {
        for (int b1 = 0x81; b1 <= 0xfe; b1++)
            for (int b2 = 0x30; b2 <= 0x39; b2++)
                for (int b3 = 0x81; b3 <= 0xfe; b3++)
                    for (int b4 = 0x30; b4 <= 0x39; b4++) {
                        String s = new String(new byte[]{(byte) b1, (byte) b2, (byte) b3, (byte) b4}, cs);
                        if (b1 <= 0x84) {
                            if (s.length() != 1) throw new IllegalStateException("gb18030 4-byte " + s);
                            out.writeShort(s.charAt(0));
                        } else if (b1 >= 0x90 && b1 <= 0xe3) {
                            int cp = 0x10000 + ((b1 - 0x90) * 10 + (b2 - 0x30)) * 1260 + (b3 - 0x81) * 10 + (b4 - 0x30);
                            String exp = cp <= 0x10ffff ? new String(Character.toChars(cp)) : "�";
                            if (!s.equals(exp)) throw new IllegalStateException("gb18030 supp " + b1 + " " + s);
                        } else if (!s.equals("�")) {
                            throw new IllegalStateException("gb18030 unmapped " + b1 + " " + s);
                        }
                    }
    }

    public static void main(String[] args) throws Exception {
        List<String[]> aliases = new ArrayList<>();
        Set<String> tables = new LinkedHashSet<>();
        for (String m : MYSQL) {
            Charset cs = resolve(m);
            if (cs == null) continue;
            aliases.add(new String[]{m, cs.name()});
            if (!NATIVE.contains(cs.name())) tables.add(cs.name());
        }
        for (String e : EXTRA) tables.add(Charset.forName(e).name());

        try (DataOutputStream out = new DataOutputStream(new FileOutputStream(args[0]))) {
            out.writeBytes("JCS1");
            out.writeShort(tables.size());
            for (String name : tables) {
                Charset cs = Charset.forName(name);
                out.writeUTF(name);
                out.writeByte(name.equals("GB18030") ? 1 : (name.equals("EUC-JP") || name.equals("x-eucJP-Open")) ? 2 : 0);
                char[] single = new char[256];
                for (int a = 0; a < 256; a++) {
                    String s = new String(new byte[]{(byte) a}, cs);
                    if (s.length() != 1) throw new IllegalStateException(name + " single " + a + " -> " + s);
                    single[a] = s.charAt(0);
                    out.writeShort(single[a]);
                }
                List<char[]> rows = new ArrayList<>();
                List<Integer> leads = new ArrayList<>();
                for (int a = 0; a < 256; a++) {
                    if (single[a] != '�') continue;
                    char[] row = new char[256];
                    boolean interesting = false;
                    for (int b = 0; b < 256; b++) {
                        String s = new String(new byte[]{(byte) a, (byte) b}, cs);
                        char v;
                        if (s.length() == 1 && s.charAt(0) != '�') v = s.charAt(0);
                        else if (s.equals("�")) v = '￿';
                        else if (s.length() == 2 && s.charAt(0) == '�' && s.substring(1).equals(new String(new byte[]{(byte) b}, cs))) v = '￾';
                        else throw new IllegalStateException(name + " pair " + a + "," + b + " -> " + s);
                        row[b] = v;
                        if (v != '￾') interesting = true;
                    }
                    if (interesting) { leads.add(a); rows.add(row); }
                }
                out.writeShort(rows.size());
                for (int i = 0; i < rows.size(); i++) {
                    out.writeByte(leads.get(i));
                    for (char c : rows.get(i)) out.writeShort(c);
                }
                if (name.equals("GB18030")) writeGb18030Four(cs, out);
                if (name.equals("EUC-JP") || name.equals("x-eucJP-Open")) {
                    for (int b2 = 0x80; b2 < 0x100; b2++)
                        for (int b3 = 0x80; b3 < 0x100; b3++) {
                            String s = new String(new byte[]{(byte) 0x8f, (byte) b2, (byte) b3}, cs);
                            if (s.length() != 1) throw new IllegalStateException(name + " 8f " + b2 + " " + b3 + " -> " + s);
                            out.writeShort(s.charAt(0));
                        }
                }
            }
            out.writeShort(aliases.size());
            for (String[] a : aliases) { out.writeUTF(a[0]); out.writeUTF(a[1]); }
        }
        System.out.println("tables: " + tables);
        for (String[] a : aliases) System.out.println(a[0] + " -> " + a[1]);
    }
}
